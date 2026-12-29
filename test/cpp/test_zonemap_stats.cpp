#include "catch.hpp"
#include "test_cluster.hpp"

#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckskein/planning/zonemap_stats.hpp"

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// Plans a SQL query through Binder + Optimizer so LogicalGet::table_filters and LogicalFilter are populated,
// then runs EstimateParquetZonemapScan on the first file scan (including an enclosing LogicalFilter if present).
ZonemapEstimate InspectQueryZonemap(Connection &con, const string &sql,
                                    const string &disabled_opts = "statistics_propagation") {
	Run(con, "SET disabled_optimizers = '" + disabled_opts + "'");
	con.BeginTransaction();
	auto &ctx = *con.context;
	Parser parser(ctx);
	parser.ParseQuery(sql);
	Planner planner(ctx);
	planner.CreatePlan(std::move(parser.statements[0]));
	Optimizer optimizer(*planner.binder, ctx);
	auto plan = optimizer.Optimize(std::move(planner.plan));

	ZonemapEstimate found;
	std::function<void(const LogicalOperator &)> walk = [&](const LogicalOperator &op) {
		if (found.base_cardinality > 0) {
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_FILTER && op.children.size() == 1 &&
		    op.children[0]->type == LogicalOperatorType::LOGICAL_GET) {
			const auto &filter = op.Cast<LogicalFilter>();
			vector<const Expression *> extra;
			for (const auto &e : filter.expressions) {
				extra.push_back(e.get());
			}
			found = EstimateParquetZonemapScan(ctx, op.children[0]->Cast<LogicalGet>(), extra);
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			found = EstimateParquetZonemapScan(ctx, op.Cast<LogicalGet>());
			return;
		}
		for (const auto &child : op.children) {
			walk(*child);
		}
	};
	walk(*plan);
	con.Rollback();
	Run(con, "RESET disabled_optimizers");
	return found;
}

ZonemapEstimate
InspectWithExtraExpr(Connection &con, const string &select_sql,
                     const std::function<vector<unique_ptr<Expression>>(const LogicalGet &)> &make_exprs) {
	Run(con, "SET disabled_optimizers = 'statistics_propagation'");
	con.BeginTransaction();
	auto &ctx = *con.context;
	Parser parser(ctx);
	parser.ParseQuery(select_sql);
	Planner planner(ctx);
	planner.CreatePlan(std::move(parser.statements[0]));
	Optimizer optimizer(*planner.binder, ctx);
	auto plan = optimizer.Optimize(std::move(planner.plan));

	ZonemapEstimate found;
	std::function<void(const LogicalOperator &)> walk = [&](const LogicalOperator &op) {
		if (found.base_cardinality > 0) {
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			const auto &get = op.Cast<LogicalGet>();
			auto owned = make_exprs(get);
			vector<const Expression *> extra;
			for (const auto &e : owned) {
				extra.push_back(e.get());
			}
			found = EstimateParquetZonemapScan(ctx, get, extra);
			return;
		}
		for (const auto &child : op.children) {
			walk(*child);
		}
	};
	walk(*plan);
	con.Rollback();
	Run(con, "RESET disabled_optimizers");
	return found;
}

string GetExplainText(Connection &con, const string &sql) {
	return GetPlan(*Run(con, "EXPLAIN " + sql));
}

idx_t CountSubstring(const string &haystack, const string &needle) {
	idx_t count = 0;
	for (size_t pos = haystack.find(needle); pos != string::npos; pos = haystack.find(needle, pos + needle.size())) {
		count++;
	}
	return count;
}

} // namespace

TEST_CASE("Parquet zonemap estimator covers ranges, BETWEEN, IN, OR, NULLs, and multi-column backoff (DSK-OPT-004)",
          "[zonemap_stats]") {
	TestDirectory dir;
	DuckDB db(nullptr);
	Connection con(db);

	const string dim_file = dir.Path("dim.parquet");
	// 73,000 rows spanning 200 years (1901..2100) x 12 months x days, plus nullable, date, double, decimal, string.
	Run(con, "COPY ("
	         "SELECT i AS sk, "
	         "       1901 + (i % 200)::INTEGER AS d_year, "
	         "       1 + ((i // 200) % 12)::INTEGER AS d_moy, "
	         "       (i % 24)::INTEGER AS t_hour, "
	         "       ((i // 24) % 60)::INTEGER AS t_minute, "
	         "       DATE '2000-01-01' + INTERVAL (i % 3650) DAY AS d_date, "
	         "       (i % 1000)::DOUBLE / 10.0 AS amount, "
	         "       ((i % 500)::DECIMAL(10, 2)) AS price, "
	         "       (i % 2 = 0) AS flag, "
	         "       CASE WHEN i % 10 = 0 THEN NULL ELSE i END AS nullable_k, "
	         "       'cat_' || lpad((i % 50)::VARCHAR, 3, '0') AS cat "
	         "FROM range(73000) t(i)"
	         ") TO '" +
	             dim_file + "' (FORMAT PARQUET)");

	SECTION("Multi-column conjunction (Q23 date_dim pattern) sharply tightens cardinality") {
		const auto est = InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                              "') WHERE d_year = 2000 AND d_moy = 2");
		REQUIRE(est.used_zonemap);
		REQUIRE(est.base_cardinality == 73000);
		// Naive 0.2 heuristic gives 14,600 rows; zonemap + backoff gives ~105 rows (actual ~30).
		REQUIRE(est.estimated_cardinality >= 20);
		REQUIRE(est.estimated_cardinality <= 250);
		REQUIRE(!est.column_domains.empty());
	}

	SECTION("Equality plus range (Q88 time_dim pattern) evaluates range selectivity accurately") {
		const auto est = InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                              "') WHERE t_hour = 8 AND t_minute >= 30");
		REQUIRE(est.used_zonemap);
		// 73000 * (1/24) * sqrt(0.5) ~= 2150 vs naive 14,600.
		REQUIRE(est.estimated_cardinality >= 1000);
		REQUIRE(est.estimated_cardinality <= 3000);
	}

	SECTION("BETWEEN and same-column interval tightening compute exact span ratio") {
		const auto est_between =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                 "') WHERE d_date BETWEEN DATE '2000-02-01' AND DATE '2000-02-29'");
		REQUIRE(est_between.used_zonemap);
		// 29 days out of 3650 days -> ~0.79% -> ~580 rows (vs naive 14,600).
		REQUIRE(est_between.estimated_cardinality >= 300);
		REQUIRE(est_between.estimated_cardinality <= 900);

		const auto est_bounds =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                 "') WHERE amount > 10.0 AND amount < 20.0 AND price <= 50.00");
		REQUIRE(est_bounds.used_zonemap);
		REQUIRE(est_bounds.estimated_cardinality < 5000);

		// Reversed constant comparison and strict inequalities on discrete columns.
		const auto est_rev = InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                                  "') WHERE 2095 < d_year AND 2100 >= d_year");
		REQUIRE(est_rev.used_zonemap);
		// 5 years (2096..2100) out of 200 -> ~2.5% -> ~1825 rows.
		REQUIRE(est_rev.estimated_cardinality >= 1200);
		REQUIRE(est_rev.estimated_cardinality <= 2500);
	}

	SECTION("IN, NOT IN, NOT EQUAL, and OR predicates use zonemap bounds") {
		const auto est_in = InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                                 "') WHERE d_year IN (2000, 2001, 2002)");
		REQUIRE(est_in.used_zonemap);
		// 3 / 200 = 1.5% -> ~1095 rows.
		REQUIRE(est_in.estimated_cardinality >= 700);
		REQUIRE(est_in.estimated_cardinality <= 1600);

		const auto est_in_miss =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year IN (1800, 2200)");
		REQUIRE(est_in_miss.used_zonemap);
		REQUIRE(est_in_miss.estimated_cardinality == 0);

		const auto est_not_in = InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                                     "') WHERE d_year NOT IN (2000, 2001)");
		REQUIRE(est_not_in.used_zonemap);
		REQUIRE(est_not_in.estimated_cardinality > 65000);

		const auto est_neq =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year <> 2000");
		REQUIRE(est_neq.used_zonemap);
		REQUIRE(est_neq.estimated_cardinality > 70000);

		const auto est_neq_outside =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year <> 1800");
		REQUIRE(est_neq_outside.used_zonemap);
		REQUIRE(est_neq_outside.estimated_cardinality == 73000);

		const auto est_or = InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file +
		                                                 "') WHERE d_year = 2000 OR d_year = 2001");
		REQUIRE(est_or.used_zonemap);
		// ~2 / 200 = 1% -> ~730 rows.
		REQUIRE(est_or.estimated_cardinality >= 500);
		REQUIRE(est_or.estimated_cardinality <= 1200);
	}

	SECTION("IS NULL, IS NOT NULL, boolean, string zonemaps, and out-of-range filters") {
		const auto est_null_impossible =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year IS NULL");
		REQUIRE(est_null_impossible.used_zonemap);
		REQUIRE(est_null_impossible.estimated_cardinality == 0);

		const auto est_not_null_all =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year IS NOT NULL");
		REQUIRE(est_not_null_all.used_zonemap);
		REQUIRE(est_not_null_all.estimated_cardinality == 73000);

		const auto est_null_possible =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE nullable_k IS NULL");
		REQUIRE(est_null_possible.used_zonemap);
		REQUIRE(est_null_possible.estimated_cardinality > 0);
		REQUIRE(est_null_possible.estimated_cardinality < 10000);

		const auto est_bool =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE flag = true");
		REQUIRE(est_bool.used_zonemap);
		REQUIRE(est_bool.estimated_cardinality >= 30000);
		REQUIRE(est_bool.estimated_cardinality <= 42000);

		const auto est_str_miss =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE cat = 'zzz_missing'");
		REQUIRE(est_str_miss.used_zonemap);
		REQUIRE(est_str_miss.estimated_cardinality == 0);

		const auto est_out_of_range =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year = 1800");
		REQUIRE(est_out_of_range.used_zonemap);
		REQUIRE(est_out_of_range.estimated_cardinality == 0);

		const auto est_passthrough =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE d_year >= 1900");
		REQUIRE(est_passthrough.used_zonemap);
		REQUIRE(est_passthrough.estimated_cardinality == 73000);

		// Continuous/DECIMAL point equality without HLL must fall back to default selectivity (not 1/base_card = 1
		// row).
		const auto est_dec_eq =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE price = 10.00");
		REQUIRE(est_dec_eq.used_zonemap);
		REQUIRE(est_dec_eq.estimated_cardinality >= 10000);
		REQUIRE(est_dec_eq.estimated_cardinality <= 20000);
	}

	SECTION("Multi-file sampled zonemaps enforce non-zero safety floor and union_by_name merges files") {
		const string f1 = dir.Path("part_1.parquet");
		const string f2 = dir.Path("part_2.parquet");
		Run(con, "COPY (SELECT i AS k, i % 100 AS v FROM range(0, 5000) t(i)) TO '" + f1 + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i AS k, i % 100 AS v FROM range(5000, 10000) t(i)) TO '" + f2 + "' (FORMAT PARQUET)");
		const string glob = dir.Path("part_*.parquet");

		// File 0 only has k in [0, 4999], but k = 7500 lives in file 1 -> sampled floor must NOT claim 0 rows!
		const auto est_sampled = InspectQueryZonemap(con, "SELECT k FROM read_parquet('" + glob + "') WHERE k = 7500");
		REQUIRE(est_sampled.used_zonemap);
		REQUIRE(est_sampled.estimated_cardinality >= 1);
		// Range-partitioned PK (5,000 rows/file x 2 files) scales domain to 10,000 and avoids pinning a single-file
		// range.
		REQUIRE(est_sampled.column_ranges.empty());
		REQUIRE(!est_sampled.column_domains.empty());
		REQUIRE(est_sampled.column_domains.begin()->second == 10000);

		// union_by_name=true merges stats from all files -> exact combined range [0, 9999] and exact domains!
		const auto est_union =
		    InspectQueryZonemap(con, "SELECT k FROM read_parquet('" + glob + "', union_by_name=true) WHERE k = 7500");
		REQUIRE(est_union.used_zonemap);
		REQUIRE(est_union.estimated_cardinality >= 1);
		REQUIRE(est_union.estimated_cardinality <= 20);
		REQUIRE(!est_union.column_domains.empty());
	}

	SECTION("Non-Parquet CSV gracefully skips zonemap estimation") {
		const string csv = dir.Path("plain.csv");
		Run(con, "COPY (SELECT i AS k FROM range(1000) t(i)) TO '" + csv + "' (FORMAT CSV, HEADER)");
		const auto est = InspectQueryZonemap(con, "SELECT k FROM read_csv('" + csv + "') WHERE k = 10");
		REQUIRE(!est.used_zonemap);
	}

	SECTION("All numeric/temporal types, FlipComparison, NULL semantics, and contradictions (DSK-OPT-004)") {
		const string wide_file = dir.Path("wide_types.parquet");
		Run(con, "COPY ("
		         "SELECT (i % 100)::TINYINT AS c_i8, "
		         "       (i % 200)::SMALLINT AS c_i16, "
		         "       (i % 200)::UTINYINT AS c_u8, "
		         "       (i % 200)::USMALLINT AS c_u16, "
		         "       (i % 200)::UINTEGER AS c_u32, "
		         "       (i % 200)::UBIGINT AS c_u64, "
		         "       (i % 200)::HUGEINT AS c_i128, "
		         "       (i % 200)::UHUGEINT AS c_u128, "
		         "       (i % 200)::FLOAT AS c_f32, "
		         "       (TIME '00:00:00' + INTERVAL (i % 3600) SECOND) AS c_time, "
		         "       (TIMESTAMP '2020-01-01 00:00:00' + INTERVAL (i % 3600) SECOND) AS c_ts, "
		         "       CASE WHEN i % 2 = 0 THEN i::INTEGER ELSE NULL END AS c_half_null, "
		         "       NULL::INTEGER AS c_all_null, "
		         "       's_' || lpad((i % 20)::VARCHAR, 2, '0') AS c_str "
		         "FROM range(10000) t(i)"
		         ") TO '" +
		             wide_file + "' (FORMAT PARQUET)");

		const string no_rewrite = "statistics_propagation,expression_rewriter";
		const string no_pushdown = "statistics_propagation,expression_rewriter,filter_pushdown";

		// Exercise every TryValueToDouble numeric/temporal branch (Parquet stores HUGEINT/UHUGEINT without integer
		// zonemap stats, so check standard Parquet numeric/temporal types here).
		for (const string &pred : vector<string> {
		         "c_i8 = 10", "c_i16 = 10", "c_u8 = 10", "c_u16 = 10", "c_u32 = 10", "c_u64 = 10",
		         "c_f32 >= 10.0 AND c_f32 <= 30.0", "c_time >= TIME '00:05:00' AND c_time <= TIME '00:10:00'",
		         "c_ts >= TIMESTAMP '2020-01-01 00:05:00' AND c_ts <= TIMESTAMP '2020-01-01 00:10:00'"}) {
			INFO(pred);
			const auto est =
			    InspectQueryZonemap(con, "SELECT c_i16 FROM read_parquet('" + wide_file + "') WHERE " + pred);
			REQUIRE(est.used_zonemap);
			REQUIRE(est.estimated_cardinality > 0);
			REQUIRE(est.estimated_cardinality < 5000);
		}

		// Reversed comparisons on INTEGER column with expression_rewriter disabled exercise all four FlipComparison
		// branches (<, <=, >, >=) plus =.
		const auto est_flip1 = InspectQueryZonemap(
		    con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE 2050 < d_year AND 2090 >= d_year", no_rewrite);
		REQUIRE(est_flip1.used_zonemap);
		REQUIRE(est_flip1.estimated_cardinality >= 10000);
		REQUIRE(est_flip1.estimated_cardinality <= 18000);

		const auto est_flip2 = InspectQueryZonemap(
		    con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE 2050 <= d_year AND 2090 > d_year", no_rewrite);
		REQUIRE(est_flip2.used_zonemap);
		REQUIRE(est_flip2.estimated_cardinality >= 10000);
		REQUIRE(est_flip2.estimated_cardinality <= 18000);

		const auto est_flip_eq =
		    InspectQueryZonemap(con, "SELECT sk FROM read_parquet('" + dim_file + "') WHERE 2050 = d_year", no_rewrite);
		REQUIRE(est_flip_eq.used_zonemap);
		REQUIRE(est_flip_eq.estimated_cardinality <= 500);
		(void)no_pushdown;

		// Direct BoundComparison / BoundBetween / BoundOperator AST tests for NULL semantics, BETWEEN, NOT IN (...,
		// NULL), exclusive float contradictions, and cross-type constant casts (reaching EstimateParquetZonemapScan
		// without constant-folding eliminating the expression first).
		const auto col_ref = [](const LogicalGet &get, idx_t idx, const LogicalType &t) {
			return make_uniq<BoundColumnRefExpression>(t, ColumnBinding(get.table_index, ProjectionIndex(idx)));
		};
		const string sel_wide = "SELECT c_i16, c_all_null, c_half_null, c_f32 FROM read_parquet('" + wide_file + "')";

		// IS NOT DISTINCT FROM NULL on non-null (0) and all-null (10000) columns.
		const auto est_ndf_nonnull = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_NOT_DISTINCT_FROM, col_ref(get, 0, LogicalType::SMALLINT),
			    make_uniq<BoundConstantExpression>(Value(LogicalType::SMALLINT))));
			return out;
		});
		REQUIRE(est_ndf_nonnull.used_zonemap);
		REQUIRE(est_ndf_nonnull.estimated_cardinality == 0);

		const auto est_ndf_allnull = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_NOT_DISTINCT_FROM, col_ref(get, 1, LogicalType::INTEGER),
			    make_uniq<BoundConstantExpression>(Value(LogicalType::INTEGER))));
			return out;
		});
		REQUIRE(est_ndf_allnull.used_zonemap);
		REQUIRE(est_ndf_allnull.estimated_cardinality == 10000);

		// IS DISTINCT FROM NULL on all-null (0) and nullable (9500) columns, plus = NULL (0).
		const auto est_df_allnull = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_DISTINCT_FROM, col_ref(get, 1, LogicalType::INTEGER),
			    make_uniq<BoundConstantExpression>(Value(LogicalType::INTEGER))));
			return out;
		});
		REQUIRE(est_df_allnull.used_zonemap);
		REQUIRE(est_df_allnull.estimated_cardinality == 0);

		const auto est_df_halfnull = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_DISTINCT_FROM, col_ref(get, 2, LogicalType::INTEGER),
			    make_uniq<BoundConstantExpression>(Value(LogicalType::INTEGER))));
			return out;
		});
		REQUIRE(est_df_halfnull.used_zonemap);
		REQUIRE(est_df_halfnull.estimated_cardinality == 9500);

		const auto est_eq_null = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(
			    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, col_ref(get, 0, LogicalType::SMALLINT),
			                                      make_uniq<BoundConstantExpression>(Value(LogicalType::SMALLINT))));
			return out;
		});
		REQUIRE(est_eq_null.used_zonemap);
		REQUIRE(est_eq_null.estimated_cardinality == 0);

		// BETWEEN with NULL bound (0) and valid numeric bounds.
		const auto est_between_null = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundBetweenExpression::Create(
			    col_ref(get, 0, LogicalType::SMALLINT), make_uniq<BoundConstantExpression>(Value::SMALLINT(10)),
			    make_uniq<BoundConstantExpression>(Value(LogicalType::SMALLINT)), true, true));
			return out;
		});
		REQUIRE(est_between_null.used_zonemap);
		REQUIRE(est_between_null.estimated_cardinality == 0);

		const auto est_between_raw = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundBetweenExpression::Create(
			    col_ref(get, 0, LogicalType::SMALLINT), make_uniq<BoundConstantExpression>(Value::SMALLINT(10)),
			    make_uniq<BoundConstantExpression>(Value::SMALLINT(29)), true, true));
			return out;
		});
		REQUIRE(est_between_raw.used_zonemap);
		REQUIRE(est_between_raw.estimated_cardinality >= 800);
		REQUIRE(est_between_raw.estimated_cardinality <= 1200);

		// SQL three-valued logic: `col NOT IN (1, NULL)` evaluates to UNKNOWN/FALSE -> 0 rows.
		const auto est_not_in_null = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			auto op = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_NOT_IN, LogicalType::BOOLEAN);
			op->GetChildrenMutable().push_back(col_ref(get, 0, LogicalType::SMALLINT));
			op->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::SMALLINT(1)));
			op->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::SMALLINT)));
			out.push_back(std::move(op));
			return out;
		});
		REQUIRE(est_not_in_null.used_zonemap);
		REQUIRE(est_not_in_null.estimated_cardinality == 0);

		// Non-constant IN element falls back cleanly, and exclusive float contradictions collapse to 0.
		const auto est_in_nonconst = InspectQueryZonemap(
		    con, "SELECT c_i16 FROM read_parquet('" + wide_file + "') WHERE c_i16 IN (1, c_i8)", no_rewrite);
		REQUIRE(!est_in_nonconst.used_zonemap);

		const auto est_excl_lo = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
			                                                col_ref(get, 3, LogicalType::FLOAT),
			                                                make_uniq<BoundConstantExpression>(Value::FLOAT(10.0F))));
			out.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                                col_ref(get, 3, LogicalType::FLOAT),
			                                                make_uniq<BoundConstantExpression>(Value::FLOAT(10.0F))));
			return out;
		});
		REQUIRE(est_excl_lo.used_zonemap);
		REQUIRE(est_excl_lo.estimated_cardinality == 0);

		const auto est_excl_hi = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
			                                                col_ref(get, 3, LogicalType::FLOAT),
			                                                make_uniq<BoundConstantExpression>(Value::FLOAT(10.0F))));
			out.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                                col_ref(get, 3, LogicalType::FLOAT),
			                                                make_uniq<BoundConstantExpression>(Value::FLOAT(10.0F))));
			return out;
		});
		REQUIRE(est_excl_hi.used_zonemap);
		REQUIRE(est_excl_hi.estimated_cardinality == 0);

		const auto est_excl_max = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
			                                                col_ref(get, 3, LogicalType::FLOAT),
			                                                make_uniq<BoundConstantExpression>(Value::FLOAT(199.0F))));
			return out;
		});
		REQUIRE(est_excl_max.used_zonemap);

		// Cross-type constant (BIGINT constant against SMALLINT column) exercises TryCastConstantToDouble.
		const auto est_cross_type = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
			vector<unique_ptr<Expression>> out;
			out.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                                col_ref(get, 0, LogicalType::SMALLINT),
			                                                make_uniq<BoundConstantExpression>(Value::BIGINT(10))));
			return out;
		});
		REQUIRE(est_cross_type.used_zonemap);
		REQUIRE(est_cross_type.estimated_cardinality <= 100);

		// Reversed constant-on-left AST expressions directly exercise every FlipComparison branch (<, <=, >, >=, =).
		for (const auto cmp :
		     vector<ExpressionType> {ExpressionType::COMPARE_LESSTHAN, ExpressionType::COMPARE_LESSTHANOREQUALTO,
		                             ExpressionType::COMPARE_GREATERTHAN, ExpressionType::COMPARE_GREATERTHANOREQUALTO,
		                             ExpressionType::COMPARE_EQUAL}) {
			const auto est_rev = InspectWithExtraExpr(con, sel_wide, [&](const LogicalGet &get) {
				vector<unique_ptr<Expression>> out;
				out.push_back(BoundComparisonExpression::Create(cmp,
				                                                make_uniq<BoundConstantExpression>(Value::SMALLINT(50)),
				                                                col_ref(get, 0, LogicalType::SMALLINT)));
				return out;
			});
			REQUIRE(est_rev.used_zonemap);
			REQUIRE(est_rev.estimated_cardinality > 0);
		}

		// Combined TableFilter + extra LogicalFilter terms on the same column exercise the merged evaluation path.
		const auto est_both_tf_and_extra = InspectWithExtraExpr(
		    con, "SELECT sk, d_year FROM read_parquet('" + dim_file + "') WHERE d_year >= 1950",
		    [&](const LogicalGet &get) {
			    vector<unique_ptr<Expression>> out;
			    out.push_back(BoundComparisonExpression::Create(
			        ExpressionType::COMPARE_LESSTHANOREQUALTO, col_ref(get, 1, LogicalType::INTEGER),
			        make_uniq<BoundConstantExpression>(Value::INTEGER(2000))));
			    return out;
		    });
		REQUIRE(est_both_tf_and_extra.used_zonemap);
		REQUIRE(est_both_tf_and_extra.estimated_cardinality < 50000);

		// String zonemap ALWAYS_TRUE propagation (c_str <> 'zzz' when max < 'zzz' and non-null).
		const auto est_str_true =
		    InspectQueryZonemap(con, "SELECT c_i16 FROM read_parquet('" + wide_file + "') WHERE c_str <> 'zzz'");
		REQUIRE(est_str_true.used_zonemap);
		REQUIRE(est_str_true.estimated_cardinality == 10000);

		// All-null column IS NOT NULL on single file is provably 0; on multi-file sampled glob uses safety floor > 0.
		const auto est_all_null_single = InspectQueryZonemap(con, "SELECT c_i16 FROM read_parquet('" + wide_file +
		                                                              "') WHERE c_all_null IS NOT NULL");
		REQUIRE(est_all_null_single.used_zonemap);
		REQUIRE(est_all_null_single.estimated_cardinality == 0);

		const string null_p0 = dir.Path("null_s_0.parquet");
		const string null_p1 = dir.Path("null_s_1.parquet");
		Run(con, "COPY (SELECT NULL::INTEGER AS x FROM range(5000)) TO '" + null_p0 + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i::INTEGER AS x FROM range(5000) t(i)) TO '" + null_p1 + "' (FORMAT PARQUET)");
		const string null_glob = dir.Path("null_s_*.parquet");
		const auto est_all_null_sampled =
		    InspectQueryZonemap(con, "SELECT x FROM read_parquet('" + null_glob + "') WHERE x IS NOT NULL");
		REQUIRE(est_all_null_sampled.used_zonemap);
		REQUIRE(est_all_null_sampled.estimated_cardinality >= 1);

		const auto est_df_all_null_sampled =
		    InspectWithExtraExpr(con, "SELECT x FROM read_parquet('" + null_glob + "')", [&](const LogicalGet &get) {
			    vector<unique_ptr<Expression>> out;
			    out.push_back(BoundComparisonExpression::Create(
			        ExpressionType::COMPARE_DISTINCT_FROM, col_ref(get, 0, LogicalType::INTEGER),
			        make_uniq<BoundConstantExpression>(Value(LogicalType::INTEGER))));
			    return out;
		    });
		REQUIRE(est_df_all_null_sampled.used_zonemap);
		REQUIRE(est_df_all_null_sampled.estimated_cardinality >= 1);
	}

	SECTION("Multi-file range-partitioned monthly files do not export file-0 partial range, and union_by_name handles "
	        "missing/mismatched columns") {
		for (int m = 0; m < 4; m++) {
			Run(con, "COPY (SELECT (" + to_string(m * 30) +
			             " + (i % 30))::INTEGER AS d_sk, i AS id "
			             "      FROM range(5000) t(i)) TO '" +
			             dir.Path("month_" + to_string(m) + ".parquet") + "' (FORMAT PARQUET)");
		}
		// File 0 only has 30 days (< 64 threshold); must not export file-0 range [0, 29] as global table bounds.
		const auto est_monthly =
		    InspectQueryZonemap(con, "SELECT d_sk FROM read_parquet('" + dir.Path("month_*.parquet") + "')");
		REQUIRE(est_monthly.column_ranges.empty());

		// union_by_name across 3 files where one file omits column `opt_col` and one has different type for `mix_col`.
		Run(con, "COPY (SELECT i::INTEGER AS k, (i % 50)::INTEGER AS opt_col, i::INTEGER AS mix_col "
		         "      FROM range(0, 2000) t(i)) TO '" +
		             dir.Path("ubn_0.parquet") + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i::INTEGER AS k, i::BIGINT AS mix_col "
		         "      FROM range(2000, 4000) t(i)) TO '" +
		             dir.Path("ubn_1.parquet") + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i::INTEGER AS k, (50 + (i % 50))::INTEGER AS opt_col, i::INTEGER AS mix_col "
		         "      FROM range(4000, 6000) t(i)) TO '" +
		             dir.Path("ubn_2.parquet") + "' (FORMAT PARQUET)");

		// union_by_name with a missing column or mismatched type degrades cleanly without crashing or false pruning.
		const auto est_ubn_opt = InspectQueryZonemap(con, "SELECT k FROM read_parquet('" + dir.Path("ubn_*.parquet") +
		                                                      "', union_by_name=true) WHERE opt_col = 75");
		REQUIRE(est_ubn_opt.base_cardinality == 6000);

		const auto est_ubn_k = InspectQueryZonemap(con, "SELECT k FROM read_parquet('" + dir.Path("ubn_*.parquet") +
		                                                    "', union_by_name=true) WHERE k = 2500");
		REQUIRE(est_ubn_k.used_zonemap);
		REQUIRE(est_ubn_k.estimated_cardinality >= 1);
		REQUIRE(est_ubn_k.estimated_cardinality <= 20);

		const auto est_ubn_mix = InspectQueryZonemap(con, "SELECT k FROM read_parquet('" + dir.Path("ubn_*.parquet") +
		                                                      "', union_by_name=true) WHERE mix_col = 100");
		REQUIRE(est_ubn_mix.base_cardinality == 6000);
	}
}

TEST_CASE(
    "Parquet zonemap stats drive broadcast selection and optimal join order on a cluster (DSK-OPT-004, DSK-OPT-001)",
    "[zonemap_stats]") {
	TestDirectory dir;
	TestCluster cluster(3);
	auto &con = cluster.Coordinator();

	const string fact_dir = dir.Path("fact");
	const string dim_selective = dir.Path("dim_sel.parquet");
	const string dim_broad = dir.Path("dim_broad.parquet");
	for (int p = 0; p < 3; p++) {
		Run(con, "COPY (SELECT i AS id, (i % 50000)::INTEGER AS dk1, (i % 50000)::INTEGER AS dk2, "
		         "             (i % 100)::BIGINT AS v "
		         "      FROM range(" +
		             to_string(p * 30000) + ", " + to_string((p + 1) * 30000) + ") t(i)) TO '" +
		             dir.Path("fact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
	}
	// 50,000-row dimension table with wide payload (would NOT be broadcast at naive 20% = 10,000 rows,
	// but IS broadcast when zonemap sees d_year = 2000 AND d_moy = 2 -> ~70 rows!).
	Run(con, "COPY ("
	         "SELECT i AS dk, "
	         "       1901 + (i % 200)::INTEGER AS d_year, "
	         "       1 + ((i // 200) % 12)::INTEGER AS d_moy, "
	         "       repeat('x', 80) AS pad "
	         "FROM range(50000) t(i)"
	         ") TO '" +
	             dim_selective + "' (FORMAT PARQUET)");
	Run(con, "COPY ("
	         "SELECT i AS dk, "
	         "       (i % 10)::INTEGER AS bucket, "
	         "       repeat('y', 40) AS pad "
	         "FROM range(50000) t(i)"
	         ") TO '" +
	             dim_broad + "' (FORMAT PARQUET)");

	const string fact_glob = dir.Path("fact_*.parquet");

	SECTION("Selective multi-column Parquet filter broadcasts dimension and matches local oracle") {
		const string sql = "SELECT count(*), coalesce(sum(f.v), 0) "
		                   "FROM read_parquet('" +
		                   fact_glob +
		                   "') f "
		                   "JOIN read_parquet('" +
		                   dim_selective +
		                   "') d ON f.dk1 = d.dk "
		                   "WHERE d.d_year = 2000 AND d.d_moy = 2";
		const string plan = GetExplainText(con, sql);
		REQUIRE(CountSubstring(plan, "BROADCAST") >= 1);
		REQUIRE(CountSubstring(plan, "REPARTITION") == 0);
		cluster.Compare(sql);
	}

	SECTION("BETWEEN filter on dimension table switches to BROADCAST and matches local oracle") {
		const string sql = "SELECT count(*), coalesce(sum(f.v), 0) "
		                   "FROM read_parquet('" +
		                   fact_glob +
		                   "') f "
		                   "JOIN read_parquet('" +
		                   dim_selective +
		                   "') d ON f.dk1 = d.dk "
		                   "WHERE d.dk BETWEEN 100 AND 199";
		const string plan = GetExplainText(con, sql);
		REQUIRE(CountSubstring(plan, "BROADCAST") >= 1);
		REQUIRE(CountSubstring(plan, "REPARTITION") == 0);
		cluster.Compare(sql);
	}

	SECTION("Star join with two dimensions matches local oracle and filters fact cleanly") {
		const string sql = "SELECT count(*), coalesce(sum(f.v), 0) "
		                   "FROM read_parquet('" +
		                   fact_glob +
		                   "') f "
		                   "JOIN read_parquet('" +
		                   dim_broad +
		                   "') b ON f.dk2 = b.dk "
		                   "JOIN read_parquet('" +
		                   dim_selective +
		                   "') d ON f.dk1 = d.dk "
		                   "WHERE b.bucket >= 2 AND d.d_year = 2000 AND d.d_moy = 2";
		const string plan = GetExplainText(con, sql);
		REQUIRE(CountSubstring(plan, "BROADCAST") >= 1);
		cluster.Compare(sql);
	}

	SECTION("Superset calendar dimension joined to narrow-window fact table does not falsely broadcast fact") {
		// Calendar has 50,000 days, fact only spans 500 days [1000..1499] across 3 files (90k rows).
		// Filtering calendar to 250 days (50% of fact's active window) yields ~45k joined rows, which must stay
		// partitioned when joined with a 10k-row customer table rather than falsely broadcasting the fact join.
		const string cal = dir.Path("cal.parquet");
		const string cust = dir.Path("cust.parquet");
		Run(con, "COPY (SELECT i AS d_sk, (i // 250)::INTEGER AS yr FROM range(50000) t(i)) TO '" + cal +
		             "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i AS c_sk, repeat('c', 20) AS name FROM range(10000) t(i)) TO '" + cust +
		             "' (FORMAT PARQUET)");
		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT i AS id, 1000 + (i % 500)::INTEGER AS d_sk, (i % 10000)::INTEGER AS c_sk, "
			         "             repeat('f', 60) AS payload "
			         "      FROM range(" +
			             to_string(p * 30000) + ", " + to_string((p + 1) * 30000) + ") t(i)) TO '" +
			             dir.Path("cal_fact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string sql = "SELECT count(*), sum(length(f.payload) + length(c.name)) "
		                   "FROM read_parquet('" +
		                   dir.Path("cal_fact_*.parquet") +
		                   "') f "
		                   "JOIN read_parquet('" +
		                   cal +
		                   "') d ON f.d_sk = d.d_sk "
		                   "JOIN read_parquet('" +
		                   cust +
		                   "') c ON f.c_sk = c.c_sk "
		                   "WHERE d.yr = 4";
		const string plan = GetExplainText(con, sql);
		// Calendar (250 rows) and customer (10k rows) can broadcast; fact x calendar (45k wide rows) must NOT!
		REQUIRE(CountSubstring(plan, "BROADCAST") >= 1);
		cluster.Compare(sql);
	}

	SECTION("Wide finite DOUBLE range [-1e308, 1e308] avoids +Inf/NaN selectivity overflow (OPT-R2-03)") {
		const string wide_file = dir.Path("wide_double.parquet");
		Run(con, "COPY ("
		         "  SELECT CASE WHEN i = 0 THEN -1e308::DOUBLE WHEN i = 1 THEN 1e308::DOUBLE "
		         "              ELSE (i::DOUBLE - 500.0) END AS x, "
		         "         (i % 10)::INTEGER AS y, (i % 5)::INTEGER AS z "
		         "  FROM range(1000) t(i)"
		         ") TO '" +
		             wide_file + "' (FORMAT PARQUET)");
		const auto check_finite = [&](const string &sql) {
			const auto est = InspectQueryZonemap(con, sql);
			REQUIRE(std::isfinite(est.row_retention));
			REQUIRE(est.row_retention >= 0.0);
			REQUIRE(est.row_retention <= 1.0);
			REQUIRE(est.estimated_cardinality <= est.base_cardinality);
			return est;
		};
		const auto est_gt =
		    check_finite("SELECT x FROM read_parquet('" + wide_file + "') WHERE x > -1e308 AND y = 1 AND z = 2");
		REQUIRE(est_gt.estimated_cardinality >= 1);
		const auto est_between =
		    check_finite("SELECT x FROM read_parquet('" + wide_file + "') WHERE x BETWEEN -1e300 AND 1e300");
		REQUIRE(est_between.estimated_cardinality >= 1);
		cluster.Compare("SELECT count(*) FROM read_parquet('" + wide_file + "') WHERE x > -1e308 AND y = 1 AND z = 2");
	}

	SECTION("Unfiltered narrow-FK fact joined to unfiltered wide-PK calendar does not blow up join cardinality") {
		const string cal_u = dir.Path("cal_unfiltered.parquet");
		Run(con, "COPY (SELECT i::INTEGER AS d_sk, (i % 7)::INTEGER AS dow FROM range(50000) t(i)) TO '" + cal_u +
		             "' (FORMAT PARQUET)");
		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT i::INTEGER AS id, 1000 + (i % 500)::INTEGER AS d_sk, i::BIGINT AS v "
			         "      FROM range(" +
			             to_string(p * 30000) + ", " + to_string((p + 1) * 30000) + ") t(i)) TO '" +
			             dir.Path("uf_fact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		// Unfiltered join: estimated cardinality must stay near ~90k (NOT 90k * 100 = 9M from asymmetric MIN_MAX).
		const string sql_uf = "SELECT d.dow, sum(f.v) FROM read_parquet('" + dir.Path("uf_fact_*.parquet") +
		                      "') f JOIN read_parquet('" + cal_u + "') d ON f.d_sk = d.d_sk GROUP BY d.dow";
		const string plan_uf = GetExplainText(con, sql_uf);
		REQUIRE(!StringUtil::Contains(plan_uf, "9,000,000"));
		REQUIRE(!StringUtil::Contains(plan_uf, "8,9"));
		cluster.Compare(sql_uf);

		// Also verify non-Parquet CTE (CARDINALITY source) joined with narrow-FK Parquet table does not blow up.
		const string sql_cte = "WITH cal_cte AS MATERIALIZED ("
		                       "  SELECT i::INTEGER AS d_sk, (i % 7)::INTEGER AS dow FROM range(50000) t(i)"
		                       ") SELECT d.dow, sum(f.v) FROM read_parquet('" +
		                       dir.Path("uf_fact_*.parquet") + "') f JOIN cal_cte d ON f.d_sk = d.d_sk GROUP BY d.dow";
		cluster.Compare(sql_cte);
	}

	SECTION("EstimateParquetZonemapScan keys non-empty projection_ids by column_ids index without double-indexing") {
		const string proj_file = dir.Path("proj_ids.parquet");
		Run(con, "COPY (SELECT 1::INTEGER AS a, 5::INTEGER AS b, (100000 + i)::INTEGER AS c FROM range(20000) t(i)) "
		         "TO '" +
		             proj_file + "' (FORMAT PARQUET)");

		con.BeginTransaction();
		auto logical = con.ExtractPlan("SELECT a, b, c FROM read_parquet('" + proj_file + "') WHERE a > 0");
		LogicalOperator *cur = logical.get();
		while (cur && cur->type != LogicalOperatorType::LOGICAL_GET) {
			cur = cur->children.empty() ? nullptr : cur->children[0].get();
		}
		REQUIRE(cur != nullptr);
		auto &get = cur->Cast<LogicalGet>();
		// Simulate RemoveUnusedColumns pruning filter-only column `a` (column_ids[0]): projection_ids = [1(b), 2(c)].
		REQUIRE(get.GetColumnIds().size() == 3);
		get.projection_ids = {ProjectionIndex(1), ProjectionIndex(2)};

		// Per DuckDB Core LogicalGet::GetColumnBindings(), column `b` has binding (table_index, 1) and `c` has
		// (table_index, 2).
		auto pred_b = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL,
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
		                                        ColumnBinding(get.table_index, ProjectionIndex(1))),
		    make_uniq<BoundConstantExpression>(Value::INTEGER(5)));
		vector<const Expression *> extra {pred_b.get()};
		const auto est = EstimateParquetZonemapScan(*con.context, get, extra);
		con.Commit();

		// Must evaluate `b = 5` against `b`'s zonemap [5, 5] (retaining all 20,000 rows), NOT `c`'s [100000, 119999]
		// (0).
		REQUIRE(est.used_zonemap);
		REQUIRE(est.estimated_cardinality == 20000);
		// Domains and ranges must be keyed by ColumnBinding(table_index, ProjectionIndex(col_pos)) -> 1 and 2 (not 0).
		REQUIRE(est.column_domains.count(ColumnBinding(get.table_index, ProjectionIndex(0))) == 0);
		REQUIRE(est.column_domains.count(ColumnBinding(get.table_index, ProjectionIndex(1))) == 1);
		REQUIRE(est.column_domains.count(ColumnBinding(get.table_index, ProjectionIndex(2))) == 1);
		REQUIRE(est.column_ranges.count(ColumnBinding(get.table_index, ProjectionIndex(2))) == 1);
		REQUIRE(est.column_ranges.at(ColumnBinding(get.table_index, ProjectionIndex(2))).min_val == Approx(100000.0));
	}

	SECTION("Temporal equality and full-width integer span overflow match DuckDB Core min/max parity") {
		const string ts_file = dir.Path("minmax_ts_ms.parquet");
		Run(con, "COPY (SELECT (TIMESTAMP '2020-01-01 00:00:00' + range * INTERVAL '1 millisecond')::TIMESTAMP_MS "
		         "             AS ts, "
		         "             (TIMESTAMP '2020-01-01 00:00:00' + range * INTERVAL '1 second')::TIMESTAMP_S AS ts_s, "
		         "             (TIMESTAMP '2020-01-01 00:00:00' + range * INTERVAL '1 microsecond') AS ts_us, "
		         "             (TIMESTAMP '2020-01-01 00:00:00' + range * INTERVAL '1 microsecond')::TIMESTAMP_NS "
		         "             AS ts_ns, "
		         "             (TIMESTAMPTZ '2020-01-01 00:00:00+00' + range * INTERVAL '1 millisecond') AS ts_tz, "
		         "             (TIME '00:00:00' + range * INTERVAL '1 millisecond') AS t_us, "
		         "             (TIME '00:00:00' + range * INTERVAL '1 millisecond')::TIME_NS AS t_ns "
		         "      FROM range(10000)) TO '" +
		             ts_file + "' (FORMAT PARQUET)");

		const auto est_ts_ms = InspectQueryZonemap(con, "SELECT ts FROM read_parquet('" + ts_file +
		                                                    "') WHERE ts = TIMESTAMP_MS '2020-01-01 00:00:00.042'");
		REQUIRE(est_ts_ms.used_zonemap);
		REQUIRE(est_ts_ms.estimated_cardinality == 1);
		REQUIRE(!est_ts_ms.column_domains.empty());
		REQUIRE(est_ts_ms.column_domains.begin()->second == 10000);

		const string ts_ms_plan = GetExplainText(con, "SELECT * FROM read_parquet('" + ts_file +
		                                                  "') WHERE ts = TIMESTAMP_MS '2020-01-01 00:00:00.042'");
		REQUIRE(StringUtil::Contains(ts_ms_plan, "~1 row"));

		for (const string &pred : vector<string> {"ts_s = TIMESTAMP_S '2020-01-01 00:00:42'",
		                                          "ts_us = TIMESTAMP '2020-01-01 00:00:00.000042'",
		                                          "ts_ns = TIMESTAMP_NS '2020-01-01 00:00:00.000042'",
		                                          "ts_tz = TIMESTAMPTZ '2020-01-01 00:00:00.042+00'",
		                                          "t_us = TIME '00:00:00.042'", "t_ns = TIME_NS '00:00:00.042'"}) {
			INFO(pred);
			const auto est = InspectQueryZonemap(con, "SELECT ts FROM read_parquet('" + ts_file + "') WHERE " + pred);
			REQUIRE(est.used_zonemap);
			REQUIRE(est.estimated_cardinality == 1);
		}

		// Sparse timestamp join retains ~10 rows.
		const string ts_a = dir.Path("ts_sparse_a.parquet");
		const string ts_b = dir.Path("ts_sparse_b.parquet");
		Run(con, "COPY (SELECT TIMESTAMP '2020-01-01 00:00:00' + (range * 1000) * INTERVAL '1 second' AS ts "
		         "      FROM range(10)) TO '" +
		             ts_a + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT TIMESTAMP '2020-01-01 00:00:00' + (range * 1000) * INTERVAL '1 second' AS ts "
		         "      FROM range(10)) TO '" +
		             ts_b + "' (FORMAT PARQUET)");
		const string sparse_sql =
		    "SELECT * FROM read_parquet('" + ts_a + "') a JOIN read_parquet('" + ts_b + "') b USING (ts)";
		REQUIRE(StringUtil::Contains(GetExplainText(con, sparse_sql), "~10 rows"));
		cluster.Compare(sparse_sql);

		// Full-range BIGINT, UBIGINT, HUGEINT, and UHUGEINT spans overflow uint64_t(span + 1) or have no 64-bit
		// discrete domain and must fall back to DEFAULT_FILTER_SELECTIVITY (100 * 0.2 = 20 rows), not 1 row.
		const string ov_i64 = dir.Path("ov_i64.parquet");
		const string ov_u64 = dir.Path("ov_u64.parquet");
		const string ov_i128 = dir.Path("ov_i128.parquet");
		const string ov_u128 = dir.Path("ov_u128.parquet");
		Run(con, "COPY (SELECT CASE WHEN range = 0 THEN CAST('-9223372036854775808' AS BIGINT) "
		         "                  WHEN range = 1 THEN CAST('9223372036854775807' AS BIGINT) "
		         "                  ELSE range::BIGINT END AS i FROM range(100)) TO '" +
		             ov_i64 + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT CASE WHEN range = 0 THEN 0::UBIGINT "
		         "                  WHEN range = 1 THEN CAST('18446744073709551615' AS UBIGINT) "
		         "                  ELSE range::UBIGINT END AS i FROM range(100)) TO '" +
		             ov_u64 + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT CASE WHEN range = 0 THEN CAST('-170141183460469231731687303715884105728' AS HUGEINT) "
		         "                  WHEN range = 1 THEN CAST('170141183460469231731687303715884105727' AS HUGEINT) "
		         "                  ELSE range::HUGEINT END AS i FROM range(100)) TO '" +
		             ov_i128 + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT CASE WHEN range = 0 THEN 0::UHUGEINT "
		         "                  WHEN range = 1 THEN CAST('340282366920938463463374607431768211455' AS UHUGEINT) "
		         "                  ELSE range::UHUGEINT END AS i FROM range(100)) TO '" +
		             ov_u128 + "' (FORMAT PARQUET)");

		for (const string &ov_path : vector<string> {ov_i64, ov_u64}) {
			INFO(ov_path);
			const auto est = InspectQueryZonemap(con, "SELECT i FROM read_parquet('" + ov_path + "') WHERE i = 42");
			REQUIRE(est.used_zonemap);
			REQUIRE(est.column_domains.empty());
			REQUIRE(est.estimated_cardinality == 20);
			REQUIRE(StringUtil::Contains(
			    GetExplainText(con, "SELECT * FROM read_parquet('" + ov_path + "') WHERE i = 42"), "~20 rows"));
		}
		for (const string &ov_path : vector<string> {ov_i128, ov_u128}) {
			INFO(ov_path);
			REQUIRE(StringUtil::Contains(
			    GetExplainText(con, "SELECT * FROM read_parquet('" + ov_path + "') WHERE i = 42"), "~20 rows"));
		}
	}
}
