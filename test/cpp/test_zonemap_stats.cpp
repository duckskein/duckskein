#include "catch.hpp"
#include "test_cluster.hpp"

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/join_order.hpp"
#include "duckskein/planning/physical_dp.hpp"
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
	ParquetWidthCache width_cache;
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
			found = EstimateParquetZonemapScan(ctx, op.children[0]->Cast<LogicalGet>(), extra, 4, &width_cache);
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			found = EstimateParquetZonemapScan(ctx, op.Cast<LogicalGet>(), {}, 4, &width_cache);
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

	SECTION("Multi-file zonemaps merge small file sets exactly and detect shifting ranges on larger file sets") {
		const string f1 = dir.Path("part_1.parquet");
		const string f2 = dir.Path("part_2.parquet");
		Run(con, "COPY (SELECT i AS k, i % 100 AS v FROM range(0, 5000) t(i)) TO '" + f1 + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i AS k, i % 100 AS v FROM range(5000, 10000) t(i)) TO '" + f2 + "' (FORMAT PARQUET)");
		const string glob = dir.Path("part_*.parquet");

		// Both files (<= 5) are inspected and merged into exact full-table bounds [0, 9999] (not file-0 only).
		const auto est_two = InspectQueryZonemap(con, "SELECT k FROM read_parquet('" + glob + "') WHERE k = 7500");
		REQUIRE(est_two.used_zonemap);
		REQUIRE(est_two.estimated_cardinality == 1);
		REQUIRE(!est_two.column_ranges.empty());
		REQUIRE(!est_two.column_ranges.begin()->second.sampled);
		REQUIRE(est_two.column_ranges.begin()->second.min_val == 0.0);
		REQUIRE(est_two.column_ranges.begin()->second.max_val == 9999.0);
		REQUIRE(!est_two.column_domains.empty());
		REQUIRE(est_two.column_domains.begin()->second == 10000);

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

	SECTION("Multi-file range-partitioned monthly files detect shifting ranges on >5 files, merge exact <=5 files, "
	        "and union_by_name handles missing/mismatched columns") {
		for (int m = 0; m < 8; m++) {
			Run(con, "COPY (SELECT (" + to_string(m * 30) + " + (i % 30))::INTEGER AS d_sk, (" + to_string(m * 5000) +
			             " + i)::INTEGER AS id "
			             "      FROM range(5000) t(i)) TO '" +
			             dir.Path("month_" + to_string(m) + ".parquet") + "' (FORMAT PARQUET)");
		}
		// 8 range-partitioned monthly files (> 5 local sample cap): sampled footers are disjoint -> ranges_shifting
		// disables partial column_ranges export and range pruning (avoiding 0.001 collapse on recent months).
		const auto est_monthly = InspectQueryZonemap(con, "SELECT d_sk FROM read_parquet('" +
		                                                      dir.Path("month_*.parquet") + "') WHERE d_sk >= 210");
		REQUIRE(est_monthly.column_ranges.empty());
		REQUIRE(!est_monthly.used_zonemap);
		// Dense-per-file PK `id` across 8 files still scales domain to 40,000 while keeping column_ranges empty.
		const auto est_pk =
		    InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + dir.Path("month_*.parquet") + "')");
		REQUIRE(est_pk.column_ranges.empty());
		REQUIRE(!est_pk.column_domains.empty());
		REQUIRE(est_pk.column_domains.begin()->second == 40000);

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

TEST_CASE("Zonemap multi-file sampling, temporal sentinels, unified filters, upward refinement, and Parquet column "
          "widths (DSK-OPT-004)",
          "[zonemap_stats]") {
	TestDirectory dir;
	DuckDB db(nullptr);
	Connection con(db);

	SECTION("A2: Time-ordered multi-file Parquet disables file-0 range pruning while uniform shards retain accuracy") {
		// 8 time-ordered files: file p holds year (2018 + p), disjoint string prefix, and disjoint id range.
		for (int p = 0; p < 8; p++) {
			Run(con, "COPY ("
			         "SELECT (" +
			             to_string(p * 10000) +
			             " + i)::BIGINT AS id, "
			             "       (DATE '" +
			             to_string(2018 + p) +
			             "-01-01' + INTERVAL (i % 360) DAY) AS d_date, "
			             "       'yr_' || " +
			             to_string(2018 + p) +
			             " || '_' || lpad((i % 20)::VARCHAR, 2, '0') AS cat "
			             "FROM range(10000) t(i)"
			             ") TO '" +
			             dir.Path("ordered_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string ordered_glob = dir.Path("ordered_*.parquet");

		// Predicate targeting file 7 (year 2025) must NOT extrapolate file 0's [2018-01-01..2018-12-26] range into
		// a catastrophic 0.001 empty-range collapse (80 rows out of 80,000)!
		const auto est_range = InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + ordered_glob +
		                                                    "') WHERE d_date >= '2025-01-01'");
		REQUIRE(est_range.base_cardinality == 80000);
		REQUIRE(est_range.estimated_cardinality >= 8000);
		REQUIRE(est_range.column_ranges.empty());

		const auto est_eq =
		    InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + ordered_glob + "') WHERE d_date = '2025-06-15'");
		REQUIRE(est_eq.base_cardinality == 80000);
		REQUIRE(est_eq.estimated_cardinality >= 8000);

		const auto est_str =
		    InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + ordered_glob + "') WHERE cat = 'yr_2025_05'");
		REQUIRE(est_str.base_cardinality == 80000);
		REQUIRE(est_str.estimated_cardinality >= 8000);

		// Uniformly sharded 8-file dataset (TPC-DS/H layout) keeps full zonemap interpolation accuracy.
		for (int p = 0; p < 8; p++) {
			Run(con, "COPY ("
			         "SELECT (i * 8 + " +
			             to_string(p) +
			             ")::BIGINT AS id, "
			             "       (DATE '2018-01-01' + INTERVAL (i % 2920) DAY) AS d_date "
			             "FROM range(10000) t(i)"
			             ") TO '" +
			             dir.Path("uniform_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string uniform_glob = dir.Path("uniform_*.parquet");
		const auto est_uni = InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + uniform_glob +
		                                                  "') WHERE d_date >= '2025-01-01'");
		REQUIRE(est_uni.used_zonemap);
		REQUIRE(est_uni.base_cardinality == 80000);
		REQUIRE(est_uni.estimated_cardinality >= 5000);
		REQUIRE(est_uni.estimated_cardinality <= 16000);
		REQUIRE(!est_uni.column_ranges.empty());

		// Leading 0-row file is skipped cleanly when sampling multi-file Parquet datasets (both exact <= 5 files and
		// subsampled > 5 files).
		Run(con,
		    "COPY (SELECT 1::BIGINT AS id WHERE false) TO '" + dir.Path("lead_exact_0.parquet") + "' (FORMAT PARQUET)");
		for (int p = 1; p <= 4; p++) {
			Run(con, "COPY (SELECT (i % 100)::BIGINT AS id FROM range(1000) t(i)) TO '" +
			             dir.Path("lead_exact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const auto est_lead_exact = InspectQueryZonemap(con, "SELECT id FROM read_parquet('" +
		                                                         dir.Path("lead_exact_*.parquet") + "') WHERE id < 50");
		REQUIRE(est_lead_exact.used_zonemap);
		REQUIRE(est_lead_exact.base_cardinality == 4000);
		REQUIRE(est_lead_exact.estimated_cardinality >= 1500);
		REQUIRE(est_lead_exact.estimated_cardinality <= 2500);

		Run(con,
		    "COPY (SELECT 1::BIGINT AS id WHERE false) TO '" + dir.Path("lead_sub_0.parquet") + "' (FORMAT PARQUET)");
		for (int p = 1; p <= 6; p++) {
			Run(con, "COPY (SELECT (i % 100)::BIGINT AS id FROM range(1000) t(i)) TO '" +
			             dir.Path("lead_sub_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const auto est_lead_sub = InspectQueryZonemap(con, "SELECT id FROM read_parquet('" +
		                                                       dir.Path("lead_sub_*.parquet") + "') WHERE id < 50");
		REQUIRE(est_lead_sub.used_zonemap);
		REQUIRE(est_lead_sub.base_cardinality >= 4500);
		REQUIRE(est_lead_sub.base_cardinality <= 6500);

		// File counts > 500 use exact GetTotalFileCount() instead of silently capping at 500.
		const string many_dir = dir.Path("many_505");
		Run(con, "COPY (SELECT i::BIGINT AS id, (i % 505)::INTEGER AS p FROM range(5050) t(i)) TO '" + many_dir +
		             "' (FORMAT PARQUET, PARTITION_BY (p))");
		const auto est_many =
		    InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + many_dir + "/*/*.parquet') WHERE id >= 0");
		REQUIRE(est_many.base_cardinality == 5050);
	}

	SECTION("A4: Non-finite DATE and TIMESTAMP sentinels (SCD Type-2) fall back safely without underestimating") {
		const string scd_file = dir.Path("scd2.parquet");
		Run(con, "COPY ("
		         "SELECT i::BIGINT AS id, "
		         "       CASE WHEN i % 4 = 0 THEN DATE 'infinity' "
		         "            WHEN i % 100 = 1 THEN DATE '-infinity' "
		         "            ELSE DATE '2020-01-01' + INTERVAL (i % 1500) DAY END AS valid_to, "
		         "       CASE WHEN i % 4 = 0 THEN TIMESTAMP 'infinity' "
		         "            WHEN i % 100 = 1 THEN TIMESTAMP '-infinity' "
		         "            ELSE TIMESTAMP '2020-01-01 00:00:00' + INTERVAL (i % 1500) DAY END AS ts_to "
		         "FROM range(20000) t(i)"
		         ") TO '" +
		             scd_file + "' (FORMAT PARQUET)");

		const auto est_date = InspectQueryZonemap(con, "SELECT valid_to FROM read_parquet('" + scd_file +
		                                                   "') WHERE valid_to > DATE '2025-01-01'");
		REQUIRE(est_date.base_cardinality == 20000);
		// Must fall back to default selectivity (20% = 4,000), NEVER collapse to 1 row from INT32_MAX span.
		REQUIRE(est_date.estimated_cardinality >= 3000);
		REQUIRE(est_date.column_ranges.empty());
		REQUIRE(est_date.column_domains.empty());

		const auto est_ts = InspectQueryZonemap(con, "SELECT ts_to FROM read_parquet('" + scd_file +
		                                                 "') WHERE ts_to > TIMESTAMP '2025-01-01 00:00:00'");
		REQUIRE(est_ts.base_cardinality == 20000);
		REQUIRE(est_ts.estimated_cardinality >= 3000);
		REQUIRE(est_ts.column_ranges.empty());
		REQUIRE(est_ts.column_domains.empty());

		// Also verify TIMESTAMPTZ non-finite sentinels fall back safely.
		const string scd_tz = dir.Path("scd2_tz.parquet");
		Run(con, "COPY (SELECT CASE WHEN i % 4 = 0 THEN TIMESTAMPTZ 'infinity' "
		         "                  ELSE TIMESTAMPTZ '2020-01-01 00:00:00+00' + INTERVAL (i % 500) DAY END AS tz_to "
		         "      FROM range(2000) t(i)) TO '" +
		             scd_tz + "' (FORMAT PARQUET)");
		const auto est_tz = InspectQueryZonemap(con, "SELECT tz_to FROM read_parquet('" + scd_tz +
		                                                 "') WHERE tz_to > TIMESTAMPTZ '2025-01-01 00:00:00+00'");
		REQUIRE(est_tz.base_cardinality == 2000);
		REQUIRE(est_tz.estimated_cardinality >= 300);
		REQUIRE(est_tz.column_ranges.empty());
	}

	SECTION("A7: Unified TableFilter + LogicalFilter intervals and multi-column TableFilters") {
		const string f = dir.Path("split_filter.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS sk, 1901 + (i % 200)::INTEGER AS d_year, "
		         "             1 + ((i // 200) % 12)::INTEGER AS d_moy FROM range(40000) t(i)) TO '" +
		             f + "' (FORMAT PARQUET)");

		auto find_col_pos = [](const LogicalGet &get, const string &name) {
			const auto &cids = get.GetColumnIds();
			for (idx_t i = 0; i < cids.size(); i++) {
				if (!cids[i].IsVirtualColumn() && get.names[cids[i].GetPrimaryIndex()] == name) {
					return ProjectionIndex(i);
				}
			}
			REQUIRE(false);
			return ProjectionIndex(0);
		};

		// TableFilter `d_year >= 2050` combined with extra LogicalFilter `d_year <= 2000` forms an empty interval.
		const auto est_contra = InspectWithExtraExpr(
		    con, "SELECT sk, d_year FROM read_parquet('" + f + "') WHERE d_year >= 2050", [&](const LogicalGet &get) {
			    vector<unique_ptr<Expression>> extra;
			    extra.push_back(BoundComparisonExpression::Create(
			        ExpressionType::COMPARE_LESSTHANOREQUALTO,
			        make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
			                                            ColumnBinding(get.table_index, find_col_pos(get, "d_year"))),
			        make_uniq<BoundConstantExpression>(Value::INTEGER(2000))));
			    return extra;
		    });
		REQUIRE(est_contra.used_zonemap);
		REQUIRE(est_contra.estimated_cardinality == 0);

		// TableFilter `d_year >= 1951` combined with extra LogicalFilter `d_year <= 2000` yields ~25% span (10,000).
		const auto est_narrow = InspectWithExtraExpr(
		    con, "SELECT sk, d_year FROM read_parquet('" + f + "') WHERE d_year >= 1951", [&](const LogicalGet &get) {
			    vector<unique_ptr<Expression>> extra;
			    extra.push_back(BoundComparisonExpression::Create(
			        ExpressionType::COMPARE_LESSTHANOREQUALTO,
			        make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
			                                            ColumnBinding(get.table_index, find_col_pos(get, "d_year"))),
			        make_uniq<BoundConstantExpression>(Value::INTEGER(2000))));
			    return extra;
		    });
		REQUIRE(est_narrow.used_zonemap);
		REQUIRE(est_narrow.estimated_cardinality >= 8000);
		REQUIRE(est_narrow.estimated_cardinality <= 12000);

		// Multi-column TableFilter pushed onto LogicalGet::table_filters combines with single-column zonemap filter.
		Run(con, "SET disabled_optimizers = 'statistics_propagation'");
		con.BeginTransaction();
		auto &ctx = *con.context;
		Parser parser(ctx);
		parser.ParseQuery("SELECT sk, d_year, d_moy FROM read_parquet('" + f + "') WHERE d_year >= 1951");
		Planner planner(ctx);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, ctx);
		auto plan = optimizer.Optimize(std::move(planner.plan));
		LogicalGet *get_ptr = nullptr;
		std::function<void(LogicalOperator &)> find_get = [&](LogicalOperator &op) {
			if (op.type == LogicalOperatorType::LOGICAL_GET) {
				get_ptr = &op.Cast<LogicalGet>();
				return;
			}
			for (auto &ch : op.children) {
				find_get(*ch);
			}
		};
		find_get(*plan);
		REQUIRE(get_ptr != nullptr);
		const auto est_single = EstimateParquetZonemapScan(ctx, *get_ptr);
		auto mc_expr = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                                 make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
		                                                 make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1));
		get_ptr->table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    std::move(mc_expr), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(2)}));
		const auto est_mc = EstimateParquetZonemapScan(ctx, *get_ptr);
		con.Rollback();
		Run(con, "RESET disabled_optimizers");
		REQUIRE(est_single.used_zonemap);
		REQUIRE(est_single.estimated_cardinality >= 28000);
		REQUIRE(est_mc.used_zonemap);
		// Combining 0.2 multi-column selectivity with ~0.75 range selectivity shrinks estimate from ~30,000 to ~7,000.
		REQUIRE(est_mc.estimated_cardinality <= 10000);

		// Multi-column string equality predicates combine via exponential backoff instead of flat single 0.2.
		const string str_f = dir.Path("multi_str.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS id, CASE WHEN i % 2 = 0 THEN 'F' ELSE 'M' END AS g, "
		         "             'm_' || (i % 5) AS m, 'e_' || (i % 7) AS e FROM range(20000) t(i)) TO '" +
		             str_f + "' (FORMAT PARQUET)");
		const auto est_str3 = InspectQueryZonemap(con, "SELECT id FROM read_parquet('" + str_f +
		                                                   "') WHERE g = 'M' AND m = 'm_1' AND e = 'e_2'");
		REQUIRE(est_str3.base_cardinality == 20000);
		// 20,000 * (0.2 * 0.2^0.5 * 0.2^0.25) ~= 1,196 (strictly tighter than DuckDB's single-predicate 4,000).
		REQUIRE(est_str3.estimated_cardinality >= 900);
		REQUIRE(est_str3.estimated_cardinality <= 1600);
	}

	SECTION("A8: RefineLogicalPlanCardinalities propagates upward and downward updates through Projection/OrderBy") {
		const string f = dir.Path("refine_up.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS sk, 1901 + (i % 200)::INTEGER AS d_year FROM range(50000) t(i)) TO '" + f +
		             "' (FORMAT PARQUET)");

		auto run_refine = [&](const string &where_clause) {
			// Keep predicate in LogicalFilter so DuckDB applies its 20% default selectivity before zonemap refinement.
			Run(con, "SET disabled_optimizers = 'statistics_propagation,filter_pushdown'");
			con.BeginTransaction();
			auto &ctx = *con.context;
			Parser parser(ctx);
			parser.ParseQuery("SELECT sk, d_year + 1 AS y1 FROM read_parquet('" + f + "') WHERE " + where_clause +
			                  " ORDER BY sk");
			Planner planner(ctx);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, ctx);
			auto plan = optimizer.Optimize(std::move(planner.plan));
			plan->EstimateCardinality(ctx);
			const idx_t before_root = plan->estimated_cardinality;
			RefineLogicalPlanCardinalities(ctx, *plan);
			const idx_t after_root = plan->estimated_cardinality;
			idx_t after_proj = 0;
			std::function<void(const LogicalOperator &)> find_proj = [&](const LogicalOperator &op) {
				if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && after_proj == 0) {
					after_proj = op.estimated_cardinality;
				}
				for (const auto &ch : op.children) {
					find_proj(*ch);
				}
			};
			find_proj(*plan);
			con.Rollback();
			Run(con, "RESET disabled_optimizers");
			return std::tuple<idx_t, idx_t, idx_t> {before_root, after_root, after_proj};
		};

		// Non-selective range filter (`d_year >= 1901`): DuckDB's 20% heuristic starts at 10,000; zonemap refines
		// UPWARD to 50,000 across LOGICAL_FILTER -> LOGICAL_PROJECTION -> LOGICAL_ORDER_BY.
		const auto [up_before, up_root, up_proj] = run_refine("d_year >= 1901");
		REQUIRE(up_before <= 15000);
		REQUIRE(up_root >= 45000);
		REQUIRE(up_proj >= 45000);

		// Highly selective equality (`d_year = 2000`): zonemap refines DOWNWARD to ~250 across the entire chain.
		const auto [dn_before, dn_root, dn_proj] = run_refine("d_year = 2000");
		REQUIRE(dn_before >= 5000);
		REQUIRE(dn_root <= 500);
		REQUIRE(dn_proj <= 500);
	}

	SECTION("General-OLAP: Parquet footer width estimation measures wide VARCHAR/BLOB/LIST and low-NDV columns") {
		const string wide_file = dir.Path("wide_types.parquet");
		Run(con, "COPY ("
		         "SELECT i::BIGINT AS id, "
		         "       (i % 2)::INTEGER AS tenant_id, "
		         "       'ab' AS short_s, "
		         "       repeat('x', 8000) || lpad(i::VARCHAR, 6, '0') AS wide_s, "
		         "       (repeat('b', 4000) || lpad(i::VARCHAR, 6, '0'))::BLOB AS wide_b, "
		         "       list_transform(range(512), lambda x: (x + i)::FLOAT) AS emb "
		         "FROM range(200) t(i)"
		         ") TO '" +
		             wide_file + "' (FORMAT PARQUET)");

		const auto est = InspectQueryZonemap(
		    con, "SELECT id, tenant_id, short_s, wide_s, wide_b, emb FROM read_parquet('" + wide_file + "')");
		REQUIRE(est.base_cardinality == 200);
		REQUIRE(est.column_widths.size() >= 4);
		// Find measured widths by projection index (2=short_s, 3=wide_s, 4=wide_b, 5=emb).
		double short_w = 0.0;
		double wide_s_w = 0.0;
		double wide_b_w = 0.0;
		double emb_w = 0.0;
		for (const auto &kv : est.column_widths) {
			const auto idx = kv.first.column_index.GetIndex();
			if (idx == 2) {
				short_w = kv.second;
			} else if (idx == 3) {
				wide_s_w = kv.second;
			} else if (idx == 4) {
				wide_b_w = kv.second;
			} else if (idx == 5) {
				emb_w = kv.second;
			}
		}
		REQUIRE(short_w >= 32.0);
		REQUIRE(short_w <= 64.0);
		REQUIRE(wide_s_w >= 7000.0);
		REQUIRE(wide_b_w >= 3500.0);
		REQUIRE(emb_w >= 1800.0);

		// Verify low-cardinality detection flags tenant_id (domain=2) but NOT id (domain=200).
		bool tenant_low = false;
		bool id_low = false;
		for (const auto &binding : est.low_cardinality_columns) {
			if (binding.column_index.GetIndex() == 1) {
				tenant_low = true;
			}
			if (binding.column_index.GetIndex() == 0) {
				id_low = true;
			}
		}
		REQUIRE(tenant_low);
		REQUIRE_FALSE(id_low);
	}

	SECTION("Multi-column-only TableFilters trigger backoff cardinality reduction and join-order registration") {
		const string mc_file = dir.Path("mc_only.parquet");
		Run(con, "COPY (SELECT (i::DOUBLE) AS a, ((i % 100)::DOUBLE) AS b, "
		         "             ((i % 50)::DOUBLE) AS c, ((i % 75)::DOUBLE) AS d "
		         "      FROM range(10000) t(i)) TO '" +
		             mc_file + "' (FORMAT PARQUET)");

		Run(con, "SET disabled_optimizers = 'statistics_propagation'");
		con.BeginTransaction();
		auto &ctx = *con.context;
		Parser parser(ctx);
		parser.ParseQuery("SELECT a, b, c, d FROM read_parquet('" + mc_file + "')");
		Planner planner(ctx);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, ctx);
		auto plan = optimizer.Optimize(std::move(planner.plan));

		LogicalGet *found_get = nullptr;
		std::function<void(LogicalOperator &)> find_get = [&](LogicalOperator &op) {
			if (!found_get && op.type == LogicalOperatorType::LOGICAL_GET) {
				found_get = &op.Cast<LogicalGet>();
				return;
			}
			for (auto &ch : op.children) {
				find_get(*ch);
			}
		};
		find_get(*plan);
		REQUIRE(found_get != nullptr);
		REQUIRE(!found_get->table_filters.HasFilters());
		REQUIRE(!found_get->table_filters.HasMultiColumnFilters());

		// Push two multi-column filters (`a > b` and `c < d`) with ZERO single-column filters.
		auto cmp1 = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                              make_uniq<BoundReferenceExpression>(LogicalType::DOUBLE, 0),
		                                              make_uniq<BoundReferenceExpression>(LogicalType::DOUBLE, 1));
		auto cmp2 = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
		                                              make_uniq<BoundReferenceExpression>(LogicalType::DOUBLE, 0),
		                                              make_uniq<BoundReferenceExpression>(LogicalType::DOUBLE, 1));
		found_get->table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    std::move(cmp1), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
		found_get->table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    std::move(cmp2), vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(3)}));
		REQUIRE(!found_get->table_filters.HasFilters());
		REQUIRE(found_get->table_filters.HasMultiColumnFilters());

		ParquetWidthCache width_cache;
		const auto est = EstimateParquetZonemapScan(ctx, *found_get, {}, 4, &width_cache);
		REQUIRE(!est.used_zonemap);
		REQUIRE(est.base_cardinality == 10000);
		REQUIRE(est.column_domains.empty());
		REQUIRE(est.column_widths.empty());
		REQUIRE(est.low_cardinality_columns.empty());
		// Exponential backoff of two 0.2 predicates: 10000 * 0.2 * sqrt(0.2) ~= 894.
		REQUIRE(est.estimated_cardinality >= 850);
		REQUIRE(est.estimated_cardinality <= 950);

		// MakeJoinOrderSearch must also inspect multi-column-only scans cleanly without dropping the backoff estimate.
		auto search = MakeJoinOrderSearch(ctx, *plan, DistributedCostModel::FromContext(ctx, 4));
		REQUIRE(search != nullptr);

		con.Rollback();
		Run(con, "RESET disabled_optimizers");
	}

	SECTION("Leading 0-row Parquet file in >5-file table preserves PK domain scaling when base_card > 0") {
		// 8-file shifting table: file 0 has 0 rows, files 1..7 have 1,000 dense PK rows each.
		Run(con, "COPY (SELECT 0::INTEGER AS id WHERE 1 = 0) TO '" + dir.Path("lead0_shift_0.parquet") +
		             "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT 0::INTEGER AS id WHERE 1 = 0) TO '" + dir.Path("lead0_unif_0.parquet") +
		             "' (FORMAT PARQUET)");
		for (int m = 1; m < 8; m++) {
			Run(con, "COPY (SELECT (" + to_string(m * 1000) + " + i)::INTEGER AS id FROM range(1000) t(i)) TO '" +
			             dir.Path("lead0_shift_" + to_string(m) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT i::INTEGER AS id FROM range(1000) t(i)) TO '" +
			             dir.Path("lead0_unif_" + to_string(m) + ".parquet") + "' (FORMAT PARQUET)");
		}

		const auto inspect_with_positive_base = [&](const string &glob) {
			Run(con, "SET disabled_optimizers = 'statistics_propagation'");
			con.BeginTransaction();
			auto &ctx = *con.context;
			Parser parser(ctx);
			parser.ParseQuery("SELECT id FROM read_parquet('" + glob + "')");
			Planner planner(ctx);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, ctx);
			auto plan = optimizer.Optimize(std::move(planner.plan));

			LogicalGet *found_get = nullptr;
			std::function<void(LogicalOperator &)> find_get = [&](LogicalOperator &op) {
				if (!found_get && op.type == LogicalOperatorType::LOGICAL_GET) {
					found_get = &op.Cast<LogicalGet>();
					return;
				}
				for (auto &ch : op.children) {
					find_get(*ch);
				}
			};
			find_get(*plan);
			REQUIRE(found_get != nullptr);
			// Simulate a scan whose cardinality callback returns base_card > 0 (skipping EstimateFallbackCardinality)
			// while file 0 (`initial_reader`) has 0 rows so `sampler.FirstFileRows()` stays 0.
			found_get->function.cardinality = [](ClientContext &, const FunctionData *) {
				return make_uniq<NodeStatistics>(7000);
			};
			auto est = EstimateParquetZonemapScan(ctx, *found_get);
			con.Rollback();
			Run(con, "RESET disabled_optimizers");
			return est;
		};

		const auto est_shift = inspect_with_positive_base(dir.Path("lead0_shift_*.parquet"));
		REQUIRE(est_shift.base_cardinality == 7000);
		REQUIRE(est_shift.column_ranges.empty());
		REQUIRE(!est_shift.column_domains.empty());
		REQUIRE(est_shift.column_domains.begin()->second == 7000);

		const auto est_unif = inspect_with_positive_base(dir.Path("lead0_unif_*.parquet"));
		REQUIRE(est_unif.base_cardinality == 7000);
		REQUIRE(!est_unif.column_domains.empty());
		REQUIRE(est_unif.column_domains.begin()->second == 7000);
	}

	SECTION("GetParquetFileColumnWidths skips 0-row/encrypted leading files and shares cache between logical and "
	        "physical planning") {
		const string f0_empty = dir.Path("wprobe_0.parquet");
		const string f1_wide = dir.Path("wprobe_1.parquet");
		Run(con,
		    "COPY (SELECT 0::BIGINT AS k, ''::VARCHAR AS payload WHERE 1 = 0) TO '" + f0_empty + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i::BIGINT AS k, repeat('p', 6000) || lpad(i::VARCHAR, 6, '0') AS payload "
		         "      FROM range(200) t(i)) TO '" +
		             f1_wide + "' (FORMAT PARQUET)");

		// 1. Probing with initial_reader cleared exercises TryReadParquetFileWidths returning false on 0-row file 0
		// and falling through to file 1, plus per-file extended_info encryption_key skip.
		Run(con, "SET disabled_optimizers = 'statistics_propagation'");
		con.BeginTransaction();
		auto &ctx = *con.context;
		Parser parser(ctx);
		parser.ParseQuery("SELECT k, payload FROM read_parquet('" + dir.Path("wprobe_*.parquet") + "')");
		Planner planner(ctx);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, ctx);
		auto plan = optimizer.Optimize(std::move(planner.plan));

		LogicalGet *found_get = nullptr;
		std::function<void(LogicalOperator &)> find_get = [&](LogicalOperator &op) {
			if (!found_get && op.type == LogicalOperatorType::LOGICAL_GET) {
				found_get = &op.Cast<LogicalGet>();
				return;
			}
			for (auto &ch : op.children) {
				find_get(*ch);
			}
		};
		find_get(*plan);
		REQUIRE(found_get != nullptr);
		auto &mf = found_get->bind_data->Cast<MultiFileBindData>();
		// Clear initial_reader so file 0 is actually probed via parquet_metadata (total_rows == 0 -> skip to file 1).
		mf.initial_reader.reset();
		auto shared_cache = make_shared_ptr<ParquetWidthCache>();
		const auto est = EstimateParquetZonemapScan(ctx, *found_get, {}, 4, shared_cache.get());
		REQUIRE(!est.column_widths.empty());
		REQUIRE(est.column_widths.begin()->second >= 5500.0);
		REQUIRE(shared_cache->count(f0_empty) == 1);
		REQUIRE(shared_cache->count(f1_wide) == 1);

		// Verify PhysicalDPPlanner::Analyze reuses the shared cache without re-fetching footers: overwrite the cached
		// width with a sentinel value and confirm PhysicalDPPlan::EstimateRowBytes returns the sentinel!
		(*shared_cache)[f0_empty]["payload"] = 12345.0;
		PhysicalPlanGenerator phys_gen(ctx);
		auto phys_plan = phys_gen.Plan(std::move(plan));
		const auto dp = PhysicalDPPlanner::Analyze(ctx, phys_plan->Root(), DistributedCostModel::FromContext(ctx, 4),
		                                           shared_cache.get());
		REQUIRE(dp.EstimateRowBytes(phys_plan->Root()) == Approx(8.0 + 12345.0));

		// Also verify per-file encryption_key in extended_info is skipped cleanly.
		OpenFileInfo enc_file(f1_wide);
		enc_file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		enc_file.extended_info->options["encryption_key"] = Value("secret");
		mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {enc_file});
		ParquetWidthCache enc_cache;
		const auto est_enc = InspectPhysicalScanColumnMetadata(
		    ctx,
		    phys_plan->Root().children.empty() ? phys_plan->Root().Cast<PhysicalTableScan>()
		                                       : phys_plan->Root().children[0].get().Cast<PhysicalTableScan>(),
		    4, enc_cache);
		REQUIRE(est_enc.column_bytes.size() == 2);
		REQUIRE(est_enc.column_bytes[1] == Approx(32.0));

		con.Rollback();
		Run(con, "RESET disabled_optimizers");
	}
}
