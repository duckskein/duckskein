#include "test_cluster.hpp"

#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/join/physical_nested_loop_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/operator/scan/physical_empty_result.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_union.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/join_key_tap.hpp"
#include "duckskein/planning/runtime_filter_planner.hpp"

#include <algorithm>
#include <set>
#include <tuple>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

// Checks that a distributed query runs with runtime filter 0, matches single-node DuckDB, and sends no more than
// `max_rows` on every stage listed in `checked_stages`.
void RequireStagesFiltered(TestTables &tables, const string &query, const vector<idx_t> &checked_stages,
                           idx_t max_rows) {
	INFO(query);
	tables.Cluster().Compare(query);
	const auto analyze = tables.Analyze(query);
	INFO(analyze);
	REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
	const auto sent = tables.RowsSent(query);
	for (const auto stage : checked_stages) {
		REQUIRE(stage < sent.size());
		REQUIRE(sent[stage] <= max_rows);
	}
}

// Helper to verify that every (stage, scan, column) target in a RuntimeFilter is unique.
void RequireUniqueTargets(const RuntimeFilter &filter) {
	std::set<std::tuple<uint32_t, bool, idx_t, idx_t>> seen;
	for (const auto &target : filter.targets) {
		const auto key = std::make_tuple(target.stage, target.scan.IsValid(),
		                                 target.scan.IsValid() ? target.scan.GetIndex() : idx_t(0), target.column);
		REQUIRE(seen.insert(key).second);
	}
}

// Builds a synthetic PhysicalHashJoin for unit-testing PlanRuntimeFilters directly.
PhysicalHashJoin &MakeHashJoin(PhysicalPlan &plan, ClientContext &context, PhysicalOperator &left,
                               PhysicalOperator &right, JoinType join_type, idx_t left_col, idx_t right_col,
                               ExpressionType cmp = ExpressionType::COMPARE_EQUAL,
                               const LogicalType &cmp_type = LogicalType::INVALID) {
	const auto &ltype = left.types[left_col];
	const auto &rtype = right.types[right_col];
	const auto &effective_type = cmp_type.id() == LogicalTypeId::INVALID ? ltype : cmp_type;
	unique_ptr<Expression> lhs = make_uniq<BoundReferenceExpression>(ltype, left_col);
	unique_ptr<Expression> rhs = make_uniq<BoundReferenceExpression>(rtype, right_col);
	if (ltype != effective_type) {
		lhs = BoundCastExpression::AddDefaultCastToType(std::move(lhs), effective_type);
	}
	if (rtype != effective_type) {
		rhs = BoundCastExpression::AddDefaultCastToType(std::move(rhs), effective_type);
	}
	vector<JoinCondition> conditions;
	conditions.emplace_back(std::move(lhs), std::move(rhs), cmp);
	vector<LogicalType> out_types;
	if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
		out_types = left.types;
	} else if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
		out_types = right.types;
	} else {
		out_types = left.types;
		out_types.insert(out_types.end(), right.types.begin(), right.types.end());
	}
	LogicalComparisonJoin logical(join_type);
	logical.types = out_types;
	auto &join = plan.Make<PhysicalHashJoin>(logical, left, right, std::move(conditions), join_type,
	                                         vector<ProjectionIndex>(), vector<ProjectionIndex>(),
	                                         vector<LogicalType>(), left.estimated_cardinality, nullptr);
	return join.Cast<PhysicalHashJoin>();
}

// Registers a synthetic stage in `dplan` + `stage_roots` and returns an ExchangeSource reading it.
PhysicalTableScan &AddStage(PhysicalPlan &pplan, DistributedPlan &dplan,
                            vector<reference<PhysicalOperator>> &stage_roots, PhysicalOperator &root,
                            ExchangeKind kind = ExchangeKind::REPARTITION, bool coordinator_stage = false) {
	Stage stage;
	stage.id = NumericCast<uint32_t>(dplan.stages.size());
	stage.participants = coordinator_stage ? vector<idx_t> {dplan.Coordinator()} : vector<idx_t> {0, 1, 2};

	Exchange exchange;
	exchange.id = stage.id;
	exchange.kind = kind;
	exchange.types = root.types;
	exchange.producers = stage.participants;

	auto &source = CreateExchangeSource(pplan, exchange, root.estimated_cardinality);
	dplan.stages.push_back(std::move(stage));
	dplan.exchanges.push_back(std::move(exchange));
	stage_roots.push_back(root);
	return source;
}

} // namespace

TEST_CASE("Transitive runtime filter propagates across equijoins to both sides (DSK-FILTER-015, DSK-FILTER-016)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	// Keys use a wide range so DuckDB does not narrow them with compressed materialization casts.
	tables.Create("a", 60000, "if(i % 17 = 0, NULL, (i + 1) * 100000::BIGINT) AS k, i % 100 AS v");
	tables.Create("b", 60000, "if(i % 19 = 0, NULL, (i + 1) * 100000::BIGINT) AS k, i % 100 AS w");
	tables.Create("c", 50000, "if(i % 23 = 0, NULL, (i + 1) * 100000::BIGINT) AS k, i % 1000 AS f");
	auto &conn = tables.Cluster().Coordinator();

	SECTION("INNER JOIN below GROUP BY propagates filter to both A and B with default optimizers") {
		const string query = "SELECT count(*), sum(ab.s) "
		                     "FROM (SELECT a.k, sum(a.v + b.w) AS s FROM a INNER JOIN b ON a.k = b.k GROUP BY a.k) ab "
		                     "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(query);
		const auto analyze = tables.Analyze(query);
		INFO(analyze);
		REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		const auto sent = tables.RowsSent(query);
		// Every stage must send far fewer than 60,000 rows: both A and B are filtered before shuffling.
		REQUIRE(sent.size() >= 3);
		for (const auto rows : sent) {
			REQUIRE(rows <= 2000);
		}

		// Equijoin partner over a UNION ALL propagates to every UNION branch (with default optimizers).
		const string union_partner_q =
		    "SELECT count(*), sum(ab.s) "
		    "FROM (SELECT a.k, sum(a.v + u.w) AS s FROM a INNER JOIN "
		    "      (SELECT k, w FROM b UNION ALL SELECT k, w + 1 AS w FROM b) u ON a.k = u.k GROUP BY a.k) ab "
		    "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(union_partner_q);
		const auto union_analyze = tables.Analyze(union_partner_q);
		INFO(union_analyze);
		REQUIRE(StringUtil::Contains(union_analyze, "Runtime Filter 0"));
		const auto union_sent = tables.RowsSent(union_partner_q);
		REQUIRE(union_sent.size() >= 3);
		for (const auto rows : union_sent) {
			REQUIRE(rows <= 2500);
		}
	}

	SECTION("Monotonic joins (INNER, SEMI, RIGHT_SEMI) propagate runtime filters to equijoin partners") {
		Run(conn, "SET disabled_optimizers = 'join_order'");

		const string inner_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                       "FROM (SELECT a.k, a.v, b.w FROM a INNER JOIN b ON a.k = b.k) ab "
		                       "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, inner_q, {0, 1}, 2000);

		const string inner_empty_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                             "FROM (SELECT a.k, a.v, b.w FROM a INNER JOIN b ON a.k = b.k) ab "
		                             "JOIN (SELECT k FROM c WHERE f + 1 = 0) sel USING (k)";
		RequireStagesFiltered(tables, inner_empty_q, {0, 1}, 0);

		const string semi_q = "SELECT count(*), sum(ab.v) "
		                      "FROM (SELECT a.k, a.v FROM a SEMI JOIN b ON a.k = b.k) ab "
		                      "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, semi_q, {0, 1}, 2000);

		// Multi-condition equijoin with additional key and expression condition exercises non-matching conditions.
		const string multi_cond_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                            "FROM (SELECT a.k, a.v, b.w FROM a INNER JOIN b ON a.k = b.k AND a.v = b.w "
		                            "      AND a.v + 1 = b.w + 1) ab "
		                            "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, multi_cond_q, {0, 1}, 2000);

		// Two partner columns aliased to the same underlying scan column must deduplicate the scan target.
		const string alias_partner_q =
		    "SELECT count(*), sum(ab.v), sum(ab.w) "
		    "FROM (SELECT a.k, a.v, b2.w FROM a INNER JOIN "
		    "      (SELECT k AS k1, k AS k2, w FROM b) b2 ON a.k = b2.k1 AND a.k = b2.k2) ab "
		    "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, alias_partner_q, {0, 1}, 2000);

		// Duplicate equijoin condition on the same partner column must deduplicate cleanly.
		const string dup_cond_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                          "FROM (SELECT a.k, a.v, b.w FROM a INNER JOIN b ON a.k = b.k AND a.k = b.k) ab "
		                          "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, dup_cond_q, {0, 1}, 2000);

		// Genuine physical RIGHT_SEMI (rsemi_a(2000) SEMI JOIN b(60000) flipped by BuildProbeSideOptimizer) propagates
		// to both primary RIGHT (rsemi_a) and partner LEFT (b).
		tables.Create("rsemi_a", 2000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
		tables.Create("rsemi_c", 500, "(i + 1) * 100000::BIGINT AS k, i % 100 AS f");
		const string right_semi_q = "SELECT count(*), sum(ab.v) "
		                            "FROM (SELECT a.k, a.v FROM rsemi_a a SEMI JOIN b ON a.k = b.k) ab "
		                            "JOIN (SELECT k FROM rsemi_c WHERE f % 100 < 2) sel USING (k)";
		Run(conn, "SET duckskein_execution = 'off'");
		const auto rsemi_plan = GetPlan(*Run(conn, "EXPLAIN " + right_semi_q));
		INFO(rsemi_plan);
		REQUIRE(StringUtil::Contains(rsemi_plan, "RIGHT_SEMI"));
		RequireStagesFiltered(tables, right_semi_q, {0, 1}, 200);

		Run(conn, "RESET disabled_optimizers");
	}

	SECTION("Non-monotonic joins (LEFT, physical RIGHT, ANTI) do NOT propagate runtime filters to equijoin partners") {
		// Disable build_side_probe_side so RIGHT JOIN stays a genuine physical JoinType::RIGHT (not flipped to LEFT).
		Run(conn, "SET disabled_optimizers = 'join_order,build_side_probe_side'");

		const string left_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                      "FROM (SELECT a.k, a.v, b.w FROM a LEFT JOIN b ON a.k = b.k) ab "
		                      "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(left_q);
		const auto left_sent = tables.RowsSent(left_q);
		// A is filtered (<= 2000); B is NOT runtime-filtered and sends all 56,842 non-NULL rows (60000 -
		// ceil(60000/19)).
		REQUIRE(left_sent.size() >= 2);
		REQUIRE(MinValue(left_sent[0], left_sent[1]) <= 2000);
		REQUIRE(MaxValue(left_sent[0], left_sent[1]) == 56842);

		const string right_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                       "FROM (SELECT b.k, a.v, b.w FROM a RIGHT JOIN b ON a.k = b.k) ab "
		                       "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		Run(conn, "SET duckskein_execution = 'off'");
		const auto right_plan = GetPlan(*Run(conn, "EXPLAIN " + right_q));
		INFO(right_plan);
		REQUIRE(StringUtil::Contains(right_plan, "RIGHT"));
		tables.Cluster().Compare(right_q);
		const auto right_sent = tables.RowsSent(right_q);
		// B is filtered (<= 2000); A is NOT runtime-filtered and sends all 56,470 non-NULL rows (60000 -
		// ceil(60000/17)).
		REQUIRE(right_sent.size() >= 2);
		REQUIRE(MinValue(right_sent[0], right_sent[1]) <= 2000);
		REQUIRE(MaxValue(right_sent[0], right_sent[1]) == 56470);

		const string anti_q = "SELECT count(*), sum(ab.v) "
		                      "FROM (SELECT a.k, a.v FROM a ANTI JOIN b ON a.k = b.k) ab "
		                      "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(anti_q);
		const auto anti_sent = tables.RowsSent(anti_q);
		// A is filtered (<= 2000); B is NOT runtime-filtered and sends all 56,842 non-NULL rows.
		REQUIRE(anti_sent.size() >= 2);
		REQUIRE(MinValue(anti_sent[0], anti_sent[1]) <= 2000);
		REQUIRE(MaxValue(anti_sent[0], anti_sent[1]) == 56842);

		Run(conn, "RESET disabled_optimizers");
	}
}

TEST_CASE("Unsafe joins do not propagate runtime filters to equijoin partners (DSK-FILTER-002)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	// Include NULLs in B so dropping NULL rows from B would change MARK join NULL semantics.
	tables.Create("a", 60000, "i AS k, i % 100 AS v");
	tables.Create("b", 60000, "if(i % 5 = 0, NULL, i * 2) AS k, i % 100 AS w");
	tables.Create("c", 50000, "i AS k, i % 1000 AS f");
	auto &conn = tables.Cluster().Coordinator();

	SECTION("MARK join with NULLs in RHS preserves exact NULL markers") {
		const string query = "SELECT count(*), count(*) FILTER (WHERE am.m IS TRUE), "
		                     "count(*) FILTER (WHERE am.m IS FALSE), count(*) FILTER (WHERE am.m IS NULL) "
		                     "FROM (SELECT a.k, a.k IN (SELECT k FROM b) AS m FROM a) am "
		                     "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(query);
		// A is filtered, B must NOT be filtered (otherwise NULLs in B would vanish and turn NULL markers into FALSE).
		const auto sent = tables.RowsSent(query);
		REQUIRE(std::any_of(sent.begin(), sent.end(), [](idx_t rows) { return rows == 60000; }));
	}

	SECTION("SINGLE join preserves exact results and cardinality errors") {
		// Unique keys in uniq_b: exact match with local run, and uniq_b MUST NOT be filtered.
		tables.Create("uniq_b", 60000, "i AS k, i % 100 AS w");
		const string ok_query = "SELECT count(*), sum(ax.x) "
		                        "FROM (SELECT a.k, (SELECT b.w FROM uniq_b b WHERE b.k = a.k) AS x FROM a) ax "
		                        "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		Run(conn, "SET duckskein_execution = 'off'");
		const auto single_plan = GetPlan(*Run(conn, "EXPLAIN " + ok_query));
		INFO(single_plan);
		REQUIRE(StringUtil::Contains(single_plan, "SINGLE"));
		tables.Cluster().Compare(ok_query);
		const auto ok_sent = tables.RowsSent(ok_query);
		REQUIRE(std::any_of(ok_sent.begin(), ok_sent.end(), [](idx_t rows) { return rows == 60000; }));

		// Duplicate key (k = 1) in dup_b with MATERIALIZED am (so logical/runtime pushdown cannot drop a.k = 1) and
		// sel selecting only k % 1000 = 0 (excluding k = 1): both local and distributed MUST raise a cardinality error.
		tables.Create("dup_b", 60000, "if(i = 59999, 1, i) AS k, i % 100 AS w");
		const string err_query =
		    "WITH am AS MATERIALIZED (SELECT k, v FROM a) "
		    "SELECT (SELECT count(*) FROM am) AS total_a, "
		    "       (SELECT count(*) "
		    "        FROM (SELECT am.k, (SELECT b.w FROM dup_b b WHERE b.k = am.k) AS x FROM am) ax "
		    "        JOIN (SELECT k FROM c WHERE f % 1000 = 0) sel USING (k)) AS matched";
		Run(conn, "SET duckskein_execution = 'off'");
		const auto local = conn.Query(err_query);
		REQUIRE(local->HasError());
		REQUIRE_THAT(local->GetError(), Contains("More than one row"));
		REQUIRE_THAT(tables.Cluster().FailDistributed(err_query), Contains("More than one row"));
	}

	SECTION("Probe 1a (LEFT): MATERIALIZED CTE + LEFT JOIN never fabricates NULL errors") {
		tables.Create("full_a", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
		tables.Create("full_b", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS w");
		tables.Create("full_c", 50000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");

		// am is already hash-partitioned by k and MATERIALIZED, so the LEFT JOIN stage reads am directly without a
		// repartition stage; filtering full_b would fabricate (am, NULL) rows and throw ConversionException in GROUP
		// BY.
		const string left_cte_q =
		    "WITH am AS MATERIALIZED (SELECT k, sum(v) AS v FROM full_a GROUP BY k) "
		    "SELECT (SELECT count(*) FROM am) AS total_a, "
		    "       (SELECT sum(ab.s) "
		    "        FROM (SELECT am.k, sum(CAST(CASE WHEN b.w IS NULL THEN 'bad' ELSE '1' END AS INTEGER)) AS s "
		    "              FROM am LEFT JOIN full_b b ON am.k = b.k GROUP BY am.k) ab "
		    "        JOIN (SELECT k FROM full_c WHERE f % 1000 < 2) sel USING (k)) AS matched_sum";
		tables.Cluster().Compare(left_cte_q);
		const auto left_cte_sent = tables.RowsSent(left_cte_q);
		REQUIRE(std::count(left_cte_sent.begin(), left_cte_sent.end(), idx_t(60000)) >= 2);
	}

	SECTION("Probe 1a (ANTI): MATERIALIZED CTE + ANTI JOIN never fabricates phantom row errors") {
		tables.Create("full_a", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
		tables.Create("full_b", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS w");
		tables.Create("full_c", 50000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");

		// Every key in am matches full_b, so locally ANTI produces 0 rows and CAST never runs; filtering full_b would
		// fabricate phantom surviving rows and throw ConversionException in GROUP BY.
		const string anti_cte_q =
		    "WITH am AS MATERIALIZED (SELECT k, sum(v) AS v FROM full_a GROUP BY k) "
		    "SELECT (SELECT count(*) FROM am) AS total_a, "
		    "       (SELECT sum(ab.s) "
		    "        FROM (SELECT am.k, sum(CAST(CASE WHEN am.v >= 0 THEN 'bad' ELSE '1' END AS INTEGER)) AS s "
		    "              FROM am ANTI JOIN full_b b ON am.k = b.k GROUP BY am.k) ab "
		    "        JOIN (SELECT k FROM full_c WHERE f % 1000 < 2) sel USING (k)) AS matched_sum";
		tables.Cluster().Compare(anti_cte_q);
		const auto anti_cte_sent = tables.RowsSent(anti_cte_q);
		REQUIRE(std::count(anti_cte_sent.begin(), anti_cte_sent.end(), idx_t(60000)) >= 2);
	}

	SECTION("Probe 1b (RIGHT): 100% Parquet IsWorthwhile asymmetry never fabricates NULL errors") {
		tables.Create("small_a", 500, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
		tables.Create("full_b", 60000, "i AS id, (i + 1) * 100000::BIGINT AS k, i % 100 AS w");
		tables.Create("sel_c", 10000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");

		// Default optimizers: BuildProbeSideOptimizer flips small_a(500) LEFT JOIN full_b(60k) to physical RIGHT JOIN;
		// GROUP BY (a.k, b.id) keeps ab larger than sel (est ~2000), so sel is the outer build side. IsWorthwhile skips
		// small_a (2000 >= 500), so filtering full_b (2000 < 60000) would fabricate NULL rows and throw
		// ConversionException.
		const string right_asym_q =
		    "SELECT count(*), sum(ab.s) "
		    "FROM (SELECT a.k, b.id, sum(CAST(CASE WHEN b.w IS NULL THEN 'bad' ELSE '1' END AS INTEGER)) AS s "
		    "      FROM small_a a LEFT JOIN full_b b ON a.k = b.k GROUP BY a.k, b.id) ab "
		    "JOIN (SELECT k FROM sel_c WHERE f % 1000 < 2) sel USING (k)";
		Run(conn, "SET duckskein_execution = 'off'");
		const auto asym_plan = GetPlan(*Run(conn, "EXPLAIN " + right_asym_q));
		INFO(asym_plan);
		REQUIRE(StringUtil::Contains(asym_plan, "RIGHT"));
		tables.Cluster().Compare(right_asym_q);
		const auto asym_analyze = tables.Analyze(right_asym_q);
		INFO(asym_analyze);
		// Only RIGHT JOIN's own 500-key filter from small_a applies to full_b (500 rows); sel's 20-key filter must NOT
		// propagate across RIGHT JOIN to full_b.
		REQUIRE_FALSE(StringUtil::Contains(asym_analyze, "Runtime Filter 1"));
		const auto asym_sent = tables.RowsSent(right_asym_q);
		REQUIRE(asym_sent.size() >= 3);
		REQUIRE(asym_sent[0] == 500);
		REQUIRE(asym_sent[1] == 500);
	}

	SECTION("FULL OUTER JOIN and IS NOT DISTINCT FROM do not propagate to partner side") {
		Run(conn, "SET disabled_optimizers = 'join_order,outer_join_simplification'");
		const string full_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                      "FROM (SELECT a.k, a.v, b.w FROM a FULL OUTER JOIN b ON a.k = b.k) ab "
		                      "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(full_q);
		const auto full_sent = tables.RowsSent(full_q);
		// Neither A nor B may be filtered through FULL OUTER JOIN.
		REQUIRE(std::count_if(full_sent.begin(), full_sent.end(), [](idx_t rows) { return rows >= 50000; }) >= 2);

		const string ndf_q = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                     "FROM (SELECT a.k, a.v, b.w FROM a INNER JOIN b ON a.k IS NOT DISTINCT FROM b.k) ab "
		                     "JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(ndf_q);
		const auto ndf_sent = tables.RowsSent(ndf_q);
		// A is filtered, B must NOT be filtered through IS NOT DISTINCT FROM (even on monotonic INNER JOIN).
		REQUIRE(std::any_of(ndf_sent.begin(), ndf_sent.end(), [](idx_t rows) { return rows == 60000; }));
		Run(conn, "RESET disabled_optimizers");
	}
}

TEST_CASE("Transitive runtime filter enforces key type compatibility (DSK-FILTER-015)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	// A has INTEGER keys, B has BIGINT keys (including values beyond INT32_MAX), C has INTEGER and BIGINT keys.
	tables.Create("a_int", 60000, "i::INTEGER AS k, i % 100 AS v");
	tables.Create("b_big", 60000, "if(i % 2 = 0, i::BIGINT, (i + 5000000000)::BIGINT) AS k, i % 100 AS w");
	tables.Create("b_int", 60000, "i::INTEGER AS k, i % 100 AS w");
	tables.Create("a_big", 60000, "i::BIGINT AS k, i % 100 AS v");
	tables.Create("c_mix", 50000,
	              "i::INTEGER AS ki, i::BIGINT AS kb, (i + 5000000000)::BIGINT AS kb_wide, i % 1000 AS f");
	auto &conn = tables.Cluster().Coordinator();
	Run(conn, "SET disabled_optimizers = 'join_order'");

	SECTION("INTEGER filter on A.k does NOT push onto wider BIGINT partner B.k") {
		const string query = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                     "FROM (SELECT a.k, a.v, b.w FROM a_int a INNER JOIN b_big b ON a.k = b.k) ab "
		                     "JOIN (SELECT ki AS k FROM c_mix WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(query);
		const auto analyze = tables.Analyze(query);
		INFO(analyze);
		REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		const auto sent = tables.RowsSent(query);
		// A (INTEGER) is filtered to <= 2000 rows; B (BIGINT, wider than INTEGER) stays unfiltered (60000 rows) and
		// never overflows. (BuildProbeSideOptimizer may place either side as Stage 0 or Stage 1.)
		REQUIRE(sent.size() >= 2);
		REQUIRE(MinValue(sent[0], sent[1]) <= 2000);
		REQUIRE(MaxValue(sent[0], sent[1]) == 60000);
	}

	SECTION("BIGINT filter on A.k safely narrows onto INTEGER partner B.k") {
		const string in_range = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                        "FROM (SELECT a.k, a.v, b.w FROM a_big a INNER JOIN b_int b ON a.k = b.k) ab "
		                        "JOIN (SELECT kb AS k FROM c_mix WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, in_range, {0, 1}, 2000);

		const string out_of_range = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                            "FROM (SELECT a.k, a.v, b.w FROM a_big a INNER JOIN b_int b ON a.k = b.k) ab "
		                            "JOIN (SELECT kb_wide AS k FROM c_mix WHERE f % 1000 < 2) sel USING (k)";
		RequireStagesFiltered(tables, out_of_range, {0, 1}, 0);
	}

	SECTION("Unsigned filter does NOT push onto signed partner column") {
		tables.Create("a_uint", 60000, "i::UINTEGER AS k, i % 100 AS v");
		tables.Create("b_signed", 60000, "(i - 1000)::INTEGER AS k, i % 100 AS w");
		tables.Create("c_uint", 50000, "i::UINTEGER AS k, i % 1000 AS f");
		const string query = "SELECT count(*), sum(ab.v), sum(ab.w) "
		                     "FROM (SELECT a.k, a.v, b.w FROM a_uint a INNER JOIN b_signed b ON a.k = b.k) ab "
		                     "JOIN (SELECT k FROM c_uint WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(query);
		const auto analyze = tables.Analyze(query);
		INFO(analyze);
		REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		const auto sent = tables.RowsSent(query);
		REQUIRE(sent.size() >= 2);
		REQUIRE(MinValue(sent[0], sent[1]) <= 2000);
		REQUIRE(MaxValue(sent[0], sent[1]) == 60000);
	}

	Run(conn, "RESET disabled_optimizers");
}

TEST_CASE("Transitive runtime filter respects MATERIALIZED CTE boundaries (DSK-FILTER-007)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	tables.Create("a", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
	tables.Create("b", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS w");
	tables.Create("c", 50000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");
	auto &conn = tables.Cluster().Coordinator();
	Run(conn, "SET disabled_optimizers = 'join_order'");

	SECTION("Partner B is a shared MATERIALIZED CTE: A is filtered, B stays unfiltered for other consumer") {
		const string query =
		    "WITH bm AS MATERIALIZED (SELECT k, w FROM b) "
		    "SELECT (SELECT count(*) FROM bm) AS total_b, "
		    "       (SELECT count(*) FROM (SELECT a.k, a.v, bm.w FROM a LEFT JOIN bm ON a.k = bm.k) ab "
		    "        JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)) AS matched";
		tables.Cluster().Compare(query);
		const auto analyze = tables.Analyze(query);
		INFO(analyze);
		REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		// A's scan stage is filtered to ~100 rows, while bm materializes all 60,000 rows intact.
		const auto sent = tables.RowsSent(query);
		REQUIRE(std::any_of(sent.begin(), sent.end(), [](idx_t rows) { return rows == 60000; }));
		REQUIRE(std::any_of(sent.begin(), sent.end(), [](idx_t rows) { return rows > 0 && rows <= 2000; }));
	}

	SECTION("Primary A is a shared MATERIALIZED CTE: INNER filters B, LEFT does not filter B") {
		const string inner_query =
		    "WITH am AS MATERIALIZED (SELECT k, v FROM a) "
		    "SELECT (SELECT count(*) FROM am) AS total_a, "
		    "       (SELECT count(*) FROM (SELECT am.k, am.v, b.w FROM am INNER JOIN b ON am.k = b.k) ab "
		    "        JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)) AS matched";
		tables.Cluster().Compare(inner_query);
		const auto inner_analyze = tables.Analyze(inner_query);
		INFO(inner_analyze);
		REQUIRE(StringUtil::Contains(inner_analyze, "Runtime Filter 0"));
		const auto inner_sent = tables.RowsSent(inner_query);
		// am materializes all 60,000 rows; B's scan stage is filtered; the INNER JOIN stage also filters its output.
		REQUIRE(std::any_of(inner_sent.begin(), inner_sent.end(), [](idx_t rows) { return rows == 60000; }));
		idx_t small_stages = 0;
		for (const auto rows : inner_sent) {
			if (rows > 0 && rows <= 2000) {
				small_stages++;
			}
		}
		// At least B's stage, C's stage, and the post-INNER-JOIN stage send <= 2000 rows.
		REQUIRE(small_stages >= 3);

		const string left_query =
		    "WITH am AS MATERIALIZED (SELECT k, v FROM a) "
		    "SELECT (SELECT count(*) FROM am) AS total_a, "
		    "       (SELECT count(*) FROM (SELECT am.k, am.v, b.w FROM am LEFT JOIN b ON am.k = b.k) ab "
		    "        JOIN (SELECT k FROM c WHERE f % 1000 < 2) sel USING (k)) AS matched";
		tables.Cluster().Compare(left_query);
		const auto left_sent = tables.RowsSent(left_query);
		// Both am and B send all 60,000 rows (LEFT JOIN does not propagate to B); post-join stage filters its output.
		REQUIRE(std::count(left_sent.begin(), left_sent.end(), idx_t(60000)) >= 2);
		REQUIRE(std::any_of(left_sent.begin(), left_sent.end(), [](idx_t rows) { return rows > 0 && rows <= 2000; }));
	}

	Run(conn, "RESET disabled_optimizers");
}

TEST_CASE("Runtime filter pushes through PhysicalWindow on PARTITION BY columns (DSK-FILTER-015)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	// Multiple rows per key `k` plus NULLs so window functions like row_number/sum depend on full partitions.
	tables.Create("fact", 60000,
	              "if(i % 25 = 0, NULL, (i % 15000 + 1) * 100000::BIGINT) AS k, i % 7 AS g, i % 500 AS v");
	tables.Create("dim", 50000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");

	SECTION("Single window function partitioned by join key pushes filter to fact scan") {
		const string query = "SELECT count(*), sum(w.rn), sum(w.v) "
		                     "FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM fact) w "
		                     "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		RequireStagesFiltered(tables, query, {0}, 2000);
	}

	SECTION("Multiple window functions sharing PARTITION BY k push filter to fact scan") {
		const string query = "SELECT count(*), sum(w.rn), sum(w.sv) "
		                     "FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS rn, "
		                     "             sum(v) OVER (PARTITION BY k) AS sv FROM fact) w "
		                     "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		RequireStagesFiltered(tables, query, {0}, 2000);
	}

	SECTION("Multi-column PARTITION BY (k, g) pushes filter on k to fact scan") {
		const string query = "SELECT count(*), sum(w.rn) "
		                     "FROM (SELECT k, g, row_number() OVER (PARTITION BY k, g ORDER BY v) AS rn FROM fact) w "
		                     "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		RequireStagesFiltered(tables, query, {0}, 2000);
	}

	SECTION(
	    "Mixed/unpartitioned windows, non-partition join keys, and window result columns do NOT push below window") {
		// Unpartitioned window alongside partitioned window: dropping rows changes global sum/row_number!
		const string unpart_q = "SELECT count(*), sum(w.rn), sum(w.total) "
		                        "FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS rn, "
		                        "             sum(v) OVER (ORDER BY k, v) AS total FROM fact) w "
		                        "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		tables.Cluster().Compare(unpart_q);
		const auto unpart_sent = tables.RowsSent(unpart_q);
		REQUIRE(std::any_of(unpart_sent.begin(), unpart_sent.end(), [](idx_t rows) { return rows == 60000; }));

		// Second window partitioned by `g` (not `k`): dropping rows by `k` would change `sum(v) OVER (PARTITION BY g)`!
		const string diff_part_q = "SELECT count(*), sum(w.rn), sum(w.sg) "
		                           "FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS rn, "
		                           "             sum(v) OVER (PARTITION BY g) AS sg FROM fact) w "
		                           "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		tables.Cluster().Compare(diff_part_q);
		const auto diff_sent = tables.RowsSent(diff_part_q);
		REQUIRE(std::any_of(diff_sent.begin(), diff_sent.end(), [](idx_t rows) { return rows == 60000; }));

		// Join on non-partition column `v` (window is partitioned by `k`): must NOT push below window.
		tables.Create("vdim", 50000, "i % 500 AS v, i % 1000 AS f");
		const string non_part_col_q =
		    "SELECT count(*), sum(w.rn) "
		    "FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM fact) w "
		    "JOIN (SELECT v FROM vdim WHERE f % 1000 < 2) d USING (v)";
		tables.Cluster().Compare(non_part_col_q);
		const auto non_part_sent = tables.RowsSent(non_part_col_q);
		REQUIRE(std::any_of(non_part_sent.begin(), non_part_sent.end(), [](idx_t rows) { return rows == 60000; }));

		// Expression PARTITION BY (k + 1) is not a plain BOUND_REF on k: must NOT push below window.
		const string expr_part_q =
		    "SELECT count(*), sum(w.rn) "
		    "FROM (SELECT k, row_number() OVER (PARTITION BY k + 1 ORDER BY v) AS rn FROM fact) w "
		    "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		tables.Cluster().Compare(expr_part_q);
		const auto expr_sent = tables.RowsSent(expr_part_q);
		REQUIRE(std::any_of(expr_sent.begin(), expr_sent.end(), [](idx_t rows) { return rows == 60000; }));

		// Join on window result column `rn`: must NOT push below window.
		const string win_col_q = "SELECT count(*), sum(w.v) "
		                         "FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM fact) w "
		                         "JOIN (SELECT v AS rn FROM vdim WHERE f % 1000 < 2) d USING (rn)";
		tables.Cluster().Compare(win_col_q);
	}
}

TEST_CASE("Runtime filter pushes through pure PhysicalOrder but not TopN or Limit (DSK-FILTER-015)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	tables.Create("fact", 60000, "(i + 1) * 100000::BIGINT AS k, (i * 7919) % 60000 AS v");
	tables.Create("dim", 50000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");

	SECTION("Pure ORDER BY subquery pushes filter into scan before RANGE sort") {
		const string query = "SELECT count(*), sum(o.v) "
		                     "FROM (SELECT k, v FROM fact ORDER BY v) o "
		                     "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		RequireStagesFiltered(tables, query, {0}, 2000);

		const string empty_query = "SELECT count(*), sum(o.v) "
		                           "FROM (SELECT k, v FROM fact ORDER BY v) o "
		                           "JOIN (SELECT k FROM dim WHERE f + 1 = 0) d USING (k)";
		RequireStagesFiltered(tables, empty_query, {0}, 0);
	}

	SECTION("ORDER BY with LIMIT (TopN) and plain LIMIT never push filters below limit") {
		// Top 100 rows by v have specific keys; pushing the join filter below LIMIT would select different rows!
		const string topn_q = "SELECT count(*), sum(o.v) "
		                      "FROM (SELECT k, v FROM fact ORDER BY v LIMIT 500) o "
		                      "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		tables.Cluster().Compare(topn_q);

		const string limit_q = "SELECT count(*), sum(o.v) "
		                       "FROM (SELECT k, v FROM fact LIMIT 500) o "
		                       "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		tables.Cluster().Compare(limit_q);
	}
}

TEST_CASE("Runtime filter pushdown preserves volatile expressions and sequence side effects (DSK-FILTER-002)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	tables.Create("fact", 60000, "(i % 15000 + 1) * 100000::BIGINT AS k, i % 500 AS v");
	tables.Create("dim", 50000, "(i + 1) * 100000::BIGINT AS k, i % 1000 AS f");
	auto &conn = tables.Cluster().Coordinator();

	SECTION("Probe 2a: PhysicalWindow with volatile nextval does not push filter below window") {
		tables.Create("ordered_fact", 60000, "i AS id, (i % 15000 + 1) * 100000::BIGINT AS k");
		// Single-threaded Coordinator with globally ordered input gives deterministic nextval assignment so we can
		// verify BOTH exact returned rows and exact currval('win_seq') == 60000.
		Run(conn, "SET threads = 1");
		const string ordered_query = "SELECT w.k, w.s "
		                             "FROM (SELECT k, sum(nextval('win_seq')) OVER (PARTITION BY k) AS s "
		                             "      FROM (SELECT k, id FROM ordered_fact ORDER BY id)) w "
		                             "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k) "
		                             "ORDER BY w.k, w.s";
		Run(conn, "SET duckskein_execution = 'off'");
		Run(conn, "CREATE OR REPLACE SEQUENCE win_seq START 1");
		const auto local_rows = Rows(*Run(conn, ordered_query));
		const auto local_currval = GetText(conn, "SELECT currval('win_seq')");
		REQUIRE(local_currval == "60000");

		Run(conn, "CREATE OR REPLACE SEQUENCE win_seq START 1");
		const auto dist_rows = Rows(*tables.Cluster().RunDistributed(ordered_query));
		const auto dist_currval = GetText(conn, "SELECT currval('win_seq')");
		REQUIRE(dist_rows == local_rows);
		REQUIRE(dist_currval == local_currval);

		Run(conn, "CREATE OR REPLACE SEQUENCE win_seq START 1");
		const auto ordered_sent = tables.RowsSent(ordered_query);
		REQUIRE(std::any_of(ordered_sent.begin(), ordered_sent.end(), [](idx_t rows) { return rows == 60000; }));

		// Direct PhysicalWindow over fact scan (without ORDER BY): sequence must still advance all 60,000 times.
		const string direct_query = "SELECT w.k, w.s "
		                            "FROM (SELECT k, sum(nextval('win_seq')) OVER (PARTITION BY k) AS s FROM fact) w "
		                            "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		Run(conn, "SET duckskein_execution = 'off'");
		Run(conn, "CREATE OR REPLACE SEQUENCE win_seq START 1");
		const auto direct_local_rows = Rows(*Run(conn, direct_query));
		REQUIRE(GetText(conn, "SELECT currval('win_seq')") == "60000");

		Run(conn, "CREATE OR REPLACE SEQUENCE win_seq START 1");
		const auto direct_dist_rows = Rows(*tables.Cluster().RunDistributed(direct_query));
		REQUIRE(direct_dist_rows.size() == direct_local_rows.size());
		REQUIRE(GetText(conn, "SELECT currval('win_seq')") == "60000");

		Run(conn, "CREATE OR REPLACE SEQUENCE win_seq START 1");
		const auto direct_sent = tables.RowsSent(direct_query);
		REQUIRE(std::any_of(direct_sent.begin(), direct_sent.end(), [](idx_t rows) { return rows == 60000; }));
		Run(conn, "SET threads = 2");
	}

	SECTION("Probe 2b: Volatile probe subtree blocks build-side filtering that would skip probe pipeline") {
		Run(conn, "CREATE TABLE a_local AS SELECT (i + 1) * 100000::BIGINT AS k FROM range(10000) r(i)");
		tables.Create("b_parquet", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS w");
		tables.Create("c_miss", 50000, "if(i = 0, 999999999999::BIGINT, -i::BIGINT) AS k, i AS f");
		Run(conn, "SET disabled_optimizers = 'join_order,build_side_probe_side'");

		// Both partner propagation (outer probes a.k -> filters build b_parquet) and primary pushdown (outer probes
		// b.k -> filters build b_parquet), including when the volatile projection sits beneath a non-volatile FILTER,
		// must be blocked because emptying b_parquet skips a_local's nextval('seq').
		const string query = GENERATE("SELECT count(*), sum(ab.s) "
		                              "FROM (SELECT a.k, a.s FROM (SELECT k, nextval('probe_seq') AS s FROM a_local) a "
		                              "      INNER JOIN b_parquet b ON a.k = b.k) ab "
		                              "JOIN (SELECT k FROM c_miss WHERE f + 1 = 1) sel USING (k)",
		                              "SELECT count(*), sum(ab.s) "
		                              "FROM (SELECT b.k, a.s FROM (SELECT k, nextval('probe_seq') AS s FROM a_local) a "
		                              "      INNER JOIN b_parquet b ON a.k = b.k) ab "
		                              "JOIN (SELECT k FROM c_miss WHERE f + 1 = 1) sel USING (k)",
		                              "SELECT count(*), sum(ab.s) "
		                              "FROM (SELECT a.k, a.s FROM (SELECT k, s FROM (SELECT k, nextval('probe_seq') AS "
		                              "s FROM a_local) WHERE s > 0) a "
		                              "      INNER JOIN b_parquet b ON a.k = b.k) ab "
		                              "JOIN (SELECT k FROM c_miss WHERE f + 1 = 1) sel USING (k)");
		INFO(query);

		Run(conn, "SET duckskein_execution = 'off'");
		Run(conn, "CREATE OR REPLACE SEQUENCE probe_seq START 1");
		const auto local_rows = Rows(*Run(conn, query));
		const auto local_next = GetText(conn, "SELECT nextval('probe_seq')");
		REQUIRE(local_next == "10001");

		Run(conn, "CREATE OR REPLACE SEQUENCE probe_seq START 1");
		const auto dist_rows = Rows(*tables.Cluster().RunDistributed(query));
		const auto dist_next = GetText(conn, "SELECT nextval('probe_seq')");
		REQUIRE(dist_rows == local_rows);
		REQUIRE(dist_next == local_next);

		Run(conn, "CREATE OR REPLACE SEQUENCE probe_seq START 1");
		const auto sent = tables.RowsSent(query);
		REQUIRE(std::any_of(sent.begin(), sent.end(), [](idx_t rows) { return rows == 60000; }));

		Run(conn, "RESET disabled_optimizers");
	}

	SECTION("Volatile ORDER BY preserves sequence state") {
		const string ord_query = "SELECT count(*) "
		                         "FROM (SELECT k, v FROM fact ORDER BY nextval('ord_seq')) o "
		                         "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d USING (k)";
		Run(conn, "SET duckskein_execution = 'off'");
		Run(conn, "CREATE OR REPLACE SEQUENCE ord_seq START 1");
		const auto ord_local = Rows(*Run(conn, ord_query));
		const auto ord_local_curr = GetText(conn, "SELECT currval('ord_seq')");
		REQUIRE(ord_local_curr == "60000");

		Run(conn, "CREATE OR REPLACE SEQUENCE ord_seq START 1");
		const auto ord_dist = Rows(*tables.Cluster().RunDistributed(ord_query));
		const auto ord_dist_curr = GetText(conn, "SELECT currval('ord_seq')");
		REQUIRE(ord_dist == ord_local);
		REQUIRE(ord_dist_curr == ord_local_curr);
	}

	SECTION("Volatile join condition preserves sequence state") {
		const string join_query = "SELECT count(*) FROM fact f "
		                          "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) d "
		                          "ON f.k = d.k AND f.v + nextval('join_seq') > 0";
		Run(conn, "SET duckskein_execution = 'off'");
		Run(conn, "CREATE OR REPLACE SEQUENCE join_seq START 1");
		const auto join_local = Rows(*Run(conn, join_query));
		const auto join_local_curr = GetText(conn, "SELECT currval('join_seq')");
		REQUIRE(join_local_curr == "60000");

		Run(conn, "CREATE OR REPLACE SEQUENCE join_seq START 1");
		const auto join_dist = Rows(*tables.Cluster().RunDistributed(join_query));
		const auto join_dist_curr = GetText(conn, "SELECT currval('join_seq')");
		REQUIRE(join_dist == join_local);
		REQUIRE(join_dist_curr == join_local_curr);
	}

	SECTION("Worker-stage volatile probe subtree blocks build-side filtering across ExchangeSource") {
		tables.Create("a_vol", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
		tables.Create("b_vol", 60000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS w");
		Run(conn, "SET disabled_optimizers = 'join_order,build_side_probe_side'");
		const string query = "SELECT count(*), count(ab.r) "
		                     "FROM (SELECT a.k, a.r FROM (SELECT k, random() AS r FROM a_vol) a "
		                     "      INNER JOIN b_vol b ON a.k = b.k) ab "
		                     "JOIN (SELECT k FROM dim WHERE f % 1000 < 2) sel USING (k)";
		tables.Cluster().Compare(query);
		// b_vol (Stage 1, build side of the join whose probe Stage 0 has random()) MUST remain unfiltered (60,000
		// rows). Stage 0 evaluates random() on all 60,000 rows before its post-projection stage output filter drops
		// unmatched keys.
		const auto sent = tables.RowsSent(query);
		REQUIRE(sent.size() >= 2);
		REQUIRE(sent[1] == 60000);
		Run(conn, "RESET disabled_optimizers");
	}
}

TEST_CASE("ReducesRows recognizes SEMI, ANTI, and EMPTY_RESULT build sides (DSK-FILTER-016)",
          "[runtime_filter_propagation]") {
	TestTables tables;
	// probe has 40,000 rows; dim1 (100,000) SEMI/ANTI JOIN dim2 (100,000) has estimated cardinality ~20,000 (ratio
	// 2x < 10x against probe, and large enough that Fragmenter repartitions probe rather than broadcasting build).
	// Without ReducesRows recognizing SEMI/ANTI, IsWorthwhile rejects the filter (20,000 * 10 >= 40,000).
	tables.Create("probe", 40000, "(i + 1) * 100000::BIGINT AS k, i % 100 AS v");
	tables.Create("dim1", 100000, "(i + 1) * 100000::BIGINT AS k");
	tables.Create("dim2", 100000, "(i * 2000 + 1) * 100000::BIGINT AS k");

	SECTION("Unfiltered SEMI JOIN build side with ratio < 10 triggers runtime filter") {
		const string query = "SELECT count(*), sum(p.v) FROM probe p "
		                     "JOIN (SELECT k FROM dim1 SEMI JOIN dim2 USING (k)) b USING (k)";
		tables.Cluster().Compare(query);
		const auto analyze = tables.Analyze(query);
		INFO(analyze);
		REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		const auto sent = tables.RowsSent(query);
		// Probe stage (40,000 rows) drops down to ~50 matching keys!
		REQUIRE(std::none_of(sent.begin(), sent.end(), [](idx_t rows) { return rows == 40000; }));
		REQUIRE(std::any_of(sent.begin(), sent.end(), [](idx_t rows) { return rows > 0 && rows <= 1000; }));
	}

	SECTION("Unfiltered ANTI JOIN build side with ratio < 10 triggers runtime filter") {
		// dim_all matches almost all keys of dim1 except 50 keys -> ANTI JOIN leaves 50 keys!
		tables.Create("dim_all", 100000, "if(i < 50, (i + 999999) * 100000::BIGINT, (i + 1) * 100000::BIGINT) AS k");
		const string query = "SELECT count(*), sum(p.v) FROM probe p "
		                     "JOIN (SELECT k FROM dim1 ANTI JOIN dim_all USING (k)) b USING (k)";
		tables.Cluster().Compare(query);
		const auto analyze = tables.Analyze(query);
		INFO(analyze);
		REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		const auto sent = tables.RowsSent(query);
		REQUIRE(std::none_of(sent.begin(), sent.end(), [](idx_t rows) { return rows == 40000; }));
		REQUIRE(std::any_of(sent.begin(), sent.end(), [](idx_t rows) { return rows > 0 && rows <= 1000; }));
	}
}

TEST_CASE("PlanRuntimeFilters unit tests cover direct operator and DAG edge cases", "[runtime_filter_propagation]") {
	DuckDB db(nullptr);
	Connection conn(db);
	auto &context = *conn.context;

	SECTION("PhysicalOrder with empty projections maps column directly and propagates filter") {
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		// Stage 0: dummy empty-result source with 30,000 estimated rows (acts as stage root whose scan cannot push).
		auto &s0_root = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
		                                                idx_t(30000));
		auto &s0_src = AddStage(pplan, dplan, stage_roots, s0_root);

		// Stage 1: PhysicalOrder with EMPTY projections above s0_src.
		vector<BoundOrderByNode> orders;
		orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
		                    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1));
		auto &order = pplan.Make<PhysicalOrder>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
		                                        std::move(orders), vector<idx_t>(), idx_t(30000));
		order.children.push_back(s0_src);
		auto &s1_src = AddStage(pplan, dplan, stage_roots, order);

		// Coordinator: HashJoin(probe = s1_src, build = PhysicalEmptyResult(est = 10000, ratio < 10)).
		// PhysicalEmptyResult triggers ReducesRows == true so 10000 < 30000 is worthwhile!
		auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(10000));
		auto &join = MakeHashJoin(pplan, context, s1_src, build, JoinType::INNER, 0, 0);

		const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
		REQUIRE(filters.size() == 1);
		RequireUniqueTargets(filters[0]);
		// Filter pushed through PhysicalOrder(empty projections) to Stage 0!
		REQUIRE(filters[0].IsFor(0));
		REQUIRE_FALSE(filters[0].IsFor(1));
	}

	SECTION("PhysicalWindow with empty select_list stops filter pushdown") {
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		auto &s0_root = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &s0_src = AddStage(pplan, dplan, stage_roots, s0_root);

		auto &window = pplan.Make<PhysicalWindow>(vector<LogicalType> {LogicalType::BIGINT},
		                                          vector<unique_ptr<Expression>>(), idx_t(30000));
		window.children.push_back(s0_src);
		auto &s1_src = AddStage(pplan, dplan, stage_roots, window);

		auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
		auto &join = MakeHashJoin(pplan, context, s1_src, build, JoinType::INNER, 0, 0);

		const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
		REQUIRE(filters.size() == 1);
		// Must stop at empty-select_list window (targets Stage 1 root, NOT Stage 0!).
		REQUIRE_FALSE(filters[0].IsFor(0));
		REQUIRE(filters[0].IsFor(1));
	}

	SECTION("Diamond DAG deduplicates targets and memoizes visited (stage, column) pairs") {
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		// Stage 0: shared leaf stage (reaches via both LHS and RHS of an INNER JOIN in Stage 1).
		auto &s0_root = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &s0_src_left = AddStage(pplan, dplan, stage_roots, s0_root);
		auto &s0_src_right = CreateExchangeSource(pplan, dplan.exchanges[0], idx_t(30000));

		// Stage 1: INNER JOIN where both sides read Stage 0 on column 0.
		auto &inner = MakeHashJoin(pplan, context, s0_src_left, s0_src_right, JoinType::INNER, 0, 0);
		auto &s1_src = AddStage(pplan, dplan, stage_roots, inner);

		// Build side is a NestedLoopJoin over non-reducing PhysicalDummyScan children: only SEMI triggers ReducesRows.
		auto &nl_left = pplan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(10000));
		auto &nl_right = pplan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(10000));
		vector<JoinCondition> nl_conds;
		nl_conds.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                      ExpressionType::COMPARE_LESSTHAN);
		LogicalComparisonJoin nl_logical(JoinType::SEMI);
		nl_logical.types = {LogicalType::BIGINT};
		auto &nlj = pplan.Make<PhysicalNestedLoopJoin>(nl_logical, nl_left, nl_right, std::move(nl_conds),
		                                               JoinType::SEMI, idx_t(10000), nullptr);

		auto &outer = MakeHashJoin(pplan, context, s1_src, nlj, JoinType::INNER, 0, 0);
		const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
		REQUIRE(filters.size() == 1);
		RequireUniqueTargets(filters[0]);
		// Stage 0 must be targeted ONCE (memoized on second path, deduplicated!).
		REQUIRE(filters[0].targets.size() == 1);
		REQUIRE(filters[0].targets[0].stage == 0);
		REQUIRE_FALSE(filters[0].targets[0].scan.IsValid());
		REQUIRE(filters[0].targets[0].column == 0);

		// Negative control: same PhysicalDummyScan children and ratio (< 10) under NLJ LEFT does NOT reduce rows.
		vector<JoinCondition> nl_left_conds;
		nl_left_conds.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                           make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                           ExpressionType::COMPARE_LESSTHAN);
		LogicalComparisonJoin nl_left_logical(JoinType::LEFT);
		nl_left_logical.types = {LogicalType::BIGINT, LogicalType::BIGINT};
		auto &nlj_left = pplan.Make<PhysicalNestedLoopJoin>(
		    nl_left_logical, nl_left, nl_right, std::move(nl_left_conds), JoinType::LEFT, idx_t(10000), nullptr);
		auto &outer_left = MakeHashJoin(pplan, context, s1_src, nlj_left, JoinType::INNER, 0, 0);
		const auto left_filters = PlanRuntimeFilters(dplan, stage_roots, outer_left);
		REQUIRE(left_filters.empty());
	}

	SECTION("Coordinator stage with non-exchange primary scan and partner ExchangeSource") {
		const auto join_type = GENERATE(JoinType::INNER, JoinType::LEFT);
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		// Stage 0 (Worker): partner side B
		auto &s0_root = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &s0_src = AddStage(pplan, dplan, stage_roots, s0_root);

		// Stage 1 (Coordinator stage): local non-exchange primary scan A <join_type> ExchangeSource(0) B
		auto &local_a = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &coord_join = MakeHashJoin(pplan, context, local_a, s0_src, join_type, 0, 0);
		auto &s1_src = AddStage(pplan, dplan, stage_roots, coord_join, ExchangeKind::BROADCAST,
		                        /*coordinator_stage=*/true);

		// Stage 2 (Worker): passes through s1_src so we observe that Stage 1 returned primary_complete == false.
		vector<unique_ptr<Expression>> proj_exprs;
		proj_exprs.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
		auto &s2_proj = pplan.Make<PhysicalProjection>(vector<LogicalType> {LogicalType::BIGINT}, std::move(proj_exprs),
		                                               idx_t(30000));
		s2_proj.children.push_back(s1_src);
		auto &s2_src = AddStage(pplan, dplan, stage_roots, s2_proj);

		auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
		auto &outer = MakeHashJoin(pplan, context, s2_src, build, JoinType::INNER, 0, 0);

		const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
		REQUIRE(filters.size() == 1);
		RequireUniqueTargets(filters[0]);
		// Only monotonic INNER propagates to partner stage 0; LEFT must NOT filter stage 0. Coordinator stage 1 is
		// never targeted; Worker stage 2 IS targeted because Stage 1's primary side (local_a) could not be filtered.
		REQUIRE(filters[0].IsFor(0) == (join_type == JoinType::INNER));
		REQUIRE_FALSE(filters[0].IsFor(1));
		REQUIRE(filters[0].IsFor(2));
	}

	SECTION("Duplicate join conditions, RIGHT_SEMI/RIGHT_ANTI, and UNION primary/partner propagation") {
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		auto &s0_a = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &s0_b = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &src_a = AddStage(pplan, dplan, stage_roots, s0_a);
		auto &src_b = AddStage(pplan, dplan, stage_roots, s0_b);

		// Construct a join with TWO identical conditions (col 0 = col 0 twice) to test seen_partners deduplication.
		vector<JoinCondition> dup_conds;
		for (idx_t i = 0; i < 2; i++) {
			dup_conds.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                       make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                       ExpressionType::COMPARE_EQUAL);
		}
		LogicalComparisonJoin dup_logical(JoinType::RIGHT_SEMI);
		dup_logical.types = {LogicalType::BIGINT};
		auto &rsemi = pplan.Make<PhysicalHashJoin>(
		    dup_logical, src_a, src_b, std::move(dup_conds), JoinType::RIGHT_SEMI, vector<ProjectionIndex>(),
		    vector<ProjectionIndex>(), vector<LogicalType>(), idx_t(30000), nullptr);
		auto &s2_src = AddStage(pplan, dplan, stage_roots, rsemi);

		// RIGHT_ANTI must filter only primary RIGHT side (stage 4) and NOT partner LEFT side (stage 3).
		auto &s3_a = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &s3_b = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &src_3a = AddStage(pplan, dplan, stage_roots, s3_a);
		auto &src_3b = AddStage(pplan, dplan, stage_roots, s3_b);
		auto &ranti = MakeHashJoin(pplan, context, src_3a, src_3b, JoinType::RIGHT_ANTI, 0, 0);
		auto &s5_src = AddStage(pplan, dplan, stage_roots, ranti);

		ArenaLinkedList<reference<PhysicalOperator>> union_children(pplan.ArenaRef());
		union_children.push_back(s2_src);
		union_children.push_back(s5_src);
		auto &uni =
		    pplan.Make<PhysicalUnion>(vector<LogicalType> {LogicalType::BIGINT}, union_children, idx_t(60000), true);
		auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
		auto &outer = MakeHashJoin(pplan, context, uni, build, JoinType::INNER, 0, 0);

		const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
		REQUIRE(filters.size() == 1);
		RequireUniqueTargets(filters[0]);
		// RIGHT_SEMI propagates to both primary RIGHT (1) and partner LEFT (0); RIGHT_ANTI only filters primary (4).
		REQUIRE(filters[0].IsFor(0));
		REQUIRE(filters[0].IsFor(1));
		REQUIRE_FALSE(filters[0].IsFor(3));
		REQUIRE(filters[0].IsFor(4));
	}

	SECTION("Partner propagation matrix across all JoinTypes (monotonic vs non-monotonic)") {
		struct Case {
			JoinType type;
			idx_t out_col;
			bool expect_left;
			bool expect_right;
		};
		const vector<Case> cases = {
		    {JoinType::INNER, 0, true, true},   {JoinType::INNER, 1, true, true},
		    {JoinType::SEMI, 0, true, true},    {JoinType::RIGHT_SEMI, 0, true, true},
		    {JoinType::LEFT, 0, true, false},   {JoinType::RIGHT, 1, false, true},
		    {JoinType::ANTI, 0, true, false},   {JoinType::RIGHT_ANTI, 0, false, true},
		    {JoinType::MARK, 0, true, false},   {JoinType::SINGLE, 0, false, false},
		    {JoinType::OUTER, 0, false, false},
		};
		for (const auto &tc : cases) {
			INFO("join_type=" << EnumUtil::ToString(tc.type) << " out_col=" << tc.out_col);
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_left = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
			auto &s1_right = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
			auto &src_left = AddStage(pplan, dplan, stage_roots, s0_left);
			auto &src_right = AddStage(pplan, dplan, stage_roots, s1_right);

			vector<JoinCondition> conds;
			conds.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                   make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                   ExpressionType::COMPARE_EQUAL);
			vector<LogicalType> out_types;
			if (tc.type == JoinType::SEMI || tc.type == JoinType::ANTI || tc.type == JoinType::RIGHT_SEMI ||
			    tc.type == JoinType::RIGHT_ANTI) {
				out_types = {LogicalType::BIGINT};
			} else if (tc.type == JoinType::MARK) {
				out_types = {LogicalType::BIGINT, LogicalType::BOOLEAN};
			} else {
				out_types = {LogicalType::BIGINT, LogicalType::BIGINT};
			}
			LogicalComparisonJoin logical(tc.type);
			logical.types = out_types;
			auto &inner = pplan.Make<PhysicalHashJoin>(logical, src_left, src_right, std::move(conds), tc.type,
			                                           vector<ProjectionIndex>(), vector<ProjectionIndex>(),
			                                           vector<LogicalType>(), idx_t(30000), nullptr);
			auto &s2_src = AddStage(pplan, dplan, stage_roots, inner);

			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &outer = MakeHashJoin(pplan, context, s2_src, build, JoinType::INNER, tc.out_col, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
			REQUIRE(filters.size() == 1);
			RequireUniqueTargets(filters[0]);
			REQUIRE(filters[0].IsFor(0) == tc.expect_left);
			REQUIRE(filters[0].IsFor(1) == tc.expect_right);
		}
	}

	SECTION("SubtreeHasVolatile memoizes shared probe stages in a diamond DAG") {
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		// Stage 0: shared non-volatile leaf stage referenced twice inside the probe subtree of Stage 1's INNER JOIN.
		auto &s0_root = pplan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &s0_u1 = AddStage(pplan, dplan, stage_roots, s0_root);
		auto &s0_u2 = CreateExchangeSource(pplan, dplan.exchanges[0], idx_t(30000));
		ArenaLinkedList<reference<PhysicalOperator>> union_children(pplan.ArenaRef());
		union_children.push_back(s0_u1);
		union_children.push_back(s0_u2);
		auto &probe_union =
		    pplan.Make<PhysicalUnion>(vector<LogicalType> {LogicalType::BIGINT}, union_children, idx_t(60000), true);

		// Stage 1: build side B of INNER JOIN.
		auto &s1_b = pplan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
		auto &src_b = AddStage(pplan, dplan, stage_roots, s1_b);

		// Stage 2: INNER JOIN(probe = UNION(Stage 0, Stage 0), build = Stage 1).
		auto &inner = MakeHashJoin(pplan, context, probe_union, src_b, JoinType::INNER, 0, 0);
		auto &s2_src = AddStage(pplan, dplan, stage_roots, inner);

		auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
		auto &outer = MakeHashJoin(pplan, context, s2_src, build, JoinType::INNER, 0, 0);
		const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
		REQUIRE(filters.size() == 1);
		RequireUniqueTargets(filters[0]);
		REQUIRE(filters[0].IsFor(0));
		REQUIRE(filters[0].IsFor(1));
	}

	SECTION("PhysicalPerfectHashAggregate pushes group key filters but stops on aggregate columns") {
		for (const idx_t out_col : {idx_t(0), idx_t(1)}) {
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_root = pplan.Make<PhysicalEmptyResult>(
			    vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT}, idx_t(30000));
			auto &s0_src = AddStage(pplan, dplan, stage_roots, s0_root);

			auto stats = NumericStats::CreateUnknown(LogicalType::INTEGER);
			NumericStats::SetMin(stats, Value::INTEGER(0));
			NumericStats::SetMax(stats, Value::INTEGER(99));
			vector<unique_ptr<BaseStatistics>> group_stats;
			group_stats.push_back(stats.ToUnique());
			vector<unique_ptr<Expression>> groups;
			groups.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			auto &ph = pplan.Make<PhysicalPerfectHashAggregate>(
			    context, vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT},
			    vector<unique_ptr<Expression>>(), std::move(groups), group_stats, vector<idx_t> {7}, idx_t(30000));
			ph.children.push_back(s0_src);
			auto &s1_src = AddStage(pplan, dplan, stage_roots, ph);

			const auto key_type = out_col == 0 ? LogicalType::INTEGER : LogicalType::BIGINT;
			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {key_type}, idx_t(100));
			auto &outer = MakeHashJoin(pplan, context, s1_src, build, JoinType::INNER, out_col, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
			REQUIRE(filters.size() == 1);
			RequireUniqueTargets(filters[0]);
			REQUIRE(filters[0].IsFor(0) == (out_col == 0));
			REQUIRE(filters[0].IsFor(1) == (out_col == 1));
		}
	}

	SECTION("SINGLE join blocks all runtime filter pushdown and non-binary default_collation rejects VARCHAR keys") {
		// OPT-R2-05: PlanRuntimeFilters with non-binary default_collation must emit 0 filters for plain VARCHAR keys,
		// and JoinKeyTap::GetGlobalOperatorState must throw SerializationException under default_collation = 'nocase'.
		{
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;
			auto &s0_root = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::VARCHAR}, idx_t(30000));
			auto &s0_src = AddStage(pplan, dplan, stage_roots, s0_root);
			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::VARCHAR}, idx_t(10));
			auto &join = MakeHashJoin(pplan, context, s0_src, build, JoinType::INNER, 0, 0);

			REQUIRE(PlanRuntimeFilters(dplan, stage_roots, join, true, "").size() == 1);
			REQUIRE(PlanRuntimeFilters(dplan, stage_roots, join, true, "binary").size() == 1);
			REQUIRE(PlanRuntimeFilters(dplan, stage_roots, join, true, "nocase").empty());

			// Defense-in-depth in JoinKeyTap::CreateMinMax: collated default_collation must throw cleanly, never OOB.
			Run(conn, "SET default_collation = 'nocase'");
			auto &tap = pplan.Make<JoinKeyTap>(build, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0),
			                                   idx_t(10), [](ClientContext &, shared_ptr<JoinKeyFilter>) {});
			conn.BeginTransaction();
			REQUIRE_THROWS_AS(tap.GetGlobalOperatorState(*conn.context), SerializationException);
			conn.Commit();
			Run(conn, "SET default_collation = ''");
		}

		// OPT-R2-04 & OPT-R2-05 end-to-end cluster verification.
		TestCluster cluster(3);
		TestDirectory dir;
		auto &ccon = cluster.Coordinator();
		for (int i = 0; i < 3; i++) {
			Run(ccon, "COPY (SELECT i::BIGINT AS id, 'k_' || i AS k FROM range(" + to_string(i * 4000) + ", " +
			              to_string((i + 1) * 4000) + ") t(i)) TO '" + dir.Path("rf_a_" + to_string(i) + ".parquet") +
			              "' (FORMAT PARQUET)");
		}
		Run(ccon, "COPY (SELECT 1::BIGINT AS k, 10::BIGINT AS v UNION ALL "
		          "      SELECT 9999::BIGINT AS k, 1::BIGINT AS v UNION ALL "
		          "      SELECT 9999::BIGINT AS k, 2::BIGINT AS v) TO '" +
		              dir.Path("rf_b_0.parquet") + "' (FORMAT PARQUET)");
		Run(ccon, "COPY (SELECT 1::BIGINT AS k UNION ALL SELECT 10000::BIGINT AS k) TO '" + dir.Path("rf_c_0.parquet") +
		              "' (FORMAT PARQUET)");
		Run(ccon, "COPY (SELECT i::BIGINT AS id, 'K_' || i AS k FROM range(20) t(i)) TO '" +
		              dir.Path("rf_str_b_0.parquet") + "' (FORMAT PARQUET)");

		// OPT-R2-04: Computed key GROUP BY id + 1 below SINGLE join must throw identically to single-node DuckDB.
		const string sql_single = "SELECT t.k, t.sub, c.k FROM ("
		                          "  SELECT a.k, (SELECT b.v FROM read_parquet('" +
		                          dir.Path("rf_b_*.parquet") +
		                          "') b WHERE b.k = a.k) AS sub "
		                          "  FROM (SELECT id + 1 AS k FROM read_parquet('" +
		                          dir.Path("rf_a_*.parquet") +
		                          "') GROUP BY id + 1) a"
		                          ") t JOIN read_parquet('" +
		                          dir.Path("rf_c_*.parquet") + "') c ON t.k = c.k";
		Run(ccon, "SET duckskein_execution = 'off'");
		REQUIRE(ccon.Query(sql_single)->HasError());
		Run(ccon, "SET duckskein_execution = 'on'");
		REQUIRE_THAT(cluster.FailDistributed(sql_single), Contains("More than one row"));

		// OPT-R2-05: Non-binary default_collation = 'nocase' VARCHAR join matches local DuckDB without crashing.
		Run(ccon, "SET default_collation = 'nocase'");
		const string sql_nocase = "SELECT count(*) FROM read_parquet('" + dir.Path("rf_a_*.parquet") +
		                          "') a JOIN read_parquet('" + dir.Path("rf_str_b_*.parquet") +
		                          "') b ON a.k = b.k WHERE b.id < 10";
		cluster.Compare(sql_nocase);
		Run(ccon, "SET default_collation = ''");
	}
}
