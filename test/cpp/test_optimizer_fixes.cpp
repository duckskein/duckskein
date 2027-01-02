#include "catch.hpp"
#include "test_cluster.hpp"

#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/physical_dp.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/runtime_filter_planner.hpp"

#include <fstream>
#include <limits>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

idx_t CountSubstr(const string &haystack, const string &needle) {
	idx_t count = 0;
	for (size_t pos = haystack.find(needle); pos != string::npos; pos = haystack.find(needle, pos + needle.size())) {
		count++;
	}
	return count;
}

string Explain(Connection &con, const string &sql) {
	return GetPlan(*Run(con, "EXPLAIN " + sql));
}

} // namespace

TEST_CASE("A1: Join-order filtered-relation tracking does not virally propagate across binary joins (DSK-OPT-001)",
          "[join_order][dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	auto &con = cluster.Coordinator();

	// Three equal-size tables: A has a selective filter (`a.tag = 0`), while B and C are unfiltered.
	// Before fixing A1, joining A with B virally poisoned B and C and treated any multi-relation set as filtered.
	tables.Create("a", 24000, "(i % 2000)::BIGINT AS k, (i % 100)::BIGINT AS tag, i::BIGINT AS va");
	tables.Create("b", 24000, "(i % 2000)::BIGINT AS k, (i % 3000)::BIGINT AS m, i::BIGINT AS vb");
	tables.Create("c", 24000, "(i % 3000)::BIGINT AS m, (i % 1500)::BIGINT AS n, i::BIGINT AS vc");
	tables.Create("d", 24000, "(i % 1500)::BIGINT AS n, i::BIGINT AS vd");

	const string sql = "SELECT count(*), sum(a.va + b.vb + c.vc + d.vd) "
	                   "FROM a JOIN b ON a.k = b.k "
	                   "JOIN c ON b.m = c.m "
	                   "JOIN d ON c.n = d.n "
	                   "WHERE a.tag = 0";
	cluster.Compare(sql);

	// Also verify multi-branch CTE where one CTE is filtered and another is unfiltered produces exact results
	// without leaking `is_filtered` across unrelated joins.
	const string cte_sql = "WITH fa AS MATERIALIZED (SELECT k, va FROM a WHERE tag < 5), "
	                       "     ub AS MATERIALIZED (SELECT k, m, vb FROM b) "
	                       "SELECT count(*), sum(fa.va + ub.vb + c.vc) "
	                       "FROM fa JOIN ub ON fa.k = ub.k JOIN c ON ub.m = c.m";
	cluster.Compare(cte_sql);
	REQUIRE(StringUtil::Contains(Explain(con, cte_sql), "Exchange:"));
}

TEST_CASE("A9: PhysicalDP preferred hash columns drive PlaceJoin, PlaceAggregate, and PlaceWindow (DSK-OPT-026)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	auto &con = cluster.Coordinator();

	tables.Create("wsrc", 18000,
	              "(i % 300)::BIGINT AS a, (i % 40)::BIGINT AS b, (i % 50)::BIGINT AS c, i::BIGINT AS v");
	tables.Create("wdim", 18000, "(i % 300)::BIGINT AS a, (i % 40)::BIGINT AS b, (i * 2)::BIGINT AS w");

	SECTION("PlaceWindow adopts narrowed DP hash preference from upstream join without extra repartition") {
		// Upstream join partitions on `a`; downstream WINDOW partitions on `(a, b)`. Since `{a}` is a subset of
		// `{a, b}`, DP narrows WINDOW to `{a}` so zero extra repartition is needed between JOIN and WINDOW!
		const string sql = "SELECT a, b, sum(total) OVER (PARTITION BY a, b) AS win_s FROM ("
		                   "  SELECT s.a, s.b, s.v + d.w AS total "
		                   "  FROM wsrc s JOIN wdim d ON s.a = d.a"
		                   ") j ORDER BY a, b, win_s LIMIT 50";
		cluster.Compare(sql, /*ordered=*/true);
		const string plan = Explain(con, sql);
		INFO(plan);
		// Only the two inputs to the join repartition on `a` (2 REPARTITION exchanges), NOT a 3rd for WINDOW!
		REQUIRE(CountSubstr(plan, "Kind: REPARTITION") == 2);
	}

	SECTION("PlaceAggregate and PlaceJoin honor narrower DP preference over wider top-down keys") {
		// Join on `(a, b)` followed by `GROUP BY a, b, c` and `WINDOW PARTITION BY a, b`: DP aligns the join and
		// aggregate on `{a, b}` (a single pair of join repartitions, zero extra shuffle for GROUP BY or WINDOW).
		const string sql = "SELECT a, b, c, sv, sum(sv) OVER (PARTITION BY a, b) AS ws FROM ("
		                   "  SELECT s.a, s.b, s.c, sum(s.v + d.w) AS sv "
		                   "  FROM wsrc s JOIN wdim d ON s.a = d.a AND s.b = d.b "
		                   "  GROUP BY s.a, s.b, s.c"
		                   ") agg ORDER BY a, b, c LIMIT 50";
		cluster.Compare(sql, /*ordered=*/true);
		const string plan = Explain(con, sql);
		INFO(plan);
		REQUIRE(CountSubstr(plan, "Kind: REPARTITION") == 2);
	}
}

TEST_CASE("A10: PhysicalDP handles mixed UNION, replicated UNION, ORDER/TOP_N/LIMIT, and Coordinator operators "
          "(DSK-OPT-026)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	auto &con = cluster.Coordinator();

	tables.Create("u1", 12000, "(i % 200)::BIGINT AS k, i::BIGINT AS v");
	tables.Create("u2", 12000, "(i % 200)::BIGINT AS k, (i * 3)::BIGINT AS v");
	tables.Create("u_small1", 200, "i::BIGINT AS k, i::BIGINT AS v");
	tables.Create("u_small2", 200, "i::BIGINT AS k, (i * 2)::BIGINT AS v");
	Run(con, "CREATE TABLE local_u AS SELECT (i % 200)::BIGINT AS k, i::BIGINT AS v FROM range(500) t(i)");

	SECTION("Mixed SINGLE_COORD + PARTITIONED UNION ALL executes accurately without crashing") {
		const string sql = "SELECT k, sum(v) AS sv FROM ("
		                   "  SELECT k, v FROM u1 "
		                   "  UNION ALL "
		                   "  SELECT k, v FROM local_u"
		                   ") u GROUP BY k ORDER BY k LIMIT 40";
		cluster.Compare(sql, /*ordered=*/true);
	}

	SECTION("UNION ALL of two replicated small tables stays distributed when joined with large table") {
		const string sql = "SELECT count(*), sum(u1.v + s.v) "
		                   "FROM u1 JOIN (SELECT k, v FROM u_small1 UNION ALL SELECT k, v FROM u_small2) s "
		                   "ON u1.k = s.k";
		cluster.Compare(sql);
	}

	SECTION("Hash-aligned UNION ALL above grouped branches preserves partitioning into downstream GROUP BY") {
		const string sql = "SELECT k, sum(sv) AS grand FROM ("
		                   "  SELECT k, sum(v) AS sv FROM u1 GROUP BY k "
		                   "  UNION ALL "
		                   "  SELECT k, sum(v) AS sv FROM u2 GROUP BY k"
		                   ") u GROUP BY k ORDER BY k LIMIT 40";
		cluster.Compare(sql, /*ordered=*/true);
		const string plan = Explain(con, sql);
		INFO(plan);
		// Only 2 repartitions (one per branch) — downstream GROUP BY reuses the union's `{k}` partitioning!
		REQUIRE(CountSubstr(plan, "Kind: REPARTITION") == 2);
	}

	SECTION("ORDER BY, TOP_N, LIMIT, and default Coordinator operators cost GatherCost accurately") {
		// TOP_N + LIMIT over partitioned scan.
		cluster.Compare("SELECT k, v FROM u1 ORDER BY v DESC LIMIT 25", /*ordered=*/true);
		// ASOF JOIN (Coordinator default operator) over partitioned scans.
		cluster.Compare("SELECT count(*), coalesce(sum(a.v), 0) FROM "
		                "(SELECT k, v FROM u_small1) a ASOF JOIN (SELECT k, v FROM u_small2) b ON a.k >= b.k");
	}
}

TEST_CASE("A13: RuntimeFilterPlanner and DistributedCostModel prevent overflow and enforce Bloom drop cap "
          "(DSK-FILTER-006, DSK-OPT-004)",
          "[runtime_filter][dp_optimizer]") {
	SECTION("DistributedCostModel::RuntimeFilterFactor returns 1.0 above MAX_RUNTIME_FILTER_BLOOM_KEYS") {
		DistributedCostConfig cfg;
		cfg.worker_count = 4;
		const DistributedCostModel model(cfg);
		const double huge_build = double(DistributedCostModel::MAX_RUNTIME_FILTER_BLOOM_KEYS) + 1.0;
		const double huge_probe = huge_build * 20.0;
		// Even with a 20x ratio and selective build, exceeding Bloom drop capacity must disable RF discount.
		REQUIRE(model.RuntimeFilterFactor(huge_build, huge_probe, huge_build, /*build_filtered=*/true) == 1.0);
		REQUIRE(model.RuntimeFilterFactor(huge_build, huge_probe, huge_build, /*build_filtered=*/false) == 1.0);
		// Just within the Bloom drop limit with a 20x ratio still earns a discount (< 1.0).
		const double ok_build = double(DistributedCostModel::MAX_RUNTIME_FILTER_BLOOM_KEYS);
		REQUIRE(model.RuntimeFilterFactor(ok_build, ok_build * 20.0, ok_build, /*build_filtered=*/true) < 1.0);
	}

	SECTION("RuntimeFilterPlanner::IsWorthwhile avoids uint64_t overflow and drops > 33.5M build keys") {
		DuckDB db(nullptr);
		auto run_rf_planner = [&](idx_t probe_est, idx_t build_est) {
			DistributedPlan plan;
			plan.workers = {"w0", "w1"};
			for (uint32_t s = 0; s < 2; s++) {
				Stage st;
				st.id = s;
				st.participants = {0, 1};
				plan.stages.push_back(std::move(st));
				Exchange ex;
				ex.id = s;
				ex.kind = ExchangeKind::REPARTITION;
				ex.hash_columns = {0};
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0, 1};
				ex.consumers = {0, 1};
				plan.exchanges.push_back(std::move(ex));
			}

			PhysicalPlan holder(Allocator::Get(*db.instance));
			// Stage 0 root: a dummy table scan whose estimated_cardinality = probe_est.
			auto &probe_scan = holder.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, probe_est);
			auto &build_scan = holder.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, build_est);
			auto &probe_src = CreateExchangeSource(holder, plan.exchanges[0], probe_est);
			auto &build_src = CreateExchangeSource(holder, plan.exchanges[1], build_est);
			auto &join = holder
			                 .Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                         JoinType::INNER, probe_est)
			                 .Cast<PhysicalHashJoin>();
			join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             ExpressionType::COMPARE_EQUAL);
			join.children.push_back(probe_src);
			join.children.push_back(build_src);

			vector<reference<PhysicalOperator>> stage_roots {probe_scan, build_scan};
			return PlanRuntimeFilters(plan, stage_roots, join);
		};

		// Overflow test: build_est = UINT64_MAX / 5 used to wrap `build_est * 10` around uint64_t!
		const idx_t overflow_keys = std::numeric_limits<idx_t>::max() / 5;
		REQUIRE(run_rf_planner(/*probe_est=*/1000000, /*build_est=*/overflow_keys).empty());

		// Bloom capacity test: build_est > MAX_RUNTIME_FILTER_BLOOM_KEYS (33,554,432) is dropped even when
		// probe_est = 100 * build_est.
		const idx_t over_bloom = DistributedCostModel::MAX_RUNTIME_FILTER_BLOOM_KEYS + 1;
		REQUIRE(run_rf_planner(/*probe_est=*/over_bloom * 100, /*build_est=*/over_bloom).empty());

		// Multi-column-only TableFilter on build scan counts as row-reducing (allowing an RF at ratio 2.5 < 10).
		Connection rf_con(db);
		TestDirectory rf_dir;
		const string rf_build_file = rf_dir.Path("rf_mc_build.parquet");
		Run(rf_con, "COPY (SELECT i::BIGINT AS a, (i % 10)::BIGINT AS b FROM range(2000) t(i)) TO '" + rf_build_file +
		                "' (FORMAT PARQUET)");
		rf_con.BeginTransaction();
		auto &ctx = *rf_con.context;
		Parser parser(ctx);
		parser.ParseQuery("SELECT a, b FROM read_parquet('" + rf_build_file + "')");
		Planner planner(ctx);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, ctx);
		auto logical = optimizer.Optimize(std::move(planner.plan));
		PhysicalPlanGenerator phys_gen(ctx);
		auto phys_plan = phys_gen.Plan(std::move(logical));
		PhysicalTableScan *build_scan = nullptr;
		std::function<void(PhysicalOperator &)> find_scan = [&](PhysicalOperator &op) {
			if (!build_scan && op.type == PhysicalOperatorType::TABLE_SCAN) {
				build_scan = &op.Cast<PhysicalTableScan>();
				return;
			}
			for (auto &ch : op.children) {
				find_scan(ch.get());
			}
		};
		find_scan(phys_plan->Root());
		REQUIRE(build_scan != nullptr);
		build_scan->estimated_cardinality = 2000;
		build_scan->table_filters = make_uniq<TableFilterSet>();

		DistributedPlan rf_plan;
		rf_plan.workers = {"w0", "w1"};
		for (uint32_t s = 0; s < 2; s++) {
			Stage st;
			st.id = s;
			st.participants = {0, 1};
			rf_plan.stages.push_back(st);
			Exchange ex;
			ex.id = s;
			ex.kind = ExchangeKind::REPARTITION;
			ex.hash_columns = {0};
			ex.types = {LogicalType::BIGINT};
			ex.producers = {0, 1};
			ex.consumers = {0, 1};
			rf_plan.exchanges.push_back(ex);
		}
		PhysicalPlan holder(Allocator::Get(*db.instance));
		auto &probe_scan = holder.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, 5000);
		auto &probe_src = CreateExchangeSource(holder, rf_plan.exchanges[0], 5000);
		auto &build_src = CreateExchangeSource(holder, rf_plan.exchanges[1], 2000);
		auto &join = holder
		                 .Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
		                                         JoinType::INNER, 5000)
		                 .Cast<PhysicalHashJoin>();
		join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                             ExpressionType::COMPARE_EQUAL);
		join.children.push_back(probe_src);
		join.children.push_back(build_src);
		vector<reference<PhysicalOperator>> stage_roots {probe_scan, *build_scan};

		// Unfiltered build scan at 2000 vs 5000 (ratio 2.5 < 10): no RF planned.
		REQUIRE(PlanRuntimeFilters(rf_plan, stage_roots, join).empty());

		// Push ONLY a multi-column TableFilter (`a > b`): build scan now reduces rows -> 1 RF planned!
		auto mc_expr = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                                 make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                                                 make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1));
		build_scan->table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    std::move(mc_expr), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
		REQUIRE(!build_scan->table_filters->HasFilters());
		REQUIRE(build_scan->table_filters->HasMultiColumnFilters());
		const auto rfs = PlanRuntimeFilters(rf_plan, stage_roots, join);
		REQUIRE(rfs.size() == 1);
		rf_con.Rollback();
	}
}

TEST_CASE("M5-A3: Hive-partitioned GROUP BY partition_col with LIMIT does not crash Workers (DSK-OPT-037, DSK-OPT-038)",
          "[dp_optimizer][order_preservation]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const string hive_dir = dir.Path("hive_grp_limit");
	Run(con, "COPY (SELECT (i % 6)::INTEGER AS p, (i % 500)::BIGINT AS k, i::BIGINT AS v FROM range(12000) t(i)) "
	         "TO '" +
	             hive_dir + "' (FORMAT PARQUET, PARTITION_BY (p))");
	const string hive_glob = hive_dir + "/*/*.parquet";

	Run(con, "SET preserve_insertion_order = true");

	// Directly reproduces the M5-A3 crash: Hive-partitioned GROUP BY on partition column + LIMIT under
	// preserve_insertion_order = true previously emitted PhysicalLimit over an operator lacking batch index support!
	const string q_limit =
	    "SELECT p, sum(v) AS sv FROM read_parquet('" + hive_glob + "', hive_partitioning = true) GROUP BY p LIMIT 3";
	const string plan_limit = Explain(con, q_limit);
	INFO(plan_limit);
	REQUIRE(StringUtil::Contains(plan_limit, "Streaming Limit"));
	const auto res_limit = Run(con, q_limit);
	REQUIRE(!res_limit->HasError());
	REQUIRE(res_limit->RowCount() == 3);

	// LIMIT + OFFSET variant also runs cleanly without crashing Workers.
	const string q_offset = "SELECT p, count(*) AS cnt FROM read_parquet('" + hive_glob +
	                        "', hive_partitioning = true) GROUP BY p LIMIT 2 OFFSET 2";
	const auto res_offset = Run(con, q_offset);
	REQUIRE(!res_offset->HasError());
	REQUIRE(res_offset->RowCount() == 2);

	// Verify exact values match single-node DuckDB when wrapped with deterministic ORDER BY outside or checking set.
	const string q_full =
	    "SELECT p, sum(v) AS sv FROM read_parquet('" + hive_glob + "', hive_partitioning = true) GROUP BY p LIMIT 100";
	cluster.Compare(q_full);

	// Also verify Hive-partitioned join + GROUP BY p + LIMIT runs cleanly.
	const string q_join_limit = "SELECT a.p, sum(a.v) AS sv "
	                            "FROM read_parquet('" +
	                            hive_glob +
	                            "', hive_partitioning = true) a "
	                            "JOIN read_parquet('" +
	                            hive_glob +
	                            "', hive_partitioning = true) b ON a.p = b.p AND a.k = b.k "
	                            "GROUP BY a.p LIMIT 2";
	const auto res_jl = Run(con, q_join_limit);
	REQUIRE(!res_jl->HasError());
	REQUIRE(res_jl->RowCount() == 2);
}

TEST_CASE("M5-A4: Coordinator-only RHS exceeding MaxBroadcastBytes is never broadcast (DSK-OPT-004, DSK-OPT-025)",
          "[dp_optimizer][join_order]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	// 120,000-row fact table with 500 B padding (~64 MB total) so DuckDB's BuildSideProbeSideOptimizer keeps
	// `coord_wide` (15,000 rows) strictly on the RHS and coord_gather (~16.1M) >> coord_bcast (~5.1M).
	for (int p = 0; p < 3; p++) {
		const idx_t start = static_cast<idx_t>(p) * 40000;
		const idx_t end = start + 40000;
		Run(con, "COPY (SELECT (i % 15000)::BIGINT AS k, i::BIGINT AS v1, (i + 1)::BIGINT AS v2, "
		         "             repeat('f', 500) || lpad(i::VARCHAR, 6, '0') AS pad "
		         "      FROM range(" +
		             to_string(start) + ", " + to_string(end) + ") t(i)) TO '" +
		             dir.Path("m5a4_fact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
	}
	// Local Coordinator table: 15,000 rows x (1 BIGINT + 18 VARCHAR) = 15,000 * 584 B = ~8.76 MB (> 8 MB
	// MaxBroadcastBytes at 64MB memory_limit, < 32 MB MaxBroadcastBytes at 256MB memory_limit).
	Run(con, "CREATE TABLE coord_wide AS "
	         "SELECT i::BIGINT AS k, "
	         "       'a' AS c0, 'b' AS c1, 'c' AS c2, 'd' AS c3, 'e' AS c4, 'f' AS c5, "
	         "       'g' AS c6, 'h' AS c7, 'i' AS c8, 'j' AS c9, 'k' AS c10, 'l' AS c11, "
	         "       'm' AS c12, 'n' AS c13, 'o' AS c14, 'p' AS c15, 'q' AS c16, 'r' AS c17 "
	         "FROM range(15000) t(i)");

	// Reference every column c0..c17 so column pruning cannot shrink `coord_wide`'s estimated row width.
	const string sql = "SELECT count(*), "
	                   "       sum(f.v1 + f.v2 + length(f.pad) + length(c.c0) + length(c.c1) + length(c.c2) + "
	                   "           length(c.c3) + length(c.c4) + length(c.c5) + length(c.c6) + length(c.c7) + "
	                   "           length(c.c8) + length(c.c9) + length(c.c10) + length(c.c11) + length(c.c12) + "
	                   "           length(c.c13) + length(c.c14) + length(c.c15) + length(c.c16) + length(c.c17)) "
	                   "FROM read_parquet('" +
	                   dir.Path("m5a4_fact_*.parquet") +
	                   "') f "
	                   "LEFT JOIN coord_wide c ON f.k = c.k";

	// Positive control: at 256MB memory_limit (MaxBroadcastBytes = 32 MB), coord_bcast < coord_gather so the
	// Coordinator table IS broadcast (proving the 64MB assertion below is strictly enforced by
	// CanBroadcastWithinBudget).
	Run(con, "SET memory_limit = '256MB'");
	const string plan_256 = Explain(con, sql);
	INFO(plan_256);
	REQUIRE(CountSubstr(plan_256, "Kind: BROADCAST") == 1);

	// Guarded case: at 64MB memory_limit (MaxBroadcastBytes = 8 MB), 9.84 MB exceeds the cap and MUST NOT broadcast!
	Run(con, "SET memory_limit = '64MB'");
	const string plan_64 = Explain(con, sql);
	INFO(plan_64);
	REQUIRE(CountSubstr(plan_64, "Kind: BROADCAST") == 0);

	Run(con, "RESET memory_limit");
	cluster.Compare(sql);
}

TEST_CASE("General-OLAP: Wide Parquet column widths, query-wide broadcast budget, and low-NDV skew guard "
          "(DSK-OPT-004, DSK-OPT-026)",
          "[dp_optimizer][join_order]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	SECTION("Wide JSON VARCHAR and LIST<FLOAT> embedding Parquet tables block OOM broadcasts") {
		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT (i % 2000)::BIGINT AS k, i::BIGINT AS v, "
			         "             repeat('f', 500) || lpad(i::VARCHAR, 6, '0') AS fpad "
			         "      FROM range(" +
			             to_string(p * 10000) + ", " + to_string((p + 1) * 10000) + ") t(i)) TO '" +
			             dir.Path("wfact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			// 2,000 rows total (~667/file) with distinct 8 KiB JSON payloads (~16 MiB actual >> 8 MiB
			// MaxBroadcastBytes, even though naive 32 B/VARCHAR estimated only ~80 KiB!).
			Run(con, "COPY (SELECT (" + to_string(p * 667) +
			             " + i)::BIGINT AS k, repeat('j', 8000) || lpad(i::VARCHAR, 6, '0') AS json_payload "
			             "      FROM range(667) t(i)) TO '" +
			             dir.Path("wjson_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			// 1,500 rows total (~500/file) with a 1536-float embedding (~9.2 MiB actual >> 8 MiB MaxBroadcastBytes).
			Run(con, "COPY (SELECT (" + to_string(p * 500) +
			             " + i)::BIGINT AS k, list_transform(range(1536), lambda x: (x + i)::FLOAT) AS emb "
			             "      FROM range(500) t(i)) TO '" +
			             dir.Path("wemb_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}

		// 64MB memory_limit -> MaxBroadcastBytes = 8 MB. Both f (15 MB) and d (16 MB / 9.2 MB) exceed 8 MB!
		Run(con, "SET memory_limit = '64MB'");
		const string json_sql = "SELECT count(*), sum(length(f.fpad) + length(d.json_payload)) "
		                        "FROM read_parquet('" +
		                        dir.Path("wfact_*.parquet") + "') f JOIN read_parquet('" + dir.Path("wjson_*.parquet") +
		                        "') d ON f.k = d.k";
		const string json_plan = Explain(con, json_sql);
		INFO(json_plan);
		REQUIRE(CountSubstr(json_plan, "Kind: BROADCAST") == 0);
		REQUIRE(CountSubstr(json_plan, "Kind: REPARTITION") >= 2);

		const string emb_sql = "SELECT count(*), sum(length(f.fpad) + len(d.emb)) "
		                       "FROM read_parquet('" +
		                       dir.Path("wfact_*.parquet") + "') f JOIN read_parquet('" + dir.Path("wemb_*.parquet") +
		                       "') d ON f.k = d.k";
		const string emb_plan = Explain(con, emb_sql);
		INFO(emb_plan);
		REQUIRE(CountSubstr(emb_plan, "Kind: BROADCAST") == 0);
		REQUIRE(CountSubstr(emb_plan, "Kind: REPARTITION") >= 2);
		Run(con, "RESET memory_limit");
		cluster.Compare(json_sql);
		cluster.Compare(emb_sql);
	}

	SECTION("Query-wide conservative broadcast budget caps cumulative broadcasts across multi-way star joins") {
		for (int p = 0; p < 3; p++) {
			// Fact table: 45,000 rows x ~540 B = ~24 MB so broadcasting a 6 MB dim is strictly cheaper than shuffling
			// the fact table whenever query broadcast budget allows.
			Run(con, "COPY (SELECT (i % 2700)::BIGINT AS k1, (i % 2700)::BIGINT AS k2, "
			         "             (i % 2700)::BIGINT AS k3, (i % 2700)::BIGINT AS k4, i::BIGINT AS v, "
			         "             repeat('f', 500) || lpad(i::VARCHAR, 6, '0') AS fpad "
			         "      FROM range(" +
			             to_string(p * 15000) + ", " + to_string((p + 1) * 15000) + ") t(i)) TO '" +
			             dir.Path("star_f_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			for (int d = 1; d <= 4; d++) {
				// Each dim has 2,700 rows x distinct ~2,200 B payload = ~6.0 MB (< 8 MB individual MaxBroadcastBytes
				// under 64MB memory_limit, but 3 * 6.0 MB = 18 MB > 16 MB MaxQueryBroadcastBytes!).
				Run(con, "COPY (SELECT (" + to_string(p * 900) +
				             " + i)::BIGINT AS k, repeat('d', 2200) || lpad(i::VARCHAR, 6, '0') AS p "
				             "      FROM range(900) t(i)) TO '" +
				             dir.Path("star_d" + to_string(d) + "_" + to_string(p) + ".parquet") +
				             "' (FORMAT PARQUET)");
			}
		}

		Run(con, "SET memory_limit = '64MB'");
		const string star_sql =
		    "SELECT count(*), sum(f.v + length(f.fpad) + length(d1.p) + length(d2.p) + length(d3.p) + length(d4.p)) "
		    "FROM read_parquet('" +
		    dir.Path("star_f_*.parquet") +
		    "') f "
		    "JOIN read_parquet('" +
		    dir.Path("star_d1_*.parquet") +
		    "') d1 ON f.k1 = d1.k "
		    "JOIN read_parquet('" +
		    dir.Path("star_d2_*.parquet") +
		    "') d2 ON f.k2 = d2.k "
		    "JOIN read_parquet('" +
		    dir.Path("star_d3_*.parquet") +
		    "') d3 ON f.k3 = d3.k "
		    "JOIN read_parquet('" +
		    dir.Path("star_d4_*.parquet") + "') d4 ON f.k4 = d4.k";
		const string star_plan = Explain(con, star_sql);
		INFO(star_plan);
		// Query-wide budget (16 MB) allows at most 2 of these ~6.0 MB dims to broadcast simultaneously;
		// the remaining joins must fall back to REPARTITION rather than OOMing Workers!
		REQUIRE(CountSubstr(star_plan, "Kind: BROADCAST") <= 2);
		REQUIRE(CountSubstr(star_plan, "Kind: REPARTITION") >= 2);
		Run(con, "RESET memory_limit");
		cluster.Compare(star_sql);
	}

	SECTION("Low-cardinality integer key guard prevents skew narrowing while high-NDV surrogate key still narrows") {
		for (int p = 0; p < 3; p++) {
			// tenant_id has domain 2 ([0, 1]) -> low-cardinality skew risk; cust_id has domain 500 -> safe to narrow!
			Run(con, "COPY (SELECT (i % 2)::INTEGER AS tenant_id, (i % 500)::INTEGER AS cust_id, "
			         "             i::BIGINT AS order_id, (i % 100)::BIGINT AS amt "
			         "      FROM range(" +
			             to_string(p * 10000) + ", " + to_string((p + 1) * 10000) + ") t(i)) TO '" +
			             dir.Path("skew_a_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT (i % 2)::INTEGER AS tenant_id, (i % 500)::INTEGER AS cust_id, "
			         "             i::BIGINT AS order_id, (i % 50)::BIGINT AS bonus "
			         "      FROM range(" +
			             to_string(p * 10000) + ", " + to_string((p + 1) * 10000) + ") t(i)) TO '" +
			             dir.Path("skew_b_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string a_glob = dir.Path("skew_a_*.parquet");
		const string b_glob = dir.Path("skew_b_*.parquet");

		// Low-NDV `tenant_id` (domain = 2): join on `(tenant_id, order_id)` under `GROUP BY tenant_id` must NOT
		// narrow join shuffle onto `tenant_id` alone (must keep both keys so rows spread evenly across Workers).
		const string low_ndv_sql = "SELECT a.tenant_id, sum(a.amt + b.bonus) "
		                           "FROM read_parquet('" +
		                           a_glob + "') a JOIN read_parquet('" + b_glob +
		                           "') b ON a.tenant_id = b.tenant_id AND a.order_id = b.order_id "
		                           "GROUP BY a.tenant_id ORDER BY a.tenant_id";
		const string low_plan = Explain(con, low_ndv_sql);
		INFO(low_plan);
		// Must keep both join keys (2 join REPARTITIONs + 1 separate 2-stage GROUP BY REPARTITION = 3), proving
		// the join did NOT narrow onto the 2-value low-NDV `tenant_id` column!
		REQUIRE(CountSubstr(low_plan, "Kind: REPARTITION") == 3);
		cluster.Compare(low_ndv_sql, /*ordered=*/true);

		// High-NDV `cust_id` (domain = 500): join on `(cust_id, order_id)` under `GROUP BY cust_id` SHOULD narrow
		// onto `cust_id` alone so the aggregate reuses the join's partitioning with zero extra shuffle!
		const string high_ndv_sql = "SELECT a.cust_id, sum(a.amt + b.bonus) "
		                            "FROM read_parquet('" +
		                            a_glob + "') a JOIN read_parquet('" + b_glob +
		                            "') b ON a.cust_id = b.cust_id AND a.order_id = b.order_id "
		                            "GROUP BY a.cust_id ORDER BY a.cust_id LIMIT 30";
		const string high_plan = Explain(con, high_ndv_sql);
		INFO(high_plan);
		REQUIRE(CountSubstr(high_plan, "Kind: REPARTITION") == 2);
		cluster.Compare(high_ndv_sql, /*ordered=*/true);
	}

	SECTION("CutRangeStage keeps stage_row_bytes aligned for subsequent wide materialized CTE stages") {
		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT (i % 2000)::BIGINT AS k, i::BIGINT AS ord, (i % 100)::BIGINT AS v FROM range(" +
			             to_string(p * 1000) + ", " + to_string((p + 1) * 1000) + ") t(i)) TO '" +
			             dir.Path("rng_narrow_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT (" + to_string(p * 667) +
			             " + i)::BIGINT AS k, repeat('w', 8000) || lpad(i::VARCHAR, 6, '0') AS json_payload "
			             "      FROM range(667) t(i)) TO '" +
			             dir.Path("rng_wide_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT (i % 2000)::BIGINT AS k, repeat('f', 1500) || lpad(i::VARCHAR, 6, '0') AS fpad "
			         "      FROM range(" +
			             to_string(p * 15000) + ", " + to_string((p + 1) * 15000) + ") t(i)) TO '" +
			             dir.Path("rng_fact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}

		// `ord_c` cuts a RANGE stage (Stage 0) + MATERIALIZED stage (Stage 1) before `wide_c` cuts its MATERIALIZED
		// stage (Stage 2). Without RecordStageMetadata in CutRangeStage, stage_row_bytes shifted off-by-1 so `wide_c`
		// lost its Parquet-measured 8 KiB width and was erroneously broadcast under 64MB memory_limit!
		const string sql = "WITH ord_c AS MATERIALIZED (SELECT k, ord, v FROM read_parquet('" +
		                   dir.Path("rng_narrow_*.parquet") +
		                   "') ORDER BY ord), "
		                   "     wide_c AS MATERIALIZED (SELECT k, json_payload FROM read_parquet('" +
		                   dir.Path("rng_wide_*.parquet") +
		                   "')) "
		                   "SELECT count(*), sum(length(f.fpad) + length(w.json_payload)) + (SELECT max(v) FROM ord_c) "
		                   "FROM read_parquet('" +
		                   dir.Path("rng_fact_*.parquet") + "') f JOIN wide_c w ON f.k = w.k";

		// Positive control: under 256MB (32 MB broadcast cap), wide_c (~16 MB) IS broadcast.
		Run(con, "SET memory_limit = '256MB'");
		const string plan_256 = Explain(con, sql);
		INFO(plan_256);
		REQUIRE(CountSubstr(plan_256, "Kind: RANGE") >= 1);
		REQUIRE(CountSubstr(plan_256, "Kind: BROADCAST") == 1);

		// Guarded case: under 64MB (8 MB broadcast cap), wide_c (~16 MB) MUST NOT broadcast!
		Run(con, "SET memory_limit = '64MB'");
		const string plan_64 = Explain(con, sql);
		INFO(plan_64);
		REQUIRE(CountSubstr(plan_64, "Kind: RANGE") >= 1);
		REQUIRE(CountSubstr(plan_64, "Kind: BROADCAST") == 0);
		REQUIRE(CountSubstr(plan_64, "Kind: REPARTITION") >= 2);

		Run(con, "RESET memory_limit");
		cluster.Compare(sql);
	}

	SECTION("Leading 0-row Parquet file followed by wide 8 KiB JSON files detects width from file 1 and refreshes "
	        "across queries") {
		// File 0 has 0 rows; files 1..2 hold 100 rows each of distinct 8 KiB JSON payloads (Parquet width ~8 KiB
		// pushes estimated bytes well over 8 MB under 64MB limit while staying under 32 MB under 256MB limit).
		Run(con, "COPY (SELECT 0::BIGINT AS k, ''::VARCHAR AS json_payload WHERE 1 = 0) TO '" +
		             dir.Path("lead0_wjson_0.parquet") + "' (FORMAT PARQUET)");
		for (int p = 1; p <= 2; p++) {
			Run(con, "COPY (SELECT (" + to_string((p - 1) * 100) +
			             " + i)::BIGINT AS k, repeat('j', 8000) || lpad(i::VARCHAR, 6, '0') AS json_payload "
			             "      FROM range(100) t(i)) TO '" +
			             dir.Path("lead0_wjson_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT (i % 2000)::BIGINT AS k, repeat('f', 1500) || lpad(i::VARCHAR, 6, '0') AS fpad "
			         "      FROM range(" +
			             to_string(p * 15000) + ", " + to_string((p + 1) * 15000) + ") t(i)) TO '" +
			             dir.Path("lead0_wfact_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}

		const string sql = "SELECT count(*), sum(length(f.fpad) + length(d.json_payload)) "
		                   "FROM read_parquet('" +
		                   dir.Path("lead0_wfact_*.parquet") + "') f JOIN read_parquet('" +
		                   dir.Path("lead0_wjson_*.parquet") + "') d ON f.k = d.k";

		// Positive control under 256MB: broadcasts when within 32 MB budget.
		Run(con, "SET memory_limit = '256MB'");
		const string plan_256 = Explain(con, sql);
		INFO(plan_256);
		REQUIRE(CountSubstr(plan_256, "Kind: BROADCAST") == 1);

		// Guarded case under 64MB (8 MB cap): probes file 1, detects ~8 KiB width, and blocks OOM broadcast!
		Run(con, "SET memory_limit = '64MB'");
		const string plan_64 = Explain(con, sql);
		INFO(plan_64);
		REQUIRE(CountSubstr(plan_64, "Kind: BROADCAST") == 0);
		REQUIRE(CountSubstr(plan_64, "Kind: REPARTITION") >= 2);
		Run(con, "RESET memory_limit");
		cluster.Compare(sql);

		// Cross-query cache invalidation: overwrite a Parquet file from narrow (broadcastable) to wide 8 KiB
		// (blocked) on the same connection and verify StatementWidthCacheState does not retain stale widths.
		const string mut_dim = dir.Path("mut_dim.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS k, 'ok' AS payload FROM range(2000) t(i)) TO '" + mut_dim +
		             "' (FORMAT PARQUET)");
		const string mut_sql = "SELECT count(*), sum(length(f.fpad) + length(d.payload)) "
		                       "FROM read_parquet('" +
		                       dir.Path("lead0_wfact_*.parquet") + "') f JOIN read_parquet('" + mut_dim +
		                       "') d ON f.k = d.k";
		Run(con, "SET memory_limit = '64MB'");
		const string plan_narrow = Explain(con, mut_sql);
		INFO(plan_narrow);
		REQUIRE(CountSubstr(plan_narrow, "Kind: BROADCAST") == 1);

		Run(con, "COPY (SELECT i::BIGINT AS k, repeat('z', 8000) || lpad(i::VARCHAR, 6, '0') AS payload "
		         "      FROM range(2000) t(i)) TO '" +
		             mut_dim + "' (FORMAT PARQUET)");
		const string plan_wide = Explain(con, mut_sql);
		INFO(plan_wide);
		REQUIRE(CountSubstr(plan_wide, "Kind: BROADCAST") == 0);
		REQUIRE(CountSubstr(plan_wide, "Kind: REPARTITION") >= 2);
		Run(con, "RESET memory_limit");
	}

	SECTION("Simple scan/ungrouped-aggregate plans skip redundant Parquet footer inspection") {
		TestDirectory dir;
		TestCluster cluster(2, 1);
		auto &con = cluster.Coordinator();

		const string pq_path = dir.Path("prefetch_overlap.parquet");
		const string prof_path = dir.Path("prefetch_overlap.json");
		Run(con, "SET threads = 1");
		Run(con, "SET parquet_prefetch_column_gap = 16384");
		Run(con, "SET enable_external_file_cache = false");
		Run(con, "COPY (SELECT hash(i)::VARCHAR AS a, CASE WHEN i % 100 = 50 THEN 51 ELSE i % 100 END AS c, "
		         "             hash(i + 1)::VARCHAR AS b FROM range(12288) t(i)) TO '" +
		             pq_path +
		             "' (FORMAT PARQUET, ROW_GROUP_SIZE 2048, COMPRESSION 'uncompressed', WRITE_BLOOM_FILTER FALSE)");

		Run(con, "SET enable_profiling = 'json'");
		Run(con, "SET profiling_output = '" + prof_path + "'");
		Run(con, "SET tracked_metrics = ['io.total_bytes_read']");
		auto res = con.Query("SELECT sum(length(a) + length(b)) FROM read_parquet('" + pq_path + "') WHERE c = 50");
		REQUIRE(!res->HasError());
		auto chunk = res->Fetch();
		REQUIRE(chunk);
		REQUIRE(chunk->size() == 1);
		REQUIRE(chunk->GetValue(0, 0).IsNull());
		Run(con, "PRAGMA disable_profiling");

		// Parse io.total_bytes_read from the profiling JSON without requiring the json extension.
		std::ifstream in(prof_path);
		REQUIRE(in.good());
		const string json((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
		INFO(json);
		const auto pos = json.find("\"total_bytes_read\"");
		REQUIRE(pos != string::npos);
		const auto colon = json.find(':', pos);
		REQUIRE(colon != string::npos);
		const auto bytes_read = std::stoull(json.substr(colon + 1));
		REQUIRE(bytes_read < 40000ULL);
	}
}
