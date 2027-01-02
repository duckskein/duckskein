#include "test_cluster.hpp"

#include "duckdb/common/json_document.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/join_order/join_order_search.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein_extension.hpp"

#include <atomic>
#include <filesystem>
#include <future>
#include <sys/resource.h>
#include <thread>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

string CoordinatorPlanPrefix(const string &plan) {
	const auto pos = plan.find("DUCKSKEIN_EXCHANGE");
	return pos == string::npos ? plan : plan.substr(0, pos);
}

JSONValue FindPlanNodeByName(JSONValue node, const string &name) {
	if (node.IsArray()) {
		JSONValue found;
		node.IterateArray([&](JSONValue elem) {
			if (!found.IsValid()) {
				found = FindPlanNodeByName(elem, name);
			}
		});
		return found;
	}
	if (!node.IsObject()) {
		return {};
	}
	const auto op_name = node.GetMember("name");
	if (op_name.IsString() && op_name.GetString() == name) {
		return node;
	}
	const auto children = node.GetMember("children");
	if (children.IsArray()) {
		return FindPlanNodeByName(children, name);
	}
	return {};
}

bool PlanSubtreeHasExchangeKind(JSONValue node, const string &kind) {
	if (node.IsArray()) {
		bool found = false;
		node.IterateArray([&](JSONValue elem) { found = found || PlanSubtreeHasExchangeKind(elem, kind); });
		return found;
	}
	if (!node.IsObject()) {
		return false;
	}
	const auto extra = node.GetMember("extra_info");
	if (extra.IsObject()) {
		const auto k = extra.GetMember("Kind");
		if (k.IsString() && k.GetString() == kind) {
			return true;
		}
	}
	const auto children = node.GetMember("children");
	return children.IsArray() && PlanSubtreeHasExchangeKind(children, kind);
}

} // namespace

TEST_CASE("Distributed global ORDER BY uses RANGE exchange and preserves order (DSK-OPT-029, DSK-EXCHANGE-021)",
          "[range_order]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();

	// Verify EXPLAIN shows RANGE exchange and NO ORDER_BY on the Coordinator.
	const string basic_order = "SELECT i, a, s FROM fact ORDER BY a ASC, i DESC";
	const auto plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + basic_order))[0];
	INFO(plan);
	REQUIRE(StringUtil::Contains(plan, "RANGE"));
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(plan), "ORDER_BY"));

	// Verify ORDER BY ... LIMIT still uses TOP_N (not RANGE).
	const auto topn_plan =
	    Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) SELECT i FROM fact ORDER BY i LIMIT 10"))[0];
	INFO(topn_plan);
	REQUIRE(StringUtil::Contains(topn_plan, "TOP_N"));
	REQUIRE_FALSE(StringUtil::Contains(topn_plan, "RANGE"));

	const vector<string> ordered_queries = {
	    basic_order,
	    "SELECT i, d FROM fact ORDER BY d DESC, i ASC",
	    "SELECT i, n FROM fact ORDER BY n ASC NULLS FIRST, i ASC",
	    "SELECT i, n FROM fact ORDER BY n ASC NULLS LAST, i ASC",
	    "SELECT i, n FROM fact ORDER BY n DESC NULLS FIRST, i ASC",
	    "SELECT i, n FROM fact ORDER BY n DESC NULLS LAST, i ASC",
	    // Computed sort keys (projection before RANGE).
	    "SELECT i, a, b FROM fact ORDER BY a * 7 + b DESC, i ASC",
	    "SELECT i, s FROM fact ORDER BY lower(s) DESC, i ASC",
	    // String, DECIMAL, TIMESTAMP, STRUCT sort keys.
	    "SELECT i, s, d, ts, st FROM fact ORDER BY s DESC, d ASC, ts DESC, i ASC",
	    "SELECT i, st FROM fact ORDER BY st ASC, i ASC",
	    // Collated VARCHAR.
	    "SELECT i, s FROM fact ORDER BY s COLLATE NOCASE ASC, i ASC",
	    // Empty input and single-row input.
	    "SELECT i, s FROM fact WHERE i < 0 ORDER BY i",
	    "SELECT i, s FROM fact WHERE i = 42 ORDER BY s DESC, i ASC",
	    // ORDER BY after join and aggregate.
	    "SELECT a, sum(i) AS total FROM fact GROUP BY a ORDER BY total DESC, a ASC",
	    // ORDER BY followed by LIMIT/OFFSET through a subquery boundary (exercises PlaceLimit + fixed_order).
	    "SELECT i, a FROM (SELECT i, a FROM fact ORDER BY a ASC, i DESC) LIMIT 25 OFFSET 10",
	    "SELECT i, a FROM (SELECT i, a FROM fact ORDER BY a ASC, i DESC) WHERE a >= 2 LIMIT 15 OFFSET 5",
	};

	SECTION("With preserve_insertion_order = true") {
		Run(connection, "SET preserve_insertion_order = true");
		fixture.CompareAll(ordered_queries, /*ordered=*/true);
	}

	SECTION("With preserve_insertion_order = false (FIXED_ORDER preserved)") {
		Run(connection, "SET preserve_insertion_order = false");
		fixture.CompareAll(ordered_queries, /*ordered=*/true);
	}

	SECTION("With spooled exchanges") {
		const auto spool = fixture.directory.Path("spool");
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + spool + "'");
		Run(connection, "SET preserve_insertion_order = false");
		fixture.CompareAll({basic_order, "SELECT i, a, b FROM fact ORDER BY a * 7 + b DESC, i ASC",
		                    "SELECT i, n FROM fact ORDER BY n DESC NULLS FIRST, i ASC"},
		                   /*ordered=*/true);
		REQUIRE(std::filesystem::exists(spool));
		REQUIRE(std::filesystem::is_empty(spool));
	}

	SECTION("Heavily skewed and all-identical sort keys") {
		TestTables skewed;
		skewed.Create("all_same", 15000, "42 AS k, i AS id");
		skewed.Create("mostly_same", 15000,
		              "CASE WHEN i % 10 = 0 THEN i ELSE 7 END AS k, "
		              "CASE WHEN i % 5 = 0 THEN NULL ELSE i END AS nullable_k, "
		              "i::HUGEINT AS h, DATE '2020-01-01' + INTERVAL (i % 365) DAY AS dt");
		Run(skewed.Cluster().Coordinator(), "SET preserve_insertion_order = false");
		skewed.Cluster().Compare("SELECT k FROM all_same ORDER BY k", /*ordered=*/true);
		skewed.Cluster().Compare("SELECT k, id FROM all_same ORDER BY k, id DESC", /*ordered=*/true);
		skewed.Cluster().Compare("SELECT k FROM mostly_same ORDER BY k", /*ordered=*/true);
		skewed.Cluster().Compare("SELECT nullable_k, h FROM mostly_same ORDER BY nullable_k NULLS FIRST, h DESC",
		                         /*ordered=*/true);
		skewed.Cluster().Compare("SELECT dt, h FROM mostly_same ORDER BY dt DESC, h ASC", /*ordered=*/true);
	}

	SECTION("Error propagation during range sort cleans up cleanly") {
		const string err_sql =
		    "SELECT i, CASE WHEN i = 7000 THEN error('sort boom') ELSE a END AS k FROM fact ORDER BY k, i";
		REQUIRE_THAT(fixture.cluster.FailDistributed(err_sql), Contains("sort boom"));
		REQUIRE(GetText(connection, "SELECT sum(active_queries) FROM duckskein_workers()") == "0");
		fixture.CompareAll({basic_order}, /*ordered=*/true);
	}

	SECTION("Wide rows under low exchange credit honor backpressure") {
		Run(connection, "SET duckskein_exchange_credit_bytes = 1048576");
		Run(connection, "SET preserve_insertion_order = false");
		fixture.CompareAll({"SELECT i, length(repeat(s, 300)) FROM fact ORDER BY repeat(s, 300) DESC, i ASC"},
		                   /*ordered=*/true);
	}

	SECTION("Wide VARCHAR ORDER BY stays within range sample byte budget") {
		TestTables tables;
		tables.Create("wide_s", 1200, "i AS k, repeat('a', 70000) || lpad(i::VARCHAR, 6, '0') AS big_s");
		tables.Cluster().Compare("SELECT k, length(big_s) FROM wide_s ORDER BY big_s", /*ordered=*/true);
	}

	SECTION("Single-Worker cluster runs ORDER BY cleanly") {
		TestCluster single(1);
		TestDirectory dir;
		Run(single.Coordinator(),
		    "COPY (SELECT range AS i, range % 7 AS k FROM range(500)) TO '" + dir.Path("a.parquet") + "'");
		Run(single.Coordinator(), "CREATE VIEW t AS FROM '" + dir.Path("*.parquet") + "'");
		single.Compare("SELECT i, k FROM t ORDER BY k DESC, i ASC", /*ordered=*/true);
	}
}

TEST_CASE(
    "Prepared EXECUTE and single-Worker ordered queries preserve FIXED_ORDER under preserve_insertion_order=false "
    "(DSK-OPT-029, DSK-OPT-030, DSK-EXCHANGE-021)",
    "[range_order][execute_order]") {
	auto check_ordered_batch_plan = [](Connection &conn, const string &sql) {
		Run(conn, "SET duckskein_execution = 'force'");
		conn.BeginTransaction();
		auto logical = conn.ExtractPlan(sql);
		auto plan = PhysicalPlanGenerator(*conn.context).Plan(std::move(logical));
		const bool preserves = PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, plan->Root());
		const bool batched = PhysicalPlanGenerator::UseBatchIndex(*conn.context, plan->Root());
		conn.Rollback();
		INFO(sql);
		REQUIRE(preserves);
		REQUIRE(batched);
	};

	SECTION("Prepared EXECUTE preserves global ORDER BY and ordered window order with preserve_insertion_order=false") {
		TestCluster cluster(3, 4);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		for (idx_t file = 0; file < 6; file++) {
			Run(conn,
			    StringUtil::Format(
			        "COPY (SELECT i, i %% 13 AS a, TIMESTAMP '2024-01-01' + to_minutes((hash(i, 7) %% 600000)::BIGINT) "
			        "AS ts, 's' || (i %% 50) AS s FROM range(%d * 500, %d * 500 + 500) r(i)) TO '%s'",
			        file, file, dir.Path("fact_" + std::to_string(file) + ".parquet")));
		}
		Run(conn, "CREATE VIEW fact AS FROM '" + dir.Path("fact_*.parquet") + "'");
		Run(conn, "COPY (SELECT i AS id, TIMESTAMP '2024-01-01' + to_minutes((hash(i, 11) % 600000)::BIGINT) AS ts "
		          "FROM range(3000) r(i)) TO '" +
		              dir.Path("dim.parquet") + "' (FORMAT parquet, ROW_GROUP_SIZE 512)");
		Run(conn, "CREATE VIEW dim AS FROM '" + dir.Path("dim.parquet") + "'");

		Run(conn, "SET duckskein_exchange_credit_bytes = 1048576");
		Run(conn, "SET preserve_insertion_order = false");
		Run(conn, "SET debug_force_external = true");

		Run(conn, "PREPARE q_order AS FROM (SELECT t0.ts AS c1 FROM fact t0 LEFT JOIN dim t1 ON t0.i = t1.id "
		          "WHERE t1.ts NOT BETWEEN $p1 AND $p2 GROUP BY ALL) ORDER BY ALL");
		Run(conn, "PREPARE q_class_b AS SELECT i, ts, row_number() OVER (ORDER BY ts ASC, i ASC) AS rn, "
		          "sum(a) OVER (ORDER BY ts ASC, i ASC) AS rs FROM fact WHERE i >= $1");
		Run(conn, "PREPARE q_class_c AS SELECT i, ts, lag(i, 2) OVER (ORDER BY ts ASC, i ASC) AS prev_i "
		          "FROM fact WHERE i >= $1");
		Run(conn, "PREPARE q_cte_order AS WITH sorted AS (SELECT i, ts FROM fact WHERE i >= $1 ORDER BY ts ASC, i ASC) "
		          "SELECT i, ts FROM sorted");

		const string exec_order =
		    "EXECUTE q_order(p1 := TIMESTAMP '2024-10-15 12:00:00', p2 := TIMESTAMP '2024-03-15 12:00:00')";
		const string exec_order_2 =
		    "EXECUTE q_order(p1 := TIMESTAMP '2024-06-01 00:00:00', p2 := TIMESTAMP '2024-02-01 00:00:00')";
		const string exec_b = "EXECUTE q_class_b(100)";
		const string exec_c = "EXECUTE q_class_c(100)";
		const string exec_cte = "EXECUTE q_cte_order(200)";

		check_ordered_batch_plan(conn, exec_order);
		check_ordered_batch_plan(conn, exec_b);
		check_ordered_batch_plan(conn, exec_c);
		check_ordered_batch_plan(conn, exec_cte);

		// Verify end-to-end ordered results against single-node DuckDB with preserve_insertion_order=true.
		const vector<string> exec_queries = {exec_order, exec_order_2, exec_b, exec_c, exec_cte};
		for (const auto &sql : exec_queries) {
			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected = Rows(*Run(conn, sql));
			REQUIRE_FALSE(expected.empty());

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*cluster.RunDistributed(sql));
			INFO(sql);
			REQUIRE(actual == expected);
		}

		// EXPLAIN and EXPLAIN ANALYZE on EXECUTE still work and report distributed stages.
		REQUIRE_THAT(GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + exec_order)),
		             Contains("DUCKSKEIN_EXCHANGE") && Contains("RANGE"));
		REQUIRE_THAT(Rows(*cluster.RunDistributed("EXPLAIN (ANALYZE, FORMAT json) " + exec_order))[0],
		             Contains("\"Stage 0\":"));

		// Nested EXECUTE (via C++ Connection::Prepare over EXECUTE) unwraps every rebound LogicalExecute wrapper and
		// preserves FIXED_ORDER.
		Run(conn, "PREPARE p1 AS SELECT i, ts FROM fact ORDER BY ts ASC, i ASC");
		auto p2 = conn.Prepare("EXECUTE p1");
		REQUIRE_FALSE(p2->HasError());
		const string exec_nested = "EXECUTE \"" + p2->GetName() + "\"";
		check_ordered_batch_plan(conn, exec_nested);
		{
			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			auto expected_res = p2->Execute();
			REQUIRE_FALSE(expected_res->HasError());
			const auto expected = Rows(*expected_res);
			REQUIRE_FALSE(expected.empty());

			Run(conn, "SET duckskein_execution = 'force'");
			Run(conn, "SET preserve_insertion_order = false");
			auto actual_res = p2->Execute();
			REQUIRE_FALSE(actual_res->HasError());
			const auto actual = Rows(*actual_res);
			REQUIRE(actual == expected);
		}

		// Prepared EXPLAIN (SQL) skips PlaceStatement so DuckDB renders SQL output instead of a physical plan.
		auto p_sql = conn.Prepare("EXPLAIN (SQL) SELECT i FROM fact WHERE i >= $1");
		INFO((p_sql->HasError() ? p_sql->GetError() : string()));
		REQUIRE_FALSE(p_sql->HasError());
		{
			Run(conn, "SET duckskein_execution = 'off'");
			auto expected_res = p_sql->Execute(100);
			INFO((expected_res->HasError() ? expected_res->GetError() : string()));
			REQUIRE_FALSE(expected_res->HasError());
			const auto expected = Rows(*expected_res);
			REQUIRE(expected.size() == 1);
			REQUIRE(StringUtil::StartsWith(expected[0], "sql | "));

			Run(conn, "SET duckskein_execution = 'force'");
			auto actual_res = p_sql->Execute(100);
			INFO((actual_res->HasError() ? actual_res->GetError() : string()));
			REQUIRE_FALSE(actual_res->HasError());
			const auto actual = Rows(*actual_res);
			REQUIRE(actual == expected);
		}

		// Prepared EXPLAIN (FORMAT json) and EXPLAIN wrapping a prepared EXPLAIN place the distributed statement below
		// LogicalExplain and report distributed stages without executing.
		auto p_exp = conn.Prepare("EXPLAIN (FORMAT json) SELECT i, ts FROM fact WHERE i >= $1 ORDER BY ts ASC, i ASC");
		REQUIRE_FALSE(p_exp->HasError());
		{
			Run(conn, "SET duckskein_execution = 'force'");
			auto plan_res = p_exp->Execute(100);
			REQUIRE_FALSE(plan_res->HasError());
			const auto plan = GetPlan(*plan_res);
			INFO(plan);
			REQUIRE_THAT(plan, Contains("DUCKSKEIN_EXCHANGE") && Contains("RANGE"));

			const auto outer_plan =
			    GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) EXECUTE \"" + p_exp->GetName() + "\"(100)"));
			INFO(outer_plan);
			REQUIRE_THAT(outer_plan, Contains("COLUMN_DATA_SCAN"));
		}

		// Multi-Worker UNION ALL with an INSERTION_ORDER first branch and a FIXED_ORDER second branch preserves
		// FIXED_ORDER across multiple batches under preserve_insertion_order = false.
		Run(conn, "SET preserve_insertion_order = false");
		const vector<pair<string, idx_t>> union_ordered_cases = {
		    {"(SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     30},
		    {"(SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC)",
		     30},
		    {"(SELECT i, ts, lpad(i::VARCHAR, 5, '0') || '_' || repeat('a', 2000) AS p FROM fact WHERE i % 100 = 0) "
		     "UNION ALL "
		     "(SELECT i, ts, lpad(i::VARCHAR, 5, '0') || '_' || repeat('b', 2000) AS p FROM fact ORDER BY ts DESC, "
		     "i DESC)",
		     30},
		    {"(SELECT i, ts FROM ((SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT i, ts FROM fact WHERE i % 100 = 1)) WHERE i >= 0) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     60},
		    // Nested UNION ALL mixing partitioned + replicated VALUES (COLUMN_DATA_SCAN).
		    {"((SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT c0, c1 FROM (VALUES (-1::BIGINT, TIMESTAMP '2024-01-01'::TIMESTAMP)) t(c0, c1))) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     31},
		    // Unpartitioned Class A window before a FIXED_ORDER UNION branch (both over scan and over HASH_GROUP_BY).
		    {"(SELECT i, sum(a) OVER () AS v FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT i, a::HUGEINT AS v FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     30},
		    {"(SELECT a::BIGINT AS i, sum(cnt) OVER () AS v FROM (SELECT a, count(*) AS cnt FROM fact GROUP BY a)) "
		     "UNION ALL "
		     "(SELECT i, a::HUGEINT AS v FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     13},
		    // Broadcast CROSS JOIN before a FIXED_ORDER UNION branch keeps INSERTION_ORDER on its BROADCAST exchange.
		    {"(SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		     "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     60},
		    // Materialized CTE running on Coordinator with FIXED_ORDER consumer as branch 1.
		    {"(SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(WITH c AS MATERIALIZED (SELECT i::BIGINT AS i, TIMESTAMP '2024-01-01' + to_minutes(i) AS ts "
		     "FROM range(2000) r(i)) SELECT i, ts FROM c ORDER BY ts DESC, i DESC)",
		     30},
		};
		for (const auto &test_case : union_ordered_cases) {
			const auto &sql = test_case.first;
			const idx_t branch0_count = test_case.second;
			Run(conn, "SET preserve_insertion_order = false");
			check_ordered_batch_plan(conn, sql);

			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected = Rows(*Run(conn, sql));
			REQUIRE(expected.size() > branch0_count);

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*cluster.RunDistributed(sql));
			INFO(sql);
			REQUIRE(actual.size() == expected.size());

			vector<string> expected_b0(expected.begin(), expected.begin() + static_cast<ptrdiff_t>(branch0_count));
			vector<string> actual_b0(actual.begin(), actual.begin() + static_cast<ptrdiff_t>(branch0_count));
			std::sort(expected_b0.begin(), expected_b0.end());
			std::sort(actual_b0.begin(), actual_b0.end());
			REQUIRE(actual_b0 == expected_b0);

			vector<string> expected_b1(expected.begin() + static_cast<ptrdiff_t>(branch0_count), expected.end());
			vector<string> actual_b1(actual.begin() + static_cast<ptrdiff_t>(branch0_count), actual.end());
			REQUIRE(actual_b1 == expected_b1);
		}

		// Nested UNION ALL mixing partitioned + Coordinator-only/DUMMY_SCAN sources (which do not support BatchIndex
		// even in local DuckDB Core) must still preserve PreserveInsertionOrder == true and exact branch-1 ordering.
		const vector<pair<string, idx_t>> union_source_ordered_cases = {
		    {"((SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT -1::BIGINT, TIMESTAMP '2024-01-01'::TIMESTAMP)) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     31},
		    {"((SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		     "(SELECT i::BIGINT, TIMESTAMP '2024-01-01'::TIMESTAMP FROM range(5) r(i))) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     35},
		};
		for (const auto &test_case : union_source_ordered_cases) {
			const auto &sql = test_case.first;
			const idx_t branch0_count = test_case.second;
			Run(conn, "SET preserve_insertion_order = false");
			Run(conn, "SET duckskein_execution = 'off'");
			conn.BeginTransaction();
			auto local_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
			const bool local_preserves =
			    PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, local_plan->Root());
			const bool local_batched = PhysicalPlanGenerator::UseBatchIndex(*conn.context, local_plan->Root());
			conn.Rollback();
			INFO(sql);
			REQUIRE(local_preserves);

			Run(conn, "SET duckskein_execution = 'force'");
			conn.BeginTransaction();
			auto dist_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
			const bool dist_preserves = PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, dist_plan->Root());
			const bool dist_batched = PhysicalPlanGenerator::UseBatchIndex(*conn.context, dist_plan->Root());
			conn.Rollback();
			REQUIRE(dist_preserves);
			REQUIRE(dist_batched == local_batched);

			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected = Rows(*Run(conn, sql));
			REQUIRE(expected.size() > branch0_count);

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*cluster.RunDistributed(sql));
			REQUIRE(actual.size() == expected.size());

			vector<string> expected_b0(expected.begin(), expected.begin() + static_cast<ptrdiff_t>(branch0_count));
			vector<string> actual_b0(actual.begin(), actual.begin() + static_cast<ptrdiff_t>(branch0_count));
			std::sort(expected_b0.begin(), expected_b0.end());
			std::sort(actual_b0.begin(), actual_b0.end());
			REQUIRE(actual_b0 == expected_b0);

			vector<string> expected_b1(expected.begin() + static_cast<ptrdiff_t>(branch0_count), expected.end());
			vector<string> actual_b1(actual.begin() + static_cast<ptrdiff_t>(branch0_count), actual.end());
			REQUIRE(actual_b1 == expected_b1);
		}

		// Multi-Worker UNION ALL with PhysicalStreamingLimit(parallel=true) (including over a nested UNION ALL)
		// before a FIXED_ORDER branch preserves PreserveInsertionOrder and UseBatchIndex under
		// preserve_insertion_order = false.
		const vector<pair<string, idx_t>> limit_before_fixed_cases = {
		    {"(SELECT i, ts FROM fact LIMIT 100) UNION ALL "
		     "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     100},
		    {"(SELECT i, ts FROM ((SELECT i, ts FROM fact WHERE i % 50 = 0) UNION ALL "
		     "(SELECT c0, c1 FROM (VALUES (-1::BIGINT, TIMESTAMP '2024-01-01'::TIMESTAMP)) t(c0, c1))) LIMIT 40) "
		     "UNION ALL (SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		     40},
		};
		for (const auto &test_case : limit_before_fixed_cases) {
			const auto &sql = test_case.first;
			const idx_t branch0_count = test_case.second;
			Run(conn, "SET preserve_insertion_order = false");
			check_ordered_batch_plan(conn, sql);

			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected_b1 = Rows(*Run(conn, "SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600"));
			REQUIRE(expected_b1.size() == 600);

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*cluster.RunDistributed(sql));
			INFO(sql);
			REQUIRE(actual.size() == branch0_count + 600);
			vector<string> actual_b1(actual.begin() + static_cast<ptrdiff_t>(branch0_count), actual.end());
			REQUIRE(actual_b1 == expected_b1);
		}

		// Multi-Worker UNION ALL with FIXED_ORDER branch 0 + INSERTION_ORDER branch 1 keeps branch 0 strictly ordered
		// and does NOT force branch 1's GATHER exchange to ordered = true under preserve_insertion_order = false.
		{
			const string fixed_then_scan = "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600) UNION ALL "
			                               "(SELECT i, ts FROM fact)";
			Run(conn, "SET preserve_insertion_order = false");
			check_ordered_batch_plan(conn, fixed_then_scan);

			Run(conn, "SET duckskein_execution = 'force'");
			conn.BeginTransaction();
			auto plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(fixed_then_scan));
			auto &root = plan->Root();
			REQUIRE(root.type == PhysicalOperatorType::UNION);
			REQUIRE(root.children.size() == 2);
			optional_ptr<const PhysicalTableScan> branch1_scan;
			std::function<void(const PhysicalOperator &)> find_exchange = [&](const PhysicalOperator &op) {
				if (op.type == PhysicalOperatorType::TABLE_SCAN && TryGetExchangeSource(op.Cast<PhysicalTableScan>())) {
					branch1_scan = op.Cast<PhysicalTableScan>();
					return;
				}
				for (const auto &child : op.children) {
					find_exchange(child.get());
				}
			};
			find_exchange(root.children[1].get());
			REQUIRE(branch1_scan != nullptr);
			const auto source_data = TryGetExchangeSource(*branch1_scan);
			REQUIRE(source_data != nullptr);
			REQUIRE_FALSE(source_data->ordered);
			REQUIRE_FALSE(source_data->fixed_order);
			conn.Rollback();

			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected = Rows(*Run(conn, fixed_then_scan));
			REQUIRE(expected.size() == 3600);

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*cluster.RunDistributed(fixed_then_scan));
			REQUIRE(actual.size() == expected.size());
			vector<string> expected_b0(expected.begin(), expected.begin() + 600);
			vector<string> actual_b0(actual.begin(), actual.begin() + 600);
			REQUIRE(actual_b0 == expected_b0);
			vector<string> expected_b1(expected.begin() + 600, expected.end());
			vector<string> actual_b1(actual.begin() + 600, actual.end());
			std::sort(expected_b1.begin(), expected_b1.end());
			std::sort(actual_b1.begin(), actual_b1.end());
			REQUIRE(actual_b1 == expected_b1);
		}

		// Multi-Worker UNION ALL with FIXED_ORDER branch 0 + NO_ORDER branch 1 keeps branch 0 strictly ordered and
		// avoids forcing ordered gather on the NO_ORDER branch.
		{
			const string fixed_then_unordered = "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600) UNION ALL "
			                                    "(SELECT min(i) AS i, ts FROM fact GROUP BY ts)";
			Run(conn, "SET preserve_insertion_order = false");
			check_ordered_batch_plan(conn, fixed_then_unordered);

			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected = Rows(*Run(conn, fixed_then_unordered));
			REQUIRE(expected.size() > 600);

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*cluster.RunDistributed(fixed_then_unordered));
			REQUIRE(actual.size() == expected.size());

			vector<string> expected_b0(expected.begin(), expected.begin() + 600);
			vector<string> actual_b0(actual.begin(), actual.begin() + 600);
			REQUIRE(actual_b0 == expected_b0);

			vector<string> expected_b1(expected.begin() + 600, expected.end());
			vector<string> actual_b1(actual.begin() + 600, actual.end());
			std::sort(expected_b1.begin(), expected_b1.end());
			std::sort(actual_b1.begin(), actual_b1.end());
			REQUIRE(actual_b1 == expected_b1);
		}

		// Multi-Worker UNION ALL with a genuine NO_ORDER first branch (HASH_GROUP_BY) followed by a FIXED_ORDER branch
		// matches DuckDB Core (PreserveInsertionOrder == false), and UNION ALL under an order-insensitive parent runs
		// cleanly.
		{
			const string unordered_first = "(SELECT min(i) AS i, ts FROM fact GROUP BY ts) UNION ALL "
			                               "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)";
			Run(conn, "SET preserve_insertion_order = false");
			Run(conn, "SET duckskein_execution = 'off'");
			conn.BeginTransaction();
			auto local_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(unordered_first));
			const bool local_preserves =
			    PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, local_plan->Root());
			conn.Rollback();
			REQUIRE_FALSE(local_preserves);

			Run(conn, "SET duckskein_execution = 'force'");
			conn.BeginTransaction();
			auto dist_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(unordered_first));
			const bool dist_preserves = PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, dist_plan->Root());
			conn.Rollback();
			REQUIRE_FALSE(dist_preserves);
			cluster.Compare(unordered_first, /*ordered=*/false);

			cluster.Compare("SELECT count(*) FROM ((SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600) "
			                "UNION ALL (SELECT i, ts FROM fact WHERE i % 100 = 0))",
			                /*ordered=*/false);
		}

		// Prepared EXPLAIN (SQL) on a multi-table join skips SearchJoinOrder so EXECUTE matches local DuckDB
		// identically.
		{
			Run(conn, "SET duckskein_execution = 'off'");
			for (idx_t file = 0; file < 3; file++) {
				const idx_t start = file * 20000;
				const idx_t end = start + 20000;
				Run(conn, StringUtil::Format("COPY (SELECT i AS k, i AS m, i AS x FROM range(%llu, %llu) r(i)) TO '%s'",
				                             start, end, dir.Path("ja_" + std::to_string(file) + ".parquet")));
				Run(conn, StringUtil::Format("COPY (SELECT i AS k, i AS y FROM range(%llu, %llu) r(i)) TO '%s'", start,
				                             end, dir.Path("jb_" + std::to_string(file) + ".parquet")));
				Run(conn, StringUtil::Format("COPY (SELECT i AS k, i AS z FROM range(%llu, %llu) r(i)) TO '%s'", start,
				                             end, dir.Path("jc_" + std::to_string(file) + ".parquet")));
				Run(conn, StringUtil::Format("COPY (SELECT i AS m, i AS w FROM range(%llu, %llu) r(i)) TO '%s'", start,
				                             end, dir.Path("jd_" + std::to_string(file) + ".parquet")));
			}
			Run(conn, "CREATE VIEW ja AS FROM '" + dir.Path("ja_*.parquet") + "'");
			Run(conn, "CREATE VIEW jb AS FROM '" + dir.Path("jb_*.parquet") + "'");
			Run(conn, "CREATE VIEW jc AS FROM '" + dir.Path("jc_*.parquet") + "'");
			Run(conn, "CREATE VIEW jd AS FROM '" + dir.Path("jd_*.parquet") + "'");

			auto p_join_sql = conn.Prepare("EXPLAIN (SQL) SELECT sum(x + y + z + w) FROM ja JOIN jd USING (m) "
			                               "JOIN jb USING (k) JOIN jc USING (k) HAVING sum(x + y + z + w) >= $1");
			INFO((p_join_sql->HasError() ? p_join_sql->GetError() : string()));
			REQUIRE_FALSE(p_join_sql->HasError());

			Run(conn, "SET duckskein_execution = 'off'");
			auto expected_res = p_join_sql->Execute(10);
			INFO((expected_res->HasError() ? expected_res->GetError() : string()));
			REQUIRE_FALSE(expected_res->HasError());
			const auto expected = Rows(*expected_res);
			REQUIRE(expected.size() == 1);
			REQUIRE(StringUtil::StartsWith(expected[0], "sql | "));

			Run(conn, "SET duckskein_execution = 'force'");
			auto actual_res = p_join_sql->Execute(10);
			INFO((actual_res->HasError() ? actual_res->GetError() : string()));
			REQUIRE_FALSE(actual_res->HasError());
			const auto actual = Rows(*actual_res);
			REQUIRE(actual == expected);
		}
	}

	SECTION("Prepared EXPLAIN (SQL) skips JoinOrderSearch when no cluster exists under force") {
		DuckDB fresh_db(nullptr);
		fresh_db.LoadStaticExtension<DuckskeinExtension>();
		Connection fresh_conn(fresh_db);
		TestDirectory dir;
		const string file_path = dir.Path("solo.parquet");
		Run(fresh_conn, "SET duckskein_execution = 'off'");
		Run(fresh_conn, "COPY (SELECT range AS i FROM range(200)) TO '" + file_path + "'");

		auto p_sql = fresh_conn.Prepare("EXPLAIN (SQL) SELECT i FROM '" + file_path + "' WHERE i >= $1");
		INFO((p_sql->HasError() ? p_sql->GetError() : string()));
		REQUIRE_FALSE(p_sql->HasError());

		Run(fresh_conn, "SET duckskein_execution = 'off'");
		auto expected_res = p_sql->Execute(100);
		INFO((expected_res->HasError() ? expected_res->GetError() : string()));
		REQUIRE_FALSE(expected_res->HasError());
		const auto expected = Rows(*expected_res);
		REQUIRE(expected.size() == 1);
		REQUIRE(StringUtil::StartsWith(expected[0], "sql | "));

		Run(fresh_conn, "SET duckskein_execution = 'force'");
		auto actual_res = p_sql->Execute(100);
		INFO((actual_res->HasError() ? actual_res->GetError() : string()));
		REQUIRE_FALSE(actual_res->HasError());
		const auto actual = Rows(*actual_res);
		REQUIRE(actual == expected);

		// EXPLAIN wrapping EXECUTE of prepared EXPLAIN (SQL), EXPLAIN PREPARE, and EXPLAIN over non-rebound EXECUTE
		// also skip JoinOrderSearch without requiring a cluster.
		const auto explain_exec = Rows(*Run(fresh_conn, "EXPLAIN EXECUTE \"" + p_sql->GetName() + "\"(100)"));
		REQUIRE_FALSE(explain_exec.empty());
		const auto explain_prepare =
		    Rows(*Run(fresh_conn, "EXPLAIN PREPARE p_unused AS SELECT i FROM '" + file_path + "' WHERE i >= $1"));
		REQUIRE_FALSE(explain_prepare.empty());
		Run(fresh_conn, "PREPARE p_const AS SELECT 1");
		const auto explain_const_exec = Rows(*Run(fresh_conn, "EXPLAIN EXECUTE p_const"));
		REQUIRE_FALSE(explain_const_exec.empty());
	}

	SECTION("Statement placement safely ignores LogicalExplain with empty children") {
		DuckDB fresh_db(nullptr);
		fresh_db.LoadStaticExtension<DuckskeinExtension>();
		Connection fresh_conn(fresh_db);
		fresh_conn.BeginTransaction();
		auto binder = Binder::CreateBinder(*fresh_conn.context);
		Optimizer optimizer(*binder, *fresh_conn.context);
		for (const auto explain_type : {ExplainType::EXPLAIN_STANDARD, ExplainType::EXPLAIN_ANALYZE}) {
			unique_ptr<LogicalOperator> empty_explain = make_uniq<LogicalExplain>(
			    make_uniq<LogicalDummyScan>(TableIndex(0)), explain_type, ProfilerPrintFormat::Default());
			empty_explain->children.clear();
			for (auto &ext : OptimizerExtension::Iterate(*fresh_conn.context)) {
				OptimizerExtensionInput input {*fresh_conn.context, optimizer, ext.optimizer_info.get()};
				if (ext.join_order_search) {
					REQUIRE(ext.join_order_search(input, *empty_explain) == nullptr);
				}
				if (ext.optimize_function) {
					ext.optimize_function(input, empty_explain);
				}
			}
			REQUIRE(empty_explain->type == LogicalOperatorType::LOGICAL_EXPLAIN);
			REQUIRE(empty_explain->children.empty());
		}
		fresh_conn.Rollback();
	}

	SECTION("Single-Worker cluster preserves FIXED_ORDER across multiple exchange batches under "
	        "preserve_insertion_order=false") {
		TestCluster single(1, 4);
		TestDirectory dir;
		auto &conn = single.Coordinator();
		// 1200 wide rows (~2.4 MiB) exceed OrderedExchangeInput's per-batch limit under 1 MiB credit, forcing multiple
		// concurrent batches from the single Worker.
		Run(conn, "COPY (SELECT i, lpad(((i * 997) % 1200)::VARCHAR, 4, '0') || '_' || repeat('x', 2000) AS payload "
		          "FROM range(1200) r(i)) TO '" +
		              dir.Path("wide.parquet") + "' (FORMAT parquet)");
		Run(conn, "CREATE VIEW wide AS FROM '" + dir.Path("wide.parquet") + "'");

		Run(conn, "SET duckskein_exchange_credit_bytes = 1048576");
		Run(conn, "SET preserve_insertion_order = false");
		Run(conn, "SET debug_force_external = true");

		const vector<string> single_worker_queries = {
		    // PhysicalOrder fallback on 1 Worker
		    "SELECT i, payload FROM wide ORDER BY payload ASC, i ASC",
		    // PhysicalTopN fallback on 1 Worker
		    "SELECT i, payload FROM wide ORDER BY payload ASC, i ASC LIMIT 1100",
		    // PhysicalLimit over PhysicalOrder fallback on 1 Worker
		    "SELECT i, payload FROM (SELECT i, payload FROM wide ORDER BY payload ASC, i ASC) LIMIT 1100 OFFSET 50",
		    // PhysicalStreamingLimit(parallel=false) over PhysicalOrder fallback on 1 Worker (> 10000 limit)
		    "SELECT i, payload FROM (SELECT i, payload FROM wide ORDER BY payload ASC, i ASC) LIMIT 15000",
		    // PhysicalProjection over PhysicalOrder fallback on 1 Worker
		    "SELECT i + 1 AS j, payload FROM (SELECT i, payload FROM wide ORDER BY payload ASC, i ASC)",
		    // PhysicalWindow (unpartitioned ORDER BY) fallback on 1 Worker
		    "SELECT i, payload, row_number() OVER (ORDER BY payload ASC, i ASC) AS rn FROM wide",
		    // PhysicalUnion with fixed-order first branch fallback on 1 Worker
		    "(SELECT i, payload FROM wide ORDER BY payload ASC, i ASC LIMIT 600) UNION ALL "
		    "(SELECT i, payload FROM wide ORDER BY payload DESC, i DESC LIMIT 600)",
		    // PhysicalUnion with INSERTION_ORDER first branch and fixed-order second branch
		    "(SELECT i, payload FROM wide WHERE i < 10) UNION ALL "
		    "(SELECT i, payload FROM wide ORDER BY payload DESC, i DESC LIMIT 600)",
		};
		for (const auto &sql : single_worker_queries) {
			check_ordered_batch_plan(conn, sql);
			Run(conn, "SET duckskein_execution = 'off'");
			Run(conn, "SET preserve_insertion_order = true");
			const auto expected = Rows(*Run(conn, sql));
			REQUIRE_FALSE(expected.empty());

			Run(conn, "SET preserve_insertion_order = false");
			const auto actual = Rows(*single.RunDistributed(sql));
			INFO(sql);
			REQUIRE(actual == expected);
		}

		// PhysicalUnion with a NO_ORDER first branch (HASH_GROUP_BY) followed by an ordered branch matches DuckDB
		// Core's OrderPreservationRecursive (returns false, not FIXED_ORDER). Same for all-INSERTION_ORDER branches.
		const vector<string> unordered_union_queries = {
		    "(SELECT min(i) AS i, payload FROM wide GROUP BY payload) UNION ALL "
		    "(SELECT i, payload FROM wide ORDER BY payload DESC, i DESC LIMIT 600)",
		    "(SELECT i, payload FROM wide LIMIT 1200) UNION ALL (SELECT i, payload FROM wide LIMIT 1200)",
		};
		for (const auto &sql : unordered_union_queries) {
			Run(conn, "SET duckskein_execution = 'off'");
			conn.BeginTransaction();
			auto local_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
			const bool local_preserves =
			    PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, local_plan->Root());
			conn.Rollback();
			REQUIRE_FALSE(local_preserves);

			Run(conn, "SET duckskein_execution = 'force'");
			conn.BeginTransaction();
			auto dist_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
			const bool dist_preserves = PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, dist_plan->Root());
			conn.Rollback();
			INFO(sql);
			REQUIRE_FALSE(dist_preserves);

			single.Compare(sql, /*ordered=*/false);
		}

		// 1-Worker prepared EXPLAIN ANALYZE under force places LogicalDistributedStatement below LogicalExplain.
		auto p_single_analyze = conn.Prepare("EXPLAIN (ANALYZE, FORMAT json) "
		                                     "SELECT i, payload FROM wide WHERE i >= $1 ORDER BY payload ASC, i ASC");
		REQUIRE_FALSE(p_single_analyze->HasError());
		Run(conn, "SET duckskein_execution = 'force'");
		auto analyzed_res = p_single_analyze->Execute(100);
		REQUIRE_FALSE(analyzed_res->HasError());
		const auto analyzed = Rows(*analyzed_res)[0];
		INFO(analyzed);
		REQUIRE_THAT(analyzed, Contains("\"Stage 0\":"));

		// Outer EXPLAIN_STANDARD over prepared EXPLAIN_ANALYZE keeps only_explain = true and shows distributed stages.
		const auto explain_over_analyze = GetPlan(
		    *single.RunDistributed("EXPLAIN (FORMAT json) EXECUTE \"" + p_single_analyze->GetName() + "\"(100)"));
		INFO(explain_over_analyze);
		REQUIRE_THAT(explain_over_analyze, Contains("EXPLAIN_ANALYZE") && Contains("DUCKSKEIN_EXCHANGE"));
	}
}

TEST_CASE("Non-source joins, partitioned aggregates, and Class A windows preserve order "
          "(DSK-OPT-029, DSK-OPT-030, DSK-OPT-038, DSK-EXCHANGE-021)",
          "[range_order][order_preservation]") {
	TestCluster cluster(3, 4);
	TestDirectory dir;
	auto &conn = cluster.Coordinator();

	for (idx_t file = 0; file < 6; file++) {
		Run(conn,
		    StringUtil::Format(
		        "COPY (SELECT i, i %% 13 AS a, TIMESTAMP '2024-01-01' + to_minutes((hash(i, 7) %% 600000)::BIGINT) "
		        "AS ts FROM range(%d * 500, %d * 500 + 500) r(i)) TO '%s'",
		        file, file, dir.Path("fact_" + std::to_string(file) + ".parquet")));
	}
	Run(conn, "CREATE VIEW fact AS FROM '" + dir.Path("fact_*.parquet") + "'");
	Run(conn, "COPY (SELECT i AS id, TIMESTAMP '2024-01-01' + to_minutes((hash(i, 11) % 600000)::BIGINT) AS ts "
	          "FROM range(3000) r(i)) TO '" +
	              dir.Path("dim.parquet") + "' (FORMAT parquet, ROW_GROUP_SIZE 512)");
	Run(conn, "CREATE VIEW dim AS FROM '" + dir.Path("dim.parquet") + "'");

	for (idx_t p = 0; p < 6; p++) {
		const auto part_dir = dir.Path("hive/p=" + std::to_string(p));
		std::filesystem::create_directories(part_dir);
		Run(conn, StringUtil::Format(
		              "COPY (SELECT i, TIMESTAMP '2024-01-01' + to_minutes((hash(i, 13) %% 600000)::BIGINT) AS ts "
		              "FROM range(%d * 500, %d * 500 + 500) r(i)) TO '%s'",
		              p, p, part_dir + "/data.parquet"));
	}
	Run(conn, "CREATE VIEW hive_fact AS FROM read_parquet('" + dir.Path("hive") +
	              "/*/*.parquet', hive_partitioning = true, hive_types = {'p': 'BIGINT'})");

	{
		const auto small_dir = dir.Path("hive_small/p=0");
		std::filesystem::create_directories(small_dir);
		Run(conn, "COPY (SELECT i, TIMESTAMP '2024-01-01' + to_minutes(i::BIGINT) AS ts FROM range(100) r(i)) TO '" +
		              small_dir + "/data.parquet'");
		Run(conn, "CREATE VIEW hive_small AS FROM read_parquet('" + dir.Path("hive_small") +
		              "/*/*.parquet', hive_partitioning = true, hive_types = {'p': 'BIGINT'})");
	}

	auto verify_union_order = [&](const string &sql, idx_t branch0_count, const string &required_local_op,
	                              bool preserve_setting) {
		Run(conn, "SET duckskein_exchange_credit_bytes = 1048576");
		Run(conn, "SET debug_force_external = true");
		Run(conn, string("SET preserve_insertion_order = ") + (preserve_setting ? "true" : "false"));

		Run(conn, "SET duckskein_execution = 'off'");
		const auto local_explain = GetPlan(*Run(conn, "EXPLAIN (FORMAT json) " + sql));
		INFO(sql);
		INFO(local_explain);
		if (!required_local_op.empty()) {
			REQUIRE(StringUtil::Contains(local_explain, required_local_op));
		}

		conn.BeginTransaction();
		auto local_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
		const bool local_preserves = PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, local_plan->Root());
		const bool local_batched = PhysicalPlanGenerator::UseBatchIndex(*conn.context, local_plan->Root());
		conn.Rollback();
		REQUIRE(local_preserves);

		Run(conn, "SET duckskein_execution = 'force'");
		conn.BeginTransaction();
		auto dist_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
		const bool dist_preserves = PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, dist_plan->Root());
		const bool dist_batched = PhysicalPlanGenerator::UseBatchIndex(*conn.context, dist_plan->Root());
		conn.Rollback();
		REQUIRE(dist_preserves);
		if (local_batched) {
			REQUIRE(dist_batched);
		}

		Run(conn, "SET duckskein_execution = 'off'");
		Run(conn, "SET preserve_insertion_order = true");
		const auto expected = Rows(*Run(conn, sql));
		REQUIRE(expected.size() > branch0_count);

		Run(conn, string("SET preserve_insertion_order = ") + (preserve_setting ? "true" : "false"));
		const auto actual = Rows(*cluster.RunDistributed(sql));
		REQUIRE(actual.size() == expected.size());

		vector<string> expected_b0(expected.begin(), expected.begin() + static_cast<ptrdiff_t>(branch0_count));
		vector<string> actual_b0(actual.begin(), actual.begin() + static_cast<ptrdiff_t>(branch0_count));
		std::sort(expected_b0.begin(), expected_b0.end());
		std::sort(actual_b0.begin(), actual_b0.end());
		REQUIRE(actual_b0 == expected_b0);

		vector<string> expected_b1(expected.begin() + static_cast<ptrdiff_t>(branch0_count), expected.end());
		vector<string> actual_b1(actual.begin() + static_cast<ptrdiff_t>(branch0_count), actual.end());
		REQUIRE(actual_b1 == expected_b1);
	};

	SECTION("Non-source inequality and blockwise joins preserve INSERTION_ORDER before FIXED_ORDER UNION branch") {
		// NESTED_LOOP_JOIN (small right side below nested_loop_join_threshold)
		Run(conn, "SET nested_loop_join_threshold = 1000");
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		                   "JOIN (SELECT id FROM dim WHERE id < 2) d ON f.i > d.id) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   58, "NESTED_LOOP_JOIN", /*preserve_setting=*/false);

		// PIECEWISE_MERGE_JOIN (right side exceeds nested_loop_join_threshold)
		Run(conn, "SET nested_loop_join_threshold = 0");
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		                   "JOIN (SELECT id FROM dim WHERE id < 10) d ON f.i > d.id) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   290, "PIECEWISE_MERGE_JOIN", /*preserve_setting=*/false);
		Run(conn, "RESET nested_loop_join_threshold");

		// BLOCKWISE_NL_JOIN (non-comparison join predicate)
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		                   "JOIN (SELECT id FROM dim WHERE id < 2) d ON f.i + d.id >= 0) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   60, "BLOCKWISE_NL_JOIN", /*preserve_setting=*/false);

		// Under preserve_insertion_order = true, non-source join before an INSERTION_ORDER UNION branch also preserves
		// order (both broadcast join and PlaceOnOne fallback).
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		                   "JOIN (SELECT id FROM dim WHERE id < 2) d ON f.i + d.id >= 0) UNION ALL "
		                   "(SELECT i, ts FROM fact WHERE i < 100)",
		                   60, "BLOCKWISE_NL_JOIN", /*preserve_setting=*/true);
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i::BIGINT AS i, TIMESTAMP '2024-01-01' AS ts "
		                   "FROM range(3) r(i)) f "
		                   "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact WHERE i < 100)",
		                   6, "CROSS_PRODUCT", /*preserve_setting=*/true);

		// Nested CROSS JOIN and nested UNION ALL with VALUES inside CROSS JOIN preserve INSERTION_ORDER.
		verify_union_order("(SELECT a.i, a.ts FROM (SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		                   "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d1) a "
		                   "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d2) UNION ALL "
		                   "(SELECT i, ts FROM fact WHERE i < 100)",
		                   120, "CROSS_PRODUCT", /*preserve_setting=*/true);
		verify_union_order("((SELECT f.i, f.ts FROM ((SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		                   "(SELECT c0, c1 FROM (VALUES (-1::BIGINT, TIMESTAMP '2024-01-01'::TIMESTAMP)) t(c0, c1))) f "
		                   "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact WHERE i < 100))",
		                   62, "CROSS_PRODUCT", /*preserve_setting=*/true);
	}

	SECTION("Non-source joins preserve FIXED_ORDER from right or left child under preserve_insertion_order = false") {
		// Case A: INSERTION_ORDER left CROSS JOIN FIXED_ORDER right before FIXED_ORDER UNION branch
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		                   "CROSS JOIN (SELECT id FROM dim ORDER BY id LIMIT 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   60, "CROSS_PRODUCT", /*preserve_setting=*/false);

		// Case B: FIXED_ORDER left (UNION ALL with FIXED_ORDER branch 1) CROSS JOIN INSERTION_ORDER right
		verify_union_order("(SELECT f.i, f.ts FROM ((SELECT i, ts FROM fact WHERE i % 100 = 0) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 20)) f "
		                   "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts ASC, i ASC LIMIT 600)",
		                   100, "CROSS_PRODUCT", /*preserve_setting=*/false);

		// Case A variant where LEFT side is broadcast (narrower/cheaper-to-broadcast left side, wider partitioned
		// FIXED_ORDER right side with lower estimated cardinality so DuckDB keeps left on child 0 and right on child 1)
		const string left_broadcast_sql =
		    "(SELECT f.i + length(d.c1) + length(d.c2) + length(d.c3) + length(d.c4) + length(d.c5) - 5 AS i, f.ts "
		    "FROM (SELECT i, ts FROM fact WHERE i % 100 = 0) f "
		    "CROSS JOIN (SELECT id, (id % 10)::VARCHAR AS c1, ((id + 1) % 10)::VARCHAR AS c2, "
		    "((id + 2) % 10)::VARCHAR AS c3, ((id + 3) % 10)::VARCHAR AS c4, ((id + 4) % 10)::VARCHAR AS c5 "
		    "FROM dim WHERE id < 500 AND (id % 1000000) < 20 AND id % 5 = 0 ORDER BY id) d) UNION ALL "
		    "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)";
		verify_union_order(left_broadcast_sql, 120, "CROSS_PRODUCT", /*preserve_setting=*/false);
		{
			Run(conn, "SET preserve_insertion_order = false");
			const auto dist_explain = GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + left_broadcast_sql));
			INFO(dist_explain);
			const auto doc = JSONDocument::Parse(dist_explain.data(), dist_explain.size());
			const auto cross = FindPlanNodeByName(doc->GetRoot(), "CROSS_PRODUCT");
			REQUIRE(cross.IsObject());
			vector<JSONValue> cross_children;
			cross.GetMember("children").IterateArray([&](JSONValue child) { cross_children.push_back(child); });
			REQUIRE(cross_children.size() == 2);
			REQUIRE(PlanSubtreeHasExchangeKind(cross_children[0], "BROADCAST"));
			REQUIRE_FALSE(PlanSubtreeHasExchangeKind(cross_children[1], "BROADCAST"));
			REQUIRE(FindPlanNodeByName(cross_children[1], "ORDER_BY").IsObject());
		}

		// Fallback to PlaceOnOne for a non-source join with FIXED_ORDER right side (Coordinator-only left)
		verify_union_order("(SELECT f.i, f.ts FROM (SELECT i::BIGINT AS i, TIMESTAMP '2024-01-01' AS ts "
		                   "FROM range(3) r(i)) f "
		                   "CROSS JOIN (SELECT id FROM dim ORDER BY id LIMIT 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   6, "CROSS_PRODUCT", /*preserve_setting=*/false);
	}

	SECTION("PhysicalPartitionedAggregate rewritten to PhysicalHashAggregate preserves INSERTION_ORDER") {
		// Multi-file Hive-partitioned aggregate (Distribution::PARTITIONED) before FIXED_ORDER UNION branch
		verify_union_order("(SELECT p::BIGINT AS i, max(ts) AS ts FROM hive_fact GROUP BY p) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   6, "PARTITIONED_AGGREGATE", /*preserve_setting=*/false);

		// Small 1-file Hive-partitioned aggregate (Distribution::REPLICATED -> PlaceOnOne SINGLE)
		verify_union_order("(SELECT p::BIGINT AS i, max(ts) AS ts FROM hive_small GROUP BY p) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   1, "PARTITIONED_AGGREGATE", /*preserve_setting=*/false);

		// Partitioned aggregate inside CROSS JOIN before FIXED_ORDER UNION branch
		verify_union_order("(SELECT h.i, h.ts FROM (SELECT p::BIGINT AS i, max(ts) AS ts FROM hive_fact GROUP BY p) h "
		                   "CROSS JOIN (SELECT id FROM dim WHERE id < 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   12, "PARTITIONED_AGGREGATE", /*preserve_setting=*/false);

		// Coordinator-side rewritten PhysicalPartitionedAggregate restores INSERTION_ORDER via Coordinator-local
		// InsertionOrderBarrier without self-loop Coordinator stages.
		const string coord_part_agg_union =
		    "(SELECT p::BIGINT AS i, max(CASE WHEN current_connection_id() > 0 OR i >= 0 THEN ts END) AS ts "
		    "FROM hive_fact GROUP BY p) UNION ALL "
		    "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)";
		verify_union_order(coord_part_agg_union, 6, "PARTITIONED_AGGREGATE", /*preserve_setting=*/false);
		{
			Run(conn, "SET preserve_insertion_order = false");
			const auto dist_explain = GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + coord_part_agg_union));
			INFO(dist_explain);
			REQUIRE(StringUtil::Contains(dist_explain, "DUCKSKEIN_INSERTION_ORDER_BARRIER"));
			REQUIRE_FALSE(StringUtil::Contains(dist_explain, "DUCKSKEIN_COORDINATOR_STAGE"));
		}

		// Standalone Coordinator-side rewritten PhysicalPartitionedAggregate under preserve_insertion_order = true.
		for (const string &standalone_sql : {
		         string("SELECT p::BIGINT AS i, max(CASE WHEN current_connection_id() > 0 OR i >= 0 THEN ts END) "
		                "AS ts FROM hive_fact GROUP BY p"),
		         string("SELECT p::BIGINT AS i, max(CASE WHEN current_connection_id() > 0 OR i >= 0 THEN ts END) "
		                "AS ts FROM hive_fact WHERE i < 0 GROUP BY p"),
		     }) {
			Run(conn, "SET duckskein_exchange_credit_bytes = 1048576");
			Run(conn, "SET debug_force_external = true");
			Run(conn, "SET preserve_insertion_order = true");
			Run(conn, "SET duckskein_execution = 'off'");
			const auto local_explain = GetPlan(*Run(conn, "EXPLAIN (FORMAT json) " + standalone_sql));
			INFO(standalone_sql);
			INFO(local_explain);
			REQUIRE(StringUtil::Contains(local_explain, "PARTITIONED_AGGREGATE"));

			conn.BeginTransaction();
			auto local_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(standalone_sql));
			REQUIRE(PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, local_plan->Root()));
			conn.Rollback();

			auto expected = Rows(*Run(conn, standalone_sql));
			std::sort(expected.begin(), expected.end());

			Run(conn, "SET duckskein_execution = 'force'");
			conn.BeginTransaction();
			auto dist_plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(standalone_sql));
			REQUIRE(PhysicalPlanGenerator::PreserveInsertionOrder(*conn.context, dist_plan->Root()));
			conn.Rollback();

			const auto dist_explain = GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + standalone_sql));
			INFO(dist_explain);
			REQUIRE(StringUtil::Contains(dist_explain, "DUCKSKEIN_INSERTION_ORDER_BARRIER"));
			REQUIRE_FALSE(StringUtil::Contains(dist_explain, "DUCKSKEIN_COORDINATOR_STAGE"));

			auto actual = Rows(*cluster.RunDistributed(standalone_sql));
			std::sort(actual.begin(), actual.end());
			REQUIRE(actual == expected);
		}

		// When preserve_insertion_order = false and no FIXED_ORDER consumer needs it, no InsertionOrderBarrier is added
		// (also exercises PlaceOnOne preserves_insertion_order propagation over a non-source projection).
		{
			const string wrapped_sql =
			    "SELECT i + 1 AS i, ts FROM (SELECT p::BIGINT AS i, "
			    "max(CASE WHEN current_connection_id() > 0 OR i >= 0 THEN ts END) AS ts FROM hive_fact GROUP BY p)";
			Run(conn, "SET preserve_insertion_order = false");
			const auto dist_explain = GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + wrapped_sql));
			INFO(dist_explain);
			REQUIRE_FALSE(StringUtil::Contains(dist_explain, "DUCKSKEIN_INSERTION_ORDER_BARRIER"));
		}

		// Coordinator-side rewritten PhysicalPartitionedAggregate inside CROSS JOIN with FIXED_ORDER right side.
		verify_union_order("(SELECT h.i, h.ts FROM (SELECT p::BIGINT AS i, "
		                   "max(CASE WHEN current_connection_id() > 0 OR i >= 0 THEN ts END) AS ts "
		                   "FROM hive_fact GROUP BY p) h "
		                   "CROSS JOIN (SELECT id FROM dim ORDER BY id LIMIT 2) d) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   12, "PARTITIONED_AGGREGATE", /*preserve_setting=*/false);

		// Coordinator-side rewritten PhysicalPartitionedAggregate on the build side (RHS) of a Coordinator-side
		// CROSS_PRODUCT (ParallelSink() == true, exercising InsertionOrderBarrier::ParallelSource() == false).
		verify_union_order("(SELECT f.i, h.ts FROM (SELECT i::BIGINT AS i FROM range(20000) r(i) WHERE i < 3) f "
		                   "CROSS JOIN (SELECT p::BIGINT AS p, "
		                   "max(CASE WHEN current_connection_id() > 0 OR i >= 0 THEN ts END) AS ts "
		                   "FROM hive_fact GROUP BY p) h) UNION ALL "
		                   "(SELECT i, ts FROM fact ORDER BY ts DESC, i DESC LIMIT 600)",
		                   18, "PARTITIONED_AGGREGATE", /*preserve_setting=*/false);
	}

	SECTION("Class A unpartitioned window over HASH_GROUP_BY preserves INSERTION_ORDER under "
	        "preserve_insertion_order=true") {
		verify_union_order("(SELECT a::BIGINT AS i, sum(cnt) OVER () AS v FROM "
		                   "(SELECT a, count(*) AS cnt FROM fact GROUP BY a)) UNION ALL "
		                   "(SELECT i, a::HUGEINT AS v FROM fact WHERE i < 100)",
		                   13, "WINDOW", /*preserve_setting=*/true);
	}
}

TEST_CASE("Range partition helpers validate splitters and handle boundary cases (DSK-EXCHANGE-021)", "[range_order]") {
	REQUIRE(AreValidRangeSplitters({}, 1, false));
	REQUIRE_FALSE(AreValidRangeSplitters({"a"}, 1, false));
	REQUIRE_FALSE(AreValidRangeSplitters({"a", "b"}, 2, false));
	REQUIRE(AreValidRangeSplitters({"a", "a"}, 3, /*preserve_peers=*/false));
	REQUIRE_FALSE(AreValidRangeSplitters({"a", "a"}, 3, /*preserve_peers=*/true));
	REQUIRE_FALSE(AreValidRangeSplitters({"b", "a"}, 3, /*preserve_peers=*/false));
	REQUIRE(AreValidRangeSplitters({"a", "b"}, 3, /*preserve_peers=*/true));

	vector<WeightedRangeSample> empty_samples;
	REQUIRE(ComputeRangeSplitters(empty_samples, 3, false).empty());
	vector<WeightedRangeSample> zero_weight = {{"a", 0.0}, {"b", 0.0}};
	REQUIRE(ComputeRangeSplitters(zero_weight, 3, false).empty());
	vector<WeightedRangeSample> one_consumer = {{"a", 1.0}, {"b", 1.0}};
	REQUIRE(ComputeRangeSplitters(one_consumer, 1, false).empty());

	idx_t tie = 0;
	REQUIRE(SelectRangeConsumer("a", {}, 3, false, tie) == 0);
	REQUIRE(SelectRangeConsumer("a", {"a"}, 1, false, tie) == 0);

	// Sampling > STANDARD_VECTOR_SIZE rows exercises multi-batch key flushing in SampleRangeKeys.
	DuckDB db(nullptr);
	Connection conn(db);
	auto coll =
	    make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), vector<LogicalType> {LogicalType::BIGINT});
	auto res = Run(conn, "SELECT range::BIGINT FROM range(3000)");
	while (auto chunk = res->Fetch()) {
		coll->Append(*chunk);
	}
	const vector<RangeOrderKey> keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
	const auto samples = SampleRangeKeys(*coll, keys, /*consumer_count=*/64, 1, Allocator::DefaultAllocator());
	REQUIRE(samples.size() == 2048);

	// SampleRangeKeys caps total serialized sample bytes to <= 2 MiB and skips single keys > 2 MiB.
	{
		auto wide_coll =
		    make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), vector<LogicalType> {LogicalType::VARCHAR});
		auto wide_res = Run(conn, "SELECT repeat('x', 100000) || lpad(range::VARCHAR, 6, '0') FROM range(80)");
		while (auto chunk = wide_res->Fetch()) {
			wide_coll->Append(*chunk);
		}
		const auto wide_samples = SampleRangeKeys(*wide_coll, keys, 8, 7, Allocator::DefaultAllocator());
		REQUIRE_FALSE(wide_samples.empty());
		idx_t total_bytes = 0;
		for (const auto &s : wide_samples) {
			total_bytes += s.size();
		}
		REQUIRE(total_bytes <= 2ULL * 1024ULL * 1024ULL);

		auto huge_coll =
		    make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), vector<LogicalType> {LogicalType::VARCHAR});
		huge_coll->Append(*Run(conn, "SELECT repeat('z', 2500000)")->Fetch());
		REQUIRE(SampleRangeKeys(*huge_coll, keys, 4, 7, Allocator::DefaultAllocator()).empty());
	}

	// ComputeRangeSplitters caps total splitter bytes to <= 8 MiB.
	{
		vector<WeightedRangeSample> huge_samples;
		for (idx_t i = 0; i < 10; i++) {
			huge_samples.push_back({string(1500000, static_cast<char>('a' + i)), 1.0});
		}
		const auto splitters = ComputeRangeSplitters(huge_samples, 10, /*preserve_peers=*/false);
		idx_t total_bytes = 0;
		for (const auto &s : splitters) {
			total_bytes += s.size();
		}
		REQUIRE(total_bytes <= 8ULL * 1024ULL * 1024ULL);
		REQUIRE(splitters.size() < 9);
	}

	// RouteRangeCollection exits promptly when ExchangeOutput is cancelled mid-routing with a full batch.
	{
		auto &allocator = Allocator::DefaultAllocator();
		auto rcoll = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
		auto rres = Run(conn, "SELECT CASE WHEN r < 1000 THEN 1::BIGINT ELSE 10::BIGINT END FROM range(2048) t(r) "
		                      "UNION ALL SELECT CASE WHEN r < 500 THEN 1::BIGINT ELSE 10::BIGINT END FROM range(2048) "
		                      "t(r) UNION ALL SELECT 1::BIGINT FROM range(2048) t(r)");
		while (auto chunk = rres->Fetch()) {
			rcoll->Append(*chunk);
		}
		vector<ExchangeInput::Producer> p0 {{[](idx_t) {},
		                                     []() {
		                                     }}};
		vector<ExchangeInput::Producer> p1 {{[](idx_t) {},
		                                     []() {
		                                     }}};
		auto in0 = make_shared_ptr<UnorderedExchangeInput>(std::move(p0), 1024 * 1024);
		auto in1 = make_shared_ptr<UnorderedExchangeInput>(std::move(p1), 1024 * 1024);
		vector<ExchangeOutput::Consumer> consumers(2);
		consumers[0].input = in0;
		consumers[0].producer = 0;
		consumers[1].input = in1;
		consumers[1].producer = 0;
		ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/30000, allocator);

		auto split_coll = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
		split_coll->Append(*Run(conn, "SELECT 5::BIGINT")->Fetch());
		const auto splitters = SampleRangeKeys(*split_coll, keys, 2, 1, allocator);

		std::thread router([&]() { RouteRangeCollection(*rcoll, keys, splitters, false, output, allocator); });
		ExchangeReader reader1;
		for (int b = 0; b < 2; b++) {
			ExchangeRows rows;
			auto sig = make_shared_ptr<InterruptDoneSignalState>();
			while (in1->Pop(reader1, rows, InterruptState(sig)) == ExchangePopResult::BLOCKED) {
				sig->Await();
			}
		}
		output.Cancel();
		router.join();
		REQUIRE(output.IsClosed());
	}

	// RouteRangeCollection and SortKeyEvaluator must free sort-key StringHeap memory per chunk/call (O(1) peak).
	{
		struct TrackingAllocState : public PrivateAllocatorData {
			std::atomic<idx_t> live_bytes {0};
			std::atomic<idx_t> peak_bytes {0};
			std::atomic<idx_t> alloc_count {0};
		};
		auto make_tracking_allocator = []() {
			auto state = make_uniq<TrackingAllocState>();
			auto *raw_state = state.get();
			auto alloc_fn = [](PrivateAllocatorData *priv, idx_t size) -> data_ptr_t {
				auto *st = static_cast<TrackingAllocState *>(priv);
				st->alloc_count.fetch_add(1, std::memory_order_relaxed);
				const idx_t cur = st->live_bytes.fetch_add(size, std::memory_order_relaxed) + size;
				idx_t prev = st->peak_bytes.load(std::memory_order_relaxed);
				while (cur > prev && !st->peak_bytes.compare_exchange_weak(prev, cur)) {
				}
				return Allocator::DefaultAllocate(priv, size);
			};
			auto free_fn = [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t size) {
				auto *st = static_cast<TrackingAllocState *>(priv);
				st->live_bytes.fetch_sub(size, std::memory_order_relaxed);
				Allocator::DefaultFree(priv, ptr, size);
			};
			auto realloc_fn = [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t old_size, idx_t size) -> data_ptr_t {
				auto *st = static_cast<TrackingAllocState *>(priv);
				const idx_t cur =
				    st->live_bytes.fetch_add(size - old_size, std::memory_order_relaxed) + size - old_size;
				idx_t prev = st->peak_bytes.load(std::memory_order_relaxed);
				while (cur > prev && !st->peak_bytes.compare_exchange_weak(prev, cur)) {
				}
				return Allocator::DefaultReallocate(priv, ptr, old_size, size);
			};
			return pair<unique_ptr<Allocator>, TrackingAllocState *>(
			    make_uniq<Allocator>(alloc_fn, free_fn, realloc_fn, std::move(state)), raw_state);
		};

		auto peak_rss_bytes = []() -> idx_t {
			struct rusage usage;
			REQUIRE(getrusage(RUSAGE_SELF, &usage) == 0);
#ifdef __APPLE__
			return NumericCast<idx_t>(usage.ru_maxrss);
#else
			return NumericCast<idx_t>(usage.ru_maxrss) * 1024;
#endif
		};

		auto &base_alloc = Allocator::DefaultAllocator();
		auto wide_coll = make_uniq<ColumnDataCollection>(base_alloc, vector<LogicalType> {LogicalType::VARCHAR});
		auto base_chunk =
		    Run(conn, "SELECT repeat('a', 250) || lpad(r::VARCHAR, 6, '0') FROM range(2048) t(r)")->Fetch();
		for (idx_t c = 0; c < 120; c++) {
			wide_coll->Append(*base_chunk);
		}
		shared_ptr<ExchangeOutput> output_ptr;
		vector<ExchangeInput::Producer> p0 {{[&](idx_t bytes) {
			                                     if (output_ptr) {
				                                     output_ptr->AddCredit(0, bytes);
			                                     }
		                                     },
		                                     []() {
		                                     }}};
		auto in0 = make_shared_ptr<UnorderedExchangeInput>(std::move(p0), 4ULL * 1024ULL * 1024ULL);
		vector<ExchangeOutput::Consumer> consumers(1);
		consumers[0].input = in0;
		consumers[0].producer = 0;

		auto [track_alloc, track_state] = make_tracking_allocator();
		const idx_t rss_before = peak_rss_bytes();
		{
			output_ptr =
			    make_shared_ptr<ExchangeOutput>(0, std::move(consumers), 4ULL * 1024ULL * 1024ULL, *track_alloc);
			std::thread drainer([&]() {
				ExchangeReader reader0;
				ExchangeRows rows;
				auto sig = make_shared_ptr<InterruptDoneSignalState>();
				while (true) {
					const auto pop = in0->Pop(reader0, rows, InterruptState(sig));
					if (pop == ExchangePopResult::FINISHED) {
						break;
					}
					if (pop == ExchangePopResult::BLOCKED) {
						sig->Await();
					}
					rows = ExchangeRows {};
				}
			});
			RouteRangeCollection(*wide_coll, keys, {}, false, *output_ptr, *track_alloc);
			drainer.join();
			output_ptr.reset();
		}
		const idx_t rss_after = peak_rss_bytes();
		// 120 chunks * 2048 * 256B = ~63 MiB of sort keys; without StringHeap reset, RSS leaps by > 60 MiB.
		INFO("RSS delta=" << (rss_after - rss_before) << ", tracked peak=" << track_state->peak_bytes.load()
		                  << ", live=" << track_state->live_bytes.load());
		REQUIRE(rss_after - rss_before < 32ULL * 1024ULL * 1024ULL);
		REQUIRE(track_state->peak_bytes.load() < 24ULL * 1024ULL * 1024ULL);
		REQUIRE(track_state->live_bytes.load() == 0);

		// SortKeyEvaluator with HUGEINT (>12-byte non-inlined sort keys) must use passed allocator and stay O(1).
		auto hi_coll = make_uniq<ColumnDataCollection>(base_alloc, vector<LogicalType> {LogicalType::HUGEINT});
		hi_coll->Append(*Run(conn, "SELECT range::HUGEINT FROM range(1024)")->Fetch());
		WindowHaloSpec hi_spec;
		hi_spec.enabled = true;
		hi_spec.input_types = {LogicalType::HUGEINT};
		hi_spec.has_range_halo = true;
		hi_spec.range_order_expr =
		    EncodeWindowExpression(*conn.context, BoundReferenceExpression(LogicalType::HUGEINT, 0));
		vector<WindowHaloRangeSliceRequest> many_reqs(200);
		for (auto &r : many_reqs) {
			r.has_min_key = true;
			r.min_sort_key = string(1, '\x02');
			r.has_max_key = true;
			r.max_sort_key = string(1, '\x01');
		}
		auto [eval_alloc, eval_state] = make_tracking_allocator();
		auto slices = ExtractRangeHaloSlices(*conn.context, *hi_coll, hi_spec, many_reqs, *eval_alloc);
		REQUIRE(slices.size() == 200);
		INFO("SortKeyEvaluator peak=" << eval_state->peak_bytes.load() << ", live=" << eval_state->live_bytes.load());
		REQUIRE(eval_state->peak_bytes.load() < 512ULL * 1024ULL);
		REQUIRE(eval_state->live_bytes.load() == 0);
	}
}

namespace {

class ProtocolClient {
public:
	explicit ProtocolClient(const string &endpoint)
	    : stream(TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings())) {
	}

	template <class MESSAGE>
	void Send(MessageType type, const MESSAGE &message) {
		const auto payload = EncodeMessage(message);
		stream->WriteFrame(static_cast<uint16_t>(type), payload->GetData(), payload->GetPosition(),
		                   Link::DEFAULT_TIMEOUT_MS);
	}
	void SendEmpty(MessageType type) {
		stream->WriteFrame(static_cast<uint16_t>(type), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
	}
	bool WaitFor(MessageType type) {
		do {
			if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
				return false;
			}
		} while (static_cast<MessageType>(frame.type) != type);
		return true;
	}
	MessageType ReadNext() {
		REQUIRE(stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS));
		return static_cast<MessageType>(frame.type);
	}
	const AllocatedData &LastPayload() const {
		return frame.payload;
	}

private:
	unique_ptr<TcpStream> stream;
	Frame frame;
};

StartQueryMessage MakeProtocolStart(Connection &conn, const string &endpoint, const string &query_id) {
	StartQueryMessage start;
	start.query_id = query_id;
	start.build_id = LocalBuildId();
	start.workers = {endpoint};
	start.position = 0;
	start.session = SessionSemanticsManifest::CaptureFromContext(*conn.context);

	// Exchange 0: GATHER
	Exchange gather;
	gather.id = 0;
	gather.kind = ExchangeKind::GATHER;
	gather.types = {LogicalType::BIGINT};
	gather.producers = {0};
	gather.consumers = {1};
	start.exchanges.push_back(std::move(gather));

	// Exchange 1: RANGE (2 consumers, preserve_peers=true)
	Exchange range_ex;
	range_ex.id = 1;
	range_ex.kind = ExchangeKind::RANGE;
	range_ex.types = {LogicalType::BIGINT};
	range_ex.producers = {0};
	range_ex.consumers = {0, 1};
	range_ex.range_keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
	range_ex.preserve_peers = true;
	start.exchanges.push_back(std::move(range_ex));

	// Exchange 2: MATERIALIZED with window_patch
	Exchange patch_ex;
	patch_ex.id = 2;
	patch_ex.kind = ExchangeKind::MATERIALIZED;
	patch_ex.types = {LogicalType::BIGINT, LogicalType::BIGINT};
	patch_ex.producers = {0};
	patch_ex.consumers = {0};
	patch_ex.reader_counts = {1};
	patch_ex.window_patch.enabled = true;
	patch_ex.window_patch.input_column_count = 1;
	patch_ex.window_patch.stage_types = {LogicalType::BIGINT, LogicalType::BIGINT};
	patch_ex.window_patch.ops = {{WindowPatchKind::ADD_PREFIX_ROWS, 1, 0, 0}};
	start.exchanges.push_back(std::move(patch_ex));

	// Exchange 3: MATERIALIZED with window_halo (has_range_halo = true)
	Exchange range_halo_ex;
	range_halo_ex.id = 3;
	range_halo_ex.kind = ExchangeKind::MATERIALIZED;
	range_halo_ex.types = {LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::BIGINT};
	range_halo_ex.producers = {0};
	range_halo_ex.consumers = {0};
	range_halo_ex.reader_counts = {1};
	range_halo_ex.window_halo.enabled = true;
	range_halo_ex.window_halo.input_types = {LogicalType::BIGINT};
	range_halo_ex.window_halo.has_range_halo = true;
	range_halo_ex.window_halo.range_order_expr =
	    EncodeWindowExpression(*conn.context, BoundReferenceExpression(LogicalType::BIGINT, 0));
	start.exchanges.push_back(std::move(range_halo_ex));

	// Exchange 4: MATERIALIZED with window_halo (has_range_halo = false)
	Exchange row_halo_ex;
	row_halo_ex.id = 4;
	row_halo_ex.kind = ExchangeKind::MATERIALIZED;
	row_halo_ex.types = {LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::BIGINT};
	row_halo_ex.producers = {0};
	row_halo_ex.consumers = {0};
	row_halo_ex.reader_counts = {1};
	row_halo_ex.window_halo.enabled = true;
	row_halo_ex.window_halo.input_types = {LogicalType::BIGINT};
	row_halo_ex.window_halo.rows_preceding = 1;
	start.exchanges.push_back(std::move(row_halo_ex));
	return start;
}

string EncodeSimplePlan(Connection &conn, const string &sql) {
	conn.BeginTransaction();
	auto plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
	auto encoded = EncodePlan(*conn.context, plan->Root());
	conn.Rollback();
	return encoded;
}

} // namespace

TEST_CASE("Worker rejects malformed or duplicate range and window control messages and cancels waits cleanly "
          "(DSK-EXCHANGE-021, DSK-OPT-030)",
          "[range_order][window]") {
	TestCluster cluster(1);
	auto &coord = cluster.Coordinator();
	const auto endpoint = cluster.Endpoint(0);

	const auto run_check = [&](const string &qid, const std::function<void(ProtocolClient &)> &action) {
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, MakeProtocolStart(coord, endpoint, qid));
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		action(client);
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
	};

	// Invalid / duplicate RANGE_SPLITTERS
	run_check("q_rs_bad",
	          [](ProtocolClient &c) { c.Send(MessageType::RANGE_SPLITTERS, RangeSplittersMessage {0, {}}); });
	run_check("q_rs_dup", [](ProtocolClient &c) {
		c.Send(MessageType::RANGE_SPLITTERS, RangeSplittersMessage {1, {"a"}});
		c.Send(MessageType::RANGE_SPLITTERS, RangeSplittersMessage {1, {"a"}});
	});

	// Unexpected / duplicate WINDOW_PATCH
	run_check("q_wp_bad", [](ProtocolClient &c) { c.Send(MessageType::WINDOW_PATCH, WindowPatchMessage {0, {}}); });
	run_check("q_wp_dup", [](ProtocolClient &c) {
		c.Send(MessageType::WINDOW_PATCH, WindowPatchMessage {2, {}});
		c.Send(MessageType::WINDOW_PATCH, WindowPatchMessage {2, {}});
	});

	// Unexpected / duplicate WINDOW_HALO_REQUEST
	run_check("q_whr_bad",
	          [](ProtocolClient &c) { c.Send(MessageType::WINDOW_HALO_REQUEST, WindowHaloRequestMessage {4, {}}); });
	run_check("q_whr_dup", [](ProtocolClient &c) {
		c.Send(MessageType::WINDOW_HALO_REQUEST, WindowHaloRequestMessage {3, {}});
		c.Send(MessageType::WINDOW_HALO_REQUEST, WindowHaloRequestMessage {3, {}});
	});

	// Unexpected / duplicate WINDOW_HALO_DATA (including streamed multi-batch has_more followed by duplicate)
	auto one_bigint = Run(coord, "SELECT 7::BIGINT")->Fetch();
	const auto encoded_one = ChunkCodec::Encode(0, *one_bigint, /*compressed=*/true, Allocator::DefaultAllocator());
	const string valid_bigint_chunk(const_char_ptr_cast(encoded_one[0]->GetData()), encoded_one[0]->GetPosition());

	run_check("q_whd_bad",
	          [](ProtocolClient &c) { c.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {0, {}}); });
	run_check("q_whd_dup", [&](ProtocolClient &c) {
		c.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {3, {{valid_bigint_chunk}, {}}, /*has_more=*/true});
		c.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {3, {}, /*has_more=*/false});
		c.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {3, {}, /*has_more=*/false});
	});
	// Cumulative WINDOW_HALO_DATA chunk cap rejects unbounded has_more=true streams.
	run_check("q_whd_cap", [&](ProtocolClient &c) {
		for (idx_t batch = 0; batch < 5; batch++) {
			WindowHaloDelivery del;
			del.leading_chunks.assign(16384, valid_bigint_chunk);
			c.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {3, std::move(del), /*has_more=*/true});
		}
	});

	// Restored stage root type mismatch and out-of-range REPARTITION hash_columns fail cleanly with QUERY_FAILED.
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_stage_type_mismatch");
		Exchange mat;
		mat.id = 5;
		mat.kind = ExchangeKind::MATERIALIZED;
		mat.types = {LogicalType::BIGINT};
		mat.producers = {0};
		mat.consumers = {0};
		mat.reader_counts = {1};
		start.exchanges.push_back(std::move(mat));
		start.tasks.push_back({5, EncodeSimplePlan(coord, "SELECT 'not_a_bigint'::VARCHAR")});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
	}
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_repart_bad_hash_col");
		Exchange rep;
		rep.id = 5;
		rep.kind = ExchangeKind::REPARTITION;
		rep.hash_columns = {2};
		rep.types = {LogicalType::BIGINT};
		rep.producers = {0};
		rep.consumers = {0};
		start.exchanges.push_back(std::move(rep));
		start.tasks.push_back({5, EncodeSimplePlan(coord, "SELECT 1::BIGINT, 2::BIGINT")});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
	}
	{
		// Ordered REPARTITION with out-of-range hash_columns must also fail cleanly in RestorePlan.
		auto start = MakeProtocolStart(coord, endpoint, "q_ordered_repart_bad_hash_col");
		Exchange rep;
		rep.id = 5;
		rep.kind = ExchangeKind::REPARTITION;
		rep.ordered = true;
		rep.hash_columns = {2};
		rep.types = {LogicalType::BIGINT};
		rep.producers = {0};
		rep.consumers = {0};
		start.exchanges.push_back(std::move(rep));
		start.tasks.push_back({5, EncodeSimplePlan(coord, "SELECT 1::BIGINT")});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
	}
	// Crafted GATHER / BROADCAST with hash_columns = {999999} or {0} is rejected without OOB read.
	for (const auto kind : {ExchangeKind::GATHER, ExchangeKind::BROADCAST}) {
		for (const auto col : {idx_t(0), idx_t(999999)}) {
			auto start = MakeProtocolStart(coord, endpoint, "q_non_repart_hash_col");
			Exchange bad;
			bad.id = 5;
			bad.kind = kind;
			bad.hash_columns = {col};
			bad.types = {LogicalType::BIGINT};
			bad.producers = {0};
			bad.consumers = {1};
			start.exchanges.push_back(std::move(bad));
			start.tasks.push_back({5, EncodeSimplePlan(coord, "SELECT 1::BIGINT")});
			ProtocolClient client(endpoint);
			client.Send(MessageType::START_QUERY, start);
			REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
		}
	}

	// Parameterless LogicalTypeId::LIST in window_halo.input_types is rejected cleanly at START_QUERY with
	// MALFORMED_MESSAGE rather than reaching WINDOW_HALO_DATA ColumnDataCollection construction.
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_halo_bare_list");
		start.exchanges[4].types = {LogicalType(LogicalTypeId::LIST), LogicalType::BOOLEAN, LogicalType::BIGINT};
		start.exchanges[4].window_halo.input_types = {LogicalType(LogicalTypeId::LIST)};
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.ReadNext() == MessageType::QUERY_FAILED);
		const auto failed = DecodeMessage<QueryFailedMessage>(client.LastPayload());
		REQUIRE_THAT(failed.error.Message(), Contains("MALFORMED_MESSAGE"));
	}

	// ExchangeSource type mismatch against exchange descriptor fails cleanly in WorkerExchangeProvider::Open.
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_source_type_mismatch");
		Exchange mat;
		mat.id = 5;
		mat.kind = ExchangeKind::MATERIALIZED;
		mat.types = {LogicalType::BIGINT};
		mat.producers = {0};
		mat.consumers = {0};
		mat.reader_counts = {1};
		start.exchanges.push_back(std::move(mat));
		Exchange out_ex;
		out_ex.id = 6;
		out_ex.kind = ExchangeKind::GATHER;
		out_ex.types = {LogicalType::VARCHAR};
		out_ex.producers = {0};
		out_ex.consumers = {1};
		start.exchanges.push_back(std::move(out_ex));
		// Stage 6 reads Exchange 5 ({BIGINT}) through an ExchangeSource claiming {VARCHAR}.
		Exchange fake_src;
		fake_src.id = 5;
		fake_src.kind = ExchangeKind::MATERIALIZED;
		fake_src.types = {LogicalType::VARCHAR};
		PhysicalPlan pplan(Allocator::DefaultAllocator());
		auto &src_op = CreateExchangeSource(pplan, fake_src, 1);
		coord.BeginTransaction();
		const auto bad_src_plan = EncodePlan(*coord.context, src_op);
		coord.Rollback();
		start.tasks.push_back({5, EncodeSimplePlan(coord, "SELECT 1::BIGINT")});
		start.tasks.push_back({6, bad_src_plan});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		client.SendEmpty(MessageType::RUN_QUERY);
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
	}

	// Multi-frame WINDOW_HALO_DATA appends directly without 256 KiB per-frame segment amplification,
	// and post-consume duplicate WINDOW_HALO_DATA is rejected with UNEXPECTED_MESSAGE.
	{
		auto one_row = Run(coord, "SELECT 42::BIGINT")->Fetch();
		const auto encoded_msgs = ChunkCodec::Encode(0, *one_row, /*compressed=*/true, Allocator::DefaultAllocator());
		const string one_row_bytes(const_char_ptr_cast(encoded_msgs[0]->GetData()), encoded_msgs[0]->GetPosition());

		auto &bm = BufferManager::GetBufferManager(*cluster.Instance(0).instance);
		{
			auto start = MakeProtocolStart(coord, endpoint, "q_whd_amp_live");
			start.tasks.push_back({4, EncodeSimplePlan(coord, "SELECT 1::BIGINT")});
			ProtocolClient client(endpoint);
			client.Send(MessageType::START_QUERY, start);
			REQUIRE(client.WaitFor(MessageType::QUERY_READY));
			client.SendEmpty(MessageType::RUN_QUERY);
			REQUIRE(client.WaitFor(MessageType::WINDOW_HALO_INFO));
			const idx_t before_frames = bm.GetUsedMemory();
			// Stream 120 single-row frames to stage 3 (unconsumed) so they remain resident in window_halo_data[3],
			// then close stage 4 and wait for STAGE_FINISHED as a deterministic FIFO barrier.
			for (idx_t i = 0; i < 120; i++) {
				WindowHaloDelivery del;
				del.leading_chunks = {one_row_bytes};
				client.Send(MessageType::WINDOW_HALO_DATA,
				            WindowHaloDataMessage {3, std::move(del), /*has_more=*/true});
			}
			WindowHaloDelivery final_del;
			final_del.leading_chunks = {one_row_bytes};
			client.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {4, std::move(final_del), false});
			REQUIRE(client.WaitFor(MessageType::STAGE_FINISHED));
			const idx_t after_frames = bm.GetUsedMemory();
			const idx_t delta = after_frames > before_frames ? after_frames - before_frames : 0;
			INFO("Worker BufferManager delta for 120 1-row frames=" << delta);
			REQUIRE(delta < 4ULL * 1024ULL * 1024ULL);

			// Post-consume duplicate WINDOW_HALO_DATA for already-completed stage 4 must be rejected with QUERY_FAILED
			// while staying connected until STOP_QUERY.
			WindowHaloDelivery late_del;
			late_del.leading_chunks = {one_row_bytes};
			client.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {4, std::move(late_del), false});
			REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
			client.Send(MessageType::STOP_QUERY, StopQueryMessage());
			REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
		}
	}

	// Worker releases ColumnDataAppendState buffer pins immediately on !has_more so unconsumed halo collections can
	// spill to temp_directory under tight memory_limit.
	{
		TestCluster tight_cluster(1, 1);
		TestDirectory spill_dir;
		auto &tight_coord = tight_cluster.Coordinator();
		const auto tight_ep = tight_cluster.Endpoint(0);
		Run(tight_coord, "SET temp_directory = '" + spill_dir.Path("worker_spill") + "'");
		Run(tight_coord, "SET memory_limit = '28MB'");

		auto wide_chunk = Run(coord, "SELECT repeat('w', 12000) AS s FROM range(500)")->Fetch();
		const auto encoded_wide =
		    ChunkCodec::Encode(0, *wide_chunk, /*compressed=*/true, Allocator::DefaultAllocator());
		const string wide_frame(const_char_ptr_cast(encoded_wide[0]->GetData()), encoded_wide[0]->GetPosition());

		auto start = MakeProtocolStart(tight_coord, tight_ep, "q_whd_unpin_spill");
		start.exchanges[3].types = {LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::BIGINT};
		start.exchanges[3].window_halo.input_types = {LogicalType::VARCHAR};
		start.exchanges[3].window_halo.range_order_expr =
		    EncodeWindowExpression(*tight_coord.context, BoundReferenceExpression(LogicalType::VARCHAR, 0));
		start.tasks.push_back({4, EncodeSimplePlan(tight_coord, "SELECT 1::BIGINT")});

		ProtocolClient client(tight_ep);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		client.SendEmpty(MessageType::RUN_QUERY);
		REQUIRE(client.WaitFor(MessageType::WINDOW_HALO_INFO));

		// Send 3 x 500 = 1500 rows (~18 MiB) in 3 frames (all <= 2048 rows, so all sit in one chunk pinned by
		// leading_append until !has_more resets it).
		for (idx_t f = 0; f < 3; f++) {
			WindowHaloDelivery wide_del;
			wide_del.leading_chunks = {wide_frame};
			client.Send(MessageType::WINDOW_HALO_DATA,
			            WindowHaloDataMessage {3, std::move(wide_del), /*has_more=*/(f < 2)});
		}
		// Finish stage 4 as a deterministic FIFO barrier proving stage 3's !has_more frame has been processed.
		client.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {4, {}, /*has_more=*/false});
		REQUIRE(client.WaitFor(MessageType::STAGE_FINISHED));

		// A ~20 MiB query on the same 28 MiB Worker must spill stage 3's unconsumed ~18 MiB halo instead of OOMing.
		Run(tight_coord, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(tight_coord,
		                "SELECT count(*) FROM (SELECT repeat('z', 16000) AS s FROM range(1200) ORDER BY s)") == "1200");
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
	}

	// Dynamic SET memory_limit reduction mid-stream must NOT underflow Worker's WINDOW_HALO_DATA byte cap.
	{
		DuckDB helper_db(nullptr);
		Connection helper_conn(helper_db);
		// 500-row chunk with 5 KiB VARCHAR per row (~2.5 MiB wire bytes with compressed=false); 10 copies => 5000 rows
		// (~25 MiB wire bytes) spanning multiple ColumnDataSegments so completed segments spill to temp_directory.
		auto wide_batch = Run(helper_conn, "SELECT repeat('a', 5000) AS s FROM range(500)")->Fetch();
		const auto enc_wide = ChunkCodec::Encode(0, *wide_batch, /*compressed=*/false, Allocator::DefaultAllocator());
		const string wide_chunk(const_char_ptr_cast(enc_wide[0]->GetData()), enc_wide[0]->GetPosition());
		REQUIRE(wide_chunk.size() >= 2ULL * 1024ULL * 1024ULL);

		TestCluster mem_cluster(1, 1);
		TestDirectory mem_spill_dir;
		auto &mem_coord = mem_cluster.Coordinator();
		const auto mem_ep = mem_cluster.Endpoint(0);
		Run(mem_coord, "SET temp_directory = '" + mem_spill_dir.Path("worker_spill") + "'");
		Run(mem_coord, "SET memory_limit = '96MB'");

		auto start = MakeProtocolStart(mem_coord, mem_ep, "q_whd_mem_lower");
		start.exchanges[3].types = {LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::BIGINT};
		start.exchanges[3].window_halo.input_types = {LogicalType::VARCHAR};
		start.exchanges[3].window_halo.range_order_expr =
		    EncodeWindowExpression(*mem_coord.context, BoundReferenceExpression(LogicalType::VARCHAR, 0));
		start.tasks.push_back({4, EncodeSimplePlan(mem_coord, "SELECT 1::BIGINT")});

		ProtocolClient client(mem_ep);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		client.SendEmpty(MessageType::RUN_QUERY);
		REQUIRE(client.WaitFor(MessageType::WINDOW_HALO_INFO));

		// Stream 10 frames (~25 MiB > lowered 16 MiB cap), then finish stage 4 as a deterministic FIFO barrier.
		for (idx_t f = 0; f < 10; f++) {
			WindowHaloDelivery frame;
			frame.leading_chunks = {wide_chunk};
			client.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {3, std::move(frame), /*has_more=*/true});
		}
		client.Send(MessageType::WINDOW_HALO_DATA, WindowHaloDataMessage {4, {}, /*has_more=*/false});
		REQUIRE(client.WaitFor(MessageType::STAGE_FINISHED));

		// Dynamically lower memory_limit below already-received bytes (16 MiB < ~25 MiB), then send final frame.
		Run(mem_coord, "SET memory_limit = '16MB'");
		WindowHaloDelivery final_frame;
		final_frame.leading_chunks = {wide_chunk};
		client.Send(MessageType::WINDOW_HALO_DATA,
		            WindowHaloDataMessage {3, std::move(final_frame), /*has_more=*/false});
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED));
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
	}

	// Deterministic cancellation while Worker stage waits on WINDOW_PATCH, WINDOW_HALO_REQUEST, and WINDOW_HALO_DATA.
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_cancel_patch");
		start.tasks.push_back({2, EncodeSimplePlan(coord, "SELECT 1::BIGINT, 1::BIGINT")});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		client.SendEmpty(MessageType::RUN_QUERY);
		REQUIRE(client.WaitFor(MessageType::WINDOW_SUMMARY));
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
	}
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_cancel_halo_req");
		start.tasks.push_back({3, EncodeSimplePlan(coord, "SELECT 1::BIGINT")});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		client.SendEmpty(MessageType::RUN_QUERY);
		REQUIRE(client.WaitFor(MessageType::WINDOW_HALO_INFO));
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
	}
	{
		auto start = MakeProtocolStart(coord, endpoint, "q_cancel_halo_data");
		start.tasks.push_back({4, EncodeSimplePlan(coord, "SELECT 1::BIGINT")});
		ProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		REQUIRE(client.WaitFor(MessageType::QUERY_READY));
		client.SendEmpty(MessageType::RUN_QUERY);
		REQUIRE(client.WaitFor(MessageType::WINDOW_HALO_INFO));
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED));
	}
}

TEST_CASE("Coordinator rejects unexpected or duplicate range and window messages from Workers "
          "(DSK-EXCHANGE-021, DSK-OPT-030)",
          "[range_order][window]") {
	TestCluster cluster(1);
	TestDirectory dir;
	auto &coord = cluster.Coordinator();
	for (idx_t f = 0; f < 4; f++) {
		Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 100 AS i FROM range(100)) TO '%s'", f,
		                              dir.Path(StringUtil::Format("%llu.parquet", f))));
	}
	Run(coord, "CREATE VIEW v AS FROM '" + dir.Path("*.parquet") + "'");

	TcpListener fake_worker(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	const string fake_ep = fake_worker.BoundEndpoint().ToString();
	std::mutex handler_lock;
	std::function<void(TcpStream &, const StartQueryMessage &, uint64_t, uint64_t)> on_run;
	std::atomic<bool> stop_server {false};

	auto server_fut = std::async(std::launch::async, [&]() {
		while (!stop_server) {
			unique_ptr<TcpStream> stream;
			try {
				stream = fake_worker.Accept();
			} catch (const std::exception &) {
				break;
			}
			if (!stream || stop_server) {
				break;
			}
			Frame first;
			while (!stop_server) {
				try {
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), first, Link::DEFAULT_TIMEOUT_MS)) {
						break;
					}
				} catch (const std::exception &) {
					break;
				}
				const auto type = static_cast<MessageType>(first.type);
				const uint64_t sid = first.stream_id;
				if (type == MessageType::HELLO) {
					HelloReply reply;
					reply.build_id = LocalBuildId();
					WriteMessage(*stream, MessageType::HELLO_REPLY, reply, sid);
				} else if (type == MessageType::START_QUERY) {
					auto start = DecodeMessage<StartQueryMessage>(first.payload);
					stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
					                   Link::DEFAULT_TIMEOUT_MS, sid);
					Frame run_frame;
					bool got_run = false;
					uint64_t join_sid = 0;
					while (stream->ReadFrame(Allocator::DefaultAllocator(), run_frame, Link::DEFAULT_TIMEOUT_MS)) {
						const auto rtype = static_cast<MessageType>(run_frame.type);
						if (rtype == MessageType::HELLO) {
							HelloReply reply;
							reply.build_id = LocalBuildId();
							WriteMessage(*stream, MessageType::HELLO_REPLY, reply, run_frame.stream_id);
							continue;
						}
						if (rtype == MessageType::JOIN_QUERY) {
							const auto join = DecodeMessage<JoinQueryMessage>(run_frame.payload);
							if (join.query_id == start.query_id) {
								join_sid = run_frame.stream_id;
							}
							continue;
						}
						if (run_frame.stream_id == sid && rtype == MessageType::RUN_QUERY) {
							got_run = true;
							break;
						}
					}
					if (!got_run) {
						break;
					}
					std::function<void(TcpStream &, const StartQueryMessage &, uint64_t, uint64_t)> fn;
					{
						std::lock_guard<std::mutex> guard(handler_lock);
						fn = on_run;
					}
					try {
						if (fn) {
							fn(*stream, start, sid, join_sid);
						}
						Frame drain;
						while (stream->ReadFrame(Allocator::DefaultAllocator(), drain, Link::DEFAULT_TIMEOUT_MS)) {
							const auto dtype = static_cast<MessageType>(drain.type);
							if (dtype == MessageType::HELLO) {
								HelloReply reply;
								reply.build_id = LocalBuildId();
								WriteMessage(*stream, MessageType::HELLO_REPLY, reply, drain.stream_id);
								continue;
							}
							if (drain.stream_id == sid && dtype == MessageType::STOP_QUERY) {
								stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
								                   Link::DEFAULT_TIMEOUT_MS, sid);
								break;
							}
						}
					} catch (const std::exception &) {
					}
					break;
				} else if (type == MessageType::HEARTBEAT) {
					continue;
				} else {
					break;
				}
			}
		}
	});

	struct ServerGuard {
		std::atomic<bool> &stop;
		TcpListener &listener;
		std::future<void> &fut;
		~ServerGuard() {
			stop = true;
			listener.Stop();
			if (fut.valid()) {
				fut.get();
			}
		}
	} server_guard {stop_server, fake_worker, server_fut};

	Run(coord, "CALL duckskein_add_worker('test', '" + fake_ep + "')");

	// Waits for Worker 0's multiplexed JOIN_QUERY stream on the shared PeerMultiplexer socket `s`.
	const auto wait_mux_join = [](TcpStream &s, const string &expected_query_id, uint64_t existing_join_sid) {
		if (existing_join_sid != 0) {
			return existing_join_sid;
		}
		Frame f;
		while (s.ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
			const auto msg_type = static_cast<MessageType>(f.type);
			if (msg_type == MessageType::HELLO) {
				HelloReply reply;
				reply.build_id = LocalBuildId();
				WriteMessage(s, MessageType::HELLO_REPLY, reply, f.stream_id);
				continue;
			}
			if (msg_type == MessageType::JOIN_QUERY) {
				const auto join = DecodeMessage<JoinQueryMessage>(f.payload);
				if (join.query_id == expected_query_id) {
					return f.stream_id;
				}
			}
		}
		return uint64_t(0);
	};

	const auto run_case = [&](const string &sql,
	                          std::function<void(TcpStream &, const StartQueryMessage &, uint64_t)> fn,
	                          const string &expected_err) {
		{
			std::lock_guard<std::mutex> guard(handler_lock);
			on_run = [f = std::move(fn)](TcpStream &s, const StartQueryMessage &m, uint64_t sid, uint64_t) {
				f(s, m, sid);
			};
		}
		REQUIRE_THAT(cluster.FailDistributed(sql), Contains(expected_err));
	};

	const auto run_case_with_peer =
	    [&](const string &sql, std::function<void(TcpStream &, const StartQueryMessage &, uint64_t, uint64_t)> fn,
	        const string &expected_err) {
		    {
			    std::lock_guard<std::mutex> guard(handler_lock);
			    on_run = std::move(fn);
		    }
		    REQUIRE_THAT(cluster.FailDistributed(sql), Contains(expected_err));
	    };

	const string range_sql = "SELECT i FROM v ORDER BY i";
	const string patch_sql = "SELECT i, row_number() OVER (ORDER BY i) FROM v";
	const string row_halo_sql = "SELECT i, lag(i) OVER (ORDER BY i) FROM v";
	const string range_halo_sql = "SELECT i, sum(i) OVER (ORDER BY i RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) FROM v";

	// RANGE_SAMPLE error paths
	run_case(
	    range_sql,
	    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
		    WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {999, 0, {}}, sid);
	    },
	    "unknown exchange");
	run_case(
	    range_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t non_range = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.kind != ExchangeKind::RANGE) {
				    non_range = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {non_range, 0, {}}, sid);
	    },
	    "unexpected range sample");
	run_case(
	    range_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t range_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.kind == ExchangeKind::RANGE) {
				    range_id = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {range_id, 0, {}}, sid);
		    WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {range_id, 0, {}}, sid);
	    },
	    "duplicate range sample");

	// WINDOW_SUMMARY error paths
	run_case(
	    patch_sql,
	    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
		    WriteMessage(s, MessageType::WINDOW_SUMMARY, WindowSummaryMessage {999, {}}, sid);
	    },
	    "unknown stage");
	run_case(
	    patch_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t non_patch = 0;
		    for (const auto &e : m.exchanges) {
			    if (!e.window_patch.enabled) {
				    non_patch = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_SUMMARY, WindowSummaryMessage {non_patch, {}}, sid);
	    },
	    "unexpected window summary");
	run_case(
	    patch_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t patch_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_patch.enabled) {
				    patch_id = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_SUMMARY, WindowSummaryMessage {patch_id, {}}, sid);
		    WriteMessage(s, MessageType::WINDOW_SUMMARY, WindowSummaryMessage {patch_id, {}}, sid);
	    },
	    "duplicate window summary");

	// WINDOW_HALO_INFO error paths
	run_case(
	    row_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {999, {}}, sid);
	    },
	    "unknown stage");
	run_case(
	    row_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t non_halo = 0;
		    for (const auto &e : m.exchanges) {
			    if (!e.window_halo.enabled) {
				    non_halo = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {non_halo, {}}, sid);
	    },
	    "unexpected window halo info");
	run_case(
	    row_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.enabled) {
				    halo_id = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, {}}, sid);
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, {}}, sid);
	    },
	    "duplicate window halo info");

	// WINDOW_HALO_SLICE error paths
	run_case(
	    range_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
		    WriteMessage(s, MessageType::WINDOW_HALO_SLICE, WindowHaloSliceMessage {999, 0, true, {}}, sid);
	    },
	    "unknown stage");
	run_case(
	    range_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t non_range_halo = 0;
		    for (const auto &e : m.exchanges) {
			    if (!e.window_halo.has_range_halo) {
				    non_range_halo = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_HALO_SLICE, WindowHaloSliceMessage {non_range_halo, 0, true, {}}, sid);
	    },
	    "unexpected window halo slice");
	run_case(
	    range_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.has_range_halo) {
				    halo_id = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_HALO_SLICE, WindowHaloSliceMessage {halo_id, 0, true, {}}, sid);
	    },
	    "arrived before halo info");
	run_case(
	    range_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.has_range_halo) {
				    halo_id = e.id;
			    }
		    }
		    // Send valid empty halo info, then an unexpected slice targeting self.
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, {}}, sid);
		    WriteMessage(s, MessageType::WINDOW_HALO_SLICE, WindowHaloSliceMessage {halo_id, 1, true, {}}, sid);
	    },
	    "unexpected or duplicate window halo slice");

	// Additional WINDOW_HALO_INFO / WINDOW_HALO_SLICE hardening checks on Coordinator.
	auto row_chunk = Run(coord, "SELECT 1::BIGINT")->Fetch();
	const auto enc_row = ChunkCodec::Encode(0, *row_chunk, /*compressed=*/true, Allocator::DefaultAllocator());
	const string row_chunk_bytes(const_char_ptr_cast(enc_row[0]->GetData()), enc_row[0]->GetPosition());
	DataChunk empty_bigint;
	empty_bigint.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
	const auto enc_empty = ChunkCodec::Encode(0, empty_bigint, /*compressed=*/true, Allocator::DefaultAllocator());
	const string empty_chunk_bytes(const_char_ptr_cast(enc_empty[0]->GetData()), enc_empty[0]->GetPosition());
	auto five_rows = Run(coord, "SELECT range::BIGINT FROM range(5)")->Fetch();
	const auto enc_five = ChunkCodec::Encode(0, *five_rows, /*compressed=*/true, Allocator::DefaultAllocator());
	const string five_rows_bytes(const_char_ptr_cast(enc_five[0]->GetData()), enc_five[0]->GetPosition());

	run_case(
	    range_halo_sql,
	    [&](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.has_range_halo) {
				    halo_id = e.id;
			    }
		    }
		    WindowHaloInfoData info;
		    info.head_chunks = {row_chunk_bytes};
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, std::move(info), false},
		                 sid);
	    },
	    "must not carry row chunks");
	run_case(
	    row_halo_sql,
	    [&](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.enabled) {
				    halo_id = e.id;
			    }
		    }
		    // lag(i) specifies rows_preceding = 1; sending 5 tail rows exceeds specification.
		    WindowHaloInfoData info;
		    info.row_count = 5;
		    info.tail_chunks = {five_rows_bytes};
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, std::move(info), false},
		                 sid);
	    },
	    "row count exceeds specification");
	run_case(
	    row_halo_sql,
	    [&](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.enabled) {
				    halo_id = e.id;
			    }
		    }
		    for (idx_t batch = 0; batch < 5; batch++) {
			    WindowHaloInfoData info;
			    info.tail_chunks.assign(16384, empty_chunk_bytes);
			    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, std::move(info), true},
			                 sid);
		    }
	    },
	    "exceeds limit");
	run_case(
	    range_halo_sql,
	    [](TcpStream &s, const StartQueryMessage &m, uint64_t sid) {
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.window_halo.has_range_halo) {
				    halo_id = e.id;
			    }
		    }
		    WriteMessage(s, MessageType::WINDOW_HALO_SLICE, WindowHaloSliceMessage {halo_id, 0, true, {""}, false},
		                 sid);
	    },
	    "MALFORMED_MESSAGE");
	run_case_with_peer(
	    range_halo_sql,
	    [&](TcpStream &s, const StartQueryMessage &m, uint64_t sid, uint64_t existing_join_sid) {
		    uint32_t range_id = 0;
		    uint32_t halo_id = 0;
		    for (const auto &e : m.exchanges) {
			    if (e.kind == ExchangeKind::RANGE) {
				    range_id = e.id;
			    }
			    if (e.window_halo.has_range_halo) {
				    halo_id = e.id;
			    }
		    }
		    // Wait for Worker 0's multiplexed peer stream and finish RANGE so Worker 0 reaches WINDOW_HALO_INFO.
		    const uint64_t peer_sid = wait_mux_join(s, m.query_id, existing_join_sid);
		    REQUIRE(peer_sid != 0);
		    MemoryStream end_payload;
		    end_payload.Write<uint32_t>(range_id);
		    s.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_END), end_payload.GetData(),
		                 end_payload.GetPosition(), Link::DEFAULT_TIMEOUT_MS, peer_sid);
		    WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {range_id, 0, {}}, sid);

		    // Advertise minimal first_sort_key so Worker 0 requests a trailing slice from us, then exceed slice cap.
		    WindowHaloInfoData info;
		    info.row_count = 100;
		    info.has_non_null = true;
		    info.first_sort_key = string(1, '\x00');
		    info.last_sort_key = string(1, '\xff');
		    WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, std::move(info), false},
		                 sid);
		    Frame req_frame;
		    while (s.ReadFrame(Allocator::DefaultAllocator(), req_frame, Link::DEFAULT_TIMEOUT_MS)) {
			    if (static_cast<MessageType>(req_frame.type) == MessageType::HELLO) {
				    HelloReply reply;
				    reply.build_id = LocalBuildId();
				    WriteMessage(s, MessageType::HELLO_REPLY, reply, req_frame.stream_id);
				    continue;
			    }
			    if (req_frame.stream_id == sid &&
			        static_cast<MessageType>(req_frame.type) == MessageType::WINDOW_HALO_REQUEST) {
				    const auto req_msg = DecodeMessage<WindowHaloRequestMessage>(req_frame.payload);
				    if (!req_msg.requests.empty()) {
					    const auto &r = req_msg.requests[0];
					    for (idx_t batch = 0; batch < 5; batch++) {
						    vector<string> flood(16384, row_chunk_bytes);
						    WriteMessage(s, MessageType::WINDOW_HALO_SLICE,
						                 WindowHaloSliceMessage {halo_id, r.target_producer_idx, r.is_leading,
						                                         std::move(flood), true},
						                 sid);
					    }
				    }
				    break;
			    }
		    }
		    // Keep `peer` alive until Coordinator sends STOP_QUERY so Worker 0 doesn't race with WORKER_LOST.
		    Frame stop_frame;
		    while (s.ReadFrame(Allocator::DefaultAllocator(), stop_frame, Link::DEFAULT_TIMEOUT_MS)) {
			    if (static_cast<MessageType>(stop_frame.type) == MessageType::HELLO) {
				    HelloReply reply;
				    reply.build_id = LocalBuildId();
				    WriteMessage(s, MessageType::HELLO_REPLY, reply, stop_frame.stream_id);
				    continue;
			    }
			    if (stop_frame.stream_id == sid &&
			        static_cast<MessageType>(stop_frame.type) == MessageType::STOP_QUERY) {
				    s.WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
				                 Link::DEFAULT_TIMEOUT_MS, sid);
				    break;
			    }
		    }
	    },
	    "exceed limit");

	// Coordinator batches WINDOW_HALO_DATA by per-frame chunk count (MAX_HALO_FRAME_CHUNKS) even when total bytes are
	// well below 16 MiB (e.g., two valid 9000-chunk WINDOW_HALO_SLICE frames = 18000 small chunks < 1 MiB).
	{
		auto zero_row = Run(coord, "SELECT 0::BIGINT")->Fetch();
		const auto enc_zero = ChunkCodec::Encode(0, *zero_row, /*compressed=*/true, Allocator::DefaultAllocator());
		const string zero_chunk(const_char_ptr_cast(enc_zero[0]->GetData()), enc_zero[0]->GetPosition());
		{
			std::lock_guard<std::mutex> guard(handler_lock);
			on_run = [&, zero_chunk](TcpStream &s, const StartQueryMessage &m, uint64_t sid,
			                         uint64_t existing_join_sid) {
				uint32_t range_id = 0;
				uint32_t halo_id = 0;
				uint32_t gather_id = 0;
				for (const auto &e : m.exchanges) {
					if (e.kind == ExchangeKind::RANGE) {
						range_id = e.id;
					} else if (e.window_halo.has_range_halo) {
						halo_id = e.id;
					} else if (e.kind == ExchangeKind::GATHER) {
						gather_id = e.id;
					}
				}
				const uint64_t peer_sid = wait_mux_join(s, m.query_id, existing_join_sid);
				REQUIRE(peer_sid != 0);
				MemoryStream range_end;
				range_end.Write<uint32_t>(range_id);
				s.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_END), range_end.GetData(),
				             range_end.GetPosition(), Link::DEFAULT_TIMEOUT_MS, peer_sid);
				WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {range_id, 0, {}}, sid);
				WriteMessage(s, MessageType::STAGE_FINISHED, StageFinishedMessage {range_id, {0}, 0}, sid);

				WindowHaloInfoData info;
				info.row_count = 100;
				info.has_non_null = true;
				info.first_sort_key = string(1, '\x00');
				info.last_sort_key = string(1, '\xff');
				WriteMessage(s, MessageType::WINDOW_HALO_INFO, WindowHaloInfoMessage {halo_id, std::move(info), false},
				             sid);

				bool sent_slices = false;
				bool got_halo_data = false;
				Frame frame;
				while (s.ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
					const auto msg_type = static_cast<MessageType>(frame.type);
					if (msg_type == MessageType::HELLO) {
						HelloReply reply;
						reply.build_id = LocalBuildId();
						WriteMessage(s, MessageType::HELLO_REPLY, reply, frame.stream_id);
						continue;
					}
					if (frame.stream_id != sid) {
						continue;
					}
					if (msg_type == MessageType::WINDOW_HALO_REQUEST && !sent_slices) {
						const auto req_msg = DecodeMessage<WindowHaloRequestMessage>(frame.payload);
						for (const auto &r : req_msg.requests) {
							vector<string> first_batch(9000, zero_chunk);
							vector<string> second_batch(9000, zero_chunk);
							WriteMessage(s, MessageType::WINDOW_HALO_SLICE,
							             WindowHaloSliceMessage {halo_id, r.target_producer_idx, r.is_leading,
							                                     std::move(first_batch), /*has_more=*/true},
							             sid);
							WriteMessage(s, MessageType::WINDOW_HALO_SLICE,
							             WindowHaloSliceMessage {halo_id, r.target_producer_idx, r.is_leading,
							                                     std::move(second_batch), /*has_more=*/false},
							             sid);
						}
						sent_slices = true;
					} else if (msg_type == MessageType::WINDOW_HALO_DATA && !got_halo_data) {
						const auto data_msg = DecodeMessage<WindowHaloDataMessage>(frame.payload);
						if (!data_msg.has_more) {
							got_halo_data = true;
							WriteMessage(s, MessageType::STAGE_FINISHED, StageFinishedMessage {halo_id, {0}, 0}, sid);
							MemoryStream gather_end;
							gather_end.Write<uint32_t>(gather_id);
							s.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_END), gather_end.GetData(),
							             gather_end.GetPosition(), Link::DEFAULT_TIMEOUT_MS, sid);
							WriteMessage(s, MessageType::STAGE_FINISHED, StageFinishedMessage {gather_id, {0}, 0}, sid);
						}
					} else if (msg_type == MessageType::STOP_QUERY) {
						s.WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
						             Link::DEFAULT_TIMEOUT_MS, sid);
						break;
					}
				}
			};
		}
		auto res = cluster.RunDistributed(range_halo_sql);
		REQUIRE_FALSE(Rows(*res).empty());
	}

	// Dynamic SET memory_limit reduction mid-stream must NOT underflow Coordinator's HandleWindowHaloInfo cumulative
	// byte cap.
	{
		TestCluster mem_cluster(1, 1);
		TestDirectory mem_dir;
		TestDirectory mem_spill_dir;
		auto &mem_coord = mem_cluster.Coordinator();
		Run(mem_coord, "SET temp_directory = '" + mem_spill_dir.Path("coord_spill") + "'");
		for (idx_t f = 0; f < 4; f++) {
			Run(mem_coord,
			    StringUtil::Format(
			        "COPY (SELECT (range + %llu * 100)::BIGINT AS i, 'x'::VARCHAR AS s FROM range(100)) TO '%s'", f,
			        mem_dir.Path(StringUtil::Format("m_%llu.parquet", f))));
		}
		Run(mem_coord, "CREATE VIEW mv AS FROM '" + mem_dir.Path("m_*.parquet") + "'");

		// Precompute 500-row ~2.5 MiB wire chunks (compressed=false) in a separate DuckDB instance (so mem_cluster's
		// BufferManager stays clean) for both possible column orders (BIGINT,VARCHAR) / (VARCHAR,BIGINT).
		DuckDB helper_db(nullptr);
		Connection helper_conn(helper_db);
		auto wide_bv = Run(helper_conn, "SELECT r::BIGINT, repeat('a', 5000) FROM range(500) t(r)")->Fetch();
		const auto enc_bv = ChunkCodec::Encode(0, *wide_bv, /*compressed=*/false, Allocator::DefaultAllocator());
		const string wide_chunk_bv(const_char_ptr_cast(enc_bv[0]->GetData()), enc_bv[0]->GetPosition());
		auto wide_vb = Run(helper_conn, "SELECT repeat('a', 5000), r::BIGINT FROM range(500) t(r)")->Fetch();
		const auto enc_vb = ChunkCodec::Encode(0, *wide_vb, /*compressed=*/false, Allocator::DefaultAllocator());
		const string wide_chunk_vb(const_char_ptr_cast(enc_vb[0]->GetData()), enc_vb[0]->GetPosition());
		REQUIRE(wide_chunk_bv.size() >= 2ULL * 1024ULL * 1024ULL);

		TcpListener mem_fake_worker(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const string mem_fake_ep = mem_fake_worker.BoundEndpoint().ToString();
		std::mutex mem_handler_lock;
		std::function<void(TcpStream &, const StartQueryMessage &, uint64_t, uint64_t)> mem_on_run;
		std::atomic<bool> mem_stop {false};
		string lower_mem_error;

		auto mem_fut = std::async(std::launch::async, [&]() {
			while (!mem_stop) {
				unique_ptr<TcpStream> stream;
				try {
					stream = mem_fake_worker.Accept();
				} catch (const std::exception &) {
					break;
				}
				if (!stream || mem_stop) {
					break;
				}
				Frame first;
				while (!mem_stop) {
					try {
						if (!stream->ReadFrame(Allocator::DefaultAllocator(), first, Link::DEFAULT_TIMEOUT_MS)) {
							break;
						}
					} catch (const std::exception &) {
						break;
					}
					const auto type = static_cast<MessageType>(first.type);
					const uint64_t sid = first.stream_id;
					if (type == MessageType::HELLO) {
						HelloReply reply;
						reply.build_id = LocalBuildId();
						WriteMessage(*stream, MessageType::HELLO_REPLY, reply, sid);
					} else if (type == MessageType::START_QUERY) {
						auto start = DecodeMessage<StartQueryMessage>(first.payload);
						stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
						                   Link::DEFAULT_TIMEOUT_MS, sid);
						Frame run_frame;
						bool got_run = false;
						uint64_t join_sid = 0;
						while (stream->ReadFrame(Allocator::DefaultAllocator(), run_frame, Link::DEFAULT_TIMEOUT_MS)) {
							const auto rtype = static_cast<MessageType>(run_frame.type);
							if (rtype == MessageType::HELLO) {
								HelloReply reply;
								reply.build_id = LocalBuildId();
								WriteMessage(*stream, MessageType::HELLO_REPLY, reply, run_frame.stream_id);
								continue;
							}
							if (rtype == MessageType::JOIN_QUERY) {
								const auto join = DecodeMessage<JoinQueryMessage>(run_frame.payload);
								if (join.query_id == start.query_id) {
									join_sid = run_frame.stream_id;
								}
								continue;
							}
							if (run_frame.stream_id == sid && rtype == MessageType::RUN_QUERY) {
								got_run = true;
								break;
							}
						}
						if (!got_run) {
							break;
						}
						std::function<void(TcpStream &, const StartQueryMessage &, uint64_t, uint64_t)> fn;
						{
							std::lock_guard<std::mutex> guard(mem_handler_lock);
							fn = mem_on_run;
						}
						try {
							if (fn) {
								fn(*stream, start, sid, join_sid);
							}
							Frame drain;
							while (stream->ReadFrame(Allocator::DefaultAllocator(), drain, Link::DEFAULT_TIMEOUT_MS)) {
								const auto dtype = static_cast<MessageType>(drain.type);
								if (dtype == MessageType::HELLO) {
									HelloReply reply;
									reply.build_id = LocalBuildId();
									WriteMessage(*stream, MessageType::HELLO_REPLY, reply, drain.stream_id);
									continue;
								}
								if (drain.stream_id == sid && dtype == MessageType::STOP_QUERY) {
									stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
									                   Link::DEFAULT_TIMEOUT_MS, sid);
									break;
								}
							}
						} catch (const std::exception &) {
						}
						break;
					} else if (type == MessageType::HEARTBEAT) {
						continue;
					} else {
						break;
					}
				}
			}
		});
		struct MemServerGuard {
			std::atomic<bool> &stop;
			TcpListener &listener;
			std::future<void> &fut;
			~MemServerGuard() {
				stop = true;
				listener.Stop();
				if (fut.valid()) {
					fut.get();
				}
			}
		} mem_guard {mem_stop, mem_fake_worker, mem_fut};

		Run(mem_coord, "CALL duckskein_add_worker('test', '" + mem_fake_ep + "')");

		// Two independent subqueries run concurrently: subquery A (row halo with rows_preceding = 6000) and subquery B
		// (range halo on ORDER BY i DESC). Sending subquery B's WINDOW_HALO_INFO right after subquery A's frames on
		// the same TCP link guarantees FIFO completion before lowering memory_limit below accumulated_bytes.
		Run(mem_coord, "SET memory_limit = '96MB'");
		const string info_sql =
		    "SELECT "
		    "(SELECT count(l) FROM (SELECT i, s, lag(s, 6000) OVER (ORDER BY i ASC) AS l FROM mv)), "
		    "(SELECT count(r) FROM (SELECT i, s, sum(i) OVER (ORDER BY i DESC RANGE BETWEEN 5 PRECEDING AND 5 "
		    "FOLLOWING) AS r FROM mv))";
		{
			std::lock_guard<std::mutex> guard(mem_handler_lock);
			mem_on_run = [&](TcpStream &s, const StartQueryMessage &m, uint64_t sid, uint64_t existing_join_sid) {
				uint32_t row_halo_id = 0;
				uint32_t range_halo_id = 0;
				vector<uint32_t> range_ids;
				string row_wide_chunk = wide_chunk_bv;
				for (const auto &e : m.exchanges) {
					if (e.kind == ExchangeKind::RANGE) {
						range_ids.push_back(e.id);
					} else if (e.window_halo.enabled && !e.window_halo.has_range_halo) {
						row_halo_id = e.id;
						if (!e.window_halo.input_types.empty() &&
						    e.window_halo.input_types[0] == LogicalType::VARCHAR) {
							row_wide_chunk = wide_chunk_vb;
						}
					} else if (e.window_halo.enabled && e.window_halo.has_range_halo) {
						range_halo_id = e.id;
					}
				}
				const uint64_t peer_sid = wait_mux_join(s, m.query_id, existing_join_sid);
				REQUIRE(peer_sid != 0);
				for (const auto rid : range_ids) {
					MemoryStream end_payload;
					end_payload.Write<uint32_t>(rid);
					s.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_END), end_payload.GetData(),
					             end_payload.GetPosition(), Link::DEFAULT_TIMEOUT_MS, peer_sid);
					WriteMessage(s, MessageType::RANGE_SAMPLE, RangeSampleMessage {rid, 0, {}}, sid);
				}
				// Stream 10 frames (~25 MiB, 5000 rows <= 6000) spanning multiple spillable ColumnDataSegments.
				for (idx_t f = 0; f < 10; f++) {
					WindowHaloInfoData frame;
					frame.tail_chunks = {row_wide_chunk};
					WriteMessage(s, MessageType::WINDOW_HALO_INFO,
					             WindowHaloInfoMessage {row_halo_id, std::move(frame), /*has_more=*/true}, sid);
				}
				// Trigger Coordinator reply on range halo (FIFO barrier proving all 10 frames were processed).
				WindowHaloInfoData range_info;
				range_info.row_count = 100;
				range_info.has_non_null = true;
				range_info.first_sort_key = string(1, '\x00');
				range_info.last_sort_key = string(1, '\xff');
				WriteMessage(s, MessageType::WINDOW_HALO_INFO,
				             WindowHaloInfoMessage {range_halo_id, std::move(range_info), /*has_more=*/false}, sid);
				Frame reply;
				while (s.ReadFrame(Allocator::DefaultAllocator(), reply, Link::DEFAULT_TIMEOUT_MS)) {
					if (static_cast<MessageType>(reply.type) == MessageType::HELLO) {
						HelloReply hreply;
						hreply.build_id = LocalBuildId();
						WriteMessage(s, MessageType::HELLO_REPLY, hreply, reply.stream_id);
						continue;
					}
					if (reply.stream_id == sid &&
					    static_cast<MessageType>(reply.type) == MessageType::WINDOW_HALO_REQUEST) {
						break;
					}
				}
				// Lower Coordinator memory_limit below accumulated_bytes (~25 MiB > 16 MiB) and send final frame.
				Connection lower_conn(mem_cluster.Instance(0));
				auto lower_res = lower_conn.Query("SET memory_limit = '16MB'");
				if (lower_res->HasError()) {
					std::lock_guard<std::mutex> guard(mem_handler_lock);
					lower_mem_error = lower_res->GetError();
				}
				WindowHaloInfoData final_frame;
				final_frame.row_count = 5500;
				final_frame.tail_chunks = {row_wide_chunk};
				WriteMessage(s, MessageType::WINDOW_HALO_INFO,
				             WindowHaloInfoMessage {row_halo_id, std::move(final_frame), /*has_more=*/false}, sid);
				Frame stop_frame;
				while (s.ReadFrame(Allocator::DefaultAllocator(), stop_frame, Link::DEFAULT_TIMEOUT_MS)) {
					if (static_cast<MessageType>(stop_frame.type) == MessageType::HELLO) {
						HelloReply hreply;
						hreply.build_id = LocalBuildId();
						WriteMessage(s, MessageType::HELLO_REPLY, hreply, stop_frame.stream_id);
						continue;
					}
					if (stop_frame.stream_id == sid &&
					    static_cast<MessageType>(stop_frame.type) == MessageType::STOP_QUERY) {
						s.WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
						             Link::DEFAULT_TIMEOUT_MS, sid);
						break;
					}
				}
			};
		}
		REQUIRE_THAT(mem_cluster.FailDistributed(info_sql), Contains("accumulated window halo info exceeds limit"));
		mem_stop = true;
		mem_fake_worker.Stop();
		if (mem_fut.valid()) {
			mem_fut.get();
		}
		REQUIRE(lower_mem_error.empty());
	}
}
