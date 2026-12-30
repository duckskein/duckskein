#include "test_cluster.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <algorithm>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

idx_t CountSubstring(const string &haystack, const string &needle) {
	idx_t count = 0;
	size_t pos = 0;
	while ((pos = haystack.find(needle, pos)) != string::npos) {
		count++;
		pos += needle.size();
	}
	return count;
}

string ExplainJson(TestCluster &cluster, const string &sql) {
	return Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + sql))[0];
}

idx_t CountRepartitions(TestCluster &cluster, const string &sql, string *plan_out = nullptr) {
	const auto plan = ExplainJson(cluster, sql);
	if (plan_out) {
		*plan_out = plan;
	}
	return CountSubstring(plan, "\"REPARTITION\"");
}

} // namespace

TEST_CASE("Multi-key joins narrow hash keys to eliminate redundant shuffles (DSK-OPT-026)", "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	fixture.Create("a", 6000, "i % 1000 AS k1, i % 100 AS k2, i % 50 AS k3, i AS x, 'a' || i AS s");
	fixture.Create("b", 6000, "i % 1000 AS k1, i % 100 AS k2, i % 50 AS k3, i * 2 AS y, 'b' || i AS s");
	fixture.Create("c", 6000, "i % 1000 AS k1, i % 100 AS k2, i * 3 AS z");
	fixture.Create("d", 6000, "i % 1000 AS k1, i * 5 AS w");

	SECTION("3-way multi-key join eliminates intermediate reshuffle") {
		const string query = "SELECT count(*), sum(a.x + b.y + c.z) FROM a "
		                     "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                     "JOIN c ON a.k1 = c.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// Only a, b, and c are repartitioned on k1; (a JOIN b) is not reshuffled.
		REQUIRE(reparts == 3);

		// Forced order: (a LEFT JOIN b ON k1, k2) runs before JOIN c ON k1, so top-down narrowing must act on (a LEFT
		// JOIN b).
		const string left_first = "SELECT count(*), sum(a.x + coalesce(b.y, 0) + c.z) FROM a "
		                          "LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                          "JOIN c ON a.k1 = c.k1";
		cluster.Compare(left_first);
		const auto left_reparts = CountRepartitions(cluster, left_first, &plan);
		INFO(plan);
		REQUIRE(left_reparts == 3);
	}

	SECTION("4-way narrowing chain propagates narrowest key all the way down (bushy and left-deep)") {
		const string inner_query = "SELECT count(*), sum(a.x + b.y + c.z + d.w) FROM a "
		                           "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3 "
		                           "JOIN c ON a.k1 = c.k1 AND a.k2 = c.k2 "
		                           "JOIN d ON a.k1 = d.k1";
		cluster.Compare(inner_query);
		string plan;
		const auto inner_reparts = CountRepartitions(cluster, inner_query, &plan);
		INFO(plan);
		// Only a, b, c, and d are repartitioned on k1; zero intermediate reshuffles.
		REQUIRE(inner_reparts == 4);

		const string left_chain = "SELECT count(*), sum(a.x + coalesce(b.y, 0) + coalesce(c.z, 0) + coalesce(d.w, 0)) "
		                          "FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3 "
		                          "LEFT JOIN c ON a.k1 = c.k1 AND a.k2 = c.k2 "
		                          "LEFT JOIN d ON a.k1 = d.k1";
		cluster.Compare(left_chain);
		const auto left_reparts = CountRepartitions(cluster, left_chain, &plan);
		INFO(plan);
		REQUIRE(left_reparts == 4);
	}

	SECTION("3-way multi-key join referencing right-side key in downstream join") {
		const string query = "SELECT count(*), sum(a.x + b.y + c.z) FROM a "
		                     "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                     "JOIN c ON b.k1 = c.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 3);
	}
}

TEST_CASE("Multi-key join feeding GROUP BY and WINDOW eliminates extra shuffle (DSK-OPT-026)",
          "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	fixture.Create("a", 6000, "i % 500 AS k1, i % 100 AS k2, i AS x, 'a' || (i % 40) AS s");
	fixture.Create("b", 6000, "i % 500 AS k1, i % 100 AS k2, i * 2 AS y, 'b' || (i % 40) AS s");

	SECTION("2-stage-splittable GROUP BY runs directly on join stage") {
		const string query = "SELECT a.k1, count(*), sum(a.x + b.y) FROM a "
		                     "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("Non-splittable aggregates run directly on join stage with zero extra shuffle") {
		for (const string &agg : {
		         "list(a.x + b.y ORDER BY a.x, b.y)",
		         "string_agg(a.s || b.s, ',' ORDER BY a.x, b.y)",
		         "median(a.x + b.y)",
		     }) {
			const string query = "SELECT a.k1, " + agg + " FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
			cluster.Compare(query);
			string plan;
			const auto reparts = CountRepartitions(cluster, query, &plan);
			INFO(query << "\n" << plan);
			REQUIRE(reparts == 2);
		}
	}

	SECTION("GROUP BY on right-side key of INNER JOIN eliminates extra shuffle") {
		const string query = "SELECT b.k1, list(a.x + b.y ORDER BY a.x, b.y) FROM a "
		                     "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY b.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("GROUP BY on mixed left/right keys of INNER JOIN eliminates extra shuffle") {
		const string query = "SELECT a.k1, b.k2, list(a.x + b.y ORDER BY a.x, b.y) FROM a "
		                     "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1, b.k2";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("WINDOW PARTITION BY runs directly on join stage with zero extra shuffle") {
		const string query = "SELECT a.k1, a.x, b.y, row_number() OVER (PARTITION BY a.k1 ORDER BY a.x, b.y) AS rn "
		                     "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("Stacked WINDOW PARTITION BY (k1, k2) under GROUP BY k1 eliminates both extra shuffles") {
		const string query = "SELECT k1, sum(rn) FROM ("
		                     "SELECT a.k1, a.k2, row_number() OVER (PARTITION BY a.k1, a.k2 ORDER BY a.x, b.y) AS rn "
		                     "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2"
		                     ") t GROUP BY k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("Standalone multi-key join keeps all join keys while materialized CTE propagates downstream narrowing") {
		// Without any downstream consumer needing a subset, a standalone multi-key join keeps both (k1, k2): even when
		// k1 is constant across all rows, hashing on (k1, k2) spreads rows evenly across all 3 Workers.
		fixture.Create("skew_a", 6000, "0::BIGINT AS k1, i % 100 AS k2, i AS x");
		fixture.Create("skew_b", 6000, "0::BIGINT AS k1, i % 100 AS k2, i * 2 AS y");
		const string standalone = "SELECT count(*), sum(skew_a.x + skew_b.y) FROM skew_a JOIN skew_b ON skew_a.k1 = "
		                          "skew_b.k1 AND skew_a.k2 = skew_b.k2";
		cluster.Compare(standalone);
		const auto analyzed = GetText(cluster.Coordinator(), "EXPLAIN ANALYZE " + standalone);
		INFO(analyzed);
		REQUIRE(analyzed.find("6000 to one") == string::npos);

		// Global CTE demand propagation passes GROUP BY k1 down into the materialized CTE body, eliminating the extra
		// shuffle for both full_group and narrow_group (2 repartitions each).
		const string full_group = "WITH j AS MATERIALIZED (SELECT a.k1, a.k2, a.x + b.y AS v FROM a "
		                          "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2) "
		                          "SELECT k1, k2, list(v ORDER BY v) FROM j GROUP BY k1, k2";
		const string narrow_group = "WITH j AS MATERIALIZED (SELECT a.k1, a.k2, a.x + b.y AS v FROM a "
		                            "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2) "
		                            "SELECT k1, list(v ORDER BY v) FROM j GROUP BY k1";
		cluster.Compare(full_group);
		cluster.Compare(narrow_group);
		REQUIRE(CountRepartitions(cluster, full_group) == 2);
		REQUIRE(CountRepartitions(cluster, narrow_group) == 2);
	}
}

TEST_CASE(
    "Preferred partitioning hints propagate through PROJECTION, FILTER, SECURE_VIEW, UNION ALL, and broadcast join",
    "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	auto &coordinator = cluster.Coordinator();
	fixture.Create("a", 6000, "i % 500 AS k1, i % 100 AS k2, i % 5 AS sk, i AS x");
	fixture.Create("b", 6000, "i % 500 AS k1, i % 100 AS k2, i * 2 AS y");
	fixture.Create("c", 6000, "i % 500 AS k1, i % 100 AS k2, i * 3 AS x");
	fixture.Create("d", 6000, "i % 500 AS k1, i % 100 AS k2, i * 4 AS y");
	fixture.Create("tiny", 5, "i AS sk, i * 10 AS bonus", /*files=*/1);

	SECTION("Through column-reordering PROJECTION and FILTER") {
		Run(coordinator, "SET disabled_optimizers = 'projection_pullup,filter_pushdown'");
		const string query = "SELECT p.key_one, list(p.val ORDER BY p.val) FROM ("
		                     "SELECT a.x + b.y AS val, a.k2 AS key_two, a.k1 AS key_one "
		                     "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 WHERE a.x + b.y >= 0"
		                     ") p GROUP BY p.key_one";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("Through SECURE_VIEW") {
		Run(coordinator, "CREATE SECURE VIEW v_joined AS SELECT a.k1, a.k2, a.x + b.y AS val "
		                 "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2");
		const string query = "SELECT k1, list(val ORDER BY val) FROM v_joined GROUP BY k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(plan.find("\"SECURE_VIEW\"") != string::npos);
		// Join repartitions happen inside the SECURE_VIEW; zero reshuffle occurs above it for GROUP BY k1.
		REQUIRE(reparts == 0);
		// Only the final 500-row gather stage is visible outside the SECURE_VIEW (no 72000-row reshuffle stage).
		REQUIRE(fixture.RowsSent(query) == vector<idx_t> {500});

		// Use 1-to-1 keyed tables for multi-way and bushy SECURE_VIEW joins so intermediate cardinalities stay small.
		fixture.Create("sa", 6000, "i AS k1, i % 100 AS k2, i AS x");
		fixture.Create("sb", 6000, "i AS k1, i % 100 AS k2, i * 2 AS y");
		fixture.Create("sc", 6000, "i AS k1, i % 100 AS k2, i * 3 AS z");
		fixture.Create("sd", 6000, "i AS k1, i % 100 AS k2, i * 4 AS w");

		// Multi-key join inside a SECURE_VIEW joined against a 3rd table on k1: hint propagates through SECURE_VIEW
		// (PlaceRowWise + JoinOrder ReadStatement), so only `sc` repartitions outside the view.
		Run(coordinator, "CREATE SECURE VIEW v_sec_ab AS SELECT sa.k1, sa.k2, sa.x + sb.y AS val "
		                 "FROM sa JOIN sb ON sa.k1 = sb.k1 AND sa.k2 = sb.k2");
		const string join_c = "SELECT count(*), sum(v.val + sc.z) FROM v_sec_ab v JOIN sc ON v.k1 = sc.k1";
		cluster.Compare(join_c);
		const auto join_c_reparts = CountRepartitions(cluster, join_c, &plan);
		INFO(plan);
		REQUIRE(plan.find("\"SECURE_VIEW\"") != string::npos);
		REQUIRE(join_c_reparts == 1);
		const auto join_c_rows = fixture.RowsSent(join_c);
		std::multiset<idx_t> join_c_sent(join_c_rows.begin(), join_c_rows.end());
		// Only `sc` (6000 rows) + 3 worker partial-aggregate rows move outside the view (not a 2nd 6000-row reshuffle).
		REQUIRE(join_c_sent.count(6000) == 1);
		REQUIRE(join_c_sent.size() == 2);

		// Bushy multi-key join with a single-key SECURE_VIEW on the right and on the left: InferNarrowKeys walks
		// through PhysicalSecureView so `(sb JOIN sd ON k1, k2)` narrows to k1 and neither side reshuffles.
		Run(coordinator, "CREATE SECURE VIEW v_sec_k1 AS SELECT sa.k1, sa.k2, sa.x + sc.z AS val "
		                 "FROM sa JOIN sc ON sa.k1 = sc.k1");
		const string bushy_right = "SELECT count(*), sum(bd.val + coalesce(v.val, 0)) FROM ("
		                           "SELECT sb.k1, sb.k2, sb.y + sd.w AS val "
		                           "FROM sb JOIN sd ON sb.k1 = sd.k1 AND sb.k2 = sd.k2"
		                           ") bd LEFT JOIN v_sec_k1 v ON bd.k1 = v.k1 AND bd.k2 = v.k2";
		cluster.Compare(bushy_right);
		const auto bushy_right_reparts = CountRepartitions(cluster, bushy_right, &plan);
		INFO(plan);
		REQUIRE(plan.find("\"SECURE_VIEW\"") != string::npos);
		REQUIRE(bushy_right_reparts == 2);

		const string bushy_left = "SELECT count(*), sum(v.val + coalesce(bd.val, 0)) FROM v_sec_k1 v LEFT JOIN ("
		                          "SELECT sb.k1, sb.k2, sb.y + sd.w AS val "
		                          "FROM sb JOIN sd ON sb.k1 = sd.k1 AND sb.k2 = sd.k2"
		                          ") bd ON v.k1 = bd.k1 AND v.k2 = bd.k2";
		cluster.Compare(bushy_left);
		const auto bushy_left_reparts = CountRepartitions(cluster, bushy_left, &plan);
		INFO(plan);
		REQUIRE(plan.find("\"SECURE_VIEW\"") != string::npos);
		REQUIRE(bushy_left_reparts == 2);
	}

	SECTION("Through UNION ALL above two multi-key joins") {
		const string query = "SELECT u.k1, list(u.val ORDER BY u.val) FROM ("
		                     "SELECT a.k1, a.x + b.y AS val FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                     "UNION ALL "
		                     "SELECT c.k1, c.x + d.y AS val FROM c JOIN d ON c.k2 = d.k2 AND c.k1 = d.k1"
		                     ") u GROUP BY u.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// 2 repartitions per join branch = 4 total; zero extra shuffle for GROUP BY after UNION ALL.
		REQUIRE(reparts == 4);
	}

	SECTION("Through UNION ALL aligning reversed multi-key column order") {
		const string query = "SELECT u.k1, u.k2, list(u.val ORDER BY u.val) FROM ("
		                     "SELECT a.k1, a.k2, a.x + b.y AS val FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                     "UNION ALL "
		                     "SELECT c.k1, c.k2, c.x + d.y AS val FROM c JOIN d ON c.k2 = d.k2 AND c.k1 = d.k1"
		                     ") u GROUP BY u.k1, u.k2";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 4);
	}

	SECTION("Through broadcast dimension join above multi-key fact join (right and left broadcast)") {
		const string right_bcast = "SELECT a.k1, list(a.x + b.y + tiny.bonus ORDER BY a.x, b.y) "
		                           "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                           "JOIN tiny ON a.sk = tiny.sk "
		                           "GROUP BY a.k1";
		cluster.Compare(right_bcast);
		string plan;
		const auto reparts = CountRepartitions(cluster, right_bcast, &plan);
		INFO(plan);
		// Only a and b are repartitioned on k1; tiny is replicated/broadcast; zero shuffle for GROUP BY.
		REQUIRE(reparts == 2);

		// Disable join_order so `tiny` stays on the left side of a RIGHT JOIN (left-side broadcast passthrough).
		Run(coordinator, "SET disabled_optimizers = 'join_order'");
		const string left_bcast = "SELECT j.k1, list(j.val + coalesce(tiny.bonus, 0) ORDER BY j.val) "
		                          "FROM tiny RIGHT JOIN ("
		                          "SELECT a.k1, a.sk, a.x + b.y AS val FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2"
		                          ") j ON tiny.sk = j.sk GROUP BY j.k1";
		cluster.Compare(left_bcast);
		const auto left_reparts = CountRepartitions(cluster, left_bcast, &plan);
		INFO(plan);
		REQUIRE(left_reparts == 2);
	}

	SECTION("Through CTE consumer and CTE-aligned bushy multi-key join") {
		// Place PhysicalCTE directly below HASH_GROUP_BY (and avoid a filter on `a` so `t` stays equal-sized to `b`
		// and uses hash repartition rather than broadcast).
		const string query = "SELECT sub.k1, list(sub.val ORDER BY sub.val) FROM ("
		                     "WITH t AS MATERIALIZED (SELECT k1, k2, x FROM a) "
		                     "SELECT t.k1, t.x + b.y AS val FROM t JOIN b ON t.k1 = b.k1 AND t.k2 = b.k2"
		                     ") sub GROUP BY sub.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);

		// CTE `t` is already hash-partitioned on k1 (from a JOIN c ON k1). A multi-key join `(b JOIN d ON k1, k2) JOIN
		// t ON (k1, k2)` infers `t`'s narrow k1 partitioning via InferNarrowKeys so neither `(b JOIN d)` nor `t`
		// reshuffles (4 repartitions total: a, c, b, d).
		const string cte_bushy =
		    "WITH t AS MATERIALIZED (SELECT a.k1, a.k2, a.x + c.x AS v FROM a JOIN c ON a.k1 = c.k1) "
		    "SELECT count(*), sum(bd.y + bd.dy + t.v) "
		    "FROM (SELECT b.k1, b.k2, b.y, d.y AS dy FROM b JOIN d ON b.k1 = d.k1 AND b.k2 = d.k2) bd "
		    "JOIN t ON bd.k1 = t.k1 AND bd.k2 = t.k2";
		cluster.Compare(cte_bushy);
		const auto cte_reparts = CountRepartitions(cluster, cte_bushy, &plan);
		INFO(plan);
		REQUIRE(cte_reparts == 4);
	}
}

TEST_CASE("Join types and NULL key semantics remain exact under subset partitioning (DSK-OPT-026)",
          "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	// Include NULLs in k1, NULLs in k2, NULLs in both, and unmatched keys on both sides.
	fixture.Create("a", 6000,
	               "CASE WHEN i % 11 = 0 THEN NULL ELSE i % 300 END AS k1, "
	               "CASE WHEN i % 13 = 0 THEN NULL ELSE i % 60 END AS k2, "
	               "i AS x");
	fixture.Create(
	    "b", 6000,
	    "CASE WHEN i % 17 = 0 THEN NULL ELSE (i % 300) + (CASE WHEN i % 7 = 0 THEN 500 ELSE 0 END) END AS k1, "
	    "CASE WHEN i % 19 = 0 THEN NULL ELSE i % 60 END AS k2, "
	    "i * 2 AS y");

	SECTION("LEFT JOIN + GROUP BY left key preserves NULL groups with zero extra shuffle") {
		const string query = "SELECT a.k1, count(*), count(b.y), sum(coalesce(b.y, 0)) "
		                     "FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 2);
	}

	SECTION("LEFT JOIN + GROUP BY right key still repartitions for exact NULL padding") {
		const string query = "SELECT b.k1, count(*), sum(a.x) "
		                     "FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY b.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// Right side can be NULL-padded on unmatched left rows, so GROUP BY b.k1 must repartition.
		REQUIRE(reparts == 3);
	}

	SECTION("RIGHT JOIN + GROUP BY right key avoids extra shuffle while left key repartitions") {
		const string right_key = "SELECT b.k1, list(coalesce(a.x, -1) ORDER BY coalesce(a.x, -1), b.y) "
		                         "FROM a RIGHT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY b.k1";
		const string left_key = "SELECT a.k1, list(b.y ORDER BY b.y, coalesce(a.x, -1)) "
		                        "FROM a RIGHT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
		cluster.Compare(right_key);
		cluster.Compare(left_key);
		// DuckDB may flip RIGHT JOIN into LEFT JOIN; either way the preserved side needs 2 and the nullable side 3.
		REQUIRE(CountRepartitions(cluster, right_key) == 2);
		REQUIRE(CountRepartitions(cluster, left_key) == 3);
	}

	SECTION("FULL OUTER JOIN + GROUP BY must still repartition and produce exact NULL groups") {
		const string query = "SELECT a.k1, count(*), sum(coalesce(a.x, 0) + coalesce(b.y, 0)) "
		                     "FROM a FULL OUTER JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 3);
	}

	SECTION("Mixed COMPARE_EQUAL (k1) and COMPARE_NOT_DISTINCT_FROM (k2) with GROUP BY k1") {
		const string inner_q = "SELECT a.k1, count(*), sum(a.x + b.y) "
		                       "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 IS NOT DISTINCT FROM b.k2 GROUP BY a.k1";
		const string left_q = "SELECT a.k1, count(*), count(b.y), sum(coalesce(b.y, 0)) "
		                      "FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 IS NOT DISTINCT FROM b.k2 GROUP BY a.k1";
		cluster.Compare(inner_q);
		cluster.Compare(left_q);
		REQUIRE(CountRepartitions(cluster, inner_q) == 2);
		REQUIRE(CountRepartitions(cluster, left_q) == 2);
	}

	SECTION("Mixed COMPARE_NOT_DISTINCT_FROM (k1) and COMPARE_EQUAL (k2) with GROUP BY k1") {
		const string inner_q = "SELECT a.k1, count(*), sum(a.x + b.y) "
		                       "FROM a JOIN b ON a.k1 IS NOT DISTINCT FROM b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
		const string left_q = "SELECT a.k1, count(*), count(b.y), sum(coalesce(b.y, 0)) "
		                      "FROM a LEFT JOIN b ON a.k1 IS NOT DISTINCT FROM b.k1 AND a.k2 = b.k2 GROUP BY a.k1";
		cluster.Compare(inner_q);
		cluster.Compare(left_q);
		REQUIRE(CountRepartitions(cluster, inner_q) == 2);
		REQUIRE(CountRepartitions(cluster, left_q) == 2);

		// Chained LEFT JOIN (=) feeding IS NOT DISTINCT FROM join promotes staying side's NullKeys::ANYWHERE ->
		// TOGETHER without extra shuffle.
		fixture.Create("c", 6000, "CASE WHEN i % 13 = 0 THEN NULL ELSE i % 300 END AS k1, i * 3 AS z");
		const string chained_null_eq = "SELECT a.k1, count(*), sum(coalesce(b.y, 0) + coalesce(c.z, 0)) "
		                               "FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                               "LEFT JOIN c ON a.k1 IS NOT DISTINCT FROM c.k1 GROUP BY a.k1";
		cluster.Compare(chained_null_eq);
		REQUIRE(CountRepartitions(cluster, chained_null_eq) == 3);
	}
}

TEST_CASE("Low-cardinality BOOLEAN guard prevents collapsing multi-key joins onto 2 buckets",
          "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	fixture.Create("a", 6000, "(i % 2 = 0) AS flag, i % 1000 AS id, i AS x");
	fixture.Create("b", 6000, "(i % 2 = 0) AS flag, i % 1000 AS id, i * 2 AS y");

	SECTION("GROUP BY BOOLEAN column does not narrow join onto BOOLEAN key alone") {
		const string query = "SELECT a.flag, list(a.x + b.y ORDER BY a.x, b.y) "
		                     "FROM a JOIN b ON a.flag = b.flag AND a.id = b.id GROUP BY a.flag";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// Join must keep (flag, id), so GROUP BY flag requires its own repartition (3 total, not 2).
		REQUIRE(reparts == 3);
	}

	SECTION("WINDOW PARTITION BY BOOLEAN column does not narrow join onto BOOLEAN key alone") {
		const string query = "SELECT a.flag, a.id, row_number() OVER (PARTITION BY a.flag ORDER BY a.x, b.y) "
		                     "FROM a JOIN b ON a.flag = b.flag AND a.id = b.id";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 3);
	}

	SECTION("GROUP BY (flag, id) still matches full join keys without extra shuffle") {
		const string query = "SELECT a.flag, a.id, list(a.x + b.y ORDER BY a.x, b.y) "
		                     "FROM a JOIN b ON a.flag = b.flag AND a.id = b.id GROUP BY a.flag, a.id";
		cluster.Compare(query);
		REQUIRE(CountRepartitions(cluster, query) == 2);
	}

	SECTION("Downstream BOOLEAN-only join does not narrow multi-key join onto BOOLEAN key alone") {
		fixture.Create("c", 6000, "(i % 2 = 0) AS flag, i * 3 AS z");
		// Reference `b.y` in the second LEFT JOIN condition so DuckDB cannot commute (a LEFT JOIN c) before (a LEFT
		// JOIN b); `(a LEFT JOIN b)` then receives `preferred = {flag}` from the outer join and must reject the
		// BOOLEAN-only strict subset in ChooseJoinKeyIndices.
		const string query = "SELECT count(*), sum(a.x + coalesce(b.y, 0) + coalesce(c.z, 0)) "
		                     "FROM a LEFT JOIN b ON a.flag = b.flag AND a.id = b.id "
		                     "LEFT JOIN c ON a.flag = c.flag AND coalesce(b.y, 0) >= 0";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 4);
	}
}

TEST_CASE("Join order enumerator exploits interesting subset placements and downstream distributions (DSK-OPT-026)",
          "[required_distribution][join_order]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	auto &coordinator = cluster.Coordinator();
	// 4 equal-sized 30000-row tables with 1-to-1 keys so DuckDB's cardinality estimates are symmetric across join
	// orders. Without interesting subset placements on (a JOIN b ON k1, k2), the enumerator treats (a JOIN b) as
	// incompatible with (JOIN c ON k1) and can place (JOIN d ON m) in between, causing an extra 30000-row shuffle.
	fixture.Create("a", 30000, "i AS k1, i AS k2, i AS m, i AS x, 'a' || i AS s");
	fixture.Create("b", 30000, "i AS k1, i AS k2, i AS y, 'b' || i AS s");
	fixture.Create("c", 30000, "i AS k1, i AS z, 'c' || i AS s");
	fixture.Create("d", 30000, "i AS m, i AS w, 'd' || i AS s");
	Run(coordinator, "SET memory_limit = '38MB'");

	SECTION("4-way multi-key join keeps k1-compatible relations adjacent") {
		const string query = "SELECT sum(x + y + z + w), max(a.s), max(b.s), max(c.s), max(d.s) "
		                     "FROM a JOIN d ON a.m = d.m "
		                     "JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 "
		                     "JOIN c ON a.k1 = c.k1";
		cluster.Compare(query);
		const auto rows = fixture.RowsSent(query);
		// a, b, c on k1 (3x 30000), (a JOIN b JOIN c) and d on m (2x 30000), plus final worker sums (3).
		std::multiset<idx_t> sent(rows.begin(), rows.end());
		REQUIRE(sent.count(30000) == 5);
		REQUIRE(sent.size() == 6);
	}

	SECTION("Downstream WINDOW PARTITION BY guides root join order to avoid final shuffle") {
		// (a JOIN d ON m) JOIN b ON (k1, k2) ends partitioned on k1 -> 0 shuffle for WINDOW PARTITION BY a.k1 (4x 30k).
		// (a JOIN b ON k1, k2) JOIN d ON m ends partitioned on m -> extra 30k shuffle for WINDOW (5x 30k).
		const string query = "SELECT count(*), sum(rn) FROM ("
		                     "SELECT row_number() OVER (PARTITION BY a.k1 ORDER BY a.x + b.y + d.w) AS rn, "
		                     "a.s AS sa, b.s AS sb, d.s AS sd "
		                     "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 JOIN d ON a.m = d.m"
		                     ") t";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 4);
		const auto rows = fixture.RowsSent(query);
		std::multiset<idx_t> sent(rows.begin(), rows.end());
		REQUIRE(sent.count(30000) == 4);
	}

	SECTION("Downstream non-splittable GROUP BY guides root join order to avoid final shuffle") {
		const string query = "SELECT a.k1, list(a.x + b.y + d.w ORDER BY a.x), max(a.s), max(b.s), max(d.s) "
		                     "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 JOIN d ON a.m = d.m "
		                     "GROUP BY a.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 4);
	}

	SECTION("Downstream 2-stage GROUP BY tie-breaks equal-cost join orders toward k1") {
		const string query = "SELECT a.k1, sum(a.x + b.y + d.w), max(a.s), max(b.s), max(d.s) "
		                     "FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 JOIN d ON a.m = d.m "
		                     "GROUP BY a.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		REQUIRE(reparts == 4);
	}
}

TEST_CASE("Deferred Hive partition selection prefers downstream-aligned key subsets (DSK-OPT-038)",
          "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	auto &coordinator = cluster.Coordinator();
	const auto write_hive = [&](const string &name, const string &select_sql) {
		const auto root = fixture.Directory().Path(name);
		Run(coordinator, "COPY (" + select_sql + ") TO '" + root + "' (FORMAT PARQUET, PARTITION_BY (k1, k2))");
		Run(coordinator, "CREATE VIEW " + name + " AS SELECT * FROM read_parquet('" + root +
		                     "/**/*.parquet', hive_partitioning = true)");
	};
	// 12 partitions for k1 (balanced across 3 workers) x 2 values for k2 = 24 Hive files.
	write_hive("ha", "SELECT (i % 12)::BIGINT AS k1, (i % 2)::BIGINT AS k2, i AS x FROM range(6000) r(i)");
	write_hive("hb", "SELECT (i % 12)::BIGINT AS k1, (i % 2)::BIGINT AS k2, i * 2 AS y FROM range(6000) r(i)");

	SECTION("Co-located Hive join commits preferred k1 subset so GROUP BY k1 needs zero shuffle") {
		const string query = "SELECT ha.k1, list(ha.x + hb.y ORDER BY ha.x, hb.y) "
		                     "FROM ha JOIN hb ON ha.k1 = hb.k1 AND ha.k2 = hb.k2 GROUP BY ha.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// Zero repartitions: both scans commit on k1 and GROUP BY k1 runs locally on the same stage!
		REQUIRE(reparts == 0);
	}

	SECTION("One-sided Hive join commits preferred k1 subset so GROUP BY k1 needs only 1 shuffle") {
		fixture.Create("unpart", 6000, "(i % 12)::BIGINT AS k1, (i % 2)::BIGINT AS k2, i * 3 AS z");
		const string query = "SELECT ha.k1, list(ha.x + unpart.z ORDER BY ha.x, unpart.z) "
		                     "FROM ha JOIN unpart ON ha.k1 = unpart.k1 AND ha.k2 = unpart.k2 GROUP BY ha.k1";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// Only unpart is repartitioned on k1; ha commits on k1; GROUP BY k1 needs 0 extra shuffle!
		REQUIRE(reparts == 1);
	}

	SECTION("Hive scan under GROUP BY (k1, k2) joined on k1 commits preferred k1 subset") {
		fixture.Create("other", 6000, "(i % 12)::BIGINT AS k1, i * 3 AS z");
		const string query = "SELECT s.k1, s.k2, s.total, count(other.z) FROM ("
		                     "SELECT k1, k2, sum(x) AS total FROM ha GROUP BY k1, k2"
		                     ") s JOIN other ON s.k1 = other.k1 GROUP BY s.k1, s.k2, s.total";
		cluster.Compare(query);
		string plan;
		const auto reparts = CountRepartitions(cluster, query, &plan);
		INFO(plan);
		// ha commits on k1 -> GROUP BY (k1, k2) has 0 shuffle and outputs hash_columns={k1} ->
		// s stays local in JOIN other (only other moves on k1) -> outer GROUP BY has 0 shuffle!
		REQUIRE(reparts == 1);
	}
}

namespace {

struct LocalSumState {
	using STATE_TYPE = OptionalStateType<int64_t>;
	int64_t val;
	bool is_set;
};

struct LocalSumReduce {
	template <class T>
	static T Operation(T left, T right) {
		return left + right;
	}
};

struct LocalSumOp : public EmptyValAggregate<LocalSumReduce, ConstantInit<0>> {
	using EmptyValAggregate<LocalSumReduce, ConstantInit<0>>::UpdateClusteredLocal;

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		if (count != 0) {
			local.is_set = true;
			local.val += static_cast<int64_t>(input) * static_cast<int64_t>(count);
		}
	}
};

void RegisterLocalSumInMemoryCatalog(Connection &connection, const string &func_name) {
	auto fn = AggregateFunction::UnaryAggregate<LocalSumState, int64_t, int64_t, LocalSumOp>(LogicalType::BIGINT,
	                                                                                         LogicalType::BIGINT);
	fn.name = Identifier(func_name);
	REQUIRE(fn.HasGetStateTypeCallback());
	REQUIRE(fn.HasStateCombineCallback());
	CreateAggregateFunctionInfo info(fn);
	info.internal = false;
	info.SetQualifiedName(QualifiedName(Identifier("memory"), Identifier("main"), Identifier(func_name)));
	connection.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*connection.context, Identifier("memory"));
		MetaTransaction::Get(*connection.context)
		    .ModifyDatabase(catalog.GetAttached(), DatabaseModificationType::CREATE_CATALOG_ENTRY);
		catalog.CreateFunction(*connection.context, info);
	});
}

} // namespace

TEST_CASE("User-catalog aggregates fall back cleanly during join-order required-distribution analysis",
          "[required_distribution]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	auto &coordinator = cluster.Coordinator();
	fixture.Create("a", 6000, "i % 100 AS k1, i::BIGINT AS x");
	RegisterLocalSumInMemoryCatalog(coordinator, "my_local_sum");

	const string query = "SELECT k1, my_local_sum(x) FROM a GROUP BY k1 ORDER BY k1";
	Run(coordinator, "SET duckskein_execution = 'off'");
	const auto local_rows = Rows(*Run(coordinator, query));
	Run(coordinator, "SET duckskein_execution = 'on'");
	const auto on_rows = Rows(*Run(coordinator, query));
	REQUIRE(on_rows == local_rows);
	REQUIRE(on_rows.size() == 100);

	// Register a user-catalog aggregate across all cluster instances and verify a multi-key join feeding it still
	// narrows to k1 (treating it as full_repartition = true after CanSplitAggregate catches CatalogException).
	for (idx_t worker = 0; worker < 3; worker++) {
		Connection worker_conn(cluster.Instance(worker));
		RegisterLocalSumInMemoryCatalog(worker_conn, "my_shared_sum");
	}
	fixture.Create("a2", 6000, "i % 100 AS k1, i % 20 AS k2, i::BIGINT AS x");
	fixture.Create("b", 6000, "i % 100 AS k1, i % 20 AS k2, i::BIGINT * 2 AS y");
	const string join_query =
	    "SELECT a2.k1, my_shared_sum(a2.x + b.y) FROM a2 JOIN b ON a2.k1 = b.k1 AND a2.k2 = b.k2 GROUP BY a2.k1 "
	    "ORDER BY a2.k1";
	cluster.Compare(join_query, /*ordered=*/true);
	string plan;
	const auto join_reparts = CountRepartitions(cluster, join_query, &plan);
	INFO(plan);
	REQUIRE(join_reparts == 2);

	// Also verify full fallback to local execution when reading an in-memory Coordinator table.
	Run(coordinator, "CREATE TABLE mem_a AS SELECT i % 25 AS k1, i::BIGINT AS x FROM range(500) r(i)");
	const string mem_query = "SELECT k1, my_local_sum(x) FROM mem_a GROUP BY k1 ORDER BY k1";
	Run(coordinator, "SET duckskein_execution = 'off'");
	const auto mem_local = Rows(*Run(coordinator, mem_query));
	Run(coordinator, "SET duckskein_execution = 'on'");
	const auto mem_on = Rows(*Run(coordinator, mem_query));
	REQUIRE(mem_on == mem_local);
	REQUIRE(mem_on.size() == 25);
}

TEST_CASE("Multi-key 10-way composite-key join enumerates cleanly without blowup (DSK-OPT-026)",
          "[required_distribution][join_order]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	for (idx_t idx = 0; idx < 10; idx++) {
		fixture.Create("t" + std::to_string(idx), 600,
		               StringUtil::Format("i AS k1, i %% 100 AS k2, i %% 50 AS k3, i * %llu AS v, 't%llu_' || i AS s",
		                                  idx + 1, idx));
	}

	const string query = "SELECT count(*), "
	                     "sum(t0.v + t1.v + t2.v + t3.v + t4.v + t5.v + t6.v + t7.v + t8.v + t9.v) "
	                     "FROM t0 "
	                     "JOIN t1 ON t0.k1 = t1.k1 AND t0.k2 = t1.k2 AND t0.k3 = t1.k3 "
	                     "JOIN t2 ON t1.k1 = t2.k1 AND t1.k2 = t2.k2 "
	                     "JOIN t3 ON t2.k1 = t3.k1 AND t2.k3 = t3.k3 "
	                     "JOIN t4 ON t3.k2 = t4.k2 AND t3.k3 = t4.k3 AND t3.k1 = t4.k1 "
	                     "JOIN t5 ON t4.k1 = t5.k1 AND t4.k2 = t5.k2 "
	                     "JOIN t6 ON t5.k1 = t6.k1 AND t5.k3 = t6.k3 "
	                     "JOIN t7 ON t6.k2 = t7.k2 AND t6.k3 = t7.k3 AND t6.k1 = t7.k1 "
	                     "JOIN t8 ON t7.k1 = t8.k1 AND t7.k2 = t8.k2 "
	                     "JOIN t9 ON t8.k1 = t9.k1";
	string plan;
	const auto reparts = CountRepartitions(cluster, query, &plan);
	INFO(plan);
	REQUIRE(reparts == 10);
	cluster.Compare(query);
}
