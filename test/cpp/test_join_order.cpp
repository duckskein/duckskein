#include "test_cluster.hpp"

#include <algorithm>
#include <numeric>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;

TEST_CASE("Joins with the same key follow each other (DSK-OPT-026)", "[join_order]") {
	TestTables fixture;
	// All joins return about 60000 rows, so that DuckDB does not care about their order. The two large tables have the
	// key `k` in common. A join by `m` between them would move the rows once more.
	fixture.Create("a", 60000, "i AS k, i AS m, i AS x");
	fixture.Create("b", 60000, "i AS k, i AS y");
	fixture.Create("c", 60000, "i AS k, i AS z");
	fixture.Create("d", 60000, "i AS m, i AS w");
	const string query = "SELECT sum(x + y + z + w) FROM a JOIN d USING (m) JOIN b USING (k) JOIN c USING (k)";
	fixture.Cluster().Compare(query);
	const auto rows = fixture.RowsSent(query);
	// a, b and c once by `k`, the result and d by `m`, and the sums of the Workers
	std::multiset<idx_t> sent(rows.begin(), rows.end());
	REQUIRE(sent.count(60000) == 5);
	REQUIRE(sent.size() == 6);
}

TEST_CASE("Joins of several relations give the results of a local run (DSK-OPT-001)", "[join_order]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	SECTION("rows go through the network") {
	}
	SECTION("rows go through files") {
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path("spool") + "'");
	}
	SECTION("little credit") {
		Run(connection, "SET duckskein_exchange_credit_bytes = 1048576");
	}
	SECTION("the conditions stay above the joins") {
		Run(connection, "SET disabled_optimizers = 'filter_pushdown,projection_pullup'");
	}
	fixture.CompareAll({
	    "SELECT count(*), sum(i), sum(v) FROM fact JOIN dim ON n = dim.k JOIN small ON b = small.k",
	    "SELECT count(*), sum(i) FROM small JOIN fact ON b = small.k JOIN dim ON n = dim.k",
	    "SELECT small.k, count(*), sum(f.i + g.a + v) FROM fact f JOIN fact g ON f.i = g.i JOIN dim ON f.n = dim.k "
	    "JOIN small ON f.b = small.k GROUP BY small.k",
	    "SELECT count(*), max(t.x) FROM fact f JOIN fact g ON f.i = g.i + 1 JOIN dim ON g.n = dim.k "
	    "JOIN small ON category = small.k JOIN (VALUES (0, 'x'), (10, 'y'), (20, 'z')) t(v, x) ON small.v = t.v",
	    // a cycle
	    "SELECT count(*), sum(f.i) FROM fact f JOIN fact g ON f.i = g.i JOIN dim ON f.a = dim.k AND g.b = category",
	    // conditions over two and three relations
	    "SELECT count(*), sum(i) FROM fact, dim, small WHERE n = dim.k AND b = small.k AND i + v > 100",
	    "SELECT count(*), sum(i) FROM fact, dim, small WHERE n = dim.k AND b = small.k AND i + category + v > 100",
	    "SELECT count(*) FROM fact, dim, small WHERE n = dim.k AND b = small.k AND random() >= 0",
	    "SELECT count(*) FROM fact f JOIN dim ON n = dim.k JOIN fact g ON g.i = f.i + category",
	    "SELECT count(*) FROM (FROM fact WHERE i < 2000) f CROSS JOIN small JOIN dim ON f.a + small.k = dim.k",
	    "SELECT count(*) FROM fact JOIN dim ON n = dim.k AND a > category CROSS JOIN small WHERE i < 2000",
	    // outer joins
	    "SELECT count(*), sum(v) FROM fact JOIN dim ON n + 1 = dim.k + 1 LEFT JOIN small ON b = small.k AND i + v > 50",
	    "SELECT count(*), count(name) FROM fact LEFT JOIN dim ON n = dim.k AND dim.k < 50 JOIN small ON b = small.k",
	    "SELECT count(*), count(name) FROM fact LEFT JOIN dim ON n = dim.k AND dim.k < 50 JOIN small ON b = small.k "
	    "WHERE category IS NULL OR category + v > 20",
	    "SELECT count(*), count(v) FROM fact LEFT JOIN dim ON n = dim.k LEFT JOIN small ON category = small.k",
	    "SELECT count(*), sum(t.v) FROM fact LEFT JOIN dim ON n = dim.k "
	    "LEFT JOIN (FROM small UNION ALL SELECT NULL, 999) t ON category IS NOT DISTINCT FROM t.k",
	    "SELECT count(*), count(name) FROM (FROM fact CROSS JOIN small) f "
	    "LEFT JOIN dim ON f.a = dim.k AND f.v = category",
	    "SELECT count(*), count(x.name) FROM fact LEFT JOIN "
	    "(SELECT small.k AS sk, dim.k AS dk, name FROM small CROSS JOIN dim) x ON n = x.dk AND b = x.sk",
	    "SELECT count(*), count(x.name) FROM (SELECT small.k AS sk, dim.k AS dk, name FROM small CROSS JOIN dim) x "
	    "FULL JOIN fact ON n = x.dk AND b = x.sk",
	    // joins that keep or drop rows by their matches
	    "SELECT count(*), sum(f.i) FROM (fact f JOIN small ON f.b = small.k) SEMI JOIN "
	    "(dim SEMI JOIN (SELECT k * 2 AS h FROM small) ON dim.k = h) ON f.n = dim.k",
	    "SELECT count(*) FROM fact JOIN small ON b = small.k WHERE EXISTS (FROM dim WHERE dim.k = n)",
	    "SELECT count(*) FROM fact JOIN small ON b = small.k WHERE NOT EXISTS (FROM dim WHERE dim.k = n AND dim.k < "
	    "50)",
	    // joins at several levels
	    "SELECT t.b, total, v, category FROM (SELECT f.b, sum(f.i + g.a + category) AS total FROM fact f "
	    "JOIN fact g ON f.i = g.i JOIN dim ON f.n = dim.k GROUP BY f.b) t "
	    "JOIN small ON t.b = small.k JOIN dim ON small.v = dim.k",
	    "SELECT i FROM fact JOIN dim ON n = dim.k JOIN small ON b = small.k WHERE i < 50 UNION ALL "
	    "SELECT i FROM fact JOIN dim ON a = dim.k JOIN small ON category = small.k WHERE i < 50",
	    "WITH RECURSIVE r(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM r WHERE x < 3) "
	    "SELECT x, name, v FROM r JOIN dim ON x = dim.k JOIN small ON x = small.k",
	    "WITH RECURSIVE r(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM r WHERE x < 3) "
	    "SELECT i, name, x FROM fact JOIN dim ON a = dim.k LEFT JOIN r ON i = x WHERE i < 100",
	});
}

TEST_CASE("Joins of many relations are planned (DSK-OPT-006)", "[join_order]") {
	QueryFixture fixture;
	// The exact search is only for up to 12 relations or so. After that, DuckDB combines them greedily.
	const idx_t relations = GENERATE(8, 12, 20);
	const string shape = GENERATE("chain", "star", "clique");
	INFO(relations << " relations, " << shape);
	string query = "SELECT count(*), sum(t0.k) FROM dim t0";
	for (idx_t i = 1; i < relations; i++) {
		const auto current = "t" + std::to_string(i);
		query += (i % 3 == 0 ? " JOIN small " : " JOIN dim ") + current + " ON ";
		if (shape == "chain") {
			query += current + ".k = t" + std::to_string(i - 1) + ".k";
		} else if (shape == "star") {
			query += current + ".k = t0.k";
		} else {
			for (idx_t other = 0; other < i; other++) {
				query += (other == 0 ? "" : " AND ") + current + ".k + 0 = t" + std::to_string(other) + ".k + 0";
			}
		}
	}
	fixture.cluster.Compare(query);
}

TEST_CASE("Without several Workers, DuckDB orders the joins as always (DSK-OPT-001)", "[join_order]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	tables.Create("a", 60000, "i AS k, i AS m, i AS x");
	tables.Create("b", 60000, "i AS k, i AS y");
	tables.Create("c", 60000, "i AS k, i AS z");
	tables.Create("d", 60000, "i AS m, i AS w");
	const string query = "EXPLAIN SELECT sum(x + y + z + w) FROM a JOIN d USING (m) JOIN b USING (k) JOIN c USING (k)";

	DuckDB plain(nullptr);
	Connection alone(plain);
	for (const string name : {"a", "b", "c", "d"}) {
		Run(alone, "CREATE VIEW " + name + " AS FROM '" + tables.Directory().Path(name + "_*.parquet") + "'");
	}
	const auto expected = Rows(*Run(alone, query));

	SECTION("off") {
		Run(cluster.Coordinator(), "SET duckskein_execution = 'off'");
	}
	SECTION("one Worker") {
		for (idx_t worker = 1; worker < 3; worker++) {
			Run(cluster.Coordinator(), "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(worker) + "')");
		}
	}
	REQUIRE(Rows(*Run(cluster.Coordinator(), query)) == expected);
}

TEST_CASE("Workers get no copy of a large side if they can divide it (DSK-OPT-004)", "[join_order]") {
	TestTables fixture;
	auto &coordinator = fixture.Cluster().Coordinator();
	fixture.Create("probe", 240000, "i AS k, 'p' || i AS s1, 'q' || i AS s2");
	fixture.Create("build", 90000, "i AS k, 'b' || i AS s1, 'c' || i AS s2");
	fixture.Create("other", 90000, "i AS k, 'o' || i AS s1, 'r' || i AS s2");
	const string columns = "count(*), max(p.s1), max(p.s2), max(b.s1), max(b.s2)";
	const auto limit_memory = [&]() {
		// A copy may take an eighth of it, which is less than the bytes of any of the tables.
		Run(coordinator, "SET memory_limit = '48MB'");
	};
	// The last stage has a row of each Worker, unless the Coordinator does the join.
	const vector<idx_t> only_build_moves {90000, 3};
	const vector<idx_t> all_rows_move {240000, 90000, 3};

	SECTION("Both sides are divided by an equal key") {
		const auto query = "SELECT " + columns + " FROM probe p JOIN build b USING (k)";
		// By the bytes on the network alone, the copies would be better.
		REQUIRE(fixture.RowsSent(query) == only_build_moves);
		limit_memory();
		REQUIRE(fixture.RowsSent(query) == all_rows_move);
		fixture.Cluster().Compare(query);
	}
	// In the other cases, the Coordinator would need the same memory, and would have to join all rows alone.
	SECTION("NOT IN depends on every row of the right side") {
		const string query = "SELECT count(*), max(s1) FROM build WHERE (s1, s2) NOT IN (SELECT (s1, s2) FROM probe)";
		limit_memory();
		REQUIRE(fixture.RowsSent(query) == vector<idx_t> {240000, 3});
		fixture.Cluster().Compare(query);
	}
	SECTION("Ranges have no equal keys") {
		const auto query = "SELECT " + columns + " FROM probe p JOIN build b ON p.k BETWEEN b.k - 1 AND b.k";
		limit_memory();
		REQUIRE(fixture.RowsSent(query) == only_build_moves);
		fixture.Cluster().Compare(query);
	}
	SECTION("The order of several joins") {
		const auto query = "SELECT " + columns +
		                   ", max(o.s1), max(o.s2) FROM probe p JOIN other o USING (k) "
		                   "JOIN build b ON o.k BETWEEN b.k - 1 AND b.k";
		limit_memory();
		REQUIRE(fixture.RowsSent(query) == vector<idx_t> {240000, 90000, 90000, 3});
		fixture.Cluster().Compare(query);
	}
}

TEST_CASE("Join order search prefers co-located Hive-partitioned joins (DSK-OPT-038)", "[join_order]") {
	TestTables fixture;
	auto &coordinator = fixture.Cluster().Coordinator();
	const auto write_hive = [&](const string &name, const string &select_sql, const string &part_col = "k") {
		const auto root = fixture.Directory().Path(name);
		Run(coordinator,
		    "COPY (" + select_sql + ") TO '" + root + "' (FORMAT PARQUET, PARTITION_BY (" + part_col + "))");
		Run(coordinator, "CREATE VIEW " + name + " AS SELECT * FROM read_parquet('" + root +
		                     "/**/*.parquet', hive_partitioning = true)");
	};
	// `ha` and `hb` are Hive-partitioned on `k` (12 balanced partitions, 60000 rows each); `d` is unpartitioned with
	// 45000 rows matching `ha.i < 45000` on `(m, i)`. Extra short VARCHAR columns keep real memory tiny while pushing
	// estimated table bytes above MaxBroadcastBytes under a 32 MB limit so joins must hash-repartition instead of
	// broadcasting `d`. Without InitLeafPlans exposing Hive placements, `(d JOIN ha) JOIN hb` strictly beats
	// `(ha JOIN hb) JOIN d` (shuffling smaller `d` first: 45k vs 60k). With InitLeafPlans, `(ha JOIN hb)` is co-located
	// at 0 shuffle cost and `(ha JOIN hb) JOIN d` wins by > 700k cost units.
	write_hive("ha", "SELECT i, (i % 12)::BIGINT AS k, ((i + 5) % 12)::BIGINT AS m, i AS x, "
	                 "'a' || i AS sa, 'p' AS pa, 'q' AS qa FROM range(60000) r(i)");
	write_hive("hb", "SELECT i, (i % 12)::BIGINT AS k, i AS y, 'b' || i AS sb, 'p' AS pb, 'q' AS qb "
	                 "FROM range(60000) r(i)");
	fixture.Create("d", 45000, "i, ((i + 5) % 12)::BIGINT AS m, i AS w, 'd' || i AS sd, 'p' AS pd, 'q' AS qd");
	Run(coordinator, "SET memory_limit = '38MB'");

	const string query = "SELECT sum(x + y + w), max(sa), max(sb), max(sd), max(pa), max(pb), max(pd), "
	                     "max(qa), max(qb), max(qd) "
	                     "FROM d JOIN ha ON d.m = ha.m AND d.i = ha.i JOIN hb ON ha.k = hb.k AND ha.i = hb.i";
	fixture.Cluster().Compare(query);
	const auto rows = fixture.RowsSent(query);
	// Expected: (ha JOIN hb) has 0 shuffle; then (ha JOIN hb) (60000) and d (45000) are repartitioned on (m, i), + 3.
	std::multiset<idx_t> sent(rows.begin(), rows.end());
	REQUIRE(sent == std::multiset<idx_t> {3, 45000, 60000});

	// A surviving single-table LogicalProjection over a Hive scan (computed column referenced in WHERE) must still
	// expose its projected Hive partition key in InitLeafPlans.
	const string projected_query =
	    "SELECT sum(a.x + y + w), max(sa), max(sb), max(sd), max(pa), max(pb), max(pd), max(qa), max(qb), max(qd) "
	    "FROM d JOIN (SELECT i, k, m, x + 1 AS x, sa, pa, qa FROM ha) a ON d.m = a.m AND d.i = a.i "
	    "JOIN hb ON a.k = hb.k AND a.i = hb.i WHERE a.x >= 0";
	fixture.Cluster().Compare(projected_query);
	const auto proj_rows = fixture.RowsSent(projected_query);
	REQUIRE(std::multiset<idx_t>(proj_rows.begin(), proj_rows.end()) == std::multiset<idx_t> {3, 45000, 60000});

	// Composite non-reorderable relation (FULL OUTER JOIN kept non-simplifiable via COALESCE) must not be falsely
	// credited as Hive-partitioned on `k`: `hc` is Hive-partitioned on `m` with a selective filter (`z < 30000`), so
	// `(j JOIN hc)` first moves `j` (60k) into local `hc` and then 30k into local `hb` (2x 60k + 1x 30k), whereas
	// false Hive credit on `j` would pick `(j JOIN hb)` first (3x 60k, 0x 30k).
	write_hive("hc",
	           "SELECT i, ((i + 5) % 12)::BIGINT AS m, i AS z, 'c' || i AS sc, 'p' AS pc, 'q' AS qc "
	           "FROM range(60000) r(i)",
	           "m");
	const string composite =
	    "SELECT sum(x + y + z), max(sa), max(sb), max(sc), max(pa), max(pb), max(pc), max(qa), max(qb), max(qc) "
	    "FROM (SELECT coalesce(ha.i, d.i) AS i, coalesce(ha.k, 0) AS k, coalesce(ha.m, d.m) AS m, "
	    "coalesce(ha.x, 0) AS x, coalesce(ha.sa, d.sd) AS sa, coalesce(ha.pa, d.pd) AS pa, "
	    "coalesce(ha.qa, d.qd) AS qa FROM ha FULL JOIN d ON ha.m = d.m AND ha.i = d.i) j "
	    "JOIN hb ON j.k = hb.k AND j.i = hb.i "
	    "JOIN hc ON j.m = hc.m AND j.x = hc.z "
	    "WHERE hc.z < 30000";
	fixture.Cluster().Compare(composite);
	const auto comp_rows = fixture.RowsSent(composite);
	// Expected stages: ha(60k), d(45k), hc(30k, filtered), (j JOIN hc)->hb(30k), final(3) — proving `(j JOIN hc)`
	// ran before `hb` instead of falsely crediting composite `j` as Hive-partitioned on `k`.
	std::multiset<idx_t> comp_sent(comp_rows.begin(), comp_rows.end());
	REQUIRE(comp_sent == std::multiset<idx_t> {3, 30000, 30000, 45000, 60000});

	// Composite relation combining a Hive scan with a surviving LogicalProjection (ASOF JOIN) must also NOT be
	// credited as Hive-partitioned on `k`.
	const string asof_composite =
	    "SELECT sum(ha.x + hb.y + hc.z), max(sa), max(sb), max(sc), max(pa), max(pb), max(pc), max(qa), max(qb), "
	    "max(qc) FROM ha ASOF JOIN (SELECT i, m, w + 1 AS w, sd, pd, qd FROM d) d2 ON ha.m = d2.m AND ha.i >= d2.i "
	    "JOIN hb ON ha.k = hb.k AND ha.i = hb.i JOIN hc ON d2.m = hc.m AND ha.x = hc.z WHERE hc.z < 30000";
	fixture.Cluster().Compare(asof_composite);

	// Joining without referencing the Hive partition column `k`, and joining ORDER BY / LIMIT / DISTINCT subqueries
	// over `ha`, preserve exact results and do not falsely credit the subquery as Hive-partitioned.
	fixture.Cluster().Compare("SELECT count(*), sum(x + w) FROM ha JOIN d ON ha.m = d.m AND ha.i = d.i");
	const string ordered_limit =
	    "SELECT sum(s.x + hb.y + hc.z), max(sa), max(sb), max(sc), max(pa), max(pb), max(pc), max(qa), max(qb), "
	    "max(qc) FROM (SELECT i, k, m, x, sa, pa, qa FROM ha ORDER BY i LIMIT 50000) s "
	    "JOIN hb ON s.k = hb.k AND s.i = hb.i JOIN hc ON s.m = hc.m AND s.x = hc.z WHERE hc.z < 30000";
	fixture.Cluster().Compare(ordered_limit);
	const auto ord_rows = fixture.RowsSent(ordered_limit);
	// `s` is not Hive-partitioned after ORDER BY + LIMIT, so `(s JOIN hc)` runs before `hb` (30k, not 50k).
	REQUIRE(std::count(ord_rows.begin(), ord_rows.end(), idx_t(30000)) >= 1);
	REQUIRE(std::count(ord_rows.begin(), ord_rows.end(), idx_t(50000)) <= 1);
	fixture.Cluster().Compare(
	    "SELECT count(*), sum(s.x + hb.y) FROM (SELECT DISTINCT i, k, x FROM ha) s JOIN hb USING (k, i)");

	// Single-output-side composite joins: LogicalAnyJoin(SEMI) and opaque RHS SEMI joins emit only `ha`'s TableIndex,
	// yet must not falsely credit the composite relation as Hive-partitioned on `k`. Conversely, an outer SEMI join
	// or LogicalAnyJoin above an inner multi-way Hive join must NOT strip Hive co-location from the inner join.
	const string any_semi =
	    "SELECT sum(ha.x + hb.y + hc.z), max(sa), max(sb), max(sc), max(pa), max(pb), max(pc), max(qa), max(qb), "
	    "max(qc) FROM (ha SEMI JOIN (SELECT * FROM d WHERE d.i < 20) d2 ON ha.m + d2.m >= 0 OR ha.i = d2.i) "
	    "JOIN hb ON ha.k = hb.k AND ha.i = hb.i JOIN hc ON ha.m = hc.m AND ha.x = hc.z WHERE hc.z < 30000";
	fixture.Cluster().Compare(any_semi);
	const auto any_semi_rows = fixture.RowsSent(any_semi);
	REQUIRE(std::count(any_semi_rows.begin(), any_semi_rows.end(), idx_t(30000)) >= 2);
	REQUIRE(std::count(any_semi_rows.begin(), any_semi_rows.end(), idx_t(60000)) <= 1);

	const string rhs_semi =
	    "SELECT sum(coalesce(s.x, 0) + hc.z), max(s.sa), max(hc.sc) FROM hc "
	    "LEFT JOIN (SELECT ha.i, ha.k, ha.m, ha.x, ha.sa FROM ha SEMI JOIN d ON ha.m = d.m AND ha.i = d.i) s "
	    "ON hc.m = s.m AND hc.z = s.x "
	    "LEFT JOIN hb ON s.k = hb.k AND s.i = hb.i WHERE hc.z < 30000";
	fixture.Cluster().Compare(rhs_semi);

	// Outer SEMI join above an inner 3-way Hive join keeps `(ha JOIN hb)` co-located at 0 shuffle (proving
	// semi_join_partners does not poison inner child-optimizer joins across a GROUP BY boundary).
	const string inner_under_semi =
	    "SELECT sum(sub.s), max(sub.sa), max(sub.sb), max(sub.sd), max(sub.pa), max(sub.pb), max(sub.pd), "
	    "max(sub.qa), max(sub.qb), max(sub.qd) FROM ("
	    "SELECT ha.k, sum(ha.x + hb.y + d.w) AS s, max(sa) AS sa, max(sb) AS sb, max(sd) AS sd, "
	    "max(pa) AS pa, max(pb) AS pb, max(pd) AS pd, max(qa) AS qa, max(qb) AS qb, max(qd) AS qd "
	    "FROM d JOIN ha ON d.m = ha.m AND d.i = ha.i JOIN hb ON ha.k = hb.k AND ha.i = hb.i GROUP BY ha.k"
	    ") sub SEMI JOIN (SELECT DISTINCT k FROM hb) d2 ON sub.k = d2.k";
	fixture.Cluster().Compare(inner_under_semi);
	const auto semi_inner_rows = fixture.RowsSent(inner_under_semi);
	// Inner `(ha JOIN hb)` has 0 shuffle (sent once as 60000 into `d`); if poisoned by the outer SEMI join,
	// `(d JOIN ha) JOIN hb` would shuffle `ha` (60000) and `(d JOIN ha)` (45000) separately (2x 45000).
	REQUIRE(std::count(semi_inner_rows.begin(), semi_inner_rows.end(), idx_t(60000)) == 1);
	REQUIRE(std::count(semi_inner_rows.begin(), semi_inner_rows.end(), idx_t(45000)) == 1);

	// Reorderable SEMI join between two Hive-partitioned tables stays co-located at 0 shuffle ahead of `d`
	// (only `{3, 60000}` sent when `(ha SEMI hb)` is broadcast into `d`), failing if LOGICAL_COMPARISON_JOIN(SEMI)
	// unconditionally erased Hive partition keys (which picks `(ha JOIN d) SEMI hb` with `{3, 45000, 45000, 60000}`).
	const string reorderable_semi =
	    "SELECT sum(x + w), max(sa), max(sd), max(pa), max(pd), max(qa), max(qd) "
	    "FROM (ha SEMI JOIN hb ON ha.k = hb.k AND ha.i = hb.i) JOIN d ON ha.m = d.m AND ha.i = d.i";
	fixture.Cluster().Compare(reorderable_semi);
	const auto reord_semi_rows = fixture.RowsSent(reorderable_semi);
	REQUIRE(std::multiset<idx_t>(reord_semi_rows.begin(), reord_semi_rows.end()) == std::multiset<idx_t> {3, 60000});
}
