#include "test_cluster.hpp"

#include "duckdb/common/local_file_system.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/materialized_exchange.hpp"
#include "duckskein/exchange/query_exchanges.hpp"

#include <filesystem>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

// Returns the Coordinator-side prefix of a JSON EXPLAIN plan before the first DUCKSKEIN_EXCHANGE subtree.
string CoordinatorPlanPrefix(const string &plan) {
	const auto pos = plan.find("DUCKSKEIN_EXCHANGE");
	return pos == string::npos ? plan : plan.substr(0, pos);
}

} // namespace

TEST_CASE("Distributed materialized CTEs stay on Workers (DSK-OPT-028, DSK-EXCHANGE-020)", "[cte]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();

	const auto assert_distributed_cte_plan = [&](const string &sql) {
		const auto plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + sql))[0];
		INFO(sql << "\n" << plan);
		REQUIRE(StringUtil::Contains(plan, "MATERIALIZED"));
		REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(plan), "\"CTE\""));
		REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(plan), "CTE_SCAN"));
	};

	const string self_join = "WITH t AS MATERIALIZED (SELECT a, count(*) AS c, sum(i) AS total FROM fact GROUP BY a) "
	                         "SELECT t1.a, t1.c, t2.total FROM t t1 JOIN t t2 ON t1.a = t2.a + 1";
	const string diamond_cte = "WITH a AS MATERIALIZED (SELECT a AS k, i, b FROM fact WHERE i < 6000), "
	                           "b AS MATERIALIZED (SELECT k, sum(i) AS total FROM a GROUP BY k) "
	                           "SELECT b.k, b.total, count(a.i) FROM b JOIN a ON b.k = a.k GROUP BY b.k, b.total";
	const string distinct_agg = "SELECT count(DISTINCT s), count(*), sum(i) FROM fact";
	const string replicated_cte = "WITH s AS MATERIALIZED (SELECT k, v FROM small) "
	                              "SELECT count(*), sum(s.v), (SELECT max(v) FROM s) FROM fact JOIN s ON fact.b = s.k";

	assert_distributed_cte_plan(self_join);
	assert_distributed_cte_plan(diamond_cte);
	assert_distributed_cte_plan(distinct_agg);
	assert_distributed_cte_plan(replicated_cte);

	const auto analyze = Rows(*fixture.cluster.RunDistributed("EXPLAIN ANALYZE " + self_join))[0];
	INFO(analyze);
	REQUIRE(StringUtil::Contains(analyze, "Stage 0"));

	fixture.CompareAll({
	    self_join,
	    // Two independent branches reading the same materialized CTE with different aggregations.
	    "WITH t AS MATERIALIZED (SELECT a, b, i FROM fact WHERE i < 8000) "
	    "SELECT (SELECT sum(i) FROM t WHERE a = 1) AS s1, (SELECT count(*) FROM t WHERE b = 2) AS c2",
	    // Self-join on matching hash key (no extra repartition on matching branch).
	    "WITH t AS MATERIALIZED (SELECT a, sum(i) AS s FROM fact GROUP BY a) "
	    "SELECT t1.a, t1.s + t2.s FROM t t1 JOIN t t2 ON t1.a = t2.a",
	    // Union of two consumers reading the same materialized CTE.
	    "WITH t AS MATERIALIZED (SELECT a, i FROM fact WHERE i < 3000) "
	    "SELECT a, sum(i) FROM t GROUP BY a UNION ALL SELECT a + 100, count(*) FROM t GROUP BY a",
	    // Nested CTEs: b reads a, main query reads both a and b (diamond DAG).
	    diamond_cte,
	    // Deeper diamond DAG: a -> b, a -> c, main joins b and c.
	    "WITH a AS MATERIALIZED (SELECT a AS k, b AS m, i FROM fact WHERE i < 5000), "
	    "b AS MATERIALIZED (SELECT k, sum(i) AS sb FROM a GROUP BY k), "
	    "c AS MATERIALIZED (SELECT k, count(*) AS cc FROM a GROUP BY k) "
	    "SELECT b.k, b.sb, c.cc FROM b JOIN c ON b.k = c.k",
	    // Distinct aggregate alongside other aggregates (DuckDB generates a materialized CTE).
	    distinct_agg,
	    "SELECT a, count(DISTINCT s), count(*), max(i) FROM fact GROUP BY a",
	    // Replicated materialized CTE (from small single-file scan) used by partitioned and single consumers.
	    replicated_cte,
	    // Empty materialized CTE result.
	    "WITH e AS MATERIALIZED (SELECT a, i FROM fact WHERE i < 0) "
	    "SELECT count(*) FROM e e1 JOIN e e2 ON e1.a = e2.a",
	    // Early LIMIT on one consumer branch while the other reads all rows.
	    "WITH t AS MATERIALIZED (SELECT a, i FROM fact) "
	    "SELECT (SELECT count(*) FROM (SELECT * FROM t LIMIT 5)) AS c_lim, (SELECT count(*) FROM t) AS c_all",
	});

	SECTION("With spooled exchanges") {
		const auto spool = fixture.directory.Path("spool");
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + spool + "'");
		fixture.CompareAll({
		    self_join,
		    "WITH a AS MATERIALIZED (SELECT a AS k, i FROM fact WHERE i < 6000), "
		    "b AS MATERIALIZED (SELECT k, sum(i) AS total FROM a GROUP BY k) "
		    "SELECT b.k, b.total, count(a.i) FROM b JOIN a ON b.k = a.k GROUP BY b.k, b.total",
		    "SELECT count(DISTINCT s), count(*) FROM fact",
		});
		REQUIRE(std::filesystem::exists(spool));
		REQUIRE(std::filesystem::is_empty(spool));
	}

	SECTION("Wide self-join under small credit never deadlocks") {
		Run(connection, "SET duckskein_exchange_credit_bytes = 1048576");
		fixture.CompareAll({
		    "WITH w AS MATERIALIZED (SELECT i, a, repeat(s, 200) AS pad FROM fact WHERE i < 2000) "
		    "SELECT count(*), sum(length(w1.pad) + length(w2.pad)) FROM w w1 JOIN w w2 ON w1.i = w2.i",
		});
	}

	SECTION("Coordinator-table CTE, delim join CTE, and recursive CTE fall back cleanly") {
		Run(connection, "CREATE TABLE local_t AS SELECT range AS k, range * 10 AS v FROM range(20)");
		fixture.CompareAll({
		    "WITH lt AS MATERIALIZED (SELECT k, v FROM local_t) "
		    "SELECT count(*), sum(lt.v) FROM fact JOIN lt ON fact.a = lt.k",
		    "WITH RECURSIVE base AS MATERIALIZED (SELECT a AS k FROM fact WHERE i < 10 GROUP BY a), "
		    "r(k, depth) AS ("
		    "  SELECT k, 0 FROM base "
		    "  UNION ALL "
		    "  SELECT r.k + 1, r.depth + 1 FROM r JOIN base ON r.k = base.k WHERE r.depth < 2"
		    ") SELECT * FROM r",
		    // Coordinator stage feeding a distributed MATERIALIZED CTE consumed by both a nested Coordinator-only
		    // stage (POSITIONAL JOIN broadcast to Workers) and the main Coordinator plan (exercises Coordinator-stage
		    // owner promotion in Fragmenter::AddCoordinatorStages).
		    "WITH t AS MATERIALIZED (SELECT fact.i, fact.a FROM fact LEFT JOIN local_t ON fact.a = local_t.k), "
		    "c AS (SELECT g.a FROM (SELECT a, count(*) AS cnt FROM t GROUP BY a) g "
		    "      POSITIONAL JOIN (SELECT k FROM local_t LIMIT 5) ls) "
		    "SELECT (SELECT count(*) FROM fact f JOIN c ON f.a = c.a) AS c1, (SELECT count(*) FROM t) AS c2",
		});

		// With delim_join_as_cte = false, PhysicalDelimJoin::join keeps a CTE_SCAN outside op.children;
		// PlaceCTE must keep that CTE on the Coordinator instead of leaving a dangling CTE_SCAN.
		Run(connection, "SET delim_join_as_cte = false");
		fixture.CompareAll({
		    "WITH t AS MATERIALIZED (SELECT a, i FROM fact WHERE i < 500) "
		    "SELECT count(*) FROM fact f, LATERAL (SELECT sum(t.i) FROM t WHERE t.a = f.a AND t.i < f.i) lat",
		    "WITH t AS MATERIALIZED (SELECT a, i FROM fact WHERE i < 300) "
		    "SELECT count(*) FROM fact f WHERE EXISTS (SELECT 1 FROM t WHERE t.a = f.a AND t.i < f.i)",
		});
		Run(connection, "SET delim_join_as_cte = true");
	}

	SECTION("Coordinator stage feeding multi-consumer MATERIALIZED CTE never deadlocks") {
		TestCluster cluster(3, 1);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		for (idx_t f = 0; f < 3; f++) {
			Run(conn,
			    StringUtil::Format(
			        "COPY (SELECT (i * 3 + %llu)::BIGINT AS i, (i %% 13)::BIGINT AS a FROM range(200000) r(i)) TO '%s'",
			        f, dir.Path(StringUtil::Format("f_%llu.parquet", f))));
		}
		Run(conn, "CREATE VIEW big_fact AS FROM '" + dir.Path("f_*.parquet") + "'");
		// Enough rows for DuckDB to add recursive pipeline dependencies between LHS and RHS of Coordinator joins.
		Run(conn, "CREATE TABLE local_t AS SELECT range AS k FROM range(500000)");
		const string pos_join = "WITH t AS MATERIALIZED ("
		                        "  SELECT big_fact.i "
		                        "  FROM big_fact LEFT JOIN local_t ON big_fact.a = local_t.k"
		                        ") SELECT count(*) FROM "
		                        "(SELECT b1.i FROM big_fact b1 LEFT JOIN t t1 ON b1.i = t1.i) lhs "
		                        "POSITIONAL JOIN "
		                        "(SELECT b2.i FROM big_fact b2 LEFT JOIN t t2 ON b2.i = t2.i) rhs";
		cluster.Compare(pos_join);
		const string union_all = "WITH t AS MATERIALIZED ("
		                         "  SELECT big_fact.i "
		                         "  FROM big_fact LEFT JOIN local_t ON big_fact.a = local_t.k WHERE big_fact.i < 5000"
		                         ") SELECT count(*) FROM (SELECT i FROM t UNION ALL SELECT i FROM t)";
		cluster.Compare(union_all);
	}

	SECTION("Two Coordinator-broadcast join build sides never deadlock under low credit") {
		TestCluster cluster(2, 1);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		Run(conn, "SET duckskein_exchange_credit_bytes = 1048576");
		for (idx_t f = 0; f < 2; f++) {
			Run(conn, StringUtil::Format("COPY (SELECT (i * 2 + %llu)::BIGINT AS k1, (i %% 500000)::BIGINT AS k2, "
			                             "i::BIGINT AS v1, i::BIGINT AS v2 FROM range(1200000) r(i)) TO '%s'",
			                             f, dir.Path(StringUtil::Format("f_%llu.parquet", f))));
		}
		Run(conn, "CREATE VIEW big_fact AS FROM '" + dir.Path("f_*.parquet") + "'");
		// Both Coordinator build sides exceed the 1 MiB credit window and saturate 1 thread on Workers.
		Run(conn, "CREATE TABLE dim1 AS SELECT r::BIGINT AS k1, r::BIGINT AS p1 FROM range(500000) t(r)");
		Run(conn, "CREATE TABLE dim2 AS SELECT r::BIGINT AS k2, r::BIGINT AS p2 FROM range(500000) t(r)");
		const string sql = "SELECT count(*), sum(dim1.p1 + dim2.p2) FROM big_fact "
		                   "LEFT JOIN dim1 ON big_fact.k1 = dim1.k1 "
		                   "LEFT JOIN dim2 ON big_fact.k2 = dim2.k2";
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + sql))[0];
		REQUIRE(StringUtil::Contains(plan, "BROADCAST"));
		cluster.Compare(sql);
		const auto analyze = Rows(*cluster.RunDistributed("EXPLAIN (ANALYZE, FORMAT json) " + sql))[0];
		REQUIRE(StringUtil::Contains(analyze, "DUCKSKEIN_COORDINATOR_STAGE"));
		REQUIRE(StringUtil::Contains(analyze, "0, 1"));
	}

	SECTION("Materialized CTE inside a SECURE VIEW hides its stages in EXPLAIN ANALYZE") {
		Run(connection, "CREATE SECURE VIEW sec_cte AS "
		                "WITH t AS MATERIALIZED (SELECT a, i FROM fact WHERE i < 6000) "
		                "SELECT t1.a, count(*) AS cnt FROM t t1 JOIN t t2 ON t1.a = t2.a GROUP BY t1.a");
		const string sql = "SELECT sum(cnt) FROM sec_cte";
		fixture.cluster.Compare(sql);
		const auto sec_analyze = Rows(*fixture.cluster.RunDistributed("EXPLAIN ANALYZE " + sql))[0];
		INFO(sec_analyze);
		REQUIRE_FALSE(StringUtil::Contains(sec_analyze, "Stage 0"));
	}

	SECTION("NullKeys::ANYWHERE upstream of MATERIALIZED CTE promotes to TOGETHER on GROUP BY") {
		TestTables tables;
		tables.Create("lhs", 6000, "CASE WHEN i % 3 = 0 THEN NULL ELSE i % 50 END AS k, i AS v");
		tables.Create("rhs", 6000, "CASE WHEN i % 4 = 0 THEN NULL ELSE i % 50 END AS k, i * 2 AS w");
		// LEFT JOIN repartitions lhs by k with NullKeys::ANYWHERE; the MATERIALIZED CTE preserves hash_columns = {k},
		// so downstream GROUP BY k and PARTITION BY k must promote upstream NullKeys::ANYWHERE -> TOGETHER.
		tables.Cluster().Compare("WITH j AS MATERIALIZED (SELECT lhs.k, lhs.v, rhs.w FROM lhs LEFT JOIN rhs USING (k)) "
		                         "SELECT (SELECT count(*) FROM (SELECT k, sum(v) FROM j GROUP BY k)) AS groups, "
		                         "(SELECT count(*) FROM j WHERE k IS NULL) AS nulls");
		tables.Cluster().Compare("WITH j AS MATERIALIZED (SELECT lhs.k, lhs.v, rhs.w FROM lhs LEFT JOIN rhs USING (k)) "
		                         "SELECT k, count(*), sum(v) FROM j GROUP BY k UNION ALL "
		                         "SELECT k, count(*), max(w) FROM j GROUP BY k");
	}

	SECTION("Hive-partitioned tables integrate with MATERIALIZED CTEs (DSK-OPT-038)") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		for (idx_t p = 0; p < 8; p++) {
			const auto p_dir_a = dir.Path(StringUtil::Format("ha/p=%llu", p));
			const auto p_dir_b = dir.Path(StringUtil::Format("hb/p=%llu", p));
			std::filesystem::create_directories(p_dir_a);
			std::filesystem::create_directories(p_dir_b);
			Run(conn, StringUtil::Format(
			              "COPY (SELECT (r * 8 + %llu)::BIGINT AS id, (r %% 17)::BIGINT AS v FROM range(600) t(r)) "
			              "TO '%s/data.parquet'",
			              p, p_dir_a));
			Run(conn, StringUtil::Format(
			              "COPY (SELECT (r * 8 + %llu)::BIGINT AS id, (r %% 19)::BIGINT AS w FROM range(600) t(r)) "
			              "TO '%s/data.parquet'",
			              p, p_dir_b));
		}
		Run(conn, "CREATE VIEW ha AS FROM read_parquet('" + dir.Path("ha/*/*.parquet") + "', hive_partitioning=true)");
		Run(conn, "CREATE VIEW hb AS FROM read_parquet('" + dir.Path("hb/*/*.parquet") + "', hive_partitioning=true)");

		// Pre-grouped CTE on Hive partition key `p` co-locates with `hb` with zero network shuffle on the join.
		const string colocated_cte =
		    "WITH c AS MATERIALIZED (SELECT p, sum(v) AS sv FROM ha GROUP BY p) "
		    "SELECT c.p, c.sv, count(hb.w), (SELECT sum(sv) FROM c) FROM c JOIN hb ON c.p = hb.p GROUP BY c.p, c.sv";
		cluster.Compare(colocated_cte);
		const string ungrouped_cte =
		    "WITH c AS MATERIALIZED (SELECT p, id, v FROM ha WHERE v < 10) "
		    "SELECT (SELECT count(*) FROM c JOIN hb ON c.p = hb.p AND c.id = hb.id), (SELECT sum(v) FROM c)";
		cluster.Compare(ungrouped_cte);
	}

	SECTION("Error in CTE body or consumer cleans up cleanly") {
		const string body_err =
		    "WITH bad AS MATERIALIZED (SELECT CASE WHEN i = 7000 THEN error('cte boom') ELSE a END AS a FROM fact) "
		    "SELECT count(*) FROM bad b1 JOIN bad b2 ON b1.a = b2.a";
		REQUIRE_THAT(fixture.cluster.FailDistributed(body_err), Contains("cte boom"));
		const string consumer_err = "WITH ok AS MATERIALIZED (SELECT a, i FROM fact) "
		                            "SELECT (SELECT count(*) FROM ok), (SELECT max(CASE WHEN i = 7000 THEN "
		                            "error('branch boom') ELSE i END) FROM ok)";
		REQUIRE_THAT(fixture.cluster.FailDistributed(consumer_err), Contains("branch boom"));
		REQUIRE(GetText(connection, "SELECT sum(active_queries) FROM duckskein_workers()") == "0");
		fixture.CompareAll({self_join});
	}
}

TEST_CASE("Runtime filters never push into multi-consumer materialized CTEs (DSK-FILTER-007)", "[cte]") {
	TestTables tables;
	tables.Create("big", 30000, "i AS k, i % 1000 AS v");
	tables.Create("sel", 100000, "i AS k, i % 1000 AS v");
	tables.Create("unsel", 30000, "i AS k, i % 10 AS v");

	// Branch 1 joins CTE with a highly selective build side (v + 1 = 4 -> 30 matches).
	// Branch 2 joins the SAME CTE with an unselective table (all 30000 rows match).
	// A runtime filter from Branch 1 must NEVER drop rows from the shared CTE needed by Branch 2.
	const string query =
	    "WITH shared AS MATERIALIZED (SELECT k, v FROM big) "
	    "SELECT "
	    "  (SELECT count(*) FROM shared JOIN (FROM sel WHERE v + 1 = 4) s USING (k)) AS selective_cnt, "
	    "  (SELECT count(*) FROM shared JOIN unsel USING (k)) AS full_cnt";
	tables.Cluster().Compare(query);
	REQUIRE(Rows(*tables.Cluster().RunDistributed(query)) == vector<string> {"30 | 30000"});

	// Diamond CTE where both branches feed a selective join (exercises memoized ReducesRows and delim-get join order).
	const string diamond_filter = "WITH shared AS MATERIALIZED (SELECT k, v FROM big WHERE v < 500) "
	                              "SELECT count(*) FROM (SELECT s1.k FROM shared s1 JOIN shared s2 USING (k)) j "
	                              "JOIN (FROM sel WHERE v + 1 = 4) f USING (k)";
	tables.Cluster().Compare(diamond_filter);
	const string unfiltered_diamond = "WITH shared AS MATERIALIZED (SELECT k, v FROM big) "
	                                  "SELECT count(*) FROM (SELECT s1.k FROM shared s1 JOIN shared s2 USING (k)) j "
	                                  "JOIN (FROM sel WHERE v + 1 = 4) f USING (k)";
	tables.Cluster().Compare(unfiltered_diamond);

	// Unfiltered diamond CTE on the BUILD side of a join exercises the memo cache hit in
	// RuntimeFilterPlanner::ReducesRows.
	tables.Create("small_build", 2000, "i AS k, i % 100 AS v");
	Run(tables.Cluster().Coordinator(), "SET preserve_insertion_order = false");
	const string build_diamond_union =
	    "WITH d AS MATERIALIZED (SELECT k, v FROM small_build) "
	    "SELECT count(*) FROM sel p JOIN (SELECT k FROM d UNION ALL SELECT k FROM d) b USING (k)";
	tables.Cluster().Compare(build_diamond_union);
	const string build_diamond_join =
	    "WITH d AS MATERIALIZED (SELECT k, v FROM small_build) "
	    "SELECT count(*) FROM sel p JOIN (SELECT d1.k FROM d d1 JOIN d d2 USING (k)) b USING (k)";
	tables.Cluster().Compare(build_diamond_join);
	Run(tables.Cluster().Coordinator(), "SET preserve_insertion_order = true");

	// Disable delim_join_as_cte to verify LOGICAL_DELIM_GET handling in ClusterJoinOrderSearch.
	Run(tables.Cluster().Coordinator(), "SET delim_join_as_cte = false");
	tables.Cluster().Compare("SELECT count(*) FROM big b WHERE b.v IN (SELECT max(u.v) FROM unsel u WHERE u.k = b.k)");
	Run(tables.Cluster().Coordinator(), "SET delim_join_as_cte = true");

	// Outer CTE referenced inside a nested recursive CTE subquery must stay on the Coordinator.
	tables.Cluster().Compare(
	    "WITH base AS MATERIALIZED (SELECT k FROM big WHERE k < 5) "
	    "SELECT count(*) FROM (WITH RECURSIVE r(x) AS ("
	    "  SELECT k FROM base UNION ALL SELECT r.x + 1 FROM r JOIN base ON r.x = base.k WHERE r.x < 4"
	    ") SELECT * FROM r)");
}

TEST_CASE("MaterializedExchange handles async readers, failures, and immediate release (DSK-EXCHANGE-020)", "[cte]") {
	struct Signal : public InterruptDoneSignalState {
		bool IsDone() {
			annotated_lock_guard<annotated_mutex> guard(lock);
			return done;
		}
	};

	DuckDB db(nullptr);
	Connection conn(db);
	const auto make_collection = [&]() {
		auto coll =
		    make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), vector<LogicalType> {LogicalType::BIGINT});
		auto result = Run(conn, "SELECT range::BIGINT FROM range(5000)");
		while (auto chunk = result->Fetch()) {
			coll->Append(*chunk);
		}
		return coll;
	};

	SECTION("Blocked readers wake on Publish, scan independently, and release collection on Close") {
		auto ex = make_shared_ptr<MaterializedExchange>(2);
		auto r1 = ex->OpenReader();
		auto r2 = ex->OpenReader();
		auto sig1 = make_shared_ptr<Signal>();
		auto sig2 = make_shared_ptr<Signal>();

		ColumnDataLocalScanState local1, local2;
		shared_ptr<ColumnDataCollection> pin1, pin2;
		DataChunk chunk1, chunk2;
		chunk1.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		chunk2.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		idx_t batch = 0;

		REQUIRE(r1->Pop(local1, pin1, chunk1, batch, InterruptState(sig1)) == ExchangePopResult::BLOCKED);
		REQUIRE(r2->Pop(local2, pin2, chunk2, batch, InterruptState(sig2)) == ExchangePopResult::BLOCKED);
		REQUIRE_FALSE(sig1->IsDone());
		REQUIRE_FALSE(sig2->IsDone());

		ex->Publish(make_collection());
		REQUIRE(sig1->IsDone());
		REQUIRE(sig2->IsDone());
		REQUIRE(ex->HasCollection());

		idx_t rows1 = 0;
		while (r1->Pop(local1, pin1, chunk1, batch, InterruptState(sig1)) == ExchangePopResult::ROWS) {
			rows1 += chunk1.size();
		}
		REQUIRE(rows1 == 5000);
		r1->Close();
		// Pop after Close immediately returns FINISHED.
		REQUIRE(r1->Pop(local1, pin1, chunk1, batch, InterruptState(sig1)) == ExchangePopResult::FINISHED);
		// Second reader still owns a reference until it closes.
		REQUIRE(ex->HasCollection());

		idx_t rows2 = 0;
		while (r2->Pop(local2, pin2, chunk2, batch, InterruptState(sig2)) == ExchangePopResult::ROWS) {
			rows2 += chunk2.size();
		}
		REQUIRE(rows2 == 5000);
		r2->Close();
		REQUIRE_FALSE(ex->HasCollection());
	}

	SECTION("Zero expected readers drops collection immediately on Publish") {
		auto ex = make_shared_ptr<MaterializedExchange>(0);
		ex->Publish(make_collection());
		REQUIRE_FALSE(ex->HasCollection());
		auto reader = ex->OpenReader();
		auto sig = make_shared_ptr<Signal>();
		ColumnDataLocalScanState local;
		shared_ptr<ColumnDataCollection> pin;
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		idx_t batch = 0;
		REQUIRE(reader->Pop(local, pin, chunk, batch, InterruptState(sig)) == ExchangePopResult::FINISHED);
	}

	SECTION("Failure wakes blocked readers, is idempotent, and interrupts active scans") {
		auto ex = make_shared_ptr<MaterializedExchange>(1);
		auto reader = ex->OpenReader();
		auto sig = make_shared_ptr<Signal>();
		ColumnDataLocalScanState local;
		shared_ptr<ColumnDataCollection> pin;
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		idx_t batch = 0;

		REQUIRE(reader->Pop(local, pin, chunk, batch, InterruptState(sig)) == ExchangePopResult::BLOCKED);
		ex->Fail(ErrorData(InvalidInputException("first failure")));
		ex->Fail(ErrorData(InvalidInputException("second failure")));
		REQUIRE(sig->IsDone());
		REQUIRE_THROWS_WITH(reader->Pop(local, pin, chunk, batch, InterruptState(sig)), Contains("first failure"));
		// Publish after Fail drops immediately.
		ex->Publish(make_collection());
		REQUIRE_FALSE(ex->HasCollection());

		// Failure mid-scan throws on subsequent Pop.
		auto ex2 = make_shared_ptr<MaterializedExchange>(1);
		ex2->Publish(make_collection());
		auto reader2 = ex2->OpenReader();
		REQUIRE(reader2->Pop(local, pin, chunk, batch, InterruptState(sig)) == ExchangePopResult::ROWS);
		ex2->Fail(ErrorData(InvalidInputException("mid-scan failure")));
		REQUIRE_FALSE(ex2->HasCollection());
		REQUIRE_THROWS_WITH(reader2->Pop(local, pin, chunk, batch, InterruptState(sig)), Contains("mid-scan failure"));
	}

	SECTION("QueryExchanges validates MATERIALIZED and RANGE descriptors strictly") {
		REQUIRE(string(ExchangeKindName(ExchangeKind::GATHER)) == "GATHER");
		REQUIRE(string(ExchangeKindName(ExchangeKind::BROADCAST)) == "BROADCAST");
		REQUIRE(string(ExchangeKindName(ExchangeKind::REPARTITION)) == "REPARTITION");
		REQUIRE(string(ExchangeKindName(ExchangeKind::MATERIALIZED)) == "MATERIALIZED");
		REQUIRE(string(ExchangeKindName(ExchangeKind::RANGE)) == "RANGE");
		REQUIRE(string(ExchangeKindName(static_cast<ExchangeKind>(99))) == "UNKNOWN");

		// Invalid RANGE: empty range_keys or out-of-range column.
		Exchange bad_range;
		bad_range.kind = ExchangeKind::RANGE;
		bad_range.types = {LogicalType::BIGINT};
		bad_range.producers = {0};
		bad_range.consumers = {0};
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_range}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));
		bad_range.range_keys = {{5, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_range}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));

		// Invalid MATERIALIZED: spooled, mismatched reader_counts, or consumer not in producers.
		Exchange bad_mat;
		bad_mat.kind = ExchangeKind::MATERIALIZED;
		bad_mat.types = {LogicalType::BIGINT};
		bad_mat.producers = {0};
		bad_mat.consumers = {0};
		bad_mat.reader_counts = {1};
		bad_mat.spooled = true;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_mat}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));
		bad_mat.spooled = false;
		bad_mat.reader_counts = {};
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_mat}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));
		bad_mat.consumers = {1};
		bad_mat.reader_counts = {1};
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_mat}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));

		// Valid round-robin / expression-key REPARTITION and rejection of window_patch/window_halo on non-MATERIALIZED.
		Exchange repart;
		repart.kind = ExchangeKind::REPARTITION;
		repart.types = {LogicalType::BIGINT};
		repart.producers = {0};
		repart.consumers = {0};
		REQUIRE_NOTHROW(QueryExchanges(*db.instance, 0, 2, {repart}, 1024 * 1024, ""));
		repart.hash_columns = {1};
		REQUIRE_NOTHROW(QueryExchanges(*db.instance, 0, 2, {repart}, 1024 * 1024, ""));
		repart.hash_columns = {0};
		repart.window_patch.enabled = true;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {repart}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));
		repart.window_patch.enabled = false;
		repart.window_halo.enabled = true;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {repart}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));

		// Non-REPARTITION exchanges with non-empty hash_columns are rejected by QueryExchanges.
		for (const auto kind : {ExchangeKind::GATHER, ExchangeKind::BROADCAST}) {
			for (const auto col : {idx_t(0), idx_t(999999)}) {
				Exchange bad_hash;
				bad_hash.kind = kind;
				bad_hash.hash_columns = {col};
				bad_hash.types = {LogicalType::BIGINT};
				bad_hash.producers = {0};
				bad_hash.consumers = {1};
				REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_hash}, 1024 * 1024, ""),
				                    Contains("MALFORMED_MESSAGE"));
			}
		}

		// Invalid MATERIALIZED with both window_patch and window_halo or invalid specs.
		Exchange bad_mat_win;
		bad_mat_win.kind = ExchangeKind::MATERIALIZED;
		bad_mat_win.types = {LogicalType::BIGINT};
		bad_mat_win.producers = {0};
		bad_mat_win.consumers = {0};
		bad_mat_win.reader_counts = {1};
		bad_mat_win.window_patch.enabled = true;
		bad_mat_win.window_halo.enabled = true;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_mat_win}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));
		bad_mat_win.window_halo.enabled = false;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_mat_win}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));
		bad_mat_win.window_patch.enabled = false;
		bad_mat_win.window_halo.enabled = true;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {bad_mat_win}, 1024 * 1024, ""),
		                    Contains("UNEXPECTED_MESSAGE"));

		// Valid GATHER + MATERIALIZED: GetMaterialized on GATHER and HandleMessage on MATERIALIZED fail cleanly.
		Exchange gather;
		gather.id = 0;
		gather.kind = ExchangeKind::GATHER;
		gather.types = {LogicalType::BIGINT};
		gather.producers = {0};
		gather.consumers = {1};
		Exchange mat;
		mat.id = 1;
		mat.kind = ExchangeKind::MATERIALIZED;
		mat.types = {LogicalType::BIGINT};
		mat.producers = {0};
		mat.consumers = {0};
		mat.reader_counts = {1};
		QueryExchanges qe(*db.instance, 0, 2, {gather, mat}, 1024 * 1024, "");
		REQUIRE_THROWS_WITH(qe.GetMaterialized(0), Contains("UNEXPECTED_MESSAGE"));

		auto chunk = Run(conn, "SELECT 1::BIGINT")->Fetch();
		const auto msgs = ChunkCodec::Encode(1, *chunk, false, Allocator::DefaultAllocator());
		auto payload = Allocator::DefaultAllocator().Allocate(msgs[0]->GetPosition());
		memcpy(payload.get(), msgs[0]->GetData(), msgs[0]->GetPosition());
		REQUIRE_THROWS_WITH(qe.HandleMessage(1, MessageType::EXCHANGE_ROWS, std::move(payload)),
		                    Contains("UNEXPECTED_MESSAGE"));
	}
}

TEST_CASE("Materialized CTE over UNION ALL does not overflow batch indices (DSK-OPT-028, DSK-EXCHANGE-005)", "[cte]") {
	TestCluster cluster(3, 2);
	TestDirectory dir;
	auto &conn = cluster.Coordinator();
	for (idx_t file = 0; file < 3; file++) {
		Run(conn, StringUtil::Format("COPY (SELECT i, 'a' || i AS s FROM range(%d * 200, %d * 200 + 200) r(i)) TO '%s'",
		                             file, file, dir.Path("a_" + std::to_string(file) + ".parquet")));
		Run(conn, StringUtil::Format("COPY (SELECT i, 'b' || i AS s FROM range(%d * 200, %d * 200 + 200) r(i)) TO '%s'",
		                             file, file, dir.Path("b_" + std::to_string(file) + ".parquet")));
	}
	Run(conn, "CREATE VIEW a AS FROM '" + dir.Path("a_*.parquet") + "'");
	Run(conn, "CREATE VIEW b AS FROM '" + dir.Path("b_*.parquet") + "'");
	Run(conn, "SET preserve_insertion_order = true");
	Run(conn, "SET duckskein_exchange_credit_bytes = 1048576");

	cluster.Compare("WITH cte AS MATERIALIZED ("
	                "SELECT 1 AS c0 FROM (SELECT s FROM a UNION ALL SELECT s FROM b) t"
	                ") SELECT count(*) FROM (FROM a WHERE i < 300) l JOIN cte r ON l.i < r.c0");

	cluster.Compare("WITH cte AS MATERIALIZED ("
	                "SELECT i FROM a UNION ALL SELECT i FROM b UNION ALL SELECT i + 1000 FROM a"
	                ") SELECT count(*) FROM cte c1 JOIN cte c2 ON c1.i = c2.i");
}
