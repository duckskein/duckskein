#include "test_cluster.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/planning/cost_model.hpp"

#include <cmath>
#include <limits>
#include <numeric>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

idx_t CountOccurrences(const string &haystack, const string &needle) {
	idx_t count = 0;
	for (size_t pos = haystack.find(needle); pos != string::npos; pos = haystack.find(needle, pos + needle.size())) {
		count++;
	}
	return count;
}

string ExplainPlan(TestCluster &cluster, const string &sql) {
	auto &conn = cluster.Coordinator();
	Run(conn, "SET duckskein_execution = 'on'");
	return GetText(conn, "EXPLAIN " + sql);
}

} // namespace

TEST_CASE("DistributedCostModel satisfies analytical calibration invariants (DSK-OPT-026, DSK-OPT-004)",
          "[dp_optimizer]") {
	DistributedCostConfig cfg;
	cfg.worker_count = 4;
	cfg.max_broadcast_bytes = 64.0 * 1024.0 * 1024.0;
	cfg.compression_enabled = true;
	cfg.spooled = false;
	const DistributedCostModel compressed(cfg);

	DistributedCostConfig uncomp_cfg = cfg;
	uncomp_cfg.compression_enabled = false;
	const DistributedCostModel uncompressed(uncomp_cfg);

	DistributedCostConfig spooled_cfg = cfg;
	spooled_cfg.spooled = true;
	const DistributedCostModel spooled(spooled_cfg);

	// Compression strictly reduces effective network cost; spooling increases it.
	REQUIRE(compressed.EffectiveNetCostPerByte() < uncompressed.EffectiveNetCostPerByte());
	REQUIRE(spooled.EffectiveNetCostPerByte() > compressed.EffectiveNetCostPerByte());
	REQUIRE(compressed.CompressionEnabled());
	REQUIRE(!uncompressed.CompressionEnabled());
	REQUIRE(spooled.IsSpooled());
	REQUIRE(!compressed.IsSpooled());
	REQUIRE(compressed.WorkerCount() == 4);
	REQUIRE(compressed.MaxBroadcastBytes() == Approx(64.0 * 1024.0 * 1024.0));
	REQUIRE(compressed.MaxQueryBroadcastBytes() == Approx(128.0 * 1024.0 * 1024.0));
	REQUIRE(compressed.CanBroadcastBytes(1024.0));
	REQUIRE(!compressed.CanBroadcastBytes(128.0 * 1024.0 * 1024.0));
	REQUIRE(compressed.CanBroadcastWithinBudget(60.0 * 1024.0 * 1024.0, 60.0 * 1024.0 * 1024.0));
	REQUIRE(!compressed.CanBroadcastWithinBudget(60.0 * 1024.0 * 1024.0, 80.0 * 1024.0 * 1024.0));

	// Coordinator broadcast prices single-NIC Coordinator egress super-linearly (W^2 * bytes * net in W * wall_time
	// units), so doubling W from 4 to 8 increases cost by ~3.7x instead of ~2x.
	DistributedCostConfig w4_cfg = cfg;
	DistributedCostConfig w8_cfg = cfg;
	w8_cfg.worker_count = 8;
	const DistributedCostModel m4(w4_cfg);
	const DistributedCostModel m8(w8_cfg);
	const double cb4 = m4.CoordinatorBroadcastCost(10000.0, 1000000.0) - DistributedCostModel::STAGE_STARTUP_COST;
	const double cb8 = m8.CoordinatorBroadcastCost(10000.0, 1000000.0) - DistributedCostModel::STAGE_STARTUP_COST;
	const double ratio = cb8 / cb4;
	REQUIRE(ratio > 3.2);
	REQUIRE(ratio < 4.0);

	// Single-worker cluster incurs zero inter-worker repartition or broadcast cost.
	DistributedCostConfig single_cfg;
	single_cfg.worker_count = 0; // sanitized to 1
	single_cfg.max_broadcast_bytes = std::numeric_limits<double>::quiet_NaN();
	const DistributedCostModel single(single_cfg);
	REQUIRE(single.WorkerCount() == 1);
	REQUIRE(single.MaxBroadcastBytes() == 0.0);
	REQUIRE(single.RepartitionCost(1000.0, 100000.0) == 0.0);
	REQUIRE(single.WorkerBroadcastCost(1000.0, 100000.0) == 0.0);
	REQUIRE(single.GatherCost(1000.0, 100000.0) > DistributedCostModel::STAGE_STARTUP_COST);

	// Negative / NaN / Inf inputs are sanitized safely without producing NaN.
	const double nan_val = std::numeric_limits<double>::quiet_NaN();
	const double inf_val = std::numeric_limits<double>::infinity();
	REQUIRE(compressed.RepartitionCost(-5.0, nan_val) == Approx(DistributedCostModel::STAGE_STARTUP_COST));
	REQUIRE(compressed.WorkerBroadcastCost(inf_val, -10.0) == Approx(DistributedCostModel::STAGE_STARTUP_COST));
	REQUIRE(compressed.MaterializeLocalCost(100.0, 10000.0) > 0.0);
	REQUIRE(compressed.ReplicatedMaterializeCost(100.0, 10000.0, false) >
	        compressed.MaterializeLocalCost(100.0, 10000.0));
	REQUIRE(compressed.ReplicatedMaterializeCost(100.0, 10000.0, true) >
	        compressed.MaterializeLocalCost(100.0, 10000.0));

	// RuntimeFilterFactor respects the worthwhile ratio and dampening bounds.
	REQUIRE(compressed.RuntimeFilterFactor(100.0, 0.0, 0.0, true) == 1.0);
	REQUIRE(compressed.RuntimeFilterFactor(500.0, 1000.0, 100.0, false) == 1.0);
	REQUIRE(compressed.RuntimeFilterFactor(50.0, 1000.0, 100.0, false) < 1.0);
	REQUIRE(compressed.RuntimeFilterFactor(500.0, 1000.0, 100.0, true) < 1.0);
	REQUIRE(compressed.RuntimeFilterFactor(1.0, 100000.0, 1.0, true) >= 0.15);

	// Coordinator-involved exchanges never spool: CoordinatorBroadcastCost and Coordinator-target GatherCost must stay
	// invariant across direct, auto-spool, and object_store modes, while Worker-to-single-Worker GatherCost reflects
	// spooling overhead once WillSpool triggers.
	DistributedCostConfig direct_8;
	direct_8.worker_count = 8;
	direct_8.compression_enabled = true;
	direct_8.spooled = false;
	direct_8.auto_spool_enabled = false;
	DistributedCostConfig auto_8 = direct_8;
	auto_8.auto_spool_enabled = true;
	DistributedCostConfig obj_8 = direct_8;
	obj_8.spooled = true;
	const DistributedCostModel m_direct(direct_8);
	const DistributedCostModel m_auto(auto_8);
	const DistributedCostModel m_obj(obj_8);
	const double large_bytes = 128.0 * 1024.0 * 1024.0;
	REQUIRE(m_direct.DirectNetCostPerByte() == Approx(m_auto.DirectNetCostPerByte()));
	REQUIRE(m_direct.DirectNetCostPerByte() == Approx(m_obj.DirectNetCostPerByte()));
	REQUIRE(m_direct.CoordinatorBroadcastCost(100000.0, large_bytes) ==
	        Approx(m_auto.CoordinatorBroadcastCost(100000.0, large_bytes)));
	REQUIRE(m_direct.CoordinatorBroadcastCost(100000.0, large_bytes) ==
	        Approx(m_obj.CoordinatorBroadcastCost(100000.0, large_bytes)));
	REQUIRE(m_direct.GatherCost(100000.0, large_bytes) == Approx(m_auto.GatherCost(100000.0, large_bytes)));
	REQUIRE(m_direct.GatherCost(100000.0, large_bytes) == Approx(m_obj.GatherCost(100000.0, large_bytes)));
	REQUIRE(m_auto.GatherCost(100000.0, large_bytes, /*to_coordinator=*/false) >
	        m_direct.GatherCost(100000.0, large_bytes, /*to_coordinator=*/false));
	REQUIRE(m_obj.GatherCost(100000.0, large_bytes, /*to_coordinator=*/false) >
	        m_direct.GatherCost(100000.0, large_bytes, /*to_coordinator=*/false));
	REQUIRE(m_auto.GatherCost(100000.0, large_bytes, /*to_coordinator=*/false) ==
	        Approx(m_obj.GatherCost(100000.0, large_bytes, /*to_coordinator=*/false)));
}

TEST_CASE("Replicated MATERIALIZED exchange round-trips and validates wire invariants (DSK-EXCHANGE-020)",
          "[dp_optimizer]") {
	Exchange ex;
	ex.id = 0;
	ex.kind = ExchangeKind::MATERIALIZED;
	ex.replicated = true;
	ex.types = {LogicalType::BIGINT};
	ex.producers = {0, 1};
	ex.consumers = {0, 1};
	ex.reader_counts = {2, 2};

	MemoryStream stream;
	BinarySerializer::Serialize(ex, stream);
	BytesReadStream read_stream(stream.GetData(), stream.GetPosition());
	BinaryDeserializer deserializer(read_stream);
	deserializer.Begin();
	const auto restored = Exchange::Deserialize(deserializer);
	deserializer.End();
	REQUIRE(restored.kind == ExchangeKind::MATERIALIZED);
	REQUIRE(restored.replicated);
	REQUIRE(restored.reader_counts == vector<idx_t> {2, 2});

	DuckDB db(nullptr);
	// Invalid: replicated flag on non-MATERIALIZED exchange.
	Exchange bad_kind = ex;
	bad_kind.kind = ExchangeKind::BROADCAST;
	bad_kind.reader_counts.clear();
	REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 3, {bad_kind}, 1024 * 1024, ""),
	                    Catch::Matchers::Contains("replicated requires a MATERIALIZED exchange"));

	// Invalid: replicated MATERIALIZED combined with window_patch.
	Exchange bad_patch = ex;
	bad_patch.window_patch.enabled = true;
	REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 3, {bad_patch}, 1024 * 1024, ""),
	                    Catch::Matchers::Contains("cannot use window patch or halo"));

	// Valid: replicated MATERIALIZED exchanges rows between Workers and opens both input and output.
	QueryExchanges qex(*db.instance, 0, 3, {ex}, 1024 * 1024, "");
	REQUIRE(qex.ExchangesRowsWith(1));
	REQUIRE(!qex.ExchangesRowsWith(2));
	REQUIRE(qex.GetMaterialized(0) != nullptr);
	REQUIRE(qex.GetOutput(0) != nullptr);
	auto rep_src = qex.OpenReplicatedSource(0);
	REQUIRE(rep_src.input != nullptr);
	// Non-replicated MATERIALIZED rejects OpenReplicatedSource.
	Exchange local_mat = ex;
	local_mat.replicated = false;
	QueryExchanges qex_local(*db.instance, 0, 3, {local_mat}, 1024 * 1024, "");
	REQUIRE(!qex_local.ExchangesRowsWith(1));
	REQUIRE_THROWS_WITH(qex_local.OpenReplicatedSource(0),
	                    Catch::Matchers::Contains("not a replicated materialized consumer"));
}

TEST_CASE("Global CTE DP aligns ROLLUP cascade and UNION ALL grand total into 1 shuffle (DSK-OPT-028, DSK-OPT-026)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	tables.Create("sales", 12000,
	              "i % 20 AS cat, i % 40 AS cls, i % 80 AS brand, i % 200 AS prod, (i % 100) + 1 AS amt");

	// Simulates TPC-DS Q67: CTE feeding multiple ROLLUP-like GROUP BY branches + grand total UNION ALL + WINDOW
	// PARTITION BY cat. Global CTE DP partitions the CTE once by `cat`, runs all grouped branches locally with 0
	// shuffle, aligns the 1-row grand total onto `cat` (NULLs together), and runs the window with 0 extra shuffle.
	const string query =
	    "WITH base AS MATERIALIZED (SELECT cat, cls, brand, prod, amt FROM sales) "
	    "SELECT cat, cls, brand, sumsales, rank() OVER (PARTITION BY cat ORDER BY sumsales DESC) AS rk FROM ("
	    "  SELECT cat, cls, brand, sum(amt) AS sumsales FROM base GROUP BY cat, cls, brand "
	    "  UNION ALL "
	    "  SELECT cat, cls, NULL::BIGINT AS brand, sum(amt) AS sumsales FROM base GROUP BY cat, cls "
	    "  UNION ALL "
	    "  SELECT cat, NULL::BIGINT AS cls, NULL::BIGINT AS brand, sum(amt) AS sumsales FROM base GROUP BY cat "
	    "  UNION ALL "
	    "  SELECT NULL::BIGINT AS cat, NULL::BIGINT AS cls, NULL::BIGINT AS brand, sum(amt) AS sumsales FROM base"
	    ") u ORDER BY cat NULLS LAST, cls NULLS LAST, brand NULLS LAST LIMIT 50";

	cluster.Compare(query);
	const auto plan = ExplainPlan(cluster, query);
	INFO(plan);
	// Only 2 repartitions total: 1 on the CTE body (12,000 rows) + 1 tiny 1-row grand-total alignment (not 4+ full
	// shuffles).
	REQUIRE(CountOccurrences(plan, "Kind: REPARTITION") <= 2);
}

TEST_CASE("Global CTE DP co-locates multi-way CTE self-joins with zero consumer shuffles (DSK-OPT-028)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	tables.Create("f1", 12000, "i % 600 AS cid, 2001 + (i % 2) AS yr, (i % 50) + 1 AS amt");
	tables.Create("f2", 12000, "i % 600 AS cid, 2001 + (i % 2) AS yr, (i % 70) + 1 AS amt");

	// Simulates TPC-DS Q04/Q11/Q74: UNION ALL of 2-stage aggregates in a CTE self-joined multiple times on `cid`.
	// Narrow-key 2-stage aggregate + global CTE DP aligns both branches on `cid` so all self-joins incur 0 shuffles.
	const string query = "WITH yt AS MATERIALIZED ("
	                     "  SELECT cid, yr, 's' AS ch, sum(amt) AS total FROM f1 GROUP BY cid, yr "
	                     "  UNION ALL "
	                     "  SELECT cid, yr, 'w' AS ch, sum(amt) AS total FROM f2 GROUP BY cid, yr"
	                     ") "
	                     "SELECT a.cid, a.total + b.total + c.total + d.total AS grand "
	                     "FROM yt a "
	                     "JOIN yt b ON a.cid = b.cid AND a.ch = 's' AND b.ch = 's' AND a.yr = 2001 AND b.yr = 2002 "
	                     "JOIN yt c ON a.cid = c.cid AND c.ch = 'w' AND c.yr = 2001 "
	                     "JOIN yt d ON a.cid = d.cid AND d.ch = 'w' AND d.yr = 2002 "
	                     "ORDER BY a.cid LIMIT 50";

	cluster.Compare(query);
	const auto plan = ExplainPlan(cluster, query);
	INFO(plan);
	// Only the 2 initial 2-stage aggregate repartitions inside the CTE body; 0 shuffles on the 4-way self-join!
	REQUIRE(CountOccurrences(plan, "Kind: REPARTITION") == 2);
}

TEST_CASE(
    "Replicated MATERIALIZED CTE broadcasts once for multiple broadcast consumers (DSK-OPT-028, DSK-EXCHANGE-020)",
    "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	auto &conn = cluster.Coordinator();
	tables.Create("fact1", 24000, "i % 3000 AS k, i % 100 AS v");
	tables.Create("fact2", 24000, "i % 3000 AS k, i % 200 AS v");
	tables.Create("dim", 3000, "i AS k, i % 10 AS tag");

	const string query = "WITH hot AS MATERIALIZED (SELECT k, sum(tag) AS s FROM dim WHERE tag < 2 GROUP BY k) "
	                     "SELECT "
	                     "  (SELECT sum(f.v) FROM fact1 f WHERE f.k IN (SELECT k FROM hot)) AS s1, "
	                     "  (SELECT sum(f.v) FROM fact2 f WHERE f.k IN (SELECT k FROM hot)) AS s2";

	SECTION("streaming TCP") {
		cluster.Compare(query);
		const auto plan = ExplainPlan(cluster, query);
		INFO(plan);
		// `hot` is broadcast ONCE into a replicated MATERIALIZED exchange; zero per-consumer BROADCAST exchanges.
		REQUIRE(CountOccurrences(plan, "Kind: BROADCAST") == 0);
		REQUIRE(CountOccurrences(plan, "Kind: MATERIALIZED") >= 1);
	}
	SECTION("spooled shared storage") {
		Run(conn, "SET duckskein_exchange_mode = 'object_store'");
		Run(conn, "SET duckskein_exchange_spool_uri = '" + tables.Directory().Path("spool_rep_cte") + "'");
		cluster.Compare(query);
	}
}

TEST_CASE("Common sub-exchange shares repeated small dimension broadcasts once (DSK-OPT-026, DSK-EXCHANGE-020)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	tables.Create("f1", 24000, "i % 1500 AS dk, i AS v");
	tables.Create("f2", 24000, "i % 1500 AS dk, i * 2 AS v");
	tables.Create("f3", 24000, "i % 1500 AS dk, i * 3 AS v");
	// 1500 rows (> MAX_REPLICATED_ROWS = 1000) across 6 files so it normally triggers a BROADCAST per join.
	tables.Create("shared_dim", 1500, "i AS dk, i % 50 AS grp");

	const string query = "SELECT sum(v) FROM ("
	                     "  SELECT f1.v + d.grp AS v FROM f1 JOIN shared_dim d ON f1.dk = d.dk "
	                     "  UNION ALL "
	                     "  SELECT f2.v + d.grp AS v FROM f2 JOIN shared_dim d ON f2.dk = d.dk "
	                     "  UNION ALL "
	                     "  SELECT f3.v + d.grp AS v FROM f3 JOIN shared_dim d ON f3.dk = d.dk"
	                     ") u";

	cluster.Compare(query);
	const auto plan = ExplainPlan(cluster, query);
	INFO(plan);
	// All 3 joins reuse 1 single replicated MATERIALIZED stage instead of 3 separate BROADCAST stages.
	REQUIRE(CountOccurrences(plan, "Kind: BROADCAST") == 0);
	REQUIRE(CountOccurrences(plan, "Kind: MATERIALIZED") >= 1);
}

TEST_CASE("Parallel grouping sets with non-empty key intersection stay partitioned across Workers (DSK-OPT-036)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	tables.Create("g", 12000, "i % 100 AS k, i % 10 AS a, i % 5 AS b, i AS v");

	// Common intersection across all grouping sets is {k} -> parallel REPARTITION on k (never GATHER to 1 Worker).
	const string parallel_rollup = "SELECT k, a, b, sum(v), grouping(k, a, b) FROM g GROUP BY k, ROLLUP(a, b) "
	                               "ORDER BY k NULLS LAST, a NULLS LAST, b NULLS LAST LIMIT 50";
	cluster.Compare(parallel_rollup);
	const auto plan = ExplainPlan(cluster, parallel_rollup);
	INFO(plan);
	REQUIRE(CountOccurrences(plan, "Kind: REPARTITION") >= 1);

	// Full ROLLUP including empty grouping set () still produces exact results via GATHER.
	const string full_rollup = "SELECT k, a, sum(v), grouping(k, a) FROM g GROUP BY ROLLUP(k, a) "
	                           "ORDER BY k NULLS LAST, a NULLS LAST LIMIT 50";
	cluster.Compare(full_rollup);

	// Common intersection containing only a BOOLEAN column must not hash-partition onto 2 buckets.
	tables.Create("gb", 12000, "(i % 2 = 0) AS flag, i % 10 AS a, i % 5 AS b, i AS v");
	const string bool_rollup = "SELECT flag, a, b, sum(v), grouping(flag, a, b) FROM gb GROUP BY flag, ROLLUP(a, b) "
	                           "ORDER BY flag NULLS LAST, a NULLS LAST, b NULLS LAST LIMIT 50";
	cluster.Compare(bool_rollup);
}

TEST_CASE("Replicated MATERIALIZED CTE handles Coordinator-only and single-Worker bodies cleanly (DSK-OPT-028)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	auto &conn = cluster.Coordinator();
	tables.Create("rf1", 24000, "i % 1500 AS k, i % 100 AS v");
	tables.Create("rf2", 24000, "i % 1500 AS k, i % 200 AS v");
	Run(conn, "CREATE TABLE local_keys AS SELECT i::BIGINT AS k FROM range(500) t(i)");

	// Coordinator-only CTE body replicated to Workers for 2 broadcast consumers.
	const string coord_cte = "WITH lk AS MATERIALIZED (SELECT k FROM local_keys) "
	                         "SELECT (SELECT sum(f.v) FROM rf1 f JOIN lk ON f.k = lk.k) AS s1, "
	                         "       (SELECT sum(f.v) FROM rf2 f JOIN lk ON f.k = lk.k) AS s2";
	cluster.Compare(coord_cte);

	// Single-Worker ungrouped-aggregate CTE body replicated to Workers for 2 broadcast consumers.
	const string single_cte = "WITH agg AS MATERIALIZED (SELECT max(k) % 1000 AS k FROM rf1) "
	                          "SELECT (SELECT count(*) FROM rf1 f JOIN agg ON f.k = agg.k) AS c1, "
	                          "       (SELECT count(*) FROM rf2 f JOIN agg ON f.k = agg.k) AS c2";
	cluster.Compare(single_cte);
}

TEST_CASE("MATERIALIZED CTE preserves insertion order for inner LIMIT consumers beneath unordered outer operators "
          "(DSK-OPT-028)",
          "[dp_optimizer]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	tables.Create("ord_src", 12000, "i::BIGINT AS a, (i % 17)::BIGINT AS k");
	tables.Create("ord_probe", 12000, "(i % 17)::BIGINT AS k, i::BIGINT AS v");

	// Outer SUM is unordered, yet one consumer of the MATERIALIZED CTE applies LIMIT 5, which depends on the
	// CTE's insertion order. Fragmenter must preserve order and never hash-repartition the CTE body.
	const string sql_sum = "WITH c AS MATERIALIZED (SELECT a, k FROM ord_src) "
	                       "SELECT sum(x) FROM ("
	                       "  (SELECT a AS x FROM c LIMIT 5) "
	                       "  UNION ALL "
	                       "  SELECT sum(ord_probe.v) AS x FROM c JOIN ord_probe ON c.k = ord_probe.k"
	                       ") u";
	cluster.Compare(sql_sum);

	// Outer ORDER BY is also unordered with respect to its input, yet the inner LIMIT 5 on `c` must keep exact rows.
	const string sql_order = "WITH c AS MATERIALIZED (SELECT a, k FROM ord_src) "
	                         "SELECT x FROM ("
	                         "  (SELECT a AS x FROM c LIMIT 5) "
	                         "  UNION ALL "
	                         "  SELECT count(*) AS x FROM c JOIN ord_probe ON c.k = ord_probe.k"
	                         ") u ORDER BY x";
	cluster.Compare(sql_order, /*ordered=*/true);
}
