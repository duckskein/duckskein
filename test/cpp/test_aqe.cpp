#include "catch.hpp"
#include "test_cluster.hpp"

#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/bit.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/join/physical_cross_product.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckskein_extension.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_sink.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/execution/adaptive_partial_aggregate.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/worker_connection.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/endpoint.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/aqe_planner.hpp"
#include "duckskein/planning/fragmenter.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <limits>
#include <numeric>
#include <thread>

using Catch::Matchers::Contains;
using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

template <class T>
T RoundTrip(const T &value) {
	MemoryStream stream;
	BinarySerializer::Serialize(value, stream);
	BytesReadStream read_stream(stream.GetData(), stream.GetPosition());
	BinaryDeserializer deserializer(read_stream);
	deserializer.Begin();
	auto out = T::Deserialize(deserializer);
	deserializer.End();
	REQUIRE(read_stream.Remaining() == 0);
	return out;
}

uint64_t SumClusterMetric(TestCluster &cluster, idx_t workers, const string &metric_name) {
	uint64_t total = 0;
	for (idx_t w = 0; w < workers; w++) {
		auto &db = *cluster.Instance(w).instance;
		const auto entries = MetricsRegistry::Get(db)->Snapshot(db);
		for (const auto &entry : entries) {
			if (metric_name == entry.name) {
				total += entry.value;
			}
		}
	}
	return total;
}

} // namespace

TEST_CASE("AQE wire descriptors, messages, JoinKeyFilter::MayMatchValue, and metrics validate strictly (DSK-OPT-026)",
          "[aqe]") {
	SECTION("Exchange adaptive tags round-trip and reject invalid combinations") {
		Exchange ex;
		ex.id = 3;
		ex.kind = ExchangeKind::REPARTITION;
		ex.hash_columns = {0};
		ex.types = {LogicalType::BIGINT};
		ex.producers = {0, 1, 2};
		ex.consumers = {0, 1, 2};
		ex.adaptive_role = AdaptiveRole::BUILD;
		ex.adaptive_pair_id = 7;

		const auto decoded = RoundTrip(ex);
		REQUIRE_FALSE(decoded.adaptive_partial_agg);
		REQUIRE(decoded.adaptive_role == AdaptiveRole::BUILD);
		REQUIRE(decoded.adaptive_pair_id == 7);

		Exchange agg_ex = ex;
		agg_ex.adaptive_role = AdaptiveRole::NONE;
		agg_ex.adaptive_pair_id = 0;
		agg_ex.adaptive_partial_agg = true;
		const auto decoded_agg = RoundTrip(agg_ex);
		REQUIRE(decoded_agg.adaptive_partial_agg);
		REQUIRE(decoded_agg.adaptive_role == AdaptiveRole::NONE);

		// Invalid: combining adaptive_partial_agg with adaptive_role != NONE.
		Exchange bad_combo = ex;
		bad_combo.adaptive_partial_agg = true;
		REQUIRE_THROWS_AS(RoundTrip(bad_combo), SerializationException);

		// Invalid: adaptive_role == NONE with non-zero adaptive_pair_id.
		Exchange bad_pair_id = agg_ex;
		bad_pair_id.adaptive_partial_agg = false;
		bad_pair_id.adaptive_pair_id = 5;
		REQUIRE_THROWS_AS(RoundTrip(bad_pair_id), SerializationException);

		// Invalid: adaptive_role with < 2 producers.
		Exchange bad_single = ex;
		bad_single.producers = {0};
		bad_single.consumers = {0};
		REQUIRE_THROWS_AS(RoundTrip(bad_single), SerializationException);

		// Invalid: adaptive_partial_agg with empty hash_columns.
		Exchange bad_unkeyed_agg = agg_ex;
		bad_unkeyed_agg.hash_columns.clear();
		REQUIRE_THROWS_AS(RoundTrip(bad_unkeyed_agg), SerializationException);

		// Invalid: adaptive_partial_agg on ordered REPARTITION.
		Exchange bad_agg = agg_ex;
		bad_agg.ordered = true;
		REQUIRE_THROWS_AS(RoundTrip(bad_agg), SerializationException);

		// Invalid: adaptive_role on spooled or asymmetric REPARTITION.
		Exchange bad_spooled = ex;
		bad_spooled.spooled = true;
		REQUIRE_THROWS_AS(RoundTrip(bad_spooled), SerializationException);

		Exchange bad_asym = ex;
		bad_asym.consumers = {0, 1};
		REQUIRE_THROWS_AS(RoundTrip(bad_asym), SerializationException);

		// Invalid: unknown adaptive_role wire byte.
		MemoryStream bad_role_stream;
		BinarySerializer s(bad_role_stream);
		s.Begin();
		s.WriteProperty(100, "id", uint32_t(0));
		s.WriteProperty(101, "kind", static_cast<uint8_t>(ExchangeKind::REPARTITION));
		s.WriteProperty(102, "hash_columns", vector<idx_t> {0});
		s.WriteProperty(103, "ordered", false);
		s.WriteProperty(104, "spooled", false);
		s.WriteProperty(105, "types", vector<LogicalType> {LogicalType::BIGINT});
		s.WriteProperty(106, "producers", vector<idx_t> {0, 1});
		s.WriteProperty(107, "consumers", vector<idx_t> {0, 1});
		s.WriteProperty(108, "null_keys", static_cast<uint8_t>(NullKeys::TOGETHER));
		s.WriteProperty(109, "range_keys", vector<RangeOrderKey> {});
		s.WriteProperty(110, "preserve_peers", false);
		s.WriteProperty(111, "fixed_order", false);
		s.WriteProperty(112, "reader_counts", vector<idx_t> {});
		s.WriteObject(113, "window_patch", [](Serializer &obj) { WindowPatchSpec().Serialize(obj); });
		s.WriteObject(114, "window_halo", [](Serializer &obj) { WindowHaloSpec().Serialize(obj); });
		s.WriteProperty<uint8_t>(117, "adaptive_role", 9);
		s.End();
		BytesReadStream rs(bad_role_stream.GetData(), bad_role_stream.GetPosition());
		BinaryDeserializer d(rs);
		d.Begin();
		REQUIRE_THROWS_AS(Exchange::Deserialize(d), SerializationException);
	}

	SECTION("AQE control messages round-trip and reject malformed bounds") {
		const auto c = RoundTrip(CancelStageMessage {4});
		REQUIRE(c.stage == 4);

		const auto b = RoundTrip(AdaptiveBuildStatsMessage {2, 1234, 56789, true});
		REQUIRE(b.pair_id == 2);
		REQUIRE(b.rows == 1234);
		REQUIRE(b.bytes == 56789);
		REQUIRE(b.overflowed);

		AdaptiveProbeStatsMessage p {2, 10000, {{0x1111ULL, 6000}, {0x2222ULL, 1000}}};
		const auto p_dec = RoundTrip(p);
		REQUIRE(p_dec.pair_id == 2);
		REQUIRE(p_dec.sampled_rows == 10000);
		REQUIRE(p_dec.top_hashes.size() == 2);
		REQUIRE(p_dec.top_hashes[0].hash == 0x1111ULL);

		// Malformed: sampled_rows == 0 with non-empty top_hashes.
		AdaptiveProbeStatsMessage bad_p {0, 0, {{1ULL, 1}}};
		REQUIRE_THROWS_AS(RoundTrip(bad_p), SerializationException);

		// Malformed: > 64 hashes.
		AdaptiveProbeStatsMessage huge_p {0, 1000, {}};
		for (uint64_t i = 0; i < 65; i++) {
			huge_p.top_hashes.push_back({i, 1});
		}
		REQUIRE_THROWS_AS(RoundTrip(huge_p), SerializationException);

		const auto r_skew = RoundTrip(AdaptiveRouteMessage {1, AdaptiveRouteMode::HYBRID_SKEW, {42ULL, 99ULL}});
		REQUIRE(r_skew.mode == AdaptiveRouteMode::HYBRID_SKEW);
		REQUIRE(r_skew.hot_hashes == vector<uint64_t> {42ULL, 99ULL});

		// Malformed: hot hashes with NORMAL or BROADCAST_ALL mode.
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveRouteMessage {1, AdaptiveRouteMode::NORMAL, {42ULL}}),
		                  SerializationException);
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveRouteMessage {1, AdaptiveRouteMode::BROADCAST_ALL, {42ULL}}),
		                  SerializationException);
		// Malformed: HYBRID_SKEW with empty hot_hashes or duplicate hot_hashes.
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveRouteMessage {1, AdaptiveRouteMode::HYBRID_SKEW, {}}),
		                  SerializationException);
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveRouteMessage {1, AdaptiveRouteMode::HYBRID_SKEW, {42ULL, 42ULL}}),
		                  SerializationException);
		// Malformed: > 64 hot hashes in AdaptiveRouteMessage.
		vector<uint64_t> too_many_hot(65);
		std::iota(too_many_hot.begin(), too_many_hot.end(), 1ULL);
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveRouteMessage {1, AdaptiveRouteMode::HYBRID_SKEW, std::move(too_many_hot)}),
		                  SerializationException);
		// Malformed: unknown raw mode byte in AdaptiveRouteMessage.
		{
			MemoryStream bad_mode;
			BinarySerializer s(bad_mode);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "pair_id", 0);
			s.WriteProperty<uint8_t>(101, "mode", 9);
			s.WriteProperty<vector<uint64_t>>(102, "hot_hashes", {});
			s.End();
			BytesReadStream rs(bad_mode.GetData(), bad_mode.GetPosition());
			BinaryDeserializer d(rs);
			d.Begin();
			REQUIRE_THROWS_AS(AdaptiveRouteMessage::Deserialize(d), SerializationException);
		}
		// Malformed AdaptiveProbeStatsMessage counts: count==0, count>sampled, duplicate hash, sum>sampled.
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveProbeStatsMessage {0, 100, {{1ULL, 0}}}), SerializationException);
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveProbeStatsMessage {0, 100, {{1ULL, 101}}}), SerializationException);
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveProbeStatsMessage {0, 100, {{1ULL, 10}, {1ULL, 10}}}),
		                  SerializationException);
		REQUIRE_THROWS_AS(RoundTrip(AdaptiveProbeStatsMessage {0, 100, {{1ULL, 60}, {2ULL, 41}}}),
		                  SerializationException);
	}

	SECTION("QueryExchanges validates adaptive exchange descriptors strictly") {
		DuckDB db(nullptr);
		Exchange base;
		base.id = 0;
		base.kind = ExchangeKind::REPARTITION;
		base.hash_columns = {0};
		base.types = {LogicalType::BIGINT};
		base.producers = {0, 1};
		base.consumers = {0, 1};

		Exchange bad_partial = base;
		bad_partial.adaptive_partial_agg = true;
		bad_partial.ordered = true;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 3, {bad_partial}, 1024 * 1024, ""),
		                    Contains("adaptive partial aggregate"));

		Exchange bad_pair = base;
		bad_pair.adaptive_pair_id = 3;
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 3, {bad_pair}, 1024 * 1024, ""),
		                    Contains("adaptive pair id"));

		Exchange bad_role = base;
		bad_role.adaptive_role = AdaptiveRole::BUILD;
		bad_role.producers = {0};
		bad_role.consumers = {0};
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 3, {bad_role}, 1024 * 1024, ""),
		                    Contains("adaptive join routing"));
	}

	SECTION("JoinKeyFilter::MayMatchValue and Deserialize guard special types, collations, and bounds") {
		auto &allocator = Allocator::DefaultAllocator();
		JoinKeyFilter empty_filter(allocator, LogicalType::BIGINT, 16);
		REQUIRE(!empty_filter.MayMatchValue(Value::BIGINT(5)));
		REQUIRE(!empty_filter.MayMatchValue(Value(LogicalType::BIGINT)));

		JoinKeyFilter filter(allocator, LogicalType::BIGINT, 16);
		Vector keys(LogicalType::BIGINT, 2);
		keys.SetValue(0, Value::BIGINT(10));
		keys.SetValue(1, Value::BIGINT(50));
		Vector hashes(LogicalType::HASH);
		filter.AddToBloomFilter(keys, hashes, 2);
		filter.AddBounds(Value::BIGINT(10), Value::BIGINT(50));
		filter.Shrink(1);

		REQUIRE(filter.MayMatchValue(Value::BIGINT(10)));
		REQUIRE(filter.MayMatchValue(Value::BIGINT(50)));
		REQUIRE(filter.MayMatchValue(Value::INTEGER(10))); // narrower int widens cleanly
		REQUIRE(!filter.MayMatchValue(Value::BIGINT(9)));
		REQUIRE(!filter.MayMatchValue(Value::BIGINT(51)));
		REQUIRE(!filter.MayMatchValue(Value::BIGINT(30))); // in [10, 50] but absent from Bloom filter
		REQUIRE(!filter.MayMatchValue(Value(LogicalType::BIGINT)));
		REQUIRE(filter.MayMatchValue(Value("incompatible"))); // conservative fallback

		// Bounds-only filter (no Bloom filter): accepts any value in [min, max], rejects outside.
		DuckDB db(nullptr);
		{
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "key_type", LogicalType(LogicalTypeId::BIGINT));
			s.WriteProperty(101, "min", Value::BIGINT(10));
			s.WriteProperty(102, "max", Value::BIGINT(20));
			s.WriteProperty<idx_t>(103, "word_count", 0);
			uint8_t empty_byte = 0;
			s.WriteProperty(104, "words", const_data_ptr_cast(&empty_byte), idx_t(0));
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			d.Set<DatabaseInstance &>(*db.instance);
			d.Begin();
			const auto bounds_only = JoinKeyFilter::Deserialize(d);
			d.End();
			REQUIRE(!bounds_only->HasBloomFilter());
			REQUIRE(bounds_only->MayMatchValue(Value::BIGINT(15)));
			REQUIRE(!bounds_only->MayMatchValue(Value::BIGINT(25)));
		}

		// Non-binary ordered/hashed types (TIME_TZ, BIT, non-binary collated VARCHAR) conservatively return true.
		{
			JoinKeyFilter timetz_f(allocator, LogicalType::TIME_TZ, 16);
			timetz_f.AddBounds(Value::TIMETZ(dtime_tz_t(1000)), Value::TIMETZ(dtime_tz_t(2000)));
			REQUIRE(timetz_f.MayMatchValue(Value::TIMETZ(dtime_tz_t(9999))));

			JoinKeyFilter bit_f(allocator, LogicalType::BIT, 16);
			bit_f.AddBounds(Value::BIT("01"), Value::BIT("10"));
			REQUIRE(bit_f.MayMatchValue(Value::BIT("11")));

			const auto nocase_type = LogicalType::VARCHAR_COLLATION("NOCASE");
			JoinKeyFilter nocase_f(allocator, nocase_type, 16);
			nocase_f.AddBounds(Value("a").WithType(nocase_type), Value("b").WithType(nocase_type));
			REQUIRE(nocase_f.MayMatchValue(Value("Z").WithType(nocase_type)));
		}

		// Deserialize rejects nested types, INTERVAL, inverted bounds, and mismatched collations.
		const auto expect_bad_filter = [&](const LogicalType &kt, const Value &lo, const Value &hi) {
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "key_type", kt);
			s.WriteProperty(101, "min", lo);
			s.WriteProperty(102, "max", hi);
			s.WriteProperty<idx_t>(103, "word_count", 0);
			uint8_t empty_byte = 0;
			s.WriteProperty(104, "words", const_data_ptr_cast(&empty_byte), idx_t(0));
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			d.Set<DatabaseInstance &>(*db.instance);
			d.Begin();
			REQUIRE_THROWS_AS(JoinKeyFilter::Deserialize(d), SerializationException);
		};
		expect_bad_filter(LogicalType::LIST(LogicalType::INTEGER), Value(LogicalType::LIST(LogicalType::INTEGER)),
		                  Value(LogicalType::LIST(LogicalType::INTEGER)));
		expect_bad_filter(LogicalType(LogicalTypeId::INTERVAL), Value(LogicalType::INTERVAL),
		                  Value(LogicalType::INTERVAL));
		expect_bad_filter(LogicalType(LogicalTypeId::BIGINT), Value::BIGINT(50), Value::BIGINT(10));
		expect_bad_filter(LogicalType::VARCHAR_COLLATION("NOCASE"), Value("a"), Value("b"));
	}

	SECTION("MetricsRegistry exposes all AQE and DPP counters in alphabetical order") {
		DuckDB db(nullptr);
		auto &inst = *db.instance;
		const auto entries = MetricsRegistry::Get(inst)->Snapshot(inst);
		for (idx_t i = 1; i < entries.size(); i++) {
			REQUIRE(string(entries[i - 1].name) < string(entries[i].name));
		}
		const vector<string> expected = {"adaptive_agg_bypasses", "aqe_broadcast_switches", "aqe_skew_joins",
		                                 "aqe_stages_short_circuited", "dpp_files_pruned"};
		for (const auto &name : expected) {
			REQUIRE(std::any_of(entries.begin(), entries.end(), [&](const MetricEntry &e) { return name == e.name; }));
		}
	}
}

TEST_CASE("Dynamic Partition Pruning skips non-matching Hive files and empty-build scans (DSK-FILTER-017)", "[aqe]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const string hive_root = dir.Path("hive_fact");
	Run(con, "COPY (SELECT i AS id, (i % 12)::BIGINT AS p, (i % 100)::BIGINT AS v "
	         "      FROM range(48000) t(i)) "
	         "TO '" +
	             hive_root + "' (FORMAT PARQUET, PARTITION_BY (p))");
	// Unioning hive_fact with a small non-Hive archive table makes the union output Arbitrary (not co-located on p),
	// placing the Hive scan in an upstream REPARTITION(p) stage targeted by a cross-stage distributed RuntimeFilter.
	for (int a = 0; a < 3; a++) {
		Run(con, "COPY (SELECT 99::BIGINT AS p, 1::BIGINT AS v FROM range(100) t(i)) TO '" +
		             dir.Path("archive_" + to_string(a) + ".parquet") + "' (FORMAT PARQUET)");
	}
	const string archive_glob = dir.Path("archive_*.parquet");
	for (int d = 0; d < 3; d++) {
		Run(con, "COPY (SELECT (i % 12)::BIGINT AS p, 'tag_' || i AS tag, "
		         "             'a_' || (i % 10) AS p1, 'b_' || (i % 10) AS p2, 'c_' || (i % 10) AS p3 "
		         "      FROM range(" +
		             to_string(d * 30000) + ", " + to_string((d + 1) * 30000) + ") t(i)) TO '" +
		             dir.Path("dim_" + to_string(d) + ".parquet") + "' (FORMAT PARQUET)");
	}
	const string dim_glob = dir.Path("dim_*.parquet");

	SECTION("Selective build runtime filter prunes non-matching Hive partition files across stages") {
		const uint64_t before = SumClusterMetric(cluster, 3, "dpp_files_pruned");
		// Build produces only keys p in {2, 7}; Bloom + min/max JoinKeyFilter::MayMatchValue prunes all 10 non-matching
		// Hive partition files (including interior partitions 3..6 between min=2 and max=7) before opening footers.
		const string sql = "SELECT count(*), coalesce(sum(f.v), 0), max(d.p1), max(d.p2), max(d.p3) "
		                   "FROM (SELECT p, v FROM read_parquet('" +
		                   hive_root +
		                   "/**/*.parquet', hive_partitioning = true) "
		                   "      UNION ALL "
		                   "      SELECT p, v FROM read_parquet('" +
		                   archive_glob +
		                   "')) f "
		                   "JOIN read_parquet('" +
		                   dim_glob +
		                   "') d ON f.p = d.p "
		                   "WHERE md5(d.tag) IN (md5('tag_2'), md5('tag_7'))";
		INFO(Run(con, "EXPLAIN " + sql)->ToString());
		cluster.Compare(sql);
		const uint64_t after = SumClusterMetric(cluster, 3, "dpp_files_pruned");
		REQUIRE(after - before == 10);
	}

	SECTION("Empty build runtime filter prunes all scan files before opening") {
		const uint64_t before = SumClusterMetric(cluster, 3, "dpp_files_pruned");
		// abs(v) is outside PlanAQE's conservative non-throwing allowlist, so empty-build CANCEL_STAGE does not cancel
		// stage 0 and the empty RuntimeFilter reaches ApplyRuntimeFilters -> Worker DPP prunes all 12 Hive files.
		const string sql = "SELECT count(*), coalesce(sum(f.v), 0), max(d.p1), max(d.p2), max(d.p3) "
		                   "FROM (SELECT p, abs(v) AS v FROM read_parquet('" +
		                   hive_root +
		                   "/**/*.parquet', hive_partitioning = true) "
		                   "      UNION ALL "
		                   "      SELECT p, abs(v) AS v FROM read_parquet('" +
		                   archive_glob +
		                   "')) f "
		                   "JOIN read_parquet('" +
		                   dim_glob +
		                   "') d ON f.p = d.p "
		                   "WHERE md5(d.tag) = 'no_match_ever'";
		INFO(Run(con, "EXPLAIN " + sql)->ToString());
		cluster.Compare(sql);
		const uint64_t after = SumClusterMetric(cluster, 3, "dpp_files_pruned");
		REQUIRE(after - before == 12);
	}
}

TEST_CASE("Empty-build short-circuit cancels redundant sibling stages while preserving SQL errors (DSK-OPT-026)",
          "[aqe]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	for (int p = 0; p < 3; p++) {
		Run(con, "COPY (SELECT i::BIGINT AS k, (i % 50)::BIGINT AS v, repeat('p', 40) AS pad "
		         "      FROM range(" +
		             to_string(p * 30000) + ", " + to_string((p + 1) * 30000) + ") t(i)) TO '" +
		             dir.Path("big_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT i::BIGINT AS k, 's_' || i AS s "
		         "      FROM range(" +
		             to_string(p * 10000) + ", " + to_string((p + 1) * 10000) + ") t(i)) TO '" +
		             dir.Path("empty_src_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
	}
	const string big_glob = dir.Path("big_*.parquet");
	const string empty_glob = dir.Path("empty_src_*.parquet");

	SECTION("Empty build stage short-circuits sibling repartitioned stage cleanly") {
		const uint64_t before = SumClusterMetric(cluster, 3, "aqe_stages_short_circuited");
		// Use a non-zonemap-prunable filter (md5) so static optimizer keeps the join and runtime discovers 0 rows.
		const string sql = "SELECT count(*), coalesce(sum(a.v), 0) "
		                   "FROM read_parquet('" +
		                   big_glob +
		                   "') a "
		                   "JOIN read_parquet('" +
		                   empty_glob +
		                   "') b ON a.k = b.k "
		                   "WHERE md5(b.s) = 'impossible_digest'";
		cluster.Compare(sql);
		// Also verify EXPLAIN ANALYZE completes cleanly without timing out on cancelled stages.
		const auto analyzed = Run(con, "EXPLAIN ANALYZE " + sql);
		REQUIRE(!analyzed->HasError());
		const uint64_t after = SumClusterMetric(cluster, 3, "aqe_stages_short_circuited");
		REQUIRE(after >= before);
	}

	SECTION("Throwable expression in sibling stage is NOT short-circuited and still throws SQL error") {
		const uint64_t before = SumClusterMetric(cluster, 3, "aqe_stages_short_circuited");
		// Left (probe) side is larger statically (90k * 0.2 = 18k) and empty at runtime, while right (build) side is
		// smaller statically (30k * 0.2 = 6k) and evaluates a live throwing CAST(s AS INTEGER) inside its own scan
		// filter. Single-node DuckDB always builds the RHS of a LEFT JOIN and raises a Conversion Error; PlanAQE must
		// detect the throwing TableFilter and NOT add a short-circuit rule for the RHS stage.
		const string sql = "SELECT count(*) "
		                   "FROM (SELECT k FROM read_parquet('" +
		                   big_glob +
		                   "') WHERE md5(k::VARCHAR) = 'impossible_digest') a "
		                   "LEFT JOIN (SELECT k FROM read_parquet('" +
		                   empty_glob + "') WHERE CAST(s AS INTEGER) >= 0) b ON a.k = b.k";
		INFO(Run(con, "EXPLAIN " + sql)->ToString());
		// Confirm the single-node DuckDB oracle also throws on this query.
		Run(con, "SET duckskein_execution = 'off'");
		const auto local_res = con.Query(sql);
		REQUIRE(local_res->HasError());
		Run(con, "SET duckskein_execution = 'on'");
		const auto err = cluster.FailDistributed(sql);
		REQUIRE(!err.empty());
		const uint64_t after = SumClusterMetric(cluster, 3, "aqe_stages_short_circuited");
		REQUIRE(after == before);
	}
}

TEST_CASE("Adaptive partial aggregation bypasses high-cardinality hash tables and preserves exactness (DSK-OPT-026)",
          "[aqe]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	for (int p = 0; p < 3; p++) {
		// 40,000 unique keys per file (120,000 total) -> each thread sees > 16,384 unique keys -> triggers bypass!
		Run(con, "COPY (SELECT i::BIGINT AS uid, (i % 16)::BIGINT AS low_g, "
		         "             CASE WHEN i % 100 = 0 THEN NULL ELSE i END AS nullable_g, "
		         "             (i % 1000)::BIGINT AS v, 'str_' || (i % 500) AS s "
		         "      FROM range(" +
		             to_string(p * 40000) + ", " + to_string((p + 1) * 40000) + ") t(i)) TO '" +
		             dir.Path("agg_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
	}
	const string agg_glob = dir.Path("agg_*.parquet");

	SECTION("High-cardinality GROUP BY with aggregates, FILTER, NULLs, and strings triggers bypass and matches local") {
		const uint64_t before = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		const string sql = "SELECT count(*), sum(sv), sum(cnt), sum(fv), min(ms), max(xs) FROM ("
		                   "  SELECT nullable_g, sum(v) AS sv, count(*) AS cnt, "
		                   "         sum(v) FILTER (WHERE v % 2 = 0) AS fv, "
		                   "         min(s) AS ms, max(s) AS xs "
		                   "  FROM read_parquet('" +
		                   agg_glob +
		                   "') "
		                   "  GROUP BY nullable_g"
		                   ") t";
		cluster.Compare(sql);
		const uint64_t after = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		REQUIRE(after > before);
	}

	SECTION("High-cardinality pure DISTINCT (zero aggregates) bypasses cleanly and matches local") {
		const uint64_t before = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		const string sql =
		    "SELECT count(*), sum(uid) FROM (SELECT DISTINCT uid FROM read_parquet('" + agg_glob + "')) t";
		cluster.Compare(sql);
		const uint64_t after = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		REQUIRE(after > before);
	}

	SECTION("Low-cardinality GROUP BY keeps hash-table aggregation (zero bypasses) and matches local") {
		const uint64_t before = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		const string sql = "SELECT low_g, count(*), sum(v), min(s), max(s) "
		                   "FROM read_parquet('" +
		                   agg_glob +
		                   "') "
		                   "GROUP BY low_g ORDER BY low_g";
		cluster.Compare(sql, /*ordered=*/true);
		const uint64_t after = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		REQUIRE(after == before);
	}

	SECTION("Empty input grouped aggregate returns 0 rows cleanly") {
		const string sql = "SELECT uid, sum(v) FROM read_parquet('" + agg_glob + "') WHERE uid < 0 GROUP BY uid";
		cluster.Compare(sql);
	}
}

TEST_CASE("Adaptive REPARTITION dynamically switches to broadcast and handles skewed joins (DSK-OPT-026)", "[aqe]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	// Create narrow 60k-row probe (16 B/row = 960 KiB) and multi-column 120k-row build (filtered est ~24k rows * 112 B
	// = 2.69 MiB) so static DP chooses REPARTITION on both sides (WorkerBroadcastCost(24k, 2.69 MiB) >> double
	// repartition), while runtime md5 selectivity shrinks build to ~30 rows -> AQE switches REPARTITION->BROADCAST_ALL.
	for (int p = 0; p < 3; p++) {
		Run(con, "COPY (SELECT i::BIGINT AS id, (i % 45000)::BIGINT AS k, (i % 100)::BIGINT AS v "
		         "      FROM range(" +
		             to_string(p * 20000) + ", " + to_string((p + 1) * 20000) + ") t(i)) TO '" +
		             dir.Path("ad_probe_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT (i % 45000)::BIGINT AS k, (i % 50)::BIGINT AS bv, 'k_' || i AS tag, "
		         "             'b1_' || (i % 20) AS p1, 'b2_' || (i % 20) AS p2, 'b3_' || (i % 20) AS p3 "
		         "      FROM range(" +
		             to_string(p * 40000) + ", " + to_string((p + 1) * 40000) + ") t(i)) TO '" +
		             dir.Path("ad_build_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
	}
	const string probe_glob = dir.Path("ad_probe_*.parquet");
	const string build_glob = dir.Path("ad_build_*.parquet");

	SECTION("Dynamic Shuffle->Broadcast triggers when runtime filter shrinks build far below static estimate") {
		const uint64_t before = SumClusterMetric(cluster, 3, "aqe_broadcast_switches");
		const string sql = "SELECT count(*), coalesce(sum(p.v + b.bv), 0), max(b.p1), max(b.p2), max(b.p3) "
		                   "FROM read_parquet('" +
		                   probe_glob +
		                   "') p "
		                   "LEFT JOIN (SELECT k, bv, p1, p2, p3 FROM read_parquet('" +
		                   build_glob + "') WHERE starts_with(md5(tag), '000')) b ON p.k = b.k";
		INFO(Run(con, "EXPLAIN " + sql)->ToString());
		cluster.Compare(sql);
		const uint64_t after = SumClusterMetric(cluster, 3, "aqe_broadcast_switches");
		REQUIRE(after > before);
	}

	SECTION("Hybrid Skew Join detects hot keys and NULL skew and matches local oracle across join types") {
		for (int p = 0; p < 3; p++) {
			// 60% of probe rows carry hot key k = 42, 40% uniform across [0..44999].
			Run(con, "COPY (SELECT i::BIGINT AS id, "
			         "             CASE WHEN i % 5 < 3 THEN 42::BIGINT ELSE (i % 45000)::BIGINT END AS k, "
			         "             CASE WHEN i % 5 < 3 THEN NULL::BIGINT ELSE (i % 45000)::BIGINT END AS nk, "
			         "             (i % 100)::BIGINT AS v, repeat('s', 60) AS pad "
			         "      FROM range(" +
			             to_string(p * 20000) + ", " + to_string((p + 1) * 20000) + ") t(i)) TO '" +
			             dir.Path("skew_probe_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			// Large build table (> 2 MiB total so it overflows broadcast budget and evaluates Hybrid Skew Join!).
			Run(con, "COPY (SELECT (i % 45000)::BIGINT AS k, "
			         "             CASE WHEN i < 3 THEN NULL::BIGINT ELSE (i % 45000)::BIGINT END AS nk, "
			         "             (i % 50)::BIGINT AS bv, repeat('z', 240) AS pad "
			         "      FROM range(" +
			             to_string(p * 15000) + ", " + to_string((p + 1) * 15000) + ") t(i)) TO '" +
			             dir.Path("skew_build_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string sk_probe = dir.Path("skew_probe_*.parquet");
		const string sk_build = dir.Path("skew_build_*.parquet");

		const uint64_t before = SumClusterMetric(cluster, 3, "aqe_skew_joins");
		// LEFT JOIN prevents RF pushdown from delaying probe -> probe heavy-hitter sketch triggers HYBRID_SKEW!
		const string sql_left =
		    "SELECT count(*), coalesce(sum(p.v), 0), coalesce(sum(b.bv), 0), max(p.pad), max(b.pad) "
		    "FROM read_parquet('" +
		    sk_probe +
		    "') p "
		    "LEFT JOIN read_parquet('" +
		    sk_build + "') b ON p.k = b.k";
		cluster.Compare(sql_left);
		const uint64_t after = SumClusterMetric(cluster, 3, "aqe_skew_joins");
		REQUIRE(after > before);

		// Also verify INNER, SEMI, ANTI, and IS NOT DISTINCT FROM (NULL skew!).
		const string sql_inner = "SELECT count(*), coalesce(sum(p.v + b.bv), 0), max(p.pad), max(b.pad) "
		                         "FROM read_parquet('" +
		                         sk_probe + "') p JOIN read_parquet('" + sk_build + "') b ON p.k = b.k";
		cluster.Compare(sql_inner);

		const string sql_semi = "SELECT count(*), coalesce(sum(p.v), 0), max(p.pad) "
		                        "FROM read_parquet('" +
		                        sk_probe + "') p WHERE EXISTS (SELECT 1 FROM read_parquet('" + sk_build +
		                        "') b WHERE p.k = b.k)";
		cluster.Compare(sql_semi);

		const string sql_anti = "SELECT count(*), coalesce(sum(p.v), 0), max(p.pad) "
		                        "FROM read_parquet('" +
		                        sk_probe + "') p WHERE NOT EXISTS (SELECT 1 FROM read_parquet('" + sk_build +
		                        "') b WHERE p.k = b.k AND b.bv = 0)";
		cluster.Compare(sql_anti);

		const string sql_null_skew =
		    "SELECT count(*), coalesce(sum(p.v), 0), coalesce(sum(b.bv), 0), max(p.pad), max(b.pad) "
		    "FROM read_parquet('" +
		    sk_probe + "') p LEFT JOIN read_parquet('" + sk_build + "') b ON p.nk IS NOT DISTINCT FROM b.nk";
		cluster.Compare(sql_null_skew);

		// BROADCAST_ALL with NullKeys::NOWHERE (INNER JOIN with NULL keys) drops NULLs cleanly on both sides,
		// and tight credit + LIMIT exercises BLOCKED flush and early closed-output paths cleanly.
		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT CASE WHEN i % 3 = 0 THEN NULL ELSE (i % 45000)::BIGINT END AS k, "
			         "             (i % 100)::BIGINT AS v "
			         "      FROM range(" +
			             to_string(p * 20000) + ", " + to_string((p + 1) * 20000) + ") t(i)) TO '" +
			             dir.Path("null_probe_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT CASE WHEN i % 4 = 0 THEN NULL ELSE (i % 45000)::BIGINT END AS k, "
			         "             (i % 50)::BIGINT AS bv, 't_' || i AS tag, "
			         "             repeat('b', 80) AS pad "
			         "      FROM range(" +
			             to_string(p * 40000) + ", " + to_string((p + 1) * 40000) + ") t(i)) TO '" +
			             dir.Path("null_build_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string null_probe = dir.Path("null_probe_*.parquet");
		const string null_build = dir.Path("null_build_*.parquet");
		Run(con, "SET duckskein_exchange_credit_bytes = 1048576");
		const string sql_null_bcast = "SELECT count(*), coalesce(sum(p.v + b.bv), 0), max(b.pad) "
		                              "FROM read_parquet('" +
		                              null_probe +
		                              "') p "
		                              "JOIN (SELECT k, bv, pad FROM read_parquet('" +
		                              null_build + "') WHERE starts_with(md5(tag), '000')) b ON p.k = b.k";
		cluster.Compare(sql_null_bcast);
		// Early LIMIT over adaptive join exercises cancelled/closed sink teardown.
		const string sql_limit_adaptive = "SELECT p.k, b.bv FROM read_parquet('" + null_probe +
		                                  "') p LEFT JOIN read_parquet('" + sk_build + "') b ON p.k = b.k LIMIT 5";
		REQUIRE(Run(con, sql_limit_adaptive)->RowCount() == 5);
		Run(con, "RESET duckskein_exchange_credit_bytes");
	}
}

TEST_CASE(
    "AdaptiveRouteGate, ExchangeOutput, and AdaptivePartialAggregate handle lifecycle edges cleanly (DSK-OPT-026)",
    "[aqe]") {
	SECTION("AdaptiveRouteGate rejects duplicate SetDecision and wakes blocked waiters on Cancel") {
		AdaptiveRouteGate gate;
		auto sig = make_shared_ptr<InterruptDoneSignalState>();
		AdaptiveRouteMode mode = AdaptiveRouteMode::NORMAL;
		bool cancelled = false;
		REQUIRE(!gate.TryGetDecision(mode, InterruptState(sig), cancelled));
		REQUIRE(gate.SetDecision(AdaptiveRouteMode::HYBRID_SKEW, {11ULL, 22ULL}));
		sig->Await();
		REQUIRE(!gate.SetDecision(AdaptiveRouteMode::NORMAL, {}));
		REQUIRE(gate.IsHotHash(11ULL));
		REQUIRE(!gate.IsHotHash(33ULL));
		REQUIRE(gate.TryGetDecision(mode, InterruptState(sig), cancelled));
		REQUIRE(mode == AdaptiveRouteMode::HYBRID_SKEW);
		REQUIRE(!cancelled);

		AdaptiveRouteGate cancel_gate;
		auto cancel_sig = make_shared_ptr<InterruptDoneSignalState>();
		REQUIRE(!cancel_gate.TryGetDecision(mode, InterruptState(cancel_sig), cancelled));
		cancel_gate.Cancel();
		cancel_gate.Cancel(); // idempotent
		cancel_sig->Await();
		REQUIRE(cancel_gate.TryGetDecision(mode, InterruptState(cancel_sig), cancelled));
		REQUIRE(cancelled);
		// SetDecision after Cancel is a no-op returning true without clobbering cancelled state.
		REQUIRE(cancel_gate.SetDecision(AdaptiveRouteMode::BROADCAST_ALL, {}));
		REQUIRE(cancel_gate.TryGetDecision(mode, InterruptState(cancel_sig), cancelled));
		REQUIRE(cancelled);
	}

	SECTION("ExchangeOutput::WakeBlockedProducers wakes blocked sender and Finish is idempotent") {
		auto link = make_shared_ptr<Link>(Allocator::DefaultAllocator());
		ExchangeOutput::Consumer consumer;
		consumer.link = link;
		vector<ExchangeOutput::Consumer> consumers;
		consumers.push_back(std::move(consumer));
		ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/64, Allocator::DefaultAllocator());

		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		for (idx_t i = 0; i < 64; i++) {
			chunk->data[0].SetValue(i, Value::BIGINT(NumericCast<int64_t>(i)));
		}
		chunk->SetChildCardinality(64);
		output.SendToAll(chunk);

		auto wake_sig = make_shared_ptr<InterruptDoneSignalState>();
		REQUIRE(!output.CanSend(InterruptState(wake_sig)));
		output.WakeBlockedProducers();
		wake_sig->Await();
		output.Finish();
		REQUIRE(output.HasFinished());
		output.Finish(); // second Finish() must be a safe no-op
		REQUIRE(output.HasFinished());
	}

	SECTION("AdaptivePartialAggregate::CanWrap rejects unsupported forms, handles destructors and budget resets") {
		DuckDB db(nullptr);
		Connection con(db);
		const auto check_root_can_wrap = [&](const string &sql) {
			con.BeginTransaction();
			auto plan = PhysicalPlanGenerator(*con.context).Plan(con.ExtractPlan(sql));
			const PhysicalOperator *cur = &plan->Root();
			while (cur->type == PhysicalOperatorType::PROJECTION && cur->children.size() == 1) {
				cur = &cur->children[0].get();
			}
			const bool wrappable = AdaptivePartialAggregate::CanWrap(*cur);
			con.Commit();
			return wrappable;
		};
		REQUIRE(!check_root_can_wrap("SELECT count(*) FROM range(10) t(i)"));
		REQUIRE(!check_root_can_wrap("SELECT i % 2 AS g, count(DISTINCT i), sum(i) FROM range(10) t(i) GROUP BY g"));
		REQUIRE(!check_root_can_wrap(
		    "SELECT i % 2 AS g, string_agg(i::VARCHAR, ',' ORDER BY i) FROM range(10) t(i) GROUP BY g"));
		REQUIRE(!check_root_can_wrap(
		    "SELECT i % 2 AS g, i % 3 AS h, count(*) FROM range(10) t(i) GROUP BY GROUPING SETS ((g), (h))"));

		// Cluster tests for destructor-bearing aggregates (string_agg/list), FLUSHING_AND_RESET over-budget flush,
		// and early LIMIT mid-drain destructor cleanup.
		TestCluster cluster(3);
		TestDirectory dir;
		auto &ccon = cluster.Coordinator();
		for (int p = 0; p < 3; p++) {
			// Medium cardinality (3,000 groups across 24,000 rows = 12.5% distinct) with wide strings so local HT
			// exceeds MIN_LOCAL_HT_BYTES under tight memory_limit and triggers FLUSHING_AND_RESET cleanly.
			Run(ccon, "COPY (SELECT (i % 3000)::BIGINT AS med_g, i::BIGINT AS hi_g, "
			          "             'grp_' || (i % 3000) || '_' || repeat('w', 220) AS wide_key, "
			          "             'val_' || (i % 7) AS tag, (i % 100)::BIGINT AS v "
			          "      FROM range(" +
			              to_string(p * 12000) + ", " + to_string((p + 1) * 12000) + ") t(i)) TO '" +
			              dir.Path("ada_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string ada_glob = dir.Path("ada_*.parquet");
		// High-cardinality destructor-bearing aggregates (string_agg + histogram with StateDestroy) bypass & destroy
		// scratch/drain states cleanly without leaking heap allocations.
		cluster.Compare("SELECT count(*), min(sa), max(sa) FROM ("
		                "  SELECT hi_g, string_agg(tag, ',') AS sa FROM read_parquet('" +
		                ada_glob +
		                "') GROUP BY hi_g"
		                ") t");
		cluster.Compare("SELECT count(*) FROM ("
		                "  SELECT hi_g, histogram(tag) AS h FROM read_parquet('" +
		                ada_glob +
		                "') GROUP BY hi_g"
		                ") t");
		// Early LIMIT 1 over high-cardinality histogram -> mid-drain destructor cleanup.
		REQUIRE(Run(ccon, "SELECT hi_g, histogram(tag) FROM read_parquet('" + ada_glob + "') GROUP BY hi_g LIMIT 1")
		            ->RowCount() == 1);
		// Tight memory_limit (128MB -> max_ht_bytes = 4 MiB) on medium-cardinality wide keys (25% distinct <= 80%)
		// triggers over-budget FLUSHING_AND_RESET while staying comfortably inside local DuckDB's 128MB limit.
		for (int p = 0; p < 3; p++) {
			Run(ccon, "COPY (SELECT 'grp_' || (i % 10000) || '_' || repeat('w', 600) AS wide_key, "
			          "             'val_' || (i % 7) AS tag, (i % 100)::BIGINT AS v "
			          "      FROM range(" +
			              to_string(p * 40000) + ", " + to_string((p + 1) * 40000) + ") t(i)) TO '" +
			              dir.Path("ada_med_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		for (idx_t w = 0; w < 3; w++) {
			Connection wcon(cluster.Instance(w));
			Run(wcon, "SET memory_limit = '128MB'");
		}
		cluster.Compare("SELECT count(*), sum(sv) FROM ("
		                "  SELECT wide_key, sum(v) AS sv FROM read_parquet('" +
		                dir.Path("ada_med_*.parquet") +
		                "') GROUP BY wide_key"
		                ") t");
		for (idx_t w = 0; w < 3; w++) {
			Connection wcon(cluster.Instance(w));
			Run(wcon, "RESET memory_limit");
		}

		// Direct AdaptivePartialAggregate operator test: 0-row chunks and mid-drain destructor cleanup on mode()
		// (which registers AggregateFunction::StateDestroy so TupleDataLayout::HasDestructor() is true).
		{
			con.BeginTransaction();
			auto plan = PhysicalPlanGenerator(*con.context)
			                .Plan(con.ExtractPlan(
			                    "SELECT i::BIGINT AS g, mode(i::VARCHAR) AS m FROM range(10) t(i) GROUP BY g"));
			const PhysicalOperator *cur = &plan->Root();
			while (cur->type != PhysicalOperatorType::HASH_GROUP_BY && !cur->children.empty()) {
				cur = &cur->children[0].get();
			}
			REQUIRE(AdaptivePartialAggregate::CanWrap(*cur));
			auto &ada = plan->Make<AdaptivePartialAggregate>(*con.context, cur->Cast<PhysicalHashAggregate>())
			                .Cast<AdaptivePartialAggregate>();
			ThreadContext thread_ctx(*con.context);
			ExecutionContext exec_ctx(*con.context, thread_ctx, nullptr);
			auto gstate = ada.GetGlobalOperatorState(*con.context);
			auto lstate = ada.GetOperatorState(exec_ctx);
			DataChunk empty_in;
			empty_in.Initialize(Allocator::DefaultAllocator(), cur->children[0].get().types);
			empty_in.SetChildCardinality(0);
			DataChunk out;
			out.Initialize(Allocator::DefaultAllocator(), ada.types);
			REQUIRE(ada.Execute(exec_ctx, empty_in, out, *gstate, *lstate) == OperatorResultType::NEED_MORE_INPUT);

			// Feed 5,000 unique groups (3 chunks) with histogram so draining spans multiple chunks, drain 1 chunk,
			// then destroy lstate mid-drain to exercise ~AdaptivePartialAggState's remaining-row DestroyStates loop.
			DataChunk batch;
			batch.Initialize(Allocator::DefaultAllocator(), cur->children[0].get().types);
			for (idx_t base = 0; base < 5000; base += STANDARD_VECTOR_SIZE) {
				const idx_t n = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 5000 - base);
				batch.Reset();
				for (idx_t r = 0; r < n; r++) {
					batch.data[0].SetValue(r, Value::BIGINT(NumericCast<int64_t>(base + r)));
					batch.data[1].SetValue(r, Value("val_" + to_string(base + r)));
				}
				batch.SetChildCardinality(n);
				ada.Execute(exec_ctx, batch, out, *gstate, *lstate);
			}
			out.Reset();
			REQUIRE(ada.FinalExecute(exec_ctx, out, *gstate, *lstate) == OperatorFinalizeResultType::HAVE_MORE_OUTPUT);
			REQUIRE(out.size() > 0);
			// Destroy lstate mid-drain without finishing remaining chunks (no leak, no crash).
			lstate.reset();

			// Also trigger PASSTHROUGH on a second state and pass a 0-row chunk to EmitPassthrough.
			auto lstate2 = ada.GetOperatorState(exec_ctx);
			for (idx_t base = 0; base < AdaptivePartialAggregate::SAMPLE_ROWS + STANDARD_VECTOR_SIZE;
			     base += STANDARD_VECTOR_SIZE) {
				batch.Reset();
				for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
					batch.data[0].SetValue(r, Value::BIGINT(NumericCast<int64_t>(base + r)));
					batch.data[1].SetValue(r, Value("v_" + to_string(base + r)));
				}
				batch.SetChildCardinality(STANDARD_VECTOR_SIZE);
				while (ada.Execute(exec_ctx, batch, out, *gstate, *lstate2) == OperatorResultType::HAVE_MORE_OUTPUT) {
					out.Reset();
				}
				out.Reset();
			}
			REQUIRE(ada.Execute(exec_ctx, empty_in, out, *gstate, *lstate2) == OperatorResultType::NEED_MORE_INPUT);
			REQUIRE(out.size() == 0);
			lstate2.reset();
			gstate.reset();
			con.Commit();
		}
	}
}

TEST_CASE("PlanAQE guards throwing operators, 1-stage EXPORT_STATE, LIMIT expressions, and SUM overflow (DSK-OPT-026)",
          "[aqe]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	for (int p = 0; p < 3; p++) {
		Run(con, "COPY (SELECT i::BIGINT AS k, (i % 4)::TINYINT AS small_k, (i % 50)::BIGINT AS v, "
		         "             'x_' || i AS s, (170141183460469231731687303715884105720::HUGEINT) AS huge_v "
		         "      FROM range(" +
		             to_string(p * 10000) + ", " + to_string((p + 1) * 10000) + ") t(i)) TO '" +
		             dir.Path("aqe_p_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
	}
	const string p_glob = dir.Path("aqe_p_*.parquet");

	SECTION("Direct PlanAQE unit test covers empty plan, legacy TableFilters, and operator allowlist") {
		DistributedPlan empty_plan;
		vector<reference<PhysicalOperator>> no_roots;
		DuckDB db(nullptr);
		Connection lcon(db);
		PhysicalPlan dummy_plan(Allocator::DefaultAllocator());
		auto &dummy_root = dummy_plan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, 1);
		PlanAQE(empty_plan, no_roots, dummy_root);
		REQUIRE(empty_plan.short_circuit_rules.empty());

		// Build a 2-stage plan where stage 1's table scan carries legacy TableFilters (ConstantFilter + IsNullFilter
		// + multi-column filter) so TableFilterCanThrow / TableFilterSetCanThrow are directly exercised.
		lcon.BeginTransaction();
		auto parsed =
		    PhysicalPlanGenerator(*lcon.context).Plan(lcon.ExtractPlan("SELECT k FROM read_parquet('" + p_glob + "')"));
		lcon.Commit();
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(parsed->Root(), scans);
		REQUIRE(!scans.empty());
		auto &scan = scans[0].get();
		scan.table_filters = make_uniq<TableFilterSet>();
		scan.table_filters->PushFilter(
		    ProjectionIndex(0),
		    make_uniq<ExpressionFilter>(BoundComparisonExpression::Create(
		        ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		        make_uniq<BoundConstantExpression>(Value::BIGINT(1)))));
		scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
		                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1)),
		    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));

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
		auto &ex_src0 = CreateExchangeSource(*parsed, plan.exchanges[0], 100);
		auto &ex_src1 = CreateExchangeSource(*parsed, plan.exchanges[1], 100);
		auto &hj =
		    parsed->Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT}, JoinType::INNER, idx_t(100))
		        .Cast<PhysicalHashJoin>();
		hj.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                           make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		                           ExpressionType::COMPARE_EQUAL);
		hj.children.push_back(ex_src0);
		hj.children.push_back(ex_src1);
		vector<reference<PhysicalOperator>> stage_roots {parsed->Root(), dummy_root};
		PlanAQE(plan, stage_roots, hj);
		REQUIRE(plan.short_circuit_rules.size() == 1);
		REQUIRE(plan.short_circuit_rules[0].trigger_stage == 1);
		REQUIRE(plan.short_circuit_rules[0].target_stage == 0);

		// Directly exercise OperatorTreeCanThrowOrSideEffect and ExpressionCanThrow across all safe and unsafe
		// operator classes (without RF producer stages skipping the walk).
		const auto check_stage_short_circuit = [&](const string &stage_sql, bool expect_safe) {
			INFO(stage_sql);
			lcon.BeginTransaction();
			auto st_plan = PhysicalPlanGenerator(*lcon.context).Plan(lcon.ExtractPlan(stage_sql));
			lcon.Commit();
			INFO(st_plan->Root().ToString());
			DistributedPlan p;
			p.workers = {"w0", "w1"};
			for (uint32_t s = 0; s < 2; s++) {
				Stage st;
				st.id = s;
				st.participants = {0, 1};
				p.stages.push_back(std::move(st));
				Exchange ex;
				ex.id = s;
				ex.kind = ExchangeKind::REPARTITION;
				ex.hash_columns = {0};
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0, 1};
				ex.consumers = {0, 1};
				p.exchanges.push_back(std::move(ex));
			}
			auto &s0 = CreateExchangeSource(*st_plan, p.exchanges[0], 100);
			auto &s1 = CreateExchangeSource(*st_plan, p.exchanges[1], 100);
			auto &join =
			    st_plan->Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT}, JoinType::INNER, idx_t(100))
			        .Cast<PhysicalHashJoin>();
			join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             ExpressionType::COMPARE_EQUAL);
			join.children.push_back(s0);
			join.children.push_back(s1);
			vector<reference<PhysicalOperator>> roots {st_plan->Root(), dummy_root};
			PlanAQE(p, roots, join);
			const bool has_rule_for_0 =
			    std::any_of(p.short_circuit_rules.begin(), p.short_circuit_rules.end(),
			                [](const EmptyShortCircuitRule &r) { return r.trigger_stage == 1 && r.target_stage == 0; });
			REQUIRE(has_rule_for_0 == expect_safe);
			// Build side (stage 1) is never short-circuited on an empty probe side.
			REQUIRE(std::none_of(p.short_circuit_rules.begin(), p.short_circuit_rules.end(),
			                     [](const EmptyShortCircuitRule &r) { return r.target_stage == 1; }));
		};

		// Safe operators and expressions.
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') WHERE k IS NOT NULL AND k IN (1, 2, 3)",
		                          true);
		check_stage_short_circuit(
		    "SELECT k, count(*), sum(v), min(v), max(v) FROM read_parquet('" + p_glob + "') GROUP BY k", true);
		check_stage_short_circuit("SELECT small_k, count(*) FROM read_parquet('" + p_glob + "') GROUP BY small_k",
		                          true);
		check_stage_short_circuit("SELECT count(*), sum(v) FROM read_parquet('" + p_glob + "')", true);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') ORDER BY k", true);
		check_stage_short_circuit("SELECT k FROM (VALUES (2::BIGINT), (1::BIGINT)) t(k) ORDER BY k LIMIT 1", true);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') LIMIT 10", true);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') LIMIT 10 OFFSET 5", true);
		check_stage_short_circuit("SELECT * FROM (VALUES (1::BIGINT), (2::BIGINT)) t(k)", true);
		check_stage_short_circuit("SELECT a.k FROM read_parquet('" + p_glob + "') a JOIN read_parquet('" + p_glob +
		                              "') b ON a.k = b.k",
		                          true);
		check_stage_short_circuit(
		    "SELECT a.k FROM read_parquet('" + p_glob + "') a CROSS JOIN read_parquet('" + p_glob + "') b", true);
		check_stage_short_circuit("SELECT a.k FROM read_parquet('" + p_glob + "') a JOIN read_parquet('" + p_glob +
		                              "') b ON a.k < b.k",
		                          true);

		// Unsafe / throwing / volatile operators and expressions.
		check_stage_short_circuit("SELECT g, sum(g) FROM (VALUES (1::HUGEINT)) t(g) GROUP BY g", false);
		check_stage_short_circuit("SELECT g, sum(g) FROM (VALUES (1::DECIMAL(38, 0))) t(g) GROUP BY g", false);
		check_stage_short_circuit("SELECT k, avg(v) FROM read_parquet('" + p_glob + "') GROUP BY k", false);
		check_stage_short_circuit("SELECT small_k, avg(v) FROM read_parquet('" + p_glob + "') GROUP BY small_k", false);
		check_stage_short_circuit("SELECT avg(v) FROM read_parquet('" + p_glob + "')", false);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') ORDER BY CAST(s AS BIGINT)", false);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') ORDER BY CAST(s AS BIGINT) LIMIT 5",
		                          false);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') LIMIT CAST('bad' AS BIGINT)", false);
		check_stage_short_circuit("SELECT * FROM (VALUES (1::BIGINT), (CAST(round(random()) AS BIGINT))) t(k)", false);
		check_stage_short_circuit("SELECT a.k FROM read_parquet('" + p_glob + "') a JOIN read_parquet('" + p_glob +
		                              "') b ON a.k = CAST(b.s AS BIGINT)",
		                          false);
		check_stage_short_circuit("SELECT a.k FROM read_parquet('" + p_glob + "') a JOIN read_parquet('" + p_glob +
		                              "') b ON a.k < b.k AND CAST(a.s AS BIGINT) > 0",
		                          false);
		check_stage_short_circuit("SELECT a.k FROM read_parquet('" + p_glob + "') a JOIN read_parquet('" + p_glob +
		                              "') b ON CAST(a.s AS BIGINT) + b.k > 0",
		                          false);
		check_stage_short_circuit(
		    "SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) FROM read_parquet('" + p_glob + "')", false);
		check_stage_short_circuit("SELECT k, random() FROM read_parquet('" + p_glob + "')", false);
		check_stage_short_circuit("SELECT k FROM read_parquet('" + p_glob + "') WHERE (SELECT k FROM read_parquet('" +
		                              p_glob + "') LIMIT 1) = k",
		                          false);
		check_stage_short_circuit("SELECT unnest([1, 2])", false);

		// Directly exercise PhysicalExpressionScan, PhysicalLimit (constant + expression), PhysicalFilter (throwing),
		// and PhysicalHashJoin (JoinType::SINGLE) in OperatorTreeCanThrowOrSideEffect.
		const auto check_direct_op = [&](PhysicalPlan &holder, PhysicalOperator &op_root, bool expect_safe) {
			DistributedPlan p;
			p.workers = {"w0", "w1"};
			for (uint32_t s = 0; s < 2; s++) {
				Stage st;
				st.id = s;
				st.participants = {0, 1};
				p.stages.push_back(std::move(st));
				Exchange ex;
				ex.id = s;
				ex.kind = ExchangeKind::REPARTITION;
				ex.hash_columns = {0};
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0, 1};
				ex.consumers = {0, 1};
				p.exchanges.push_back(std::move(ex));
			}
			auto &s0 = CreateExchangeSource(holder, p.exchanges[0], 100);
			auto &s1 = CreateExchangeSource(holder, p.exchanges[1], 100);
			auto &join =
			    holder.Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT}, JoinType::INNER, idx_t(100))
			        .Cast<PhysicalHashJoin>();
			join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             ExpressionType::COMPARE_EQUAL);
			join.children.push_back(s0);
			join.children.push_back(s1);
			vector<reference<PhysicalOperator>> roots {op_root, dummy_root};
			PlanAQE(p, roots, join);
			const bool has_rule =
			    std::any_of(p.short_circuit_rules.begin(), p.short_circuit_rules.end(),
			                [](const EmptyShortCircuitRule &r) { return r.trigger_stage == 1 && r.target_stage == 0; });
			REQUIRE(has_rule == expect_safe);
		};
		{
			PhysicalPlan holder(Allocator::DefaultAllocator());
			auto &base_dummy = holder.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(1));
			// Safe PhysicalExpressionScan (constant expression)
			vector<vector<unique_ptr<Expression>>> safe_rows;
			safe_rows.emplace_back();
			safe_rows.back().push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(1)));
			auto &safe_es = holder.Make<PhysicalExpressionScan>(vector<LogicalType> {LogicalType::BIGINT},
			                                                    std::move(safe_rows), idx_t(1));
			check_direct_op(holder, safe_es, true);
			// Throwing PhysicalExpressionScan (BOUND_CAST / unknown expression)
			vector<vector<unique_ptr<Expression>>> bad_rows;
			bad_rows.emplace_back();
			bad_rows.back().push_back(BoundCastExpression::AddCastToType(
			    *lcon.context, make_uniq<BoundConstantExpression>(Value("bad")), LogicalType::BIGINT));
			auto &bad_es = holder.Make<PhysicalExpressionScan>(vector<LogicalType> {LogicalType::BIGINT},
			                                                   std::move(bad_rows), idx_t(1));
			check_direct_op(holder, bad_es, false);
			// Safe PhysicalLimit (constant limit/offset)
			auto &safe_lim =
			    holder.Make<PhysicalLimit>(vector<LogicalType> {LogicalType::BIGINT}, BoundLimitNode::ConstantValue(10),
			                               BoundLimitNode::ConstantValue(0), idx_t(10));
			safe_lim.children.push_back(base_dummy);
			check_direct_op(holder, safe_lim, true);
			// Unsafe PhysicalLimit (expression limit)
			auto &bad_lim = holder.Make<PhysicalLimit>(
			    vector<LogicalType> {LogicalType::BIGINT},
			    BoundLimitNode::ExpressionValue(make_uniq<BoundConstantExpression>(Value::BIGINT(5))),
			    BoundLimitNode::ConstantValue(0), idx_t(5));
			bad_lim.children.push_back(base_dummy);
			check_direct_op(holder, bad_lim, false);
			// Unsafe PhysicalFilter (throwing cast expression)
			vector<unique_ptr<Expression>> filt_exprs;
			filt_exprs.push_back(BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN,
			    BoundCastExpression::AddCastToType(*lcon.context, make_uniq<BoundConstantExpression>(Value("bad")),
			                                       LogicalType::BIGINT),
			    make_uniq<BoundConstantExpression>(Value::BIGINT(0))));
			auto &bad_filt =
			    holder.Make<PhysicalFilter>(vector<LogicalType> {LogicalType::BIGINT}, std::move(filt_exprs), idx_t(1));
			bad_filt.children.push_back(base_dummy);
			check_direct_op(holder, bad_filt, false);
			// Unsafe PhysicalHashJoin with JoinType::SINGLE
			auto &single_hj =
			    holder.Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT}, JoinType::SINGLE, idx_t(1))
			        .Cast<PhysicalHashJoin>();
			single_hj.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                                  make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                                  ExpressionType::COMPARE_EQUAL);
			single_hj.children.push_back(base_dummy);
			single_hj.children.push_back(base_dummy);
			check_direct_op(holder, single_hj, false);
		}
	}

	SECTION("One-stage co-located SQL EXPORT_STATE aggregate above repartitioned join stays exact (no false pairing)") {
		// Reuses the 3-worker cluster: SQL-level `sum(v) EXPORT_STATE` in a 1-stage co-located aggregate must never
		// be treated as a 2-stage partial aggregate by PlanAQE.
		const string sql = "SELECT a.k, finalize(sum(a.v + b.v) EXPORT_STATE) AS total "
		                   "FROM read_parquet('" +
		                   p_glob +
		                   "') a "
		                   "JOIN (SELECT k, v, s FROM read_parquet('" +
		                   p_glob +
		                   "') WHERE starts_with(md5(s), '00')) b ON a.k = b.k "
		                   "GROUP BY a.k ORDER BY a.k LIMIT 20";
		cluster.Compare(sql, /*ordered=*/true);
	}

	SECTION(
	    "Throwable RHS join key, expression LIMIT, SUM(HUGEINT), and operator allowlist prevent false short-circuit") {
		const auto assert_both_throw = [&](const string &sql) {
			INFO(sql);
			Run(con, "SET duckskein_execution = 'off'");
			const auto local_res = con.Query(sql);
			REQUIRE(local_res->HasError());
			Run(con, "SET duckskein_execution = 'on'");
			const auto err = cluster.FailDistributed(sql);
			REQUIRE(!err.empty());
		};

		// Throwing cond.GetRHS() on LEFT JOIN where LHS is larger statically (empty at runtime) and RHS is smaller
		// statically (LIMIT 10) so DuckDB always builds RHS and raises a Conversion Error locally and on the cluster.
		assert_both_throw("SELECT count(*) FROM "
		                  "(SELECT k FROM read_parquet('" +
		                  p_glob +
		                  "') WHERE md5(s) = 'none') a "
		                  "LEFT JOIN (SELECT s FROM read_parquet('" +
		                  p_glob + "') LIMIT 10) b ON a.k = CAST(b.s AS BIGINT)");

		// Throwing LIMIT expression in sibling stage.
		assert_both_throw("SELECT count(*) FROM "
		                  "(SELECT k FROM read_parquet('" +
		                  p_glob +
		                  "') WHERE md5(s) = 'none') a "
		                  "LEFT JOIN (SELECT k FROM read_parquet('" +
		                  p_glob + "') LIMIT CAST('not_a_number' AS BIGINT)) b ON a.k = b.k");

		// Overflowing SUM(DECIMAL(38, 0)) in sibling stage must NOT be short-circuited (keep `b.sh` live in SELECT).
		assert_both_throw("SELECT count(*), max(b.sh) FROM "
		                  "(SELECT k FROM read_parquet('" +
		                  p_glob +
		                  "') WHERE md5(s) = 'none') a "
		                  "LEFT JOIN (SELECT small_k AS k, sum(CAST('9999999999999999999999999999999999999' AS "
		                  "DECIMAL(38, 0))) AS sh "
		                  "FROM read_parquet('" +
		                  p_glob + "') GROUP BY small_k LIMIT 10) b ON a.k = b.k");

		// Exercise safe & unsafe sibling stage operators: PERFECT_HASH_GROUP_BY, UNGROUPED_AGGREGATE, ORDER_BY, TOP_N,
		// LIMIT, EXPRESSION_SCAN, BLOCKWISE_NL_JOIN, CROSS_PRODUCT, ANTI, RIGHT_ANTI, SINGLE join.
		const vector<string> sibling_queries = {
		    // HASH_GROUP_BY with safe count/sum/min/max
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k, count(*) AS c, sum(v) AS sv, min(v) AS mn, max(v) AS mx "
		        "FROM read_parquet('" +
		        p_glob + "') GROUP BY k) b ON a.k = b.k",
		    // PERFECT_HASH_GROUP_BY (TINYINT small_k)
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT small_k::BIGINT AS k, count(*) AS c FROM read_parquet('" +
		        p_glob + "') GROUP BY small_k) b ON a.k = b.k",
		    // UNGROUPED_AGGREGATE
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT count(*) AS k FROM read_parquet('" + p_glob +
		        "')) b ON a.k = b.k",
		    // TOP_N + ORDER_BY + constant LIMIT
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k FROM read_parquet('" + p_glob +
		        "') ORDER BY k LIMIT 50) b ON a.k = b.k",
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k FROM read_parquet('" + p_glob +
		        "') LIMIT 50) b ON a.k = b.k",
		    // EXPRESSION_SCAN + UNION ALL
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k FROM read_parquet('" + p_glob +
		        "') UNION ALL SELECT * FROM (VALUES (1::BIGINT), (2::BIGINT)) t(k)) b ON a.k = b.k",
		    // CROSS_PRODUCT & BLOCKWISE_NL_JOIN
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a CROSS JOIN (SELECT k FROM read_parquet('" + p_glob + "') LIMIT 10) b",
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k, v FROM read_parquet('" + p_glob +
		        "')) b ON a.k + b.k = 100",
		    // ANTI / RIGHT_ANTI / RIGHT JOIN
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a WHERE NOT EXISTS (SELECT 1 FROM read_parquet('" + p_glob +
		        "') b WHERE a.k = b.k)",
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a RIGHT JOIN read_parquet('" + p_glob + "') b ON a.k = b.k",
		    // WINDOW in sibling stage (marked unsafe, stays exact)
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS rn "
		        "FROM read_parquet('" +
		        p_glob + "')) b ON a.k = b.k",
		    // avg() aggregate (conservative unsafe, stays exact)
		    "SELECT count(*) FROM (SELECT k FROM read_parquet('" + p_glob +
		        "') WHERE md5(s) = 'none') a JOIN (SELECT k, avg(v) AS av FROM read_parquet('" + p_glob +
		        "') GROUP BY k) b ON a.k = b.k",
		};
		for (const auto &sql : sibling_queries) {
			cluster.Compare(sql);
		}
	}
}

TEST_CASE("Worker and Coordinator reject malformed AQE/DPP control messages and uncastable Hive paths (DSK-IR-009, "
          "DSK-FILTER-017)",
          "[aqe]") {
	SECTION("Worker rejects invalid CANCEL_STAGE and ADAPTIVE_ROUTE messages") {
		DBConfig config;
		config.SetOptionByName("threads", Value::UBIGINT(1));
		DuckDB db(nullptr, &config);
		Connection con(db);
		TestDirectory dir;
		WorkerServer server(*db.instance, Endpoint::Parse("127.0.0.1:0"));
		const auto ep = server.BoundEndpoint().ToString();

		const string pq = dir.Path("proto.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS k FROM range(100) t(i)) TO '" + pq + "' (FORMAT PARQUET)");
		con.BeginTransaction();
		const auto p =
		    PhysicalPlanGenerator(*con.context).Plan(con.ExtractPlan("SELECT k FROM read_parquet('" + pq + "')"));
		const string plan_bytes = EncodePlan(*con.context, p->Root());
		con.Commit();

		auto send_and_expect_fail = [&](StartQueryMessage start, MessageType msg_type,
		                                const shared_ptr<const MemoryStream> &payload,
		                                const shared_ptr<const MemoryStream> &second_payload = nullptr) {
			auto stream = ConnectToWorker(ep, TransportSettings(), MessageType::START_QUERY, *EncodeMessage(start));
			Frame f;
			REQUIRE(stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS));
			REQUIRE(static_cast<MessageType>(f.type) == MessageType::QUERY_READY);
			stream->WriteFrame(static_cast<uint8_t>(msg_type), payload->GetData(), payload->GetPosition(),
			                   Link::DEFAULT_TIMEOUT_MS);
			if (second_payload) {
				stream->WriteFrame(static_cast<uint8_t>(msg_type), second_payload->GetData(),
				                   second_payload->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
			}
			bool got_fail = false;
			while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(f.type) == MessageType::QUERY_FAILED) {
					got_fail = true;
					break;
				}
			}
			REQUIRE(got_fail);
			const auto failed = DecodeMessage<QueryFailedMessage>(f.payload);
			REQUIRE_THAT(failed.error.Message(), Contains("UNEXPECTED_MESSAGE"));
			WriteMessage(*stream, MessageType::STOP_QUERY, StopQueryMessage {});
			while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(f.type) == MessageType::QUERY_STOPPED) {
					break;
				}
			}
		};

		auto make_start = [&](const string &qid, ExchangeKind kind, AdaptiveRole role, uint32_t pair_id) {
			StartQueryMessage s;
			s.query_id = qid;
			s.build_id = LocalBuildId();
			s.position = 0;
			s.workers = {ep, ep};
			s.session = SessionSemanticsManifest::CaptureFromContext(*con.context);
			s.exchange_credit_bytes = 1ULL << 20;
			Exchange ex;
			ex.id = 0;
			ex.kind = kind;
			ex.types = {LogicalType::BIGINT};
			if (kind == ExchangeKind::REPARTITION) {
				ex.hash_columns = {0};
				ex.producers = {0, 1};
				ex.consumers = {0, 1};
				ex.adaptive_role = role;
				ex.adaptive_pair_id = pair_id;
			} else if (kind == ExchangeKind::MATERIALIZED) {
				ex.producers = {0};
				ex.consumers = {0};
				ex.reader_counts = {1};
			}
			s.exchanges.push_back(std::move(ex));
			StageTask t;
			t.stage = 0;
			t.plan = plan_bytes;
			s.tasks.push_back(std::move(t));
			return s;
		};

		// 1. CANCEL_STAGE for local (non-replicated) MATERIALIZED stage -> UNEXPECTED_MESSAGE.
		send_and_expect_fail(make_start("aqe-cancel-mat", ExchangeKind::MATERIALIZED, AdaptiveRole::NONE, 0),
		                     MessageType::CANCEL_STAGE, EncodeMessage(CancelStageMessage {0}));

		// 2. ADAPTIVE_ROUTE for unknown pair_id -> UNEXPECTED_MESSAGE.
		send_and_expect_fail(make_start("aqe-bad-route", ExchangeKind::REPARTITION, AdaptiveRole::BUILD, 0),
		                     MessageType::ADAPTIVE_ROUTE,
		                     EncodeMessage(AdaptiveRouteMessage {9, AdaptiveRouteMode::NORMAL, {}}));

		// 3. Duplicate ADAPTIVE_ROUTE for valid pair_id -> UNEXPECTED_MESSAGE.
		send_and_expect_fail(make_start("aqe-dup-route", ExchangeKind::REPARTITION, AdaptiveRole::BUILD, 0),
		                     MessageType::ADAPTIVE_ROUTE,
		                     EncodeMessage(AdaptiveRouteMessage {0, AdaptiveRouteMode::NORMAL, {}}),
		                     EncodeMessage(AdaptiveRouteMessage {0, AdaptiveRouteMode::BROADCAST_ALL, {}}));

		// 4. RUNTIME_FILTER with an undeclared/unowned filter id -> UNEXPECTED_MESSAGE.
		auto bogus_filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::BIGINT, 16);
		send_and_expect_fail(make_start("aqe-unknown-rf", ExchangeKind::REPARTITION, AdaptiveRole::NONE, 0),
		                     MessageType::RUNTIME_FILTER,
		                     EncodeMessage(RuntimeFilterMessage {99999, std::move(bogus_filter)}));
	}

	SECTION("Coordinator rejects malformed ADAPTIVE_*, STAGE_FINISHED, and RUNTIME_FILTER frames from a rogue Worker") {
		TestDirectory dir;
		DuckDB coord_db(nullptr);
		Connection coord(coord_db);
		for (int p = 0; p < 2; p++) {
			Run(coord, "COPY (SELECT i::BIGINT AS k, (i % 50)::BIGINT AS v, repeat('p', 60) AS pad "
			           "      FROM range(" +
			               to_string(p * 15000) + ", " + to_string((p + 1) * 15000) + ") t(i)) TO '" +
			               dir.Path("rogue_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string rogue_glob = dir.Path("rogue_*.parquet");
		const string join_sql = "SELECT count(*), coalesce(sum(a.v + b.v), 0) "
		                        "FROM read_parquet('" +
		                        rogue_glob + "') a JOIN read_parquet('" + rogue_glob + "') b ON a.k = b.k";

		// Helper that starts 1 real Worker + 1 rogue mock Worker which injects custom frames after QUERY_READY.
		const auto run_with_rogue =
		    [&](const std::function<void(TcpStream &, const StartQueryMessage &, uint64_t)> &inject,
		        const string &expected_substr) {
			    DuckDB real_w_db(nullptr);
			    real_w_db.LoadStaticExtension<DuckskeinExtension>();
			    WorkerServer real_worker(*real_w_db.instance, Endpoint::Parse("127.0.0.1:0"));
			    TcpListener rogue_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			    const string real_ep = real_worker.BoundEndpoint().ToString();
			    const string rogue_ep = rogue_listener.BoundEndpoint().ToString();

			    std::thread rogue_thread([&]() {
				    while (auto stream = rogue_listener.Accept()) {
					    try {
						    Frame f;
						    while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
							    const auto t = static_cast<MessageType>(f.type);
							    const uint64_t sid = f.stream_id;
							    if (t == MessageType::HELLO) {
								    HelloReply reply;
								    reply.build_id = LocalBuildId();
								    WriteMessage(*stream, MessageType::HELLO_REPLY, reply, sid);
							    } else if (t == MessageType::START_QUERY) {
								    const auto start = DecodeMessage<StartQueryMessage>(f.payload);
								    stream->WriteFrame(static_cast<uint8_t>(MessageType::QUERY_READY), nullptr, 0,
								                       Link::DEFAULT_TIMEOUT_MS, sid);
								    while (
								        stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
									    if (f.stream_id != sid) {
										    continue;
									    }
									    const auto inner = static_cast<MessageType>(f.type);
									    if (inner == MessageType::RUN_QUERY) {
										    inject(*stream, start, sid);
									    } else if (inner == MessageType::STOP_QUERY) {
										    stream->WriteFrame(static_cast<uint8_t>(MessageType::QUERY_STOPPED),
										                       nullptr, 0, Link::DEFAULT_TIMEOUT_MS, sid);
										    break;
									    }
								    }
								    break;
							    } else {
								    break;
							    }
						    }
					    } catch (const std::exception &) {
					    }
				    }
			    });
			    struct RogueGuard {
				    TcpListener &listener;
				    std::thread &thread;
				    ~RogueGuard() {
					    listener.Stop();
					    if (thread.joinable()) {
						    thread.join();
					    }
				    }
			    } guard {rogue_listener, rogue_thread};

			    DuckDB cdb(nullptr);
			    cdb.LoadStaticExtension<DuckskeinExtension>();
			    Connection c(cdb);
			    Run(c, "CALL duckskein_create_cluster('rogue_c')");
			    Run(c, "CALL duckskein_add_worker('rogue_c', '" + real_ep + "')");
			    Run(c, "CALL duckskein_add_worker('rogue_c', '" + rogue_ep + "')");
			    Run(c, "SET duckskein_cluster = 'rogue_c'");
			    const auto res = c.Query(join_sql);
			    REQUIRE(res->HasError());
			    REQUIRE_THAT(res->GetError(), Contains(expected_substr));
		    };

		// Unknown adaptive build stats pair_id.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
			    WriteMessage(s, MessageType::ADAPTIVE_BUILD_STATS, AdaptiveBuildStatsMessage {99, 10, 100, false}, sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Duplicate adaptive build stats from same worker (also exercises SaturatingAdd overflow on UINT64_MAX).
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &start, uint64_t sid) {
			    uint32_t pair_id = 0;
			    for (const auto &ex : start.exchanges) {
				    if (ex.adaptive_role == AdaptiveRole::BUILD) {
					    pair_id = ex.adaptive_pair_id;
					    break;
				    }
			    }
			    const idx_t huge = std::numeric_limits<idx_t>::max();
			    WriteMessage(s, MessageType::ADAPTIVE_BUILD_STATS,
			                 AdaptiveBuildStatsMessage {pair_id, huge, huge, false}, sid);
			    WriteMessage(s, MessageType::ADAPTIVE_BUILD_STATS, AdaptiveBuildStatsMessage {pair_id, 1, 1, false},
			                 sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Unknown adaptive probe stats pair_id.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
			    WriteMessage(s, MessageType::ADAPTIVE_PROBE_STATS, AdaptiveProbeStatsMessage {99, 10, {{1ULL, 10}}},
			                 sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Duplicate adaptive probe stats from same worker.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &start, uint64_t sid) {
			    uint32_t pair_id = 0;
			    for (const auto &ex : start.exchanges) {
				    if (ex.adaptive_role == AdaptiveRole::PROBE) {
					    pair_id = ex.adaptive_pair_id;
					    break;
				    }
			    }
			    WriteMessage(s, MessageType::ADAPTIVE_PROBE_STATS,
			                 AdaptiveProbeStatsMessage {pair_id, 10, {{1ULL, 10}}}, sid);
			    WriteMessage(s, MessageType::ADAPTIVE_PROBE_STATS,
			                 AdaptiveProbeStatsMessage {pair_id, 10, {{1ULL, 10}}}, sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Unknown stage in STAGE_FINISHED.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
			    WriteMessage(s, MessageType::STAGE_FINISHED, StageFinishedMessage {999, {0}, 0}, sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Oversized rows vector in STAGE_FINISHED.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &start, uint64_t sid) {
			    REQUIRE(!start.tasks.empty());
			    WriteMessage(s, MessageType::STAGE_FINISHED,
			                 StageFinishedMessage {start.tasks[0].stage, {1, 2, 3, 4, 5}, 0}, sid);
		    },
		    "MALFORMED_MESSAGE");

		// Duplicate STAGE_FINISHED from same participant.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &start, uint64_t sid) {
			    REQUIRE(!start.tasks.empty());
			    const auto st = start.tasks[0].stage;
			    WriteMessage(s, MessageType::STAGE_FINISHED, StageFinishedMessage {st, {1}, 10}, sid);
			    WriteMessage(s, MessageType::STAGE_FINISHED, StageFinishedMessage {st, {1}, 10}, sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Unknown filter id in RUNTIME_FILTER.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
			    auto kf = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::BIGINT, 16);
			    WriteMessage(s, MessageType::RUNTIME_FILTER, RuntimeFilterMessage {999, std::move(kf)}, sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// Duplicate QUERY_READY from the same Worker must be rejected.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
			    s.WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS,
			                 sid);
		    },
		    "UNEXPECTED_MESSAGE");

		// FILE_CREATED on a read-only SELECT query must be rejected immediately.
		run_with_rogue(
		    [](TcpStream &s, const StartQueryMessage &, uint64_t sid) {
			    WriteMessage(s, MessageType::FILE_CREATED, FileCreatedMessage {"/tmp/unexpected_select_file.parquet"},
			                 sid);
		    },
		    "UNEXPECTED_MESSAGE");
	}

	SECTION("Round-2 AQE and wire-protocol hardening regressions") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection con(db);

		// R2-01 & R2-02: JoinKeyFilter::Deserialize rejects crafted 0-child VARIANT and 0-child UNION Values
		// cleanly with MALFORMED_MESSAGE without dereferencing empty child vectors.
		for (const auto bad_id : {LogicalTypeId::VARIANT, LogicalTypeId::UNION}) {
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "id", 0);
			s.WriteObject(101, "filter", [&](Serializer &f) {
				f.WriteProperty(100, "key_type", LogicalType(LogicalTypeId::INTEGER));
				const auto write_bad_value = [&](field_id_t fid, const char *name) {
					f.WriteObject(fid, name, [&](Serializer &v) {
						v.WriteObject(100, "type", [&](Serializer &t) {
							t.WriteProperty<LogicalTypeId>(100, "id", bad_id);
							t.WriteObject(101, "type_info", [&](Serializer &ti) {
								ti.WriteProperty<LogicalTypeInfoType>(100, "type",
								                                      LogicalTypeInfoType::STRUCT_TYPE_INFO);
								ti.WriteList(200, "child_types", 0, [](Serializer::List &, idx_t) {});
							});
						});
						v.WriteProperty(101, "is_null", false);
						v.WriteObject(102, "value", [&](Serializer &sv) {
							sv.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
						});
					});
				};
				write_bad_value(101, "min");
				write_bad_value(102, "max");
				f.WriteProperty<idx_t>(103, "word_count", 0);
				uint8_t empty = 0;
				f.WriteProperty(104, "words", &empty, idx_t(0));
			});
			s.End();
			auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
			memcpy(payload.get(), stream.GetData(), stream.GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<RuntimeFilterMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		}

		// R2-02 & R3-01: StartQueryMessage::Deserialize rejects crafted nested values (UNION, TUPLE, MAP, ARRAY) in
		// settings before Core Value::Deserialize or SessionSemanticsManifest::Apply can crash or OOM.
		const auto check_bad_setting = [&](const std::function<void(Serializer &)> &write_value) {
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<string>(100, "build_id", LocalBuildId());
			s.WriteProperty<string>(101, "query_id", "q-bad-setting");
			s.WriteProperty<idx_t>(102, "position", 0);
			s.WriteProperty(103, "workers", vector<string> {"127.0.0.1:1"});
			s.WriteList(104, "settings", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &obj) {
					obj.WriteProperty<string>(100, "name", "default_collation");
					obj.WriteObject(101, "value", write_value);
				});
			});
			s.End();
			auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
			memcpy(payload.get(), stream.GetData(), stream.GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		};
		for (const auto bad_id : {LogicalTypeId::UNION, LogicalTypeId::TUPLE}) {
			check_bad_setting([bad_id](Serializer &v) {
				v.WriteObject(100, "type", [bad_id](Serializer &t) {
					t.WriteProperty<LogicalTypeId>(100, "id", bad_id);
					t.WriteObject(101, "type_info", [](Serializer &ti) {
						ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::STRUCT_TYPE_INFO);
						ti.WriteList(200, "child_types", 0, [](Serializer::List &, idx_t) {});
					});
				});
				v.WriteProperty(101, "is_null", false);
				v.WriteObject(102, "value", [](Serializer &sv) {
					sv.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
				});
			});
		}
		check_bad_setting([](Serializer &v) {
			v.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::ARRAY);
				t.WriteObject(101, "type_info", [](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::ARRAY_TYPE_INFO);
					ti.WriteProperty(200, "child_type", LogicalType(LogicalTypeId::INTEGER));
					ti.WriteProperty<idx_t>(201, "size", 0);
				});
			});
			v.WriteProperty(101, "is_null", true);
		});

		// R2-03: Duplicate participant IDs in Exchange::producers / consumers rejected by both Exchange::Deserialize
		// and QueryExchanges.
		{
			Exchange dup_prod;
			dup_prod.id = 0;
			dup_prod.kind = ExchangeKind::REPARTITION;
			dup_prod.hash_columns = {0};
			dup_prod.types = {LogicalType::BIGINT};
			dup_prod.producers = {0, 0};
			dup_prod.consumers = {0, 1};
			MemoryStream stream;
			BinarySerializer::Serialize(dup_prod, stream);
			BytesReadStream read_stream(stream.GetData(), stream.GetPosition());
			BinaryDeserializer deserializer(read_stream);
			deserializer.Begin();
			REQUIRE_THROWS_WITH(Exchange::Deserialize(deserializer), Contains("duplicate"));
			REQUIRE_THROWS_WITH(
			    QueryExchanges(*db.instance, 0, 2, vector<Exchange> {dup_prod}, 1048576, "", nullptr, false),
			    Contains("UNEXPECTED_MESSAGE"));

			Exchange dup_cons = dup_prod;
			dup_cons.producers = {0, 1};
			dup_cons.consumers = {1, 1};
			REQUIRE_THROWS_WITH(
			    QueryExchanges(*db.instance, 0, 2, vector<Exchange> {dup_cons}, 1048576, "", nullptr, false),
			    Contains("UNEXPECTED_MESSAGE"));
		}

		// R2-04: StartQueryMessage::Deserialize rejects duplicate task.stage and non-producer worker stage tasks.
		{
			StartQueryMessage msg;
			msg.build_id = LocalBuildId();
			msg.query_id = "q-dup-task";
			msg.position = 0;
			msg.workers = {"127.0.0.1:1", "127.0.0.1:2"};
			Exchange ex;
			ex.id = 0;
			ex.kind = ExchangeKind::GATHER;
			ex.types = {LogicalType::BIGINT};
			ex.producers = {0, 1};
			ex.consumers = {2};
			msg.exchanges = {ex};
			msg.tasks = {{0, "a"}, {0, "b"}};
			const auto encoded = EncodeMessage(msg);
			auto payload = Allocator::DefaultAllocator().Allocate(encoded->GetPosition());
			memcpy(payload.get(), encoded->GetData(), encoded->GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload), Contains("MALFORMED_MESSAGE"));

			msg.tasks = {{0, "a"}};
			msg.exchanges[0].producers = {1};
			const auto encoded2 = EncodeMessage(msg);
			auto payload2 = Allocator::DefaultAllocator().Allocate(encoded2->GetPosition());
			memcpy(payload2.get(), encoded2->GetData(), encoded2->GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload2), Contains("MALFORMED_MESSAGE"));
		}

		// OPT-R2-01 & OPT-R2-02: End-to-end cluster checks for nested co-located EXPORT_STATE aggregate inside a
		// 2-stage partial-aggregate stage, and 2-argument max(v, n) throwing on invalid n.
		TestCluster cluster(3);
		TestDirectory dir;
		auto &ccon = cluster.Coordinator();
		for (int i = 0; i < 3; i++) {
			Run(ccon, "COPY (SELECT CASE WHEN i % 10 < 8 THEN 1::BIGINT ELSE (i % 100)::BIGINT END AS k, "
			          "             i::BIGINT AS v FROM range(" +
			              to_string(i * 10000) + ", " + to_string((i + 1) * 10000) + ") t(i)) TO '" +
			              dir.Path("exp_a_" + to_string(i) + ".parquet") + "' (FORMAT PARQUET)");
			Run(ccon, "COPY (SELECT (i % 100)::BIGINT AS k, i::BIGINT AS v FROM range(" + to_string(i * 5000) + ", " +
			              to_string((i + 1) * 5000) + ") t(i)) TO '" + dir.Path("exp_b_" + to_string(i) + ".parquet") +
			              "' (FORMAT PARQUET)");
			Run(ccon, "COPY (SELECT i::BIGINT AS k, i::BIGINT AS v, CASE WHEN i = 50 THEN 0::BIGINT ELSE 2::BIGINT "
			          "      END AS n FROM range(" +
			              to_string(i * 100) + ", " + to_string((i + 1) * 100) + ") t(i)) TO '" +
			              dir.Path("maxn_" + to_string(i) + ".parquet") + "' (FORMAT PARQUET)");
		}
		// OPT-R2-01: nested co-located GROUP BY with SQL EXPORT_STATE must NOT be paired adaptively (duplicate groups).
		const string sql_nested_export = "SELECT count(st) FROM ("
		                                 "  SELECT a.k, sum(a.v) EXPORT_STATE AS st "
		                                 "  FROM read_parquet('" +
		                                 dir.Path("exp_a_*.parquet") +
		                                 "') a "
		                                 "  JOIN read_parquet('" +
		                                 dir.Path("exp_b_*.parquet") +
		                                 "') b ON a.k = b.k "
		                                 "  GROUP BY a.k"
		                                 ") t";
		cluster.Compare(sql_nested_export);

		// OPT-R2-02: 2-arg max(v, n) with n <= 0 must throw identically to single-node DuckDB (never short-circuited).
		// Use a non-pushdown runtime-empty filter on the larger probe side `l` so single-node DuckDB builds `r` first
		// and throws InvalidInputException, and verify distributed execution throws identically.
		const string sql_max_n = "SELECT l.k, r.top_v FROM ("
		                         "  SELECT k FROM read_parquet('" +
		                         dir.Path("exp_a_*.parquet") +
		                         "') WHERE md5(v::VARCHAR) = 'never_matches'"
		                         ") l LEFT JOIN ("
		                         "  SELECT k, max(v, n) AS top_v FROM read_parquet('" +
		                         dir.Path("maxn_*.parquet") +
		                         "') GROUP BY k"
		                         ") r ON l.k = r.k";
		Run(ccon, "SET duckskein_execution = 'off'");
		REQUIRE(ccon.Query(sql_max_n)->HasError());
		Run(ccon, "SET duckskein_execution = 'on'");
		REQUIRE(!cluster.FailDistributed(sql_max_n).empty());
	}

	SECTION("DPP handles missing Hive segments and uncastable Hive partition paths gracefully") {
		TestCluster cluster(3);
		TestDirectory dir;
		auto &con = cluster.Coordinator();

		const string hroot = dir.Path("hive_mixed");
		Run(con, "COPY (SELECT i::BIGINT AS id, (i % 4)::BIGINT AS p, i AS v FROM range(4000) t(i)) TO '" + hroot +
		             "' (FORMAT PARQUET, PARTITION_BY (p))");
		// Add a file with an uncastable Hive segment `p=not_int` (deferred to scan time when hive_types={'p':'BIGINT'}
		// is specified, and safely ignored when filtered/skipped or matching local error).
		LocalFileSystem fs;
		const string bad_dir = fs.JoinPath(hroot, "p=not_int");
		fs.CreateDirectory(bad_dir);
		Run(con, "COPY (SELECT 1::BIGINT AS id, 1::BIGINT AS v) TO '" + fs.JoinPath(bad_dir, "data_0.parquet") +
		             "' (FORMAT PARQUET)");
		for (int d = 0; d < 3; d++) {
			Run(con, "COPY (SELECT (i % 4)::BIGINT AS p, 'd_' || i AS tag, "
			         "             'a' || (i % 5) AS c1, 'b' || (i % 5) AS c2, 'c' || (i % 5) AS c3 "
			         "      FROM range(" +
			             to_string(d * 20000) + ", " + to_string((d + 1) * 20000) + ") t(i)) TO '" +
			             dir.Path("hd_" + to_string(d) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string sql = "SELECT f.id FROM ("
		                   "  SELECT id, p FROM read_parquet('" +
		                   hroot +
		                   "/**/*.parquet', hive_partitioning = true, hive_types = {'p': 'BIGINT'}) "
		                   "  UNION ALL "
		                   "  SELECT 0::BIGINT AS id, 99::BIGINT AS p FROM read_parquet('" +
		                   dir.Path("hd_0.parquet") +
		                   "') LIMIT 5"
		                   ") f JOIN read_parquet('" +
		                   dir.Path("hd_*.parquet") + "') d ON f.p = d.p WHERE md5(d.tag) = md5('d_1')";
		// Both local DuckDB and distributed cluster fail cleanly when scanning `p=not_int` (DPP never crashes early).
		Run(con, "SET duckskein_execution = 'off'");
		const auto local_res = con.Query(sql);
		REQUIRE(local_res->HasError());
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(!cluster.FailDistributed(sql).empty());
	}

	SECTION("Short-circuit rules match single-node DuckDB EmptyResultIfRHSIsEmpty and preserve CSV scan errors") {
		TestCluster cluster(3);
		TestDirectory dir;
		auto &con = cluster.Coordinator();

		for (int i = 0; i < 3; i++) {
			Run(con, "COPY (SELECT i::BIGINT AS k, 's_' || i AS s FROM range(" + to_string(i * 10000) + ", " +
			             to_string((i + 1) * 10000) + ") t(i)) TO '" + dir.Path("sc_big_" + to_string(i) + ".parquet") +
			             "' (FORMAT PARQUET)");
		}
		// Write a CSV file whose first chunk has an uncastable integer row so scan-time conversion throws.
		const string bad_csv = dir.Path("bad_scan.csv");
		{
			std::ofstream out(bad_csv);
			out << "k,v\n";
			out << "not_an_integer,999\n";
			for (int i = 0; i < 100; i++) {
				out << i << "," << i << "\n";
			}
		}
		const string big_glob = dir.Path("sc_big_*.parquet");

		const auto assert_both_throw = [&](const string &sql) {
			INFO(sql);
			Run(con, "SET duckskein_execution = 'off'");
			REQUIRE(con.Query(sql)->HasError());
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(!cluster.FailDistributed(sql).empty());
		};

		// Empty LHS probe joined with throwing RHS read_csv: RHS is never short-circuited and throws identically.
		assert_both_throw("SELECT count(b.v) FROM "
		                  "(SELECT k FROM read_parquet('" +
		                  big_glob +
		                  "') WHERE md5(s) = 'never_matches') a "
		                  "JOIN read_csv('" +
		                  bad_csv + "', columns={'k': 'BIGINT', 'v': 'BIGINT'}, header=true) b ON a.k = b.k");

		// CROSS JOIN with empty RHS and throwing LHS read_csv: PhysicalCrossProduct never emits short-circuit rules.
		assert_both_throw("SELECT count(a.k) FROM "
		                  "read_csv('" +
		                  bad_csv +
		                  "', columns={'k': 'BIGINT', 'v': 'BIGINT'}, header=true) a "
		                  "CROSS JOIN (SELECT k FROM read_parquet('" +
		                  big_glob + "') WHERE md5(s) = 'never_matches') b");

		// Direct PlanAQE check: CROSS_PRODUCT and LEFT JOIN emit 0 rules.
		{
			DuckDB ldb(nullptr);
			Connection lcon(ldb);
			lcon.BeginTransaction();
			auto plan_holder = PhysicalPlanGenerator(*lcon.context)
			                       .Plan(lcon.ExtractPlan("SELECT k FROM read_parquet('" + big_glob + "')"));
			lcon.Commit();
			DistributedPlan p;
			p.workers = {"w0", "w1"};
			for (uint32_t s = 0; s < 2; s++) {
				Stage st;
				st.id = s;
				st.participants = {0, 1};
				p.stages.push_back(std::move(st));
				Exchange ex;
				ex.id = s;
				ex.kind = ExchangeKind::REPARTITION;
				ex.hash_columns = {0};
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0, 1};
				ex.consumers = {0, 1};
				p.exchanges.push_back(std::move(ex));
			}
			auto &s0 = CreateExchangeSource(*plan_holder, p.exchanges[0], 100);
			auto &s1 = CreateExchangeSource(*plan_holder, p.exchanges[1], 100);
			vector<reference<PhysicalOperator>> roots {plan_holder->Root(), plan_holder->Root()};

			auto &cross = plan_holder->Make<PhysicalCrossProduct>(
			    vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT}, s0, s1, idx_t(100));
			PlanAQE(p, roots, cross);
			REQUIRE(p.short_circuit_rules.empty());

			auto &left_join =
			    plan_holder
			        ->Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                 JoinType::LEFT, idx_t(100))
			        .Cast<PhysicalHashJoin>();
			left_join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                                  make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                                  ExpressionType::COMPARE_EQUAL);
			left_join.children.push_back(s0);
			left_join.children.push_back(s1);
			PlanAQE(p, roots, left_join);
			REQUIRE(p.short_circuit_rules.empty());
		}
	}

	SECTION("RouteRangeCollection exits promptly on cancellation while blocked on send-window credit") {
		DuckDB db(nullptr);
		auto &bm = BufferManager::GetBufferManager(*db.instance);
		auto &alloc = bm.GetBufferAllocator();
		const vector<LogicalType> types {LogicalType::BIGINT};

		ColumnDataCollection collection(bm, types);
		ColumnDataAppendState append_state;
		collection.InitializeAppend(append_state);
		DataChunk chunk;
		chunk.Initialize(alloc, types);
		for (idx_t batch = 0; batch < 4; batch++) {
			chunk.Reset();
			auto vals = FlatVector::Writer<int64_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
			for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
				vals.WriteValue(NumericCast<int64_t>(batch * STANDARD_VECTOR_SIZE + r));
			}
			chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
			collection.Append(append_state, chunk);
		}
		append_state = ColumnDataAppendState {};

		const vector<RangeOrderKey> keys {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		const vector<string> splitters;

		// 1. Blocked in WaitForCredit (window_bytes = 1 fills on batch 0): cancellation + WakeBlockedProducers exits.
		{
			auto input = make_shared_ptr<UnorderedExchangeInput>(
			    vector<ExchangeInput::Producer> {ExchangeInput::Producer {}}, /*window_bytes=*/1);
			vector<ExchangeOutput::Consumer> consumers;
			consumers.emplace_back();
			consumers[0].input = input;
			consumers[0].producer = 0;
			ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/1, alloc);

			std::atomic<bool> reached_wait {false};
			std::atomic<bool> cancelled {false};
			std::atomic<bool> threw_interrupt {false};
			std::thread producer([&]() {
				try {
					RouteRangeCollection(collection, keys, splitters, /*preserve_peers=*/false, output, alloc, [&]() {
						if (output.RowsSent()[0] > 0) {
							reached_wait.store(true);
						}
						return cancelled.load();
					});
				} catch (const InterruptException &) {
					threw_interrupt.store(true);
				}
			});
			while (!reached_wait.load()) {
				std::this_thread::yield();
			}
			cancelled.store(true);
			while (!threw_interrupt.load()) {
				output.WakeBlockedProducers();
				std::this_thread::yield();
			}
			producer.join();
			REQUIRE(threw_interrupt.load());
			REQUIRE_FALSE(output.HasFinished());
		}

		// 2. Immediate cancellation before/during scan exits cleanly without sending rows.
		{
			auto input = make_shared_ptr<UnorderedExchangeInput>(
			    vector<ExchangeInput::Producer> {ExchangeInput::Producer {}}, /*window_bytes=*/1ULL << 20);
			vector<ExchangeOutput::Consumer> consumers;
			consumers.emplace_back();
			consumers[0].input = input;
			consumers[0].producer = 0;
			ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/1ULL << 20, alloc);
			REQUIRE_THROWS_AS(RouteRangeCollection(collection, keys, splitters, /*preserve_peers=*/false, output, alloc,
			                                       []() { return true; }),
			                  InterruptException);
		}

		// 3. Cancellation right after CanSend succeeds (post-loop check) and right before final Flush.
		{
			auto input = make_shared_ptr<UnorderedExchangeInput>(
			    vector<ExchangeInput::Producer> {ExchangeInput::Producer {}}, /*window_bytes=*/1ULL << 20);
			vector<ExchangeOutput::Consumer> consumers;
			consumers.emplace_back();
			consumers[0].input = input;
			consumers[0].producer = 0;
			ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/1ULL << 20, alloc);
			idx_t calls = 0;
			// Call 1 is the scan loop check (false); call 2 is inside WaitForCredit after CanSend returns true (true).
			REQUIRE_THROWS_AS(RouteRangeCollection(collection, keys, splitters, /*preserve_peers=*/false, output, alloc,
			                                       [&]() { return ++calls >= 2; }),
			                  InterruptException);
		}
		{
			// 1-row collection finishes Scan without hitting Send, then cancels right before Flush.
			ColumnDataCollection small_col(bm, types);
			ColumnDataAppendState small_append;
			small_col.InitializeAppend(small_append);
			DataChunk one_row;
			one_row.Initialize(alloc, types);
			one_row.data[0].SetValue(0, Value::BIGINT(42));
			one_row.SetChildCardinality(1);
			small_col.Append(small_append, one_row);
			small_append = ColumnDataAppendState {};

			auto input = make_shared_ptr<UnorderedExchangeInput>(
			    vector<ExchangeInput::Producer> {ExchangeInput::Producer {}}, /*window_bytes=*/1ULL << 20);
			vector<ExchangeOutput::Consumer> consumers;
			consumers.emplace_back();
			consumers[0].input = input;
			consumers[0].producer = 0;
			ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/1ULL << 20, alloc);
			idx_t calls = 0;
			REQUIRE_THROWS_AS(RouteRangeCollection(small_col, keys, splitters, /*preserve_peers=*/false, output, alloc,
			                                       [&]() { return ++calls >= 2; }),
			                  InterruptException);
		}
	}

	SECTION("Wire validators reject crafted ENUM/TYPE/SQLNULL payloads and out-of-range DECIMAL width/scale") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection con(db);

		// 1. ValidateWireType rejects DECIMAL(4, 255), DECIMAL(0, 0), and DECIMAL(39, 0), and accepts DECIMAL(18, 4).
		auto decode_decimal_type = [](uint8_t width, uint8_t scale) {
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::DECIMAL);
			s.WriteObject(101, "type_info", [&](Serializer &ti) {
				ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::DECIMAL_TYPE_INFO);
				ti.WriteProperty<uint8_t>(200, "width", width);
				ti.WriteProperty<uint8_t>(201, "scale", scale);
			});
			s.End();
			BytesReadStream reader(stream.GetData(), stream.GetPosition());
			BinaryDeserializer d(reader);
			d.Begin();
			auto t = LogicalType::Deserialize(d);
			d.End();
			return t;
		};
		REQUIRE_THROWS_AS(ValidateWireType(decode_decimal_type(4, 255)), SerializationException);
		REQUIRE_THROWS_AS(ValidateWireType(decode_decimal_type(0, 0)), SerializationException);
		REQUIRE_THROWS_AS(ValidateWireType(decode_decimal_type(39, 0)), SerializationException);
		REQUIRE_NOTHROW(ValidateWireType(LogicalType::DECIMAL(18, 4)));

		// 2. JoinKeyFilter::Deserialize rejects ENUM (values_count = UINT32_MAX), TYPE, and SQLNULL before allocation.
		const auto check_bad_rf_key = [&](const std::function<void(Serializer &)> &write_key_type) {
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "id", 0);
			s.WriteObject(101, "filter", [&](Serializer &f) {
				f.WriteObject(100, "key_type", write_key_type);
				f.WriteProperty(101, "min", Value(LogicalType::INTEGER));
				f.WriteProperty(102, "max", Value(LogicalType::INTEGER));
				f.WriteProperty<idx_t>(103, "word_count", 0);
				uint8_t empty = 0;
				f.WriteProperty(104, "words", &empty, idx_t(0));
			});
			s.End();
			auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
			memcpy(payload.get(), stream.GetData(), stream.GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<RuntimeFilterMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		};
		check_bad_rf_key([](Serializer &t) {
			t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::ENUM);
			t.WriteObject(101, "type_info", [](Serializer &ti) {
				ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
				ti.WriteProperty<idx_t>(200, "values_count", 0xFFFFFFFFULL);
			});
		});
		check_bad_rf_key([](Serializer &t) { t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::TYPE); });
		check_bad_rf_key([](Serializer &t) { t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::SQLNULL); });

		// 3. StartQueryMessage::Deserialize rejects ENUM (values_count = UINT32_MAX), TYPE, and non-null SQLNULL.
		const auto check_bad_setting = [&](const std::function<void(Serializer &)> &write_val) {
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<string>(100, "build_id", LocalBuildId());
			s.WriteProperty<string>(101, "query_id", "q-bad-type");
			s.WriteProperty<idx_t>(102, "position", 0);
			s.WriteProperty(103, "workers", vector<string> {"127.0.0.1:1"});
			s.WriteList(104, "settings", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &obj) {
					obj.WriteProperty<string>(100, "name", "default_collation");
					obj.WriteObject(101, "value", write_val);
				});
			});
			s.End();
			auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
			memcpy(payload.get(), stream.GetData(), stream.GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		};
		check_bad_setting([](Serializer &v) {
			v.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::ENUM);
				t.WriteObject(101, "type_info", [](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
					ti.WriteProperty<idx_t>(200, "values_count", 0xFFFFFFFFULL);
				});
			});
			v.WriteProperty(101, "is_null", true);
		});
		check_bad_setting([](Serializer &v) {
			v.WriteObject(100, "type",
			              [](Serializer &t) { t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::TYPE); });
			v.WriteProperty(101, "is_null", true);
		});
		check_bad_setting([](Serializer &v) {
			v.WriteObject(100, "type",
			              [](Serializer &t) { t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::SQLNULL); });
			v.WriteProperty(101, "is_null", false);
			v.WriteProperty<int32_t>(102, "value", 1);
		});

		// 4. RuntimeFilterPlanner skips ENUM join keys cleanly while keeping exact distributed join results.
		TestCluster cluster(2);
		TestDirectory dir;
		auto &ccon = cluster.Coordinator();
		Run(ccon, "CREATE TYPE mood_t AS ENUM ('a', 'b', 'c', 'd')");
		for (int i = 0; i < 2; i++) {
			Run(ccon, "COPY (SELECT (CASE i % 4 WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' ELSE 'd' END)::mood_t "
			          "      AS m, i::BIGINT AS v FROM range(" +
			              to_string(i * 5000) + ", " + to_string((i + 1) * 5000) + ") t(i)) TO '" +
			              dir.Path("enum_a_" + to_string(i) + ".parquet") + "' (FORMAT PARQUET)");
			Run(ccon,
			    "COPY (SELECT (CASE i % 2 WHEN 0 THEN 'a' ELSE 'b' END)::mood_t AS m, i::BIGINT AS v FROM range(" +
			        to_string(i * 100) + ", " + to_string((i + 1) * 100) + ") t(i)) TO '" +
			        dir.Path("enum_b_" + to_string(i) + ".parquet") + "' (FORMAT PARQUET)");
		}
		cluster.Compare("SELECT a.m, count(*) FROM read_parquet('" + dir.Path("enum_a_*.parquet") +
		                "') a JOIN read_parquet('" + dir.Path("enum_b_*.parquet") +
		                "') b ON a.m = b.m GROUP BY a.m ORDER BY a.m");
	}

	SECTION("COPY FILE_CREATED ignores untagged pre-existing files on APPEND and rejects oversized paths") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		std::filesystem::create_directories(dir.Path("src_fc"));
		for (int i = 0; i < 4; i++) {
			Run(coord, "COPY (SELECT i::BIGINT AS id FROM range(" + to_string(i * 500) + ", " +
			               to_string((i + 1) * 500) + ") t(i)) TO '" + dir.Path("src_fc/" + to_string(i) + ".parquet") +
			               "' (FORMAT PARQUET)");
		}
		Run(coord, "CREATE VIEW src_fc AS FROM '" + dir.Path("src_fc/*.parquet") + "'");

		const string target_dir = dir.Path("copy_append_tag");
		std::filesystem::create_directories(target_dir);
		const string pre_existing = target_dir + "/pre_existing_data.parquet";
		{
			std::ofstream out(pre_existing);
			out << "precious_existing_data";
		}
		REQUIRE(std::filesystem::exists(pre_existing));

		auto run_copy_rogue = [&](const std::function<void(TcpStream &, uint64_t)> &inject,
		                          const string &expected_err) {
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			const string ep = listener.BoundEndpoint().ToString();
			std::thread rogue([&]() {
				while (auto stream = listener.Accept()) {
					try {
						Frame f;
						while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
							const auto t = static_cast<MessageType>(f.type);
							const uint64_t sid = f.stream_id;
							if (t == MessageType::HELLO) {
								HelloReply reply;
								reply.build_id = LocalBuildId();
								WriteMessage(*stream, MessageType::HELLO_REPLY, reply, sid);
							} else if (t == MessageType::START_QUERY) {
								stream->WriteFrame(static_cast<uint8_t>(MessageType::QUERY_READY), nullptr, 0,
								                   Link::DEFAULT_TIMEOUT_MS, sid);
								while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
									if (f.stream_id != sid) {
										continue;
									}
									const auto inner = static_cast<MessageType>(f.type);
									if (inner == MessageType::RUN_QUERY) {
										inject(*stream, sid);
									} else if (inner == MessageType::STOP_QUERY) {
										stream->WriteFrame(static_cast<uint8_t>(MessageType::QUERY_STOPPED), nullptr, 0,
										                   Link::DEFAULT_TIMEOUT_MS, sid);
										break;
									}
								}
								break;
							} else {
								break;
							}
						}
					} catch (const std::exception &) {
					}
				}
			});
			struct Guard {
				TcpListener &l;
				std::thread &t;
				~Guard() {
					l.Stop();
					if (t.joinable()) {
						t.join();
					}
				}
			} g {listener, rogue};
			Run(coord, "CALL duckskein_add_worker('test', '" + ep + "')");
			const auto err = cluster.FailDistributed("COPY (FROM src_fc) TO '" + target_dir +
			                                         "' (FORMAT parquet, PER_THREAD_OUTPUT, APPEND)");
			REQUIRE_THAT(err, Contains(expected_err));
			Run(coord, "CALL duckskein_remove_worker('test', '" + ep + "')");
		};

		// 1. Rogue Worker reports a pre-existing untagged file inside target_dir then fails: file MUST remain intact.
		run_copy_rogue(
		    [&](TcpStream &s, uint64_t sid) {
			    WriteMessage(s, MessageType::FILE_CREATED, FileCreatedMessage {pre_existing}, sid);
			    s.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), nullptr, 0, Link::DEFAULT_TIMEOUT_MS,
			                 sid);
		    },
		    "MALFORMED_ROWS");
		REQUIRE(std::filesystem::exists(pre_existing));

		// 2. Rogue Worker reports an oversized (> 4096 byte) FILE_CREATED path -> MALFORMED_MESSAGE.
		run_copy_rogue(
		    [&](TcpStream &s, uint64_t sid) {
			    WriteMessage(s, MessageType::FILE_CREATED,
			                 FileCreatedMessage {target_dir + "/" + string(4200, 'a') + ".parquet"}, sid);
		    },
		    "MALFORMED_MESSAGE");

		// 3. Explicit FILENAME_PATTERN '{uuid}' under non-APPEND modes preserves '<uuid>.parquet' (no 'data_' tag).
		const string uuid_dir = dir.Path("copy_explicit_uuid");
		const auto files_res = cluster.RunDistributed("COPY (FROM src_fc) TO '" + uuid_dir +
		                                              "' (FORMAT parquet, PER_THREAD_OUTPUT, "
		                                              "FILENAME_PATTERN '{uuid}', RETURN_FILES)");
		REQUIRE(!files_res->HasError());
		idx_t checked_files = 0;
		while (auto chunk = files_res->Fetch()) {
			for (idx_t r = 0; r < chunk->size(); r++) {
				const auto file_list = ListValue::GetChildren(chunk->GetValue(1, r));
				REQUIRE(!file_list.empty());
				for (const auto &entry : file_list) {
					const string fname = StringUtil::GetFileName(entry.ToString());
					REQUIRE_FALSE(StringUtil::StartsWith(fname, "data_"));
					checked_files++;
				}
			}
		}
		REQUIRE(checked_files >= 1);
	}

	SECTION("CheckedWireType and CheckedWireScalarValue block 0-child UNION modifiers, mismatched ENUM_TYPE_INFO, and "
	        "duplicate type tags") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();

		const auto write_zero_child_union_value = [](Serializer &v) {
			v.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::UNION);
				t.WriteObject(101, "type_info", [](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::STRUCT_TYPE_INFO);
					ti.WriteList(200, "child_types", 0, [](Serializer::List &, idx_t) {});
				});
			});
			v.WriteProperty(101, "is_null", false);
			v.WriteObject(102, "value",
			              [](Serializer &sv) { sv.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {}); });
		};
		const auto write_mismatched_huge_enum_type = [](Serializer &t) {
			// LogicalTypeId::INTEGER paired with ENUM_TYPE_INFO claiming 1G entries (~16 GiB unmanaged allocation
			// if Core LogicalType::Deserialize runs before type_info validation).
			t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::INTEGER);
			t.WriteObject(101, "type_info", [](Serializer &ti) {
				ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
				ti.WriteProperty<idx_t>(200, "values_count", 0x40000000ULL);
			});
		};
		const auto to_payload = [](MemoryStream &stream) {
			auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
			memcpy(payload.get(), stream.GetData(), stream.GetPosition());
			return payload;
		};

		// 1. 0-child UNION Value inside WindowSummaryMessage::agg_totals must throw cleanly (no nullptr SIGSEGV).
		{
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "stage", 0);
			s.WriteObject(101, "summary", [&](Serializer &sum) {
				sum.WriteProperty<idx_t>(100, "row_count", 1);
				sum.WriteProperty<idx_t>(101, "distinct_groups", 1);
				sum.WriteList(102, "agg_totals", 1,
				              [&](Serializer::List &list, idx_t) { list.WriteObject(write_zero_child_union_value); });
			});
			s.End();
			auto payload = to_payload(stream);
			REQUIRE_THROWS_WITH(DecodeMessage<WindowSummaryMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		}

		// 2. 0-child UNION Value inside WindowPatchMessage::prefix_agg_values must throw cleanly.
		{
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "stage", 0);
			s.WriteObject(101, "patch", [&](Serializer &patch) {
				patch.WriteProperty<idx_t>(100, "total_rows", 1);
				patch.WriteProperty<idx_t>(101, "prefix_rows", 0);
				patch.WriteProperty<idx_t>(102, "prefix_groups", 0);
				patch.WriteList(103, "prefix_agg_values", 1,
				                [&](Serializer::List &list, idx_t) { list.WriteObject(write_zero_child_union_value); });
			});
			s.End();
			auto payload = to_payload(stream);
			REQUIRE_THROWS_WITH(DecodeMessage<WindowPatchMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		}

		// 3. Mismatched INTEGER + huge ENUM_TYPE_INFO inside RuntimeFilterMessage::key_type throws without allocating.
		{
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "id", 0);
			s.WriteObject(101, "filter", [&](Serializer &f) {
				f.WriteObject(100, "key_type", write_mismatched_huge_enum_type);
				f.WriteProperty(101, "min", Value(LogicalType::INTEGER));
				f.WriteProperty(102, "max", Value(LogicalType::INTEGER));
				f.WriteProperty<idx_t>(103, "word_count", 0);
				uint8_t empty = 0;
				f.WriteProperty(104, "words", &empty, idx_t(0));
			});
			s.End();
			auto payload = to_payload(stream);
			REQUIRE_THROWS_WITH(DecodeMessage<RuntimeFilterMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		}

		// 4. Mismatched INTEGER + huge ENUM_TYPE_INFO, legacy modifiers (tag 102) carrying 0-child UNION, and
		// duplicate tag 100 inside StartQueryMessage::settings all throw cleanly.
		const auto check_bad_setting = [&](const std::function<void(Serializer &)> &write_val) {
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<string>(100, "build_id", LocalBuildId());
			s.WriteProperty<string>(101, "query_id", "q-wire-hardening");
			s.WriteProperty<idx_t>(102, "position", 0);
			s.WriteProperty(103, "workers", vector<string> {"127.0.0.1:1"});
			s.WriteList(104, "settings", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &obj) {
					obj.WriteProperty<string>(100, "name", "default_collation");
					obj.WriteObject(101, "value", write_val);
				});
			});
			s.End();
			auto payload = to_payload(stream);
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload, db.instance.get()),
			                    Contains("MALFORMED_MESSAGE"));
		};
		check_bad_setting([&](Serializer &v) {
			v.WriteObject(100, "type", write_mismatched_huge_enum_type);
			v.WriteProperty(101, "is_null", true);
		});
		check_bad_setting([&](Serializer &v) {
			v.WriteObject(100, "type", [&](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::INTEGER);
				t.WriteObject(101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
					ti.WriteList(102, "modifiers", 1, [&](Serializer::List &list, idx_t) {
						list.WriteObject(write_zero_child_union_value);
					});
				});
			});
			v.WriteProperty(101, "is_null", true);
		});
		check_bad_setting([&](Serializer &v) {
			// First tag 100 is valid INTEGER; duplicate tag 100 tries to smuggle 0-child UNION into Value::Deserialize.
			v.WriteProperty(100, "type", LogicalType::INTEGER);
			v.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::UNION);
				t.WriteObject(101, "type_info", [](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::STRUCT_TYPE_INFO);
					ti.WriteList(200, "child_types", 0, [](Serializer::List &, idx_t) {});
				});
			});
			v.WriteProperty(101, "is_null", false);
			v.WriteObject(102, "value",
			              [](Serializer &sv) { sv.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {}); });
		});

		// 5. Legacy tag 102 modifiers carrying 0-child UNION inside Exchange::types must throw cleanly.
		{
			MemoryStream stream;
			BinarySerializer s(stream);
			s.Begin();
			s.WriteProperty<uint32_t>(100, "id", 0);
			s.WriteProperty<uint8_t>(101, "kind", static_cast<uint8_t>(ExchangeKind::GATHER));
			s.WriteProperty(102, "hash_columns", vector<idx_t> {});
			s.WriteProperty(103, "ordered", false);
			s.WriteProperty(104, "spooled", false);
			s.WriteList(105, "types", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &t) {
					t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::INTEGER);
					t.WriteObject(101, "type_info", [&](Serializer &ti) {
						ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
						ti.WriteList(102, "modifiers", 1, [&](Serializer::List &mlist, idx_t) {
							mlist.WriteObject(write_zero_child_union_value);
						});
					});
				});
			});
			s.End();
			BytesReadStream reader(stream.GetData(), stream.GetPosition());
			BinaryDeserializer d(reader);
			d.Begin();
			REQUIRE_THROWS_AS(Exchange::Deserialize(d), SerializationException);
		}

		// 6. CheckedExtensionInfo round-trips valid modifiers/MAP/ARRAY/STRUCT/TYPE properties and rejects UNION,
		// invalid UTF-8 keys/labels, missing/mismatched child types, and STRUCT/ARRAY child count mismatches.
		{
			auto make_exchange_with_ext = [&](unique_ptr<ExtensionTypeInfo> ext) {
				Exchange ex;
				ex.id = 0;
				ex.kind = ExchangeKind::GATHER;
				ex.producers = {0};
				ex.consumers = {1};
				ex.types = {
				    LogicalType(LogicalType::BLOB).WithAlias("AGGREGATE_STATE").WithExtensionInfo(std::move(ext))};
				MemoryStream stream;
				BinarySerializer::Serialize(ex, stream);
				BytesReadStream reader(stream.GetData(), stream.GetPosition());
				BinaryDeserializer d(reader);
				d.Begin();
				auto out = Exchange::Deserialize(d);
				d.End();
				return out;
			};
			auto valid_ext = make_uniq<ExtensionTypeInfo>();
			LogicalTypeModifier mod(Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(1), Value::INTEGER(2)}));
			mod.label = "arr_mod";
			valid_ext->modifiers.push_back(std::move(mod));
			valid_ext->properties.emplace(
			    "mp", Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER, {Value("k")}, {Value::INTEGER(7)}));
			valid_ext->properties.emplace("st", Value::STRUCT({{"a", Value::INTEGER(3)}}));
			valid_ext->properties.emplace("ty", Value::TYPE(LogicalType::ANY));
			const auto roundtripped = make_exchange_with_ext(std::move(valid_ext));
			REQUIRE(roundtripped.types.size() == 1);
			REQUIRE(roundtripped.types[0].HasExtensionInfo());

			// UNION inside extension_info properties is rejected cleanly.
			auto union_ext = make_uniq<ExtensionTypeInfo>();
			union_ext->properties.emplace("u", Value::UNION({{"a", LogicalType::INTEGER}}, 0, Value::INTEGER(1)));
			REQUIRE_THROWS_AS(make_exchange_with_ext(std::move(union_ext)), SerializationException);

			// Invalid UTF-8 modifier label and property key are rejected cleanly.
			auto bad_label = make_uniq<ExtensionTypeInfo>();
			LogicalTypeModifier bad_mod(Value::INTEGER(1));
			bad_mod.label = string("\xFF\xFE", 2);
			bad_label->modifiers.push_back(std::move(bad_mod));
			REQUIRE_THROWS_AS(make_exchange_with_ext(std::move(bad_label)), SerializationException);

			auto bad_key = make_uniq<ExtensionTypeInfo>();
			bad_key->properties.emplace(string("\xFF\xFE", 2), Value::INTEGER(1));
			REQUIRE_THROWS_AS(make_exchange_with_ext(std::move(bad_key)), SerializationException);

			// Raw crafted ExtensionTypeInfo payloads: missing type, mismatched child type, STRUCT/ARRAY child counts.
			const auto check_bad_ext_prop = [&](const std::function<void(Serializer &)> &write_val) {
				MemoryStream stream;
				BinarySerializer s(stream);
				s.Begin();
				s.WriteProperty<uint32_t>(100, "id", 0);
				s.WriteProperty<uint8_t>(101, "kind", static_cast<uint8_t>(ExchangeKind::GATHER));
				s.WriteProperty(102, "hash_columns", vector<idx_t> {});
				s.WriteProperty(103, "ordered", false);
				s.WriteProperty(104, "spooled", false);
				s.WriteList(105, "types", 1, [&](Serializer::List &list, idx_t) {
					list.WriteObject([&](Serializer &t) {
						t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::BLOB);
						t.WriteObject(101, "type_info", [&](Serializer &ti) {
							ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
							ti.WriteProperty(101, "alias", string("AGGREGATE_STATE"));
							ti.WriteObject(103, "extension_info", [&](Serializer &ext) {
								ext.WriteList(101, "properties", 1, [&](Serializer::List &plist, idx_t) {
									plist.WriteObject([&](Serializer &kv) {
										kv.WriteProperty<string>(0, "key", "p");
										kv.WriteObject(1, "value", write_val);
									});
								});
							});
						});
					});
				});
				s.End();
				BytesReadStream reader(stream.GetData(), stream.GetPosition());
				BinaryDeserializer d(reader);
				d.Begin();
				REQUIRE_THROWS_AS(Exchange::Deserialize(d), SerializationException);
			};
			// Missing tag 100 on root extension value.
			check_bad_ext_prop([](Serializer &v) { v.WriteProperty(101, "is_null", true); });
			// Child type mismatch inside LIST<INTEGER> carrying a VARCHAR child.
			check_bad_ext_prop([](Serializer &v) {
				v.WriteProperty(100, "type", LogicalType::LIST(LogicalType::INTEGER));
				v.WriteProperty(101, "is_null", false);
				v.WriteObject(102, "value", [](Serializer &sv) {
					sv.WriteList(100, "children", 1, [](Serializer::List &cl, idx_t) {
						cl.WriteObject([](Serializer &cv) {
							cv.WriteProperty(100, "type", LogicalType::VARCHAR);
							cv.WriteProperty(101, "is_null", true);
						});
					});
				});
			});
			// STRUCT with too few / too many children.
			for (const idx_t count : {idx_t(0), idx_t(2)}) {
				check_bad_ext_prop([count](Serializer &v) {
					v.WriteProperty(100, "type", LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
					v.WriteProperty(101, "is_null", false);
					v.WriteObject(102, "value", [count](Serializer &sv) {
						sv.WriteList(100, "children", count, [](Serializer::List &cl, idx_t) {
							cl.WriteObject([](Serializer &cv) { cv.WriteProperty(101, "is_null", true); });
						});
					});
				});
			}
			// ARRAY(INTEGER, 2) with too few / too many children.
			for (const idx_t count : {idx_t(1), idx_t(3)}) {
				check_bad_ext_prop([count](Serializer &v) {
					v.WriteProperty(100, "type", LogicalType::ARRAY(LogicalType::INTEGER, 2));
					v.WriteProperty(101, "is_null", false);
					v.WriteObject(102, "value", [count](Serializer &sv) {
						sv.WriteList(100, "children", count, [](Serializer::List &cl, idx_t) {
							cl.WriteObject([](Serializer &cv) { cv.WriteProperty(101, "is_null", true); });
						});
					});
				});
			}
			// 0-child UNION inside extension_info properties (must throw cleanly, never SIGSEGV).
			check_bad_ext_prop(write_zero_child_union_value);

			// Malformed VARIANT values inside MAP(VARIANT, INTEGER) extension_info (OOB byte_offset, empty values,
			// and self-referencing ARRAY cycle) must be rejected before Value::MAP / VariantVisitor touches them.
			const auto check_bad_variant_in_map = [&](const std::function<void(Serializer &)> &write_variant_fields) {
				check_bad_ext_prop([&](Serializer &v) {
					v.WriteProperty(100, "type", LogicalType::MAP(LogicalType::VARIANT(), LogicalType::INTEGER));
					v.WriteProperty(101, "is_null", false);
					v.WriteObject(102, "value", [&](Serializer &mv) {
						mv.WriteList(100, "children", 2, [&](Serializer::List &ml, idx_t) {
							ml.WriteObject([&](Serializer &entry) {
								entry.WriteProperty(101, "is_null", false);
								entry.WriteObject(102, "value", [&](Serializer &ev) {
									ev.WriteList(100, "children", 2, [&](Serializer::List &el, idx_t idx) {
										if (idx == 0) {
											el.WriteObject([&](Serializer &vv) {
												vv.WriteProperty(101, "is_null", false);
												vv.WriteObject(102, "value", write_variant_fields);
											});
										} else {
											el.WriteObject([](Serializer &iv) {
												iv.WriteProperty(101, "is_null", false);
												iv.WriteProperty<int32_t>(102, "value", 1);
											});
										}
									});
								});
							});
						});
					});
				});
			};
			// (a) VARIANT with empty values list.
			check_bad_variant_in_map([](Serializer &vf) {
				vf.WriteList(100, "children", 4, [](Serializer::List &fl, idx_t idx) {
					fl.WriteObject([idx](Serializer &cv) {
						cv.WriteProperty(101, "is_null", false);
						if (idx < 3) {
							cv.WriteObject(102, "value", [](Serializer &lv) {
								lv.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
							});
						} else {
							cv.WriteProperty(102, "value", string());
						}
					});
				});
			});
			// (b) VARIANT with OOB byte_offset = 0x7FFFFFF0 on empty data blob.
			check_bad_variant_in_map([](Serializer &vf) {
				vf.WriteList(100, "children", 4, [](Serializer::List &fl, idx_t idx) {
					fl.WriteObject([idx](Serializer &cv) {
						cv.WriteProperty(101, "is_null", false);
						if (idx == 0 || idx == 1) {
							cv.WriteObject(102, "value", [](Serializer &lv) {
								lv.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
							});
						} else if (idx == 2) {
							cv.WriteObject(102, "value", [](Serializer &lv) {
								lv.WriteList(100, "children", 1, [](Serializer::List &vl, idx_t) {
									vl.WriteObject([](Serializer &ve) {
										ve.WriteProperty(101, "is_null", false);
										ve.WriteObject(102, "value", [](Serializer &vev) {
											vev.WriteList(100, "children", 2, [](Serializer::List &vfl, idx_t fidx) {
												vfl.WriteObject([fidx](Serializer &fval) {
													fval.WriteProperty(101, "is_null", false);
													if (fidx == 0) {
														fval.WriteProperty<uint8_t>(102, "value", 6);
													} else {
														fval.WriteProperty<uint32_t>(102, "value", 0x7FFFFFF0U);
													}
												});
											});
										});
									});
								});
							});
						} else {
							cv.WriteProperty(102, "value", string());
						}
					});
				});
			});

			// Value::TYPE inside extension_info must reject 0-child UNION, parameterless ENUM, and malformed MAP.
			const auto check_bad_inner_type = [&](const std::function<void(Serializer &)> &write_inner) {
				check_bad_ext_prop([&](Serializer &v) {
					v.WriteProperty(100, "type", LogicalType(LogicalTypeId::TYPE));
					v.WriteProperty(101, "is_null", false);
					v.WriteObject(102, "value", write_inner);
				});
			};
			check_bad_inner_type([](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::UNION);
				t.WriteObject(101, "type_info", [](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::STRUCT_TYPE_INFO);
					ti.WriteList(200, "child_types", 0, [](Serializer::List &, idx_t) {});
				});
			});
			check_bad_inner_type([](Serializer &t) { t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::ENUM); });
			check_bad_inner_type([](Serializer &t) {
				t.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::MAP);
				t.WriteObject(101, "type_info", [](Serializer &ti) {
					ti.WriteProperty<LogicalTypeInfoType>(100, "type", LogicalTypeInfoType::LIST_TYPE_INFO);
					ti.WriteProperty(200, "child_type", LogicalType::INTEGER);
				});
			});
		}
	}

	SECTION("CoordinatorStage ancestor blocks short-circuit cancellation and huge memory_limit avoids overflow") {
		TestCluster cluster(3);
		TestDirectory dir;
		auto &con = cluster.Coordinator();

		// 1. Direct PlanAQE check: a Worker stage with an upstream CoordinatorStage ancestor must NEVER get a
		// short-circuit cancellation rule (avoids deadlocking CoordinatorStageSink blocked on credit).
		{
			DuckDB ldb(nullptr);
			Connection lcon(ldb);
			lcon.BeginTransaction();
			auto plan_holder = PhysicalPlanGenerator(*lcon.context).Plan(lcon.ExtractPlan("SELECT 1::BIGINT AS k"));
			lcon.Commit();
			DistributedPlan p;
			p.workers = {"w0", "w1"};
			// Stage 0: CoordinatorStage (participant == Coordinator() == 2)
			// Stage 1: Worker stage reading Stage 0 (input_exchanges = {0})
			// Stage 2: Worker build stage
			for (uint32_t s = 0; s < 3; s++) {
				Stage st;
				st.id = s;
				st.participants = s == 0 ? vector<idx_t> {2} : vector<idx_t> {0, 1};
				if (s == 1) {
					st.input_exchanges.push_back(0);
				}
				p.stages.push_back(std::move(st));
				Exchange ex;
				ex.id = s;
				ex.kind = s == 0 ? ExchangeKind::BROADCAST : ExchangeKind::REPARTITION;
				if (s > 0) {
					ex.hash_columns = {0};
				}
				ex.types = {LogicalType::BIGINT};
				ex.producers = s == 0 ? vector<idx_t> {2} : vector<idx_t> {0, 1};
				ex.consumers = {0, 1};
				p.exchanges.push_back(std::move(ex));
			}
			auto &s1 = CreateExchangeSource(*plan_holder, p.exchanges[1], 100);
			auto &s2 = CreateExchangeSource(*plan_holder, p.exchanges[2], 100);
			auto &dummy = plan_holder->Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(1));
			auto &join = plan_holder
			                 ->Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                          JoinType::INNER, idx_t(100))
			                 .Cast<PhysicalHashJoin>();
			join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             ExpressionType::COMPARE_EQUAL);
			join.children.push_back(s1);
			join.children.push_back(s2);
			vector<reference<PhysicalOperator>> roots {dummy, dummy, dummy};
			PlanAQE(p, roots, join);
			REQUIRE(p.short_circuit_rules.empty());
		}

		// 2. End-to-end cluster test: local DuckDB table exceeding exchange_credit_bytes broadcast by CoordinatorStage
		// into a Worker join stage whose outer join RHS is empty at runtime completes cleanly with zero hang.
		Run(con, "CREATE TABLE local_bcast AS SELECT (i % 500)::BIGINT AS k, repeat('x', 120) AS pad "
		         "FROM range(15000) t(i)");
		for (int i = 0; i < 3; i++) {
			Run(con, "COPY (SELECT (i % 500)::BIGINT AS k, (i % 1000)::BIGINT AS j, repeat('y', 40) AS pad "
			         "      FROM range(" +
			             to_string(i * 15000) + ", " + to_string((i + 1) * 15000) + ") t(i)) TO '" +
			             dir.Path("cs_big_" + to_string(i) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT (CASE WHEN i = 0 THEN -1000000 ELSE 1000000 END)::BIGINT AS j "
			         "      FROM range(" +
			             to_string(i * 100) + ", " + to_string((i + 1) * 100) + ") t(i)) TO '" +
			             dir.Path("cs_empty_" + to_string(i) + ".parquet") + "' (FORMAT PARQUET)");
		}
		Run(con, "SET duckskein_exchange_credit_bytes = 1048576");
		Run(con, "SET duckskein_runtime_filter_max_wait_ms = 2000");
		const string cs_sql = "SELECT count(*) FROM ("
		                      "  SELECT b.j, l.k FROM read_parquet('" +
		                      dir.Path("cs_big_*.parquet") +
		                      "') b JOIN local_bcast l ON b.k = l.k"
		                      ") sub JOIN ("
		                      "  SELECT j FROM read_parquet('" +
		                      dir.Path("cs_empty_*.parquet") +
		                      "') WHERE j = -999999"
		                      ") e ON sub.j = e.j";
		cluster.Compare(cs_sql);
		Run(con, "RESET duckskein_exchange_credit_bytes");
		Run(con, "RESET duckskein_runtime_filter_max_wait_ms");

		// 3. AdaptivePartialAggregate memory-pressure check does not overflow uint64_t when memory_limit >
		// UINT64_MAX/3.
		for (idx_t w = 1; w < 3; w++) {
			Connection wcon(cluster.Instance(w));
			Run(wcon, "SET memory_limit = '6148914691236517206B'");
		}
		const uint64_t bypass_before = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		cluster.Compare("SELECT k % 10 AS g, sum(j) FROM read_parquet('" + dir.Path("cs_big_*.parquet") +
		                "') GROUP BY g ORDER BY g");
		const uint64_t bypass_after = SumClusterMetric(cluster, 3, "adaptive_agg_bypasses");
		REQUIRE(bypass_after == bypass_before);
		for (idx_t w = 1; w < 3; w++) {
			Connection wcon(cluster.Instance(w));
			Run(wcon, "RESET memory_limit");
		}
	}
}

TEST_CASE("A5: EmptyShortCircuitRule cancels transitive exclusive ancestors and CloseAll unblocks exchanges "
          "(DSK-OPT-026)",
          "[aqe]") {
	SECTION("ExchangeInput::CloseAll unblocks both Unordered and Ordered inputs cleanly") {
		auto make_producers = [](std::atomic<idx_t> &closed_count) {
			vector<ExchangeInput::Producer> producers(2);
			for (auto &p : producers) {
				p.grant_credit = [](idx_t) {
				};
				p.close = [&closed_count]() {
					closed_count.fetch_add(1);
				};
			}
			return producers;
		};
		// UnorderedExchangeInput: CloseAll invokes close on every producer and transitions Pop to FINISHED.
		{
			std::atomic<idx_t> closed_count {0};
			UnorderedExchangeInput input(make_producers(closed_count), /*window_bytes=*/1024);
			input.CloseAll();
			REQUIRE(closed_count.load() == 2);
			ExchangeReader reader;
			ExchangeRows rows;
			auto signal = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState interrupt(signal);
			REQUIRE(input.Pop(reader, rows, interrupt) == ExchangePopResult::FINISHED);
		}
		// OrderedExchangeInput: Close(invalid ExchangeReader) is a no-op, whereas CloseAll() closes every producer
		// and signals blocked readers!
		{
			std::atomic<idx_t> closed_count {0};
			OrderedExchangeInput input(make_producers(closed_count), /*window_bytes=*/1024, /*threads=*/2);
			ExchangeReader reader;
			input.Close(reader);
			REQUIRE(closed_count.load() == 0);
			ExchangeRows rows;
			auto signal = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState interrupt(signal);
			REQUIRE(input.Pop(reader, rows, interrupt) == ExchangePopResult::BLOCKED);
			input.CloseAll();
			signal->Await();
			REQUIRE(closed_count.load() == 2);
			ExchangeReader reader2;
			REQUIRE(input.Pop(reader2, rows, interrupt) == ExchangePopResult::FINISHED);
		}
	}

	SECTION("PlanAQE emits transitive exclusive ancestor rules and guards RF-producing ancestors") {
		DuckDB db(nullptr);
		Connection con(db);
		auto make_three_stage_plan = [&](bool ancestor_has_rf, bool ancestor_shared) {
			DistributedPlan p;
			p.workers = {"w0", "w1"};
			// Stage 0 -> Stage 1 -> root JOIN Stage 2 (empty trigger).
			// If ancestor_shared, Stage 3 also reads Stage 0.
			const uint32_t stage_count = ancestor_shared ? 4 : 3;
			for (uint32_t s = 0; s < stage_count; s++) {
				Stage st;
				st.id = s;
				st.participants = {0, 1};
				if (s == 1 || s == 3) {
					st.input_exchanges.push_back(0);
				}
				p.stages.push_back(std::move(st));
				Exchange ex;
				ex.id = s;
				ex.kind = ExchangeKind::REPARTITION;
				ex.hash_columns = {0};
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0, 1};
				ex.consumers = {0, 1};
				p.exchanges.push_back(std::move(ex));
			}
			if (ancestor_has_rf) {
				RuntimeFilter rf;
				rf.id = 0;
				rf.stage = 0;
				RuntimeFilter::Target t;
				t.stage = 2;
				rf.targets.push_back(t);
				p.filters.push_back(std::move(rf));
			}
			auto plan_holder = make_uniq<PhysicalPlan>(Allocator::Get(*db.instance));
			auto &s1 = CreateExchangeSource(*plan_holder, p.exchanges[1], 100);
			auto &s2 = CreateExchangeSource(*plan_holder, p.exchanges[2], 100);
			auto &dummy = plan_holder->Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(1));
			auto &join = plan_holder
			                 ->Make<PhysicalHashJoin>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                          JoinType::INNER, idx_t(100))
			                 .Cast<PhysicalHashJoin>();
			join.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                             ExpressionType::COMPARE_EQUAL);
			join.children.push_back(s1);
			join.children.push_back(s2);
			vector<reference<PhysicalOperator>> roots;
			for (uint32_t s = 0; s < stage_count; s++) {
				roots.push_back(dummy);
			}
			PlanAQE(p, roots, join);
			return p.short_circuit_rules;
		};

		// Clean exclusive chain S0 -> S1 -> root JOIN S2: cancels BOTH S1 and transitive ancestor S0 (plus S2 from S1).
		const auto clean_rules = make_three_stage_plan(/*ancestor_has_rf=*/false, /*ancestor_shared=*/false);
		bool cancels_s1 = false;
		bool cancels_s0 = false;
		for (const auto &r : clean_rules) {
			if (r.trigger_stage == 2 && r.target_stage == 1) {
				cancels_s1 = true;
			}
			if (r.trigger_stage == 2 && r.target_stage == 0) {
				cancels_s0 = true;
			}
		}
		REQUIRE(cancels_s1);
		REQUIRE(cancels_s0);

		// Ancestor S0 produces a RuntimeFilter -> must NOT cancel S1 or S0 on trigger S2.
		const auto rf_rules = make_three_stage_plan(/*ancestor_has_rf=*/true, /*ancestor_shared=*/false);
		for (const auto &r : rf_rules) {
			REQUIRE_FALSE((r.trigger_stage == 2 && (r.target_stage == 1 || r.target_stage == 0)));
		}

		// Ancestor S0 is shared with non-cancelled consumer S3 -> cancels S1 ONLY, NOT S0!
		const auto shared_rules = make_three_stage_plan(/*ancestor_has_rf=*/false, /*ancestor_shared=*/true);
		bool shared_cancels_s1 = false;
		bool shared_cancels_s0 = false;
		for (const auto &r : shared_rules) {
			if (r.trigger_stage == 2 && r.target_stage == 1) {
				shared_cancels_s1 = true;
			}
			if (r.trigger_stage == 2 && r.target_stage == 0) {
				shared_cancels_s0 = true;
			}
		}
		REQUIRE(shared_cancels_s1);
		REQUIRE_FALSE(shared_cancels_s0);
	}

	SECTION("Multi-stage pipeline > credit_bytes short-circuits cleanly under EXPLAIN ANALYZE without 10s hang") {
		TestCluster cluster(3);
		TestDirectory dir;
		auto &con = cluster.Coordinator();

		for (int p = 0; p < 3; p++) {
			Run(con, "COPY (SELECT (i % 40000)::BIGINT AS k, (i % 20000)::BIGINT AS j, repeat('z', 100) AS pad "
			         "      FROM range(" +
			             to_string(p * 40000) + ", " + to_string((p + 1) * 40000) + ") t(i)) TO '" +
			             dir.Path("ms_big_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
			Run(con, "COPY (SELECT (i % 20000)::BIGINT AS j, 's_' || i AS tag "
			         "      FROM range(" +
			             to_string(p * 50) + ", " + to_string((p + 1) * 50) + ") t(i)) TO '" +
			             dir.Path("ms_empty_" + to_string(p) + ".parquet") + "' (FORMAT PARQUET)");
		}
		const string big_glob = dir.Path("ms_big_*.parquet");
		const string empty_glob = dir.Path("ms_empty_*.parquet");

		// Minimum exchange credit (1 MiB << 12 MiB upstream stage S0) guarantees S0 blocks on credit if not
		// transitively cancelled and its consumer's input_exchanges are not closed!
		Run(con, "SET duckskein_exchange_credit_bytes = 1048576");
		const string sql = "SELECT count(*) FROM ("
		                   "  SELECT k, max(j) AS j, max(md5(pad || k::VARCHAR)) AS h "
		                   "  FROM read_parquet('" +
		                   big_glob +
		                   "') "
		                   "  GROUP BY k"
		                   ") agg JOIN ("
		                   "  SELECT j FROM read_parquet('" +
		                   empty_glob +
		                   "') WHERE md5(tag) = 'impossible_digest'"
		                   ") e ON agg.j = e.j";
		cluster.Compare(sql);

		const auto t0 = std::chrono::steady_clock::now();
		const auto analyzed = Run(con, "EXPLAIN ANALYZE " + sql);
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
		REQUIRE(!analyzed->HasError());
		// Must finish far faster than the 10,000 ms REPORT_TIMEOUT_MS hang window!
		REQUIRE(elapsed_ms < 5000);
		Run(con, "RESET duckskein_exchange_credit_bytes");
	}
}
