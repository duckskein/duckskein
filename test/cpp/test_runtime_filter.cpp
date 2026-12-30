#include "test_cluster.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_empty_result.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_union.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/window_function.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/fragmenter.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/runtime_filter_planner.hpp"

#include <algorithm>
#include <chrono>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

shared_ptr<JoinKeyFilter> MakeFilter(idx_t estimated_keys, int64_t begin, int64_t end) {
	auto filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::BIGINT, estimated_keys);
	Vector keys(LogicalType::BIGINT);
	Vector hashes(LogicalType::HASH);
	for (auto key = begin; key < end; key += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<int64_t>(end - key, STANDARD_VECTOR_SIZE);
		keys.Sequence(key, 1, count);
		filter->AddToBloomFilter(keys, hashes, count);
	}
	if (begin < end) {
		filter->AddBounds(Value::BIGINT(begin), Value::BIGINT(end - 1));
	}
	return filter;
}

// Counts the keys between `begin` and `end` that may be in the Bloom filter.
idx_t CountPassing(const JoinKeyFilter &filter, int64_t begin, int64_t end) {
	Vector keys(LogicalType::BIGINT);
	Vector hashes(LogicalType::HASH);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	idx_t result = 0;
	for (auto key = begin; key < end; key += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<int64_t>(end - key, STANDARD_VECTOR_SIZE);
		keys.Sequence(key, 1, count);
		result += filter.Select(keys, hashes, count, selected);
	}
	return result;
}

string ToBytes(const JoinKeyFilter &filter) {
	MemoryStream stream;
	BinarySerializer::Serialize(filter, stream);
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

void RequireMostlyRejected(const JoinKeyFilter &filter) {
	REQUIRE(CountPassing(filter, 10000000, 10100000) < 3000);
}

} // namespace

TEST_CASE("A runtime filter has the size that its keys need (DSK-FILTER-014)", "[runtime_filter]") {
	const idx_t keys = GENERATE(1, 1000, 100000);
	// The estimate can be wrong in both directions.
	const idx_t estimate = GENERATE(0, 1, 100000, 10000000000);
	INFO(keys << " keys, " << estimate << " expected");
	const auto filter = MakeFilter(estimate, 0, NumericCast<int64_t>(keys));
	filter->Shrink(1);
	REQUIRE(filter->HasBloomFilter());
	REQUIRE(filter->EstimateKeyCount() > keys * 9 / 10);
	REQUIRE(filter->EstimateKeyCount() < keys * 11 / 10 + 2);
	REQUIRE(filter->BloomFilterBytes() <= MaxValue<idx_t>(8192, keys * 4));
	REQUIRE(CountPassing(*filter, 0, NumericCast<int64_t>(keys)) == keys);
	RequireMostlyRejected(*filter);
}

TEST_CASE("A Bloom filter that would let most keys pass is dropped (DSK-FILTER-006)", "[runtime_filter]") {
	const auto filter = MakeFilter(0, 0, 3000000);
	filter->Shrink(1);
	REQUIRE_FALSE(filter->HasBloomFilter());
	REQUIRE(filter->Describe() == "the smallest and the largest key");
	// Whatever is merged with it cannot have one, either.
	const auto small = MakeFilter(10, 0, 10);
	const bool into_small = GENERATE(false, true);
	const auto &target = into_small ? small : filter;
	target->Merge(into_small ? *filter : *small);
	REQUIRE_FALSE(target->HasBloomFilter());
	REQUIRE_FALSE(target->IsEmpty());
	target->Shrink(1);
	REQUIRE_FALSE(target->HasBloomFilter());
}

TEST_CASE("Runtime filters of the same join are merged (DSK-FILTER-012)", "[runtime_filter]") {
	const auto small = MakeFilter(100, 0, 100);
	const auto large = MakeFilter(50000, 100, 50100);
	small->Shrink(2);
	large->Shrink(2);
	REQUIRE(small->BloomFilterBytes() < large->BloomFilterBytes());

	SECTION("Their sizes can differ") {
		const bool into_small = GENERATE(false, true);
		auto &merged = into_small ? *small : *large;
		merged.Merge(into_small ? *large : *small);
		merged.Shrink(1);
		REQUIRE(CountPassing(merged, 0, 50100) == 50100);
		RequireMostlyRejected(merged);
		REQUIRE(merged.Describe() == StringUtil::Format("about %llu keys, 128.0 KiB", merged.EstimateKeyCount()));
	}
	SECTION("Without keys, nothing changes") {
		const auto before = CountPassing(*small, 0, 50000);
		small->Merge(*MakeFilter(100, 0, 0));
		REQUIRE(CountPassing(*small, 0, 50000) == before);
		const auto empty = MakeFilter(100, 0, 0);
		empty->Merge(*MakeFilter(5000, 0, 0));
		REQUIRE(empty->IsEmpty());
		REQUIRE(empty->Describe() == "no keys");
	}
	SECTION("The keys must have the same type") {
		const JoinKeyFilter other(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 100);
		REQUIRE_THROWS_WITH(small->Merge(other), Contains("RUNTIME_FILTER_MISMATCH"));
	}
	SECTION("They survive the way through a message") {
		DuckDB db(nullptr);
		small->Merge(*large);
		const auto bytes = ToBytes(*small);
		MemoryStream stream;
		stream.WriteData(const_data_ptr_cast(bytes.data()), bytes.size());
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<DatabaseInstance &>(*db.instance);
		deserializer.Begin();
		const auto restored = JoinKeyFilter::Deserialize(deserializer);
		deserializer.End();
		REQUIRE(ToBytes(*restored) == bytes);

		// A filter whose Bloom table was dropped (word_count == 0) must also round-trip cleanly without nullptr memcpy.
		auto range_only = MakeFilter(0, 0, 3000000);
		range_only->Shrink(1);
		REQUIRE_FALSE(range_only->HasBloomFilter());
		REQUIRE(range_only->Describe() == "the smallest and the largest key");
		const auto range_bytes = ToBytes(*range_only);
		MemoryStream range_stream;
		range_stream.WriteData(const_data_ptr_cast(range_bytes.data()), range_bytes.size());
		range_stream.Rewind();
		BinaryDeserializer range_deserializer(range_stream);
		range_deserializer.Set<DatabaseInstance &>(*db.instance);
		range_deserializer.Begin();
		const auto restored_range = JoinKeyFilter::Deserialize(range_deserializer);
		range_deserializer.End();
		REQUIRE(ToBytes(*restored_range) == range_bytes);
	}
	SECTION("A size that is no power of two is an error") {
		DuckDB db(nullptr);
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty(100, "key_type", LogicalType(LogicalType::BIGINT));
		serializer.WriteProperty(101, "min", Value::BIGINT(1));
		serializer.WriteProperty(102, "max", Value::BIGINT(1));
		serializer.WriteProperty<idx_t>(103, "word_count", 1025);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<DatabaseInstance &>(*db.instance);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(JoinKeyFilter::Deserialize(deserializer), Contains("malformed runtime filter"));
	}
}

namespace {

// Two tables that DuckDB expects to have about as many rows after a filter on `build`, so that it is not worth to copy
// one of them to all Workers
class LargeTables : public TestTables {
public:
	LargeTables() {
		Create("probe", 30000, "i AS k, i::INTEGER AS small_k, i % 100 AS v, 'name ' || i AS s, i::DOUBLE AS d");
		Create("build", 100000, "i AS k, i::INTEGER AS small_k, i % 1000 AS v, 'name ' || i AS s, i::DOUBLE AS d");
	}

	// Checks a query of the shape `SELECT count(*), sum(p.v) FROM <probe> p <join>`. `matches` are the rows of `probe`
	// that `stage` has to send. It may send a few more.
	void RequireFiltered(const string &probe, const string &join, idx_t matches, idx_t stage = 0) {
		const auto query = "SELECT count(*), sum(p.v) FROM " + probe + " p " + join;
		INFO(query);
		Cluster().Compare(query);
		REQUIRE(StringUtil::Contains(Analyze(query), "Runtime Filter 0"));
		const auto sent = RowsSent(query)[stage];
		REQUIRE(sent >= matches);
		REQUIRE(sent <= matches + 600);
	}
};

} // namespace

TEST_CASE("A scan sends the rows that match the build side of a join (DSK-FILTER-015, DSK-FILTER-016)",
          "[runtime_filter]") {
	LargeTables tables;
	auto &coordinator = tables.Cluster().Coordinator();
	// DuckDB expects 20 % of the rows for an opaque predicate like this one, but there are 100, and 30 of them match.
	const string filtered = "(FROM build WHERE md5(v::VARCHAR) = md5('3'))";

	SECTION("For keys of all kinds") {
		const string key = GENERATE("p.k = b.k", "p.small_k = b.k", "p.k = b.small_k", "p.s = b.s", "p.d = b.d",
		                            "p.k = b.k AND p.s = b.s");
		tables.RequireFiltered("probe", "JOIN " + filtered + " b ON " + key, 30);
	}
	SECTION("For joins that drop rows without a match") {
		tables.RequireFiltered("probe", "SEMI JOIN " + filtered + " b USING (k)", 30);
		tables.RequireFiltered("probe", "RIGHT JOIN " + filtered + " b USING (k)", 30);
	}
	SECTION("If the keys come from a HAVING") {
		tables.RequireFiltered("probe", "JOIN (SELECT k FROM build GROUP BY k HAVING sum(v) = 3) b USING (k)", 30,
		                       /*stage=*/1);
	}
	SECTION("If the rows are aggregated before the join") {
		tables.RequireFiltered("(SELECT k, sum(v) AS v FROM probe GROUP BY k)", "JOIN " + filtered + " b USING (k)",
		                       30);
	}
	SECTION("If the rows come from several scans") {
		tables.RequireFiltered("(FROM probe WHERE k < 20000 UNION ALL FROM probe WHERE k >= 20000)",
		                       "JOIN " + filtered + " b USING (k)", 30);
	}
	SECTION("If the scan cannot filter by the key") {
		tables.RequireFiltered("(SELECT k * 2 AS k, v FROM probe)",
		                       "JOIN (FROM build WHERE md5(v::VARCHAR) = md5('4')) b USING (k)", 60);
		tables.RequireFiltered("(SELECT k, max(v) AS v FROM probe GROUP BY k)", "JOIN " + filtered + " b ON p.v = b.k",
		                       300, /*stage=*/1);
		Run(coordinator, "COPY probe TO '" + tables.Directory().Path("probe.csv") + "'");
		tables.RequireFiltered("'" + tables.Directory().Path("probe.csv") + "'", "JOIN " + filtered + " b USING (k)",
		                       30);
	}
	SECTION("If the build side is empty") {
		tables.RequireFiltered("probe", "JOIN (FROM build WHERE md5(v::VARCHAR) = 'none') b USING (k)", 0);
		tables.RequireFiltered("(SELECT k * 2 AS k, v FROM probe)",
		                       "JOIN (FROM build WHERE md5(v::VARCHAR) = 'none') b USING (k)", 0);
	}
	SECTION("If the keys do not fit into the type of the column") {
		tables.RequireFiltered(
		    "probe", "JOIN (SELECT k + 5000000000 AS k FROM build WHERE md5(v::VARCHAR) = md5('3')) b ON small_k = b.k",
		    0);
		tables.RequireFiltered("probe", "JOIN (SELECT k * 1000000 AS k FROM build WHERE v < 200) b ON small_k = b.k",
		                       1);
	}
	SECTION("If the Coordinator has the keys") {
		Run(coordinator, "CREATE TABLE local AS SELECT range * 1000 AS k, range AS w FROM range(100)");
		// The Workers join, and need the table, or the Coordinator joins.
		tables.RequireFiltered("(SELECT k, sum(v) AS v FROM probe GROUP BY k)", "JOIN local USING (k)", 30);
		tables.RequireFiltered("probe", "RIGHT JOIN local USING (k)", 30);
	}
	SECTION("If the exchanges go through files") {
		Run(coordinator, "SET duckskein_exchange_mode = 'object_store'");
		Run(coordinator, "SET duckskein_exchange_spool_uri = '" + tables.Directory().Path("spool") + "'");
		tables.RequireFiltered("probe", "JOIN (SELECT k FROM build GROUP BY k HAVING sum(v) = 3) b USING (k)", 30,
		                       /*stage=*/1);
	}
}

TEST_CASE("A runtime filter that lets many rows pass is still worth it (DSK-FILTER-016)", "[runtime_filter]") {
	TestTables tables;
	// Three quarters of the rows have a match, which the scans notice after a few thousand rows.
	tables.Create("probe", 100000, "i AS k, i % 100 AS v");
	tables.Create("build", 300000, "i AS k");
	const string query = "SELECT count(*), sum(p.v) FROM probe p JOIN (FROM build WHERE k % 4 <> 0) b USING (k)";
	tables.Cluster().Compare(query);
	REQUIRE(StringUtil::Contains(tables.Analyze(query), "Runtime Filter 0"));
	const auto sent = tables.RowsSent(query)[0];
	REQUIRE(sent >= 75000);
	REQUIRE(sent <= 78000);
}

TEST_CASE("A runtime filter reduces the rows behind another one (DSK-FILTER-016)", "[runtime_filter]") {
	LargeTables tables;
	// Nothing but the filter for `middle` tells that it lacks most keys of `probe`.
	tables.Create("middle", 100000, "i AS k, i % 1000 AS m");
	tables.Create("dimension", 1000, "i AS m, i % 100 AS category");
	const string query = "SELECT count(*), sum(p.v) FROM probe p JOIN middle USING (k) JOIN dimension USING (m) "
	                     "WHERE category + 1 = 4";
	tables.Cluster().Compare(query);
	const auto sent = tables.RowsSent(query);
	REQUIRE(std::count_if(sent.begin(), sent.end(), [](idx_t rows) { return rows > 3000; }) == 0);
}

TEST_CASE("Joins that keep rows without a match do not filter them (DSK-FILTER-002)", "[runtime_filter]") {
	LargeTables tables;
	const string build = "(FROM build WHERE v + 1 < 500) b";
	const string query = GENERATE_COPY("SELECT count(*), sum(p.v) FROM probe p LEFT JOIN " + build + " USING (k)",
	                                   "SELECT count(*), sum(p.v) FROM probe p FULL JOIN " + build + " USING (k)",
	                                   "SELECT count(*), sum(p.v) FROM probe p ANTI JOIN " + build + " USING (k)",
	                                   "SELECT count(*) FROM probe WHERE k NOT IN (SELECT k FROM " + build + ")",
	                                   "SELECT count(*) FROM probe WHERE k IN (SELECT k FROM " + build + ") OR v = 3");
	INFO(query);
	tables.Cluster().Compare(query);
	REQUIRE_FALSE(StringUtil::Contains(tables.Analyze(query), "Runtime Filter"));
}

TEST_CASE("NULL and NaN are join keys like in DuckDB (DSK-FILTER-001)", "[runtime_filter]") {
	TestTables tables;
	const string columns = "if(i % 3 = 0, NULL, i) AS k, if(i % 5 = 0, 'nan'::DOUBLE, if(i % 7 = 0, -0.0, i)) AS d, "
	                       "i % 1000 AS v";
	tables.Create("probe", 30000, columns);
	tables.Create("build", 30000, columns);
	const string key = GENERATE("p.k = b.k", "p.d = b.d", "p.k IS NOT DISTINCT FROM b.k AND p.d = b.d");
	tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM probe p JOIN (FROM build WHERE v + 1 IN (6, 8, 15, 16)) b "
	                         "ON " +
	                         key);
}

TEST_CASE("A stage that waits for a runtime filter ends with the query (DSK-FILTER-003, DSK-FILTER-010)",
          "[runtime_filter]") {
	LargeTables tables;
	const auto error = tables.Cluster().FailDistributed(
	    "SELECT count(*), sum(p.v) FROM probe p JOIN (SELECT CAST(s AS INTEGER) AS k FROM build WHERE v + 1 = 4) b "
	    "USING (k)");
	REQUIRE_THAT(error, Contains("Could not convert string 'name"));
	tables.Cluster().Compare("SELECT count(*) FROM probe");
}

namespace {

// Direct TCP client speaking the Coordinator-Worker protocol for deterministic runtime-filter tests.
class FilterProtocolClient {
public:
	explicit FilterProtocolClient(const string &endpoint)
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

	void SendCredit(uint32_t exchange, uint64_t bytes) {
		MemoryStream payload;
		payload.Write(exchange);
		payload.Write(bytes);
		stream->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_CREDIT), payload.GetData(),
		                   payload.GetPosition(), Link::DEFAULT_TIMEOUT_MS);
	}

	bool ReadNext(Frame &out) {
		return stream->ReadFrame(Allocator::DefaultAllocator(), out, Link::DEFAULT_TIMEOUT_MS);
	}

	bool WaitFor(MessageType type, Frame &out) {
		while (ReadNext(out)) {
			if (static_cast<MessageType>(out.type) == type) {
				return true;
			}
		}
		return false;
	}

private:
	unique_ptr<TcpStream> stream;
};

string PlanQuery(Connection &connection, const string &sql) {
	connection.BeginTransaction();
	const auto plan = PhysicalPlanGenerator(*connection.context).Plan(connection.ExtractPlan(sql));
	const auto encoded = EncodePlan(*connection.context, plan->Root());
	connection.Commit();
	return encoded;
}

StartQueryMessage MakeStageStart(const string &endpoint, Connection &connection, const string &plan_bytes,
                                 vector<LogicalType> types, uint32_t max_wait_ms, idx_t credit_bytes = 1ULL << 20) {
	static std::atomic<uint64_t> next_query_id {0};
	StartQueryMessage start;
	start.query_id = "rf-protocol-test-" + to_string(++next_query_id);
	start.build_id = LocalBuildId();
	start.position = 0;
	start.workers = {endpoint};
	start.session = SessionSemanticsManifest::CaptureFromContext(*connection.context);
	start.exchange_credit_bytes = credit_bytes;
	start.runtime_filter_max_wait_ms = max_wait_ms;
	// Disable adaptive LZ4 so repetitive padding fills the wire credit window deterministically to pause mid-scan.
	start.exchange_compression = false;

	Exchange exchange;
	exchange.id = 0;
	exchange.types = std::move(types);
	exchange.producers = {0};
	exchange.consumers = {1};
	start.exchanges.push_back(std::move(exchange));

	StageTask task;
	task.stage = 0;
	task.plan = plan_bytes;
	start.tasks.push_back(std::move(task));
	return start;
}

vector<bool> EvaluateBoolExpr(ClientContext &context, const Expression &expr, DataChunk &chunk) {
	ExpressionExecutor executor(context, expr);
	Vector result(LogicalType::BOOLEAN);
	executor.ExecuteExpression(chunk, result);
	vector<bool> out;
	out.reserve(chunk.size());
	for (idx_t i = 0; i < chunk.size(); i++) {
		const auto val = result.GetValue(i);
		out.push_back(!val.IsNull() && val.GetValue<bool>());
	}
	return out;
}

vector<idx_t> SelectBoolExpr(ClientContext &context, const Expression &expr, DataChunk &chunk) {
	ExpressionExecutor executor(context, expr);
	SelectionVector sel(STANDARD_VECTOR_SIZE);
	const idx_t count = executor.SelectExpression(chunk, sel);
	vector<idx_t> out;
	out.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		out.push_back(sel.get_index(i));
	}
	return out;
}

BaseStatistics MakeIntStats(const LogicalType &type, const Value &min_v, const Value &max_v, bool can_have_null) {
	auto stats = NumericStats::CreateEmpty(type);
	NumericStats::SetMin(stats, min_v);
	NumericStats::SetMax(stats, max_v);
	stats.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
	stats.Set(can_have_null ? StatsInfo::CAN_HAVE_NULL_VALUES : StatsInfo::CANNOT_HAVE_NULL_VALUES);
	return stats;
}

} // namespace

TEST_CASE("duckskein_runtime_filter_max_wait_ms setting and wire validation (DSK-FILTER-017)", "[runtime_filter]") {
	TestCluster cluster(1);
	auto &con = cluster.Coordinator();

	REQUIRE(QuerySettings::Read(*con.context).runtime_filter_max_wait_ms == DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS);
	REQUIRE(DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS == 1000);
	REQUIRE(MAX_RUNTIME_FILTER_MAX_WAIT_MS == 3600000);

	for (const uint32_t valid : {0u, 500u, MAX_RUNTIME_FILTER_MAX_WAIT_MS}) {
		Run(con, "SET duckskein_runtime_filter_max_wait_ms = " + std::to_string(valid));
		REQUIRE(QuerySettings::Read(*con.context).runtime_filter_max_wait_ms == valid);
	}

	auto bad_null = con.Query("SET duckskein_runtime_filter_max_wait_ms = NULL");
	REQUIRE(bad_null->HasError());
	REQUIRE_THAT(bad_null->GetError(), Contains("INVALID_SETTING_VALUE"));

	auto bad_high = con.Query("SET duckskein_runtime_filter_max_wait_ms = 3600001");
	REQUIRE(bad_high->HasError());
	REQUIRE_THAT(bad_high->GetError(), Contains("INVALID_SETTING_VALUE"));

	auto bad_neg = con.Query("SET duckskein_runtime_filter_max_wait_ms = -1");
	REQUIRE(bad_neg->HasError());

	// Wire round-trip (with and without tag 112 serialized_secrets) and out-of-range rejection on StartQueryMessage.
	for (const bool with_secrets : {false, true}) {
		for (const uint32_t wait_ms : {0u, 1000u, MAX_RUNTIME_FILTER_MAX_WAIT_MS}) {
			StartQueryMessage start;
			start.query_id = "q";
			start.build_id = LocalBuildId();
			start.position = 0;
			start.workers = {"127.0.0.1:1000"};
			if (with_secrets) {
				start.serialized_secrets = {"opaque-secret-blob"};
			}
			start.runtime_filter_max_wait_ms = wait_ms;
			const auto encoded = EncodeMessage(start);
			auto payload = Allocator::DefaultAllocator().Allocate(encoded->GetPosition());
			memcpy(payload.get(), encoded->GetData(), encoded->GetPosition());
			const auto decoded = DecodeMessage<StartQueryMessage>(payload);
			REQUIRE(decoded.serialized_secrets == start.serialized_secrets);
			REQUIRE(decoded.runtime_filter_max_wait_ms == wait_ms);
		}
	}
	{
		StartQueryMessage invalid;
		invalid.query_id = "q";
		invalid.build_id = LocalBuildId();
		invalid.position = 0;
		invalid.workers = {"127.0.0.1:1000"};
		invalid.runtime_filter_max_wait_ms = MAX_RUNTIME_FILTER_MAX_WAIT_MS + 1;
		const auto encoded = EncodeMessage(invalid);
		auto payload = Allocator::DefaultAllocator().Allocate(encoded->GetPosition());
		memcpy(payload.get(), encoded->GetData(), encoded->GetPosition());
		REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload), Contains("MALFORMED_MESSAGE"));
	}
}

TEST_CASE("LateJoinKeyFilter passes rows before activation and filters after (DSK-FILTER-017)", "[runtime_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;

	SECTION("Range and Bloom filter on BIGINT") {
		auto slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::BIGINT);
		auto other_slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::BIGINT);
		auto expr = LateJoinKeyFilter::CreateExpression(slot, 0);
		auto copied = expr->Copy();
		auto other_expr = LateJoinKeyFilter::CreateExpression(other_slot, 0);
		REQUIRE(expr->Equals(*copied));
		REQUIRE_FALSE(expr->Equals(*other_expr));
		REQUIRE_FALSE(slot->IsActive());

		// Empty chunk before activation.
		DataChunk empty_chunk;
		empty_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		empty_chunk.SetChildCardinality(0);
		REQUIRE(EvaluateBoolExpr(context, *expr, empty_chunk).empty());
		REQUIRE(SelectBoolExpr(context, *expr, empty_chunk).empty());

		// Flat vector with values and NULLs: passes everything before activation.
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		auto *data = FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
		data[0] = 5;
		data[1] = 10;
		data[2] = 15;
		FlatVector::SetNull(chunk.data[0], 3, true);
		data[4] = 25;
		chunk.SetChildCardinality(5);
		REQUIRE(EvaluateBoolExpr(context, *expr, chunk) == vector<bool> {true, true, true, true, true});
		REQUIRE(SelectBoolExpr(context, *expr, chunk) == vector<idx_t> {0, 1, 2, 3, 4});

		// Constant NULL and constant value pass before activation.
		DataChunk const_null;
		const_null.data.emplace_back(Value(LogicalType::BIGINT), count_t(3));
		const_null.SetChildCardinality(3);
		REQUIRE(EvaluateBoolExpr(context, *expr, const_null) == vector<bool> {true, true, true});

		// Dictionary vector passes before activation.
		DataChunk dict_chunk;
		dict_chunk.InitializeEmpty({LogicalType::BIGINT});
		SelectionVector dict_sel(4);
		dict_sel.set_index(0, 0);
		dict_sel.set_index(1, 1);
		dict_sel.set_index(2, 3);
		dict_sel.set_index(3, 2);
		dict_chunk.data[0].Slice(chunk.data[0], dict_sel, 4);
		dict_chunk.SetChildCardinality(4);
		REQUIRE(EvaluateBoolExpr(context, *expr, dict_chunk) == vector<bool> {true, true, true, true});

		// Statistics pruning before activation is NO_PRUNING_POSSIBLE.
		const auto disjoint_stats = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(100), Value::BIGINT(200), false);
		REQUIRE(slot->CheckStatistics(disjoint_stats) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(slot->CheckStatistics(nullptr) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(ExpressionFilter(expr->Copy()).CheckStatistics(disjoint_stats) ==
		        FilterPropagateResult::NO_PRUNING_POSSIBLE);

		// Activate with keys 10..20.
		auto keys = MakeFilter(20, 10, 21);
		keys->Shrink(1);
		slot->Activate(keys);
		REQUIRE(slot->IsActive());

		// Duplicate Activate is ignored.
		auto empty_keys = MakeFilter(10, 0, 0);
		slot->Activate(empty_keys);

		// Copied expression shares the same slot and filters immediately.
		REQUIRE(EvaluateBoolExpr(context, *copied, chunk) == vector<bool> {false, true, true, false, false});
		REQUIRE(SelectBoolExpr(context, *copied, chunk) == vector<idx_t> {1, 2});
		REQUIRE(EvaluateBoolExpr(context, *expr, dict_chunk) == vector<bool> {false, true, false, true});
		REQUIRE(EvaluateBoolExpr(context, *expr, const_null) == vector<bool> {false, false, false});

		// All-matching and all-rejected constant vectors.
		DataChunk const_hit;
		const_hit.data.emplace_back(Value::BIGINT(15), count_t(4));
		const_hit.SetChildCardinality(4);
		REQUIRE(EvaluateBoolExpr(context, *expr, const_hit) == vector<bool> {true, true, true, true});

		DataChunk const_miss;
		const_miss.data.emplace_back(Value::BIGINT(99), count_t(4));
		const_miss.SetChildCardinality(4);
		REQUIRE(EvaluateBoolExpr(context, *expr, const_miss) == vector<bool> {false, false, false, false});

		// Statistics checks after activation.
		REQUIRE(ExpressionFilter(expr->Copy()).CheckStatistics(disjoint_stats) ==
		        FilterPropagateResult::FILTER_ALWAYS_FALSE);
		const auto contained_stats = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(12), Value::BIGINT(18), false);
		REQUIRE(ExpressionFilter(expr->Copy()).CheckStatistics(contained_stats) ==
		        FilterPropagateResult::NO_PRUNING_POSSIBLE);
		const auto overlap_stats = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(15), Value::BIGINT(30), false);
		REQUIRE(ExpressionFilter(expr->Copy()).CheckStatistics(overlap_stats) ==
		        FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(slot->CheckStatistics(nullptr) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	}

	SECTION("Range-only filter prunes disjoint and marks strictly-contained as always true") {
		auto slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::BIGINT);
		auto range_only = MakeFilter(0, 0, 3000000);
		range_only->Shrink(1);
		REQUIRE_FALSE(range_only->HasBloomFilter());
		slot->Activate(range_only);

		const auto disjoint = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(4000000), Value::BIGINT(5000000), false);
		const auto inside_no_null = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(100), Value::BIGINT(200), false);
		const auto inside_with_null = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(100), Value::BIGINT(200), true);
		const auto overlap = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(-10), Value::BIGINT(10), false);

		REQUIRE(slot->CheckStatistics(disjoint) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		REQUIRE(slot->CheckStatistics(inside_no_null) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
		REQUIRE(slot->CheckStatistics(inside_with_null) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(slot->CheckStatistics(overlap) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	}

	SECTION("Empty filter always prunes even without column stats") {
		auto slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::BIGINT);
		auto expr = LateJoinKeyFilter::CreateExpression(slot, 0);
		slot->Activate(MakeFilter(10, 0, 0));

		const auto any_stats = MakeIntStats(LogicalType::BIGINT, Value::BIGINT(0), Value::BIGINT(10), false);
		REQUIRE(slot->CheckStatistics(any_stats) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		REQUIRE(slot->CheckStatistics(nullptr) == FilterPropagateResult::FILTER_ALWAYS_FALSE);

		DataChunk chunk;
		chunk.data.emplace_back(Value::BIGINT(5), count_t(2));
		chunk.SetChildCardinality(2);
		REQUIRE(EvaluateBoolExpr(context, *expr, chunk) == vector<bool> {false, false});
	}

	SECTION("Narrowed integer column handles in-range and out-of-range keys") {
		auto slot_in = make_shared_ptr<LateJoinKeyFilter>(LogicalType::INTEGER);
		auto expr_in = LateJoinKeyFilter::CreateExpression(slot_in, 0);
		auto keys_in = MakeFilter(20, 10, 21);
		keys_in->Shrink(1);
		slot_in->Activate(keys_in);

		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
		auto *data = FlatVector::GetDataMutable<int32_t>(chunk.data[0]);
		data[0] = 5;
		data[1] = 15;
		FlatVector::SetNull(chunk.data[0], 2, true);
		chunk.SetChildCardinality(3);
		REQUIRE(EvaluateBoolExpr(context, *expr_in, chunk) == vector<bool> {false, true, false});
		const auto disjoint_i32 = MakeIntStats(LogicalType::INTEGER, Value::INTEGER(100), Value::INTEGER(200), false);
		REQUIRE(slot_in->CheckStatistics(disjoint_i32) == FilterPropagateResult::FILTER_ALWAYS_FALSE);

		auto slot_out = make_shared_ptr<LateJoinKeyFilter>(LogicalType::INTEGER);
		auto expr_out = LateJoinKeyFilter::CreateExpression(slot_out, 0);
		auto keys_out = MakeFilter(20, 5000000000LL, 5000000010LL);
		keys_out->Shrink(1);
		slot_out->Activate(keys_out);
		REQUIRE(EvaluateBoolExpr(context, *expr_out, chunk) == vector<bool> {false, false, false});
		REQUIRE(slot_out->CheckStatistics(disjoint_i32) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		REQUIRE(slot_out->CheckStatistics(nullptr) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	}

	SECTION("Invalid activation arguments throw RUNTIME_FILTER_MISMATCH") {
		auto slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::BIGINT);
		REQUIRE_THROWS_WITH(slot->Activate(nullptr), Contains("RUNTIME_FILTER_MISMATCH"));
		REQUIRE_FALSE(slot->IsActive());

		auto str_filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 10);
		REQUIRE_THROWS_WITH(slot->Activate(str_filter), Contains("RUNTIME_FILTER_MISMATCH"));
		REQUIRE_FALSE(slot->IsActive());

		auto str_slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::VARCHAR);
		REQUIRE_THROWS_WITH(str_slot->Activate(MakeFilter(10, 0, 5)), Contains("RUNTIME_FILTER_MISMATCH"));

		auto nocase_slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::VARCHAR_COLLATION("nocase"));
		REQUIRE_THROWS_WITH(nocase_slot->Activate(str_filter), Contains("RUNTIME_FILTER_MISMATCH"));
		REQUIRE_FALSE(nocase_slot->IsActive());
	}
}

TEST_CASE("End-to-end joins with duckskein_runtime_filter_max_wait_ms = 0 match local (DSK-FILTER-017)",
          "[runtime_filter]") {
	LargeTables tables;
	auto &coordinator = tables.Cluster().Coordinator();
	Run(coordinator, "SET duckskein_runtime_filter_max_wait_ms = 0");
	const string filtered = "(FROM build WHERE v + 1 = 4)";

	SECTION("All key types") {
		const string key = GENERATE("p.k = b.k", "p.small_k = b.k", "p.k = b.small_k", "p.s = b.s", "p.d = b.d",
		                            "p.k = b.k AND p.s = b.s");
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM probe p JOIN " + filtered + " b ON " + key);
	}
	SECTION("Empty build side and out-of-range narrowed integer") {
		tables.Cluster().Compare(
		    "SELECT count(*), sum(p.v) FROM probe p JOIN (FROM build WHERE v + 1 = 0) b USING (k)");
		tables.Cluster().Compare(
		    "SELECT count(*), sum(p.v) FROM (SELECT k * 2 AS k, v FROM probe) p JOIN (FROM build WHERE v + 1 = 0) b "
		    "USING (k)");
		tables.Cluster().Compare(
		    "SELECT count(*), sum(p.v) FROM probe p JOIN (SELECT k + 5000000000 AS k FROM build WHERE v + 1 = 4) b "
		    "ON p.small_k = b.k");
	}
	SECTION("Non-pushdown probe, multi-scan UNION ALL, spooled exchange, and Coordinator build") {
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM (SELECT k * 2 AS k, v FROM probe) p "
		                         "JOIN (FROM build WHERE v + 1 = 5) b USING (k)");
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM (SELECT k, sum(v) AS v FROM probe GROUP BY k) p "
		                         "JOIN " +
		                         filtered + " b USING (k)");
		tables.Cluster().Compare(
		    "SELECT count(*), sum(p.v) FROM (FROM probe WHERE k < 20000 UNION ALL FROM probe WHERE k >= 20000) p "
		    "JOIN " +
		    filtered + " b USING (k)");
		Run(coordinator, "COPY probe TO '" + tables.Directory().Path("probe_late.csv") + "'");
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM '" + tables.Directory().Path("probe_late.csv") +
		                         "' p JOIN " + filtered + " b USING (k)");
		Run(coordinator, "CREATE TABLE local_keys AS SELECT range * 1000 AS k, range AS w FROM range(100)");
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM (SELECT k, sum(v) AS v FROM probe GROUP BY k) p "
		                         "JOIN local_keys USING (k)");
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM probe p RIGHT JOIN local_keys USING (k)");
		Run(coordinator, "SET duckskein_exchange_mode = 'object_store'");
		Run(coordinator, "SET duckskein_exchange_spool_uri = '" + tables.Directory().Path("spool_late") + "'");
		tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM probe p "
		                         "JOIN (SELECT k FROM build GROUP BY k HAVING sum(v) = 3) b USING (k)");
	}
	SECTION("Propagated filters across window, order, and equijoin partners") {
		const uint32_t wait_ms = GENERATE(0u, DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS);
		Run(coordinator, "SET duckskein_runtime_filter_max_wait_ms = " + std::to_string(wait_ms));
		// Window partitioned by join key pushes the runtime filter past PhysicalWindow.
		tables.Cluster().Compare("SELECT count(*), sum(w.rn) FROM "
		                         "(SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM probe) w "
		                         "JOIN " +
		                         filtered + " b USING (k)");
		// Pure ORDER BY subquery pushes the runtime filter past PhysicalOrder.
		tables.Cluster().Compare("SELECT count(*), sum(o.v) FROM (SELECT k, v FROM probe ORDER BY v, k) o JOIN " +
		                         filtered + " b USING (k)");
		// Monotonic INNER JOIN below GROUP BY pushes the same runtime filter to both equijoin partners.
		tables.Cluster().Compare(
		    "SELECT count(*), sum(j.sv) FROM "
		    "(SELECT p1.k, sum(p1.v + p2.v) AS sv FROM probe p1 JOIN probe p2 ON p1.k = p2.k GROUP BY p1.k) j "
		    "JOIN " +
		    filtered + " b USING (k)");
	}
	SECTION("NULL and NaN keys") {
		TestTables null_tables;
		const string columns =
		    "if(i % 3 = 0, NULL, i) AS k, if(i % 5 = 0, 'nan'::DOUBLE, if(i % 7 = 0, -0.0, i)) AS d, i % 1000 AS v";
		null_tables.Create("probe_n", 30000, columns);
		null_tables.Create("build_n", 30000, columns);
		Run(null_tables.Cluster().Coordinator(), "SET duckskein_runtime_filter_max_wait_ms = 0");
		const string key = GENERATE("p.k = b.k", "p.d = b.d", "p.k IS NOT DISTINCT FROM b.k AND p.d = b.d");
		null_tables.Cluster().Compare(
		    "SELECT count(*), sum(p.v) FROM probe_n p JOIN (FROM build_n WHERE v + 1 IN (6, 8, 15, 16)) b ON " + key);
	}
}

TEST_CASE("Worker bounds pre-scan runtime filter wait and applies late filters dynamically (DSK-FILTER-017)",
          "[runtime_filter]") {
	DBConfig config;
	config.SetOptionByName("threads", Value::UBIGINT(1));
	DuckDB db(nullptr, &config);
	Connection con(db);
	TestDirectory directory;
	WorkerServer server(*db.instance, Endpoint::Parse("127.0.0.1:0"));
	const auto endpoint = server.BoundEndpoint().ToString();

	SECTION("Timeout releases stage cleanly when filter never arrives") {
		const auto file = directory.Path("small.parquet");
		Run(con, "COPY (SELECT range AS k FROM range(100)) TO '" + file + "'");
		const auto plan = PlanQuery(con, "SELECT k FROM '" + file + "'");
		const uint32_t wait_ms = GENERATE(0u, 1u);

		auto start = MakeStageStart(endpoint, con, plan, {LogicalType::BIGINT}, wait_ms);
		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back({/*stage=*/0, /*scan=*/0, /*column=*/0});
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		idx_t decoded_rows = 0;
		bool finished = false;
		while (!finished && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::EXCHANGE_ROWS) {
				DataChunk rows;
				ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), {LogicalType::BIGINT}, rows);
				decoded_rows += rows.size();
			} else if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::STAGE_FINISHED) {
				const auto msg = DecodeMessage<StageFinishedMessage>(frame.payload);
				REQUIRE(msg.stage == 0);
				REQUIRE(msg.rows == vector<idx_t> {100});
				finished = true;
			}
		}
		REQUIRE(finished);
		REQUIRE(decoded_rows == 100);
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
	}

	SECTION("Mid-scan late arrival dynamically prunes remaining Parquet row groups and rows") {
		const auto file = directory.Path("multi_rg.parquet");
		Run(con, "COPY (SELECT i AS k, repeat('x', 1024) AS pad FROM range(32768) r(i)) TO '" + file +
		             "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
		REQUIRE(std::stoull(GetText(con, "SELECT count(*) FROM parquet_metadata('" + file + "')")) >= 16);

		const vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		const auto plan = PlanQuery(con, "SELECT k, pad FROM '" + file + "'");
		auto start = MakeStageStart(endpoint, con, plan, types, /*max_wait_ms=*/0, /*credit_bytes=*/1ULL << 20);
		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back({/*stage=*/0, /*scan=*/0, /*column=*/0});
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		// Read until the 1 MiB exchange window fills so the Worker is deterministically paused on credit.
		idx_t bytes_before = 0;
		idx_t rows_before = 0;
		std::set<int64_t> keys_seen;
		while (bytes_before < (1ULL << 20)) {
			REQUIRE(client.ReadNext(frame));
			REQUIRE(static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_ROWS);
			bytes_before += frame.payload.GetSize();
			DataChunk rows;
			ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), types, rows);
			rows_before += rows.size();
			for (idx_t i = 0; i < rows.size(); i++) {
				keys_seen.insert(rows.GetValue(0, i).GetValue<int64_t>());
			}
		}
		REQUIRE(rows_before >= 1024);

		// Send late filter matching only keys 30720..30730 (in the last row group) followed by a duplicate that must be
		// ignored, then grant credit on the same FIFO link so activation happens strictly before the Worker resumes.
		auto late_keys = MakeFilter(16, 30720, 30731);
		late_keys->Shrink(1);
		client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, late_keys});
		auto dup_keys = MakeFilter(16, 0, 1);
		dup_keys->Shrink(1);
		client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, dup_keys});
		client.SendCredit(0, 64ULL << 20);

		idx_t total_rows = rows_before;
		bool finished = false;
		while (!finished && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::EXCHANGE_ROWS) {
				client.SendCredit(0, frame.payload.GetSize());
				DataChunk rows;
				ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), types, rows);
				total_rows += rows.size();
				for (idx_t i = 0; i < rows.size(); i++) {
					keys_seen.insert(rows.GetValue(0, i).GetValue<int64_t>());
				}
			} else if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::STAGE_FINISHED) {
				const auto msg = DecodeMessage<StageFinishedMessage>(frame.payload);
				REQUIRE(msg.rows == vector<idx_t> {total_rows});
				finished = true;
			}
		}
		REQUIRE(finished);
		REQUIRE(total_rows < 8192);
		for (int64_t k = 30720; k <= 30730; k++) {
			REQUIRE(keys_seen.count(k) == 1);
		}
		for (const auto k : keys_seen) {
			REQUIRE((k < 8192 || (k >= 30720 && k <= 30730)));
		}
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
	}

	SECTION("Mid-scan late arrival dynamically filters non-pushdown stage root via PutLateAbove") {
		const auto file = directory.Path("non_pushdown.parquet");
		Run(con, "COPY (SELECT i AS k, repeat('x', 1024) AS pad FROM range(32768) r(i)) TO '" + file +
		             "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");

		const vector<LogicalType> types = {LogicalType::VARCHAR, LogicalType::BIGINT};
		const auto plan = PlanQuery(con, "SELECT pad, k * 2 AS k2 FROM '" + file + "'");
		auto start = MakeStageStart(endpoint, con, plan, types, /*max_wait_ms=*/0, /*credit_bytes=*/1ULL << 20);
		RuntimeFilter rf;
		rf.id = 0;
		// Target column 1 (non-zero) on the stage root (no scan pushdown).
		rf.targets.push_back({/*stage=*/0, /*scan=*/optional_idx(), /*column=*/1});
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		idx_t bytes_before = 0;
		idx_t rows_before = 0;
		std::set<int64_t> keys_seen;
		while (bytes_before < (1ULL << 20)) {
			REQUIRE(client.ReadNext(frame));
			REQUIRE(static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_ROWS);
			bytes_before += frame.payload.GetSize();
			DataChunk rows;
			ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), types, rows);
			rows_before += rows.size();
			for (idx_t i = 0; i < rows.size(); i++) {
				keys_seen.insert(rows.GetValue(1, i).GetValue<int64_t>());
			}
		}
		REQUIRE(rows_before >= 1024);

		auto late_keys = MakeFilter(32, 61440, 61461);
		late_keys->Shrink(1);
		client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, late_keys});
		client.SendCredit(0, 64ULL << 20);

		idx_t total_rows = rows_before;
		bool finished = false;
		while (!finished && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::EXCHANGE_ROWS) {
				client.SendCredit(0, frame.payload.GetSize());
				DataChunk rows;
				ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), types, rows);
				total_rows += rows.size();
				for (idx_t i = 0; i < rows.size(); i++) {
					keys_seen.insert(rows.GetValue(1, i).GetValue<int64_t>());
				}
			} else if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::STAGE_FINISHED) {
				finished = true;
			}
		}
		REQUIRE(finished);
		REQUIRE(total_rows < 8192);
		for (int64_t i = 30720; i <= 30730; i++) {
			REQUIRE(keys_seen.count(i * 2) == 1);
		}
		for (const auto k2 : keys_seen) {
			REQUIRE((k2 < 16384 || (k2 >= 61440 && k2 <= 61460)));
		}
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
	}

	SECTION("Cancellation wakes a waiting stage immediately") {
		const auto file = directory.Path("cancel_wait.parquet");
		Run(con, "COPY (SELECT range AS k FROM range(10)) TO '" + file + "'");
		const auto plan0 = PlanQuery(con, "SELECT 1::BIGINT");
		const auto plan1 = PlanQuery(con, "SELECT k FROM '" + file + "'");

		StartQueryMessage start;
		start.query_id = "rf-cancel-wait";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*con.context);
		start.exchange_credit_bytes = 1ULL << 20;
		start.runtime_filter_max_wait_ms = 60000;
		for (uint32_t stage = 0; stage < 2; stage++) {
			Exchange exchange;
			exchange.id = stage;
			exchange.types = {LogicalType::BIGINT};
			exchange.producers = {0};
			exchange.consumers = {1};
			start.exchanges.push_back(std::move(exchange));
		}
		start.tasks.push_back({0, plan0});
		start.tasks.push_back({1, plan1});
		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back({/*stage=*/1, /*scan=*/0, /*column=*/0});
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);
		// Stage 0 has no runtime filter and finishes immediately, confirming RUN_QUERY has released Stage 1 into wait.
		REQUIRE(client.WaitFor(MessageType::STAGE_FINISHED, frame));
		REQUIRE(DecodeMessage<StageFinishedMessage>(frame.payload).stage == 0);

		const auto before_stop = std::chrono::steady_clock::now();
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - before_stop)
		        .count();
		REQUIRE(elapsed_ms < 5000);
	}

	SECTION("Mismatched late runtime filter key type reports QUERY_FAILED cleanly") {
		const auto file = directory.Path("mismatch.parquet");
		Run(con, "COPY (SELECT i AS k, repeat('x', 1024) AS pad FROM range(8192) r(i)) TO '" + file +
		             "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
		const vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		const auto plan = PlanQuery(con, "SELECT k, pad FROM '" + file + "'");
		auto start = MakeStageStart(endpoint, con, plan, types, /*max_wait_ms=*/0, /*credit_bytes=*/1ULL << 20);
		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back({/*stage=*/0, /*scan=*/0, /*column=*/0});
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		idx_t bytes_before = 0;
		while (bytes_before < (1ULL << 20)) {
			REQUIRE(client.ReadNext(frame));
			REQUIRE(static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_ROWS);
			bytes_before += frame.payload.GetSize();
		}

		auto bad_filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 10);
		client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, bad_filter});
		REQUIRE(client.WaitFor(MessageType::QUERY_FAILED, frame));
		REQUIRE_THAT(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message(),
		             Contains("RUNTIME_FILTER_MISMATCH"));
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
	}
}

TEST_CASE("Runtime filter target validation rejects non-filterable scan columns (DSK-FILTER-017)", "[runtime_filter]") {
	DBConfig config;
	config.SetOptionByName("threads", Value::UBIGINT(1));
	DuckDB db(nullptr, &config);
	Connection con(db);
	TestDirectory directory;

	const auto plain_file = directory.Path("plain.parquet");
	Run(con, "COPY (SELECT range AS k FROM range(10)) TO '" + plain_file + "'");
	const auto struct_file = directory.Path("struct_col.parquet");
	Run(con, "COPY (SELECT {'a': i, 'b': i + 1} AS s FROM range(10) r(i)) TO '" + struct_file + "'");

	SECTION("Worker rejects virtual and pushdown-extract scan columns with SerializationException") {
		WorkerServer server(*db.instance, Endpoint::Parse("127.0.0.1:0"));
		const auto endpoint = server.BoundEndpoint().ToString();

		const auto plan_with_scan = [&](const string &sql,
		                                const std::function<void(const PhysicalTableScan &)> &check) {
			con.BeginTransaction();
			const auto plan = PhysicalPlanGenerator(*con.context).Plan(con.ExtractPlan(sql));
			vector<reference<PhysicalTableScan>> scans;
			CollectTableScans(plan->Root(), scans);
			REQUIRE(scans.size() == 1);
			check(scans[0].get());
			const auto encoded = EncodePlan(*con.context, plan->Root());
			con.Commit();
			return encoded;
		};

		const auto expect_worker_rejection = [&](const string &plan_bytes, vector<LogicalType> types,
		                                         idx_t target_column, const string &expected_error) {
			auto start = MakeStageStart(endpoint, con, plan_bytes, std::move(types), /*max_wait_ms=*/0);
			RuntimeFilter rf;
			rf.id = 0;
			rf.targets.push_back({/*stage=*/0, /*scan=*/0, target_column});
			start.filters.push_back(std::move(rf));

			FilterProtocolClient client(endpoint);
			client.Send(MessageType::START_QUERY, start);
			Frame frame;
			REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
			client.SendEmpty(MessageType::RUN_QUERY);
			bool got_failed = false;
			while (client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::QUERY_FAILED) {
					got_failed = true;
					break;
				}
				if (type == MessageType::STAGE_FINISHED) {
					client.Send(MessageType::STOP_QUERY, StopQueryMessage());
					client.WaitFor(MessageType::QUERY_STOPPED, frame);
					FAIL("expected QUERY_FAILED, but stage finished without error");
				}
			}
			REQUIRE(got_failed);
			const auto failed = DecodeMessage<QueryFailedMessage>(frame.payload);
			INFO("Worker reported error: " << failed.error.Message());
			REQUIRE(failed.error.Type() == ExceptionType::SERIALIZATION);
			REQUIRE_THAT(failed.error.Message(), Contains(expected_error));
			client.Send(MessageType::STOP_QUERY, StopQueryMessage());
			REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
		};

		SECTION("Empty virtual column (COLUMN_IDENTIFIER_EMPTY)") {
			const auto empty_col_plan = plan_with_scan("SELECT 1 FROM '" + plain_file + "'", [](const auto &scan) {
				REQUIRE(scan.column_ids.size() == 1);
				REQUIRE(scan.column_ids[0].IsEmptyColumn());
				REQUIRE(scan.column_ids[0].IsVirtualColumn());
			});
			expect_worker_rejection(empty_col_plan, {LogicalType::INTEGER}, /*target_column=*/0,
			                        "a runtime filter targets a column that the scan cannot filter");
		}
		SECTION("Filename virtual column (COLUMN_IDENTIFIER_FILENAME)") {
			const auto filename_plan =
			    plan_with_scan("SELECT filename FROM '" + plain_file + "'", [](const auto &scan) {
				    REQUIRE(scan.column_ids.size() == 1);
				    REQUIRE(scan.column_ids[0].IsVirtualColumn());
				    REQUIRE_FALSE(scan.column_ids[0].IsEmptyColumn());
			    });
			expect_worker_rejection(filename_plan, {LogicalType::VARCHAR}, /*target_column=*/0,
			                        "a runtime filter targets a column that the scan cannot filter");
		}
		SECTION("Struct pushdown-extract column") {
			const auto struct_plan = plan_with_scan("SELECT s.a FROM '" + struct_file + "'", [](const auto &scan) {
				REQUIRE(scan.column_ids.size() == 1);
				REQUIRE(scan.column_ids[0].HasChildren());
				REQUIRE(scan.column_ids[0].IsPushdownExtract());
			});
			expect_worker_rejection(struct_plan, {LogicalType::BIGINT}, /*target_column=*/0,
			                        "a runtime filter targets a column that the scan cannot filter");
		}
		SECTION("Out-of-bounds scan column index") {
			const auto oob_plan = plan_with_scan("SELECT k FROM '" + plain_file + "'",
			                                     [](const auto &scan) { REQUIRE(scan.column_ids.size() == 1); });
			expect_worker_rejection(oob_plan, {LogicalType::BIGINT}, /*target_column=*/1,
			                        "a runtime filter targets a column that the scan does not have");
		}
	}

	SECTION("JoinKeyFilter::PushInto and PushLateInto reject invalid scan column targets") {
		con.BeginTransaction();
		const auto plan =
		    PhysicalPlanGenerator(*con.context).Plan(con.ExtractPlan("SELECT k FROM '" + plain_file + "'"));
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(plan->Root(), scans);
		REQUIRE(scans.size() == 1);
		auto &scan = scans[0].get();

		const auto keys = MakeFilter(10, 0, 5);
		const auto slot = make_shared_ptr<LateJoinKeyFilter>(LogicalType::BIGINT);

		const auto require_serialization_error = [](const std::function<void()> &fn, const string &expected) {
			try {
				fn();
				FAIL("expected SerializationException containing: " << expected);
			} catch (const SerializationException &ex) {
				REQUIRE_THAT(ex.what(), Contains(expected));
			} catch (const std::exception &ex) {
				FAIL("expected SerializationException, got: " << ex.what());
			}
		};

		const auto require_both_rejected = [&](idx_t target_column, const string &expected) {
			scan.table_filters.reset();
			require_serialization_error([&]() { JoinKeyFilter::PushInto(keys, scan, target_column); }, expected);
			REQUIRE_FALSE(scan.table_filters);
			require_serialization_error([&]() { JoinKeyFilter::PushLateInto(slot, scan, target_column); }, expected);
			REQUIRE_FALSE(scan.table_filters);
		};

		// Out-of-bounds filter_column.
		require_both_rejected(scan.column_ids.size(), "a runtime filter targets a column that the scan does not have");

		// Virtual columns (COLUMN_IDENTIFIER_EMPTY and COLUMN_IDENTIFIER_ROW_ID).
		scan.column_ids = {ColumnIndex(COLUMN_IDENTIFIER_EMPTY)};
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");
		scan.column_ids = {ColumnIndex(COLUMN_IDENTIFIER_ROW_ID)};
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");

		// Named ColumnIndex without a numeric primary index.
		scan.column_ids = {ColumnIndex("field")};
		REQUIRE_FALSE(scan.column_ids[0].HasPrimaryIndex());
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");

		// ColumnIndex with child indexes (non-pushdown-extract).
		scan.column_ids = {ColumnIndex(0, {ColumnIndex(0)})};
		REQUIRE(scan.column_ids[0].HasChildren());
		REQUIRE_FALSE(scan.column_ids[0].IsPushdownExtract());
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");

		// Pushdown-extract ColumnIndex with child index.
		ColumnIndex pushdown_extract(0, {ColumnIndex(0)});
		pushdown_extract.SetType(LogicalType::STRUCT({{"a", LogicalType::BIGINT}}));
		pushdown_extract.SetPushdownExtract();
		scan.column_ids = {pushdown_extract};
		REQUIRE(scan.column_ids[0].HasChildren());
		REQUIRE(scan.column_ids[0].IsPushdownExtract());
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");

		// Pushdown-extract ColumnIndex without children (possible via deserialized wire payloads).
		ColumnIndex pushdown_only = pushdown_extract;
		pushdown_only.GetChildIndexesMutable().clear();
		scan.column_ids = {pushdown_only};
		REQUIRE_FALSE(scan.column_ids[0].HasChildren());
		REQUIRE(scan.column_ids[0].IsPushdownExtract());
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");

		// Primary index out of bounds of returned_types.
		scan.column_ids = {ColumnIndex(scan.returned_types.size())};
		require_both_rejected(0, "a runtime filter targets a column that the scan cannot filter");

		// Valid regular column succeeds for both PushInto and PushLateInto.
		scan.column_ids = {ColumnIndex(0)};
		scan.table_filters.reset();
		REQUIRE_NOTHROW(JoinKeyFilter::PushInto(keys, scan, 0));
		REQUIRE(scan.table_filters);
		REQUIRE(scan.table_filters->HasFilters());
		scan.table_filters.reset();
		REQUIRE_NOTHROW(JoinKeyFilter::PushLateInto(slot, scan, 0));
		REQUIRE(scan.table_filters);
		REQUIRE(scan.table_filters->HasFilters());

		con.Commit();
	}
}

TEST_CASE("Late runtime filter must not synthesize partial groups or window partitions (DSK-FILTER-017)",
          "[runtime_filter]") {
	DBConfig config;
	config.SetOptionByName("threads", Value::UBIGINT(1));
	DuckDB db(nullptr, &config);
	Connection con(db);
	TestDirectory directory;

	// Multi-RG Parquet: k = 5 has x = -10 in RG 0 and x = +15 in RG 15 (full sum = +5 > 0); matching key k = 30721
	// has x = 16 in RG 15; k = 5000000000 at i = 32767 keeps k as BIGINT without compressed-materialization casts.
	// Every full group/partition has sum(x) > 0, so sqrt(sum(x)) must never fail.
	const auto probe_file = directory.Path("split_rg_probe.parquet");
	Run(con, "COPY (SELECT CASE WHEN i = 5 OR i = 30725 THEN 5::BIGINT WHEN i = 32767 THEN 5000000000::BIGINT "
	         "ELSE i::BIGINT END AS k, "
	         "CASE WHEN i = 5 THEN -10::BIGINT WHEN i = 30725 THEN 15::BIGINT WHEN i = 30721 THEN 16::BIGINT "
	         "ELSE 1::BIGINT END AS x, repeat('x', 1024) AS pad FROM range(32768) r(i)) TO '" +
	             probe_file + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
	REQUIRE(std::stoull(GetText(con, "SELECT count(*) FROM parquet_metadata('" + probe_file + "')")) >= 16);

	const auto build_file = directory.Path("split_rg_build.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS k, (i + 282) % 1000 AS v FROM range(100000) r(i)) TO '" + build_file +
	             "' (FORMAT parquet)");
	Run(con, "SET ieee_floating_point_ops = false");
	Run(con, "CREATE VIEW probe AS SELECT * FROM '" + probe_file + "'");
	Run(con, "CREATE VIEW build AS SELECT * FROM '" + build_file + "'");

	std::function<bool(const PhysicalOperator &, PhysicalOperatorType)> has_op = [&](const PhysicalOperator &op,
	                                                                                 PhysicalOperatorType type) {
		if (op.type == type) {
			return true;
		}
		for (const auto &child : op.children) {
			if (has_op(child.get(), type)) {
				return true;
			}
		}
		return false;
	};

	const auto plan_filters = [&](const string &sql, optional_ptr<bool> saw_op = nullptr,
	                              PhysicalOperatorType expected_op = PhysicalOperatorType::INVALID) {
		con.BeginTransaction();
		auto logical = con.ExtractPlan(sql);
		auto physical = PhysicalPlanGenerator(*con.context).Plan(std::move(logical));
		if (saw_op) {
			*saw_op = has_op(physical->Root(), expected_op);
		}
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		Fragmenter fragmenter(*con.context, *physical, dplan);
		auto &coord_root = fragmenter.Cut(physical->Root());
		REQUIRE(fragmenter.Refusal().empty());
		auto filters = PlanRuntimeFilters(dplan, fragmenter.StageRoots(), coord_root);
		con.Commit();
		return filters;
	};

	WorkerServer server(*db.instance, Endpoint::Parse("127.0.0.1:0"));
	const auto endpoint = server.BoundEndpoint().ToString();
	const vector<LogicalType> scan_types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
	const auto scan_plan = PlanQuery(con, "SELECT k, x, pad FROM '" + probe_file + "'");
	const auto expr_plan = PlanQuery(con, "SELECT k * 2 AS k, x, pad FROM '" + probe_file + "'");

	// Runs a Worker stage paused deterministically on credit after RG 0, delivers a late filter matching only
	// `match_key`, collects all emitted rows into `received(k, x)`, and runs `downstream_sql`.
	const auto run_mid_scan = [&](const string &plan_bytes, RuntimeFilter::Target target, int64_t match_key,
	                              int64_t split_key, const string &downstream_sql, bool expect_sqrt_error) {
		auto start =
		    MakeStageStart(endpoint, con, plan_bytes, scan_types, /*max_wait_ms=*/0, /*credit_bytes=*/1ULL << 20);
		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back(target);
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		Run(con, "CREATE OR REPLACE TEMP TABLE received(k BIGINT, x BIGINT)");
		Appender appender(con, "received");
		const auto append_chunk = [&](const AllocatedData &payload) {
			DataChunk rows;
			ChunkCodec::DecodeRows(payload.get(), payload.GetSize(), scan_types, rows);
			for (idx_t i = 0; i < rows.size(); i++) {
				appender.BeginRow();
				appender.Append<int64_t>(rows.GetValue(0, i).GetValue<int64_t>());
				appender.Append<int64_t>(rows.GetValue(1, i).GetValue<int64_t>());
				appender.EndRow();
			}
		};

		// Fill the 1 MiB credit window so RG 0 (containing split_key, x = -10) is emitted and the Worker pauses.
		idx_t bytes_before = 0;
		while (bytes_before < (1ULL << 20)) {
			REQUIRE(client.ReadNext(frame));
			REQUIRE(static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_ROWS);
			bytes_before += frame.payload.GetSize();
			append_chunk(frame.payload);
		}

		// Deliver a late filter matching only `match_key`, then grant credit on the same FIFO link.
		auto late_keys = MakeFilter(16, match_key, match_key + 1);
		late_keys->Shrink(1);
		client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, late_keys});
		client.SendCredit(0, 64ULL << 20);

		bool finished = false;
		while (!finished && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::EXCHANGE_ROWS) {
				client.SendCredit(0, frame.payload.GetSize());
				append_chunk(frame.payload);
			} else if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::STAGE_FINISHED) {
				finished = true;
			}
		}
		REQUIRE(finished);
		appender.Close();
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));

		auto res = con.Query(downstream_sql);
		if (expect_sqrt_error) {
			REQUIRE(GetText(con, "SELECT sum(x) FROM received WHERE k = " + std::to_string(split_key)) == "-10");
			REQUIRE(res->HasError());
			REQUIRE_THAT(res->GetError(), Contains("cannot take square root of a negative number"));
		} else {
			if (res->HasError()) {
				FAIL("downstream query failed: " << res->GetError());
			}
			REQUIRE(GetText(con, "SELECT sum(x) FROM received WHERE k = " + std::to_string(split_key)) == "5");
			const auto out = Rows(*res);
			REQUIRE(std::find(out.begin(), out.end(), std::to_string(match_key)) != out.end());
		}
	};

	SECTION("Aggregate probe below HAVING sqrt(sum(x)) > 0 disables late activation") {
		const string sql = "SELECT a.k FROM (SELECT k FROM probe GROUP BY k HAVING sqrt(sum(x)) > 0) a "
		                   "JOIN (SELECT k FROM build WHERE v + 1 = 4) b USING (k)";
		bool saw_agg = false;
		const auto filters = plan_filters(sql, &saw_agg, PhysicalOperatorType::HASH_GROUP_BY);
		REQUIRE(saw_agg);
		REQUIRE(filters.size() == 1);
		REQUIRE(filters[0].targets.size() == 1);
		REQUIRE(filters[0].targets[0].scan.IsValid());
		REQUIRE_FALSE(filters[0].targets[0].allow_late);

		const string downstream = "SELECT k FROM received GROUP BY k HAVING sqrt(sum(x)) > 0";
		auto target = filters[0].targets[0];
		target.stage = 0;
		target.scan = 0;
		target.column = 0;
		run_mid_scan(scan_plan, target, /*match_key=*/30721, /*split_key=*/5, downstream, /*expect_sqrt_error=*/false);

		// Negative control: forcing allow_late = true synthesizes partial group sum(x) = -10 and triggers sqrt error.
		target.allow_late = true;
		run_mid_scan(scan_plan, target, /*match_key=*/30721, /*split_key=*/5, downstream, /*expect_sqrt_error=*/true);
	}

	SECTION("Window probe below WHERE sqrt(sum(x) OVER (PARTITION BY k)) > 0 disables late activation") {
		// Cover both an ordered window (native PhysicalWindow with default optimizers) and an unordered partition-wide
		// window with window_self_join disabled.
		const bool ordered_window = GENERATE(false, true);
		if (!ordered_window) {
			Run(con, "SET disabled_optimizers = 'window_self_join'");
		}
		const string win_sql =
		    ordered_window
		        ? "SELECT a.k FROM (SELECT k, sum(x) OVER (PARTITION BY k ORDER BY x DESC) AS s FROM probe) a "
		          "JOIN (SELECT k FROM build WHERE v + 1 = 4) b USING (k) WHERE sqrt(a.s) > 0"
		        : "SELECT a.k FROM (SELECT k, sum(x) OVER (PARTITION BY k) AS s FROM probe) a "
		          "JOIN (SELECT k FROM build WHERE v + 1 = 4) b USING (k) WHERE sqrt(a.s) > 0";
		bool saw_window = false;
		const auto filters = plan_filters(win_sql, &saw_window, PhysicalOperatorType::WINDOW);
		if (!ordered_window) {
			Run(con, "RESET disabled_optimizers");
		}
		REQUIRE(saw_window);
		REQUIRE(filters.size() == 1);
		REQUIRE(filters[0].targets.size() == 1);
		REQUIRE(filters[0].targets[0].scan.IsValid());
		REQUIRE_FALSE(filters[0].targets[0].allow_late);

		const string downstream =
		    ordered_window
		        ? "SELECT k FROM (SELECT k, sum(x) OVER (PARTITION BY k ORDER BY x DESC) AS s FROM received) "
		          "WHERE sqrt(s) > 0"
		        : "SELECT k FROM (SELECT k, sum(x) OVER (PARTITION BY k) AS s FROM received) WHERE sqrt(s) > 0";
		auto target = filters[0].targets[0];
		target.stage = 0;
		target.scan = 0;
		target.column = 0;
		run_mid_scan(scan_plan, target, /*match_key=*/30721, /*split_key=*/5, downstream, /*expect_sqrt_error=*/false);

		// Negative control: forcing allow_late = true drops RG 15 and triggers the spurious sqrt error.
		target.allow_late = true;
		run_mid_scan(scan_plan, target, /*match_key=*/30721, /*split_key=*/5, downstream, /*expect_sqrt_error=*/true);
	}

	SECTION("Stage-root fallback with allow_late = false skips PutLateAbove mid-scan") {
		const string downstream = "SELECT k FROM received GROUP BY k HAVING sqrt(sum(x)) > 0";
		RuntimeFilter::Target target {/*stage=*/0, /*scan=*/optional_idx(), /*column=*/0, /*allow_late=*/false};
		run_mid_scan(expr_plan, target, /*match_key=*/61442, /*split_key=*/10, downstream, /*expect_sqrt_error=*/false);

		target.allow_late = true;
		run_mid_scan(expr_plan, target, /*match_key=*/61442, /*split_key=*/10, downstream, /*expect_sqrt_error=*/true);
	}

	SECTION("Eager filter arrival still applies static PushInto and PutAbove when allow_late = false") {
		const bool stage_root = GENERATE(false, true);
		const int64_t match_key = stage_root ? 61442 : 30721;
		const auto &plan_bytes = stage_root ? expr_plan : scan_plan;

		auto start = MakeStageStart(endpoint, con, plan_bytes, scan_types, /*max_wait_ms=*/5000);
		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back({/*stage=*/0, stage_root ? optional_idx() : optional_idx(0), /*column=*/0,
		                      /*allow_late=*/false});
		start.filters.push_back(std::move(rf));

		FilterProtocolClient client(endpoint);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		// Deliver filter promptly before the 5s wait expires so ApplyRuntimeFilters takes the eager static path.
		auto eager_keys = MakeFilter(16, match_key, match_key + 1);
		eager_keys->Shrink(1);
		client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, eager_keys});

		idx_t total_rows = 0;
		std::set<int64_t> seen_keys;
		bool finished = false;
		while (!finished && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::EXCHANGE_ROWS) {
				client.SendCredit(0, frame.payload.GetSize());
				DataChunk rows;
				ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), scan_types, rows);
				total_rows += rows.size();
				for (idx_t i = 0; i < rows.size(); i++) {
					seen_keys.insert(rows.GetValue(0, i).GetValue<int64_t>());
				}
			} else if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::STAGE_FINISHED) {
				finished = true;
			}
		}
		REQUIRE(finished);
		REQUIRE(seen_keys.count(match_key) == 1);
		REQUIRE(seen_keys.count(stage_root ? 10 : 5) == 0);
		REQUIRE(total_rows <= 16);
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
	}

	SECTION("Malformed target bounds still throw SerializationException when allow_late = false and max_wait_ms = 0") {
		const auto small_file = directory.Path("bounds.parquet");
		Run(con, "COPY (SELECT range AS k FROM range(10)) TO '" + small_file + "'");
		const auto plain_plan = PlanQuery(con, "SELECT k FROM '" + small_file + "'");
		const auto virtual_plan = PlanQuery(con, "SELECT 1 FROM '" + small_file + "'");

		const auto require_rejected = [&](const string &plan_bytes, vector<LogicalType> types,
		                                  RuntimeFilter::Target bad_target, const string &expected_msg) {
			REQUIRE_FALSE(bad_target.allow_late);
			auto start = MakeStageStart(endpoint, con, plan_bytes, std::move(types), /*max_wait_ms=*/0);
			RuntimeFilter rf;
			rf.id = 0;
			rf.targets.push_back(bad_target);
			start.filters.push_back(std::move(rf));

			FilterProtocolClient client(endpoint);
			client.Send(MessageType::START_QUERY, start);
			Frame frame;
			REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
			client.SendEmpty(MessageType::RUN_QUERY);
			bool got_failed = false;
			while (client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::QUERY_FAILED) {
					got_failed = true;
					break;
				}
				if (type == MessageType::STAGE_FINISHED) {
					client.Send(MessageType::STOP_QUERY, StopQueryMessage());
					client.WaitFor(MessageType::QUERY_STOPPED, frame);
					FAIL("expected QUERY_FAILED, but stage finished without error");
				}
			}
			REQUIRE(got_failed);
			const auto failed = DecodeMessage<QueryFailedMessage>(frame.payload);
			REQUIRE(failed.error.Type() == ExceptionType::SERIALIZATION);
			REQUIRE_THAT(failed.error.Message(), Contains(expected_msg));
			client.Send(MessageType::STOP_QUERY, StopQueryMessage());
			REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
		};

		// target.scan >= scans.size()
		require_rejected(plain_plan, {LogicalType::BIGINT}, {0, optional_idx(1), 0, /*allow_late=*/false},
		                 "a runtime filter is for a scan that the stage does not have");
		// !target.scan.IsValid() and target.column >= root.types.size()
		require_rejected(plain_plan, {LogicalType::BIGINT}, {0, optional_idx(), 1, /*allow_late=*/false},
		                 "a runtime filter targets a column that the stage does not have");
		// target.scan valid and target.column >= scan.column_ids.size()
		require_rejected(plain_plan, {LogicalType::BIGINT}, {0, optional_idx(0), 1, /*allow_late=*/false},
		                 "a runtime filter targets a column that the scan does not have");
		// target.scan valid and target.column is a non-filterable virtual column
		require_rejected(virtual_plan, {LogicalType::INTEGER}, {0, optional_idx(0), 0, /*allow_late=*/false},
		                 "a runtime filter targets a column that the scan cannot filter");
	}

	SECTION("RuntimeFilter::Target wire serialization round-trips allow_late and defaults missing tag 103 to true") {
		const auto round_trip = [](const RuntimeFilter::Target &input, idx_t &wire_bytes) {
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			input.Serialize(serializer);
			serializer.End();
			wire_bytes = stream.GetPosition();
			stream.Rewind();
			BinaryDeserializer deserializer(stream);
			deserializer.Begin();
			auto decoded = RuntimeFilter::Target::Deserialize(deserializer);
			deserializer.End();
			return decoded;
		};

		idx_t true_bytes = 0;
		idx_t false_bytes = 0;
		const RuntimeFilter::Target allow_target {2, optional_idx(1), 3, /*allow_late=*/true};
		const RuntimeFilter::Target disallow_target {2, optional_idx(), 3, /*allow_late=*/false};
		const auto dec_allow = round_trip(allow_target, true_bytes);
		const auto dec_disallow = round_trip(disallow_target, false_bytes);

		REQUIRE(dec_allow.stage == 2);
		REQUIRE(dec_allow.scan == optional_idx(1));
		REQUIRE(dec_allow.column == 3);
		REQUIRE(dec_allow.allow_late);

		REQUIRE(dec_disallow.stage == 2);
		REQUIRE_FALSE(dec_disallow.scan.IsValid());
		REQUIRE(dec_disallow.column == 3);
		REQUIRE_FALSE(dec_disallow.allow_late);
		// allow_late == true is omitted by WritePropertyWithDefault, so false carries the extra field 103.
		REQUIRE(false_bytes > true_bytes);

		// Omitting tag 103 on the wire defaults allow_late to true.
		{
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			serializer.WriteProperty<uint32_t>(100, "stage", 4);
			serializer.WriteProperty<optional_idx>(101, "scan", optional_idx(0));
			serializer.WriteProperty<idx_t>(102, "column", 1);
			serializer.End();
			stream.Rewind();
			BinaryDeserializer deserializer(stream);
			deserializer.Begin();
			const auto decoded = RuntimeFilter::Target::Deserialize(deserializer);
			deserializer.End();
			REQUIRE(decoded.stage == 4);
			REQUIRE(decoded.scan == optional_idx(0));
			REQUIRE(decoded.column == 1);
			REQUIRE(decoded.allow_late);
		}
		// Explicitly writing tag 103 = true also decodes as true.
		{
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			serializer.WriteProperty<uint32_t>(100, "stage", 4);
			serializer.WriteProperty<optional_idx>(101, "scan", optional_idx(0));
			serializer.WriteProperty<idx_t>(102, "column", 1);
			serializer.WriteProperty(103, "allow_late", true);
			serializer.End();
			stream.Rewind();
			BinaryDeserializer deserializer(stream);
			deserializer.Begin();
			const auto decoded = RuntimeFilter::Target::Deserialize(deserializer);
			deserializer.End();
			REQUIRE(decoded.allow_late);
		}
		// StartQueryMessage round-trips mixed allow_late targets cleanly.
		{
			auto start = MakeStageStart(endpoint, con, scan_plan, scan_types, /*max_wait_ms=*/0);
			RuntimeFilter rf;
			rf.id = 0;
			rf.targets.push_back({0, optional_idx(0), 0, /*allow_late=*/false});
			rf.targets.push_back({0, optional_idx(), 0, /*allow_late=*/true});
			start.filters.push_back(std::move(rf));
			const auto encoded = EncodeMessage(start);
			auto payload = Allocator::DefaultAllocator().Allocate(encoded->GetPosition());
			memcpy(payload.get(), encoded->GetData(), encoded->GetPosition());
			const auto decoded = DecodeMessage<StartQueryMessage>(payload);
			REQUIRE(decoded.filters.size() == 1);
			REQUIRE(decoded.filters[0].targets.size() == 2);
			REQUIRE_FALSE(decoded.filters[0].targets[0].allow_late);
			REQUIRE(decoded.filters[0].targets[1].allow_late);
		}
	}
}

TEST_CASE("PlanRuntimeFilters sets allow_late accurately across operators, stages, and DAGs (DSK-FILTER-017)",
          "[runtime_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	TestDirectory directory;

	const auto make_hash_join = [&](PhysicalPlan &pplan, PhysicalOperator &left, PhysicalOperator &right,
	                                JoinType join_type, idx_t left_col, idx_t right_col) -> PhysicalHashJoin & {
		vector<JoinCondition> conds;
		conds.emplace_back(make_uniq<BoundReferenceExpression>(left.types[left_col], left_col),
		                   make_uniq<BoundReferenceExpression>(right.types[right_col], right_col),
		                   ExpressionType::COMPARE_EQUAL);
		vector<LogicalType> out_types = left.types;
		out_types.insert(out_types.end(), right.types.begin(), right.types.end());
		LogicalComparisonJoin logical(join_type);
		logical.types = out_types;
		return pplan
		    .Make<PhysicalHashJoin>(logical, left, right, std::move(conds), join_type, vector<ProjectionIndex>(),
		                            vector<ProjectionIndex>(), vector<LogicalType>(), left.estimated_cardinality,
		                            nullptr)
		    .Cast<PhysicalHashJoin>();
	};

	const auto add_stage = [](PhysicalPlan &pplan, DistributedPlan &dplan,
	                          vector<reference<PhysicalOperator>> &stage_roots, PhysicalOperator &root,
	                          bool coordinator_stage = false) -> PhysicalTableScan & {
		Stage stage;
		stage.id = NumericCast<uint32_t>(dplan.stages.size());
		stage.participants = coordinator_stage ? vector<idx_t> {dplan.Coordinator()} : vector<idx_t> {0, 1, 2};
		Exchange exchange;
		exchange.id = stage.id;
		exchange.kind = ExchangeKind::REPARTITION;
		exchange.types = root.types;
		exchange.producers = stage.participants;
		auto &src = CreateExchangeSource(pplan, exchange, root.estimated_cardinality);
		dplan.stages.push_back(std::move(stage));
		dplan.exchanges.push_back(std::move(exchange));
		stage_roots.push_back(root);
		return src;
	};

	const auto make_hash_agg = [&](PhysicalPlan &pplan, PhysicalOperator &child) -> PhysicalOperator & {
		vector<unique_ptr<Expression>> groups;
		groups.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
		auto &agg = pplan.Make<PhysicalHashAggregate>(
		    context, vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT}, vector<unique_ptr<Expression>>(),
		    std::move(groups), vector<GroupingSet>(), vector<unsafe_vector<ProjectionIndex>>(), idx_t(30000),
		    TupleDataValidityType::CAN_HAVE_NULL_VALUES, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		agg.children.push_back(child);
		return agg;
	};

	SECTION("SQL plans preserve allow_late = true on row-preserving operators and set false below grouping/windowing") {
		for (idx_t f = 0; f < 3; f++) {
			const int64_t base = NumericCast<int64_t>(f * 20000);
			Run(con, "COPY (SELECT (i + 1) * 100000::BIGINT AS k, (i % 100)::BIGINT AS x FROM range(" +
			             std::to_string(base) + ", " + std::to_string(base + 20000) + ") r(i)) TO '" +
			             directory.Path("pl_probe_" + std::to_string(f) + ".parquet") + "' (FORMAT parquet)");
		}
		for (idx_t f = 0; f < 3; f++) {
			const int64_t base = NumericCast<int64_t>(f * 66667);
			Run(con, "COPY (SELECT ((i % 60000) + 1) * 100000::BIGINT AS k, i % 1000 AS v FROM range(" +
			             std::to_string(base) + ", " + std::to_string(base + 66667) + ") r(i)) TO '" +
			             directory.Path("pl_build_" + std::to_string(f) + ".parquet") + "' (FORMAT parquet)");
		}
		for (idx_t f = 0; f < 3; f++) {
			const int64_t base = NumericCast<int64_t>(f * 16667);
			Run(con, "COPY (SELECT (i + 1) * 100000::BIGINT AS k, i % 1000 AS v FROM range(" + std::to_string(base) +
			             ", " + std::to_string(base + 16667) + ") r(i)) TO '" +
			             directory.Path("pl_small_" + std::to_string(f) + ".parquet") + "' (FORMAT parquet)");
		}
		Run(con, "CREATE VIEW probe AS SELECT * FROM '" + directory.Path("pl_probe_*.parquet") + "'");
		Run(con, "CREATE VIEW build AS SELECT * FROM '" + directory.Path("pl_build_*.parquet") + "'");
		Run(con, "CREATE VIEW build_sm AS SELECT * FROM '" + directory.Path("pl_small_*.parquet") + "'");

		const auto plan_sql_filters = [&](const string &sql, bool allow_eager_only = true) {
			con.BeginTransaction();
			auto physical = PhysicalPlanGenerator(context).Plan(con.ExtractPlan(sql));
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			Fragmenter fragmenter(context, *physical, dplan);
			auto &coord_root = fragmenter.Cut(physical->Root());
			REQUIRE(fragmenter.Refusal().empty());
			auto filters = PlanRuntimeFilters(dplan, fragmenter.StageRoots(), coord_root, allow_eager_only);
			con.Commit();
			return filters;
		};

		// Plain scan, FILTER, PROJECTION, ORDER_BY, and HASH_JOIN without grouping above all keep allow_late = true.
		const vector<string> allow_queries = {
		    "SELECT p.k FROM probe p JOIN (SELECT k FROM build WHERE v % 1000 < 2) b USING (k)",
		    "SELECT p.k, p.y FROM (SELECT k, x + 1 AS y FROM probe WHERE x >= 0) p "
		    "JOIN (SELECT k FROM build WHERE v % 1000 < 2) b USING (k)",
		    "SELECT o.k FROM (SELECT k, x FROM probe ORDER BY x, k) o "
		    "JOIN (SELECT k FROM build WHERE v % 1000 < 2) b USING (k)",
		};
		for (const auto &sql : allow_queries) {
			INFO(sql);
			for (const bool allow_eager_only : {true, false}) {
				const auto filters = plan_sql_filters(sql, allow_eager_only);
				REQUIRE(filters.size() == 1);
				REQUIRE_FALSE(filters[0].targets.empty());
				for (const auto &target : filters[0].targets) {
					REQUIRE(target.allow_late);
				}
			}
		}

		// Inner HASH_JOIN without grouping above keeps allow_late = true on both equijoin partners.
		Run(con, "SET disabled_optimizers = 'join_order'");
		{
			const auto filters = plan_sql_filters(
			    "SELECT ab.k, ab.s FROM (SELECT p1.k, p1.x + p2.x AS s FROM probe p1 JOIN probe p2 ON p1.k = p2.k) ab "
			    "JOIN (SELECT k FROM build_sm WHERE v % 1000 < 2) b USING (k)");
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() >= 2);
			for (const auto &target : filters[0].targets) {
				REQUIRE(target.allow_late);
			}
		}
		Run(con, "RESET disabled_optimizers");

		// HASH_GROUP_BY over an equijoin sets allow_late = false on ALL targets (both partners), and is completely
		// pruned when allow_eager_only = false.
		{
			const string sql =
			    "SELECT ab.k FROM (SELECT p1.k, sum(p1.x + p2.x) AS s FROM probe p1 JOIN probe p2 ON p1.k = p2.k "
			    "GROUP BY p1.k) ab JOIN (SELECT k FROM build_sm WHERE v % 1000 < 2) b USING (k)";
			const auto filters = plan_sql_filters(sql);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() >= 2);
			for (const auto &target : filters[0].targets) {
				REQUIRE_FALSE(target.allow_late);
			}
			REQUIRE(plan_sql_filters(sql, /*allow_eager_only=*/false).empty());
		}

		// Stage-root fallback below a two-stage split HASH_GROUP_BY (k * 2 cannot push into Parquet scan) gets
		// allow_late = false, and is completely pruned when allow_eager_only = false.
		{
			const string sql =
			    "SELECT a.k FROM (SELECT k FROM (SELECT k * 2 AS k, x FROM probe) p GROUP BY k HAVING sum(x) > 0) a "
			    "JOIN (SELECT k * 2 AS k FROM build_sm WHERE v % 1000 < 2) b USING (k)";
			const auto filters = plan_sql_filters(sql);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() == 1);
			REQUIRE_FALSE(filters[0].targets[0].scan.IsValid());
			REQUIRE_FALSE(filters[0].targets[0].allow_late);
			REQUIRE(plan_sql_filters(sql, /*allow_eager_only=*/false).empty());
		}
	}

	SECTION("Stage-root fallback below vs above HASH_GROUP_BY, PERFECT_HASH_GROUP_BY, WINDOW, and ORDER_BY") {
		// 1. Stage 0 (stage-root fallback) below Stage 1 HASH_GROUP_BY:
		//    col 0 (group key) pushes to Stage 0 with allow_late = false;
		//    col 1 (aggregate output) stops above HASH_GROUP_BY on Stage 1 with allow_late = true.
		for (const idx_t out_col : {idx_t(0), idx_t(1)}) {
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_root = pplan.Make<PhysicalEmptyResult>(
			    vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT}, idx_t(30000));
			auto &s0_src = add_stage(pplan, dplan, stage_roots, s0_root);
			auto &agg = make_hash_agg(pplan, s0_src);
			auto &s1_src = add_stage(pplan, dplan, stage_roots, agg);

			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join = make_hash_join(pplan, s1_src, build, JoinType::INNER, out_col, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
			const auto pruned = PlanRuntimeFilters(dplan, stage_roots, join, /*allow_eager_only=*/false);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() == 1);
			const auto &t = filters[0].targets[0];
			REQUIRE_FALSE(t.scan.IsValid());
			if (out_col == 0) {
				REQUIRE(t.stage == 0);
				REQUIRE_FALSE(t.allow_late);
				REQUIRE(pruned.empty());
			} else {
				REQUIRE(t.stage == 1);
				REQUIRE(t.allow_late);
				REQUIRE(pruned.size() == 1);
				REQUIRE(pruned[0].targets.size() == 1);
				REQUIRE(pruned[0].targets[0].stage == 1);
				REQUIRE(pruned[0].targets[0].allow_late);
			}
		}

		// 2. Stage 0 itself contains HASH_GROUP_BY over a non-pushdown leaf (no grouping above Stage 0):
		//    the stage-root fallback sits ABOVE HASH_GROUP_BY, so allow_late stays true!
		{
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &leaf = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                             idx_t(30000));
			auto &agg = make_hash_agg(pplan, leaf);
			auto &s0_src = add_stage(pplan, dplan, stage_roots, agg);

			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join = make_hash_join(pplan, s0_src, build, JoinType::INNER, 0, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() == 1);
			REQUIRE(filters[0].targets[0].stage == 0);
			REQUIRE_FALSE(filters[0].targets[0].scan.IsValid());
			REQUIRE(filters[0].targets[0].allow_late);
		}

		// 3. PERFECT_HASH_GROUP_BY: col 0 pushes to Stage 0 with allow_late = false; col 1 falls back on Stage 1
		//    above PERFECT_HASH_GROUP_BY with allow_late = true.
		for (const idx_t out_col : {idx_t(0), idx_t(1)}) {
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_root = pplan.Make<PhysicalEmptyResult>(
			    vector<LogicalType> {LogicalType::TINYINT, LogicalType::BIGINT}, idx_t(30000));
			auto &s0_src = add_stage(pplan, dplan, stage_roots, s0_root);

			auto stats = NumericStats::CreateUnknown(LogicalType::TINYINT);
			NumericStats::SetMin(stats, Value::TINYINT(0));
			NumericStats::SetMax(stats, Value::TINYINT(99));
			vector<unique_ptr<BaseStatistics>> group_stats;
			group_stats.push_back(stats.ToUnique());
			vector<unique_ptr<Expression>> groups;
			groups.push_back(make_uniq<BoundReferenceExpression>(LogicalType::TINYINT, 0));
			auto &ph = pplan.Make<PhysicalPerfectHashAggregate>(
			    context, vector<LogicalType> {LogicalType::TINYINT, LogicalType::BIGINT},
			    vector<unique_ptr<Expression>>(), std::move(groups), group_stats, vector<idx_t> {7}, idx_t(30000));
			ph.children.push_back(s0_src);
			auto &s1_src = add_stage(pplan, dplan, stage_roots, ph);

			const auto key_type = out_col == 0 ? LogicalType::TINYINT : LogicalType::BIGINT;
			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {key_type}, idx_t(100));
			auto &join = make_hash_join(pplan, s1_src, build, JoinType::INNER, out_col, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
			const auto pruned = PlanRuntimeFilters(dplan, stage_roots, join, /*allow_eager_only=*/false);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() == 1);
			const auto &t = filters[0].targets[0];
			REQUIRE_FALSE(t.scan.IsValid());
			if (out_col == 0) {
				REQUIRE(t.stage == 0);
				REQUIRE_FALSE(t.allow_late);
				REQUIRE(pruned.empty());
			} else {
				REQUIRE(t.stage == 1);
				REQUIRE(t.allow_late);
				REQUIRE(pruned.size() == 1);
				REQUIRE(pruned[0].targets.size() == 1);
				REQUIRE(pruned[0].targets[0].stage == 1);
				REQUIRE(pruned[0].targets[0].allow_late);
			}
		}

		// 4. WINDOW partitioned by col 0: col 0 pushes to Stage 0 with allow_late = false; col 1 (window output)
		//    falls back on Stage 1 above WINDOW with allow_late = true.
		for (const idx_t out_col : {idx_t(0), idx_t(1)}) {
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_root = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(30000));
			auto &s0_src = add_stage(pplan, dplan, stage_roots, s0_root);

			auto win_fn = make_uniq<BoundWindowFunction>(
			    WindowFunction("row_number", {}, LogicalType::BIGINT, ExpressionType::WINDOW_ROW_NUMBER));
			auto win_expr = make_uniq<BoundWindowExpression>(LogicalType::BIGINT, nullptr, std::move(win_fn), nullptr);
			win_expr->PartitionsMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
			vector<unique_ptr<Expression>> select_list;
			select_list.push_back(std::move(win_expr));
			auto &window = pplan.Make<PhysicalWindow>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                          std::move(select_list), idx_t(30000));
			window.children.push_back(s0_src);
			auto &s1_src = add_stage(pplan, dplan, stage_roots, window);

			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join = make_hash_join(pplan, s1_src, build, JoinType::INNER, out_col, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
			const auto pruned = PlanRuntimeFilters(dplan, stage_roots, join, /*allow_eager_only=*/false);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() == 1);
			const auto &t = filters[0].targets[0];
			REQUIRE_FALSE(t.scan.IsValid());
			if (out_col == 0) {
				REQUIRE(t.stage == 0);
				REQUIRE_FALSE(t.allow_late);
				REQUIRE(pruned.empty());
			} else {
				REQUIRE(t.stage == 1);
				REQUIRE(t.allow_late);
				REQUIRE(pruned.size() == 1);
				REQUIRE(pruned[0].targets.size() == 1);
				REQUIRE(pruned[0].targets[0].stage == 1);
				REQUIRE(pruned[0].targets[0].allow_late);
			}
		}

		// 5. ORDER_BY without grouping above keeps allow_late = true on Stage 0 fallback.
		{
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_root = pplan.Make<PhysicalEmptyResult>(
			    vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT}, idx_t(30000));
			auto &s0_src = add_stage(pplan, dplan, stage_roots, s0_root);

			vector<BoundOrderByNode> orders;
			orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1));
			auto &order = pplan.Make<PhysicalOrder>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
			                                        std::move(orders), vector<idx_t>(), idx_t(30000));
			order.children.push_back(s0_src);
			auto &s1_src = add_stage(pplan, dplan, stage_roots, order);

			auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join = make_hash_join(pplan, s1_src, build, JoinType::INNER, 0, 0);

			const auto filters = PlanRuntimeFilters(dplan, stage_roots, join);
			REQUIRE(filters.size() == 1);
			REQUIRE(filters[0].targets.size() == 1);
			REQUIRE(filters[0].targets[0].stage == 0);
			REQUIRE_FALSE(filters[0].targets[0].scan.IsValid());
			REQUIRE(filters[0].targets[0].allow_late);
		}
	}

	SECTION("AddTarget deduplication and VisitedMap propagate allow_late = false across re-visited stages") {
		const bool allow_first = GENERATE(true, false);
		const bool via_coordinator_stage = GENERATE(false, true);

		// Stage 0: shared leaf (tested with a real Parquet scan to verify scan-target merging, plus fallback stage).
		const auto shared_file = directory.Path("shared_dag.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS k, (range % 10)::BIGINT AS x FROM range(30000)) TO '" + shared_file +
		             "' (FORMAT parquet)");

		con.BeginTransaction();
		auto scan_pplan =
		    PhysicalPlanGenerator(context).Plan(con.ExtractPlan("SELECT k, x FROM '" + shared_file + "'"));
		auto &pplan = *scan_pplan;
		DistributedPlan dplan;
		dplan.workers = {"w0", "w1", "w2"};
		vector<reference<PhysicalOperator>> stage_roots;

		// Stage 0: real Parquet scan (scan target)
		auto &s0_src = add_stage(pplan, dplan, stage_roots, pplan.Root());
		// Stage 1: intermediate pass-through stage (either Worker or Coordinator stage) so VisitedMap must re-visit
		// Stage 1 when the second branch arrives with allow_late = false!
		vector<unique_ptr<Expression>> pass_exprs;
		pass_exprs.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
		pass_exprs.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1));
		auto &pass = pplan.Make<PhysicalProjection>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
		                                            std::move(pass_exprs), idx_t(30000));
		pass.children.push_back(s0_src);
		auto &s1_src_a = add_stage(pplan, dplan, stage_roots, pass, via_coordinator_stage);
		auto &s1_src_b = CreateExchangeSource(pplan, dplan.exchanges[1], idx_t(30000));

		// Branch A: plain pass-through (allow_late = true); Branch B: HASH_GROUP_BY (allow_late = false).
		auto &agg_branch = make_hash_agg(pplan, s1_src_b);
		ArenaLinkedList<reference<PhysicalOperator>> union_children(pplan.ArenaRef());
		if (allow_first) {
			union_children.push_back(s1_src_a);
			union_children.push_back(agg_branch);
		} else {
			union_children.push_back(agg_branch);
			union_children.push_back(s1_src_a);
		}
		auto &uni = pplan.Make<PhysicalUnion>(vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT},
		                                      union_children, idx_t(60000), true);
		auto &build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
		auto &outer = make_hash_join(pplan, uni, build, JoinType::INNER, 0, 0);

		const auto filters = PlanRuntimeFilters(dplan, stage_roots, outer);
		const auto pruned = PlanRuntimeFilters(dplan, stage_roots, outer, /*allow_eager_only=*/false);
		con.Commit();

		REQUIRE(filters.size() == 1);
		REQUIRE(filters[0].targets.size() == 1);
		REQUIRE(filters[0].targets[0].stage == 0);
		REQUIRE(filters[0].targets[0].scan == optional_idx(0));
		REQUIRE_FALSE(filters[0].targets[0].allow_late);
		// Pruning runs after full DAG deduplication: even when allow_first == true visits Stage 0 first with
		// allow_late = true, the intersected allow_late == false target is pruned.
		REQUIRE(pruned.empty());
	}

	SECTION("allow_eager_only = false prunes mixed targets, preserves dense ids, and updates ReducesRows") {
		// 1. Mixed filter (allow_late = false + allow_late = true) preceded by an eager-only filter and followed by a
		//    late-eligible filter: eager-only filter is dropped, only the allow_late = true target of the mixed filter
		//    survives, and surviving filter IDs remain densely numbered 0, 1.
		{
			PhysicalPlan pplan(Allocator::DefaultAllocator());
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			const vector<LogicalType> kv_types = {LogicalType::BIGINT, LogicalType::BIGINT};
			auto &s0_src =
			    add_stage(pplan, dplan, stage_roots, pplan.Make<PhysicalEmptyResult>(kv_types, idx_t(30000)));
			auto &s1_src =
			    add_stage(pplan, dplan, stage_roots, pplan.Make<PhysicalEmptyResult>(kv_types, idx_t(30000)));
			auto &s2_src =
			    add_stage(pplan, dplan, stage_roots, pplan.Make<PhysicalEmptyResult>(kv_types, idx_t(30000)));
			auto &s3_src =
			    add_stage(pplan, dplan, stage_roots, pplan.Make<PhysicalEmptyResult>(kv_types, idx_t(30000)));

			// Join 0: eager-only target on Stage 0 (below HASH_GROUP_BY).
			auto &agg0 = make_hash_agg(pplan, s0_src);
			auto &build0 = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join0 = make_hash_join(pplan, agg0, build0, JoinType::INNER, 0, 0);

			// Join 1: mixed filter over UNION(Stage 1 [allow_late = true], HASH_GROUP_BY(Stage 2) [allow_late =
			// false]).
			auto &agg2 = make_hash_agg(pplan, s2_src);
			ArenaLinkedList<reference<PhysicalOperator>> mixed_children(pplan.ArenaRef());
			mixed_children.push_back(s1_src);
			mixed_children.push_back(agg2);
			auto &mixed_union = pplan.Make<PhysicalUnion>(kv_types, mixed_children, idx_t(60000), true);
			auto &build1 = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join1 = make_hash_join(pplan, mixed_union, build1, JoinType::INNER, 0, 0);

			// Join 2: late-eligible target on Stage 3.
			auto &build2 = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &join2 = make_hash_join(pplan, s3_src, build2, JoinType::INNER, 0, 0);

			ArenaLinkedList<reference<PhysicalOperator>> top_children(pplan.ArenaRef());
			top_children.push_back(join0);
			top_children.push_back(join1);
			top_children.push_back(join2);
			auto &top_union = pplan.Make<PhysicalUnion>(join0.types, top_children, idx_t(90000), true);

			const auto all_filters = PlanRuntimeFilters(dplan, stage_roots, top_union, /*allow_eager_only=*/true);
			REQUIRE(all_filters.size() == 3);
			REQUIRE(all_filters[0].id == 0);
			REQUIRE(all_filters[0].targets.size() == 1);
			REQUIRE(all_filters[0].targets[0].stage == 0);
			REQUIRE_FALSE(all_filters[0].targets[0].allow_late);
			REQUIRE(all_filters[1].id == 1);
			REQUIRE(all_filters[1].targets.size() == 2);
			REQUIRE(all_filters[1].targets[0].stage == 1);
			REQUIRE(all_filters[1].targets[0].allow_late);
			REQUIRE(all_filters[1].targets[1].stage == 2);
			REQUIRE_FALSE(all_filters[1].targets[1].allow_late);
			REQUIRE(all_filters[2].id == 2);
			REQUIRE(all_filters[2].targets.size() == 1);
			REQUIRE(all_filters[2].targets[0].stage == 3);
			REQUIRE(all_filters[2].targets[0].allow_late);

			const auto pruned = PlanRuntimeFilters(dplan, stage_roots, top_union, /*allow_eager_only=*/false);
			REQUIRE(pruned.size() == 2);
			REQUIRE(pruned[0].id == 0);
			REQUIRE(pruned[0].join == 1);
			REQUIRE(pruned[0].targets.size() == 1);
			REQUIRE(pruned[0].targets[0].stage == 1);
			REQUIRE(pruned[0].targets[0].allow_late);
			REQUIRE(pruned[1].id == 1);
			REQUIRE(pruned[1].join == 2);
			REQUIRE(pruned[1].targets.size() == 1);
			REQUIRE(pruned[1].targets[0].stage == 3);
			REQUIRE(pruned[1].targets[0].allow_late);
		}

		// 2. Downstream ReducesRows must not treat a pruned eager-only filter as reducing its build stage:
		//    Stage 0 (unfiltered Parquet scan, 5000 rows) is targeted only by an eager-only Coordinator filter.
		//    Stage 2 joins Stage 1 (30000 rows) against Stage 0 (5000 rows): worthwhile ONLY if Stage 0 is filtered
		//    (5000 * 1 < 30000), NOT if unfiltered (5000 * 10 >= 30000).
		{
			const auto build_file = directory.Path("reduces_build.parquet");
			const auto probe_file = directory.Path("reduces_probe.parquet");
			Run(con, "COPY (SELECT range::BIGINT AS k, (range % 10)::BIGINT AS x FROM range(5000)) TO '" + build_file +
			             "' (FORMAT parquet)");
			Run(con, "COPY (SELECT range::BIGINT AS k, (range % 10)::BIGINT AS x FROM range(30000)) TO '" + probe_file +
			             "' (FORMAT parquet)");

			con.BeginTransaction();
			auto build_plan =
			    PhysicalPlanGenerator(context).Plan(con.ExtractPlan("SELECT k, x FROM '" + build_file + "'"));
			auto probe_plan =
			    PhysicalPlanGenerator(context).Plan(con.ExtractPlan("SELECT k, x FROM '" + probe_file + "'"));
			auto &pplan = *build_plan;
			DistributedPlan dplan;
			dplan.workers = {"w0", "w1", "w2"};
			vector<reference<PhysicalOperator>> stage_roots;

			auto &s0_src_outer = add_stage(pplan, dplan, stage_roots, build_plan->Root());
			auto &s0_src_inner =
			    CreateExchangeSource(pplan, dplan.exchanges[0], build_plan->Root().estimated_cardinality);
			auto &s1_src = add_stage(pplan, dplan, stage_roots, probe_plan->Root());

			// Stage 2: inner join probing Stage 1 with unfiltered Stage 0 build side.
			auto &inner_join = make_hash_join(pplan, s1_src, s0_src_inner, JoinType::INNER, 0, 0);
			add_stage(pplan, dplan, stage_roots, inner_join);

			// Coordinator: outer join probing HASH_GROUP_BY(Stage 0) with small build (100 rows, ReducesRows == true).
			auto &agg = make_hash_agg(pplan, s0_src_outer);
			auto &small_build = pplan.Make<PhysicalEmptyResult>(vector<LogicalType> {LogicalType::BIGINT}, idx_t(100));
			auto &outer_join = make_hash_join(pplan, agg, small_build, JoinType::INNER, 0, 0);

			const auto with_eager = PlanRuntimeFilters(dplan, stage_roots, outer_join, /*allow_eager_only=*/true);
			const auto without_eager = PlanRuntimeFilters(dplan, stage_roots, outer_join, /*allow_eager_only=*/false);
			con.Commit();

			REQUIRE(with_eager.size() == 2);
			REQUIRE(with_eager[0].id == 0);
			REQUIRE(with_eager[0].targets.size() == 1);
			REQUIRE(with_eager[0].targets[0].stage == 0);
			REQUIRE_FALSE(with_eager[0].targets[0].allow_late);
			REQUIRE(with_eager[1].id == 1);
			REQUIRE(with_eager[1].stage == optional_idx(2));
			REQUIRE(with_eager[1].targets.size() == 1);
			REQUIRE(with_eager[1].targets[0].stage == 1);
			REQUIRE(with_eager[1].targets[0].allow_late);

			// With allow_eager_only = false, Filter 0 on Stage 0 is pruned, so ReducesRows(Stage 0) is false and
			// Stage 2's inner join does not falsely believe its build side is filtered.
			REQUIRE(without_eager.empty());
		}
	}
}

TEST_CASE("All-or-nothing agreement for allow_late = false runtime filters (DSK-FILTER-017)", "[runtime_filter]") {
	DBConfig config;
	config.SetOptionByName("threads", Value::UBIGINT(1));
	DuckDB db0(nullptr, &config);
	DuckDB db1(nullptr, &config);
	Connection con0(db0);
	TestDirectory directory;

	// Key k = 5 is split across Worker 0 (x = -10) and Worker 1 (x = +15) so global sum(x) = +5 > 0.
	// If Worker 1 drops (5, +15) while Worker 0 emits (5, -10), downstream sqrt(sum(x)) fails!
	const auto file_w0 = directory.Path("probe_w0.parquet");
	const auto file_w1 = directory.Path("probe_w1.parquet");
	Run(con0, "COPY (SELECT 5::BIGINT AS k, -10::BIGINT AS x) TO '" + file_w0 + "' (FORMAT parquet)");
	Run(con0, "COPY (SELECT * FROM (VALUES (5::BIGINT, 15::BIGINT), (30721::BIGINT, 16::BIGINT)) t(k, x)) TO '" +
	              file_w1 + "' (FORMAT parquet)");
	Run(con0, "SET ieee_floating_point_ops = false");

	WorkerServer server0(*db0.instance, Endpoint::Parse("127.0.0.1:0"));
	WorkerServer server1(*db1.instance, Endpoint::Parse("127.0.0.1:0"));
	const auto ep0 = server0.BoundEndpoint().ToString();
	const auto ep1 = server1.BoundEndpoint().ToString();
	const vector<LogicalType> kv_types = {LogicalType::BIGINT, LogicalType::BIGINT};

	const auto make_two_worker_start = [&](idx_t position, const string &plan_bytes, uint32_t max_wait_ms,
	                                       const RuntimeFilter &rf) {
		StartQueryMessage start;
		start.query_id = "rf-all-or-nothing-" + std::to_string(position);
		start.build_id = LocalBuildId();
		start.position = position;
		start.workers = {ep0, ep1};
		start.session = SessionSemanticsManifest::CaptureFromContext(*con0.context);
		start.exchange_credit_bytes = 1ULL << 20;
		start.runtime_filter_max_wait_ms = max_wait_ms;
		Exchange exchange;
		exchange.id = 0;
		exchange.types = kv_types;
		exchange.producers = {0, 1};
		exchange.consumers = {2};
		start.exchanges.push_back(std::move(exchange));
		start.tasks.push_back({0, plan_bytes});
		start.filters.push_back(rf);
		return start;
	};

	SECTION("max_wait_ms = 0 skips allow_late = false on all Workers even when a filter arrives before RUN_QUERY") {
		const bool stage_root = GENERATE(false, true);
		const int64_t match_key = stage_root ? 61442 : 30721;
		const int64_t split_key = stage_root ? 10 : 5;
		const string select_prefix = stage_root ? "SELECT k * 2 AS k, x FROM '" : "SELECT k, x FROM '";
		const auto plan0 = PlanQuery(con0, select_prefix + file_w0 + "'");
		const auto plan1 = PlanQuery(con0, select_prefix + file_w1 + "'");

		RuntimeFilter rf;
		rf.id = 0;
		rf.targets.push_back(
		    {/*stage=*/0, stage_root ? optional_idx() : optional_idx(0), /*column=*/0, /*allow_late=*/false});

		FilterProtocolClient client0(ep0);
		FilterProtocolClient client1(ep1);
		client0.Send(MessageType::START_QUERY, make_two_worker_start(0, plan0, /*max_wait_ms=*/0, rf));
		client1.Send(MessageType::START_QUERY, make_two_worker_start(1, plan1, /*max_wait_ms=*/0, rf));
		Frame frame;
		REQUIRE(client0.WaitFor(MessageType::QUERY_READY, frame));
		REQUIRE(client1.WaitFor(MessageType::QUERY_READY, frame));

		// Deliver RUNTIME_FILTER 0 ONLY to Worker 1 strictly before RUN_QUERY on its FIFO link; do NOT send to
		// Worker 0. Under max_wait_ms = 0, both Workers must agree on ALL-OFF for allow_late = false.
		auto keys = MakeFilter(16, match_key, match_key + 1);
		keys->Shrink(1);
		client1.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, keys});
		client0.SendEmpty(MessageType::RUN_QUERY);
		client1.SendEmpty(MessageType::RUN_QUERY);

		Run(con0, "CREATE OR REPLACE TEMP TABLE received(k BIGINT, x BIGINT)");
		Appender appender(con0, "received");
		const auto drain_worker = [&](FilterProtocolClient &client) {
			bool finished = false;
			while (!finished && client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::EXCHANGE_ROWS) {
					DataChunk rows;
					ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), kv_types, rows);
					for (idx_t i = 0; i < rows.size(); i++) {
						appender.BeginRow();
						appender.Append<int64_t>(rows.GetValue(0, i).GetValue<int64_t>());
						appender.Append<int64_t>(rows.GetValue(1, i).GetValue<int64_t>());
						appender.EndRow();
					}
				} else if (type == MessageType::QUERY_FAILED) {
					FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
				} else if (type == MessageType::STAGE_FINISHED) {
					finished = true;
				}
			}
			REQUIRE(finished);
		};
		drain_worker(client0);
		drain_worker(client1);
		appender.Close();

		client0.Send(MessageType::STOP_QUERY, StopQueryMessage());
		client1.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client0.WaitFor(MessageType::QUERY_STOPPED, frame));
		REQUIRE(client1.WaitFor(MessageType::QUERY_STOPPED, frame));

		REQUIRE(GetText(con0, "SELECT count(*) FROM received WHERE k = " + std::to_string(split_key)) == "2");
		REQUIRE(GetText(con0, "SELECT sum(x) FROM received WHERE k = " + std::to_string(split_key)) == "5");
		for (const string &sql : {
		         string("SELECT k FROM received GROUP BY k HAVING sqrt(sum(x)) > 0"),
		         string("SELECT k FROM (SELECT k, sum(x) OVER (PARTITION BY k) AS s FROM received) WHERE sqrt(s) > 0"),
		         string("SELECT k FROM (SELECT k, sum(x) OVER (PARTITION BY k ORDER BY x DESC) AS s FROM received) "
		                "WHERE sqrt(s) > 0"),
		     }) {
			INFO(sql);
			auto res = con0.Query(sql);
			if (res->HasError()) {
				FAIL("downstream query failed: " << res->GetError());
			}
			const auto out = Rows(*res);
			REQUIRE(std::find(out.begin(), out.end(), std::to_string(match_key)) != out.end());
		}
	}

	SECTION("max_wait_ms > 0 waits eagerly past max_wait_ms on all Workers for allow_late = false and applies ALL-ON") {
		const bool stage_root = GENERATE(false, true);
		const int64_t match_key = stage_root ? 61442 : 30721;
		const int64_t split_key = stage_root ? 10 : 5;
		const string select_prefix = stage_root ? "SELECT k * 2 AS k, x FROM '" : "SELECT k, x FROM '";
		const auto timer_plan = PlanQuery(con0, "SELECT 1::BIGINT");
		const auto plan0 = PlanQuery(con0, select_prefix + file_w0 + "'");
		const auto plan1 = PlanQuery(con0, select_prefix + file_w1 + "'");

		// Stage 0 has an allow_late = true filter (Filter 1) so it finishes only after the 1 ms wait expires, acting
		// as a deterministic barrier proving Stage 1 (allow_late = false, Filter 0) stayed blocked past max_wait_ms.
		const auto make_two_stage_start = [&](idx_t position, const string &stage1_plan) {
			StartQueryMessage start;
			start.query_id = "rf-eager-all-on-" + std::to_string(position);
			start.build_id = LocalBuildId();
			start.position = position;
			start.workers = {ep0, ep1};
			start.session = SessionSemanticsManifest::CaptureFromContext(*con0.context);
			start.exchange_credit_bytes = 1ULL << 20;
			start.runtime_filter_max_wait_ms = 1;
			Exchange ex0;
			ex0.id = 0;
			ex0.types = {LogicalType::BIGINT};
			ex0.producers = {0, 1};
			ex0.consumers = {2};
			start.exchanges.push_back(std::move(ex0));
			Exchange ex1;
			ex1.id = 1;
			ex1.types = kv_types;
			ex1.producers = {0, 1};
			ex1.consumers = {2};
			start.exchanges.push_back(std::move(ex1));
			start.tasks.push_back({0, timer_plan});
			start.tasks.push_back({1, stage1_plan});

			RuntimeFilter rf0;
			rf0.id = 0;
			rf0.targets.push_back(
			    {/*stage=*/1, stage_root ? optional_idx() : optional_idx(0), /*column=*/0, /*allow_late=*/false});
			start.filters.push_back(std::move(rf0));

			RuntimeFilter rf1;
			rf1.id = 1;
			rf1.targets.push_back({/*stage=*/0, optional_idx(), /*column=*/0, /*allow_late=*/true});
			start.filters.push_back(std::move(rf1));
			return start;
		};

		FilterProtocolClient client0(ep0);
		FilterProtocolClient client1(ep1);
		client0.Send(MessageType::START_QUERY, make_two_stage_start(0, plan0));
		client1.Send(MessageType::START_QUERY, make_two_stage_start(1, plan1));
		Frame frame;
		REQUIRE(client0.WaitFor(MessageType::QUERY_READY, frame));
		REQUIRE(client1.WaitFor(MessageType::QUERY_READY, frame));
		client0.SendEmpty(MessageType::RUN_QUERY);
		client1.SendEmpty(MessageType::RUN_QUERY);

		// Wait for Stage 0 to time out after 1 ms and finish on both Workers; neither Worker may emit Stage 1 yet.
		bool stage1_finished[2] = {false, false};
		vector<pair<int64_t, int64_t>> stage1_rows;
		const auto wait_stage0 = [&](idx_t idx, FilterProtocolClient &client) {
			bool stage0_done = false;
			while (!stage0_done && client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::EXCHANGE_ROWS) {
					if (ChunkCodec::DecodeExchange(frame.payload.get(), frame.payload.GetSize()) == 1) {
						DataChunk rows;
						ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), kv_types, rows);
						for (idx_t i = 0; i < rows.size(); i++) {
							stage1_rows.emplace_back(rows.GetValue(0, i).GetValue<int64_t>(),
							                         rows.GetValue(1, i).GetValue<int64_t>());
						}
					}
				} else if (type == MessageType::QUERY_FAILED) {
					FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
				} else if (type == MessageType::STAGE_FINISHED) {
					const auto finished = DecodeMessage<StageFinishedMessage>(frame.payload);
					if (finished.stage == 0) {
						stage0_done = true;
					} else if (finished.stage == 1) {
						stage1_finished[idx] = true;
					}
				}
			}
			REQUIRE(stage0_done);
		};
		wait_stage0(0, client0);
		wait_stage0(1, client1);
		REQUIRE_FALSE(stage1_finished[0]);
		REQUIRE_FALSE(stage1_finished[1]);
		REQUIRE(stage1_rows.empty());

		// Now deliver Filter 0 to both Workers; both apply eager static filtering ALL-ON and drop split_key completely.
		auto keys = MakeFilter(16, match_key, match_key + 1);
		keys->Shrink(1);
		client0.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, keys});
		client1.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, keys});

		const auto drain_stage1 = [&](idx_t idx, FilterProtocolClient &client) {
			while (!stage1_finished[idx] && client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::EXCHANGE_ROWS) {
					if (ChunkCodec::DecodeExchange(frame.payload.get(), frame.payload.GetSize()) == 1) {
						DataChunk rows;
						ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), kv_types, rows);
						for (idx_t i = 0; i < rows.size(); i++) {
							stage1_rows.emplace_back(rows.GetValue(0, i).GetValue<int64_t>(),
							                         rows.GetValue(1, i).GetValue<int64_t>());
						}
					}
				} else if (type == MessageType::QUERY_FAILED) {
					FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
				} else if (type == MessageType::STAGE_FINISHED) {
					if (DecodeMessage<StageFinishedMessage>(frame.payload).stage == 1) {
						stage1_finished[idx] = true;
					}
				}
			}
			REQUIRE(stage1_finished[idx]);
		};
		drain_stage1(0, client0);
		drain_stage1(1, client1);

		client0.Send(MessageType::STOP_QUERY, StopQueryMessage());
		client1.Send(MessageType::STOP_QUERY, StopQueryMessage());
		REQUIRE(client0.WaitFor(MessageType::QUERY_STOPPED, frame));
		REQUIRE(client1.WaitFor(MessageType::QUERY_STOPPED, frame));

		idx_t split_count = 0;
		idx_t match_count = 0;
		for (const auto &row : stage1_rows) {
			if (row.first == split_key) {
				split_count++;
			}
			if (row.first == match_key) {
				match_count++;
			}
		}
		REQUIRE(split_count == 0);
		REQUIRE(match_count == 1);
	}

	SECTION("STOP_QUERY cancels a stage waiting unconditionally for allow_late = false") {
		const auto timer_plan = PlanQuery(con0, "SELECT 1::BIGINT");
		const auto plan0 = PlanQuery(con0, "SELECT k, x FROM '" + file_w0 + "'");

		StartQueryMessage start;
		start.query_id = "rf-cancel-eager-only";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {ep0};
		start.session = SessionSemanticsManifest::CaptureFromContext(*con0.context);
		start.exchange_credit_bytes = 1ULL << 20;
		start.runtime_filter_max_wait_ms = 1;
		Exchange ex0;
		ex0.id = 0;
		ex0.types = {LogicalType::BIGINT};
		ex0.producers = {0};
		ex0.consumers = {1};
		start.exchanges.push_back(std::move(ex0));
		Exchange ex1;
		ex1.id = 1;
		ex1.types = kv_types;
		ex1.producers = {0};
		ex1.consumers = {1};
		start.exchanges.push_back(std::move(ex1));
		start.tasks.push_back({0, timer_plan});
		start.tasks.push_back({1, plan0});

		RuntimeFilter rf0;
		rf0.id = 0;
		rf0.targets.push_back({/*stage=*/1, optional_idx(0), /*column=*/0, /*allow_late=*/false});
		start.filters.push_back(std::move(rf0));
		RuntimeFilter rf1;
		rf1.id = 1;
		rf1.targets.push_back({/*stage=*/0, optional_idx(), /*column=*/0, /*allow_late=*/true});
		start.filters.push_back(std::move(rf1));

		FilterProtocolClient client(ep0);
		client.Send(MessageType::START_QUERY, start);
		Frame frame;
		REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
		client.SendEmpty(MessageType::RUN_QUERY);

		// Stage 0 waits out the 1 ms timeout and finishes, confirming Stage 1 is still parked in unconditional wait.
		bool stage0_done = false;
		bool stage1_done = false;
		while (!stage0_done && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::STAGE_FINISHED) {
				const auto finished = DecodeMessage<StageFinishedMessage>(frame.payload);
				if (finished.stage == 0) {
					stage0_done = true;
				} else if (finished.stage == 1) {
					stage1_done = true;
				}
			}
		}
		REQUIRE(stage0_done);
		REQUIRE_FALSE(stage1_done);

		const auto before_stop = std::chrono::steady_clock::now();
		client.Send(MessageType::STOP_QUERY, StopQueryMessage());
		bool stopped = false;
		while (!stopped && client.ReadNext(frame)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::QUERY_FAILED) {
				FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
			} else if (type == MessageType::QUERY_STOPPED) {
				stopped = true;
			}
		}
		REQUIRE(stopped);
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - before_stop)
		        .count();
		REQUIRE(elapsed_ms < 5000);
	}

	SECTION("Mixed stage with allow_late = false and allow_late = true targets handles both max_wait_ms = 1 and 0") {
		const auto mixed_file = directory.Path("mixed_targets.parquet");
		Run(con0, "COPY (SELECT (i % 2)::BIGINT AS k0, i::BIGINT AS k1, repeat('x', 1024) AS pad "
		          "FROM range(32768) r(i)) TO '" +
		              mixed_file + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
		REQUIRE(std::stoull(GetText(con0, "SELECT count(*) FROM parquet_metadata('" + mixed_file + "')")) >= 16);

		const vector<LogicalType> mixed_types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
		const auto mixed_plan = PlanQuery(con0, "SELECT k0, k1, pad FROM '" + mixed_file + "'");

		const auto make_mixed_start = [&](uint32_t max_wait_ms) {
			auto start = MakeStageStart(ep0, con0, mixed_plan, mixed_types, max_wait_ms, /*credit_bytes=*/1ULL << 20);
			RuntimeFilter rf0;
			rf0.id = 0;
			rf0.targets.push_back({/*stage=*/0, optional_idx(0), /*column=*/0, /*allow_late=*/false});
			start.filters.push_back(std::move(rf0));
			RuntimeFilter rf1;
			rf1.id = 1;
			rf1.targets.push_back({/*stage=*/0, optional_idx(0), /*column=*/1, /*allow_late=*/true});
			start.filters.push_back(std::move(rf1));
			return start;
		};

		// Part A: max_wait_ms = 1 — deliver Filter 0 (allow_late = false) only; stage unblocks after Filter 1's 1 ms
		// wait expires, applies eager Filter 0 (k0 = 1) and LateJoinKeyFilter for Filter 1, then activates Filter 1
		// mid-scan via credit window.
		{
			FilterProtocolClient client(ep0);
			client.Send(MessageType::START_QUERY, make_mixed_start(/*max_wait_ms=*/1));
			Frame frame;
			REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));
			client.SendEmpty(MessageType::RUN_QUERY);

			auto eager_k0 = MakeFilter(16, 1, 2);
			eager_k0->Shrink(1);
			client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, eager_k0});

			idx_t bytes_before = 0;
			idx_t rows_before = 0;
			idx_t k0_zero_count = 0;
			std::set<int64_t> k1_seen;
			while (bytes_before < (1ULL << 20)) {
				REQUIRE(client.ReadNext(frame));
				REQUIRE(static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_ROWS);
				bytes_before += frame.payload.GetSize();
				DataChunk rows;
				ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), mixed_types, rows);
				rows_before += rows.size();
				for (idx_t i = 0; i < rows.size(); i++) {
					if (rows.GetValue(0, i).GetValue<int64_t>() == 0) {
						k0_zero_count++;
					}
					k1_seen.insert(rows.GetValue(1, i).GetValue<int64_t>());
				}
			}
			REQUIRE(rows_before >= 512);
			REQUIRE(k0_zero_count == 0);

			auto late_k1 = MakeFilter(16, 30720, 30731);
			late_k1->Shrink(1);
			client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {1, late_k1});
			client.SendCredit(0, 64ULL << 20);

			idx_t total_rows = rows_before;
			bool finished = false;
			while (!finished && client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::EXCHANGE_ROWS) {
					client.SendCredit(0, frame.payload.GetSize());
					DataChunk rows;
					ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), mixed_types, rows);
					total_rows += rows.size();
					for (idx_t i = 0; i < rows.size(); i++) {
						if (rows.GetValue(0, i).GetValue<int64_t>() == 0) {
							k0_zero_count++;
						}
						k1_seen.insert(rows.GetValue(1, i).GetValue<int64_t>());
					}
				} else if (type == MessageType::QUERY_FAILED) {
					FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
				} else if (type == MessageType::STAGE_FINISHED) {
					finished = true;
				}
			}
			REQUIRE(finished);
			REQUIRE(k0_zero_count == 0);
			REQUIRE(total_rows < 8192);
			for (int64_t k1 = 30721; k1 <= 30729; k1 += 2) {
				REQUIRE(k1_seen.count(k1) == 1);
			}
			for (const auto k1 : k1_seen) {
				REQUIRE((k1 < 8192 || (k1 >= 30720 && k1 <= 30730)));
			}
			client.Send(MessageType::STOP_QUERY, StopQueryMessage());
			REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
		}

		// Part B: max_wait_ms = 0 — deliver BOTH Filter 0 and Filter 1 before RUN_QUERY; Filter 0 (allow_late = false)
		// must still be skipped ALL-OFF while Filter 1 (allow_late = true) applies eagerly.
		{
			FilterProtocolClient client(ep0);
			client.Send(MessageType::START_QUERY, make_mixed_start(/*max_wait_ms=*/0));
			Frame frame;
			REQUIRE(client.WaitFor(MessageType::QUERY_READY, frame));

			auto k0_filter = MakeFilter(16, 1, 2);
			k0_filter->Shrink(1);
			auto k1_filter = MakeFilter(16, 30720, 30731);
			k1_filter->Shrink(1);
			client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {0, k0_filter});
			client.Send(MessageType::RUNTIME_FILTER, RuntimeFilterMessage {1, k1_filter});
			client.SendEmpty(MessageType::RUN_QUERY);

			idx_t k0_zero_count = 0;
			idx_t k0_one_count = 0;
			std::set<int64_t> k1_seen;
			bool finished = false;
			while (!finished && client.ReadNext(frame)) {
				const auto type = static_cast<MessageType>(frame.type);
				if (type == MessageType::EXCHANGE_ROWS) {
					client.SendCredit(0, frame.payload.GetSize());
					DataChunk rows;
					ChunkCodec::DecodeRows(frame.payload.get(), frame.payload.GetSize(), mixed_types, rows);
					for (idx_t i = 0; i < rows.size(); i++) {
						if (rows.GetValue(0, i).GetValue<int64_t>() == 0) {
							k0_zero_count++;
						} else {
							k0_one_count++;
						}
						k1_seen.insert(rows.GetValue(1, i).GetValue<int64_t>());
					}
				} else if (type == MessageType::QUERY_FAILED) {
					FAIL(DecodeMessage<QueryFailedMessage>(frame.payload).error.Message());
				} else if (type == MessageType::STAGE_FINISHED) {
					finished = true;
				}
			}
			REQUIRE(finished);
			REQUIRE(k0_zero_count == 6);
			REQUIRE(k0_one_count == 5);
			REQUIRE(k1_seen.size() == 11);
			for (int64_t k1 = 30720; k1 <= 30730; k1++) {
				REQUIRE(k1_seen.count(k1) == 1);
			}
			client.Send(MessageType::STOP_QUERY, StopQueryMessage());
			REQUIRE(client.WaitFor(MessageType::QUERY_STOPPED, frame));
		}
	}
}

TEST_CASE("End-to-end cluster aggregate, perfect hash, and window probes with split keys (DSK-FILTER-017)",
          "[runtime_filter]") {
	TestCluster cluster(3);
	TestDirectory directory;
	auto &con = cluster.Coordinator();

	Run(con, "SET duckskein_execution = 'off'");
	// Split non-matching keys k = 5, 6, 7 strictly ACROSS files/Workers: each key has x = -10 in one file's RG 0 and
	// x = +15 in another file's RG 15 (global sum = +5 > 0). Matching key k = 30721 has x = 16 in file 0.
	for (idx_t f = 0; f < 3; f++) {
		const int64_t base = NumericCast<int64_t>(f * 32768);
		const int64_t neg_k = 5 + NumericCast<int64_t>(f);
		const int64_t pos_k = 5 + NumericCast<int64_t>((f + 2) % 3);
		const string file = directory.Path("probe_" + std::to_string(f) + ".parquet");
		Run(con, "COPY (SELECT CASE WHEN i = " + std::to_string(base + 5) + " THEN " + std::to_string(neg_k) +
		             "::BIGINT WHEN i = " + std::to_string(base + 30725) + " THEN " + std::to_string(pos_k) +
		             "::BIGINT WHEN i = " + std::to_string(base + 32767) + " THEN " +
		             std::to_string(5000000000LL + NumericCast<int64_t>(f)) +
		             "::BIGINT WHEN i IN (6, 7) THEN (i + 200000)::BIGINT ELSE i::BIGINT END AS k, "
		             "CASE WHEN i = " +
		             std::to_string(base + 5) + " THEN -10::BIGINT WHEN i = " + std::to_string(base + 30725) +
		             " THEN 15::BIGINT WHEN i = 30721 THEN 16::BIGINT ELSE 1::BIGINT END AS x, "
		             "repeat('x', 256) AS pad FROM range(" +
		             std::to_string(base) + ", " + std::to_string(base + 32768) + ") r(i)) TO '" + file +
		             "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
	}
	// Single 16-RG Parquet file split across Workers via PartialFileScan: RG 0 has (5, -10), RG 15 has (5, +15) and
	// (30721, 16).
	const string single_probe_file = directory.Path("single_probe.parquet");
	Run(con, "COPY (SELECT CASE WHEN i = 5 OR i = 30725 THEN 5::BIGINT WHEN i = 32767 THEN 5000000000::BIGINT "
	         "ELSE i::BIGINT END AS k, "
	         "CASE WHEN i = 5 THEN -10::BIGINT WHEN i = 30725 THEN 15::BIGINT WHEN i = 30721 THEN 16::BIGINT "
	         "ELSE 1::BIGINT END AS x, repeat('x', 256) AS pad FROM range(32768) r(i)) TO '" +
	             single_probe_file + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
	REQUIRE(std::stoull(GetText(con, "SELECT count(*) FROM parquet_metadata('" + single_probe_file + "')")) >= 16);

	for (idx_t f = 0; f < 3; f++) {
		const int64_t base = NumericCast<int64_t>(f * 40000);
		const string file = directory.Path("build_" + std::to_string(f) + ".parquet");
		Run(con, "COPY (SELECT i::BIGINT AS k, (i + 282) % 1000 AS v FROM range(" + std::to_string(base) + ", " +
		             std::to_string(base + 40000) + ") r(i)) TO '" + file + "' (FORMAT parquet)");
	}
	// Narrow TINYINT tables for PERFECT_HASH_GROUP_BY probe: k = 5, 6, 7 are split strictly across files/Workers
	// (x = -10 in one file's RG 0, x = +15 in another file's RG 15, 0 elsewhere for k in {5, 6, 7}; global sum = +5).
	for (idx_t f = 0; f < 3; f++) {
		const int64_t neg_i = 5 + NumericCast<int64_t>(f);
		const int64_t pos_i = 30705 + NumericCast<int64_t>((f + 2) % 3);
		const string file = directory.Path("ph_probe_" + std::to_string(f) + ".parquet");
		Run(con, "COPY (SELECT (i % 100)::TINYINT AS k, "
		         "CASE WHEN i = " +
		             std::to_string(neg_i) + " THEN -10::BIGINT WHEN i = " + std::to_string(pos_i) +
		             " THEN 15::BIGINT WHEN i = 30742 THEN 16::BIGINT "
		             "WHEN i % 100 IN (5, 6, 7) THEN 0::BIGINT ELSE 1::BIGINT END AS x FROM range(32768) r(i)) TO '" +
		             file + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
	}
	for (idx_t f = 0; f < 3; f++) {
		const string file = directory.Path("ph_build_" + std::to_string(f) + ".parquet");
		Run(con, "COPY (SELECT (i % 100)::TINYINT AS k, CASE WHEN i % 100 = 42 THEN 3 ELSE 0 END AS v "
		         "FROM range(40000) r(i)) TO '" +
		             file + "' (FORMAT parquet)");
	}
	Run(con, "CREATE VIEW probe AS SELECT * FROM '" + directory.Path("probe_*.parquet") + "'");
	Run(con, "CREATE VIEW single_probe AS SELECT * FROM '" + single_probe_file + "'");
	Run(con, "CREATE VIEW build AS SELECT * FROM '" + directory.Path("build_*.parquet") + "'");
	Run(con, "CREATE VIEW probe_ph AS SELECT * FROM '" + directory.Path("ph_probe_*.parquet") + "'");
	Run(con, "CREATE VIEW build_ph AS SELECT * FROM '" + directory.Path("ph_build_*.parquet") + "'");
	Run(con, "CREATE TABLE local_build AS SELECT 30721::BIGINT AS k");
	Run(con, "CREATE TABLE local_build_2x AS SELECT 61442::BIGINT AS k");
	Run(con, "CREATE TABLE local_ph_build AS SELECT 42::TINYINT AS k");
	Run(con, "SET ieee_floating_point_ops = false");

	// Verify cross-file and single-file split-key invariants before distributed execution.
	for (const int64_t split_k : {5LL, 6LL, 7LL}) {
		REQUIRE(GetText(con, "SELECT count(*) FROM probe WHERE k = " + std::to_string(split_k)) == "2");
		REQUIRE(GetText(con, "SELECT sum(x) FROM probe WHERE k = " + std::to_string(split_k)) == "5");
		REQUIRE(GetText(con, "SELECT sum(x) FROM probe_ph WHERE k = " + std::to_string(split_k)) == "5");
	}
	REQUIRE(GetText(con, "SELECT count(*) FROM single_probe WHERE k = 5") == "2");
	REQUIRE(GetText(con, "SELECT sum(x) FROM single_probe WHERE k = 5") == "5");

	// Verify that DuckDB plans Perfect Hash Group By on both distributed and local build queries.
	const string ph_sql = "SELECT a.k FROM (SELECT k FROM probe_ph GROUP BY k HAVING sqrt(sum(x)) > 0) a "
	                      "JOIN (SELECT k FROM build_ph WHERE v + 1 = 4) b USING (k)";
	const string local_ph_sql = "SELECT a.k FROM (SELECT k FROM probe_ph GROUP BY k HAVING sqrt(sum(x)) > 0) a "
	                            "JOIN local_ph_build b USING (k)";
	REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN " + ph_sql)), "Perfect Hash Group By"));
	REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN " + local_ph_sql)), "Perfect Hash Group By"));

	const auto make_probe_queries = [](const string &probe_view, const string &build_subquery,
	                                   const string &build_2x_subquery) {
		return vector<string> {
		    "SELECT a.k FROM (SELECT k FROM " + probe_view + " GROUP BY k HAVING sqrt(sum(x)) > 0) a JOIN " +
		        build_subquery + " b USING (k)",
		    "SELECT a.k FROM (SELECT k FROM (SELECT k * 2 AS k, x FROM " + probe_view +
		        ") p GROUP BY k HAVING sqrt(sum(x)) > 0) a JOIN " + build_2x_subquery + " b USING (k)",
		    "SELECT a.k FROM (SELECT k, sum(x) OVER (PARTITION BY k) AS s FROM " + probe_view + ") a JOIN " +
		        build_subquery + " b USING (k) WHERE sqrt(a.s) > 0",
		    "SELECT a.k FROM (SELECT k, sum(x) OVER (PARTITION BY k ORDER BY x DESC) AS s FROM " + probe_view +
		        ") a JOIN " + build_subquery + " b USING (k) WHERE sqrt(a.s) > 0",
		};
	};
	const string dist_build = "(SELECT k FROM build WHERE md5(v::VARCHAR) = md5('3'))";
	const string dist_build_2x = "(SELECT k * 2 AS k FROM build WHERE md5(v::VARCHAR) = md5('3'))";
	const auto dist_multi_queries = make_probe_queries("probe", dist_build, dist_build_2x);
	const auto local_multi_queries = make_probe_queries("probe", "local_build", "local_build_2x");
	const auto dist_single_queries = make_probe_queries("single_probe", dist_build, dist_build_2x);
	const auto local_single_queries = make_probe_queries("single_probe", "local_build", "local_build_2x");

	const string union_agg_sql =
	    "SELECT a.k FROM (SELECT k FROM (SELECT k, x FROM '" + directory.Path("probe_0.parquet") +
	    "' UNION ALL SELECT k, x FROM '" + directory.Path("probe_1.parquet") + "' UNION ALL SELECT k, x FROM '" +
	    directory.Path("probe_2.parquet") + "') u GROUP BY k HAVING sqrt(sum(x)) > 0) a JOIN local_build b USING (k)";

	for (const uint32_t wait_ms : {0u, 1u, DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS}) {
		INFO("runtime_filter_max_wait_ms=" << wait_ms);
		Run(con, "SET duckskein_runtime_filter_max_wait_ms = " + std::to_string(wait_ms));
		for (const auto &group : {dist_multi_queries, local_multi_queries, dist_single_queries, local_single_queries}) {
			for (const auto &sql : group) {
				INFO(sql);
				cluster.Compare(sql);
			}
			// Also verify genuine PhysicalWindow path for unordered sum(x) OVER (PARTITION BY k).
			Run(con, "SET disabled_optimizers = 'window_self_join'");
			cluster.Compare(group[2]);
			Run(con, "RESET disabled_optimizers");
		}
		cluster.Compare(union_agg_sql);
		cluster.Compare(ph_sql);
		cluster.Compare(local_ph_sql);

		// Confirm non-empty exact results for local_build queries.
		REQUIRE(Rows(*cluster.RunDistributed(local_multi_queries[0])) == vector<string> {"30721"});
		REQUIRE(Rows(*cluster.RunDistributed(local_single_queries[0])) == vector<string> {"30721"});
		REQUIRE(Rows(*cluster.RunDistributed(union_agg_sql)) == vector<string> {"30721"});
		REQUIRE(Rows(*cluster.RunDistributed(local_ph_sql)) == vector<string> {"42"});

		const string dist_agg_probe_sql =
		    "SELECT a.k FROM (SELECT k FROM probe GROUP BY k HAVING sqrt(sum(x)) > 0) a "
		    "JOIN (SELECT k FROM build WHERE v + 1 = 4 AND k % 100000 = 30721) b USING (k)";
		const string dist_win_probe_sql =
		    "SELECT a.k FROM (SELECT k, sum(x) OVER (PARTITION BY k ORDER BY x DESC) AS s FROM probe) a "
		    "JOIN (SELECT k FROM build WHERE v + 1 = 4 AND k % 100000 = 30721) b USING (k) WHERE sqrt(a.s) > 0";
		cluster.Compare(dist_agg_probe_sql);
		cluster.Compare(dist_win_probe_sql);
		REQUIRE(Rows(*cluster.RunDistributed(dist_agg_probe_sql)) == vector<string> {"30721"});
		REQUIRE(Rows(*cluster.RunDistributed(dist_win_probe_sql)) == vector<string> {"30721"});
		Run(con, "SET duckskein_execution = 'force'");
		if (wait_ms > 0) {
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_multi_queries[0])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_multi_queries[3])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_multi_queries[0])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_multi_queries[1])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_multi_queries[3])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_single_queries[0])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_ph_sql)), "Runtime Filter 0"));
			REQUIRE(
			    StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_agg_probe_sql)), "Runtime Filter 0"));
			REQUIRE(
			    StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_win_probe_sql)), "Runtime Filter 0"));
		} else {
			// Eager-only targets below grouping/windowing are pruned when max_wait_ms = 0: no dead Runtime Filter
			// is tapped, broadcast, or reported in EXPLAIN ANALYZE.
			REQUIRE_FALSE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_multi_queries[0])),
			                                   "Runtime Filter"));
			REQUIRE_FALSE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_multi_queries[1])),
			                                   "Runtime Filter"));
			REQUIRE_FALSE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_multi_queries[3])),
			                                   "Runtime Filter"));
			REQUIRE_FALSE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_single_queries[0])),
			                                   "Runtime Filter"));
			REQUIRE_FALSE(
			    StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + local_ph_sql)), "Runtime Filter"));
			REQUIRE_FALSE(
			    StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_agg_probe_sql)), "Runtime Filter"));
			REQUIRE_FALSE(
			    StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_win_probe_sql)), "Runtime Filter"));
			// Late-eligible probes (plain scan on the probe side across a stage boundary) remain active under
			// max_wait_ms = 0.
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_multi_queries[0])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(GetPlan(*Run(con, "EXPLAIN ANALYZE " + dist_multi_queries[3])),
			                             "Runtime Filter 0"));
			REQUIRE(StringUtil::Contains(
			    GetPlan(*Run(con, "EXPLAIN ANALYZE SELECT p.k FROM probe p JOIN (SELECT k FROM build WHERE "
			                      "md5(v::VARCHAR) = md5('3')) b USING (k)")),
			    "Runtime Filter 0"));
		}
	}
}
