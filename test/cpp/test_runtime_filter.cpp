#include "test_cluster.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/plan_operators.hpp"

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
	// DuckDB expects 20 % of the rows for a condition like this one, but there are 100, and 30 of them match.
	const string filtered = "(FROM build WHERE v + 1 = 4)";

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
		tables.RequireFiltered("(SELECT k * 2 AS k, v FROM probe)", "JOIN (FROM build WHERE v + 1 = 5) b USING (k)",
		                       60);
		tables.RequireFiltered("(SELECT k, max(v) AS v FROM probe GROUP BY k)", "JOIN " + filtered + " b ON p.v = b.k",
		                       300, /*stage=*/1);
		Run(coordinator, "COPY probe TO '" + tables.Directory().Path("probe.csv") + "'");
		tables.RequireFiltered("'" + tables.Directory().Path("probe.csv") + "'", "JOIN " + filtered + " b USING (k)",
		                       30);
	}
	SECTION("If the build side is empty") {
		tables.RequireFiltered("probe", "JOIN (FROM build WHERE v + 1 = 0) b USING (k)", 0);
		tables.RequireFiltered("(SELECT k * 2 AS k, v FROM probe)", "JOIN (FROM build WHERE v + 1 = 0) b USING (k)", 0);
	}
	SECTION("If the keys do not fit into the type of the column") {
		tables.RequireFiltered("probe",
		                       "JOIN (SELECT k + 5000000000 AS k FROM build WHERE v + 1 = 4) b ON small_k = b.k", 0);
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
	StartQueryMessage start;
	start.query_id = "rf-protocol-test";
	start.build_id = LocalBuildId();
	start.position = 0;
	start.workers = {endpoint};
	start.session = SessionSemanticsManifest::CaptureFromContext(*connection.context);
	start.exchange_credit_bytes = credit_bytes;
	start.runtime_filter_max_wait_ms = max_wait_ms;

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
