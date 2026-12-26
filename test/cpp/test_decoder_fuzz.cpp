#include "test_cluster.hpp"

#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/window_exchange.hpp"

#include <cstdlib>
#include <fstream>
#include <functional>
#include <random>
#include <sys/resource.h>

// Damages valid data at random and decodes it. It must give an error or a value, but neither crash nor take much
// memory.
//
// DUCKSKEIN_FUZZ_CASES sets the number of cases per kind of data. A failure names the seed of its case. To repeat only
// this case, set DUCKSKEIN_FUZZ_SEED to it and DUCKSKEIN_FUZZ_CASES to 1. Plans contain the names and version tags of
// their files, which differ from run to run, so that a failure also shows the damaged data itself.

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

constexpr uint64_t DEFAULT_CASES = 2000;
constexpr idx_t MAX_MEMORY_BYTES = 256ULL * 1024ULL * 1024ULL;

uint64_t FromEnvironment(const char *name, uint64_t default_value) {
	const auto text = std::getenv(name);
	return text ? std::stoull(text) : default_value;
}

string ToString(const MemoryStream &stream) {
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

// The most memory that this process has used so far
idx_t PeakMemoryBytes() {
	struct rusage usage;
	REQUIRE(getrusage(RUSAGE_SELF, &usage) == 0);
#ifdef __APPLE__
	return NumericCast<idx_t>(usage.ru_maxrss);
#else
	return NumericCast<idx_t>(usage.ru_maxrss) * 1024;
#endif
}

class Mutator {
public:
	explicit Mutator(uint64_t seed) : random(seed) {
	}

	string Mutate(string bytes) {
		for (idx_t changes = 1 + Below(3); changes > 0; changes--) {
			ChangeOnce(bytes);
		}
		return bytes;
	}

private:
	// std::uniform_int_distribution gives other numbers with another standard library
	idx_t Below(idx_t limit) {
		return random() % limit;
	}

	void ChangeOnce(string &bytes) {
		if (bytes.empty()) {
			bytes.push_back(static_cast<char>(Below(256)));
			return;
		}
		const auto position = Below(bytes.size());
		const auto length = MinValue<idx_t>(1 + Below(16), bytes.size() - position);
		switch (Below(8)) {
		case 0:
		case 1:
			bytes[position] = static_cast<char>(bytes[position] ^ (1 << Below(8)));
			break;
		case 2:
			bytes[position] = static_cast<char>(Below(256));
			break;
		case 3:
			OverwriteNumber(bytes, position);
			break;
		case 4:
			bytes.resize(position);
			break;
		case 5:
			bytes.erase(position, length);
			break;
		case 6:
			for (idx_t i = 0; i < length; i++) {
				bytes.insert(bytes.begin() + NumericCast<int64_t>(position), static_cast<char>(Below(256)));
			}
			break;
		default:
			bytes.insert(Below(bytes.size()), bytes.substr(position, length));
			break;
		}
	}

	// Replaces a possible length or count, which is either a varint or has a fixed width.
	void OverwriteNumber(string &bytes, idx_t position) {
		static const vector<string> NUMBERS = {
		    string(4, '\0'),
		    string(8, '\0'),
		    string(4, '\xff'),
		    string(8, '\xff'),
		    string("\xff\xff\xff\x7f", 4),
		    string("\xff\xff\xff\xff\x0f", 5),
		    string("\xff\xff\xff\xff\xff\xff\xff\xff\x7f", 9),
		    string("\x80\x80\x80\x80\x80\x80\x80\x80\x80\x01", 10),
		    string("\0\0\0\0\x01\0\0\0", 8),
		};
		const auto &number = NUMBERS[Below(NUMBERS.size())];
		bytes.replace(position, number.size(), number);
	}

	std::mt19937_64 random;
};

// Decodes damaged copies of the data. Slow decoders get only a part of the cases.
void Fuzz(const string &name, const string &valid, const std::function<void(const string &)> &decode,
          uint64_t slowness = 1) {
	INFO(name);
	REQUIRE_NOTHROW(decode(valid));
	const auto first_seed = FromEnvironment("DUCKSKEIN_FUZZ_SEED", 1);
	const auto cases = MaxValue<uint64_t>(FromEnvironment("DUCKSKEIN_FUZZ_CASES", DEFAULT_CASES) / slowness, 1);
	const auto memory = PeakMemoryBytes();
	idx_t errors = 0;
	for (auto seed = first_seed; seed < first_seed + cases; seed++) {
		const auto damaged = Mutator(seed).Mutate(valid);
		// Catch prints this also after a crash.
		INFO("seed " << seed << ", damaged data " << Blob::ToString(string_t(damaged)));
		try {
			decode(damaged);
		} catch (const std::exception &ex) {
			const ErrorData error(ex);
			INFO(error.Message());
			// An internal error means that nobody has thought of this case, and it invalidates the database.
			REQUIRE(error.Type() != ExceptionType::INTERNAL);
			REQUIRE(error.Type() != ExceptionType::FATAL);
			// The type of what is not an exception of DuckDB
			REQUIRE(error.Type() != ExceptionType::INVALID);
			errors++;
		}
		const auto used = PeakMemoryBytes() - memory;
		INFO("used " << used << " bytes");
		REQUIRE(used < MAX_MEMORY_BYTES);
	}
	REQUIRE((cases == 1 || errors > 0));
}

template <class MESSAGE>
void FuzzMessage(const string &name, const MESSAGE &message, optional_ptr<DatabaseInstance> db = nullptr) {
	// Verify empty 0-byte payloads fail cleanly without allocating uninitialized bytes.
	{
		AllocatedData empty;
		REQUIRE_THROWS_WITH(DecodeMessage<MESSAGE>(empty, db), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}
	Fuzz(name, ToString(*EncodeMessage(message)), [&](const string &bytes) {
		AllocatedData payload;
		if (!bytes.empty()) {
			payload = Allocator::DefaultAllocator().Allocate(bytes.size());
			memcpy(payload.get(), bytes.data(), bytes.size());
		}
		DecodeMessage<MESSAGE>(payload, db);
	});
}

shared_ptr<JoinKeyFilter> MakeFilter(const Value &smallest, const Value &largest, idx_t estimated_keys) {
	auto filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), smallest.type(), estimated_keys);
	filter->AddBounds(smallest, largest);
	Vector hashes(LogicalType::HASH);
	filter->AddToBloomFilter(Vector(smallest, count_t(1)), hashes, 1);
	filter->Shrink(1);
	return filter;
}

StartQueryMessage MakeStartMessage(Connection &connection) {
	StartQueryMessage start;
	start.query_id = "query";
	start.build_id = LocalBuildId();
	start.position = 1;
	start.workers = {"127.0.0.1:1000", "127.0.0.1:1001"};
	start.session = SessionSemanticsManifest::CaptureFromContext(*connection.context);
	start.exchange_credit_bytes = 1 << 20;
	start.spool_directory = "spool";
	start.tasks.resize(2);
	start.tasks[1].stage = 1;
	start.tasks[1].plan = "plan";
	start.exchanges.resize(2);
	start.exchanges[0].kind = ExchangeKind::REPARTITION;
	start.exchanges[0].hash_columns = {0};
	start.exchanges[0].types = {LogicalType::LIST(LogicalType::STRUCT({{"a", LogicalType::DECIMAL(18, 3)}})),
	                            LogicalType::VARCHAR_COLLATION("nocase")};
	start.exchanges[0].producers = {0, 1};
	start.exchanges[0].consumers = {0, 1};
	start.exchanges[1].id = 1;
	start.exchanges[1].producers = {0, 1};
	start.exchanges[1].consumers = {2};
	start.filters.resize(1);
	start.filters[0].targets = {{1, 0, 2}, {1, optional_idx(), 0}};
	return start;
}

} // namespace

TEST_CASE("Damaged messages about a query are errors (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);

	HelloReply hello;
	hello.build_id = LocalBuildId();
	FuzzMessage("HelloReply", hello);
	FuzzMessage("StartQueryMessage", MakeStartMessage(connection));
	JoinQueryMessage join;
	join.query_id = "query";
	FuzzMessage("JoinQueryMessage", join);
	StageFinishedMessage finished;
	finished.rows = {1000000, 5};
	FuzzMessage("StageFinishedMessage", finished);
	QueryFailedMessage failed;
	failed.error = ErrorData(ExceptionType::CONVERSION, "error");
	FuzzMessage("QueryFailedMessage", failed);
	FuzzMessage("StopQueryMessage", StopQueryMessage());

	// Explicit field bounds on StartQueryMessage: position and task/filter stage indices.
	auto bad_position = MakeStartMessage(connection);
	bad_position.position = bad_position.workers.size();
	{
		const auto bytes = ToString(*EncodeMessage(bad_position));
		auto payload = Allocator::DefaultAllocator().Allocate(bytes.size());
		memcpy(payload.get(), bytes.data(), bytes.size());
		REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}
	auto bad_task = MakeStartMessage(connection);
	bad_task.tasks[0].stage = 99;
	{
		const auto bytes = ToString(*EncodeMessage(bad_task));
		auto payload = Allocator::DefaultAllocator().Allocate(bytes.size());
		memcpy(payload.get(), bytes.data(), bytes.size());
		REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}

	// Fuzz all distributed RANGE, CTE, and unpartitioned window control messages.
	{
		auto ext_start = MakeStartMessage(connection);
		Exchange mat;
		mat.id = 2;
		mat.kind = ExchangeKind::MATERIALIZED;
		mat.types = {LogicalType::BIGINT, LogicalType::BIGINT};
		mat.producers = {0, 1};
		mat.consumers = {0, 1};
		mat.reader_counts = {2, 2};
		mat.window_patch.enabled = true;
		mat.window_patch.input_column_count = 1;
		mat.window_patch.stage_types = {LogicalType::BIGINT, LogicalType::BIGINT};
		mat.window_patch.ops = {{WindowPatchKind::ADD_PREFIX_ROWS, 1, 0, 0}};
		ext_start.exchanges.push_back(std::move(mat));

		Exchange range_ex;
		range_ex.id = 3;
		range_ex.kind = ExchangeKind::RANGE;
		range_ex.types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		range_ex.producers = {0, 1};
		range_ex.consumers = {0, 1};
		range_ex.range_keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		range_ex.preserve_peers = true;
		range_ex.fixed_order = true;
		ext_start.exchanges.push_back(std::move(range_ex));

		Exchange halo_ex;
		halo_ex.id = 4;
		halo_ex.kind = ExchangeKind::MATERIALIZED;
		halo_ex.types = {LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::BIGINT};
		halo_ex.producers = {0, 1};
		halo_ex.consumers = {0, 1};
		halo_ex.reader_counts = {1, 1};
		halo_ex.window_halo.enabled = true;
		halo_ex.window_halo.input_types = {LogicalType::BIGINT};
		halo_ex.window_halo.has_range_halo = true;
		halo_ex.window_halo.range_order_type = OrderType::ASCENDING;
		halo_ex.window_halo.range_null_order = OrderByNullType::NULLS_FIRST;
		halo_ex.window_halo.range_order_expr =
		    EncodeWindowExpression(*connection.context, BoundReferenceExpression(LogicalType::BIGINT, 0));
		ext_start.exchanges.push_back(std::move(halo_ex));

		FuzzMessage("StartQueryMessage(CTE/RANGE/WINDOW)", ext_start);
	}

	RangeSampleMessage range_sample {0, 100, {"a", "b", "c"}};
	FuzzMessage("RangeSampleMessage", range_sample);
	RangeSplittersMessage range_splitters {0, {"a", "b"}};
	FuzzMessage("RangeSplittersMessage", range_splitters);
	WindowSummaryMessage win_summary {0, {10, 4, {Value::BIGINT(5), Value::DOUBLE(3.5)}}};
	FuzzMessage("WindowSummaryMessage", win_summary);
	WindowPatchMessage win_patch {0, {20, 10, 4, {Value::BIGINT(5)}}};
	FuzzMessage("WindowPatchMessage", win_patch);
	WindowHaloInfoMessage win_halo_info {0, {10, {"chunk"}, {"tail"}, true, "a", "z", true, "a", true, "z"}, true};
	FuzzMessage("WindowHaloInfoMessage", win_halo_info);
	WindowHaloRequestMessage win_halo_req {0, {{1, true, true, "a", false, ""}}};
	FuzzMessage("WindowHaloRequestMessage", win_halo_req);
	WindowHaloSliceMessage win_halo_slice {0, 1, true, {"chunk"}, /*has_more=*/true};
	FuzzMessage("WindowHaloSliceMessage", win_halo_slice);
	WindowHaloDataMessage win_halo_data {0, {{"lead"}, {"trail"}}, /*has_more=*/true};
	FuzzMessage("WindowHaloDataMessage", win_halo_data);

	const auto require_bad_message = [](auto &&msg) {
		const auto bytes = ToString(*EncodeMessage(msg));
		auto payload = Allocator::DefaultAllocator().Allocate(bytes.size());
		memcpy(payload.get(), bytes.data(), bytes.size());
		using MsgT = typename std::decay<decltype(msg)>::type;
		REQUIRE_THROWS_WITH(DecodeMessage<MsgT>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	};

	// Explicit bounds rejections on RangeSampleMessage / RangeSplittersMessage / WindowHalo* / Exchange.
	require_bad_message(RangeSampleMessage {0, 0, {"k"}});
	// Non-empty partition whose every key exceeded the per-producer sample byte budget sends empty keys cleanly.
	{
		const auto bytes = ToString(*EncodeMessage(RangeSampleMessage {0, 5, {}}));
		auto payload = Allocator::DefaultAllocator().Allocate(bytes.size());
		memcpy(payload.get(), bytes.data(), bytes.size());
		const auto decoded = DecodeMessage<RangeSampleMessage>(payload);
		REQUIRE(decoded.total_rows == 5);
		REQUIRE(decoded.keys.empty());
	}
	require_bad_message(RangeSampleMessage {0, 5000, vector<string>(4097, "a")});
	require_bad_message(RangeSampleMessage {0, 2, {string(9 * 1024 * 1024, 'a'), string(9 * 1024 * 1024, 'b')}});
	require_bad_message(RangeSplittersMessage {0, {"z", "a"}});
	{
		WindowHaloRequestMessage huge_req;
		huge_req.requests.resize(65537);
		require_bad_message(huge_req);
	}
	{
		WindowSummaryMessage huge_summary;
		huge_summary.summary.agg_totals.resize(2049, Value::BIGINT(1));
		require_bad_message(huge_summary);
	}
	{
		WindowPatchMessage huge_patch;
		huge_patch.patch.prefix_agg_values.resize(2049, Value::BIGINT(1));
		require_bad_message(huge_patch);
	}
	{
		WindowHaloInfoMessage huge_info;
		huge_info.info.head_chunks = {string(33 * 1024 * 1024, 'x')};
		huge_info.info.tail_chunks = {string(33 * 1024 * 1024, 'y')};
		require_bad_message(huge_info);
	}
	{
		WindowHaloDataMessage huge_delivery;
		huge_delivery.delivery.leading_chunks = {string(33 * 1024 * 1024, 'x')};
		huge_delivery.delivery.trailing_chunks = {string(33 * 1024 * 1024, 'y')};
		require_bad_message(huge_delivery);
	}
	{
		WindowHaloSliceMessage huge_slice;
		huge_slice.chunks = {string(33 * 1024 * 1024, 'x'), string(33 * 1024 * 1024, 'y')};
		require_bad_message(huge_slice);
	}
	// A legitimate single-chunk wide boundary row (> 64 MiB compressed, <= MAX_HALO_TOTAL_BYTES) round-trips cleanly
	// across WindowHaloInfoMessage, WindowHaloSliceMessage, and WindowHaloDataMessage.
	{
		const auto require_roundtrip = [](auto &&msg) {
			const auto stream = EncodeMessage(msg);
			auto payload = Allocator::DefaultAllocator().Allocate(stream->GetPosition());
			memcpy(payload.get(), stream->GetData(), stream->GetPosition());
			using MsgT = typename std::decay<decltype(msg)>::type;
			return DecodeMessage<MsgT>(payload);
		};
		constexpr idx_t WIDE_SINGLE_CHUNK = 65ULL * 1024ULL * 1024ULL;
		{
			WindowHaloInfoMessage wide_info;
			wide_info.info.head_chunks = {string(WIDE_SINGLE_CHUNK, 'w')};
			const auto decoded = require_roundtrip(wide_info);
			REQUIRE(decoded.info.head_chunks.size() == 1);
			REQUIRE(decoded.info.head_chunks[0].size() == WIDE_SINGLE_CHUNK);
		}
		{
			WindowHaloSliceMessage wide_slice;
			wide_slice.chunks = {string(WIDE_SINGLE_CHUNK, 's')};
			const auto decoded = require_roundtrip(wide_slice);
			REQUIRE(decoded.chunks.size() == 1);
			REQUIRE(decoded.chunks[0].size() == WIDE_SINGLE_CHUNK);
		}
		{
			WindowHaloDataMessage wide_data;
			wide_data.delivery.trailing_chunks = {string(WIDE_SINGLE_CHUNK, 'd')};
			const auto decoded = require_roundtrip(wide_data);
			REQUIRE(decoded.delivery.trailing_chunks.size() == 1);
			REQUIRE(decoded.delivery.trailing_chunks[0].size() == WIDE_SINGLE_CHUNK);
		}
	}
	// Empty chunk strings and empty has_more=true continuation frames are rejected.
	require_bad_message(WindowHaloSliceMessage {0, 0, true, {""}, /*has_more=*/false});
	require_bad_message(WindowHaloSliceMessage {0, 0, true, {}, /*has_more=*/true});
	require_bad_message(WindowHaloDataMessage {0, {{""}, {}}, /*has_more=*/false});
	require_bad_message(WindowHaloDataMessage {0, {{}, {""}}, /*has_more=*/false});
	require_bad_message(WindowHaloDataMessage {0, {}, /*has_more=*/true});
	{
		WindowHaloInfoMessage empty_head;
		empty_head.info.head_chunks = {""};
		require_bad_message(empty_head);
		WindowHaloInfoMessage empty_tail;
		empty_tail.info.tail_chunks = {""};
		require_bad_message(empty_tail);
		WindowHaloInfoMessage empty_cont;
		empty_cont.has_more = true;
		require_bad_message(empty_cont);
		WindowHaloInfoMessage too_many_chunks;
		too_many_chunks.info.head_chunks.assign(16385, "x");
		require_bad_message(too_many_chunks);
	}
	{
		auto bad_both = MakeStartMessage(connection);
		bad_both.exchanges[0].window_patch.enabled = true;
		bad_both.exchanges[0].window_halo.enabled = true;
		require_bad_message(bad_both);
	}
	{
		auto huge_ops = MakeStartMessage(connection);
		huge_ops.exchanges[0].window_patch.enabled = true;
		huge_ops.exchanges[0].window_patch.ops.resize(1025);
		require_bad_message(huge_ops);
	}
	// window_patch and window_halo are rejected on non-MATERIALIZED exchanges during Exchange::Deserialize.
	{
		auto bad_patch_kind = MakeStartMessage(connection);
		bad_patch_kind.exchanges[0].window_patch.enabled = true;
		bad_patch_kind.exchanges[0].window_patch.input_column_count = 1;
		bad_patch_kind.exchanges[0].window_patch.stage_types = {LogicalType::BIGINT, LogicalType::BIGINT};
		bad_patch_kind.exchanges[0].window_patch.ops = {{WindowPatchKind::ADD_PREFIX_ROWS, 1, 0, 0}};
		require_bad_message(bad_patch_kind);
	}
	{
		auto bad_halo_kind = MakeStartMessage(connection);
		bad_halo_kind.exchanges[0].window_halo.enabled = true;
		bad_halo_kind.exchanges[0].window_halo.input_types = {LogicalType::BIGINT};
		require_bad_message(bad_halo_kind);
	}
	// Non-REPARTITION exchanges with non-empty hash_columns are rejected during Exchange::Deserialize.
	for (const auto kind :
	     {ExchangeKind::GATHER, ExchangeKind::BROADCAST, ExchangeKind::MATERIALIZED, ExchangeKind::RANGE}) {
		for (const auto col : {idx_t(0), idx_t(999999)}) {
			auto bad_hash = MakeStartMessage(connection);
			bad_hash.exchanges[1].kind = kind;
			bad_hash.exchanges[1].hash_columns = {col};
			require_bad_message(bad_hash);
		}
	}
	// Hand-serialized parameterless LogicalTypeId::DECIMAL (field 100 only, omitting field 101 type_info) is rejected
	// with MALFORMED_MESSAGE (never InternalException) in both Exchange::types and WindowPatchSpec RUNNING_MIN.
	{
		const auto write_bare_decimal_list = [](Serializer &serializer, field_id_t field_id, const char *name) {
			serializer.WriteList(field_id, name, 1, [](Serializer::List &list, idx_t) {
				list.WriteObject(
				    [](Serializer &obj) { obj.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::DECIMAL); });
			});
		};
		const auto make_bare_decimal_start = [&](bool with_window_patch) {
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			serializer.WriteProperty(100, "build_id", LocalBuildId());
			serializer.WriteProperty(101, "query_id", string("bare_dec"));
			serializer.WriteProperty<idx_t>(102, "position", 0);
			serializer.WriteProperty(103, "workers", vector<string> {"127.0.0.1:1000"});
			serializer.WriteList(104, "settings", 0, [](Serializer::List &, idx_t) {});
			serializer.WriteProperty<int64_t>(105, "transaction_start", 0);
			serializer.WriteProperty<idx_t>(106, "exchange_credit_bytes", 1 << 20);
			serializer.WriteProperty(107, "spool_directory", string());
			serializer.WriteProperty(108, "tasks", vector<StageTask>());
			serializer.WriteList(109, "exchanges", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &ex) {
					ex.WriteProperty<uint32_t>(100, "id", 0);
					ex.WriteProperty<uint8_t>(
					    101, "kind",
					    static_cast<uint8_t>(with_window_patch ? ExchangeKind::MATERIALIZED : ExchangeKind::GATHER));
					ex.WriteProperty(102, "hash_columns", vector<idx_t>());
					ex.WriteProperty(103, "ordered", false);
					ex.WriteProperty(104, "spooled", false);
					write_bare_decimal_list(ex, 105, "types");
					ex.WriteProperty(106, "producers", vector<idx_t> {0});
					ex.WriteProperty(107, "consumers", vector<idx_t> {with_window_patch ? idx_t(0) : idx_t(1)});
					ex.WriteProperty<uint8_t>(108, "null_keys", static_cast<uint8_t>(NullKeys::TOGETHER));
					ex.WriteProperty(109, "range_keys", vector<RangeOrderKey>());
					ex.WriteProperty(110, "preserve_peers", false);
					ex.WriteProperty(111, "fixed_order", false);
					ex.WriteProperty(112, "reader_counts", with_window_patch ? vector<idx_t> {1} : vector<idx_t>());
					ex.WriteObject(113, "window_patch", [&](Serializer &wp) {
						wp.WriteProperty(100, "enabled", with_window_patch);
						if (with_window_patch) {
							write_bare_decimal_list(wp, 101, "stage_types");
							wp.WriteProperty<idx_t>(102, "input_column_count", 0);
							wp.WriteProperty(103, "ops",
							                 vector<WindowPatchOp> {{WindowPatchKind::RUNNING_MIN, 0, 0, 0}});
						}
					});
					ex.WriteObject(114, "window_halo", [](Serializer &wh) { wh.WriteProperty(100, "enabled", false); });
				});
			});
			serializer.WriteProperty(110, "filters", vector<RuntimeFilter>());
			serializer.WriteProperty(111, "new_directory", string());
			serializer.WriteProperty(112, "serialized_secrets", vector<string>());
			serializer.WriteProperty(113, "exchange_compression", true);
			serializer.End();
			auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
			memcpy(payload.get(), stream.GetData(), stream.GetPosition());
			return payload;
		};
		for (const bool with_patch : {false, true}) {
			const auto payload = make_bare_decimal_start(with_patch);
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));
		}
	}

	// Direct deserialization rejections for invalid enum values in RangeOrderKey, WindowPatchOp, WindowHaloSpec,
	// and ExchangeSourceData.
	{
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty<idx_t>(100, "column", 0);
		serializer.WriteProperty<uint8_t>(101, "order_type", 99);
		serializer.WriteProperty<uint8_t>(102, "null_order", static_cast<uint8_t>(OrderByNullType::NULLS_LAST));
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		REQUIRE_THROWS_AS(RangeOrderKey::Deserialize(deserializer), SerializationException);
	}
	{
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty<idx_t>(100, "column", 0);
		serializer.WriteProperty<uint8_t>(101, "order_type", static_cast<uint8_t>(OrderType::ASCENDING));
		serializer.WriteProperty<uint8_t>(102, "null_order", 99);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		REQUIRE_THROWS_AS(RangeOrderKey::Deserialize(deserializer), SerializationException);
	}
	{
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty<uint8_t>(100, "kind", 99);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		REQUIRE_THROWS_AS(WindowPatchOp::Deserialize(deserializer), SerializationException);
	}
	for (const bool bad_order : {true, false}) {
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty(100, "enabled", true);
		serializer.WriteProperty(101, "input_types", vector<LogicalType> {LogicalType::BIGINT});
		serializer.WriteProperty<idx_t>(102, "rows_preceding", 0);
		serializer.WriteProperty<idx_t>(103, "rows_following", 0);
		serializer.WriteProperty<idx_t>(104, "global_first_rows", 0);
		serializer.WriteProperty<idx_t>(105, "global_last_rows", 0);
		serializer.WriteProperty(106, "has_range_halo", true);
		serializer.WriteProperty<uint8_t>(107, "range_order_type",
		                                  bad_order ? uint8_t(99) : static_cast<uint8_t>(OrderType::ASCENDING));
		serializer.WriteProperty<uint8_t>(108, "range_null_order",
		                                  bad_order ? static_cast<uint8_t>(OrderByNullType::NULLS_LAST) : uint8_t(99));
		serializer.WriteProperty(109, "range_order_expr", string("x"));
		serializer.WriteProperty(110, "range_leading_exprs", vector<string>());
		serializer.WriteProperty(111, "range_trailing_exprs", vector<string>());
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		REQUIRE_THROWS_AS(WindowHaloSpec::Deserialize(deserializer), SerializationException);
	}
	{
		PhysicalPlan plan(Allocator::DefaultAllocator());
		Exchange ex;
		ex.types = {LogicalType::BIGINT};
		auto &scan = CreateExchangeSource(plan, ex, 1);
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty<uint32_t>(100, "exchange", 0);
		serializer.WriteProperty(101, "ordered", false);
		serializer.WriteProperty(102, "types", vector<LogicalType> {LogicalType::BIGINT});
		serializer.WriteProperty(103, "fixed_order", false);
		serializer.WriteProperty<uint8_t>(104, "kind", 99);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		REQUIRE_THROWS_AS(scan.function.deserialize(deserializer, scan.function), SerializationException);
	}
}

TEST_CASE("Wire LogicalType validation rejects malformed nested and special types (DSK-IR-009)", "[fuzz][wire_types]") {
	DuckDB db(nullptr);
	Connection connection(db);

	const auto make_nested_list = [](idx_t depth) {
		LogicalType t = LogicalType::INTEGER;
		for (idx_t i = 0; i < depth; i++) {
			t = LogicalType::LIST(t);
		}
		return t;
	};
	const auto make_oversized_union = []() {
		child_list_t<LogicalType> members;
		members.emplace_back("", LogicalType::UTINYINT);
		for (idx_t i = 0; i < UnionType::MAX_UNION_MEMBERS + 1; i++) {
			members.emplace_back(StringUtil::Format("m%llu", i), LogicalType::INTEGER);
		}
		return LogicalType(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(std::move(members)));
	};

	const vector<pair<string, LogicalType>> malformed_types = {
	    {"parameterless LIST", LogicalType(LogicalTypeId::LIST)},
	    {"LIST with GENERIC_TYPE_INFO", LogicalType(LogicalTypeId::LIST).WithAlias("fake_list")},
	    {"parameterless STRUCT", LogicalType(LogicalTypeId::STRUCT)},
	    {"parameterless TUPLE", LogicalType(LogicalTypeId::TUPLE)},
	    {"parameterless MAP", LogicalType(LogicalTypeId::MAP)},
	    {"parameterless UNION", LogicalType(LogicalTypeId::UNION)},
	    {"parameterless VARIANT", LogicalType(LogicalTypeId::VARIANT)},
	    {"parameterless ARRAY", LogicalType(LogicalTypeId::ARRAY)},
	    {"parameterless ENUM", LogicalType(LogicalTypeId::ENUM)},
	    {"parameterless DECIMAL", LogicalType(LogicalTypeId::DECIMAL)},
	    {"nested LIST(parameterless DECIMAL)", LogicalType::LIST(LogicalType(LogicalTypeId::DECIMAL))},
	    {"nested STRUCT(parameterless LIST)", LogicalType::STRUCT({{"a", LogicalType(LogicalTypeId::LIST)}})},
	    {"nested TUPLE(parameterless DECIMAL)",
	     LogicalType::TUPLE(vector<LogicalType> {LogicalType(LogicalTypeId::DECIMAL)})},
	    {"nested ARRAY(parameterless LIST, 2)", LogicalType::ARRAY(LogicalType(LogicalTypeId::LIST), 2)},
	    {"nested MAP(parameterless DECIMAL, INT)",
	     LogicalType::MAP(LogicalType(LogicalTypeId::DECIMAL), LogicalType::INTEGER)},
	    {"nested MAP(VARCHAR, parameterless LIST)",
	     LogicalType::MAP(LogicalType::VARCHAR, LogicalType(LogicalTypeId::LIST))},
	    {"nested UNION(parameterless DECIMAL)", LogicalType::UNION({{"a", LogicalType(LogicalTypeId::DECIMAL)}})},
	    {"ARRAY size 0", LogicalType::ARRAY(LogicalType::INTEGER, optional_idx())},
	    {"ARRAY size > MAX_ARRAY_SIZE",
	     LogicalType(
	         LogicalTypeId::ARRAY,
	         make_uniq<ArrayTypeInfo>(LogicalType::INTEGER, static_cast<uint32_t>(ArrayType::MAX_ARRAY_SIZE + 1)))},
	    {"nested ARRAY product overflow",
	     LogicalType::ARRAY(
	         LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BOOLEAN, 65536), 65536), 65536),
	         65536)},
	    {"nested ARRAY(ARRAY(TINYINT, 1000), 1000)",
	     LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::TINYINT, 1000), 1000)},
	    {"nested ARRAY(STRUCT(ARRAY(TINYINT, 1000)), 1000)",
	     LogicalType::ARRAY(LogicalType::STRUCT({{"a", LogicalType::ARRAY(LogicalType::TINYINT, 1000)}}), 1000)},
	    {"nested ARRAY(TUPLE(ARRAY(TINYINT, 1000)), 1000)",
	     LogicalType::ARRAY(LogicalType::TUPLE(vector<LogicalType> {LogicalType::ARRAY(LogicalType::TINYINT, 1000)}),
	                        1000)},
	    {"nested ARRAY(LIST(ARRAY(TINYINT, 1000)), 1000)",
	     LogicalType::ARRAY(LogicalType::LIST(LogicalType::ARRAY(LogicalType::TINYINT, 1000)), 1000)},
	    {"nested ARRAY(MAP(INT, ARRAY(TINYINT, 1000)), 1000)",
	     LogicalType::ARRAY(LogicalType::MAP(LogicalType::INTEGER, LogicalType::ARRAY(LogicalType::TINYINT, 1000)),
	                        1000)},
	    {"nested ARRAY(MAP(ARRAY(TINYINT, 1000), INT), 1000)",
	     LogicalType::ARRAY(LogicalType::MAP(LogicalType::ARRAY(LogicalType::TINYINT, 1000), LogicalType::INTEGER),
	                        1000)},
	    {"nested ARRAY(UNION(ARRAY(TINYINT, 1000)), 1000)",
	     LogicalType::ARRAY(LogicalType::UNION({{"a", LogicalType::ARRAY(LogicalType::TINYINT, 1000)}}), 1000)},
	    {"MAP non-struct child", LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::INTEGER))},
	    {"MAP tuple child",
	     LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::TUPLE(
	                                         vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER})))},
	    {"MAP parameterless struct child",
	     LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType(LogicalTypeId::STRUCT)))},
	    {"MAP 1-field struct child", LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::STRUCT(
	                                                                     {{"key", LogicalType::INTEGER}})))},
	    {"MAP 3-field struct child",
	     LogicalType(
	         LogicalTypeId::MAP,
	         make_uniq<ListTypeInfo>(LogicalType::STRUCT(
	             {{"key", LogicalType::INTEGER}, {"value", LogicalType::INTEGER}, {"extra", LogicalType::INTEGER}})))},
	    {"MAP wrong field names",
	     LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::STRUCT(
	                                         {{"k", LogicalType::INTEGER}, {"v", LogicalType::VARCHAR}})))},
	    {"MAP wrong value field name",
	     LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::STRUCT(
	                                         {{"key", LogicalType::INTEGER}, {"v", LogicalType::VARCHAR}})))},
	    {"MAP wrong case field names",
	     LogicalType(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::STRUCT(
	                                         {{"KEY", LogicalType::INTEGER}, {"VALUE", LogicalType::VARCHAR}})))},
	    {"UNION 0 children",
	     LogicalType(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {}))},
	    {"UNION 1 child", LogicalType(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {
	                                                            {"", LogicalType::UTINYINT}}))},
	    {"UNION wrong tag type",
	     LogicalType(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {
	                                           {"", LogicalType::INTEGER}, {"a", LogicalType::INTEGER}}))},
	    {"UNION too many members", make_oversized_union()},
	    {"VARIANT wrong struct layout",
	     LogicalType(LogicalTypeId::VARIANT,
	                 make_uniq<StructTypeInfo>(child_list_t<LogicalType> {{"a", LogicalType::INTEGER}}))},
	    {"UNBOUND with type expression", LogicalType::UNBOUND(make_uniq<TypeExpression>(
	                                         string("no_such_user_type"), vector<unique_ptr<ParsedExpression>>()))},
	    {"VALIDITY", LogicalType(LogicalTypeId::VALIDITY)},
	    {"INVALID", LogicalType::INVALID},
	    {"UNKNOWN", LogicalType::UNKNOWN},
	    {"ANY", LogicalType::ANY},
	    {"TEMPLATE", LogicalType::TEMPLATE("T")},
	    {"TABLE", LogicalType::TABLE},
	    {"STRING_LITERAL", LogicalType(LogicalTypeId::STRING_LITERAL)},
	    {"INTEGER_LITERAL", LogicalType::INTEGER_LITERAL(Value::INTEGER(1))},
	    {"CHAR", LogicalType(LogicalTypeId::CHAR)},
	    {"LAMBDA", LogicalType(LogicalTypeId::LAMBDA)},
	    {"POINTER", LogicalType::POINTER},
	    {"excessive nesting depth", make_nested_list(MAX_WIRE_TYPE_DEPTH + 1)},
	};

	const auto enum_type = Run(connection, "SELECT 'a'::ENUM('a', 'b')")->Fetch()->GetTypes()[0];
	const vector<pair<string, LogicalType>> valid_types = {
	    {"SQLNULL", LogicalType::SQLNULL},
	    {"BOOLEAN", LogicalType::BOOLEAN},
	    {"TINYINT", LogicalType::TINYINT},
	    {"SMALLINT", LogicalType::SMALLINT},
	    {"INTEGER", LogicalType::INTEGER},
	    {"BIGINT", LogicalType::BIGINT},
	    {"UTINYINT", LogicalType::UTINYINT},
	    {"USMALLINT", LogicalType::USMALLINT},
	    {"UINTEGER", LogicalType::UINTEGER},
	    {"UBIGINT", LogicalType::UBIGINT},
	    {"HUGEINT", LogicalType::HUGEINT},
	    {"UHUGEINT", LogicalType::UHUGEINT},
	    {"FLOAT", LogicalType::FLOAT},
	    {"DOUBLE", LogicalType::DOUBLE},
	    {"DATE", LogicalType::DATE},
	    {"TIME", LogicalType::TIME},
	    {"TIME_NS", LogicalType::TIME_NS},
	    {"TIME_TZ", LogicalType::TIME_TZ},
	    {"TIMESTAMP", LogicalType::TIMESTAMP},
	    {"TIMESTAMP_SEC", LogicalType::TIMESTAMP_S},
	    {"TIMESTAMP_MS", LogicalType::TIMESTAMP_MS},
	    {"TIMESTAMP_NS", LogicalType::TIMESTAMP_NS},
	    {"TIMESTAMP_TZ", LogicalType::TIMESTAMP_TZ},
	    {"TIMESTAMP_TZ_NS", LogicalType::TIMESTAMP_TZ_NS},
	    {"INTERVAL", LogicalType::INTERVAL},
	    {"UUID", LogicalType::UUID},
	    {"VARCHAR", LogicalType::VARCHAR},
	    {"BLOB", LogicalType::BLOB},
	    {"BIT", LogicalType::BIT},
	    {"BIGNUM", LogicalType::BIGNUM},
	    {"GEOMETRY", LogicalType::GEOMETRY()},
	    {"TYPE", LogicalType::TYPE()},
	    {"DECIMAL(10, 2)", LogicalType::DECIMAL(10, 2)},
	    {"ENUM", enum_type},
	    {"VARCHAR_COLLATION", LogicalType::VARCHAR_COLLATION("nocase")},
	    {"JSON", LogicalType::JSON()},
	    {"LIST(INT)", LogicalType::LIST(LogicalType::INTEGER)},
	    {"MAP(VARCHAR, INT)", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER)},
	    {"STRUCT(a INT)", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})},
	    {"empty STRUCT", LogicalType::STRUCT({})},
	    {"TUPLE(INT, VARCHAR)", LogicalType::TUPLE(vector<LogicalType> {LogicalType::INTEGER, LogicalType::VARCHAR})},
	    {"empty TUPLE", LogicalType::TUPLE(vector<LogicalType> {})},
	    {"UNION(a INT, b VARCHAR)", LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}})},
	    {"VARIANT", LogicalType::VARIANT()},
	    {"ARRAY(INT, 3)", LogicalType::ARRAY(LogicalType::INTEGER, 3)},
	    {"ARRAY(ARRAY(INT, 100), 100)", LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::INTEGER, 100), 100)},
	    {"ARRAY(ARRAY(INT, 1000), 100)", LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::INTEGER, 1000), 100)},
	    {"ARRAY(STRUCT(two sibling ARRAYs), 100)",
	     LogicalType::ARRAY(LogicalType::STRUCT({{"a", LogicalType::ARRAY(LogicalType::TINYINT, 100)},
	                                             {"b", LogicalType::ARRAY(LogicalType::TINYINT, 100)}}),
	                        100)},
	    {"max-depth nested LIST", make_nested_list(MAX_WIRE_TYPE_DEPTH)},
	};

	PhysicalPlan plan(Allocator::DefaultAllocator());
	Exchange dummy_ex;
	dummy_ex.types = {LogicalType::BIGINT};
	auto &scan = CreateExchangeSource(plan, dummy_ex, 1);

	for (const auto &entry : malformed_types) {
		INFO("malformed wire type: " << entry.first);
		REQUIRE_THROWS_AS(ValidateWireType(entry.second), SerializationException);
		// 1. Exchange::Deserialize via StartQueryMessage wire decode.
		{
			auto start = MakeStartMessage(connection);
			start.exchanges[1].types = {entry.second};
			const auto stream = EncodeMessage(start);
			auto payload = Allocator::DefaultAllocator().Allocate(stream->GetPosition());
			memcpy(payload.get(), stream->GetData(), stream->GetPosition());
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));
		}
		// 2. QueryExchanges constructor.
		{
			Exchange ex;
			ex.id = 0;
			ex.kind = ExchangeKind::GATHER;
			ex.types = {entry.second};
			ex.producers = {0};
			ex.consumers = {1};
			REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {ex}, 1024 * 1024, ""),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));
		}
		// 3. WindowPatchSpec::Validate (both exchange_types and stage_types).
		{
			WindowPatchSpec patch;
			patch.enabled = true;
			patch.input_column_count = 1;
			patch.stage_types = {entry.second};
			REQUIRE_THROWS_AS(patch.Validate({entry.second}), SerializationException);

			WindowPatchSpec bad_stage;
			bad_stage.enabled = true;
			bad_stage.input_column_count = 1;
			bad_stage.stage_types = {LogicalType::BIGINT, entry.second};
			REQUIRE_THROWS_AS(bad_stage.Validate({LogicalType::BIGINT}), SerializationException);
		}
		// 4. WindowHaloSpec::Validate.
		{
			WindowHaloSpec halo;
			halo.enabled = true;
			halo.input_types = {entry.second};
			REQUIRE_THROWS_AS(halo.Validate({entry.second, LogicalType::BOOLEAN, LogicalType::BIGINT}),
			                  SerializationException);
		}
		// 5. DeserializeExchangeSource.
		{
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			serializer.WriteProperty<uint32_t>(100, "exchange", 0);
			serializer.WriteProperty(101, "ordered", false);
			serializer.WriteProperty(102, "types", vector<LogicalType> {entry.second});
			serializer.WriteProperty(103, "fixed_order", false);
			serializer.WriteProperty<uint8_t>(104, "kind", static_cast<uint8_t>(ExchangeKind::GATHER));
			serializer.End();
			stream.Rewind();
			BinaryDeserializer deserializer(stream);
			deserializer.Begin();
			REQUIRE_THROWS_AS(scan.function.deserialize(deserializer, scan.function), SerializationException);
		}
	}

	// Parameterless UNBOUND is also rejected directly in QueryExchanges and over the wire.
	{
		Exchange ex;
		ex.id = 0;
		ex.kind = ExchangeKind::GATHER;
		ex.types = {LogicalType(LogicalTypeId::UNBOUND)};
		ex.producers = {0};
		ex.consumers = {1};
		REQUIRE_THROWS_WITH(QueryExchanges(*db.instance, 0, 2, {ex}, 1024 * 1024, ""),
		                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));

		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty<uint32_t>(100, "exchange", 0);
		serializer.WriteProperty(101, "ordered", false);
		serializer.WriteList(102, "types", 1, [](Serializer::List &list, idx_t) {
			list.WriteObject(
			    [](Serializer &obj) { obj.WriteProperty<LogicalTypeId>(100, "id", LogicalTypeId::UNBOUND); });
		});
		serializer.WriteProperty(103, "fixed_order", false);
		serializer.WriteProperty<uint8_t>(104, "kind", static_cast<uint8_t>(ExchangeKind::GATHER));
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		REQUIRE_THROWS_AS(scan.function.deserialize(deserializer, scan.function), SerializationException);
	}

	// All legitimate DuckDB types (including SQLNULL, empty STRUCT/TUPLE, UNION, VARIANT, ARRAY, DECIMAL, ENUM) pass.
	for (const auto &entry : valid_types) {
		INFO("valid wire type: " << entry.first);
		REQUIRE_NOTHROW(ValidateWireType(entry.second));
		{
			auto start = MakeStartMessage(connection);
			start.exchanges[1].types = {entry.second};
			const auto stream = EncodeMessage(start);
			auto payload = Allocator::DefaultAllocator().Allocate(stream->GetPosition());
			memcpy(payload.get(), stream->GetData(), stream->GetPosition());
			REQUIRE_NOTHROW(DecodeMessage<StartQueryMessage>(payload));
		}
		{
			Exchange ex;
			ex.id = 0;
			ex.kind = ExchangeKind::GATHER;
			ex.types = {entry.second};
			ex.producers = {0};
			ex.consumers = {1};
			REQUIRE_NOTHROW(QueryExchanges(*db.instance, 0, 2, {ex}, 1024 * 1024, ""));
		}
		{
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			serializer.WriteProperty<uint32_t>(100, "exchange", 0);
			serializer.WriteProperty(101, "ordered", false);
			serializer.WriteProperty(102, "types", vector<LogicalType> {entry.second});
			serializer.WriteProperty(103, "fixed_order", false);
			serializer.WriteProperty<uint8_t>(104, "kind", static_cast<uint8_t>(ExchangeKind::GATHER));
			serializer.End();
			stream.Rewind();
			BinaryDeserializer deserializer(stream);
			deserializer.Begin();
			REQUIRE_NOTHROW(scan.function.deserialize(deserializer, scan.function));
		}
	}
}

TEST_CASE("Damaged runtime filters are errors (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	const auto fuzz = [&](const string &name, shared_ptr<JoinKeyFilter> filter) {
		RuntimeFilterMessage message;
		message.id = 1;
		message.filter = std::move(filter);
		FuzzMessage(name, message, *db.instance);
	};
	fuzz("BIGINT", MakeFilter(Value::BIGINT(-1), Value::BIGINT(1000), 10));
	fuzz("VARCHAR", MakeFilter(Value("a"), Value("a longer text, which is not inlined"), 10));
	fuzz("DECIMAL", MakeFilter(Value::DECIMAL(int64_t(1), 18, 3), Value::DECIMAL(int64_t(2), 18, 3), 10));
	fuzz("no keys", MakeFilter(Value(LogicalType::DATE), Value(LogicalType::DATE), 10));
}

TEST_CASE("Damaged rows are errors or other rows (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);
	vector<LogicalType> types;
	const auto decode = [&](const string &bytes) {
		DataChunk rows;
		ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), types, rows);
		// The rows can be read.
		for (idx_t column = 0; column < rows.ColumnCount(); column++) {
			for (idx_t row = 0; row < rows.size(); row++) {
				rows.GetValue(column, row);
			}
		}
	};
	const vector<string> queries = {
	    "FROM test_all_types()",
	    "SELECT i, 42 AS constant, repeat('x', i % 20) AS text, i % 3 AS repeated FROM range(200) t(i)",
	    "SELECT [i, NULL, i + 1] AS list, {'a': i, 'b': [{'c': 'x'}]} AS nested, MAP {i: 'x'} AS map, "
	    "[i, 2]::BIGINT[2] AS fixed FROM range(50) t(i)",
	};
	for (const auto &query : queries) {
		const auto chunk = Run(connection, query)->Fetch();
		types = chunk->GetTypes();
		for (const bool compressed : {false, true}) {
			const auto messages = ChunkCodec::Encode(7, *chunk, compressed, Allocator::DefaultAllocator());
			Fuzz(query + (compressed ? ", compressed" : ""), ToString(*messages[0]), decode);
		}
	}

	// Targeted attack payloads: 10,000-layer nested CONSTANT_VECTOR (~30 KB) and 4 GiB claimed string/byte_data sizes.
	{
		MemoryStream stream;
		stream.Write<uint32_t>(7);
		stream.Write<uint32_t>(1);
		stream.Write<uint8_t>(ChunkCodec::CODEC_RAW);
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteList(100, "columns", 1, [&](Serializer::List &list, idx_t) {
			list.WriteObject([&](Serializer &) {
				for (idx_t i = 0; i < 10000; i++) {
					stream.Write<field_id_t>(90);
					stream.Write<uint8_t>(static_cast<uint8_t>(VectorType::CONSTANT_VECTOR));
				}
			});
		});
		serializer.End();
		DataChunk rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::INTEGER}, rows),
		    Catch::Matchers::Contains("maximum object nesting depth exceeded"));
	}
	{
		// Claim a 4 GiB VARCHAR byte_data_length in a tiny payload.
		MemoryStream stream;
		stream.Write<uint32_t>(7);
		stream.Write<uint32_t>(1);
		stream.Write<uint8_t>(ChunkCodec::CODEC_RAW);
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteList(100, "columns", 1, [&](Serializer::List &list, idx_t) {
			list.WriteObject([&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(idx_t(1ULL << 32)));
				uint32_t len = 1;
				obj.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
			});
		});
		serializer.End();
		DataChunk rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARCHAR}, rows),
		    Catch::Matchers::Contains("data size 4294967296 exceeds remaining stream bytes"));
	}
	// Targeted malformed LZ4 wire frames.
	{
		const auto require_malformed = [](const string &bytes, const vector<LogicalType> &col_types,
		                                  Allocator &alloc = Allocator::DefaultAllocator()) {
			DataChunk rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), col_types, rows, alloc),
			    Catch::Matchers::Contains("MALFORMED_ROWS"));
		};
		// Independent LZ4 block spec encoder for all-literal blocks (no match tokens).
		const auto make_lz4_literal_block = [](const string &raw) {
			string block;
			if (raw.size() < 15) {
				block.push_back(static_cast<char>(raw.size() << 4));
			} else {
				block.push_back(static_cast<char>(0xF0));
				idx_t rem = raw.size() - 15;
				while (rem >= 255) {
					block.push_back(static_cast<char>(0xFF));
					rem -= 255;
				}
				block.push_back(static_cast<char>(rem));
			}
			block += raw;
			return block;
		};
		const auto make_header = [](uint32_t exchange, uint32_t row_count) {
			string out(ChunkCodec::HEADER_BYTES, '\0');
			Store<uint32_t>(exchange, data_ptr_cast(&out[0]));
			Store<uint32_t>(row_count, data_ptr_cast(&out[sizeof(uint32_t)]));
			return out;
		};
		const auto make_lz4_frame = [&](uint32_t exchange, uint32_t row_count, uint32_t uncompressed_size,
		                                const string &lz4_payload) {
			string out = make_header(exchange, row_count);
			out.push_back(static_cast<char>(ChunkCodec::CODEC_LZ4));
			const idx_t off = out.size();
			out.resize(off + sizeof(uint32_t));
			Store<uint32_t>(uncompressed_size, data_ptr_cast(&out[off]));
			out += lz4_payload;
			return out;
		};

		const vector<LogicalType> one_int {LogicalType::INTEGER};
		// 1. Header-only (missing codec byte).
		require_malformed(make_header(7, 1), one_int);

		// 2. Unknown codec tags.
		for (const uint8_t bad_codec : {uint8_t(2), uint8_t(255)}) {
			string frame = make_header(7, 1);
			frame.push_back(static_cast<char>(bad_codec));
			frame += "payload";
			require_malformed(frame, one_int);
		}

		// 3. LZ4 truncated header (missing uncompressed_size or compressed bytes).
		for (idx_t extra = 0; extra <= sizeof(uint32_t); extra++) {
			string frame = make_header(7, 1);
			frame.push_back(static_cast<char>(ChunkCodec::CODEC_LZ4));
			frame.append(extra, '\x01');
			require_malformed(frame, one_int);
		}

		// 4. LZ4 uncompressed_size == 0.
		require_malformed(make_lz4_frame(7, 1, 0, make_lz4_literal_block("x")), one_int);

		// 5. LZ4 OOM bombs (0xFFFFFFFF and MAX_UNCOMPRESSED_CHUNK_BYTES + 1) rejected with ZERO allocation.
		struct CountingData : public PrivateAllocatorData {
			idx_t allocations = 0;
		};
		auto priv = make_uniq<CountingData>();
		auto *counting = priv.get();
		Allocator no_alloc(
		    [](PrivateAllocatorData *p, idx_t size) -> data_ptr_t {
			    static_cast<CountingData *>(p)->allocations++;
			    return Allocator::DefaultAllocate(p, size);
		    },
		    Allocator::DefaultFree, Allocator::DefaultReallocate, std::move(priv));
		for (const uint32_t bomb_size :
		     {uint32_t(0xFFFFFFFFU), static_cast<uint32_t>(ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES + 1)}) {
			require_malformed(make_lz4_frame(7, 1, bomb_size, make_lz4_literal_block("x")), one_int, no_alloc);
			REQUIRE(counting->allocations == 0);
		}

		// 6. LZ4 corrupted payload / bit-flips / truncated LZ4 stream.
		const auto valid_chunk = Run(connection, "SELECT i::INTEGER, repeat('z', 40) FROM range(200) t(i)")->Fetch();
		const auto valid_lz4 = ChunkCodec::Encode(7, *valid_chunk, /*compressed=*/true, Allocator::DefaultAllocator());
		REQUIRE(valid_lz4.size() == 1);
		REQUIRE(valid_lz4[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_LZ4);
		const string valid_lz4_str = ToString(*valid_lz4[0]);
		// Truncated LZ4 stream.
		require_malformed(valid_lz4_str.substr(0, valid_lz4_str.size() - 5), valid_chunk->GetTypes());
		// Invalid match offset / garbage payload.
		require_malformed(make_lz4_frame(7, 1, 64, string("\xFF\xFF\xFF\xFF\x00\x00", 6)), one_int);

		// 7. LZ4 uncompressed_size mismatch (header claims larger/smaller than actual decompressed output).
		const auto small_chunk = Run(connection, "SELECT 42::INTEGER")->Fetch();
		const auto raw_small = ChunkCodec::Encode(7, *small_chunk, /*compressed=*/false, Allocator::DefaultAllocator());
		const string raw_payload(const_char_ptr_cast(raw_small[0]->GetData() + ChunkCodec::HEADER_BYTES + 1),
		                         raw_small[0]->GetPosition() - ChunkCodec::HEADER_BYTES - 1);
		const string lit_block = make_lz4_literal_block(raw_payload);
		require_malformed(make_lz4_frame(7, 1, NumericCast<uint32_t>(raw_payload.size() + 10), lit_block), one_int);
		require_malformed(make_lz4_frame(7, 1, NumericCast<uint32_t>(raw_payload.size() - 1), lit_block), one_int);

		// 8. LZ4 trailing garbage after valid serialized vectors inside decompressed buffer.
		const string with_trailing = raw_payload + "TRAILING";
		require_malformed(
		    make_lz4_frame(7, 1, NumericCast<uint32_t>(with_trailing.size()), make_lz4_literal_block(with_trailing)),
		    one_int);
	}
	{
		// Claim a 4 GiB string length in a tiny HelloReply message.
		MemoryStream stream;
		stream.Write<field_id_t>(100);
		const uint8_t varint_4gib[5] = {0xFF, 0xFF, 0xFF, 0xFF, 0x0F};
		stream.WriteData(varint_4gib, sizeof(varint_4gib));
		stream.WriteData(const_data_ptr_cast("abcd"), 4);
		auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
		memcpy(payload.get(), stream.GetData(), stream.GetPosition());
		REQUIRE_THROWS_WITH(DecodeMessage<HelloReply>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}
}

TEST_CASE("Damaged exchange files are errors (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	TestDirectory directory;
	const auto chunk = Run(connection, "SELECT i, 'text' FROM range(20) t(i)")->Fetch();
	const auto types = chunk->GetTypes();
	auto &allocator = Allocator::DefaultAllocator();
	const auto messages = ChunkCodec::Encode(0, *chunk, true, allocator);
	const auto path = directory.Path("valid");
	SpoolWriter writer(fs, allocator, path);
	writer.Append(*messages[0]);
	writer.Append(*messages[0]);
	writer.Finish();
	std::ifstream file(path, std::ios::binary);
	const string valid((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());

	const auto damaged = directory.Path("damaged");
	const auto decode = [&](const string &bytes) {
		std::ofstream(damaged, std::ios::binary) << bytes;
		SpoolInput input(fs, allocator, {damaged});
		SpoolInput::Position position;
		idx_t rows = 0;
		DataChunk result;
		while (input.Read(position, types, result)) {
			rows += result.size();
			result.Destroy();
		}
		// Checksums protect the rows: what can be read is what was written.
		REQUIRE(rows == 40);
	};
	Fuzz("exchange file", valid, decode, /*slowness=*/10);
}

TEST_CASE("Damaged plans are errors or other plans (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &context = *connection.context;
	TestDirectory directory;
	const auto files = "'" + directory.Path("*.parquet") + "'";
	Run(connection, "COPY (SELECT i, i % 7 AS k, 'text' || i AS s, [i] AS l FROM range(1000) t(i)) TO '" +
	                    directory.Path("a.parquet") + "'");
	// It plans CTEs, which only the Coordinator runs.
	Run(connection, "SET disabled_optimizers = 'distinct_aggregate_rewrite'");
	const vector<string> queries = {
	    "SELECT i + 1, upper(s) FROM " + files + " WHERE i > 10 AND s LIKE '%1%' AND k IN (1, 2, 5)",
	    "SELECT k, count(*), sum(DISTINCT i), string_agg(s, ',' ORDER BY i) FILTER (WHERE i > 3) FROM " + files +
	        " GROUP BY k",
	    "SELECT a.s, b.l[1] FROM " + files + " a LEFT JOIN " + files + " b ON a.i = b.k AND a.s < b.s",
	    "SELECT sum(i) OVER (PARTITION BY k ORDER BY i ROWS 3 PRECEDING), list_transform(l, lambda x: x + 1) FROM " +
	        files,
	    "SELECT DISTINCT k, CASE WHEN i > 5 THEN DATE '2024-01-01' END FROM " + files + " ORDER BY ALL LIMIT 5",
	};
	connection.BeginTransaction();
	for (const auto &query : queries) {
		const auto plan = PhysicalPlanGenerator(context).Plan(connection.ExtractPlan(query));
		const auto encoded = EncodePlan(context, plan->Root());
		// Trailing bytes after a valid physical plan must be rejected.
		{
			PhysicalPlan restored(Allocator::Get(context));
			REQUIRE_THROWS_AS(DecodePlan(context, encoded + "extra", restored), SerializationException);
		}
		Fuzz(query, encoded, [&](const string &bytes) {
			PhysicalPlan restored(Allocator::Get(context));
			DecodePlan(context, bytes, restored);
		});
	}
}
