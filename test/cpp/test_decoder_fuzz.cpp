#include "test_cluster.hpp"

#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/variant.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/variant/variant_shredding.hpp"
#include "duckdb/main/config.hpp"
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
// Non-null backing byte for zero-length WriteProperty calls (avoids glibc memcpy(dst, nullptr, 0) UB under UBSan).
constexpr data_t EMPTY_WIRE_BYTES = 0;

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
	start.filters[0].targets = {{1, 0, 2, true}, {1, optional_idx(), 0, false}};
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
			serializer.WritePropertyWithDefault(112, "serialized_secrets", vector<string>());
			serializer.WriteProperty(113, "runtime_filter_max_wait_ms", DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS);
			serializer.WriteProperty(114, "exchange_compression", true);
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
	    {"ARRAY(ARRAY(INT, 1000), 100) exceeds single-chunk allocation cap",
	     LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::INTEGER, 1000), 100)},
	    {"ARRAY(ARRAY(TINYINT, 1000), 100) exceeds 3x VectorCacheEntry allocation cap",
	     LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::TINYINT, 1000), 100)},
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
	    {"ARRAY(ARRAY(TINYINT, 500), 100)", LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::TINYINT, 500), 100)},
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

TEST_CASE("ChunkCodec rejects invalid boolean, sequence, shredded, and domain vector payloads (DSK-IR-009)",
          "[fuzz][chunk_validation]") {
	auto encode_single_column = [](uint32_t row_count, const std::function<void(Serializer &)> &write_column) {
		MemoryStream stream;
		stream.Write<uint32_t>(7);
		stream.Write<uint32_t>(row_count);
		stream.Write<uint8_t>(ChunkCodec::CODEC_RAW);
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteList(100, "columns", 1, [&](Serializer::List &list, idx_t) { list.WriteObject(write_column); });
		serializer.End();
		return stream;
	};

	auto write_validity = [](Serializer &obj, const vector<bool> &valid) {
		const bool has_nulls = std::any_of(valid.begin(), valid.end(), [](bool v) { return !v; });
		obj.WriteProperty(100, "has_validity_mask", has_nulls);
		if (has_nulls) {
			ValidityMask mask(valid.size());
			for (idx_t i = 0; i < valid.size(); i++) {
				if (!valid[i]) {
					mask.SetInvalid(i);
				}
			}
			obj.WriteProperty(101, "validity", const_data_ptr_cast(mask.GetData()),
			                  mask.ValidityMaskSize(valid.size()));
		}
	};

	auto write_flat_bool = [&](Serializer &obj, const vector<uint8_t> &bytes, const vector<bool> &valid) {
		write_validity(obj, valid);
		obj.WriteProperty(102, "data", bytes.empty() ? &EMPTY_WIRE_BYTES : bytes.data(), bytes.size());
	};

	// Flat BOOLEAN with invalid byte on a valid row must be rejected.
	{
		auto stream = encode_single_column(2, [&](Serializer &obj) { write_flat_bool(obj, {1, 255}, {true, true}); });
		DataChunk rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::BOOLEAN}, rows),
		    Catch::Matchers::Contains("invalid boolean value in vector"));
	}

	// Flat BOOLEAN with non-0/1 byte in a NULL slot is sanitized to 0 and decoded safely.
	{
		auto stream = encode_single_column(2, [&](Serializer &obj) { write_flat_bool(obj, {255, 1}, {false, true}); });
		DataChunk rows;
		ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::BOOLEAN}, rows);
		REQUIRE(rows.size() == 2);
		REQUIRE(rows.GetValue(0, 0).IsNull());
		REQUIRE(rows.GetValue(0, 1) == Value::BOOLEAN(true));
		REQUIRE(FlatVector::GetData(rows.data[0])[0] == 0);
	}

	// Constant BOOLEAN: invalid valid value rejected; NULL constant sanitized; valid constant accepted.
	{
		auto bad = encode_single_column(3, [&](Serializer &obj) {
			obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
			write_flat_bool(obj, {2}, {true});
		});
		DataChunk bad_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad.GetData(), bad.GetPosition(), {LogicalType::BOOLEAN}, bad_rows),
		                    Catch::Matchers::Contains("invalid boolean value in vector"));

		auto null_const = encode_single_column(3, [&](Serializer &obj) {
			obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
			write_flat_bool(obj, {255}, {false});
		});
		DataChunk null_rows;
		ChunkCodec::DecodeRows(null_const.GetData(), null_const.GetPosition(), {LogicalType::BOOLEAN}, null_rows);
		REQUIRE(null_rows.size() == 3);
		REQUIRE(null_rows.GetValue(0, 0).IsNull());
		REQUIRE(FlatVector::GetData(null_rows.data[0])[0] == 0);

		auto valid_const = encode_single_column(3, [&](Serializer &obj) {
			obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
			write_flat_bool(obj, {1}, {true});
		});
		DataChunk valid_rows;
		ChunkCodec::DecodeRows(valid_const.GetData(), valid_const.GetPosition(), {LogicalType::BOOLEAN}, valid_rows);
		REQUIRE(valid_rows.size() == 3);
		REQUIRE(valid_rows.GetValue(0, 2) == Value::BOOLEAN(true));
	}

	// Dictionary BOOLEAN: invalid entry rejected; valid dictionary accepted.
	{
		auto write_dict_bool = [&](Serializer &obj, const vector<uint8_t> &dict_bytes) {
			obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
			sel_t sel[2] = {0, 1};
			obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
			obj.WriteProperty<idx_t>(92, "dict_count", dict_bytes.size());
			write_flat_bool(obj, dict_bytes, vector<bool>(dict_bytes.size(), true));
		};
		auto bad = encode_single_column(2, [&](Serializer &obj) { write_dict_bool(obj, {0, 255}); });
		DataChunk bad_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad.GetData(), bad.GetPosition(), {LogicalType::BOOLEAN}, bad_rows),
		                    Catch::Matchers::Contains("invalid boolean value in vector"));

		auto good = encode_single_column(2, [&](Serializer &obj) { write_dict_bool(obj, {0, 1}); });
		DataChunk good_rows;
		ChunkCodec::DecodeRows(good.GetData(), good.GetPosition(), {LogicalType::BOOLEAN}, good_rows);
		REQUIRE(good_rows.GetValue(0, 0) == Value::BOOLEAN(false));
		REQUIRE(good_rows.GetValue(0, 1) == Value::BOOLEAN(true));
	}

	// Nested BOOLEAN inside LIST, STRUCT, and ARRAY vectors must also be validated.
	{
		auto bad_list = encode_single_column(1, [&](Serializer &obj) {
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(104, "list_size", 1);
			obj.WriteList(105, "entries", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &entry) {
					entry.WriteProperty<uint64_t>(100, "offset", 0);
					entry.WriteProperty<uint64_t>(101, "length", 1);
				});
			});
			obj.WriteObject(106, "child", [&](Serializer &child) { write_flat_bool(child, {255}, {true}); });
		});
		DataChunk rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_list.GetData(), bad_list.GetPosition(),
		                                           {LogicalType::LIST(LogicalType::BOOLEAN)}, rows),
		                    Catch::Matchers::Contains("invalid boolean value in vector"));
	}
	{
		const auto struct_type = LogicalType::STRUCT({{"b", LogicalType::BOOLEAN}});
		auto bad_struct = encode_single_column(1, [&](Serializer &obj) {
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteList(103, "children", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &child) { write_flat_bool(child, {255}, {true}); });
			});
		});
		DataChunk rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_struct.GetData(), bad_struct.GetPosition(), {struct_type}, rows),
		                    Catch::Matchers::Contains("invalid boolean value in vector"));
	}
	{
		const auto array_type = LogicalType::ARRAY(LogicalType::BOOLEAN, 2);
		auto bad_array = encode_single_column(1, [&](Serializer &obj) {
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(103, "array_size", 2);
			obj.WriteObject(104, "child", [&](Serializer &child) { write_flat_bool(child, {0, 255}, {true, true}); });
		});
		DataChunk rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_array.GetData(), bad_array.GetPosition(), {array_type}, rows),
		                    Catch::Matchers::Contains("invalid boolean value in vector"));
	}

	// Shredded VARIANT vectors: validate shredded schema (wrapper, overlay, object, list, scalar) and child payloads.
	{
		const auto unshredded_type = VariantShredding::GetUnshreddedType();
		auto encode_shredded_type = [&](const LogicalType &inner_type,
		                                const std::function<void(Serializer &)> &write_inner) {
			const auto shredded_type = LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", inner_type}});
			Vector unshredded_vec(unshredded_type, 1);
			FlatVector::SetNull(unshredded_vec, 0, true);
			FlatVector::SetSize(unshredded_vec, 1);
			return encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
				obj.WriteProperty(91, "shredded_type", shredded_type);
				obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
					sdata.WriteProperty(100, "has_validity_mask", false);
					sdata.WriteList(103, "children", 2, [&](Serializer::List &list, idx_t i) {
						list.WriteObject([&](Serializer &child) {
							if (i == 0) {
								unshredded_vec.Serialize(child, false);
							} else {
								write_inner(child);
							}
						});
					});
				});
			});
		};
		auto encode_shredded_vector = [&](const LogicalType &inner_type, Vector &inner_vec) {
			return encode_shredded_type(inner_type, [&](Serializer &child) { inner_vec.Serialize(child, false); });
		};

		// Flattened scalar BOOLEAN: invalid byte rejected, valid value decoded and materialized via GetValue().
		{
			auto bad_bool = encode_shredded_type(LogicalType::BOOLEAN,
			                                     [&](Serializer &child) { write_flat_bool(child, {255}, {true}); });
			DataChunk bad_rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bad_bool.GetData(), bad_bool.GetPosition(), {LogicalType::VARIANT()}, bad_rows),
			    Catch::Matchers::Contains("invalid boolean value in vector"));

			auto good_bool = encode_shredded_type(LogicalType::BOOLEAN,
			                                      [&](Serializer &child) { write_flat_bool(child, {1}, {true}); });
			DataChunk good_rows;
			ChunkCodec::DecodeRows(good_bool.GetData(), good_bool.GetPosition(), {LogicalType::VARIANT()}, good_rows);
			REQUIRE(good_rows.size() == 1);
			REQUIRE(good_rows.data[0].GetVectorType() == VectorType::SHREDDED_VECTOR);
			REQUIRE_FALSE(good_rows.GetValue(0, 0).IsNull());
		}

		// Valid wrapped OBJECT, wrapped LIST, and flattened LIST shredded schemas decode and materialize safely.
		{
			const auto obj_type =
			    LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})},
			                         {"untyped_value_index", LogicalType::UINTEGER}});
			Vector obj_vec(obj_type, 1);
			FlatVector::SetNull(obj_vec, 0, true);
			FlatVector::SetSize(obj_vec, 1);
			auto stream = encode_shredded_vector(obj_type, obj_vec);
			DataChunk rows;
			ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows);
			REQUIRE(rows.GetValue(0, 0).IsNull());
		}
		{
			const auto wrapped_list_type =
			    LogicalType::STRUCT({{"typed_value", LogicalType::LIST(LogicalType::INTEGER)}});
			Vector list_vec(wrapped_list_type, 1);
			FlatVector::SetNull(list_vec, 0, true);
			FlatVector::SetSize(list_vec, 1);
			auto stream = encode_shredded_vector(wrapped_list_type, list_vec);
			DataChunk rows;
			ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows);
			REQUIRE(rows.GetValue(0, 0).IsNull());
		}
		{
			const auto flat_list_type = LogicalType::LIST(LogicalType::INTEGER);
			Vector list_vec(flat_list_type, 1);
			FlatVector::SetNull(list_vec, 0, true);
			FlatVector::SetSize(list_vec, 1);
			auto stream = encode_shredded_vector(flat_list_type, list_vec);
			DataChunk rows;
			ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows);
			REQUIRE(rows.GetValue(0, 0).IsNull());
		}

		// Malformed shredded schemas must be rejected before GetValue()/Flatten() can crash.
		auto require_bad_shredded = [&](const LogicalType &bad_inner, const char *expected_error) {
			Vector inner_vec(bad_inner, 1);
			FlatVector::SetNull(inner_vec, 0, true);
			FlatVector::SetSize(inner_vec, 1);
			auto stream = encode_shredded_vector(bad_inner, inner_vec);
			DataChunk rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows),
			    Catch::Matchers::Contains(expected_error));
		};
		require_bad_shredded(LogicalType::STRUCT({}), "shredded variant wrapper must have typed_value");
		require_bad_shredded(LogicalType::STRUCT({{"wrong", LogicalType::INTEGER}}),
		                     "shredded variant wrapper must have typed_value");
		require_bad_shredded(LogicalType::STRUCT({{"typed_value", LogicalType::INTEGER},
		                                          {"untyped_value_index", LogicalType::UINTEGER},
		                                          {"extra", LogicalType::INTEGER}}),
		                     "shredded variant wrapper must have typed_value");
		require_bad_shredded(
		    LogicalType::STRUCT({{"typed_value", LogicalType::INTEGER}, {"wrong_overlay", LogicalType::UINTEGER}}),
		    "shredded variant overlay must be untyped_value_index UINTEGER");
		require_bad_shredded(
		    LogicalType::STRUCT({{"typed_value", LogicalType::INTEGER},
		                         {"untyped_value_index", LogicalType::STRUCT({{"x", LogicalType::INTEGER}})}}),
		    "shredded variant overlay must be untyped_value_index UINTEGER");
		require_bad_shredded(LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({})}}),
		                     "shredded variant object must have at least one field");
		require_bad_shredded(LogicalType::STRUCT({{"typed_value", LogicalType::SQLNULL}}),
		                     "unsupported shredded variant typed_value type");
		require_bad_shredded(LogicalType::SQLNULL, "unsupported shredded variant leaf type");
		// Valid wrapped scalar must also decode cleanly.
		{
			const auto wrapped_scalar_type = LogicalType::STRUCT(
			    {{"typed_value", LogicalType::INTEGER}, {"untyped_value_index", LogicalType::UINTEGER}});
			Vector scalar_vec(wrapped_scalar_type, 1);
			FlatVector::SetNull(scalar_vec, 0, true);
			FlatVector::SetSize(scalar_vec, 1);
			auto stream = encode_shredded_vector(wrapped_scalar_type, scalar_vec);
			DataChunk rows;
			ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows);
			REQUIRE(rows.GetValue(0, 0).IsNull());
		}
		// SEQUENCE_VECTOR shredded_data struct must be rejected; DICTIONARY_VECTOR slices to FLAT_VECTOR and decodes
		// cleanly while still validating inner payloads.
		{
			const auto shredded_type =
			    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", LogicalType::INTEGER}});
			auto seq_stream = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
				obj.WriteProperty(91, "shredded_type", shredded_type);
				obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
					sdata.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
					sdata.WriteProperty<int64_t>(91, "seq_start", 0);
					sdata.WriteProperty<int64_t>(92, "seq_increment", 1);
				});
			});
			DataChunk seq_rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(seq_stream.GetData(), seq_stream.GetPosition(),
			                                           {LogicalType::VARIANT()}, seq_rows),
			                    Catch::Matchers::Contains("sequence vector requires a signed integer type"));

			Vector unshredded_vec(unshredded_type, 1);
			FlatVector::SetNull(unshredded_vec, 0, true);
			FlatVector::SetSize(unshredded_vec, 1);
			auto dict_stream = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
				obj.WriteProperty(91, "shredded_type", shredded_type);
				obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
					sdata.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					const sel_t sel[1] = {0};
					sdata.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
					sdata.WriteProperty<idx_t>(92, "dict_count", 1);
					sdata.WriteProperty(100, "has_validity_mask", false);
					sdata.WriteList(103, "children", 2, [&](Serializer::List &list, idx_t i) {
						list.WriteObject([&](Serializer &child) {
							if (i == 0) {
								unshredded_vec.Serialize(child, false);
							} else {
								child.WriteProperty(100, "has_validity_mask", false);
								int32_t v = 42;
								child.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
							}
						});
					});
				});
			});
			DataChunk dict_rows;
			ChunkCodec::DecodeRows(dict_stream.GetData(), dict_stream.GetPosition(), {LogicalType::VARIANT()},
			                       dict_rows);
			REQUIRE(dict_rows.GetValue(0, 0).ToString() == "42");
		}
		// Parameterless STRUCT/LIST/ARRAY/DECIMAL or nested VARIANT in shredded_type must be rejected before DuckDB
		// constructs Vector(shredded_type).
		{
			auto encode_raw_shredded_type = [&](const LogicalType &bad_shredded_type) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
					obj.WriteProperty(91, "shredded_type", bad_shredded_type);
				});
			};
			const vector<LogicalType> bad_shredded_types = {
			    LogicalType(LogicalTypeId::STRUCT),
			    LogicalType(LogicalTypeId::STRUCT).WithAlias("fake_struct"),
			    LogicalType::STRUCT(
			        {{"unshredded", unshredded_type}, {"shredded", LogicalType(LogicalTypeId::STRUCT)}}),
			    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", LogicalType(LogicalTypeId::LIST)}}),
			    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", LogicalType(LogicalTypeId::ARRAY)}}),
			    LogicalType::STRUCT(
			        {{"unshredded", unshredded_type}, {"shredded", LogicalType(LogicalTypeId::DECIMAL)}}),
			    LogicalType::INTEGER,
			    LogicalType::STRUCT({{"only_one", unshredded_type}}),
			    LogicalType::STRUCT({{"wrong", LogicalType::INTEGER}, {"shredded", LogicalType::INTEGER}}),
			    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", LogicalType::VARIANT()}}),
			};
			for (const auto &bad_st : bad_shredded_types) {
				auto stream = encode_raw_shredded_type(bad_st);
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains("MALFORMED_ROWS"));
			}
			// Nested VARIANT containers (STRUCT, LIST, ARRAY, CONSTANT, DICTIONARY) also validate SHREDDED_VECTOR
			// types and container bounds.
			{
				const auto nested_struct =
				    LogicalType::STRUCT({{"k", LogicalType::INTEGER}, {"v", LogicalType::VARIANT()}});
				auto bad_in_struct = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteList(103, "children", 2, [&](Serializer::List &list, idx_t i) {
						list.WriteObject([&](Serializer &child) {
							if (i == 0) {
								child.WriteProperty(100, "has_validity_mask", false);
								int32_t k = 1;
								child.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&k), sizeof(k));
							} else {
								child.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
								child.WriteProperty(91, "shredded_type", LogicalType(LogicalTypeId::STRUCT));
							}
						});
					});
				});
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(bad_in_struct.GetData(), bad_in_struct.GetPosition(), {nested_struct}, rows),
				    Catch::Matchers::Contains("STRUCT wire type is missing child type info"));
			}
			{
				const auto list_variant = LogicalType::LIST(LogicalType::VARIANT());
				auto bad_shred_on_list = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
					obj.WriteProperty(91, "shredded_type", LogicalType::INTEGER);
				});
				DataChunk rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_shred_on_list.GetData(), bad_shred_on_list.GetPosition(),
				                                           {list_variant}, rows),
				                    Catch::Matchers::Contains("shredded vectors require VARIANT type"));

				auto bad_vtype_on_list = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
					obj.WriteProperty<int64_t>(91, "seq_start", 0);
					obj.WriteProperty<int64_t>(92, "seq_increment", 1);
				});
				DataChunk rows2;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_vtype_on_list.GetData(), bad_vtype_on_list.GetPosition(),
				                                           {list_variant}, rows2),
				                    Catch::Matchers::Contains("sequence vector requires a signed integer type"));

				auto bad_fsst_vtype = encode_single_column(
				    1, [&](Serializer &obj) { obj.WriteProperty(90, "vector_type", VectorType::FSST_VECTOR); });
				DataChunk rows_fsst;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_fsst_vtype.GetData(), bad_fsst_vtype.GetPosition(),
				                                           {LogicalType::VARCHAR}, rows_fsst),
				                    Catch::Matchers::Contains("unsupported vector type in wire chunk"));

				// Pre-read OOM amplification guards: truncated huge list_size / ARRAY*LIST / MAP / DICTIONARY /
				// validity masks reject with MALFORMED_ROWS while allocating < 64 KiB, and complete CONSTANT_VECTOR
				// child with 100M list_size decodes cleanly in O(1) memory.
				{
					struct LimitData : public PrivateAllocatorData {
						idx_t current = 0;
						idx_t peak = 0;
						idx_t limit = 1024 * 1024;
					};
					auto ldata = make_uniq<LimitData>();
					auto *lptr = ldata.get();
					Allocator bounded(
					    [](PrivateAllocatorData *priv, idx_t sz) -> data_ptr_t {
						    auto &d = *static_cast<LimitData *>(priv);
						    if (sz > d.limit || d.current > d.limit - sz) {
							    throw OutOfMemoryException("bounded test allocator exceeded 1 MiB");
						    }
						    d.current += sz;
						    d.peak = MaxValue(d.peak, d.current);
						    return Allocator::DefaultAllocate(priv, sz);
					    },
					    [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t sz) {
						    static_cast<LimitData *>(priv)->current -= sz;
						    Allocator::DefaultFree(priv, ptr, sz);
					    },
					    [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t old_sz, idx_t new_sz) -> data_ptr_t {
						    auto &d = *static_cast<LimitData *>(priv);
						    if (new_sz > d.limit || (d.current - old_sz) > d.limit - new_sz) {
							    throw OutOfMemoryException("bounded test allocator exceeded 1 MiB");
						    }
						    d.current = d.current - old_sz + new_sz;
						    d.peak = MaxValue(d.peak, d.current);
						    return Allocator::DefaultReallocate(priv, ptr, old_sz, new_sz);
					    },
					    std::move(ldata));

					auto trunc_list_variant = encode_single_column(0, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", 500000000ULL);
					});
					DataChunk oom_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(trunc_list_variant.GetData(),
					                                           trunc_list_variant.GetPosition(), {list_variant},
					                                           oom_rows, bounded),
					                    Catch::Matchers::Contains("MALFORMED_ROWS"));
					REQUIRE(lptr->peak < 65536);

					const auto list_big_array = LogicalType::LIST(LogicalType::ARRAY(LogicalType::BIGINT, 100000));
					auto trunc_list_array = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", 2000ULL);
						obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 1);
							});
						});
						obj.WriteObject(106, "child", [&](Serializer &arr) {
							arr.WriteProperty(100, "has_validity_mask", false);
							arr.WriteProperty<uint64_t>(103, "array_size", 100000ULL);
							arr.WriteObject(104, "child", [&](Serializer &leaf) {
								leaf.WriteProperty(100, "has_validity_mask", false);
							});
						});
					});
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(trunc_list_array.GetData(),
					                                           trunc_list_array.GetPosition(), {list_big_array},
					                                           oom_rows, bounded),
					                    Catch::Matchers::Contains("wire schema ARRAY allocation exceeds limit"));
					REQUIRE(lptr->peak < 65536);

					// Schema-valid LIST(ARRAY(BIGINT, 1000)) with truncated payload hits inner vector element bound.
					const auto list_valid_array = LogicalType::LIST(LogicalType::ARRAY(LogicalType::BIGINT, 1000));
					auto trunc_list_valid_array = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", 2000ULL);
						obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 1);
							});
						});
						obj.WriteObject(106, "child", [&](Serializer &arr) {
							arr.WriteProperty(100, "has_validity_mask", false);
							arr.WriteProperty<uint64_t>(103, "array_size", 1000ULL);
							arr.WriteObject(104, "child", [&](Serializer &leaf) {
								leaf.WriteProperty(100, "has_validity_mask", false);
							});
						});
					});
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(trunc_list_valid_array.GetData(), trunc_list_valid_array.GetPosition(),
					                           {list_valid_array}, oom_rows, bounded),
					    Catch::Matchers::Contains("vector element count exceeds remaining message bytes"));
					REQUIRE(lptr->peak < 65536);

					// Complete 4096-element LIST(VARIANT) with CONSTANT_VECTOR child decodes cleanly in O(1) RAM
					// within the list materialization budget.
					auto huge_const_list_variant = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", 4096ULL);
						obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 1);
							});
						});
						obj.WriteObject(106, "child", [&](Serializer &c) {
							c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							c.WriteProperty(100, "has_validity_mask", false);
							c.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
								flist.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", 0);
										f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
											el.WriteObject([&](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 0);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &kc) {
											kc.WriteProperty(100, "has_validity_mask", false);
											kc.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
											kc.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
											kc.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
										});
									} else if (fi == 1) {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", 0);
										f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
											el.WriteObject([&](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 0);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &cc) {
											cc.WriteProperty(100, "has_validity_mask", false);
											cc.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
												cl.WriteObject([&](Serializer &cf) {
													cf.WriteProperty(100, "has_validity_mask", false);
													cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
												});
											});
										});
									} else if (fi == 2) {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", 1);
										f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
											el.WriteObject([&](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 1);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &vc) {
											vc.WriteProperty(100, "has_validity_mask", false);
											vc.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
												cl.WriteObject([&](Serializer &cf) {
													cf.WriteProperty(100, "has_validity_mask", false);
													if (ci == 0) {
														const uint8_t tid =
														    static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE);
														cf.WriteProperty(102, "data", &tid, 1);
													} else {
														const uint32_t zero = 0;
														cf.WriteProperty(102, "data",
														                 reinterpret_cast<const_data_ptr_t>(&zero),
														                 sizeof(zero));
													}
												});
											});
										});
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
										const uint32_t zero = 0;
										f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&zero),
										                sizeof(zero));
										f.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
									}
								});
							});
						});
					});
					DataChunk const_lv_rows;
					ChunkCodec::DecodeRows(huge_const_list_variant.GetData(), huge_const_list_variant.GetPosition(),
					                       {list_variant}, const_lv_rows, bounded);
					const_lv_rows.Verify();
					REQUIRE(const_lv_rows.GetValue(0, 0).ToString() == "[true]");
					REQUIRE(lptr->peak < 65536);

					// Truncated DICTIONARY_VECTOR and truncated validity mask reject cleanly before allocation.
					auto trunc_dict = encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					});
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(trunc_dict.GetData(), trunc_dict.GetPosition(), {LogicalType::INTEGER},
					                           oom_rows, bounded),
					    Catch::Matchers::Contains("dictionary selection vector exceeds remaining message bytes"));

					auto trunc_validity = encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", true);
					});
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(trunc_validity.GetData(), trunc_validity.GetPosition(),
					                                           {LogicalType::INTEGER}, oom_rows, bounded),
					                    Catch::Matchers::Contains("validity mask exceeds remaining message bytes"));

					// Nested CONSTANT_VECTOR wrapping SHREDDED/DICTIONARY/SEQUENCE and CONSTANT_VECTOR STRUCT with
					// SHREDDED child reject with SerializationException before SetVectorType can throw
					// InternalException.
					for (const auto inner_vtype :
					     {VectorType::SHREDDED_VECTOR, VectorType::DICTIONARY_VECTOR, VectorType::SEQUENCE_VECTOR}) {
						auto bad_const_wrap = encode_single_column(1, [&](Serializer &obj) {
							obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							obj.WriteProperty(90, "vector_type", inner_vtype);
						});
						REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_const_wrap.GetData(),
						                                           bad_const_wrap.GetPosition(),
						                                           {LogicalType::VARIANT()}, oom_rows, bounded),
						                    Catch::Matchers::Contains("inside constant container"));
					}
					const auto struct_variant_type = LogicalType::STRUCT({{"v", LogicalType::VARIANT()}});
					auto bad_const_struct = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteList(103, "children", 1, [&](Serializer::List &flist, idx_t) {
							flist.WriteObject([&](Serializer &f) {
								f.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
							});
						});
					});
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(bad_const_struct.GetData(), bad_const_struct.GetPosition(),
					                           {struct_variant_type}, oom_rows, bounded),
					    Catch::Matchers::Contains("unexpected SHREDDED_VECTOR inside constant container"));

					// Unsupported GEOMETRY format enum rejects with SerializationException instead of
					// InternalException.
					auto bad_geom = encode_single_column(
					    1, [&](Serializer &obj) { obj.WriteProperty<uint8_t>(99, "geometry_format", 99); });
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_geom.GetData(), bad_geom.GetPosition(),
					                                           {LogicalType::GEOMETRY()}, oom_rows, bounded),
					                    Catch::Matchers::Contains("unsupported geometry format in vector"));

					// Legacy VARCHAR list serialization (without byte_data_length) decodes valid/NULL rows and rejects
					// mismatched entry counts.
					auto legacy_varchar = encode_single_column(2, [&](Serializer &obj) {
						write_validity(obj, {true, false});
						obj.WriteList(102, "data", 2, [&](Serializer::List &el, idx_t i) {
							el.WriteElement<string>(i == 0 ? "hello" : "ignored");
						});
					});
					DataChunk legacy_rows;
					ChunkCodec::DecodeRows(legacy_varchar.GetData(), legacy_varchar.GetPosition(),
					                       {LogicalType::VARCHAR}, legacy_rows, bounded);
					REQUIRE(legacy_rows.GetValue(0, 0).ToString() == "hello");
					REQUIRE(legacy_rows.GetValue(0, 1).IsNull());

					auto legacy_varchar_short = encode_single_column(2, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteList(102, "data", 1,
						              [&](Serializer::List &el, idx_t) { el.WriteElement<string>("a"); });
					});
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(legacy_varchar_short.GetData(),
					                                           legacy_varchar_short.GetPosition(),
					                                           {LogicalType::VARCHAR}, oom_rows, bounded),
					                    Catch::Matchers::Contains("string entry count mismatch in vector"));

					// Schema-valid LIST(ARRAY(TINYINT, 10000)) with list_size overflowing uint32_t array_size * count.
					const auto list_tiny_array = LogicalType::LIST(LogicalType::ARRAY(LogicalType::TINYINT, 10000));
					auto overflow_arr_list = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", 500000ULL);
						obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 1);
							});
						});
						obj.WriteObject(106, "child", [&](Serializer &arr) {
							arr.WriteProperty(100, "has_validity_mask", false);
							arr.WriteProperty<uint64_t>(103, "array_size", 10000ULL);
						});
					});
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(overflow_arr_list.GetData(),
					                                           overflow_arr_list.GetPosition(), {list_tiny_array},
					                                           oom_rows, bounded),
					                    Catch::Matchers::Contains("array child count exceeds maximum supported size"));
				}

				// Malformed LIST(VARIANT) entries/counts and ARRAY(VARIANT, 1) mismatch.
				auto bad_list_oob = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", 1);
					obj.WriteList(105, "entries", 1, [&](Serializer::List &list, idx_t) {
						list.WriteObject([&](Serializer &entry) {
							entry.WriteProperty<uint64_t>(100, "offset", 1);
							entry.WriteProperty<uint64_t>(101, "length", 1);
						});
					});
				});
				DataChunk rows3;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(bad_list_oob.GetData(), bad_list_oob.GetPosition(), {list_variant}, rows3),
				    Catch::Matchers::Contains("list entry out of range of child vector"));

				auto bad_list_too_many = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", 0);
					obj.WriteList(105, "entries", 2, [&](Serializer::List &list, idx_t) {
						list.WriteObject([&](Serializer &entry) {
							entry.WriteProperty<uint64_t>(100, "offset", 0);
							entry.WriteProperty<uint64_t>(101, "length", 0);
						});
					});
				});
				DataChunk rows4;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_list_too_many.GetData(), bad_list_too_many.GetPosition(),
				                                           {list_variant}, rows4),
				                    Catch::Matchers::Contains("too many list entries in vector"));

				auto bad_list_too_few = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", 0);
					obj.WriteList(105, "entries", 0, [&](Serializer::List &, idx_t) {});
				});
				DataChunk rows5;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_list_too_few.GetData(), bad_list_too_few.GetPosition(),
				                                           {list_variant}, rows5),
				                    Catch::Matchers::Contains("list entry count mismatch in vector"));

				const auto array_variant = LogicalType::ARRAY(LogicalType::VARIANT(), 1);
				auto bad_array_size = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(103, "array_size", 2);
				});
				DataChunk rows6;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_array_size.GetData(), bad_array_size.GetPosition(),
				                                           {array_variant}, rows6),
				                    Catch::Matchers::Contains("array size does not match vector type"));

				const auto one_var_struct = LogicalType::STRUCT({{"v", LogicalType::VARIANT()}});
				Vector null_var(LogicalType::VARIANT(), 1);
				FlatVector::SetNull(null_var, 0, true);
				FlatVector::SetSize(null_var, 1);
				auto bad_struct_many = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteList(103, "children", 2, [&](Serializer::List &list, idx_t i) {
						list.WriteObject([&](Serializer &child) {
							if (i == 0) {
								null_var.Serialize(child, false);
							}
						});
					});
				});
				DataChunk rows7;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_struct_many.GetData(), bad_struct_many.GetPosition(),
				                                           {one_var_struct}, rows7),
				                    Catch::Matchers::Contains("too many struct children in vector"));

				auto bad_struct_few = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteList(103, "children", 0, [&](Serializer::List &, idx_t) {});
				});
				DataChunk rows8;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_struct_few.GetData(), bad_struct_few.GetPosition(),
				                                           {LogicalType::VARIANT()}, rows8),
				                    Catch::Matchers::Contains("struct child count mismatch in vector"));

				// Invalid dictionary sizes and selection indices on VARIANT containers.
				auto bad_dict_size = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					const sel_t sel[1] = {0};
					obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
					obj.WriteProperty<idx_t>(92, "dict_count", 2);
				});
				DataChunk rows9;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_dict_size.GetData(), bad_dict_size.GetPosition(),
				                                           {LogicalType::VARIANT()}, rows9),
				                    Catch::Matchers::Contains("dictionary size exceeds vector size"));

				auto bad_dict_sel = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					const sel_t sel[1] = {1};
					obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
					obj.WriteProperty<idx_t>(92, "dict_count", 1);
				});
				DataChunk rows10;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_dict_sel.GetData(), bad_dict_sel.GetPosition(),
				                                           {LogicalType::VARIANT()}, rows10),
				                    Catch::Matchers::Contains("dictionary selection index out of range"));
			}
			// Valid round-trip through ChunkCodec::Encode/DecodeRows for LIST(VARIANT), ARRAY(VARIANT, 1),
			// STRUCT(VARIANT), CONSTANT/DICTIONARY VARIANT, and diverse VARIANT payloads.
			{
				DuckDB db(nullptr);
				Connection conn(db);
				auto res = Run(conn, "SELECT [1::VARIANT, 'abc'::VARIANT], "
				                     "array_value({'a': 1, 'b': [2, NULL]}::VARIANT), "
				                     "{'x': 1, 'v': 12.34::DECIMAL(10, 2)::VARIANT}, "
				                     "NULL::VARIANT[], "
				                     "1::VARIANT AS const_v");
				auto chunk = res->Fetch();
				REQUIRE(chunk);
				auto &alloc = Allocator::DefaultAllocator();
				auto msgs = ChunkCodec::Encode(0, *chunk, true, alloc);
				REQUIRE(msgs.size() == 1);
				DataChunk decoded;
				ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), chunk->GetTypes(), decoded, alloc);
				REQUIRE(decoded.size() == chunk->size());
				for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
					REQUIRE(decoded.GetValue(c, 0).ToString() == chunk->GetValue(c, 0).ToString());
				}
			}
			// Dictionary-encoded LIST(VARIANT) with valid shredded element decodes cleanly.
			{
				const auto list_variant = LogicalType::LIST(LogicalType::VARIANT());
				auto good_dict_list = encode_single_column(2, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					const sel_t sel[2] = {0, 0};
					obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
					obj.WriteProperty<idx_t>(92, "dict_count", 1);
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", 1);
					obj.WriteList(105, "entries", 1, [&](Serializer::List &list, idx_t) {
						list.WriteObject([&](Serializer &entry) {
							entry.WriteProperty<uint64_t>(100, "offset", 0);
							entry.WriteProperty<uint64_t>(101, "length", 1);
						});
					});
					obj.WriteObject(106, "child", [&](Serializer &child) {
						const auto st =
						    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", LogicalType::INTEGER}});
						Vector uv(unshredded_type, 1);
						FlatVector::SetNull(uv, 0, true);
						FlatVector::SetSize(uv, 1);
						child.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						child.WriteProperty(91, "shredded_type", st);
						child.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
							sdata.WriteProperty(100, "has_validity_mask", false);
							sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
								flist.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										uv.Serialize(f, false);
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										int32_t v = 9;
										f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
									}
								});
							});
						});
					});
				});
				DataChunk rows;
				ChunkCodec::DecodeRows(good_dict_list.GetData(), good_dict_list.GetPosition(), {list_variant}, rows);
				REQUIRE(rows.size() == 2);
				REQUIRE(rows.GetValue(0, 0).ToString() == "[9]");
				REQUIRE(rows.GetValue(0, 1).ToString() == "[9]");
			}
		}

		// SHREDDED_VECTOR overlay validation: out-of-range untyped_value_index, NULL unshredded with non-zero overlay,
		// OBJECT overlay referencing non-OBJECT, cyclic unshredded, and valid scalar/OBJECT/LIST overlays.
		{
			auto make_unshredded_row = [&](const vector<Value> &keys, const vector<Value> &children,
			                               const vector<Value> &values, const string &blob) {
				child_list_t<Value> row_fields;
				row_fields.emplace_back("keys", Value::LIST(LogicalType::VARCHAR, keys));
				row_fields.emplace_back("children",
				                        Value::LIST(LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER},
				                                                         {"values_index", LogicalType::UINTEGER}}),
				                                    children));
				row_fields.emplace_back("values",
				                        Value::LIST(LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT},
				                                                         {"byte_offset", LogicalType::UINTEGER}}),
				                                    values));
				row_fields.emplace_back("data", Value::BLOB(const_data_ptr_cast(blob.data()), blob.size()));
				return Value::STRUCT(std::move(row_fields));
			};
			auto make_child_val = [](Value keys_idx, Value vals_idx) {
				return Value::STRUCT({{"keys_index", std::move(keys_idx)}, {"values_index", std::move(vals_idx)}});
			};
			auto make_value_meta = [](uint8_t type_id, uint32_t byte_offset) {
				return Value::STRUCT(
				    {{"type_id", Value::UTINYINT(type_id)}, {"byte_offset", Value::UINTEGER(byte_offset)}});
			};
			auto encode_shredded_pair = [&](const Value &unshredded_val, const LogicalType &inner_type,
			                                const Value &shredded_val) {
				const auto shredded_type =
				    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", inner_type}});
				Vector uv(unshredded_type, 1);
				uv.SetValue(0, unshredded_val);
				FlatVector::SetSize(uv, 1);
				Vector sv(inner_type, 1);
				sv.SetValue(0, shredded_val);
				FlatVector::SetSize(sv, 1);
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
					obj.WriteProperty(91, "shredded_type", shredded_type);
					obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
						sdata.WriteProperty(100, "has_validity_mask", false);
						sdata.WriteList(103, "children", 2, [&](Serializer::List &list, idx_t i) {
							list.WriteObject([&](Serializer &child) {
								if (i == 0) {
									uv.Serialize(child, false);
								} else {
									sv.Serialize(child, false);
								}
							});
						});
					});
				});
			};

			const auto wrapped_int = LogicalType::STRUCT(
			    {{"typed_value", LogicalType::INTEGER}, {"untyped_value_index", LogicalType::UINTEGER}});
			// Out-of-range untyped_value_index (100000) with empty unshredded values.
			{
				auto uval = make_unshredded_row({}, {}, {}, "");
				auto sval = Value::STRUCT(
				    {{"typed_value", Value(LogicalType::INTEGER)}, {"untyped_value_index", Value::UINTEGER(100000)}});
				auto stream = encode_shredded_pair(uval, wrapped_int, sval);
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains("shredded variant untyped_value_index out of range"));
			}
			// NULL unshredded with non-zero untyped_value_index.
			{
				auto sval = Value::STRUCT(
				    {{"typed_value", Value(LogicalType::INTEGER)}, {"untyped_value_index", Value::UINTEGER(1)}});
				auto stream = encode_shredded_pair(Value(unshredded_type), wrapped_int, sval);
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains("shredded variant untyped_value_index out of range"));
			}
			// OBJECT typed_value with overlay referencing non-OBJECT (INT64) entry.
			{
				const auto wrapped_obj =
				    LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})},
				                         {"untyped_value_index", LogicalType::UINTEGER}});
				string int64_blob(8, '\x00');
				auto uval = make_unshredded_row(
				    {}, {}, {make_value_meta(static_cast<uint8_t>(VariantLogicalType::INT64), 0)}, int64_blob);
				auto sval = Value::STRUCT({{"typed_value", Value::STRUCT({{"a", Value::INTEGER(5)}})},
				                           {"untyped_value_index", Value::UINTEGER(1)}});
				auto stream = encode_shredded_pair(uval, wrapped_obj, sval);
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains("shredded variant object overlay must reference OBJECT"));
			}
			// Valid OBJECT overlay referencing an OBJECT entry in unshredded, plus nested LIST overlay, plus overlay=0
			// (missing) and valid typed_value ignoring overlay.
			{
				const auto wrapped_obj =
				    LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})},
				                         {"untyped_value_index", LogicalType::UINTEGER}});
				// OBJECT of length 0: varint 0 in blob.
				auto uval = make_unshredded_row(
				    {}, {}, {make_value_meta(static_cast<uint8_t>(VariantLogicalType::OBJECT), 0)}, string(1, '\x00'));
				auto sval = Value::STRUCT({{"typed_value", Value::STRUCT({{"a", Value::INTEGER(5)}})},
				                           {"untyped_value_index", Value::UINTEGER(1)}});
				auto stream = encode_shredded_pair(uval, wrapped_obj, sval);
				DataChunk rows;
				ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows);
				REQUIRE(rows.GetValue(0, 0).ToString() == "{'a': 5}");

				// Valid scalar typed_value (non-OBJECT) and overlay == 0 (missing) and NULL overlay.
				for (const auto &sv : {
				         Value::STRUCT(
				             {{"typed_value", Value::INTEGER(7)}, {"untyped_value_index", Value::UINTEGER(99)}}),
				         Value::STRUCT({{"typed_value", Value(LogicalType::INTEGER)},
				                        {"untyped_value_index", Value::UINTEGER(0)}}),
				         Value::STRUCT({{"typed_value", Value(LogicalType::INTEGER)},
				                        {"untyped_value_index", Value(LogicalType::UINTEGER)}}),
				     }) {
					auto ok_stream = encode_shredded_pair(Value(unshredded_type), wrapped_int, sv);
					DataChunk ok_rows;
					ChunkCodec::DecodeRows(ok_stream.GetData(), ok_stream.GetPosition(), {LogicalType::VARIANT()},
					                       ok_rows);
					REQUIRE_NOTHROW(ok_rows.GetValue(0, 0).ToString());
				}

				// Nested LIST with wrapped overlay element: invalid overlay rejected, valid overlay accepted.
				const auto wrapped_list_overlay =
				    LogicalType::STRUCT({{"typed_value", LogicalType::LIST(wrapped_int)}});
				auto bad_list_sv = Value::STRUCT(
				    {{"typed_value", Value::LIST(wrapped_int, {Value::STRUCT({
				                                                  {"typed_value", Value(LogicalType::INTEGER)},
				                                                  {"untyped_value_index", Value::UINTEGER(5)},
				                                              })})}});
				auto bad_list_stream = encode_shredded_pair(uval, wrapped_list_overlay, bad_list_sv);
				DataChunk bad_list_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_list_stream.GetData(), bad_list_stream.GetPosition(),
				                                           {LogicalType::VARIANT()}, bad_list_rows),
				                    Catch::Matchers::Contains("shredded variant untyped_value_index out of range"));

				auto good_list_sv = Value::STRUCT(
				    {{"typed_value", Value::LIST(wrapped_int, {Value::STRUCT({
				                                                  {"typed_value", Value(LogicalType::INTEGER)},
				                                                  {"untyped_value_index", Value::UINTEGER(1)},
				                                              })})}});
				auto good_list_stream = encode_shredded_pair(uval, wrapped_list_overlay, good_list_sv);
				DataChunk good_list_rows;
				ChunkCodec::DecodeRows(good_list_stream.GetData(), good_list_stream.GetPosition(),
				                       {LogicalType::VARIANT()}, good_list_rows);
				REQUIRE_NOTHROW(good_list_rows.GetValue(0, 0).ToString());

				// Nested OBJECT wrapper containing a wrapped overlay field.
				const auto nested_obj =
				    LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({{"inner", wrapped_int}})}});
				auto nested_sv = Value::STRUCT(
				    {{"typed_value", Value::STRUCT({{"inner", Value::STRUCT({
				                                                  {"typed_value", Value(LogicalType::INTEGER)},
				                                                  {"untyped_value_index", Value::UINTEGER(1)},
				                                              })}})}});
				auto nested_stream = encode_shredded_pair(uval, nested_obj, nested_sv);
				DataChunk nested_rows;
				ChunkCodec::DecodeRows(nested_stream.GetData(), nested_stream.GetPosition(), {LogicalType::VARIANT()},
				                       nested_rows);
				REQUIRE_NOTHROW(nested_rows.GetValue(0, 0).ToString());

				// Cyclic unshredded table inside SHREDDED_VECTOR must be rejected.
				auto cyc_uval = make_unshredded_row(
				    {}, {make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(0))},
				    {make_value_meta(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}, string("\x01\x00", 2));
				auto cyc_sv = Value::STRUCT(
				    {{"typed_value", Value(LogicalType::INTEGER)}, {"untyped_value_index", Value::UINTEGER(1)}});
				auto cyc_stream = encode_shredded_pair(cyc_uval, wrapped_int, cyc_sv);
				DataChunk cyc_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(cyc_stream.GetData(), cyc_stream.GetPosition(),
				                                           {LogicalType::VARIANT()}, cyc_rows),
				                    Catch::Matchers::Contains("VARIANT value graph is cyclic or too deep"));

				// Shared DAG in SHREDDED_VECTOR unshredded pool (exponential 2^D blowup if accepted) must be rejected.
				{
					auto append_varint = [](string &out, uint32_t v) {
						while (v >= 0x80U) {
							out.push_back(static_cast<char>((v & 0x7FU) | 0x80U));
							v >>= 7;
						}
						out.push_back(static_cast<char>(v));
					};
					vector<Value> dag_children;
					vector<Value> dag_values;
					string dag_blob;
					constexpr uint32_t DAG_DEPTH = 30;
					for (uint32_t i = 0; i < DAG_DEPTH; i++) {
						const auto off = NumericCast<uint32_t>(dag_blob.size());
						append_varint(dag_blob, 2);
						append_varint(dag_blob, i * 2);
						dag_children.push_back(make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(i + 1)));
						dag_children.push_back(make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(i + 1)));
						dag_values.push_back(make_value_meta(static_cast<uint8_t>(VariantLogicalType::ARRAY), off));
					}
					dag_values.push_back(make_value_meta(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0));
					auto dag_uval = make_unshredded_row({}, dag_children, dag_values, dag_blob);
					auto dag_stream = encode_shredded_pair(dag_uval, wrapped_int, cyc_sv);
					DataChunk dag_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(dag_stream.GetData(), dag_stream.GetPosition(),
					                                           {LogicalType::VARIANT()}, dag_rows),
					                    Catch::Matchers::Contains("VARIANT value graph is not a tree"));
				}

				// Bottom-up deep chain in SHREDDED_VECTOR unshredded pool (exceeding MAX_WIRE_VARIANT_DEPTH) must be
				// rejected instead of bypassing depth tracking.
				{
					auto append_varint = [](string &out, uint32_t v) {
						while (v >= 0x80U) {
							out.push_back(static_cast<char>((v & 0x7FU) | 0x80U));
							v >>= 7;
						}
						out.push_back(static_cast<char>(v));
					};
					vector<Value> chain_children;
					vector<Value> chain_values;
					string chain_blob;
					constexpr uint32_t CHAIN_LEN = MAX_WIRE_VARIANT_DEPTH + 10;
					chain_values.push_back(make_value_meta(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0));
					for (uint32_t i = 1; i < CHAIN_LEN; i++) {
						const auto off = NumericCast<uint32_t>(chain_blob.size());
						append_varint(chain_blob, 1);
						append_varint(chain_blob, i - 1);
						chain_children.push_back(make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(i - 1)));
						chain_values.push_back(make_value_meta(static_cast<uint8_t>(VariantLogicalType::ARRAY), off));
					}
					auto chain_uval = make_unshredded_row({}, chain_children, chain_values, chain_blob);
					auto chain_sv = Value::STRUCT({{"typed_value", Value(LogicalType::INTEGER)},
					                               {"untyped_value_index", Value::UINTEGER(CHAIN_LEN)}});
					auto chain_stream = encode_shredded_pair(chain_uval, wrapped_int, chain_sv);
					DataChunk chain_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(chain_stream.GetData(), chain_stream.GetPosition(),
					                                           {LogicalType::VARIANT()}, chain_rows),
					                    Catch::Matchers::Contains("VARIANT value graph is cyclic or too deep"));
				}

				// Quadratic children-overlap bomb in plain VARIANT must be rejected in linear time, and constant-list
				// shredded VARIANT / unshredded payloads must decode in bounded memory and time without amplification.
				{
					auto append_varint = [](string &out, uint32_t v) {
						while (v >= 0x80U) {
							out.push_back(static_cast<char>((v & 0x7FU) | 0x80U));
							v >>= 7;
						}
						out.push_back(static_cast<char>(v));
					};
					constexpr uint64_t N = 50000;
					string blob;
					append_varint(blob, NumericCast<uint32_t>(N));
					append_varint(blob, 0);
					auto quad_bomb = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
							flist.WriteObject([&](Serializer &f) {
								if (fi == 0) {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<uint64_t>(104, "list_size", 0);
									f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
										el.WriteObject([&](Serializer &e) {
											e.WriteProperty<uint64_t>(100, "offset", 0);
											e.WriteProperty<uint64_t>(101, "length", 0);
										});
									});
									f.WriteObject(106, "child", [&](Serializer &c) {
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
										c.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
										c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
									});
								} else if (fi == 1) {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<uint64_t>(104, "list_size", N);
									f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
										el.WriteObject([&](Serializer &e) {
											e.WriteProperty<uint64_t>(100, "offset", 0);
											e.WriteProperty<uint64_t>(101, "length", N);
										});
									});
									f.WriteObject(106, "child", [&](Serializer &c) {
										c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
											cl.WriteObject([&](Serializer &cf) {
												if (ci == 0) {
													write_validity(cf, {false});
												} else {
													cf.WriteProperty(100, "has_validity_mask", false);
												}
												uint32_t zero = 0;
												cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&zero),
												                 sizeof(zero));
											});
										});
									});
								} else if (fi == 2) {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<uint64_t>(104, "list_size", N);
									f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
										el.WriteObject([&](Serializer &e) {
											e.WriteProperty<uint64_t>(100, "offset", 0);
											e.WriteProperty<uint64_t>(101, "length", N);
										});
									});
									f.WriteObject(106, "child", [&](Serializer &c) {
										c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
											cl.WriteObject([&](Serializer &cf) {
												cf.WriteProperty(100, "has_validity_mask", false);
												if (ci == 0) {
													const uint8_t tid = static_cast<uint8_t>(VariantLogicalType::ARRAY);
													cf.WriteProperty(102, "data", &tid, 1);
												} else {
													uint32_t zero = 0;
													cf.WriteProperty(102, "data",
													                 reinterpret_cast<const_data_ptr_t>(&zero),
													                 sizeof(zero));
												}
											});
										});
									});
								} else {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(blob.size()));
									const uint32_t blen = NumericCast<uint32_t>(blob.size());
									f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&blen),
									                sizeof(blen));
									f.WriteProperty(109, "byte_data", const_data_ptr_cast(blob.data()), blob.size());
								}
							});
						});
					});
					DataChunk quad_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(quad_bomb.GetData(), quad_bomb.GetPosition(),
					                                           {LogicalType::VARIANT()}, quad_rows),
					                    Catch::Matchers::Contains("VARIANT value graph is not a tree"));
				}

				// Shredded unshredded pool with CONSTANT_VECTOR values (50k ARRAY entries) must reject in O(1) as
				// overlapping children ranges without looping over all 50k entries.
				{
					constexpr uint64_t N = 50000;
					const string blob("\x01\x00", 2);
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", wrapped_int}});
					auto shredded_quad = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						obj.WriteProperty(91, "shredded_type", shredded_type);
						obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
							sdata.WriteProperty(100, "has_validity_mask", false);
							sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
								flist.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteList(103, "children", 4, [&](Serializer::List &ul, idx_t ui) {
											ul.WriteObject([&](Serializer &uf) {
												if (ui == 0) {
													uf.WriteProperty(100, "has_validity_mask", false);
													uf.WriteProperty<uint64_t>(104, "list_size", 0);
													uf.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
														el.WriteObject([&](Serializer &e) {
															e.WriteProperty<uint64_t>(100, "offset", 0);
															e.WriteProperty<uint64_t>(101, "length", 0);
														});
													});
													uf.WriteObject(106, "child", [&](Serializer &c) {
														c.WriteProperty(100, "has_validity_mask", false);
														c.WriteProperty<optional_idx>(107, "byte_data_length",
														                              optional_idx(0));
														c.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
														c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
													});
												} else if (ui == 1) {
													uf.WriteProperty(100, "has_validity_mask", false);
													uf.WriteProperty<uint64_t>(104, "list_size", N);
													uf.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
														el.WriteObject([&](Serializer &e) {
															e.WriteProperty<uint64_t>(100, "offset", 0);
															e.WriteProperty<uint64_t>(101, "length", N);
														});
													});
													uf.WriteObject(106, "child", [&](Serializer &c) {
														c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
														c.WriteProperty(100, "has_validity_mask", false);
														c.WriteList(
														    103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
															    cl.WriteObject([&](Serializer &cf) {
																    if (ci == 0) {
																	    write_validity(cf, {false});
																    } else {
																	    cf.WriteProperty(100, "has_validity_mask",
																	                     false);
																    }
																    uint32_t zero = 0;
																    cf.WriteProperty(
																        102, "data",
																        reinterpret_cast<const_data_ptr_t>(&zero),
																        sizeof(zero));
															    });
														    });
													});
												} else if (ui == 2) {
													uf.WriteProperty(100, "has_validity_mask", false);
													uf.WriteProperty<uint64_t>(104, "list_size", N);
													uf.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
														el.WriteObject([&](Serializer &e) {
															e.WriteProperty<uint64_t>(100, "offset", 0);
															e.WriteProperty<uint64_t>(101, "length", N);
														});
													});
													uf.WriteObject(106, "child", [&](Serializer &c) {
														c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
														c.WriteProperty(100, "has_validity_mask", false);
														c.WriteList(
														    103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
															    cl.WriteObject([&](Serializer &cf) {
																    cf.WriteProperty(100, "has_validity_mask", false);
																    if (ci == 0) {
																	    const uint8_t tid = static_cast<uint8_t>(
																	        VariantLogicalType::ARRAY);
																	    cf.WriteProperty(102, "data", &tid, 1);
																    } else {
																	    uint32_t zero = 0;
																	    cf.WriteProperty(
																	        102, "data",
																	        reinterpret_cast<const_data_ptr_t>(&zero),
																	        sizeof(zero));
																    }
															    });
														    });
													});
												} else {
													uf.WriteProperty(100, "has_validity_mask", false);
													uf.WriteProperty<optional_idx>(107, "byte_data_length",
													                               optional_idx(blob.size()));
													const uint32_t blen = NumericCast<uint32_t>(blob.size());
													uf.WriteProperty(108, "length_data",
													                 reinterpret_cast<const_data_ptr_t>(&blen),
													                 sizeof(blen));
													uf.WriteProperty(109, "byte_data", const_data_ptr_cast(blob.data()),
													                 blob.size());
												}
											});
										});
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
											cl.WriteObject([&](Serializer &cf) {
												cf.WriteProperty(100, "has_validity_mask", false);
												uint32_t val = ci == 0 ? 1U : 0U;
												cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&val),
												                 sizeof(val));
											});
										});
									}
								});
							});
						});
					});
					DataChunk sq_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(shredded_quad.GetData(), shredded_quad.GetPosition(),
					                                           {LogicalType::VARIANT()}, sq_rows),
					                    Catch::Matchers::Contains("VARIANT nested children range overlaps"));
				}

				// Shredded OBJECT field names must be valid UTF-8 and unique before VariantObjectIterator copies them.
				{
					const auto bad_obj_type = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::STRUCT({{Identifier(string("\xff\xfe", 2)), wrapped_int}})},
					     {"untyped_value_index", LogicalType::UINTEGER}});
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", bad_obj_type}});
					auto bad_field_stream = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						obj.WriteProperty(91, "shredded_type", shredded_type);
					});
					DataChunk bf_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_field_stream.GetData(),
					                                           bad_field_stream.GetPosition(), {LogicalType::VARIANT()},
					                                           bf_rows),
					                    Catch::Matchers::Contains("wire STRUCT field name is not valid UTF-8"));

					const auto dup_obj_type = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::STRUCT({{"a", wrapped_int}, {"a", wrapped_int}})},
					     {"untyped_value_index", LogicalType::UINTEGER}});
					const auto dup_shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", dup_obj_type}});
					auto dup_field_stream = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						obj.WriteProperty(91, "shredded_type", dup_shredded_type);
					});
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(dup_field_stream.GetData(), dup_field_stream.GetPosition(),
					                           {LogicalType::VARIANT()}, bf_rows),
					    Catch::Matchers::Contains("shredded variant object contains duplicate field name"));

					// Shredded OBJECT overlay referencing an unshredded OBJECT that duplicates a shredded field ("a")
					// must be rejected so unshredding cannot emit duplicate OBJECT keys.
					const auto valid_obj_type =
					    LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({{"a", wrapped_int}})},
					                         {"untyped_value_index", LogicalType::UINTEGER}});
					auto dup_ov_uval =
					    make_unshredded_row({"a"}, {make_child_val(Value::UINTEGER(0), Value::UINTEGER(1))},
					                        {make_value_meta(static_cast<uint8_t>(VariantLogicalType::OBJECT), 0),
					                         make_value_meta(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 2)},
					                        string("\x01\x00", 2));
					auto dup_ov_sval = Value::STRUCT(
					    {{"typed_value",
					      Value::STRUCT({{"a", Value::STRUCT({{"typed_value", Value::INTEGER(1)},
					                                          {"untyped_value_index", Value::UINTEGER(0)}})}})},
					     {"untyped_value_index", Value::UINTEGER(1)}});
					auto dup_ov_stream = encode_shredded_pair(dup_ov_uval, valid_obj_type, dup_ov_sval);
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(dup_ov_stream.GetData(), dup_ov_stream.GetPosition(),
					                           {LogicalType::VARIANT()}, bf_rows),
					    Catch::Matchers::Contains("shredded variant object overlay duplicates shredded field"));

					// Root SHREDDED_VECTOR overlay pointing to VARIANT_NULL must be rejected (root NULLs use SQL NULL),
					// while a nested ARRAY element overlay pointing to VARIANT_NULL remains valid.
					auto root_vnull_uval = make_unshredded_row(
					    {}, {}, {make_value_meta(static_cast<uint8_t>(VariantLogicalType::VARIANT_NULL), 0)}, "");
					auto root_vnull_sval = Value::STRUCT(
					    {{"typed_value", Value(LogicalType::INTEGER)}, {"untyped_value_index", Value::UINTEGER(1)}});
					auto root_vnull_stream = encode_shredded_pair(root_vnull_uval, wrapped_int, root_vnull_sval);
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(root_vnull_stream.GetData(), root_vnull_stream.GetPosition(),
					                           {LogicalType::VARIANT()}, bf_rows),
					    Catch::Matchers::Contains("shredded variant root overlay cannot reference VARIANT_NULL"));

					const auto list_wrapped_int = LogicalType::LIST(wrapped_int);
					auto nested_vnull_sval =
					    Value::LIST(wrapped_int, {Value::STRUCT({{"typed_value", Value(LogicalType::INTEGER)},
					                                             {"untyped_value_index", Value::UINTEGER(1)}})});
					auto nested_vnull_stream =
					    encode_shredded_pair(root_vnull_uval, list_wrapped_int, nested_vnull_sval);
					DataChunk nested_vnull_rows;
					ChunkCodec::DecodeRows(nested_vnull_stream.GetData(), nested_vnull_stream.GetPosition(),
					                       {LogicalType::VARIANT()}, nested_vnull_rows);
					nested_vnull_rows.Flatten();
					nested_vnull_rows.Verify();
					REQUIRE(nested_vnull_rows.GetValue(0, 0).ToString() == "[NULL]");
				}

				// Shredded unshredded pool with a NULL key entry must be rejected cleanly.
				{
					auto null_key_uval = make_unshredded_row(
					    {Value(LogicalType::VARCHAR)}, {},
					    {make_value_meta(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}, "");
					auto null_key_stream = encode_shredded_pair(null_key_uval, wrapped_int, cyc_sv);
					DataChunk nk_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(null_key_stream.GetData(), null_key_stream.GetPosition(),
					                                           {LogicalType::VARIANT()}, nk_rows),
					                    Catch::Matchers::Contains("VARIANT key cannot be NULL"));
				}

				// Valid non-overlapping shredded LIST with >1,000,000 elements scales its validation budget with wire
				// size and decodes cleanly without hitting a fixed element cap.
				{
					constexpr uint64_t LARGE_N = 1000001;
					const auto large_list_type = LogicalType::LIST(wrapped_int);
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", large_list_type}});
					Vector uv(unshredded_type, 1);
					FlatVector::SetNull(uv, 0, true);
					FlatVector::SetSize(uv, 1);
					vector<uint32_t> typed_vals(LARGE_N, 7U);
					vector<uint32_t> untyped_vals(LARGE_N, 0U);
					auto large_stream = encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						obj.WriteProperty(91, "shredded_type", shredded_type);
						obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
							sdata.WriteProperty(100, "has_validity_mask", false);
							sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
								flist.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										uv.Serialize(f, false);
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", LARGE_N);
										f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
											el.WriteObject([&](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", LARGE_N);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &leaf) {
											leaf.WriteProperty(100, "has_validity_mask", false);
											leaf.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
												cl.WriteObject([&](Serializer &cf) {
													cf.WriteProperty(100, "has_validity_mask", false);
													const auto &vals = ci == 0 ? typed_vals : untyped_vals;
													cf.WriteProperty(102, "data",
													                 reinterpret_cast<const_data_ptr_t>(vals.data()),
													                 vals.size() * sizeof(uint32_t));
												});
											});
										});
									}
								});
							});
						});
					});
					DataChunk large_rows;
					ChunkCodec::DecodeRows(large_stream.GetData(), large_stream.GetPosition(), {LogicalType::VARIANT()},
					                       large_rows);
					REQUIRE(large_rows.size() == 1);
				}

				// Constant-vector LIST overlay and unshredded values: oversized 2048 x (200k + 100k) multi-GB
				// materialization bomb must be rejected in O(1), while a bounded 2048 x 128 constant shredded payload
				// validates in O(1) and decodes cleanly.
				{
					const auto const_list_type = LogicalType::LIST(wrapped_int);
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", const_list_type}});
					const auto make_const_shredded = [&](uint64_t unshredded_n, uint64_t shredded_n) {
						return encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
							obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
							obj.WriteProperty(91, "shredded_type", shredded_type);
							obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
								sdata.WriteProperty(100, "has_validity_mask", false);
								sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
									flist.WriteObject([&](Serializer &f) {
										if (fi == 0) {
											// FLAT_VECTOR unshredded with 2048 rows sharing CONSTANT_VECTOR values.
											f.WriteProperty(100, "has_validity_mask", false);
											f.WriteList(103, "children", 4, [&](Serializer::List &ul, idx_t ui) {
												ul.WriteObject([&](Serializer &uf) {
													uf.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
													if (ui < 3) {
														const uint64_t lsize = (ui == 2) ? unshredded_n : 0ULL;
														uf.WriteProperty(100, "has_validity_mask", false);
														uf.WriteProperty<uint64_t>(104, "list_size", lsize);
														uf.WriteList(
														    105, "entries", 1, [&](Serializer::List &el, idx_t) {
															    el.WriteObject([&](Serializer &e) {
																    e.WriteProperty<uint64_t>(100, "offset", 0);
																    e.WriteProperty<uint64_t>(101, "length", lsize);
															    });
														    });
														uf.WriteObject(106, "child", [&](Serializer &c) {
															if (ui == 0) {
																c.WriteProperty(100, "has_validity_mask", false);
																c.WriteProperty<optional_idx>(107, "byte_data_length",
																                              optional_idx(0));
																c.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES,
																                0);
																c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
															} else if (ui == 1) {
																c.WriteProperty(100, "has_validity_mask", false);
																c.WriteList(
																    103, "children", 2,
																    [&](Serializer::List &cl, idx_t) {
																	    cl.WriteObject([&](Serializer &cf) {
																		    cf.WriteProperty(100, "has_validity_mask",
																		                     false);
																		    cf.WriteProperty(102, "data",
																		                     &EMPTY_WIRE_BYTES, 0);
																	    });
																    });
															} else {
																c.WriteProperty(90, "vector_type",
																                VectorType::CONSTANT_VECTOR);
																c.WriteProperty(100, "has_validity_mask", false);
																c.WriteList(
																    103, "children", 2,
																    [&](Serializer::List &cl, idx_t ci) {
																	    cl.WriteObject([&](Serializer &cf) {
																		    cf.WriteProperty(100, "has_validity_mask",
																		                     false);
																		    if (ci == 0) {
																			    const uint8_t tid =
																			        static_cast<uint8_t>(
																			            VariantLogicalType::BOOL_TRUE);
																			    cf.WriteProperty(102, "data", &tid, 1);
																		    } else {
																			    uint32_t zero = 0;
																			    cf.WriteProperty(
																			        102, "data",
																			        reinterpret_cast<const_data_ptr_t>(
																			            &zero),
																			        sizeof(zero));
																		    }
																	    });
																    });
															}
														});
													} else {
														uf.WriteProperty(100, "has_validity_mask", false);
														uf.WriteProperty<optional_idx>(107, "byte_data_length",
														                               optional_idx(0));
														const uint32_t zero = 0;
														uf.WriteProperty(108, "length_data",
														                 reinterpret_cast<const_data_ptr_t>(&zero),
														                 sizeof(zero));
														uf.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
													}
												});
											});
										} else {
											// CONSTANT_VECTOR LIST referencing CONSTANT_VECTOR leaf.
											f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
											f.WriteProperty(100, "has_validity_mask", false);
											f.WriteProperty<uint64_t>(104, "list_size", shredded_n);
											f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
												el.WriteObject([&](Serializer &e) {
													e.WriteProperty<uint64_t>(100, "offset", 0);
													e.WriteProperty<uint64_t>(101, "length", shredded_n);
												});
											});
											f.WriteObject(106, "child", [&](Serializer &c) {
												c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
												c.WriteProperty(100, "has_validity_mask", false);
												c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
													cl.WriteObject([&](Serializer &cf) {
														if (ci == 0) {
															cf.WriteProperty(100, "has_validity_mask", false);
															int32_t v = 1;
															cf.WriteProperty(102, "data",
															                 reinterpret_cast<const_data_ptr_t>(&v),
															                 sizeof(v));
														} else {
															write_validity(cf, {false});
															uint32_t zero = 0;
															cf.WriteProperty(102, "data",
															                 reinterpret_cast<const_data_ptr_t>(&zero),
															                 sizeof(zero));
														}
													});
												});
											});
										}
									});
								});
							});
						});
					};
					auto amp_bomb = make_const_shredded(200000ULL, 100000ULL);
					DataChunk amp_bomb_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(amp_bomb.GetData(), amp_bomb.GetPosition(),
					                                           {LogicalType::VARIANT()}, amp_bomb_rows),
					                    Catch::Matchers::Contains("list materialization exceeds wire budget"));

					auto amp_ok = make_const_shredded(128ULL, 128ULL);
					DataChunk amp_rows;
					ChunkCodec::DecodeRows(amp_ok.GetData(), amp_ok.GetPosition(), {LogicalType::VARIANT()}, amp_rows);
					REQUIRE(amp_rows.size() == STANDARD_VECTOR_SIZE);
				}

				// Overlapping 2-level FLAT_VECTOR LIST(LIST(wrapped_int)) exceeding overlay expansion budget at the
				// inner LIST level must be rejected cleanly with bounded memory.
				{
					const auto two_level_list = LogicalType::LIST(LogicalType::LIST(wrapped_int));
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", two_level_list}});
					constexpr idx_t ROWS = 1;
					constexpr idx_t MID = 1000;
					constexpr idx_t LEAF = 1500;
					Vector uv(unshredded_type, ROWS);
					for (idx_t r = 0; r < ROWS; r++) {
						FlatVector::SetNull(uv, r, true);
					}
					FlatVector::SetSize(uv, ROWS);
					auto budget_stream = encode_single_column(ROWS, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						obj.WriteProperty(91, "shredded_type", shredded_type);
						obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
							sdata.WriteProperty(100, "has_validity_mask", false);
							sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
								flist.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										uv.Serialize(f, false);
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", MID);
										f.WriteList(105, "entries", ROWS, [&](Serializer::List &el, idx_t) {
											el.WriteObject([&](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", MID);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &mid) {
											mid.WriteProperty(100, "has_validity_mask", false);
											mid.WriteProperty<uint64_t>(104, "list_size", LEAF);
											mid.WriteList(105, "entries", MID, [&](Serializer::List &el, idx_t) {
												el.WriteObject([&](Serializer &e) {
													e.WriteProperty<uint64_t>(100, "offset", 0);
													e.WriteProperty<uint64_t>(101, "length", LEAF);
												});
											});
											mid.WriteObject(106, "child", [&](Serializer &leaf) {
												leaf.WriteProperty(100, "has_validity_mask", false);
												leaf.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
													cl.WriteObject([&](Serializer &cf) {
														cf.WriteProperty(100, "has_validity_mask", false);
														vector<uint32_t> vals(LEAF, ci == 0 ? 1U : 0U);
														cf.WriteProperty(
														    102, "data",
														    reinterpret_cast<const_data_ptr_t>(vals.data()),
														    vals.size() * sizeof(uint32_t));
													});
												});
											});
										});
									}
								});
							});
						});
					});
					DataChunk budget_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(budget_stream.GetData(), budget_stream.GetPosition(),
					                                           {LogicalType::VARIANT()}, budget_rows),
					                    Catch::Matchers::Contains("shredded variant overlay expansion exceeds limit"));
				}

				// Legitimate dictionary-sliced SHREDDED_VECTOR LISTs (partially shredded, filtered-out unreferenced
				// child, and list_size > 65536) must decode cleanly under both compressed and uncompressed encoding.
				{
					const auto list_wrapped_int = LogicalType::LIST(wrapped_int);
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", list_wrapped_int}});
					SelectionVector alt_sel(STANDARD_VECTOR_SIZE);
					for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
						alt_sel.set_index(r, r % 2);
					}
					auto &alloc = Allocator::DefaultAllocator();
					auto verify_sliced_shredded = [&](Vector &shredded_data, idx_t base_rows,
					                                  idx_t slice_rows = STANDARD_VECTOR_SIZE) {
						FlatVector::SetSize(shredded_data, base_rows);
						Vector base_vec(LogicalType::VARIANT(), base_rows);
						base_vec.Shred(shredded_data, base_rows);
						DataChunk sliced_chunk;
						sliced_chunk.Initialize(alloc, {LogicalType::VARIANT()}, slice_rows);
						sliced_chunk.data[0].Slice(base_vec, alt_sel, slice_rows);
						sliced_chunk.SetChildCardinality(slice_rows);
						for (bool compressed : {false, true}) {
							auto msgs = ChunkCodec::Encode(0, sliced_chunk, compressed, alloc);
							REQUIRE(!msgs.empty());
							idx_t total_rows = 0;
							for (const auto &msg : msgs) {
								DataChunk decoded;
								ChunkCodec::DecodeRows(msg->GetData(), msg->GetPosition(), {LogicalType::VARIANT()},
								                       decoded, alloc);
								decoded.Verify();
								total_rows += decoded.size();
							}
							REQUIRE(total_rows == slice_rows);
						}
					};

					// Case A: partially shredded (row 0 has 1000 ints + NULL unshredded, row 1 has 1 overlay string).
					{
						Vector sd(shredded_type, 2);
						auto &parts = StructVector::GetEntries(sd);
						FlatVector::SetNull(parts[0], 0, true);
						parts[0].SetValue(
						    1, make_unshredded_row(
						           {}, {}, {make_value_meta(static_cast<uint8_t>(VariantLogicalType::VARCHAR), 0)},
						           string("\x02hi", 3)));
						vector<Value> row0_elems(1000, Value::STRUCT({{"typed_value", Value::INTEGER(7)},
						                                              {"untyped_value_index", Value::UINTEGER(0)}}));
						parts[1].SetValue(0, Value::LIST(wrapped_int, row0_elems));
						parts[1].SetValue(
						    1,
						    Value::LIST(wrapped_int, {Value::STRUCT({{"typed_value", Value(LogicalType::INTEGER)},
						                                             {"untyped_value_index", Value::UINTEGER(1)}})}));
						verify_sliced_shredded(sd, 2, 128);
						verify_sliced_shredded(sd, 2);
					}
					// Case B: 3-row shredded LIST filtered to {0, 1} leaving 1 unreferenced child in list_size = 1001.
					{
						Vector sd(shredded_type, 3);
						auto &parts = StructVector::GetEntries(sd);
						ConstantVector::SetNull(parts[0], count_t(3));
						vector<Value> elems500(500, Value::STRUCT({{"typed_value", Value::INTEGER(3)},
						                                           {"untyped_value_index", Value::UINTEGER(0)}}));
						parts[1].SetValue(0, Value::LIST(wrapped_int, elems500));
						parts[1].SetValue(1, Value::LIST(wrapped_int, elems500));
						parts[1].SetValue(2, Value::LIST(wrapped_int, {elems500[0]}));
						verify_sliced_shredded(sd, 3);
					}
					// Case C: 2-row shredded LIST with list_size = 70,000 (> 65536).
					{
						Vector sd(shredded_type, 2);
						auto &parts = StructVector::GetEntries(sd);
						ConstantVector::SetNull(parts[0], count_t(2));
						auto &lvec = parts[1];
						constexpr idx_t PER_ROW = 35000;
						ListVector::Reserve(lvec, PER_ROW * 2);
						ListVector::SetListSize(lvec, PER_ROW * 2);
						auto *lentries = FlatVector::GetDataMutable<list_entry_t>(lvec);
						lentries[0] = list_entry_t(0, PER_ROW);
						lentries[1] = list_entry_t(PER_ROW, PER_ROW);
						auto &lchild = StructVector::GetEntries(ListVector::GetChildMutable(lvec));
						auto *tvals = FlatVector::GetDataMutable<int32_t>(lchild[0]);
						auto *uvals = FlatVector::GetDataMutable<uint32_t>(lchild[1]);
						for (idx_t i = 0; i < PER_ROW * 2; i++) {
							tvals[i] = 11;
							uvals[i] = 0;
						}
						verify_sliced_shredded(sd, 2, 128);
						verify_sliced_shredded(sd, 2);
					}
				}

				// Overlapping FLAT_VECTOR LIST with CONSTANT_VECTOR unshredded deduplicates via seen_list_entries.
				{
					const auto one_list = LogicalType::LIST(wrapped_int);
					const auto shredded_type =
					    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", one_list}});
					Vector uv(unshredded_type, 1);
					FlatVector::SetNull(uv, 0, true);
					FlatVector::SetSize(uv, 1);
					uv.SetVectorType(VectorType::CONSTANT_VECTOR);
					auto dedup_stream = encode_single_column(4, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						obj.WriteProperty(91, "shredded_type", shredded_type);
						obj.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
							sdata.WriteProperty(100, "has_validity_mask", false);
							sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
								flist.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										uv.Serialize(f, true);
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", 2);
										f.WriteList(105, "entries", 4, [&](Serializer::List &el, idx_t r) {
											el.WriteObject([&](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", r == 0 ? 1 : 2);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &leaf) {
											leaf.WriteProperty(100, "has_validity_mask", false);
											leaf.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
												cl.WriteObject([&](Serializer &cf) {
													cf.WriteProperty(100, "has_validity_mask", false);
													vector<uint32_t> vals(2, ci == 0 ? 5U : 0U);
													cf.WriteProperty(102, "data",
													                 reinterpret_cast<const_data_ptr_t>(vals.data()),
													                 vals.size() * sizeof(uint32_t));
												});
											});
										});
									}
								});
							});
						});
					});
					DataChunk dedup_rows;
					ChunkCodec::DecodeRows(dedup_stream.GetData(), dedup_stream.GetPosition(), {LogicalType::VARIANT()},
					                       dedup_rows);
					REQUIRE(dedup_rows.size() == 4);
					REQUIRE(dedup_rows.GetValue(0, 0).ToString() == "[5]");
					REQUIRE(dedup_rows.GetValue(0, 3).ToString() == "[5, 5]");
				}

				// Two containers claiming overlapping children intervals (with total_claimed <= children.length) must
				// be rejected by interval overlap sorting.
				{
					auto ov_uval =
					    make_unshredded_row({},
					                        {make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(2)),
					                         make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(2)),
					                         make_child_val(Value(LogicalType::UINTEGER), Value::UINTEGER(2))},
					                        {make_value_meta(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0),
					                         make_value_meta(static_cast<uint8_t>(VariantLogicalType::ARRAY), 2),
					                         make_value_meta(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)},
					                        string("\x01\x01\x02\x00", 4));
					auto ov_stream = encode_shredded_pair(ov_uval, wrapped_int, cyc_sv);
					DataChunk ov_rows;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(ov_stream.GetData(), ov_stream.GetPosition(),
					                                           {LogicalType::VARIANT()}, ov_rows),
					                    Catch::Matchers::Contains("VARIANT nested children range overlaps"));
				}
			}
		}

		// Plain VARIANT table validation: NULL internal fields/keys/entries, empty values, invalid type_id, OOB
		// byte_offset, bad TIME/DECIMAL/OBJECT/ARRAY/VARCHAR/BITSTRING/BIGNUM, cycles, and shared DAGs.
		{
			auto make_variant_msg = [&](const Value &keys, const Value &children, const Value &values,
			                            const Value &blob, bool row_valid = true) {
				Vector v(LogicalType::VARIANT(), 1);
				if (!row_valid) {
					FlatVector::SetNull(v, 0, true);
				} else {
					auto &entries = StructVector::GetEntries(v);
					entries[0].SetValue(0, keys);
					entries[1].SetValue(0, children);
					entries[2].SetValue(0, values);
					entries[3].SetValue(0, blob);
				}
				FlatVector::SetSize(v, 1);
				return encode_single_column(1, [&](Serializer &obj) { v.Serialize(obj, false); });
			};
			const auto child_struct_type =
			    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
			const auto value_struct_type =
			    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
			auto mk_keys = [](const vector<Value> &ks) {
				return Value::LIST(LogicalType::VARCHAR, ks);
			};
			auto mk_children = [&](const vector<Value> &cs) {
				return Value::LIST(child_struct_type, cs);
			};
			auto mk_values = [&](const vector<Value> &vs) {
				return Value::LIST(value_struct_type, vs);
			};
			auto mk_child = [](Value ki, Value vi) {
				return Value::STRUCT({{"keys_index", std::move(ki)}, {"values_index", std::move(vi)}});
			};
			auto mk_val = [](uint8_t tid, uint32_t off) {
				return Value::STRUCT({{"type_id", Value::UTINYINT(tid)}, {"byte_offset", Value::UINTEGER(off)}});
			};
			auto mk_blob = [](const string &s) {
				return Value::BLOB(const_data_ptr_cast(s.data()), s.size());
			};

			auto require_bad_variant = [&](const Value &keys, const Value &children, const Value &values,
			                               const Value &blob, const char *expected) {
				auto stream = make_variant_msg(keys, children, values, blob);
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains(expected));
			};

			// NULL internal column, NULL key, NULL child, OOB keys_index, OOB values_index, empty values, NULL value
			// metadata, invalid type_id, root VARIANT_NULL.
			require_bad_variant(Value(LogicalType::LIST(LogicalType::VARCHAR)), mk_children({}), mk_values({}),
			                    mk_blob(""), "VARIANT internal column cannot be NULL");
			require_bad_variant(mk_keys({Value(LogicalType::VARCHAR)}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
			                    mk_blob(""), "VARIANT key cannot be NULL");
			require_bad_variant(mk_keys({}), mk_children({Value(child_struct_type)}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
			                    mk_blob(""), "VARIANT child entry cannot be NULL");
			require_bad_variant(mk_keys({}), mk_children({mk_child(Value::UINTEGER(0), Value::UINTEGER(0))}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
			                    mk_blob(""), "VARIANT keys_index out of bounds");
			require_bad_variant(mk_keys({}), mk_children({mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(1))}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
			                    mk_blob(""), "VARIANT values_index out of bounds");
			require_bad_variant(mk_keys({}), mk_children({}), mk_values({}), mk_blob(""),
			                    "VARIANT values list cannot be empty");
			require_bad_variant(mk_keys({}), mk_children({}), mk_values({Value(value_struct_type)}), mk_blob(""),
			                    "VARIANT value metadata cannot be NULL");
			require_bad_variant(mk_keys({}), mk_children({}), mk_values({mk_val(255, 0)}), mk_blob(""),
			                    "VARIANT value type_id or byte_offset is invalid");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::VARIANT_NULL), 0)}),
			                    mk_blob(""), "VARIANT value type_id or byte_offset is invalid");
			// OOB byte_offset on INT64 fixed payload (1000000 and short blob).
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::INT64), 1000000)}),
			                    mk_blob(""), "VARIANT value type_id or byte_offset is invalid");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::INT64), 0)}),
			                    mk_blob("1234"), "VARIANT fixed payload exceeds blob bounds");
			// Out-of-range TIME_MICROS, TIME_NANOS, TIME_MICROS_TZ inside VARIANT.
			{
				const int64_t bad_t = -1;
				const string bad_t_blob(reinterpret_cast<const char *>(&bad_t), sizeof(bad_t));
				require_bad_variant(mk_keys({}), mk_children({}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::TIME_MICROS), 0)}),
				                    mk_blob(bad_t_blob), "VARIANT TIME_MICROS value out of range");
				require_bad_variant(mk_keys({}), mk_children({}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::TIME_NANOS), 0)}),
				                    mk_blob(bad_t_blob), "VARIANT TIME_NANOS value out of range");
				dtime_tz_t bad_tz;
				bad_tz.bits = (100ULL * static_cast<uint64_t>(Interval::MICROS_PER_HOUR)) << 24;
				const string bad_tz_blob(reinterpret_cast<const char *>(&bad_tz), sizeof(bad_tz));
				require_bad_variant(mk_keys({}), mk_children({}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::TIME_MICROS_TZ), 0)}),
				                    mk_blob(bad_tz_blob), "VARIANT TIME_MICROS_TZ value out of range");
			}
			// Malformed/overflowing DECIMAL inside VARIANT (metadata, short payload, and all 4 widths).
			{
				require_bad_variant(mk_keys({}), mk_children({}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::DECIMAL), 0)}),
				                    mk_blob(string("\x00\x00", 2)), "VARIANT DECIMAL metadata is malformed");
				require_bad_variant(mk_keys({}), mk_children({}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::DECIMAL), 0)}),
				                    mk_blob(string("\x04\x02", 2)), "VARIANT DECIMAL payload exceeds blob bounds");
				const int16_t bad_d16 = 10000;
				require_bad_variant(
				    mk_keys({}), mk_children({}),
				    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::DECIMAL), 0)}),
				    mk_blob(string("\x04\x04", 2) + string(reinterpret_cast<const char *>(&bad_d16), sizeof(bad_d16))),
				    "VARIANT DECIMAL value exceeds declared width");
				const int32_t bad_d32 = NumericLimits<int32_t>::Minimum();
				require_bad_variant(
				    mk_keys({}), mk_children({}),
				    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::DECIMAL), 0)}),
				    mk_blob(string("\x09\x02", 2) + string(reinterpret_cast<const char *>(&bad_d32), sizeof(bad_d32))),
				    "VARIANT DECIMAL value exceeds declared width");
				const int64_t bad_d64 = NumericLimits<int64_t>::Minimum();
				require_bad_variant(
				    mk_keys({}), mk_children({}),
				    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::DECIMAL), 0)}),
				    mk_blob(string("\x12\x02", 2) + string(reinterpret_cast<const char *>(&bad_d64), sizeof(bad_d64))),
				    "VARIANT DECIMAL value exceeds declared width");
				const hugeint_t bad_d128 = NumericLimits<hugeint_t>::Minimum();
				require_bad_variant(mk_keys({}), mk_children({}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::DECIMAL), 0)}),
				                    mk_blob(string("\x26\x02", 2) +
				                            string(reinterpret_cast<const char *>(&bad_d128), sizeof(bad_d128))),
				                    "VARIANT DECIMAL value exceeds declared width");
			}
			// Truncated/OOB nested OBJECT/ARRAY, child key mismatch, bad VARCHAR/BITSTRING/BIGNUM, cycle, shared DAG.
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}), mk_blob(""),
			                    "VARIANT nested length is truncated");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}),
			                    mk_blob(string("\x01\x05", 2)), "VARIANT nested children range out of bounds");
			require_bad_variant(mk_keys({"k"}), mk_children({mk_child(Value::UINTEGER(0), Value::UINTEGER(1))}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0),
			                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
			                    mk_blob(string("\x01\x00", 2)), "VARIANT child key validity mismatch");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::VARCHAR), 0)}),
			                    mk_blob(string("\x05", 1)), "VARIANT string payload exceeds blob bounds");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::VARCHAR), 0)}),
			                    mk_blob(string("\x01\xff", 2)), "VARIANT VARCHAR is not valid UTF-8");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BITSTRING), 0)}),
			                    mk_blob(string("\x02\x08\xff", 3)), "invalid BIT value in vector");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BIGNUM), 0)}),
			                    mk_blob(string("\x02\x00\x00", 3)), "BIGNUM payload is too short");
			// Cyclic ARRAY referencing itself.
			require_bad_variant(mk_keys({}), mk_children({mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(0))}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}),
			                    mk_blob(string("\x01\x00", 2)), "VARIANT value graph is cyclic or too deep");
			// Plain VARIANT deeper than MAX_WIRE_VARIANT_DEPTH must be rejected without stack overflow, while valid
			// nested VARIANT payloads above MAX_WIRE_TYPE_DEPTH (e.g. 104 levels from JSON::VARIANT) must round-trip.
			{
				auto append_varint = [](string &out, uint32_t v) {
					while (v >= 0x80U) {
						out.push_back(static_cast<char>((v & 0x7FU) | 0x80U));
						v >>= 7;
					}
					out.push_back(static_cast<char>(v));
				};
				auto make_deep_array_variant = [&](uint32_t depth, vector<Value> &children, vector<Value> &values,
				                                   string &blob) {
					for (uint32_t d = 0; d < depth; d++) {
						children.push_back(mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(d + 1)));
						values.push_back(mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY),
						                        NumericCast<uint32_t>(blob.size())));
						append_varint(blob, 1);
						append_varint(blob, d);
					}
					values.push_back(mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0));
				};
				{
					vector<Value> ok_children;
					vector<Value> ok_values;
					string ok_blob;
					make_deep_array_variant(110, ok_children, ok_values, ok_blob);
					auto ok_stream =
					    make_variant_msg(mk_keys({}), mk_children(ok_children), mk_values(ok_values), mk_blob(ok_blob));
					DataChunk decoded_ok;
					ChunkCodec::DecodeRows(ok_stream.GetData(), ok_stream.GetPosition(), {LogicalType::VARIANT()},
					                       decoded_ok);
					REQUIRE(decoded_ok.size() == 1);
				}
				{
					vector<Value> deep_children;
					vector<Value> deep_values;
					string deep_blob;
					make_deep_array_variant(MAX_WIRE_VARIANT_DEPTH + 2, deep_children, deep_values, deep_blob);
					require_bad_variant(mk_keys({}), mk_children(deep_children), mk_values(deep_values),
					                    mk_blob(deep_blob), "VARIANT value graph is cyclic or too deep");
				}
			}
			// Canonical VARIANT keys child with a validity mask (even when unreferenced by row 0) must be rejected to
			// satisfy VariantUtils::Verify's keys_entry.validity.CannotHaveNull() invariant.
			{
				auto bad_keys_mask = encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
						flist.WriteObject([&](Serializer &f) {
							if (fi == 0) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 1);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									write_validity(c, {false});
									c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									const uint32_t zero = 0;
									c.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&zero),
									                sizeof(zero));
									c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
								});
							} else if (fi == 1) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
										});
									});
								});
							} else if (fi == 2) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 1);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 1);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											if (ci == 0) {
												const uint8_t tid = static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE);
												cf.WriteProperty(102, "data", &tid, 1);
											} else {
												const uint32_t zero = 0;
												cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&zero),
												                 sizeof(zero));
											}
										});
									});
								});
							} else {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
								const uint32_t zero = 0;
								f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&zero),
								                sizeof(zero));
								f.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
							}
						});
					});
				});
				DataChunk bkm_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_keys_mask.GetData(), bad_keys_mask.GetPosition(),
				                                           {LogicalType::VARIANT()}, bkm_rows),
				                    Catch::Matchers::Contains("VARIANT key cannot be NULL"));
			}
			// Shared DAG (two ARRAY elements pointing to the same child node 1).
			require_bad_variant(mk_keys({}),
			                    mk_children({mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(1)),
			                                 mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(1))}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0),
			                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
			                    mk_blob(string("\x02\x00", 2)), "VARIANT value graph is not a tree");
			// Unreachable malformed ARRAY/OBJECT entries in plain VARIANT must still be rejected so
			// VariantUtils::Verify cannot read OOB or assert in debug/FORCE_ASSERT builds.
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0),
			                               mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}),
			                    mk_blob(""), "VARIANT nested length is truncated");
			require_bad_variant(mk_keys({}), mk_children({}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0),
			                               mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}),
			                    mk_blob(string("\x01\x05", 2)), "VARIANT nested children range out of bounds");
			require_bad_variant(mk_keys({"k"}), mk_children({mk_child(Value::UINTEGER(0), Value::UINTEGER(0))}),
			                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0),
			                               mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0)}),
			                    mk_blob(string("\x01\x00", 2)), "VARIANT child key validity mismatch");

			// Shared byte_offset (heap-buffer-overflow primitive in VariantNormalizer & BLOB/VARCHAR OOM bomb),
			// shared keys_index exceeding keys_entry.length, and duplicate keys within a single OBJECT must all be
			// rejected before VariantNormalizer or ShredVariantData can read the decoded VARIANT.
			{
				constexpr uint32_t REPEATS = 50;
				constexpr uint32_t STR_LEN = 90;
				string bomb_blob;
				bomb_blob.push_back(static_cast<char>(REPEATS));
				bomb_blob.push_back(static_cast<char>(0x00));
				const uint32_t str_offset = NumericCast<uint32_t>(bomb_blob.size());
				bomb_blob.push_back(static_cast<char>(STR_LEN));
				bomb_blob.append(STR_LEN, 'a');

				vector<Value> children_vals;
				vector<Value> value_metas;
				children_vals.reserve(REPEATS);
				value_metas.reserve(REPEATS + 1);
				value_metas.push_back(mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0));
				for (uint32_t i = 0; i < REPEATS; i++) {
					children_vals.push_back(mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(i + 1)));
					value_metas.push_back(mk_val(static_cast<uint8_t>(VariantLogicalType::BLOB), str_offset));
				}
				require_bad_variant(mk_keys({}), mk_children(children_vals), mk_values(value_metas), mk_blob(bomb_blob),
				                    "VARIANT blob payloads overlap");

				// Shared keys_index across distinct reachable OBJECTs exceeding keys_entry.length (keys_selvec OOB).
				require_bad_variant(mk_keys({"a"}),
				                    mk_children({mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(1)),
				                                 mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(2)),
				                                 mk_child(Value::UINTEGER(0), Value::UINTEGER(3)),
				                                 mk_child(Value::UINTEGER(0), Value::UINTEGER(4))}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::OBJECT), 2),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::OBJECT), 4),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_FALSE), 0)}),
				                    mk_blob(string("\x02\x00\x01\x02\x01\x03", 6)),
				                    "VARIANT object keys exceed keys table size");

				// Duplicate keys within a single OBJECT (uninitialized slot OOB in VariantNormalizer::VisitObject).
				require_bad_variant(mk_keys({"a", "a"}),
				                    mk_children({mk_child(Value::UINTEGER(0), Value::UINTEGER(1)),
				                                 mk_child(Value::UINTEGER(1), Value::UINTEGER(2))}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::OBJECT), 0),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_FALSE), 0)}),
				                    mk_blob(string("\x02\x00", 2)), "VARIANT object contains duplicate key");

				// Overlapping partial blob ranges where sum(len) <= blob_size (caught by sorted interval check).
				require_bad_variant(mk_keys({}),
				                    mk_children({mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(1)),
				                                 mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(2))}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::INT32), 2),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::INT32), 4)}),
				                    mk_blob(string("\x02\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a", 12)),
				                    "VARIANT blob payloads overlap");

				// Two reachable containers sharing children slice so total reachable children > children_entry.length.
				require_bad_variant(mk_keys({}),
				                    mk_children({mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(1)),
				                                 mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(2)),
				                                 mk_child(Value(LogicalType::UINTEGER), Value::UINTEGER(3))}),
				                    mk_values({mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 0),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 2),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::ARRAY), 4),
				                               mk_val(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE), 0)}),
				                    mk_blob(string("\x02\x00\x01\x02\x01\x02", 6)),
				                    "VARIANT reachable children exceed children table size");
			}

			// Cross-row UTF-8 amplification bomb: CONSTANT_VECTOR 16 KiB blob referenced by 100 distinct FLAT_VECTOR
			// values_entry offsets (each row has disjoint blobs, so cross-row UTF-8 budget catches 1.6 MiB > 1 MiB).
			{
				constexpr idx_t ROWS = 100;
				string str_blob;
				str_blob.push_back(static_cast<char>(0x80));
				str_blob.push_back(static_cast<char>(0x80));
				str_blob.push_back(static_cast<char>(0x01));
				str_blob.append(16384, 'x');
				auto utf8_bomb = encode_single_column(ROWS, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
						flist.WriteObject([&](Serializer &f) {
							if (fi == 0) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									c.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
									c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
								});
							} else if (fi == 1) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
										});
									});
								});
							} else if (fi == 2) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", ROWS);
								f.WriteList(105, "entries", ROWS, [&](Serializer::List &el, idx_t r) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", r);
										e.WriteProperty<uint64_t>(101, "length", 1);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											if (ci == 0) {
												vector<uint8_t> tids(ROWS,
												                     static_cast<uint8_t>(VariantLogicalType::VARCHAR));
												cf.WriteProperty(102, "data", tids.data(), tids.size());
											} else {
												vector<uint32_t> offs(ROWS, 0U);
												cf.WriteProperty(102, "data",
												                 reinterpret_cast<const_data_ptr_t>(offs.data()),
												                 offs.size() * sizeof(uint32_t));
											}
										});
									});
								});
							} else {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(str_blob.size()));
								const uint32_t blen = NumericCast<uint32_t>(str_blob.size());
								f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&blen),
								                sizeof(blen));
								f.WriteProperty(109, "byte_data", const_data_ptr_cast(str_blob.data()),
								                str_blob.size());
							}
						});
					});
				});
				DataChunk ub_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(utf8_bomb.GetData(), utf8_bomb.GetPosition(),
				                                           {LogicalType::VARIANT()}, ub_rows),
				                    Catch::Matchers::Contains("UTF-8 validation bytes exceed wire budget"));
			}

			// Zero-element nested canonical VARIANT (inside a 1-row LIST) whose keys child has a validity mask must
			// still be rejected to match VariantUtils::Verify's keys_entry.validity.CannotHaveNull() assertion.
			{
				auto zero_row_bad_keys = encode_single_column(1, [&](Serializer &outer) {
					outer.WriteProperty(100, "has_validity_mask", false);
					outer.WriteProperty<uint64_t>(104, "list_size", 0);
					outer.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 0);
						});
					});
					outer.WriteObject(106, "child", [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
							flist.WriteObject([&](Serializer &f) {
								if (fi == 0) {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<uint64_t>(104, "list_size", 1);
									f.WriteList(105, "entries", 0, [&](Serializer::List &, idx_t) {});
									f.WriteObject(106, "child", [&](Serializer &c) {
										write_validity(c, {false});
										c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
										const uint32_t zero = 0;
										c.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&zero),
										                sizeof(zero));
										c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
									});
								} else if (fi == 1 || fi == 2) {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<uint64_t>(104, "list_size", 0);
									f.WriteList(105, "entries", 0, [&](Serializer::List &, idx_t) {});
									f.WriteObject(106, "child", [&](Serializer &c) {
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
											cl.WriteObject([&](Serializer &cf) {
												cf.WriteProperty(100, "has_validity_mask", false);
												cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
											});
										});
									});
								} else {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									f.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
									f.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
								}
							});
						});
					});
				});
				DataChunk zr_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(zero_row_bad_keys.GetData(), zero_row_bad_keys.GetPosition(),
				                                           {LogicalType::LIST(LogicalType::VARIANT())}, zr_rows),
				                    Catch::Matchers::Contains("VARIANT key cannot be NULL"));
			}

			// Overlapping distinct FLAT_VECTOR VARIANT rows (sliding window offset = r, length = 1000, 2048 x 1000 >
			// 1M) must be rejected by the wire-scaled validation step budget.
			{
				constexpr idx_t ROWS = STANDARD_VECTOR_SIZE;
				constexpr uint64_t VALS = 1000;
				constexpr uint64_t TOTAL_VALS = ROWS + VALS;
				auto overlap_variant = encode_single_column(ROWS, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
						flist.WriteObject([&](Serializer &f) {
							if (fi == 0) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", ROWS, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									c.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
									c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
								});
							} else if (fi == 1) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", ROWS, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
										});
									});
								});
							} else if (fi == 2) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", TOTAL_VALS);
								f.WriteList(105, "entries", ROWS, [&](Serializer::List &el, idx_t r) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", r);
										e.WriteProperty<uint64_t>(101, "length", VALS);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											if (ci == 0) {
												vector<uint8_t> tids(
												    TOTAL_VALS, static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE));
												cf.WriteProperty(102, "data", tids.data(), tids.size());
											} else {
												vector<uint32_t> offs(TOTAL_VALS, 0U);
												cf.WriteProperty(102, "data",
												                 reinterpret_cast<const_data_ptr_t>(offs.data()),
												                 offs.size() * sizeof(uint32_t));
											}
										});
									});
								});
							} else {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
								vector<uint32_t> blens(ROWS, 0U);
								f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(blens.data()),
								                blens.size() * sizeof(uint32_t));
								f.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
							}
						});
					});
				});
				DataChunk ov_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(overlap_variant.GetData(), overlap_variant.GetPosition(),
				                                           {LogicalType::VARIANT()}, ov_rows),
				                    Catch::Matchers::Contains("VARIANT validation work exceeds wire budget"));
			}

			// Valid TIME/TIME_NS/TIME_TZ/DECIMAL/BITSTRING/BIGNUM/BLOB and zero-copy VariantExtract outputs (which
			// leave unreachable duplicate entries in values[1..] referencing the same children slices as values[0])
			// decode cleanly with exact results.
			{
				DuckDB db(nullptr);
				Connection conn(db);
				auto res = Run(conn, "SELECT TIME '12:34:56'::VARIANT, "
				                     "TIME_NS '01:02:03.123456789'::VARIANT, "
				                     "TIMETZ '12:00:00+02:00'::VARIANT, "
				                     "1234567890123456789012345::VARINT::VARIANT, "
				                     "BITSTRING('10101', 5)::VARIANT, "
				                     "'\\x01\\x02'::BLOB::VARIANT, "
				                     "1::TINYINT::VARIANT, 2::SMALLINT::VARIANT, 3::INTEGER::VARIANT, "
				                     "4::HUGEINT::VARIANT, 5::DECIMAL(4, 1)::VARIANT, 6::DECIMAL(18, 2)::VARIANT, "
				                     "7::DECIMAL(38, 2)::VARIANT");
				auto chunk = res->Fetch();
				REQUIRE(chunk);
				auto &alloc = Allocator::DefaultAllocator();
				auto msgs = ChunkCodec::Encode(0, *chunk, false, alloc);
				DataChunk decoded;
				ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), chunk->GetTypes(), decoded, alloc);
				REQUIRE(decoded.size() == 1);
				for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
					REQUIRE(decoded.GetValue(c, 0).ToString() == chunk->GetValue(c, 0).ToString());
				}

				for (const char *extract_sql : {
				         "SELECT ({'a': [i, i + 1]}::VARIANT).a FROM range(5) t(i)",
				         "SELECT ('{\"a\": {\"b\": 1}, \"c\": [2, 3]}'::JSON::VARIANT).a",
				         "SELECT ([[1, 2]]::VARIANT)[1]",
				         "SELECT [{'a': 1}, {'a': 2}]::VARIANT",
				         "SELECT CASE WHEN i = 0 THEN NULL::VARIANT ELSE {'a': i}::VARIANT END FROM range(3) t(i)",
				         "SELECT v[1] FROM (SELECT [repeat(CASE WHEN i = 0 THEN 'a' ELSE 'b' END, 100000)]::VARIANT "
				         "AS v FROM range(2) t(i)) t1 CROSS JOIN range(1024) t2",
				         "SELECT v[1] FROM (SELECT [range(1000)]::VARIANT AS v FROM range(2)) t1 "
				         "CROSS JOIN range(1024) t2",
				         "SELECT v[1] FROM (SELECT [list_transform(range(2000), lambda x: true)]::VARIANT AS v "
				         "FROM range(2)) t1 CROSS JOIN range(1024) t2",
				     }) {
					for (bool compressed : {false, true}) {
						auto extract_res = Run(conn, extract_sql);
						while (auto extract_chunk = extract_res->Fetch()) {
							auto extract_msgs = ChunkCodec::Encode(0, *extract_chunk, compressed, alloc);
							idx_t row_offset = 0;
							for (const auto &msg : extract_msgs) {
								DataChunk extract_decoded;
								ChunkCodec::DecodeRows(msg->GetData(), msg->GetPosition(), extract_chunk->GetTypes(),
								                       extract_decoded, alloc);
								extract_decoded.Verify();
								for (idx_t r = 0; r < extract_decoded.size(); r++) {
									if (extract_decoded.size() > 64 && r > 2 && r + 2 < extract_decoded.size()) {
										continue;
									}
									REQUIRE(extract_decoded.GetValue(0, r).ToString() ==
									        extract_chunk->GetValue(0, row_offset + r).ToString());
								}
								row_offset += extract_decoded.size();
							}
							REQUIRE(row_offset == extract_chunk->size());
						}
					}
				}

				// Alternating DICTIONARY_VECTOR VARIANT (2048 rows referencing 2 x 100 KiB strings) must validate each
				// dictionary entry once without falsely tripping the UTF-8 wire budget.
				{
					auto dict_res = Run(conn, "SELECT repeat(CASE WHEN i = 0 THEN 'a' ELSE 'b' END, 100000)::VARIANT "
					                          "FROM range(2) t(i)");
					auto dict_chunk = dict_res->Fetch();
					REQUIRE(dict_chunk);
					REQUIRE(dict_chunk->size() == 2);
					SelectionVector alt_sel(STANDARD_VECTOR_SIZE);
					for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
						alt_sel.set_index(r, r % 2);
					}
					// Both outer DICTIONARY_VECTOR VARIANT and per-field DICTIONARY_VECTOR VARIANT must succeed.
					auto dict_variant_stream = encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
						obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
						obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(alt_sel.data()),
						                  sizeof(sel_t) * STANDARD_VECTOR_SIZE);
						obj.WriteProperty<idx_t>(92, "dict_count", 2);
						dict_chunk->data[0].Serialize(obj, false);
					});
					DataChunk dict_decoded;
					ChunkCodec::DecodeRows(dict_variant_stream.GetData(), dict_variant_stream.GetPosition(),
					                       {LogicalType::VARIANT()}, dict_decoded, alloc);
					dict_decoded.Verify();
					REQUIRE(dict_decoded.size() == STANDARD_VECTOR_SIZE);
					REQUIRE(dict_decoded.GetValue(0, 0).ToString().size() == 100000);
					REQUIRE(dict_decoded.GetValue(0, 1).ToString().size() == 100000);

					DataChunk sliced_chunk;
					sliced_chunk.Initialize(alloc, {LogicalType::VARIANT()}, STANDARD_VECTOR_SIZE);
					sliced_chunk.data[0].Slice(dict_chunk->data[0], alt_sel, STANDARD_VECTOR_SIZE);
					sliced_chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
					auto sliced_msgs = ChunkCodec::Encode(0, sliced_chunk, true, alloc);
					idx_t total_sliced_rows = 0;
					for (const auto &msg : sliced_msgs) {
						DataChunk sliced_decoded;
						ChunkCodec::DecodeRows(msg->GetData(), msg->GetPosition(), {LogicalType::VARIANT()},
						                       sliced_decoded, alloc);
						sliced_decoded.Verify();
						REQUIRE(sliced_decoded.size() > 0);
						REQUIRE(sliced_decoded.GetValue(0, 0).ToString().size() == 100000);
						if (sliced_decoded.size() > 1) {
							REQUIRE(sliced_decoded.GetValue(0, 1).ToString().size() == 100000);
						}
						total_sliced_rows += sliced_decoded.size();
					}
					REQUIRE(total_sliced_rows == STANDARD_VECTOR_SIZE);
				}
			}
		}
	}

	// Sequence vectors: reject non-signed-integer types (including DECIMAL) and arithmetic/type overflows.
	auto encode_seq = [&](uint32_t row_count, int64_t start, int64_t increment) {
		return encode_single_column(row_count, [&](Serializer &obj) {
			obj.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
			obj.WriteProperty(91, "seq_start", start);
			obj.WriteProperty(92, "seq_increment", increment);
		});
	};
	for (const auto &bad_type : vector<LogicalType> {
	         LogicalType::BOOLEAN, LogicalType::VARCHAR, LogicalType::DOUBLE, LogicalType::UBIGINT, LogicalType::DATE,
	         LogicalType::DECIMAL(4, 4), LogicalType::DECIMAL(18, 3), LogicalType::HUGEINT}) {
		auto stream = encode_seq(2, 0, 1);
		DataChunk rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {bad_type}, rows),
		                    Catch::Matchers::Contains("sequence vector requires a signed integer type"));
	}
	struct BadSeq {
		LogicalType type;
		uint32_t count;
		int64_t start;
		int64_t increment;
		const char *expected_error;
	};
	const vector<BadSeq> bad_seqs = {
	    {LogicalType::BIGINT, 2, NumericLimits<int64_t>::Maximum(), 1, "sequence vector overflows range"},
	    {LogicalType::BIGINT, 2, NumericLimits<int64_t>::Minimum(), -1, "sequence vector underflows range"},
	    {LogicalType::BIGINT, 2, -1, NumericLimits<int64_t>::Minimum(), "sequence vector underflows range"},
	    // Opposite-sign start/increment where unsigned delta > INT64_MAX would wrap in SequenceBuffer::GetValue().
	    {LogicalType::BIGINT, 3, -9000000000000000000LL, 9000000000000000000LL, "sequence vector overflows range"},
	    {LogicalType::BIGINT, 3, 9000000000000000000LL, -9000000000000000000LL, "sequence vector underflows range"},
	    {LogicalType::TINYINT, 1, 200, 0, "sequence vector value is out of range"},
	    {LogicalType::TINYINT, 1, -200, 0, "sequence vector value is out of range"},
	    {LogicalType::TINYINT, 0, 200, 0, "empty rows message"},
	    {LogicalType::TINYINT, 1, 0, 200, "sequence vector value is out of range"},
	    {LogicalType::TINYINT, 1, 0, -200, "sequence vector value is out of range"},
	    {LogicalType::TINYINT, 2, 120, 10, "sequence vector overflows range"},
	    {LogicalType::TINYINT, 2, -120, -10, "sequence vector underflows range"},
	    {LogicalType::SMALLINT, 2, 32760, 10, "sequence vector overflows range"},
	    {LogicalType::INTEGER, 2, NumericLimits<int32_t>::Maximum(), 1, "sequence vector overflows range"},
	};
	for (const auto &tc : bad_seqs) {
		auto stream = encode_seq(tc.count, tc.start, tc.increment);
		DataChunk rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {tc.type}, rows),
		                    Catch::Matchers::Contains(tc.expected_error));
	}
	// Valid sequences across INT8/INT16/INT32/INT64 (zero-row wire chunks are rejected; non-empty zero/pos/neg steps
	// succeed).
	for (const auto &good_type :
	     {LogicalType::TINYINT, LogicalType::SMALLINT, LogicalType::INTEGER, LogicalType::BIGINT}) {
		{
			auto empty_stream = encode_seq(0, 0, 1);
			DataChunk empty_rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(empty_stream.GetData(), empty_stream.GetPosition(), {good_type}, empty_rows),
			    Catch::Matchers::Contains("empty rows message"));
		}
		for (const auto &params :
		     vector<std::tuple<uint32_t, int64_t, int64_t>> {{1, 0, 1}, {3, 10, 0}, {3, 10, 2}, {3, 10, -2}}) {
			auto stream = encode_seq(std::get<0>(params), std::get<1>(params), std::get<2>(params));
			DataChunk rows;
			ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {good_type}, rows);
			REQUIRE(rows.size() == std::get<0>(params));
			for (idx_t r = 0; r < rows.size(); r++) {
				const auto expected = std::get<1>(params) + std::get<2>(params) * static_cast<int64_t>(r);
				REQUIRE(rows.GetValue(0, r).GetValue<int64_t>() == expected);
			}
		}
	}
	{
		// Exact boundary: BIGINT [0, INT64_MIN] fits without underflow.
		auto stream = encode_seq(2, 0, NumericLimits<int64_t>::Minimum());
		DataChunk rows;
		ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::BIGINT}, rows);
		REQUIRE(rows.GetValue(0, 0) == Value::BIGINT(0));
		REQUIRE(rows.GetValue(0, 1) == Value::BIGINT(NumericLimits<int64_t>::Minimum()));
	}

	// Domain invariants: MAP non-NULL child STRUCT, ENUM bounds (UINT8/UINT16/UINT32), BIT format, and UNION tags.
	{
		const auto map_type = LogicalType::MAP(LogicalType::INTEGER, LogicalType::INTEGER);
		auto encode_map = [&](bool row_valid, bool child_valid, bool key_valid = true, bool child_const = false) {
			return encode_single_column(1, [&](Serializer &obj) {
				write_validity(obj, {row_valid});
				obj.WriteProperty<uint64_t>(104, "list_size", 1);
				obj.WriteList(105, "entries", 1, [&](Serializer::List &list, idx_t) {
					list.WriteObject([&](Serializer &entry) {
						entry.WriteProperty<uint64_t>(100, "offset", 0);
						entry.WriteProperty<uint64_t>(101, "length", 1);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &child) {
					if (child_const) {
						child.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
					}
					write_validity(child, {child_valid});
					child.WriteList(103, "children", 2, [&](Serializer::List &fields, idx_t i) {
						fields.WriteObject([&](Serializer &field) {
							if (i == 0) {
								write_validity(field, {child_valid && key_valid});
							} else {
								write_validity(field, {child_valid});
							}
							int32_t val = 7;
							field.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&val), sizeof(val));
						});
					});
				});
			});
		};
		auto bad_map = encode_map(/*row_valid=*/true, /*child_valid=*/false);
		DataChunk bad_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_map.GetData(), bad_map.GetPosition(), {map_type}, bad_rows),
		                    Catch::Matchers::Contains("MAP entry cannot be NULL"));

		auto null_key_map = encode_map(/*row_valid=*/true, /*child_valid=*/true, /*key_valid=*/false);
		DataChunk null_key_rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(null_key_map.GetData(), null_key_map.GetPosition(), {map_type}, null_key_rows),
		    Catch::Matchers::Contains("MAP key cannot be NULL"));

		auto seq_child_map = encode_single_column(1, [&](Serializer &obj) {
			write_validity(obj, {true});
			obj.WriteProperty<uint64_t>(104, "list_size", 1);
			obj.WriteList(105, "entries", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &entry) {
					entry.WriteProperty<uint64_t>(100, "offset", 0);
					entry.WriteProperty<uint64_t>(101, "length", 1);
				});
			});
			obj.WriteObject(106, "child", [&](Serializer &child) {
				child.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
				child.WriteProperty<int64_t>(91, "seq_start", 0);
				child.WriteProperty<int64_t>(92, "seq_increment", 1);
			});
		});
		DataChunk seq_child_rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(seq_child_map.GetData(), seq_child_map.GetPosition(), {map_type}, seq_child_rows),
		    Catch::Matchers::Contains("sequence vector requires a signed integer type"));

		// Dictionary-encoded MAP child STRUCT slices to FLAT_VECTOR in DuckDB and still validates keys.
		auto encode_dict_child_map = [&](bool key_valid) {
			return encode_single_column(1, [&](Serializer &obj) {
				write_validity(obj, {true});
				obj.WriteProperty<uint64_t>(104, "list_size", 1);
				obj.WriteList(105, "entries", 1, [&](Serializer::List &list, idx_t) {
					list.WriteObject([&](Serializer &entry) {
						entry.WriteProperty<uint64_t>(100, "offset", 0);
						entry.WriteProperty<uint64_t>(101, "length", 1);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &child) {
					child.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					const sel_t sel[1] = {0};
					child.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
					child.WriteProperty<idx_t>(92, "dict_count", 1);
					child.WriteProperty(100, "has_validity_mask", false);
					child.WriteList(103, "children", 2, [&](Serializer::List &fields, idx_t i) {
						fields.WriteObject([&](Serializer &field) {
							if (i == 0) {
								write_validity(field, {key_valid});
							} else {
								field.WriteProperty(100, "has_validity_mask", false);
							}
							int32_t val = 7;
							field.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&val), sizeof(val));
						});
					});
				});
			});
		};
		auto bad_dict_child_map = encode_dict_child_map(/*key_valid=*/false);
		DataChunk bad_dict_child_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_dict_child_map.GetData(), bad_dict_child_map.GetPosition(),
		                                           {map_type}, bad_dict_child_rows),
		                    Catch::Matchers::Contains("MAP key cannot be NULL"));

		auto good_dict_child_map = encode_dict_child_map(/*key_valid=*/true);
		DataChunk good_dict_child_rows;
		ChunkCodec::DecodeRows(good_dict_child_map.GetData(), good_dict_child_map.GetPosition(), {map_type},
		                       good_dict_child_rows);
		REQUIRE(good_dict_child_rows.GetValue(0, 0).ToString() == "{7=7}");

		auto null_map = encode_map(/*row_valid=*/false, /*child_valid=*/false, /*key_valid=*/false);
		DataChunk null_rows;
		ChunkCodec::DecodeRows(null_map.GetData(), null_map.GetPosition(), {map_type}, null_rows);
		REQUIRE(null_rows.GetValue(0, 0).IsNull());

		auto good_map = encode_map(/*row_valid=*/true, /*child_valid=*/true);
		DataChunk good_rows;
		ChunkCodec::DecodeRows(good_map.GetData(), good_map.GetPosition(), {map_type}, good_rows);
		REQUIRE_FALSE(good_rows.GetValue(0, 0).IsNull());

		auto const_child_map = encode_map(/*row_valid=*/true, /*child_valid=*/true, /*key_valid=*/true,
		                                  /*child_const=*/true);
		DataChunk const_child_rows;
		ChunkCodec::DecodeRows(const_child_map.GetData(), const_child_map.GetPosition(), {map_type}, const_child_rows);
		REQUIRE_FALSE(const_child_rows.GetValue(0, 0).IsNull());

		auto bad_const_entry_map = encode_map(/*row_valid=*/true, /*child_valid=*/false, /*key_valid=*/true,
		                                      /*child_const=*/true);
		DataChunk bad_const_entry_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_const_entry_map.GetData(), bad_const_entry_map.GetPosition(),
		                                           {map_type}, bad_const_entry_rows),
		                    Catch::Matchers::Contains("MAP entry cannot be NULL"));

		auto bad_const_key_map = encode_map(/*row_valid=*/true, /*child_valid=*/true, /*key_valid=*/false,
		                                    /*child_const=*/true);
		DataChunk bad_const_key_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_const_key_map.GetData(), bad_const_key_map.GetPosition(),
		                                           {map_type}, bad_const_key_rows),
		                    Catch::Matchers::Contains("MAP key cannot be NULL"));

		// CONSTANT_VECTOR MAP child with 2048 overlapping 1,000,000-element rows (32 GiB materialized) is rejected as
		// a materialization bomb, while a bounded overlapping CONSTANT_VECTOR MAP child (2048 x 1000) validates in
		// O(1), and overlapping FLAT_VECTOR MAP rows with nullable child/key validity are bounded by the wire budget.
		{
			auto make_const_map = [&](uint64_t map_len) {
				return encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", map_len);
					obj.WriteList(105, "entries", STANDARD_VECTOR_SIZE, [&](Serializer::List &list, idx_t) {
						list.WriteObject([&](Serializer &entry) {
							entry.WriteProperty<uint64_t>(100, "offset", 0);
							entry.WriteProperty<uint64_t>(101, "length", map_len);
						});
					});
					obj.WriteObject(106, "child", [&](Serializer &child) {
						child.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
						child.WriteProperty(100, "has_validity_mask", false);
						child.WriteList(103, "children", 2, [&](Serializer::List &fields, idx_t) {
							fields.WriteObject([&](Serializer &field) {
								field.WriteProperty(100, "has_validity_mask", false);
								int32_t val = 7;
								field.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&val), sizeof(val));
							});
						});
					});
				});
			};
			auto huge_const_map = make_const_map(1000000);
			DataChunk huge_const_rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(huge_const_map.GetData(), huge_const_map.GetPosition(),
			                                           {map_type}, huge_const_rows),
			                    Catch::Matchers::Contains("list materialization exceeds wire budget"));

			auto bounded_const_map = make_const_map(1000);
			DataChunk bounded_const_rows;
			ChunkCodec::DecodeRows(bounded_const_map.GetData(), bounded_const_map.GetPosition(), {map_type},
			                       bounded_const_rows);
			REQUIRE(bounded_const_rows.size() == STANDARD_VECTOR_SIZE);

			// Overlapping FLAT_VECTOR MAP rows sharing a child slice (with an unreferenced NULL slot) merge intervals
			// and validate every referenced child slot once in O(N log N + list_size) instead of tripping a step limit.
			constexpr idx_t MAP_LEN = 1000;
			auto overlapping_map = encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(104, "list_size", MAP_LEN + 1);
				obj.WriteList(105, "entries", STANDARD_VECTOR_SIZE, [&](Serializer::List &list, idx_t) {
					list.WriteObject([&](Serializer &entry) {
						entry.WriteProperty<uint64_t>(100, "offset", 0);
						entry.WriteProperty<uint64_t>(101, "length", MAP_LEN);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &child) {
					vector<bool> child_valid(MAP_LEN + 1, true);
					child_valid[MAP_LEN] = false;
					write_validity(child, child_valid);
					child.WriteList(103, "children", 2, [&](Serializer::List &fields, idx_t) {
						fields.WriteObject([&](Serializer &field) {
							write_validity(field, child_valid);
							vector<int32_t> vals(MAP_LEN + 1, 7);
							field.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(vals.data()),
							                    vals.size() * sizeof(int32_t));
						});
					});
				});
			});
			DataChunk overlapping_map_rows;
			ChunkCodec::DecodeRows(overlapping_map.GetData(), overlapping_map.GetPosition(), {map_type},
			                       overlapping_map_rows);
			REQUIRE(overlapping_map_rows.size() == STANDARD_VECTOR_SIZE);

			// Legitimate sliced MAP chunks with unreferenced NULL child slots (both SQL map_from_entries and
			// Vector::SetValue NULL rows) round-trip cleanly on both compressed=false and compressed=true.
			{
				auto &alloc = Allocator::DefaultAllocator();
				DuckDB db(nullptr);
				Connection conn(db);
				auto res = Run(conn, "SELECT map_from_entries(entries) FROM ("
				                     "SELECT i, CASE WHEN i = 0 THEN [(k, k) FOR k IN range(1000)] "
				                     "ELSE [NULL::STRUCT(k INT, v INT)] END AS entries FROM range(2) t(i) "
				                     "WHERE i = 0)");
				auto base_chunk = res->Fetch();
				REQUIRE(base_chunk);
				REQUIRE(base_chunk->size() == 1);
				SelectionVector zero_sel(STANDARD_VECTOR_SIZE);
				for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
					zero_sel.set_index(r, 0);
				}
				DataChunk sliced_map;
				sliced_map.Initialize(alloc, base_chunk->GetTypes(), STANDARD_VECTOR_SIZE);
				sliced_map.data[0].Slice(base_chunk->data[0], zero_sel, STANDARD_VECTOR_SIZE);
				sliced_map.SetChildCardinality(STANDARD_VECTOR_SIZE);
				for (const bool compressed : {false, true}) {
					auto msgs = ChunkCodec::Encode(0, sliced_map, compressed, alloc);
					REQUIRE(msgs.size() == 1);
					DataChunk decoded;
					ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), sliced_map.GetTypes(), decoded,
					                       alloc);
					decoded.Verify();
					REQUIRE(decoded.size() == STANDARD_VECTOR_SIZE);
					REQUIRE(decoded.GetValue(0, 0) == base_chunk->GetValue(0, 0));
					REQUIRE(decoded.GetValue(0, STANDARD_VECTOR_SIZE - 1) == base_chunk->GetValue(0, 0));
				}

				// FLAT_VECTOR MAP child with CONSTANT_VECTOR(NULL) key and CONSTANT_VECTOR(valid with mask) key:
				// UINT32_MAX list_size (34 GiB) is rejected by the materialization wire budget, while a bounded large
				// list_size validates key NULL invariants in O(1).
				auto encode_const_key_map = [&](bool key_valid, uint64_t list_len) {
					return encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", list_len);
						obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", list_len);
							});
						});
						obj.WriteObject(106, "child", [&](Serializer &ch) {
							ch.WriteProperty(100, "has_validity_mask", false);
							ch.WriteList(103, "children", 2, [&](Serializer::List &fl, idx_t fi) {
								fl.WriteObject([&](Serializer &f) {
									f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
									if (fi == 0) {
										f.WriteProperty(100, "has_validity_mask", true);
										const uint64_t mask = key_valid ? 1ULL : 0ULL;
										f.WriteProperty(101, "validity", reinterpret_cast<const_data_ptr_t>(&mask),
										                ValidityMask::ValidityMaskSize(1));
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
									}
									const int32_t v = 7;
									f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
								});
							});
						});
					});
				};
				auto huge_const_key = encode_const_key_map(/*key_valid=*/true, NumericLimits<uint32_t>::Maximum());
				DataChunk ck_rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(huge_const_key.GetData(), huge_const_key.GetPosition(), {map_type}, ck_rows),
				    Catch::Matchers::Contains("list materialization exceeds wire budget"));
				auto bad_const_key = encode_const_key_map(/*key_valid=*/false, 100000);
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(bad_const_key.GetData(), bad_const_key.GetPosition(), {map_type}, ck_rows),
				    Catch::Matchers::Contains("MAP key cannot be NULL"));
				auto ok_const_key = encode_const_key_map(/*key_valid=*/true, 100000);
				ChunkCodec::DecodeRows(ok_const_key.GetData(), ok_const_key.GetPosition(), {map_type}, ck_rows);
				REQUIRE(ck_rows.size() == 1);
			}
		}
	}
	{
		auto make_enum = [](idx_t size) {
			Vector dict(LogicalType::VARCHAR, size);
			for (idx_t i = 0; i < size; i++) {
				FlatVector::GetDataMutable<string_t>(dict)[i] = StringVector::AddString(dict, "e" + to_string(i));
			}
			return LogicalType::ENUM(dict, size);
		};
		auto check_enum_u8 = make_enum(2);
		auto check_enum_u16 = make_enum(300);
		auto check_enum_u32 = make_enum(70000);
		auto test_enum = [&](const LogicalType &enum_type, const_data_ptr_t bad_bytes, const_data_ptr_t good_bytes,
		                     idx_t elem_size) {
			auto bad = encode_single_column(2, [&](Serializer &obj) {
				write_validity(obj, {false, true});
				vector<data_t> data(elem_size * 2, 0);
				memcpy(data.data(), bad_bytes, elem_size);
				memcpy(data.data() + elem_size, bad_bytes, elem_size);
				obj.WriteProperty(102, "data", data.data(), data.size());
			});
			DataChunk bad_rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad.GetData(), bad.GetPosition(), {enum_type}, bad_rows),
			                    Catch::Matchers::Contains("ENUM index out of range"));

			auto good = encode_single_column(2, [&](Serializer &obj) {
				write_validity(obj, {false, true});
				vector<data_t> data(elem_size * 2, 0);
				memcpy(data.data(), bad_bytes, elem_size);
				memcpy(data.data() + elem_size, good_bytes, elem_size);
				obj.WriteProperty(102, "data", data.data(), data.size());
			});
			DataChunk good_rows;
			ChunkCodec::DecodeRows(good.GetData(), good.GetPosition(), {enum_type}, good_rows);
			REQUIRE(good_rows.GetValue(0, 0).IsNull());
			REQUIRE(good_rows.GetValue(0, 1).ToString() == "e1");
		};
		const uint8_t bad8 = 2, good8 = 1;
		const uint16_t bad16 = 300, good16 = 1;
		const uint32_t bad32 = 70000, good32 = 1;
		test_enum(check_enum_u8, &bad8, &good8, sizeof(uint8_t));
		test_enum(check_enum_u16, reinterpret_cast<const_data_ptr_t>(&bad16),
		          reinterpret_cast<const_data_ptr_t>(&good16), sizeof(uint16_t));
		test_enum(check_enum_u32, reinterpret_cast<const_data_ptr_t>(&bad32),
		          reinterpret_cast<const_data_ptr_t>(&good32), sizeof(uint32_t));
	}
	{
		auto encode_bit = [&](const string &raw, bool valid) {
			return encode_single_column(1, [&](Serializer &obj) {
				write_validity(obj, {valid});
				obj.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(raw.size()));
				uint32_t len = NumericCast<uint32_t>(raw.size());
				obj.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
				obj.WriteProperty(109, "byte_data", const_data_ptr_cast(raw.data()), raw.size());
			});
		};
		for (const auto &bad_bit :
		     vector<pair<string, const char *>> {{string(1, '\x00'), "invalid BIT value in vector"},
		                                         {string("\x08\xff", 2), "invalid BIT value in vector"},
		                                         {string("\x03\x00", 2), "invalid BIT padding bits in vector"}}) {
			auto stream = encode_bit(bad_bit.first, true);
			DataChunk rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::BIT}, rows),
			    Catch::Matchers::Contains(bad_bit.second));
		}
		auto null_bit = encode_bit(string(1, '\x00'), false);
		DataChunk null_rows;
		ChunkCodec::DecodeRows(null_bit.GetData(), null_bit.GetPosition(), {LogicalType::BIT}, null_rows);
		REQUIRE(null_rows.GetValue(0, 0).IsNull());

		for (const auto &good_raw : {string("\x00\xaa", 2), string("\x03\xe1", 2)}) {
			auto stream = encode_bit(good_raw, true);
			DataChunk rows;
			ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::BIT}, rows);
			REQUIRE_FALSE(rows.GetValue(0, 0).ToString().empty());
		}
	}
	{
		const auto union_type = LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::BOOLEAN}});
		auto encode_union = [&](bool row_valid, bool tag_valid, uint8_t tag, bool tag_const = false,
		                        bool member0_valid = true, bool member1_valid = false) {
			return encode_single_column(1, [&](Serializer &obj) {
				write_validity(obj, {row_valid});
				obj.WriteList(103, "children", 3, [&](Serializer::List &fields, idx_t i) {
					fields.WriteObject([&](Serializer &field) {
						if (i == 0) {
							if (tag_const) {
								field.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							}
							write_validity(field, {tag_valid});
							field.WriteProperty(102, "data", &tag, 1);
						} else if (i == 1) {
							write_validity(field, {member0_valid});
							int32_t v = 42;
							field.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
						} else {
							write_flat_bool(field, {1}, {member1_valid});
						}
					});
				});
			});
		};
		for (const auto &bad_case : vector<pair<bool, uint8_t>> {{false, 0}, {true, 2}}) {
			auto stream = encode_union(/*row_valid=*/true, bad_case.first, bad_case.second);
			DataChunk rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {union_type}, rows),
			                    Catch::Matchers::Contains("UNION tag out of range"));
		}
		auto bad_const_union = encode_union(/*row_valid=*/true, /*tag_valid=*/true, 2, /*tag_const=*/true);
		DataChunk bad_const_rows;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_const_union.GetData(), bad_const_union.GetPosition(),
		                                           {union_type}, bad_const_rows),
		                    Catch::Matchers::Contains("UNION tag out of range"));

		// Non-selected member non-NULL on a valid UNION row must be rejected.
		auto overlap_union = encode_union(/*row_valid=*/true, /*tag_valid=*/true, 0, /*tag_const=*/false,
		                                  /*member0_valid=*/true, /*member1_valid=*/true);
		DataChunk overlap_rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(overlap_union.GetData(), overlap_union.GetPosition(), {union_type}, overlap_rows),
		    Catch::Matchers::Contains("UNION non-selected member must be NULL"));

		auto null_union = encode_union(/*row_valid=*/false, /*tag_valid=*/false, 99, /*tag_const=*/false,
		                               /*member0_valid=*/false, /*member1_valid=*/false);
		DataChunk null_rows;
		ChunkCodec::DecodeRows(null_union.GetData(), null_union.GetPosition(), {union_type}, null_rows);
		REQUIRE(null_rows.GetValue(0, 0).IsNull());

		auto good_union = encode_union(/*row_valid=*/true, /*tag_valid=*/true, 0);
		DataChunk good_rows;
		ChunkCodec::DecodeRows(good_union.GetData(), good_union.GetPosition(), {union_type}, good_rows);
		REQUIRE(good_rows.GetValue(0, 0).ToString() == "42");

		auto good_const_union = encode_union(/*row_valid=*/true, /*tag_valid=*/true, 0, /*tag_const=*/true);
		DataChunk good_const_rows;
		ChunkCodec::DecodeRows(good_const_union.GetData(), good_const_union.GetPosition(), {union_type},
		                       good_const_rows);
		REQUIRE(good_const_rows.GetValue(0, 0).ToString() == "42");
	}

	// Domain invariants: DECIMAL, TIME, TIME_NS, TIME_TZ, BIGNUM, TYPE, and STRUCT parent-NULL-to-child-NULL.
	{
		auto check_dec = [&](const LogicalType &dec_type, const_data_ptr_t bad_bytes, const_data_ptr_t good_bytes,
		                     idx_t width_bytes) {
			auto bad = encode_single_column(2, [&](Serializer &obj) {
				write_validity(obj, {false, true});
				vector<data_t> data(width_bytes * 2, 0);
				memcpy(data.data() + width_bytes, bad_bytes, width_bytes);
				obj.WriteProperty(102, "data", data.data(), data.size());
			});
			DataChunk bad_rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad.GetData(), bad.GetPosition(), {dec_type}, bad_rows),
			                    Catch::Matchers::Contains("DECIMAL value out of range for declared width"));

			auto good = encode_single_column(2, [&](Serializer &obj) {
				write_validity(obj, {false, true});
				vector<data_t> data(width_bytes * 2, 0);
				memcpy(data.data() + width_bytes, good_bytes, width_bytes);
				obj.WriteProperty(102, "data", data.data(), data.size());
			});
			DataChunk good_rows;
			ChunkCodec::DecodeRows(good.GetData(), good.GetPosition(), {dec_type}, good_rows);
			REQUIRE(good_rows.GetValue(0, 0).IsNull());
			REQUIRE_FALSE(good_rows.GetValue(0, 1).ToString().empty());
		};
		const int16_t bad16 = 10000, good16 = 9999;
		const int32_t bad32 = NumericLimits<int32_t>::Minimum(), good32 = -999999999;
		const int64_t bad64 = NumericLimits<int64_t>::Minimum(), good64 = 12345;
		const hugeint_t bad128 = NumericLimits<hugeint_t>::Minimum(), good128 = hugeint_t(123456);
		check_dec(LogicalType::DECIMAL(4, 4), reinterpret_cast<const_data_ptr_t>(&bad16),
		          reinterpret_cast<const_data_ptr_t>(&good16), sizeof(int16_t));
		check_dec(LogicalType::DECIMAL(9, 2), reinterpret_cast<const_data_ptr_t>(&bad32),
		          reinterpret_cast<const_data_ptr_t>(&good32), sizeof(int32_t));
		check_dec(LogicalType::DECIMAL(18, 2), reinterpret_cast<const_data_ptr_t>(&bad64),
		          reinterpret_cast<const_data_ptr_t>(&good64), sizeof(int64_t));
		check_dec(LogicalType::DECIMAL(38, 2), reinterpret_cast<const_data_ptr_t>(&bad128),
		          reinterpret_cast<const_data_ptr_t>(&good128), sizeof(hugeint_t));
	}
	{
		auto encode_fixed64 = [&](uint64_t raw, bool valid) {
			return encode_single_column(1, [&](Serializer &obj) {
				write_validity(obj, {valid});
				obj.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&raw), sizeof(raw));
			});
		};
		for (const int64_t bad_t : {int64_t(-1), Interval::MICROS_PER_DAY + 1}) {
			auto s = encode_fixed64(static_cast<uint64_t>(bad_t), true);
			DataChunk rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s.GetData(), s.GetPosition(), {LogicalType::TIME}, rows),
			                    Catch::Matchers::Contains("TIME value out of range"));
		}
		{
			auto s_ok = encode_fixed64(1000ULL, true);
			DataChunk rows;
			ChunkCodec::DecodeRows(s_ok.GetData(), s_ok.GetPosition(), {LogicalType::TIME}, rows);
			REQUIRE_FALSE(rows.GetValue(0, 0).ToString().empty());
		}
		for (const int64_t bad_tns : {int64_t(-1), Interval::NANOS_PER_DAY + 1}) {
			auto s = encode_fixed64(static_cast<uint64_t>(bad_tns), true);
			DataChunk rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s.GetData(), s.GetPosition(), {LogicalType::TIME_NS}, rows),
			                    Catch::Matchers::Contains("TIME_NS value out of range"));
		}
		{
			auto s_ok = encode_fixed64(1000ULL, true);
			DataChunk rows;
			ChunkCodec::DecodeRows(s_ok.GetData(), s_ok.GetPosition(), {LogicalType::TIME_NS}, rows);
			REQUIRE_FALSE(rows.GetValue(0, 0).ToString().empty());
		}
		{
			dtime_tz_t bad_time_tz;
			bad_time_tz.bits = (100ULL * static_cast<uint64_t>(Interval::MICROS_PER_HOUR)) << 24;
			auto s1 = encode_fixed64(bad_time_tz.bits, true);
			DataChunk rows1;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s1.GetData(), s1.GetPosition(), {LogicalType::TIME_TZ}, rows1),
			                    Catch::Matchers::Contains("TIME_TZ value out of range"));

			dtime_tz_t bad_off_tz;
			bad_off_tz.bits = dtime_tz_t::OFFSET_MASK;
			auto s2 = encode_fixed64(bad_off_tz.bits, true);
			DataChunk rows2;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s2.GetData(), s2.GetPosition(), {LogicalType::TIME_TZ}, rows2),
			                    Catch::Matchers::Contains("TIME_TZ value out of range"));

			auto s_null = encode_fixed64(bad_time_tz.bits, false);
			DataChunk rows_null;
			ChunkCodec::DecodeRows(s_null.GetData(), s_null.GetPosition(), {LogicalType::TIME_TZ}, rows_null);
			REQUIRE(rows_null.GetValue(0, 0).IsNull());

			const dtime_tz_t good_tz(dtime_t(1000), 0);
			auto s_ok = encode_fixed64(good_tz.bits, true);
			DataChunk rows_ok;
			ChunkCodec::DecodeRows(s_ok.GetData(), s_ok.GetPosition(), {LogicalType::TIME_TZ}, rows_ok);
			REQUIRE_FALSE(rows_ok.GetValue(0, 0).ToString().empty());
		}
	}
	{
		auto encode_varchar_raw = [&](const string &raw, bool valid) {
			return encode_single_column(1, [&](Serializer &obj) {
				write_validity(obj, {valid});
				obj.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(raw.size()));
				const uint32_t len = NumericCast<uint32_t>(raw.size());
				obj.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
				obj.WriteProperty(109, "byte_data", const_data_ptr_cast(raw.data()), raw.size());
			});
		};
		// VARCHAR UTF-8 validation: reject invalid UTF-8 sequences in plain VARCHAR and in VARIANT.keys.
		{
			auto s_bad_utf8 = encode_varchar_raw(string("\xff\xfe", 2), true);
			DataChunk bad_utf8_rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s_bad_utf8.GetData(), s_bad_utf8.GetPosition(),
			                                           {LogicalType::VARCHAR}, bad_utf8_rows),
			                    Catch::Matchers::Contains("VARCHAR value is not valid UTF-8"));

			auto s_null_utf8 = encode_varchar_raw(string("\xff\xfe", 2), false);
			DataChunk null_utf8_rows;
			ChunkCodec::DecodeRows(s_null_utf8.GetData(), s_null_utf8.GetPosition(), {LogicalType::VARCHAR},
			                       null_utf8_rows);
			REQUIRE(null_utf8_rows.GetValue(0, 0).IsNull());

			auto s_good_utf8 = encode_varchar_raw("hello", true);
			DataChunk good_utf8_rows;
			ChunkCodec::DecodeRows(s_good_utf8.GetData(), s_good_utf8.GetPosition(), {LogicalType::VARCHAR},
			                       good_utf8_rows);
			REQUIRE(good_utf8_rows.GetValue(0, 0).ToString() == "hello");

			// Invalid UTF-8 inside VARIANT.keys (LIST(VARCHAR)) must also be rejected.
			auto bad_variant_key = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
					flist.WriteObject([&](Serializer &f) {
						if (fi == 0) {
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<uint64_t>(104, "list_size", 1);
							f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
								el.WriteObject([&](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", 1);
								});
							});
							f.WriteObject(106, "child", [&](Serializer &c) {
								c.WriteProperty(100, "has_validity_mask", false);
								const string raw("\xff\xfe", 2);
								c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(raw.size()));
								const uint32_t len = 2;
								c.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len),
								                sizeof(len));
								c.WriteProperty(109, "byte_data", const_data_ptr_cast(raw.data()), raw.size());
							});
						} else if (fi == 1) {
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<uint64_t>(104, "list_size", 0);
							f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
								el.WriteObject([&](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", 0);
								});
							});
							f.WriteObject(106, "child", [&](Serializer &c) {
								c.WriteProperty(100, "has_validity_mask", false);
								c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
									cl.WriteObject([&](Serializer &cf) {
										cf.WriteProperty(100, "has_validity_mask", false);
										cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
									});
								});
							});
						} else if (fi == 2) {
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<uint64_t>(104, "list_size", 1);
							f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
								el.WriteObject([&](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", 1);
								});
							});
							f.WriteObject(106, "child", [&](Serializer &c) {
								c.WriteProperty(100, "has_validity_mask", false);
								c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
									cl.WriteObject([&](Serializer &cf) {
										cf.WriteProperty(100, "has_validity_mask", false);
										if (ci == 0) {
											const uint8_t tid = static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE);
											cf.WriteProperty(102, "data", &tid, 1);
										} else {
											uint32_t zero = 0;
											cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&zero),
											                 sizeof(zero));
										}
									});
								});
							});
						} else {
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
							const uint32_t zero = 0;
							f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&zero),
							                sizeof(zero));
							f.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
						}
					});
				});
			});
			DataChunk bad_vkey_rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_variant_key.GetData(), bad_variant_key.GetPosition(),
			                                           {LogicalType::VARIANT()}, bad_vkey_rows),
			                    Catch::Matchers::Contains("VARCHAR value is not valid UTF-8"));
		}

		// BIGNUM validation: too short, header mismatch, -0, leading zero, plus valid positive & negative values.
		for (const auto &bad_bn : vector<pair<string, const char *>> {
		         {string("\x80\x00\x01", 3), "BIGNUM payload is too short"},
		         {string("\x80\x00\x05\x01", 4), "BIGNUM encoding is malformed"},
		         {string("\x7f\xff\xfe\xff", 4), "BIGNUM encoding is malformed"},
		         {string("\x80\x00\x02\x00\x01", 5), "BIGNUM encoding is malformed"},
		     }) {
			auto s = encode_varchar_raw(bad_bn.first, true);
			DataChunk rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s.GetData(), s.GetPosition(), {LogicalType::BIGNUM}, rows),
			                    Catch::Matchers::Contains(bad_bn.second));
		}
		{
			// Valid positive (0) and negative (-1) BIGNUM payloads + NULL.
			for (const auto &good_bn : {string("\x80\x00\x01\x00", 4), string("\x7f\xff\xfe\xfe", 4)}) {
				auto s = encode_varchar_raw(good_bn, true);
				DataChunk rows;
				ChunkCodec::DecodeRows(s.GetData(), s.GetPosition(), {LogicalType::BIGNUM}, rows);
				REQUIRE_FALSE(rows.GetValue(0, 0).ToString().empty());
			}
			auto s_null = encode_varchar_raw("", false);
			DataChunk rows_null;
			ChunkCodec::DecodeRows(s_null.GetData(), s_null.GetPosition(), {LogicalType::BIGNUM}, rows_null);
			REQUIRE(rows_null.GetValue(0, 0).IsNull());
		}

		// TYPE validation: deeply nested blob (stack overflow guard), trailing bytes, bare STRUCT, and valid
		// round-trip.
		{
			// Build a 10,000-deep nested LIST LogicalType blob manually to verify nesting limit blocks stack overflow.
			MemoryStream deep_blob;
			const uint16_t fid_id = 100;
			const uint8_t list_id = static_cast<uint8_t>(LogicalTypeId::LIST);
			const uint16_t fid_ti = 101;
			const uint8_t non_null = 1;
			const uint16_t fid_type = 100;
			const uint8_t list_ti = static_cast<uint8_t>(LogicalTypeInfoType::LIST_TYPE_INFO);
			const uint16_t fid_child = 200;
			for (idx_t d = 0; d < 10000; d++) {
				deep_blob.Write(fid_id);
				deep_blob.Write(list_id);
				deep_blob.Write(fid_ti);
				deep_blob.Write(non_null);
				deep_blob.Write(fid_type);
				deep_blob.Write(list_ti);
				deep_blob.Write(fid_child);
			}
			const string deep_str(const_char_ptr_cast(deep_blob.GetData()), deep_blob.GetPosition());
			auto s_deep = encode_varchar_raw(deep_str, true);
			DataChunk rows_deep;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(s_deep.GetData(), s_deep.GetPosition(), {LogicalType::TYPE()}, rows_deep),
			    Catch::Matchers::Contains("MALFORMED_ROWS"));

			const auto valid_type_val = Value::TYPE(LogicalType::LIST(LogicalType::INTEGER));
			const auto &valid_type_bytes = StringValue::Get(valid_type_val);
			auto s_trailing = encode_varchar_raw(valid_type_bytes + "x", true);
			DataChunk rows_trailing;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(s_trailing.GetData(), s_trailing.GetPosition(),
			                                           {LogicalType::TYPE()}, rows_trailing),
			                    Catch::Matchers::Contains("unexpected trailing bytes in TYPE value"));

			const auto bare_struct_val = Value::TYPE(LogicalType(LogicalTypeId::STRUCT));
			auto s_bare = encode_varchar_raw(StringValue::Get(bare_struct_val), true);
			DataChunk rows_bare;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(s_bare.GetData(), s_bare.GetPosition(), {LogicalType::TYPE()}, rows_bare),
			    Catch::Matchers::Contains("STRUCT wire type is missing child type info"));

			auto s_ok = encode_varchar_raw(valid_type_bytes, true);
			DataChunk rows_ok;
			ChunkCodec::DecodeRows(s_ok.GetData(), s_ok.GetPosition(), {LogicalType::TYPE()}, rows_ok);
			REQUIRE(rows_ok.GetValue(0, 0).ToString() == "INTEGER[]");

			auto s_null = encode_varchar_raw("", false);
			DataChunk rows_null;
			ChunkCodec::DecodeRows(s_null.GetData(), s_null.GetPosition(), {LogicalType::TYPE()}, rows_null);
			REQUIRE(rows_null.GetValue(0, 0).IsNull());
		}
	}
	{
		// STRUCT parent-NULL-to-child-NULL invariant (across flat, constant, sequence, dictionary, and shredded
		// children).
		const auto st_int = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
		auto bad_flat_child = encode_single_column(1, [&](Serializer &obj) {
			write_validity(obj, {false});
			obj.WriteList(103, "children", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &child) {
					child.WriteProperty(100, "has_validity_mask", false);
					int32_t v = 42;
					child.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
				});
			});
		});
		DataChunk bad_rows1;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(bad_flat_child.GetData(), bad_flat_child.GetPosition(), {st_int}, bad_rows1),
		    Catch::Matchers::Contains("NULL STRUCT row cannot have non-NULL child"));

		auto bad_seq_child = encode_single_column(1, [&](Serializer &obj) {
			write_validity(obj, {false});
			obj.WriteList(103, "children", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &child) {
					child.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
					child.WriteProperty<int64_t>(91, "seq_start", 0);
					child.WriteProperty<int64_t>(92, "seq_increment", 1);
				});
			});
		});
		DataChunk bad_rows2;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(bad_seq_child.GetData(), bad_seq_child.GetPosition(), {st_int}, bad_rows2),
		    Catch::Matchers::Contains("NULL STRUCT row cannot have non-NULL child"));

		const auto st_var = LogicalType::STRUCT({{"v", LogicalType::VARIANT()}});
		auto bad_shredded_child = encode_single_column(1, [&](Serializer &obj) {
			write_validity(obj, {false});
			obj.WriteList(103, "children", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &child) {
					const auto st = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", LogicalType::INTEGER}});
					Vector uv(VariantShredding::GetUnshreddedType(), 1);
					FlatVector::SetNull(uv, 0, true);
					FlatVector::SetSize(uv, 1);
					child.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
					child.WriteProperty(91, "shredded_type", st);
					child.WriteObject(92, "shredded_data", [&](Serializer &sdata) {
						sdata.WriteProperty(100, "has_validity_mask", false);
						sdata.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
							flist.WriteObject([&](Serializer &f) {
								if (fi == 0) {
									uv.Serialize(f, false);
								} else {
									f.WriteProperty(100, "has_validity_mask", false);
									int32_t v = 1;
									f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
								}
							});
						});
					});
				});
			});
		});
		DataChunk bad_rows3;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(bad_shredded_child.GetData(), bad_shredded_child.GetPosition(), {st_var}, bad_rows3),
		    Catch::Matchers::Contains("NULL STRUCT row cannot have non-NULL child"));

		// Valid NULL STRUCT with NULL child passes DataChunk::Verify() under VERIFY_VECTORS.
		auto good_null_struct = encode_single_column(1, [&](Serializer &obj) {
			write_validity(obj, {false});
			obj.WriteList(103, "children", 1, [&](Serializer::List &list, idx_t) {
				list.WriteObject([&](Serializer &child) {
					write_validity(child, {false});
					int32_t v = 0;
					child.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
				});
			});
		});
		DataChunk good_rows;
		ChunkCodec::DecodeRows(good_null_struct.GetData(), good_null_struct.GetPosition(), {st_int}, good_rows);
		REQUIRE(good_rows.GetValue(0, 0).IsNull());
		const auto saved_mode = DBConfigOptions::global_verification_mode;
		DBConfigOptions::global_verification_mode = DebugVerificationMode::VERIFY_VECTORS;
		try {
			good_rows.Verify();
			DBConfigOptions::global_verification_mode = saved_mode;
		} catch (...) {
			DBConfigOptions::global_verification_mode = saved_mode;
			throw;
		}
	}

	// Hardened wire validation regressions: full shredded overlay row key, dictionary slice materialization budget,
	// ARRAY child FLAT_VECTOR requirement, checked LogicalType/ENUM deserialization, O(1)/budgeted STRUCT/UNION/VARIANT
	// loops on huge CONSTANT_VECTOR lists, and strict GEOMETRY/SPATIAL/VARIANT WKB validation.
	{
		struct LimitData : PrivateAllocatorData {
			idx_t limit = 1ULL << 20;
			idx_t current = 0;
			idx_t peak = 0;
		};
		auto make_bounded_alloc = [](idx_t limit_bytes, LimitData *&out_ptr) {
			auto ldata = make_uniq<LimitData>();
			ldata->limit = limit_bytes;
			out_ptr = ldata.get();
			return Allocator(
			    [](PrivateAllocatorData *priv, idx_t sz) -> data_ptr_t {
				    auto &d = *static_cast<LimitData *>(priv);
				    if (sz > d.limit || d.current > d.limit - sz) {
					    throw OutOfMemoryException("bounded test allocator exceeded limit");
				    }
				    d.current += sz;
				    d.peak = MaxValue(d.peak, d.current);
				    return Allocator::DefaultAllocate(priv, sz);
			    },
			    [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t sz) {
				    static_cast<LimitData *>(priv)->current -= sz;
				    Allocator::DefaultFree(priv, ptr, sz);
			    },
			    [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t old_sz, idx_t new_sz) -> data_ptr_t {
				    auto &d = *static_cast<LimitData *>(priv);
				    if (new_sz > d.limit || (d.current - old_sz) > d.limit - new_sz) {
					    throw OutOfMemoryException("bounded test allocator exceeded limit");
				    }
				    d.current = d.current - old_sz + new_sz;
				    d.peak = MaxValue(d.peak, d.current);
				    return Allocator::DefaultReallocate(priv, ptr, old_sz, new_sz);
			    },
			    std::move(ldata));
		};

		// 1. SHREDDED_VECTOR overlay memoization must include keys_entry, children_entry, and data_blobs index so two
		// rows sharing identical values_entry cannot skip duplicate-key validation on row 1 (top-level and in LIST).
		{
			const auto unshredded_type = VariantShredding::GetUnshreddedType();
			const auto wrapped_int = LogicalType::STRUCT(
			    {{"typed_value", LogicalType::INTEGER}, {"untyped_value_index", LogicalType::UINTEGER}});
			const auto obj_typed = LogicalType::STRUCT({{"a", wrapped_int}});
			const auto wrapped_obj =
			    LogicalType::STRUCT({{"typed_value", obj_typed}, {"untyped_value_index", LogicalType::UINTEGER}});
			const auto write_shared_values_unshredded = [&](Serializer &u, bool vary_by_blob) {
				u.WriteProperty(100, "has_validity_mask", false);
				u.WriteList(103, "children", 4, [&](Serializer::List &flist, idx_t fi) {
					flist.WriteObject([&](Serializer &f) {
						if (fi == 0) {
							// keys: ["b", "a"]
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<uint64_t>(104, "list_size", 2);
							f.WriteList(105, "entries", 2, [&](Serializer::List &el, idx_t r) {
								el.WriteObject([&](Serializer &e) {
									if (vary_by_blob) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 2);
									} else {
										e.WriteProperty<uint64_t>(100, "offset", r);
										e.WriteProperty<uint64_t>(101, "length", 1);
									}
								});
							});
							f.WriteObject(106, "child", [&](Serializer &c) {
								c.WriteProperty(100, "has_validity_mask", false);
								const string raw = "ba";
								c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(raw.size()));
								const uint32_t lens[2] = {1, 1};
								c.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(lens),
								                sizeof(lens));
								c.WriteProperty(109, "byte_data", const_data_ptr_cast(raw.data()), raw.size());
							});
						} else if (fi == 1) {
							// children: row 0 -> key 0 ("b"), row 1 -> key 1 ("a") when vary_by_blob, else key 0
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<uint64_t>(104, "list_size", 2);
							f.WriteList(105, "entries", 2, [&](Serializer::List &el, idx_t) {
								el.WriteObject([&](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", vary_by_blob ? 2 : 1);
								});
							});
							f.WriteObject(106, "child", [&](Serializer &c) {
								c.WriteProperty(100, "has_validity_mask", false);
								c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
									cl.WriteObject([&](Serializer &cf) {
										cf.WriteProperty(100, "has_validity_mask", false);
										const uint32_t vals[2] = {ci == 0 ? 0U : 1U, ci == 0 ? 1U : 1U};
										cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(vals),
										                 sizeof(vals));
									});
								});
							});
						} else if (fi == 2) {
							// values: BOTH rows share identical values_entry = {0, 2}: [OBJECT@0, BOOL_TRUE@0]
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteProperty<uint64_t>(104, "list_size", 2);
							f.WriteList(105, "entries", 2, [&](Serializer::List &el, idx_t) {
								el.WriteObject([&](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", 2);
								});
							});
							f.WriteObject(106, "child", [&](Serializer &c) {
								c.WriteProperty(100, "has_validity_mask", false);
								c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
									cl.WriteObject([&](Serializer &cf) {
										cf.WriteProperty(100, "has_validity_mask", false);
										if (ci == 0) {
											const uint8_t tids[2] = {
											    static_cast<uint8_t>(VariantLogicalType::OBJECT),
											    static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE)};
											cf.WriteProperty(102, "data", tids, sizeof(tids));
										} else {
											const uint32_t offs[2] = {0U, 0U};
											cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(offs),
											                 sizeof(offs));
										}
									});
								});
							});
						} else {
							// data blobs: when vary_by_blob, row 0 = "\x01\x00" (child 0 -> "b"), row 1 = "\x01\x01"
							// (child 1 -> "a"); else both "\x01\x00" (row 0 key "b", row 1 key "a" via keys_entry).
							f.WriteProperty(100, "has_validity_mask", false);
							const string b0("\x01\x00", 2);
							const string b1(vary_by_blob ? "\x01\x01" : "\x01\x00", 2);
							const string all = b0 + b1;
							f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(all.size()));
							const uint32_t lens[2] = {2, 2};
							f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(lens), sizeof(lens));
							f.WriteProperty(109, "byte_data", const_data_ptr_cast(all.data()), all.size());
						}
					});
				});
			};
			auto write_wrapped_obj_elems = [&](Serializer &s, idx_t n) {
				s.WriteProperty(100, "has_validity_mask", false);
				s.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
					flist.WriteObject([&](Serializer &f) {
						if (fi == 0) {
							f.WriteProperty(100, "has_validity_mask", false);
							f.WriteList(103, "children", 1, [&](Serializer::List &al, idx_t) {
								al.WriteObject([&](Serializer &af) {
									af.WriteProperty(100, "has_validity_mask", false);
									af.WriteList(103, "children", 2, [&](Serializer::List &wl, idx_t wi) {
										wl.WriteObject([&](Serializer &wf) {
											wf.WriteProperty(100, "has_validity_mask", false);
											vector<uint32_t> vals(n, wi == 0 ? 7U : 0U);
											wf.WriteProperty(102, "data",
											                 reinterpret_cast<const_data_ptr_t>(vals.data()),
											                 vals.size() * sizeof(uint32_t));
										});
									});
								});
							});
						} else {
							f.WriteProperty(100, "has_validity_mask", false);
							vector<uint32_t> ovs(n, 1U);
							f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(ovs.data()),
							                ovs.size() * sizeof(uint32_t));
						}
					});
				});
			};
			for (bool vary_by_blob : {false, true}) {
				const auto st_top = LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", wrapped_obj}});
				auto bad_top = encode_single_column(2, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
					obj.WriteProperty(91, "shredded_type", st_top);
					obj.WriteObject(92, "shredded_data", [&](Serializer &sd) {
						sd.WriteProperty(100, "has_validity_mask", false);
						sd.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
							flist.WriteObject([&](Serializer &f) {
								if (fi == 0) {
									write_shared_values_unshredded(f, vary_by_blob);
								} else {
									write_wrapped_obj_elems(f, 2);
								}
							});
						});
					});
				});
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(bad_top.GetData(), bad_top.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains("shredded variant object overlay duplicates shredded field"));

				const auto st_list = LogicalType::STRUCT(
				    {{"unshredded", unshredded_type}, {"shredded", LogicalType::LIST(wrapped_obj)}});
				auto bad_list = encode_single_column(2, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
					obj.WriteProperty(91, "shredded_type", st_list);
					obj.WriteObject(92, "shredded_data", [&](Serializer &sd) {
						sd.WriteProperty(100, "has_validity_mask", false);
						sd.WriteList(103, "children", 2, [&](Serializer::List &flist, idx_t fi) {
							flist.WriteObject([&](Serializer &f) {
								if (fi == 0) {
									write_shared_values_unshredded(f, vary_by_blob);
								} else {
									f.WriteProperty(100, "has_validity_mask", false);
									f.WriteProperty<uint64_t>(104, "list_size", 1);
									f.WriteList(105, "entries", 2, [&](Serializer::List &el, idx_t) {
										el.WriteObject([&](Serializer &e) {
											e.WriteProperty<uint64_t>(100, "offset", 0);
											e.WriteProperty<uint64_t>(101, "length", 1);
										});
									});
									f.WriteObject(106, "child", [&](Serializer &c) { write_wrapped_obj_elems(c, 1); });
								}
							});
						});
					});
				});
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(bad_list.GetData(), bad_list.GetPosition(), {LogicalType::VARIANT()}, rows),
				    Catch::Matchers::Contains("shredded variant object overlay duplicates shredded field"));
			}
		}

		// 2. DICTIONARY_VECTOR pre-Slice materialization budget: block ARRAY / LIST(ARRAY) / ARRAY(LIST) / SEQUENCE
		// flattening bombs without allocating gigabytes, while accepting small legitimate sliced structures.
		{
			LimitData *lptr = nullptr;
			auto bounded = make_bounded_alloc(16ULL << 20, lptr);
			// Schema-valid ARRAY(BIGINT, 16000) (256 MB <= 256 MiB wire schema cap) exercises the inner
			// DICTIONARY_VECTOR pre-Slice materialization budget and uint32 child-count overflow checks.
			const auto big_arr = LogicalType::ARRAY(LogicalType::BIGINT, 16000);
			auto write_one_big_arr = [&](Serializer &a) {
				a.WriteProperty(100, "has_validity_mask", false);
				a.WriteProperty<uint64_t>(103, "array_size", 16000);
				a.WriteObject(104, "child", [&](Serializer &c) {
					c.WriteProperty(100, "has_validity_mask", false);
					vector<int64_t> vals(16000, 1);
					c.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(vals.data()),
					                vals.size() * sizeof(int64_t));
				});
			};
			// 2048-row DICTIONARY_VECTOR over 1-entry ARRAY(BIGINT, 16000) would materialize ~262 MB on Slice().
			auto dict_big_arr = encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				vector<sel_t> sel(STANDARD_VECTOR_SIZE, 0);
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel.data()),
				                  sel.size() * sizeof(sel_t));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				write_one_big_arr(obj);
			});
			DataChunk rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(dict_big_arr.GetData(), dict_big_arr.GetPosition(), {big_arr}, rows, bounded),
			    Catch::Matchers::Contains("materialization exceeds wire budget"));

			// LIST(ARRAY(BIGINT, 16000)) with list_size = 300000 overflows uint32 child_count on Slice().
			auto list_dict_big_arr = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(104, "list_size", 300000);
				obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", 0);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &ch) {
					ch.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					vector<sel_t> sel(300000, 0);
					ch.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel.data()),
					                 sel.size() * sizeof(sel_t));
					ch.WriteProperty<idx_t>(92, "dict_count", 1);
					write_one_big_arr(ch);
				});
			});
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(list_dict_big_arr.GetData(), list_dict_big_arr.GetPosition(),
			                                           {LogicalType::LIST(big_arr)}, rows, bounded),
			                    Catch::Matchers::Contains("array child count exceeds maximum supported size"));

			// DICTIONARY_VECTOR over ARRAY(LIST(BIGINT), 1) where LIST child is CONSTANT_VECTOR(list_size=500000):
			// flattening the ARRAY flattens the inner LIST child in-place (4 MB > 1 MiB budget).
			const auto arr_list_type = LogicalType::ARRAY(LogicalType::LIST(LogicalType::BIGINT), 1);
			auto dict_arr_const_list = encode_single_column(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				vector<sel_t> sel(STANDARD_VECTOR_SIZE, 0);
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel.data()),
				                  sel.size() * sizeof(sel_t));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(103, "array_size", 1);
				obj.WriteObject(104, "child", [&](Serializer &lc) {
					lc.WriteProperty(100, "has_validity_mask", false);
					lc.WriteProperty<uint64_t>(104, "list_size", 500000);
					lc.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 0);
						});
					});
					lc.WriteObject(106, "child", [&](Serializer &c) {
						c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
						c.WriteProperty(100, "has_validity_mask", false);
						const int64_t v = 7;
						c.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
					});
				});
			});
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(dict_arr_const_list.GetData(), dict_arr_const_list.GetPosition(),
			                                           {arr_list_type}, rows, bounded),
			                    Catch::Matchers::Contains("dictionary slice materialization exceeds wire budget"));

			// DICTIONARY_VECTOR over STRUCT with 16 SEQUENCE_VECTOR BIGINT fields at list_size = 50000 (6.4 MB > 1.6
			// MB).
			child_list_t<LogicalType> seq_fields;
			for (idx_t f = 0; f < 16; f++) {
				seq_fields.emplace_back("s" + to_string(f), LogicalType::BIGINT);
			}
			const auto seq_struct_list = LogicalType::LIST(LogicalType::STRUCT(std::move(seq_fields)));
			auto dict_seq_struct = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(104, "list_size", 50000);
				obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", 0);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &ch) {
					ch.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					vector<sel_t> sel(50000, 0);
					ch.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel.data()),
					                 sel.size() * sizeof(sel_t));
					ch.WriteProperty<idx_t>(92, "dict_count", 1);
					ch.WriteProperty(100, "has_validity_mask", false);
					ch.WriteList(103, "children", 16, [&](Serializer::List &fl, idx_t) {
						fl.WriteObject([&](Serializer &f) {
							f.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
							f.WriteProperty<int64_t>(91, "seq_start", 0);
							f.WriteProperty<int64_t>(92, "seq_increment", 1);
						});
					});
				});
			});
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(dict_seq_struct.GetData(), dict_seq_struct.GetPosition(),
			                                           {seq_struct_list}, rows, bounded),
			                    Catch::Matchers::Contains("dictionary slice materialization exceeds wire budget"));

			// Small legitimate DICTIONARY_VECTORs over ARRAY(STRUCT(a INT, b LIST(INT), c ARRAY(INT, 1)), 1),
			// DICTIONARY_VECTOR(ARRAY(LIST(VARIANT), 1)) with SHREDDED_VECTOR child, DICTIONARY(DICTIONARY), and
			// DICTIONARY(CONSTANT) exercise all estimation branches and decode cleanly.
			const auto rich_arr_type =
			    LogicalType::ARRAY(LogicalType::STRUCT({{"a", LogicalType::INTEGER},
			                                            {"b", LogicalType::LIST(LogicalType::INTEGER)},
			                                            {"c", LogicalType::ARRAY(LogicalType::INTEGER, 1)}}),
			                       1);
			auto small_dict_rich_arr = encode_single_column(2, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t sel[2] = {0, 0};
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(103, "array_size", 1);
				obj.WriteObject(104, "child", [&](Serializer &st) {
					st.WriteProperty(100, "has_validity_mask", false);
					st.WriteList(103, "children", 3, [&](Serializer::List &fl, idx_t fi) {
						fl.WriteObject([&](Serializer &f) {
							if (fi == 0) {
								f.WriteProperty(100, "has_validity_mask", false);
								const int32_t v = 9;
								f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
							} else if (fi == 1) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 1);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 1);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &lc) {
									lc.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
									const sel_t lsel[1] = {0};
									lc.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(lsel),
									                 sizeof(lsel));
									lc.WriteProperty<idx_t>(92, "dict_count", 1);
									lc.WriteProperty(100, "has_validity_mask", false);
									const int32_t lv = 4;
									lc.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&lv), sizeof(lv));
								});
							} else {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(103, "array_size", 1);
								f.WriteObject(104, "child", [&](Serializer &ac) {
									ac.WriteProperty(100, "has_validity_mask", false);
									const int32_t av = 5;
									ac.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&av), sizeof(av));
								});
							}
						});
					});
				});
			});
			DataChunk rich_rows;
			ChunkCodec::DecodeRows(small_dict_rich_arr.GetData(), small_dict_rich_arr.GetPosition(), {rich_arr_type},
			                       rich_rows, bounded);
			rich_rows.Verify();
			REQUIRE(rich_rows.size() == 2);

			// DICTIONARY(ARRAY(LIST(VARIANT), 1)) with SHREDDED_VECTOR child inside LIST exercises SHREDDED_VECTOR
			// FlattenInPlace budget (rejects huge list_size = 50000).
			const auto arr_list_var = LogicalType::ARRAY(LogicalType::LIST(LogicalType::VARIANT()), 1);
			const auto simple_shred_type = LogicalType::STRUCT(
			    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", LogicalType::INTEGER}});
			auto dict_arr_shred_list = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t sel[1] = {0};
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(103, "array_size", 1);
				obj.WriteObject(104, "child", [&](Serializer &lc) {
					lc.WriteProperty(100, "has_validity_mask", false);
					lc.WriteProperty<uint64_t>(104, "list_size", 50000);
					lc.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 0);
						});
					});
					lc.WriteObject(106, "child", [&](Serializer &sv) {
						sv.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						sv.WriteProperty(91, "shredded_type", simple_shred_type);
						sv.WriteObject(92, "shredded_data", [&](Serializer &sd) {
							sd.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							sd.WriteProperty(100, "has_validity_mask", false);
							sd.WriteList(103, "children", 2, [&](Serializer::List &fl, idx_t fi) {
								fl.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										Vector uv(VariantShredding::GetUnshreddedType(), 1);
										FlatVector::SetNull(uv, 0, true);
										FlatVector::SetSize(uv, 1);
										uv.Serialize(f, false);
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										const int32_t v = 1;
										f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
									}
								});
							});
						});
					});
				});
			});
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(dict_arr_shred_list.GetData(), dict_arr_shred_list.GetPosition(),
			                                           {arr_list_var}, rows, bounded),
			                    Catch::Matchers::Contains("dictionary slice materialization exceeds wire budget"));

			// DICTIONARY wrapping DICTIONARY, CONSTANT, and SHREDDED_VECTOR decode cleanly.
			auto dict_nested = encode_single_column(2, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t sel[2] = {0, 1};
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
				obj.WriteProperty<idx_t>(92, "dict_count", 2);
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t inner_sel[2] = {0, 0};
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(inner_sel), sizeof(inner_sel));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				obj.WriteProperty(100, "has_validity_mask", false);
				const int32_t v = 12;
				obj.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
			});
			DataChunk dn_rows;
			ChunkCodec::DecodeRows(dict_nested.GetData(), dict_nested.GetPosition(), {LogicalType::INTEGER}, dn_rows,
			                       bounded);
			REQUIRE(dn_rows.GetValue(0, 1) == Value::INTEGER(12));

			auto dict_const = encode_single_column(2, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t sel[2] = {0, 0};
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
				obj.WriteProperty(100, "has_validity_mask", false);
				const int32_t v = 13;
				obj.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
			});
			DataChunk dc_rows;
			ChunkCodec::DecodeRows(dict_const.GetData(), dict_const.GetPosition(), {LogicalType::INTEGER}, dc_rows,
			                       bounded);
			REQUIRE(dc_rows.GetValue(0, 1) == Value::INTEGER(13));

			auto dict_shred = encode_single_column(2, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t sel[2] = {0, 0};
				obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
				obj.WriteProperty<idx_t>(92, "dict_count", 1);
				obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
				obj.WriteProperty(91, "shredded_type", simple_shred_type);
				obj.WriteObject(92, "shredded_data", [&](Serializer &sd) {
					sd.WriteProperty(100, "has_validity_mask", false);
					sd.WriteList(103, "children", 2, [&](Serializer::List &fl, idx_t fi) {
						fl.WriteObject([&](Serializer &f) {
							if (fi == 0) {
								Vector uv(VariantShredding::GetUnshreddedType(), 1);
								FlatVector::SetNull(uv, 0, true);
								FlatVector::SetSize(uv, 1);
								uv.Serialize(f, false);
							} else {
								f.WriteProperty(100, "has_validity_mask", false);
								const int32_t v = 14;
								f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
							}
						});
					});
				});
			});
			DataChunk ds_rows;
			ChunkCodec::DecodeRows(dict_shred.GetData(), dict_shred.GetPosition(), {LogicalType::VARIANT()}, ds_rows,
			                       bounded);
			ds_rows.Verify();
			REQUIRE(ds_rows.GetValue(0, 1).ToString() == "14");
		}

		// 3. ARRAY child must be FLAT_VECTOR (reject CONSTANT_VECTOR and SEQUENCE_VECTOR directly and inside STRUCT,
		// while accepting legitimate CONSTANT_VECTOR ARRAY whose child is FLAT_VECTOR).
		{
			const auto arr_int = LogicalType::ARRAY(LogicalType::INTEGER, 100);
			auto bad_const_child = encode_single_column(2, [&](Serializer &obj) {
				write_validity(obj, {true, false});
				obj.WriteProperty<uint64_t>(103, "array_size", 100);
				obj.WriteObject(104, "child", [&](Serializer &c) {
					c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
					c.WriteProperty(100, "has_validity_mask", false);
					const int32_t v = 42;
					c.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
				});
			});
			DataChunk rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bad_const_child.GetData(), bad_const_child.GetPosition(), {arr_int}, rows),
			    Catch::Matchers::Contains("ARRAY child vector must be FLAT_VECTOR"));

			auto bad_seq_child = encode_single_column(2, [&](Serializer &obj) {
				write_validity(obj, {true, false});
				obj.WriteProperty<uint64_t>(103, "array_size", 100);
				obj.WriteObject(104, "child", [&](Serializer &c) {
					c.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
					c.WriteProperty<int64_t>(91, "seq_start", 0);
					c.WriteProperty<int64_t>(92, "seq_increment", 1);
				});
			});
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bad_seq_child.GetData(), bad_seq_child.GetPosition(), {arr_int}, rows),
			    Catch::Matchers::Contains("ARRAY child vector must be FLAT_VECTOR"));

			const auto arr_struct = LogicalType::ARRAY(LogicalType::STRUCT({{"a", LogicalType::INTEGER}}), 2);
			auto bad_arr_struct_child = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(103, "array_size", 2);
				obj.WriteObject(104, "child", [&](Serializer &st) {
					st.WriteProperty(100, "has_validity_mask", false);
					st.WriteList(103, "children", 1, [&](Serializer::List &fl, idx_t) {
						fl.WriteObject([&](Serializer &f) {
							f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							f.WriteProperty(100, "has_validity_mask", false);
							const int32_t v = 1;
							f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
						});
					});
				});
			});
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_arr_struct_child.GetData(),
			                                           bad_arr_struct_child.GetPosition(), {arr_struct}, rows),
			                    Catch::Matchers::Contains("ARRAY child vector must be FLAT_VECTOR"));

			// Valid CONSTANT_VECTOR ARRAY (with FLAT_VECTOR child) round-trips cleanly.
			DuckDB db(nullptr);
			Connection conn(db);
			auto res = Run(conn, "SELECT [1, 2]::INT[2] FROM range(4)");
			auto chunk = res->Fetch();
			REQUIRE(chunk);
			auto msgs = ChunkCodec::Encode(0, *chunk, true, Allocator::DefaultAllocator());
			DataChunk decoded;
			ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), chunk->GetTypes(), decoded);
			decoded.Verify();
			REQUIRE(decoded.size() == 4);
			REQUIRE(decoded.GetValue(0, 3).ToString() == "[1, 2]");
		}

		// 4. Checked wire LogicalType deserialization (SHREDDED_VECTOR shredded_type and TYPE column values): reject
		// forged ENUM values_count OOM bombs, bad UTF-8 ENUM strings, mismatched counts, legacy modifiers,
		// extension_info, unsupported type_info, and invalid DECIMAL/mismatched type_info without large allocations;
		// round-trip valid ENUM, DECIMAL, VARCHAR_COLLATION, GEOMETRY(CRS), ARRAY, STRUCT, TUPLE, JSON, and legacy
		// spatial GEOMETRY alias.
		{
			LimitData *lptr = nullptr;
			auto bounded = make_bounded_alloc(1ULL << 20, lptr);
			auto encode_type_col = [&](const string &raw) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(raw.size()));
					const uint32_t len = NumericCast<uint32_t>(raw.size());
					obj.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
					obj.WriteProperty(109, "byte_data", const_data_ptr_cast(raw.data()), raw.size());
				});
			};
			auto serialize_raw_type = [&](const std::function<void(Serializer &)> &fn) {
				MemoryStream ms;
				BinarySerializer bs(ms);
				bs.Begin();
				fn(bs);
				bs.End();
				return ToString(ms);
			};

			struct RawObj {
				std::function<void(Serializer &)> fn;
				void Serialize(Serializer &s) const {
					fn(s);
				}
			};
			auto write_nullable_obj = [](Serializer &s, field_id_t fid, const char *name,
			                             std::function<void(Serializer &)> fn) {
				RawObj raw {std::move(fn)};
				s.WriteProperty<optional_ptr<const RawObj>>(fid, name, optional_ptr<const RawObj>(&raw));
			};
			// ~25-byte forged ENUM with values_count = 500,000,000 in both SHREDDED_VECTOR and TYPE column.
			auto write_enum_bomb = [&](Serializer &t, uint64_t declared_count) {
				t.WriteProperty(100, "id", LogicalTypeId::ENUM);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
					ti.WriteProperty<idx_t>(200, "values_count", declared_count);
					ti.WriteList(201, "values", 0, [&](Serializer::List &, idx_t) {});
				});
			};
			auto shred_enum_bomb = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
				obj.WriteObject(91, "shredded_type", [&](Serializer &t) { write_enum_bomb(t, 100000ULL); });
			});
			DataChunk rows;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(shred_enum_bomb.GetData(), shred_enum_bomb.GetPosition(),
			                                           {LogicalType::VARIANT()}, rows, bounded),
			                    Catch::Matchers::Contains("exceeds remaining stream bytes"));
			REQUIRE(lptr->peak < 65536);

			const auto type_enum_bomb =
			    encode_type_col(serialize_raw_type([&](Serializer &t) { write_enum_bomb(t, 100000ULL); }));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_enum_bomb.GetData(), type_enum_bomb.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("exceeds remaining stream bytes"));

			const auto type_enum_huge =
			    encode_type_col(serialize_raw_type([&](Serializer &t) { write_enum_bomb(t, 5000000000ULL); }));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_enum_huge.GetData(), type_enum_huge.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("ENUM size exceeds maximum supported size"));

			const auto type_enum_too_many = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::ENUM);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
					ti.WriteProperty<idx_t>(200, "values_count", 1);
					ti.WriteList(201, "values", 2,
					             [&](Serializer::List &l, idx_t i) { l.WriteElement<string>(i == 0 ? "a" : "b"); });
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_enum_too_many.GetData(), type_enum_too_many.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("ENUM value count exceeds declared size"));

			const auto type_enum_too_few = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::ENUM);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
					ti.WriteProperty<idx_t>(200, "values_count", 2);
					ti.WriteList(201, "values", 1, [&](Serializer::List &l, idx_t) { l.WriteElement<string>("a"); });
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_enum_too_few.GetData(), type_enum_too_few.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("ENUM value count mismatch"));

			const auto type_enum_bad_utf8 = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::ENUM);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
					ti.WriteProperty<idx_t>(200, "values_count", 1);
					ti.WriteList(201, "values", 1,
					             [&](Serializer::List &l, idx_t) { l.WriteElement<string>(string("\xff\xfe", 2)); });
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_enum_bad_utf8.GetData(), type_enum_bad_utf8.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("ENUM value is not valid UTF-8"));

			const auto type_legacy_mods = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
					ti.WriteList(102, "modifiers", 0, [&](Serializer::List &, idx_t) {});
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_legacy_mods.GetData(), type_legacy_mods.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("unsupported legacy type modifiers in wire type"));

			const auto type_ext_info = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
					write_nullable_obj(ti, 103, "extension_info", [&](Serializer &) {});
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_ext_info.GetData(), type_ext_info.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("unsupported extension type info in wire type"));

			const auto type_unsupported_info = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::ANY);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::ANY_TYPE_INFO);
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_unsupported_info.GetData(),
			                                           type_unsupported_info.GetPosition(), {LogicalType::TYPE()}, rows,
			                                           bounded),
			                    Catch::Matchers::Contains("unsupported type info in wire type"));

			const auto type_bad_dec = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::DECIMAL);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::DECIMAL_TYPE_INFO);
					ti.WriteProperty<uint8_t>(200, "width", 0);
					ti.WriteProperty<uint8_t>(201, "scale", 0);
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_bad_dec.GetData(), type_bad_dec.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("invalid DECIMAL width or scale in wire type"));

			const auto type_mismatch_info = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::DECIMAL_TYPE_INFO);
					ti.WriteProperty<uint8_t>(200, "width", 10);
					ti.WriteProperty<uint8_t>(201, "scale", 2);
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(type_mismatch_info.GetData(), type_mismatch_info.GetPosition(),
			                                           {LogicalType::TYPE()}, rows, bounded),
			                    Catch::Matchers::Contains("type info does not match logical type in wire type"));

			const auto type_invalid_info = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::INVALID_TYPE_INFO);
				});
			}));
			DataChunk inv_info_rows;
			ChunkCodec::DecodeRows(type_invalid_info.GetData(), type_invalid_info.GetPosition(), {LogicalType::TYPE()},
			                       inv_info_rows, bounded);
			REQUIRE(inv_info_rows.GetValue(0, 0).ToString() == "INTEGER");

			// Valid TYPE round-trips across all CheckedTypeInfo kinds (including unnamed STRUCT -> TUPLE and legacy
			// spatial GEOMETRY alias).
			Vector enum_dict(LogicalType::VARCHAR, 2);
			FlatVector::GetDataMutable<string_t>(enum_dict)[0] = StringVector::AddString(enum_dict, "x");
			FlatVector::GetDataMutable<string_t>(enum_dict)[1] = StringVector::AddString(enum_dict, "y");
			const vector<LogicalType> valid_wire_types = {
			    LogicalType::ENUM(enum_dict, 2),
			    LogicalType::DECIMAL(10, 2),
			    LogicalType::VARCHAR_COLLATION("NOCASE"),
			    LogicalType::GEOMETRY("OGC:CRS84"),
			    LogicalType::ARRAY(LogicalType::INTEGER, 3),
			    LogicalType::STRUCT({{"a", LogicalType::INTEGER}}),
			    LogicalType::TUPLE({{"", LogicalType::INTEGER}}),
			    LogicalType::JSON(),
			    Geometry::GetSpatialGeometryType(),
			};
			for (const auto &wt : valid_wire_types) {
				const auto tv = Value::TYPE(wt);
				auto msg = encode_type_col(StringValue::Get(tv));
				DataChunk ok_rows;
				ChunkCodec::DecodeRows(msg.GetData(), msg.GetPosition(), {LogicalType::TYPE()}, ok_rows, bounded);
				REQUIRE(ok_rows.size() == 1);
			}
			// Explicit unnamed STRUCT serialized with LogicalTypeId::STRUCT converts back to TUPLE.
			const auto raw_unnamed_struct = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::STRUCT);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::STRUCT_TYPE_INFO);
					child_list_t<LogicalType> unnamed = {{"", LogicalType::INTEGER}};
					ti.WriteProperty(200, "child_types", unnamed);
				});
			}));
			DataChunk tuple_rows;
			ChunkCodec::DecodeRows(raw_unnamed_struct.GetData(), raw_unnamed_struct.GetPosition(),
			                       {LogicalType::TYPE()}, tuple_rows, bounded);
			REQUIRE(tuple_rows.size() == 1);
		}

		// 5. O(1) and wire-budgeted validation for CONSTANT_VECTOR LIST(VARIANT), LIST(UNION), and nullable
		// LIST(STRUCT), plus rejection of multi-GiB list_size amplification.
		{
			const uint64_t huge_size = 4096;
			// LIST(VARIANT) with CONSTANT_VECTOR fields validates in O(1) within the materialization budget.
			auto huge_const_list_var = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(104, "list_size", huge_size);
				obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", 1);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &v) {
					v.WriteProperty(100, "has_validity_mask", false);
					v.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
						fl.WriteObject([&](Serializer &f) {
							f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							if (fi == 0) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									c.WriteProperty(108, "length_data", &EMPTY_WIRE_BYTES, 0);
									c.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
								});
							} else if (fi == 1) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											cf.WriteProperty(102, "data", &EMPTY_WIRE_BYTES, 0);
										});
									});
								});
							} else if (fi == 2) {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<uint64_t>(104, "list_size", 1);
								f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 1);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &c) {
									c.WriteProperty(100, "has_validity_mask", false);
									c.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(100, "has_validity_mask", false);
											if (ci == 0) {
												const uint8_t tid = static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE);
												cf.WriteProperty(102, "data", &tid, 1);
											} else {
												const uint32_t zero = 0;
												cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&zero),
												                 sizeof(zero));
											}
										});
									});
								});
							} else {
								f.WriteProperty(100, "has_validity_mask", false);
								f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
								const uint32_t zero = 0;
								f.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&zero),
								                sizeof(zero));
								f.WriteProperty(109, "byte_data", &EMPTY_WIRE_BYTES, 0);
							}
						});
					});
				});
			});
			DataChunk lv_rows;
			ChunkCodec::DecodeRows(huge_const_list_var.GetData(), huge_const_list_var.GetPosition(),
			                       {LogicalType::LIST(LogicalType::VARIANT())}, lv_rows);
			REQUIRE(lv_rows.GetValue(0, 0).ToString() == "[true]");

			// LIST(UNION(a INT, b INT)) with list_size = UINT32_MAX and CONSTANT_VECTOR fields validates in O(1) (both
			// valid and invalid non-selected member cases).
			const auto list_union =
			    LogicalType::LIST(LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}}));
			auto encode_huge_const_union = [&](bool member1_has_mask, bool member1_valid) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", huge_size);
					obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 1);
						});
					});
					obj.WriteObject(106, "child", [&](Serializer &u) {
						u.WriteProperty(100, "has_validity_mask", false);
						u.WriteList(103, "children", 3, [&](Serializer::List &fl, idx_t fi) {
							fl.WriteObject([&](Serializer &f) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								if (fi == 0) {
									f.WriteProperty(100, "has_validity_mask", false);
									const uint8_t tag = 0;
									f.WriteProperty(102, "data", &tag, 1);
								} else if (fi == 1) {
									f.WriteProperty(100, "has_validity_mask", false);
									const int32_t v = 99;
									f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
								} else {
									if (member1_has_mask) {
										f.WriteProperty(100, "has_validity_mask", true);
										const uint64_t mask = member1_valid ? 1ULL : 0ULL;
										f.WriteProperty(101, "validity", reinterpret_cast<const_data_ptr_t>(&mask),
										                ValidityMask::ValidityMaskSize(1));
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
									}
									const int32_t v = 0;
									f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
								}
							});
						});
					});
				});
			};
			auto ok_huge_union = encode_huge_const_union(/*member1_has_mask=*/true, /*member1_valid=*/false);
			DataChunk lu_rows;
			ChunkCodec::DecodeRows(ok_huge_union.GetData(), ok_huge_union.GetPosition(), {list_union}, lu_rows);
			REQUIRE(lu_rows.GetValue(0, 0).ToString() == "[99]");

			for (const bool with_mask : {false, true}) {
				auto bad_huge_union = encode_huge_const_union(with_mask, /*member1_valid=*/true);
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_huge_union.GetData(), bad_huge_union.GetPosition(),
				                                           {list_union}, lu_rows),
				                    Catch::Matchers::Contains("UNION non-selected member must be NULL"));
			}

			// Constant-tag UNION with FLAT_VECTOR non-selected member exercises the constant-tag flat-member scan.
			auto flat_member_const_tag_union = encode_single_column(1, [&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<uint64_t>(104, "list_size", 2);
				obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", 2);
					});
				});
				obj.WriteObject(106, "child", [&](Serializer &u) {
					u.WriteProperty(100, "has_validity_mask", false);
					u.WriteList(103, "children", 3, [&](Serializer::List &fl, idx_t fi) {
						fl.WriteObject([&](Serializer &f) {
							if (fi == 0) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", false);
								const uint8_t tag = 0;
								f.WriteProperty(102, "data", &tag, 1);
							} else if (fi == 1) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", false);
								const int32_t v = 1;
								f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
							} else {
								write_validity(f, {false, true});
								const int32_t vals[2] = {0, 1};
								f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(vals), sizeof(vals));
							}
						});
					});
				});
			});
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(flat_member_const_tag_union.GetData(),
			                                           flat_member_const_tag_union.GetPosition(), {list_union},
			                                           lu_rows),
			                    Catch::Matchers::Contains("UNION non-selected member must be NULL"));

			// Nullable 25-member LIST(UNION) with 25 nullable FLAT_VECTOR STRUCT members at list_size = 100000 trips
			// the STRUCT parent-NULL validation step budget, while the non-NULL FLAT_VECTOR-tag variant trips the
			// UNION validation step budget (100000 * 26 = 2.6M > 4 * ~420 KB).
			const auto empty_struct = LogicalType::STRUCT({{"x", LogicalType::INTEGER}});
			child_list_t<LogicalType> many_members;
			for (idx_t m = 0; m < 25; m++) {
				many_members.emplace_back("m" + to_string(m), empty_struct);
			}
			const auto list_many_union = LogicalType::LIST(LogicalType::UNION(std::move(many_members)));
			auto make_many_union_bomb = [&](bool nullable_union) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", 100000);
					obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 0);
						});
					});
					obj.WriteObject(106, "child", [&](Serializer &u) {
						if (nullable_union) {
							vector<bool> uvalid(100000, true);
							uvalid[0] = false;
							write_validity(u, uvalid);
						} else {
							u.WriteProperty(100, "has_validity_mask", false);
						}
						const vector<bool> all_false(100000, false);
						u.WriteList(103, "children", 26, [&](Serializer::List &fl, idx_t fi) {
							fl.WriteObject([&](Serializer &f) {
								if (fi == 0) {
									if (nullable_union) {
										f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
										write_validity(f, {false});
										const uint8_t tag = 0;
										f.WriteProperty(102, "data", &tag, 1);
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										const vector<uint8_t> tags(100000, 0);
										f.WriteProperty(102, "data", tags.data(), tags.size());
									}
								} else {
									write_validity(f, all_false);
									f.WriteList(103, "children", 1, [&](Serializer::List &cl, idx_t) {
										cl.WriteObject([&](Serializer &cf) {
											cf.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
											write_validity(cf, {false});
											const int32_t v = 0;
											cf.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v),
											                 sizeof(v));
										});
									});
								}
							});
						});
					});
				});
			};
			auto struct_budget_bomb = make_many_union_bomb(/*nullable_union=*/true);
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(struct_budget_bomb.GetData(), struct_budget_bomb.GetPosition(),
			                                           {list_many_union}, lu_rows),
			                    Catch::Matchers::Contains("STRUCT validation work exceeds wire budget"));
			auto union_budget_bomb = make_many_union_bomb(/*nullable_union=*/false);
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(union_budget_bomb.GetData(), union_budget_bomb.GetPosition(),
			                                           {list_many_union}, lu_rows),
			                    Catch::Matchers::Contains("UNION validation work exceeds wire budget"));

			// Legitimate multi-column 255-member UNION with FLAT_VECTOR tags and 254 CONSTANT_VECTOR NULL members
			// skips constant-NULL members in O(1) and round-trips cleanly on both compressed=false and compressed=true.
			{
				auto &alloc = Allocator::DefaultAllocator();
				DuckDB db(nullptr);
				Connection conn(db);
				string union_ddl = "UNION(m0 INTEGER";
				for (idx_t m = 1; m < 255; m++) {
					union_ddl += ", m" + to_string(m) + " DATE";
				}
				union_ddl += ")";
				const string sql = "SELECT (CASE WHEN i = 0 THEN NULL ELSE i::INTEGER END)::" + union_ddl +
				                   " AS u1, (CASE WHEN i = 0 THEN NULL ELSE i::INTEGER END)::" + union_ddl +
				                   " AS u2 FROM range(2048) t(i)";
				auto res = Run(conn, sql);
				auto chunk = res->Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == STANDARD_VECTOR_SIZE);
				for (const bool compressed : {false, true}) {
					auto msgs = ChunkCodec::Encode(0, *chunk, compressed, alloc);
					REQUIRE(msgs.size() == 1);
					DataChunk decoded;
					ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), chunk->GetTypes(), decoded,
					                       alloc);
					decoded.Verify();
					REQUIRE(decoded.size() == STANDARD_VECTOR_SIZE);
					REQUIRE(decoded.GetValue(0, 0) == chunk->GetValue(0, 0));
					REQUIRE(decoded.GetValue(0, 0).ToString() == "NULL");
					REQUIRE(decoded.GetValue(0, 1).ToString() == "1");
					REQUIRE(decoded.GetValue(1, 2047).ToString() == "2047");
				}

				// General-branch UNION with FLAT_VECTOR tags and multiple always-valid members (or tag !=
				// always_valid_member) must reject cleanly.
				auto encode_general_union_always_valid = [&](bool both_always_valid) {
					return encode_single_column(1, [&](Serializer &obj) {
						obj.WriteProperty(100, "has_validity_mask", false);
						obj.WriteProperty<uint64_t>(104, "list_size", 2);
						obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 2);
							});
						});
						obj.WriteObject(106, "child", [&](Serializer &u) {
							u.WriteProperty(100, "has_validity_mask", false);
							u.WriteList(103, "children", 3, [&](Serializer::List &fl, idx_t fi) {
								fl.WriteObject([&](Serializer &f) {
									if (fi == 0) {
										f.WriteProperty(100, "has_validity_mask", false);
										const uint8_t tags[2] = {0, 1};
										f.WriteProperty(102, "data", tags, sizeof(tags));
									} else if (fi == 1) {
										f.WriteProperty(100, "has_validity_mask", false);
										const int32_t vals[2] = {1, 2};
										f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(vals),
										                sizeof(vals));
									} else if (both_always_valid) {
										f.WriteProperty(100, "has_validity_mask", false);
										const int32_t vals[2] = {3, 4};
										f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(vals),
										                sizeof(vals));
									} else {
										f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
										write_validity(f, {false});
										const int32_t v = 0;
										f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
									}
								});
							});
						});
					});
				};
				for (const bool both_av : {false, true}) {
					auto bad_av = encode_general_union_always_valid(both_av);
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(bad_av.GetData(), bad_av.GetPosition(), {list_union}, lu_rows),
					    Catch::Matchers::Contains("UNION non-selected member must be NULL"));
				}
			}

			// Nullable LIST(STRUCT(f0..f19 INT)) with list_size = 50000 and CONSTANT_VECTOR(NULL) fields validates in
			// O(1), while a CONSTANT_VECTOR(valid with mask) field rejects in O(1).
			child_list_t<LogicalType> struct_fields;
			for (idx_t f = 0; f < 20; f++) {
				struct_fields.emplace_back("f" + to_string(f), LogicalType::INTEGER);
			}
			const auto list_nullable_struct = LogicalType::LIST(LogicalType::STRUCT(std::move(struct_fields)));
			auto encode_nullable_struct = [&](bool field_valid) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(104, "list_size", 50000);
					obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 1);
						});
					});
					obj.WriteObject(106, "child", [&](Serializer &st) {
						vector<bool> svalid(50000, true);
						svalid[0] = false;
						write_validity(st, svalid);
						st.WriteList(103, "children", 20, [&](Serializer::List &fl, idx_t) {
							fl.WriteObject([&](Serializer &f) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", true);
								const uint64_t mask = field_valid ? 1ULL : 0ULL;
								f.WriteProperty(101, "validity", reinterpret_cast<const_data_ptr_t>(&mask),
								                ValidityMask::ValidityMaskSize(1));
								const int32_t v = 0;
								f.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
							});
						});
					});
				});
			};
			auto ok_ns = encode_nullable_struct(/*field_valid=*/false);
			DataChunk ns_rows;
			ChunkCodec::DecodeRows(ok_ns.GetData(), ok_ns.GetPosition(), {list_nullable_struct}, ns_rows);
			REQUIRE(ns_rows.GetValue(0, 0).ToString() == "[NULL]");

			auto bad_ns = encode_nullable_struct(/*field_valid=*/true);
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bad_ns.GetData(), bad_ns.GetPosition(), {list_nullable_struct}, ns_rows),
			    Catch::Matchers::Contains("NULL STRUCT row cannot have non-NULL child"));
		}

		// 6. Strict GEOMETRY WKB, SPATIAL, and VARIANT GEOMETRY validation.
		{
			auto encode_geom = [&](GeometryStorageType fmt, const string &raw, bool valid = true) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty<GeometryStorageType>(99, "geometry_format", fmt);
					write_validity(obj, {valid});
					obj.WriteList(102, "data", 1, [&](Serializer::List &l, idx_t) { l.WriteElement<string>(raw); });
				});
			};
			// Malformed WKB (empty, invalid type, huge LINESTRING vertex count) and malformed SPATIAL reject cleanly.
			for (const string &bad_wkb :
			     {string(""), string("\xff", 1), string("\x01\x02\x00\x00\x00\xff\xff\xff\xff", 9)}) {
				auto msg = encode_geom(GeometryStorageType::WKB, bad_wkb);
				DataChunk rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(msg.GetData(), msg.GetPosition(), {LogicalType::GEOMETRY()}, rows),
				    Catch::Matchers::Contains("MALFORMED_ROWS"));
			}
			{
				auto bad_spatial = encode_geom(GeometryStorageType::SPATIAL, string(8, '\x00'));
				DataChunk rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_spatial.GetData(), bad_spatial.GetPosition(),
				                                           {LogicalType::GEOMETRY()}, rows),
				                    Catch::Matchers::Contains("MALFORMED_ROWS"));
			}
			// Valid WKB (from DuckDB), valid legacy SPATIAL, and valid big-endian WKB POINT round-trip cleanly.
			{
				DuckDB db(nullptr);
				Connection conn(db);
				auto res = Run(conn, "SELECT 'POINT(1 2)'::GEOMETRY, 'POINT(1 2)'::GEOMETRY::VARIANT");
				auto chunk = res->Fetch();
				REQUIRE(chunk);
				auto msgs = ChunkCodec::Encode(0, *chunk, false, Allocator::DefaultAllocator());
				DataChunk decoded;
				ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), chunk->GetTypes(), decoded);
				decoded.Verify();
				REQUIRE(decoded.GetValue(0, 0).ToString() == chunk->GetValue(0, 0).ToString());
				REQUIRE(decoded.GetValue(1, 0).ToString() == chunk->GetValue(1, 0).ToString());

				const auto &le_wkb_val = FlatVector::GetData<string_t>(chunk->data[0])[0];
				string spatial_bytes;
				Geometry::ToSpatialGeometry(le_wkb_val, spatial_bytes);
				auto spatial_msg = encode_geom(GeometryStorageType::SPATIAL, spatial_bytes);
				DataChunk spatial_rows;
				REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(spatial_msg.GetData(), spatial_msg.GetPosition(),
				                                           {LogicalType::GEOMETRY()}, spatial_rows),
				                    Catch::Matchers::Contains("unsupported geometry format"));

				// Valid big-endian WKB POINT(0 0) is normalized to canonical little-endian WKB in GEOMETRY columns...
				string be_point(21, '\x00');
				be_point[4] = '\x01'; // BE POINT (type 1), x = 0.0, y = 0.0
				auto be_msg = encode_geom(GeometryStorageType::WKB, be_point);
				DataChunk be_rows;
				ChunkCodec::DecodeRows(be_msg.GetData(), be_msg.GetPosition(), {LogicalType::GEOMETRY()}, be_rows);
				be_rows.Verify();
				REQUIRE(be_rows.GetValue(0, 0).ToString() == "POINT (0 0)");

				// ...while malformed or non-canonical BE WKB inside VARIANT(GEOMETRY) is rejected.
				const auto make_var_geom = [&](const string &wkb_bytes) {
					Vector v(LogicalType::VARIANT(), 1);
					auto &entries = StructVector::GetEntries(v);
					const auto child_st = LogicalType::STRUCT(
					    {{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
					const auto val_st = LogicalType::STRUCT(
					    {{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
					entries[0].SetValue(0, Value::LIST(LogicalType::VARCHAR, {}));
					entries[1].SetValue(0, Value::LIST(child_st, {}));
					entries[2].SetValue(
					    0, Value::LIST(val_st, {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
					                                                           VariantLogicalType::GEOMETRY))},
					                                           {"byte_offset", Value::UINTEGER(0)}})}));
					string blob;
					blob.push_back(static_cast<char>(wkb_bytes.size()));
					blob.append(wkb_bytes);
					entries[3].SetValue(0, Value::BLOB(const_data_ptr_cast(blob.data()), blob.size()));
					FlatVector::SetSize(v, 1);
					return encode_single_column(1, [&](Serializer &obj) { v.Serialize(obj, false); });
				};
				auto bad_vg = make_var_geom(string("\x01\x02\x00\x00\x00\xff\xff\xff\xff", 9));
				DataChunk vg_rows;
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(bad_vg.GetData(), bad_vg.GetPosition(), {LogicalType::VARIANT()}, vg_rows),
				    Catch::Matchers::Contains("MALFORMED_ROWS"));

				auto be_vg = make_var_geom(be_point);
				REQUIRE_THROWS_WITH(
				    ChunkCodec::DecodeRows(be_vg.GetData(), be_vg.GetPosition(), {LogicalType::VARIANT()}, vg_rows),
				    Catch::Matchers::Contains("VARIANT GEOMETRY must be canonical little-endian WKB"));
			}
		}

		// 7. Sliced SHREDDED_VECTOR chunks whose unshredded.data serializes as FLAT_VECTOR (both compressed=false
		// and high-cardinality compressed=true, for both shredded LIST and shredded OBJECT overlays) must deduplicate
		// repeated row blobs and round-trip cleanly without falsely tripping the overlay step budget.
		{
			auto &alloc = Allocator::DefaultAllocator();
			const auto unshredded_type = VariantShredding::GetUnshreddedType();
			const auto child_st =
			    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
			const auto val_st =
			    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
			auto make_unshred_str = [&](const string &s) {
				string blob;
				blob.push_back(static_cast<char>(s.size()));
				blob.append(s);
				return Value::STRUCT(
				    {{"keys", Value::LIST(LogicalType::VARCHAR, {})},
				     {"children", Value::LIST(child_st, {})},
				     {"values", Value::LIST(val_st, {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
				                                                                    VariantLogicalType::VARCHAR))},
				                                                    {"byte_offset", Value::UINTEGER(0)}})})},
				     {"data", Value::BLOB(const_data_ptr_cast(blob.data()), blob.size())}});
			};
			const auto wrapped_int = LogicalType::STRUCT(
			    {{"typed_value", LogicalType::INTEGER}, {"untyped_value_index", LogicalType::UINTEGER}});
			const auto list_shred_type =
			    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", LogicalType::LIST(wrapped_int)}});

			// Probe A: 1-row partially shredded LIST [1..999, 'x'] sliced to 2048 rows, compressed = false.
			{
				Vector sd(list_shred_type, 1);
				auto &parts = StructVector::GetEntries(sd);
				parts[0].SetValue(0, make_unshred_str("x"));
				vector<Value> elems(999, Value::STRUCT({{"typed_value", Value::INTEGER(1)},
				                                        {"untyped_value_index", Value::UINTEGER(0)}}));
				elems.push_back(Value::STRUCT(
				    {{"typed_value", Value(LogicalType::INTEGER)}, {"untyped_value_index", Value::UINTEGER(1)}}));
				parts[1].SetValue(0, Value::LIST(wrapped_int, elems));
				FlatVector::SetSize(sd, 1);
				Vector base_v(LogicalType::VARIANT(), 1);
				base_v.Shred(sd, 1);
				SelectionVector sel(STANDARD_VECTOR_SIZE);
				for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
					sel.set_index(r, 0);
				}
				DataChunk sliced;
				sliced.Initialize(alloc, {LogicalType::VARIANT()}, STANDARD_VECTOR_SIZE);
				sliced.data[0].Slice(base_v, sel, STANDARD_VECTOR_SIZE);
				sliced.SetChildCardinality(STANDARD_VECTOR_SIZE);
				auto msgs = ChunkCodec::Encode(0, sliced, /*compressed=*/false, alloc);
				REQUIRE(msgs.size() == 1);
				DataChunk decoded;
				ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), {LogicalType::VARIANT()}, decoded,
				                       alloc);
				decoded.Verify();
				REQUIRE(decoded.size() == STANDARD_VECTOR_SIZE);
				REQUIRE(decoded.GetValue(0, 0).ToString() == sliced.GetValue(0, 0).ToString());
				REQUIRE(decoded.GetValue(0, STANDARD_VECTOR_SIZE - 1).ToString() == sliced.GetValue(0, 0).ToString());
			}

			// Probe B: 1024-row partially shredded LIST (row 0 has 1500 elements, rows 1..1023 have 1 element), sliced
			// to 2048 rows so DictionaryBuffer::TrySerialize flattens unshredded.data even under compressed = true.
			{
				constexpr idx_t BASE_ROWS = 1024;
				Vector sd(list_shred_type, BASE_ROWS);
				auto &parts = StructVector::GetEntries(sd);
				parts[0].SetValue(0, make_unshred_str("x"));
				const auto other_u = make_unshred_str("y");
				for (idx_t r = 1; r < BASE_ROWS; r++) {
					parts[0].SetValue(r, other_u);
				}
				auto &lvec = parts[1];
				constexpr idx_t ROW0_LEN = 1500;
				const idx_t total_elems = ROW0_LEN + (BASE_ROWS - 1);
				ListVector::Reserve(lvec, total_elems);
				ListVector::SetListSize(lvec, total_elems);
				auto *lentries = FlatVector::GetDataMutable<list_entry_t>(lvec);
				lentries[0] = list_entry_t(0, ROW0_LEN);
				for (idx_t r = 1; r < BASE_ROWS; r++) {
					lentries[r] = list_entry_t(ROW0_LEN + r - 1, 1);
				}
				auto &lchild = StructVector::GetEntries(ListVector::GetChildMutable(lvec));
				auto *tvals = FlatVector::GetDataMutable<int32_t>(lchild[0]);
				auto &tvalid = FlatVector::ValidityMutable(lchild[0]);
				auto *uvals = FlatVector::GetDataMutable<uint32_t>(lchild[1]);
				for (idx_t i = 0; i < ROW0_LEN - 1; i++) {
					tvals[i] = 7;
					uvals[i] = 0;
				}
				tvalid.SetInvalid(ROW0_LEN - 1);
				uvals[ROW0_LEN - 1] = 1;
				for (idx_t i = ROW0_LEN; i < total_elems; i++) {
					tvalid.SetInvalid(i);
					uvals[i] = 1;
				}
				FlatVector::SetSize(sd, BASE_ROWS);
				Vector base_v(LogicalType::VARIANT(), BASE_ROWS);
				base_v.Shred(sd, BASE_ROWS);
				SelectionVector sel(STANDARD_VECTOR_SIZE);
				for (idx_t r = 0; r < 1025; r++) {
					sel.set_index(r, 0);
				}
				for (idx_t r = 1; r < BASE_ROWS; r++) {
					sel.set_index(1024 + r, r);
				}
				DataChunk sliced;
				sliced.Initialize(alloc, {LogicalType::VARIANT()}, STANDARD_VECTOR_SIZE);
				sliced.data[0].Slice(base_v, sel, STANDARD_VECTOR_SIZE);
				sliced.SetChildCardinality(STANDARD_VECTOR_SIZE);
				for (const bool compressed : {false, true}) {
					auto msgs = ChunkCodec::Encode(0, sliced, compressed, alloc);
					REQUIRE(msgs.size() == 1);
					DataChunk decoded;
					ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), {LogicalType::VARIANT()},
					                       decoded, alloc);
					decoded.Verify();
					REQUIRE(decoded.size() == STANDARD_VECTOR_SIZE);
					REQUIRE(decoded.GetValue(0, 0).ToString() == sliced.GetValue(0, 0).ToString());
					REQUIRE(decoded.GetValue(0, STANDARD_VECTOR_SIZE - 1).ToString() ==
					        sliced.GetValue(0, STANDARD_VECTOR_SIZE - 1).ToString());
				}
			}

			// Probe C: 1024-row shredded OBJECT with 1500 non-overlapping overlay keys on row 0 sliced to 2048 rows
			// (exercises checked_obj_overlays memoization with FLAT_VECTOR data_blobs under compressed = true).
			{
				constexpr idx_t BASE_ROWS = 1024;
				constexpr uint32_t OVERLAY_KEYS = 1500;
				const auto obj_typed = LogicalType::STRUCT({{"a", wrapped_int}});
				const auto wrapped_obj =
				    LogicalType::STRUCT({{"typed_value", obj_typed}, {"untyped_value_index", LogicalType::UINTEGER}});
				const auto obj_shred_type =
				    LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", wrapped_obj}});
				Vector sd(obj_shred_type, BASE_ROWS);
				auto &parts = StructVector::GetEntries(sd);
				vector<Value> row0_keys;
				vector<Value> row0_children;
				vector<Value> row0_values;
				row0_keys.reserve(OVERLAY_KEYS);
				row0_children.reserve(OVERLAY_KEYS);
				row0_values.reserve(OVERLAY_KEYS + 1);
				row0_values.push_back(
				    Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(VariantLogicalType::OBJECT))},
				                   {"byte_offset", Value::UINTEGER(0)}}));
				for (uint32_t k = 0; k < OVERLAY_KEYS; k++) {
					row0_keys.emplace_back("k" + to_string(k));
					row0_children.push_back(
					    Value::STRUCT({{"keys_index", Value::UINTEGER(k)}, {"values_index", Value::UINTEGER(k + 1)}}));
					row0_values.push_back(Value::STRUCT(
					    {{"type_id", Value::UTINYINT(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE))},
					     {"byte_offset", Value::UINTEGER(0)}}));
				}
				// varint(1500) = 0xdc 0x0b, varint(0) = 0x00
				const string row0_blob("\xdc\x0b\x00", 3);
				parts[0].SetValue(
				    0, Value::STRUCT({{"keys", Value::LIST(LogicalType::VARCHAR, std::move(row0_keys))},
				                      {"children", Value::LIST(child_st, std::move(row0_children))},
				                      {"values", Value::LIST(val_st, std::move(row0_values))},
				                      {"data", Value::BLOB(const_data_ptr_cast(row0_blob.data()), row0_blob.size())}}));
				const string small_blob("\x01\x00", 2);
				const auto small_obj_u = Value::STRUCT(
				    {{"keys", Value::LIST(LogicalType::VARCHAR, {Value("k0")})},
				     {"children", Value::LIST(child_st, {Value::STRUCT({{"keys_index", Value::UINTEGER(0)},
				                                                        {"values_index", Value::UINTEGER(1)}})})},
				     {"values", Value::LIST(val_st, {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
				                                                                    VariantLogicalType::OBJECT))},
				                                                    {"byte_offset", Value::UINTEGER(0)}}),
				                                     Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
				                                                                    VariantLogicalType::BOOL_TRUE))},
				                                                    {"byte_offset", Value::UINTEGER(0)}})})},
				     {"data", Value::BLOB(const_data_ptr_cast(small_blob.data()), small_blob.size())}});
				for (idx_t r = 1; r < BASE_ROWS; r++) {
					parts[0].SetValue(r, small_obj_u);
				}
				const auto obj_row_val = Value::STRUCT(
				    {{"typed_value",
				      Value::STRUCT({{"a", Value::STRUCT({{"typed_value", Value::INTEGER(3)},
				                                          {"untyped_value_index", Value::UINTEGER(0)}})}})},
				     {"untyped_value_index", Value::UINTEGER(1)}});
				for (idx_t r = 0; r < BASE_ROWS; r++) {
					parts[1].SetValue(r, obj_row_val);
				}
				FlatVector::SetSize(sd, BASE_ROWS);
				Vector base_v(LogicalType::VARIANT(), BASE_ROWS);
				base_v.Shred(sd, BASE_ROWS);
				SelectionVector sel(STANDARD_VECTOR_SIZE);
				for (idx_t r = 0; r < 1025; r++) {
					sel.set_index(r, 0);
				}
				for (idx_t r = 1; r < BASE_ROWS; r++) {
					sel.set_index(1024 + r, r);
				}
				DataChunk sliced;
				sliced.Initialize(alloc, {LogicalType::VARIANT()}, STANDARD_VECTOR_SIZE);
				sliced.data[0].Slice(base_v, sel, STANDARD_VECTOR_SIZE);
				sliced.SetChildCardinality(STANDARD_VECTOR_SIZE);
				auto msgs = ChunkCodec::Encode(0, sliced, /*compressed=*/true, alloc);
				REQUIRE_FALSE(msgs.empty());
				idx_t total_rows = 0;
				for (const auto &msg : msgs) {
					DataChunk decoded;
					ChunkCodec::DecodeRows(msg->GetData(), msg->GetPosition(), {LogicalType::VARIANT()}, decoded,
					                       alloc);
					decoded.Verify();
					REQUIRE(decoded.size() > 0);
					total_rows += decoded.size();
				}
				REQUIRE(total_rows == STANDARD_VECTOR_SIZE);
			}
		}

		// 8. SHREDDED_VECTOR unshredding amplification inside DICTIONARY_VECTOR(ARRAY(LIST(VARIANT), 1)) must be
		// rejected before dict.Slice() can invoke UnshredVariantData on DefaultAllocator (both large CONSTANT string
		// list and 3-level nested CONSTANT list bombs).
		{
			LimitData *lptr = nullptr;
			auto bounded = make_bounded_alloc(1ULL << 20, lptr);
			const auto arr_list_var = LogicalType::ARRAY(LogicalType::LIST(LogicalType::VARIANT()), 1);
			const auto unshredded_type = VariantShredding::GetUnshreddedType();
			auto encode_shred_bomb = [&](const LogicalType &shred_leaf_type,
			                             const std::function<void(Serializer &)> &write_shred_leaf) {
				const auto st = LogicalType::STRUCT({{"unshredded", unshredded_type}, {"shredded", shred_leaf_type}});
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
					const sel_t sel[1] = {0};
					obj.WriteProperty(91, "sel_vector", reinterpret_cast<const_data_ptr_t>(sel), sizeof(sel));
					obj.WriteProperty<idx_t>(92, "dict_count", 1);
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<uint64_t>(103, "array_size", 1);
					obj.WriteObject(104, "child", [&](Serializer &lc) {
						lc.WriteProperty(100, "has_validity_mask", false);
						lc.WriteProperty<uint64_t>(104, "list_size", 2000);
						lc.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
							el.WriteObject([&](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 0);
							});
						});
						lc.WriteObject(106, "child", [&](Serializer &sv) {
							sv.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
							sv.WriteProperty(91, "shredded_type", st);
							sv.WriteObject(92, "shredded_data", [&](Serializer &sd) {
								sd.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								sd.WriteProperty(100, "has_validity_mask", false);
								sd.WriteList(103, "children", 2, [&](Serializer::List &fl, idx_t fi) {
									fl.WriteObject([&](Serializer &f) {
										if (fi == 0) {
											Vector uv(unshredded_type, 1);
											FlatVector::SetNull(uv, 0, true);
											FlatVector::SetSize(uv, 1);
											uv.Serialize(f, false);
										} else {
											write_shred_leaf(f);
										}
									});
								});
							});
						});
					});
				});
			};

			// Trigger A: 2000 x 20,000 x 200-byte CONSTANT_VECTOR VARCHAR (~9.1 GiB if unshredded).
			auto bomb_a = encode_shred_bomb(LogicalType::LIST(LogicalType::VARCHAR), [&](Serializer &f) {
				f.WriteProperty(100, "has_validity_mask", false);
				f.WriteProperty<uint64_t>(104, "list_size", 20000);
				f.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", 20000);
					});
				});
				f.WriteObject(106, "child", [&](Serializer &c) {
					c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
					c.WriteProperty(100, "has_validity_mask", false);
					const string payload(200, 'a');
					c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(payload.size()));
					const uint32_t len = 200;
					c.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
					c.WriteProperty(109, "byte_data", const_data_ptr_cast(payload.data()), payload.size());
				});
			});
			DataChunk rows;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bomb_a.GetData(), bomb_a.GetPosition(), {arr_list_var}, rows, bounded),
			    Catch::Matchers::Contains("materialization exceeds wire budget"));
			REQUIRE(lptr->peak < 65536);

			// Trigger B: 2000 x 100 x 100 x 100 nested CONSTANT_VECTOR LISTs (>20 GiB if unshredded).
			const auto triple_list = LogicalType::LIST(LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER)));
			auto bomb_b = encode_shred_bomb(triple_list, [&](Serializer &f) {
				std::function<void(Serializer &, idx_t)> write_level = [&](Serializer &s, idx_t depth) {
					s.WriteProperty(100, "has_validity_mask", false);
					s.WriteProperty<uint64_t>(104, "list_size", 100);
					s.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) {
							e.WriteProperty<uint64_t>(100, "offset", 0);
							e.WriteProperty<uint64_t>(101, "length", 100);
						});
					});
					s.WriteObject(106, "child", [&](Serializer &c) {
						c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
						if (depth + 1 < 3) {
							write_level(c, depth + 1);
						} else {
							c.WriteProperty(100, "has_validity_mask", false);
							const int32_t v = 0;
							c.WriteProperty(102, "data", reinterpret_cast<const_data_ptr_t>(&v), sizeof(v));
						}
					});
				};
				write_level(f, 0);
			});
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bomb_b.GetData(), bomb_b.GetPosition(), {arr_list_var}, rows, bounded),
			    Catch::Matchers::Contains("materialization exceeds wire budget"));
			REQUIRE(lptr->peak < 65536);
		}

		// 9. UTF-8 validation on all CheckedTypeInfo string metadata (alias, collation, CRS definition, STRUCT/UNION
		// field names) so CAST(t AS VARCHAR) / Vector::Verify can never receive invalid UTF-8 from a TYPE column.
		{
			struct RawObj {
				std::function<void(Serializer &)> fn;
				void Serialize(Serializer &s) const {
					fn(s);
				}
			};
			auto write_nullable_obj = [](Serializer &s, field_id_t fid, const char *name,
			                             std::function<void(Serializer &)> fn) {
				RawObj raw {std::move(fn)};
				s.WriteProperty<optional_ptr<const RawObj>>(fid, name, optional_ptr<const RawObj>(&raw));
			};
			auto encode_type_col = [&](const string &raw) {
				return encode_single_column(1, [&](Serializer &obj) {
					obj.WriteProperty(100, "has_validity_mask", false);
					obj.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(raw.size()));
					const uint32_t len = NumericCast<uint32_t>(raw.size());
					obj.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
					obj.WriteProperty(109, "byte_data", const_data_ptr_cast(raw.data()), raw.size());
				});
			};
			auto serialize_raw_type = [&](const std::function<void(Serializer &)> &fn) {
				MemoryStream ms;
				BinarySerializer bs(ms);
				bs.Begin();
				fn(bs);
				bs.End();
				return ToString(ms);
			};
			const string bad_utf8("\xff\xfe", 2);
			DataChunk rows;

			// Non-UTF-8 alias
			const auto bad_alias = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
					ti.WriteProperty<string>(101, "alias", bad_utf8);
				});
			}));
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bad_alias.GetData(), bad_alias.GetPosition(), {LogicalType::TYPE()}, rows),
			    Catch::Matchers::Contains("wire type alias is not valid UTF-8"));

			// Non-UTF-8 collation
			const auto bad_collation = encode_type_col(serialize_raw_type([&](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::VARCHAR);
				write_nullable_obj(t, 101, "type_info", [&](Serializer &ti) {
					ti.WriteProperty(100, "type", LogicalTypeInfoType::STRING_TYPE_INFO);
					ti.WriteProperty<string>(200, "collation", bad_utf8);
				});
			}));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_collation.GetData(), bad_collation.GetPosition(),
			                                           {LogicalType::TYPE()}, rows),
			                    Catch::Matchers::Contains("wire type collation is not valid UTF-8"));

			// Non-UTF-8 GEOMETRY CRS definition
			const auto bad_crs = encode_type_col(StringValue::Get(Value::TYPE(LogicalType::GEOMETRY(bad_utf8))));
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(bad_crs.GetData(), bad_crs.GetPosition(), {LogicalType::TYPE()}, rows),
			    Catch::Matchers::Contains("wire type CRS definition is not valid UTF-8"));

			// Non-UTF-8 STRUCT and UNION field names
			const auto bad_struct_name = encode_type_col(
			    StringValue::Get(Value::TYPE(LogicalType::STRUCT({{Identifier(bad_utf8), LogicalType::INTEGER}}))));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_struct_name.GetData(), bad_struct_name.GetPosition(),
			                                           {LogicalType::TYPE()}, rows),
			                    Catch::Matchers::Contains("wire STRUCT field name is not valid UTF-8"));

			const auto bad_union_name = encode_type_col(
			    StringValue::Get(Value::TYPE(LogicalType::UNION({{Identifier(bad_utf8), LogicalType::INTEGER}}))));
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bad_union_name.GetData(), bad_union_name.GetPosition(),
			                                           {LogicalType::TYPE()}, rows),
			                    Catch::Matchers::Contains("wire STRUCT field name is not valid UTF-8"));
		}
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
