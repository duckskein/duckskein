#include "catch.hpp"

#include "duckskein/common/wire_utils.hpp"
#include "duckskein/error.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"
#include "duckskein/runtime/query_runtime.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/enums/pipeline_dependency_mode.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/execution/operator/helper/physical_result_sink.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/buffered_data/simple_buffered_data.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/pipeline_graph_view.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <unistd.h>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

//===--------------------------------------------------------------------===//
// Shared Test Helpers (Zero Sleep, Deterministic Synchronization)
//===--------------------------------------------------------------------===//

struct AccountingAllocatorState : public PrivateAllocatorData {
	atomic<idx_t> live_bytes {0};
	atomic<idx_t> peak_bytes {0};
	atomic<idx_t> total_allocations {0};
	atomic<idx_t> live_allocations {0};
	atomic<idx_t> fail_on_allocation {0};

	void RecordPeak(idx_t current) {
		auto prev = peak_bytes.load();
		while (current > prev && !peak_bytes.compare_exchange_weak(prev, current)) {
		}
	}
};

data_ptr_t AccountingAllocate(PrivateAllocatorData *private_data, idx_t size) {
	auto &state = private_data->Cast<AccountingAllocatorState>();
	const auto alloc_idx = state.total_allocations.fetch_add(1) + 1;
	const auto fail_idx = state.fail_on_allocation.load();
	if (fail_idx != 0 && alloc_idx == fail_idx) {
		return nullptr;
	}
	auto ptr = data_ptr_cast(std::malloc(size));
	if (!ptr) {
		return nullptr;
	}
	const auto updated = state.live_bytes.fetch_add(size) + size;
	state.live_allocations.fetch_add(1);
	state.RecordPeak(updated);
	return ptr;
}

void AccountingFree(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t size) {
	auto &state = private_data->Cast<AccountingAllocatorState>();
	state.live_bytes.fetch_sub(size);
	state.live_allocations.fetch_sub(1);
	std::free(pointer);
}

data_ptr_t AccountingReallocate(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t old_size, idx_t size) {
	auto &state = private_data->Cast<AccountingAllocatorState>();
	const auto alloc_idx = state.total_allocations.fetch_add(1) + 1;
	const auto fail_idx = state.fail_on_allocation.load();
	if (fail_idx != 0 && alloc_idx == fail_idx) {
		return nullptr;
	}
	auto ptr = data_ptr_cast(std::realloc(pointer, size));
	if (!ptr) {
		return nullptr;
	}
	state.live_bytes.fetch_sub(old_size);
	const auto updated = state.live_bytes.fetch_add(size) + size;
	state.RecordPeak(updated);
	return ptr;
}

class AccountingAllocator {
public:
	AccountingAllocator() {
		auto state = make_uniq<AccountingAllocatorState>();
		state_ptr = state.get();
		allocator = make_uniq<Allocator>(AccountingAllocate, AccountingFree, AccountingReallocate, std::move(state));
	}

	Allocator &Get() {
		return *allocator;
	}
	idx_t LiveBytes() const {
		return state_ptr->live_bytes.load();
	}
	idx_t LiveAllocations() const {
		return state_ptr->live_allocations.load();
	}
	void SetFailOnAllocation(idx_t alloc_index) {
		state_ptr->fail_on_allocation.store(alloc_index);
	}

private:
	AccountingAllocatorState *state_ptr = nullptr;
	unique_ptr<Allocator> allocator;
};

void RequireQuerySucceeded(const QueryResult &result) {
	INFO("Query error: " << (result.HasError() ? result.GetError() : ""));
	REQUIRE(!result.HasError());
}

void RequireChunksEqual(const DataChunk &expected, const DataChunk &actual) {
	REQUIRE(actual.ColumnCount() == expected.ColumnCount());
	REQUIRE(actual.size() == expected.size());
	for (idx_t col = 0; col < expected.ColumnCount(); col++) {
		REQUIRE(actual.data[col].GetType() == expected.data[col].GetType());
		for (idx_t row = 0; row < expected.size(); row++) {
			const auto expected_val = expected.GetValue(col, row);
			const auto actual_val = actual.GetValue(col, row);
			REQUIRE(actual_val.type() == expected_val.type());
			REQUIRE(actual_val.IsNull() == expected_val.IsNull());
			REQUIRE(ValueOperations::NotDistinctFrom(expected_val, actual_val));
		}
	}
}

void WriteLeU16Test(data_t *dst, uint16_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
}

void WriteLeU32Test(data_t *dst, uint32_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
	dst[2] = static_cast<data_t>((val >> 16U) & 0xFFU);
	dst[3] = static_cast<data_t>((val >> 24U) & 0xFFU);
}

void WriteLeU64Test(data_t *dst, uint64_t val) {
	for (idx_t i = 0; i < 8; i++) {
		dst[i] = static_cast<data_t>((val >> (i * 8U)) & 0xFFU);
	}
}

unique_ptr<DataChunk> MakeSimpleChunk(int64_t start_id, idx_t row_count) {
	auto chunk = make_uniq<DataChunk>();
	chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::VARCHAR}, row_count);
	auto *ids = FlatVector::GetDataMutable<int64_t>(chunk->data[0]);
	auto *strs = FlatVector::GetDataMutable<string_t>(chunk->data[1]);
	for (idx_t r = 0; r < row_count; r++) {
		if (r % 5 == 0) {
			FlatVector::SetNull(chunk->data[0], r, true);
			FlatVector::SetNull(chunk->data[1], r, true);
		} else {
			ids[r] = start_id + static_cast<int64_t>(r);
			const string label =
			    "payload_non_inlined_string_value_" + std::to_string(start_id + static_cast<int64_t>(r));
			strs[r] = StringVector::AddString(chunk->data[1], label);
		}
	}
	chunk->SetChildCardinality(row_count);
	return chunk;
}

class CountingRescheduleTask : public Task {
public:
	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Reschedule() override {
		reschedule_calls.fetch_add(1, std::memory_order_acq_rel);
	}
	atomic<uint64_t> reschedule_calls {0};
};

struct TempSpoolDir {
	LocalFileSystem fs;
	string path;

	TempSpoolDir() {
		static atomic<uint64_t> counter {0};
		const uint64_t id = counter.fetch_add(1);
		path = StringUtil::Format("/tmp/duckskein_spool_test_%lld_%llu", static_cast<long long>(::getpid()), id);
		if (fs.DirectoryExists(path)) {
			fs.RemoveDirectory(path);
		}
		fs.CreateDirectoriesRecursive(path);
	}
	~TempSpoolDir() {
		if (fs.DirectoryExists(path)) {
			fs.RemoveDirectory(path);
		}
	}
};

// Mock FileSystem injecting zero-byte short read/write errors to exercise I/O error branches.
class ShortIOFileSystem : public LocalFileSystem {
public:
	using LocalFileSystem::Read;
	using LocalFileSystem::Write;

	bool fail_write = false;
	bool fail_read = false;

	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
		if (fail_write) {
			return 0;
		}
		return LocalFileSystem::Write(handle, buffer, nr_bytes);
	}

	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
		if (fail_read) {
			return 0;
		}
		return LocalFileSystem::Read(handle, buffer, nr_bytes);
	}
};

// Mock FileSystem injecting sync/move/abort/remove failures and mapping a synthetic s3:// prefix to a local dir.
class FaultySpoolFileSystem : public LocalFileSystem {
public:
	using LocalFileSystem::OpenFile;

	string remote_prefix;
	string local_root;
	bool fail_sync = false;
	bool fail_move = false;
	bool fail_abort = false;
	bool fail_try_remove = false;
	atomic<uint64_t> abort_calls {0};
	atomic<uint64_t> move_calls {0};

	string MapPath(const string &path) const {
		if (!remote_prefix.empty() && StringUtil::StartsWith(path, remote_prefix)) {
			return local_root + "/" + path.substr(remote_prefix.size());
		}
		return path;
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
	                                optional_ptr<FileOpener> opener = nullptr) override {
		return LocalFileSystem::OpenFile(MapPath(path), flags, opener);
	}

	void CreateDirectoriesRecursive(const string &path, optional_ptr<FileOpener> opener = nullptr) override {
		LocalFileSystem::CreateDirectoriesRecursive(MapPath(path), opener);
	}

	bool FileExists(const string &filename, optional_ptr<FileOpener> opener = nullptr) override {
		return LocalFileSystem::FileExists(MapPath(filename), opener);
	}

	bool DirectoryExists(const string &directory, optional_ptr<FileOpener> opener = nullptr) override {
		return LocalFileSystem::DirectoryExists(MapPath(directory), opener);
	}

	void MoveFile(const string &source, const string &target, optional_ptr<FileOpener> opener = nullptr) override {
		move_calls.fetch_add(1, std::memory_order_acq_rel);
		if (fail_move) {
			throw IOException("Injected MoveFile failure");
		}
		LocalFileSystem::MoveFile(MapPath(source), MapPath(target), opener);
	}

	bool TryRemoveFile(const string &filename, optional_ptr<FileOpener> opener = nullptr) override {
		if (fail_try_remove) {
			throw IOException("Injected TryRemoveFile failure");
		}
		return LocalFileSystem::TryRemoveFile(MapPath(filename), opener);
	}

	void FileSync(FileHandle &handle) override {
		if (fail_sync) {
			throw IOException("Injected FileSync failure");
		}
		LocalFileSystem::FileSync(handle);
	}

	void AbortFileWrite(FileHandle &handle) override {
		abort_calls.fetch_add(1, std::memory_order_acq_rel);
		if (fail_abort) {
			handle.Close();
			throw IOException("Injected AbortFileWrite failure");
		}
		LocalFileSystem::AbortFileWrite(handle);
	}
};

struct EncodedSqlPlan {
	vector<data_t> bytes;
	PhysicalPlanStartMetadata metadata;
};

EncodedSqlPlan EncodeSqlPlan(Connection &con, const string &sql, const string &label = "",
                             PhysicalPlanCollectorMode collector_mode = PhysicalPlanCollectorMode::DEFAULT_UNORDERED) {
	EncodedSqlPlan encoded;
	encoded.metadata.query_label = label;
	encoded.metadata.statement_type = StatementType::SELECT_STATEMENT;
	encoded.metadata.collector_mode = collector_mode;

	con.context->RunFunctionInTransaction([&]() {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		REQUIRE(parser.statements.size() == 1);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		encoded.metadata.names = IdentifiersToStrings(planner.names);
		encoded.metadata.properties = planner.properties;

		Optimizer optimizer(*planner.binder, *con.context);
		auto logical = optimizer.Optimize(std::move(planner.plan));
		auto physical = PhysicalPlanGenerator(*con.context).Plan(std::move(logical));
		encoded.metadata.types = physical->Root().GetTypes();

		MemoryStream stream;
		PhysicalPlanCodec::Serialize(*con.context, physical->Root(), stream);
		encoded.bytes.assign(stream.GetData(), stream.GetData() + stream.GetPosition());
	});
	return encoded;
}

vector<string> FormatRows(const vector<vector<Value>> &rows, bool sort_rows) {
	vector<string> out;
	out.reserve(rows.size());
	for (const auto &row : rows) {
		string line;
		for (const auto &v : row) {
			line += v.ToString() + "|";
		}
		out.push_back(std::move(line));
	}
	if (sort_rows) {
		std::sort(out.begin(), out.end());
	}
	return out;
}

vector<string> CollectQueryResultRows(QueryResult &res, bool sort_rows) {
	vector<vector<Value>> rows;
	while (true) {
		auto chunk = res.FetchRaw();
		if (!chunk || chunk->size() == 0) {
			break;
		}
		for (idx_t r = 0; r < chunk->size(); r++) {
			vector<Value> row;
			row.reserve(chunk->ColumnCount());
			for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
				row.push_back(chunk->GetValue(c, r));
			}
			rows.push_back(std::move(row));
		}
	}
	return FormatRows(rows, sort_rows);
}

struct CountingOptimizerInfo : public OptimizerExtensionInfo {
	atomic<uint64_t> pre_optimize_calls {0};
	atomic<uint64_t> optimize_calls {0};
};

void CountPreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &) {
	static_cast<CountingOptimizerInfo *>(input.info.get())->pre_optimize_calls++;
}

void CountOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &) {
	static_cast<CountingOptimizerInfo *>(input.info.get())->optimize_calls++;
}

// Deterministic condition-variable barrier installed as a ClientContextState for multi-threaded Start tests.
struct CheckpointBarrierState : public ClientContextState {
	std::mutex mu;
	std::condition_variable cv;
	bool entered = false;
	bool released = false;
	atomic<uint64_t> schedule_committed {0};
	atomic<uint64_t> tasks_started {0};

	PipelineBuildCheckpointAction OnPipelinesBuilt(ClientContext &, const PipelineGraphView &) override {
		{
			std::lock_guard<std::mutex> lk(mu);
			entered = true;
		}
		cv.notify_all();
		std::unique_lock<std::mutex> lk(mu);
		cv.wait(lk, [&]() { return released; });
		return PipelineBuildCheckpointAction::CONTINUE;
	}

	void OnScheduleCommitted(ClientContext &) override {
		schedule_committed++;
	}

	void OnTaskStart(ClientContext &) override {
		tasks_started++;
	}

	void WaitUntilEntered() {
		std::unique_lock<std::mutex> lk(mu);
		cv.wait(lk, [&]() { return entered; });
	}

	void Release() {
		{
			std::lock_guard<std::mutex> lk(mu);
			released = true;
		}
		cv.notify_all();
	}
};

} // namespace

//===--------------------------------------------------------------------===//
// 1. DataChunkWireCodec Tests (DSK-EXCHANGE-001, 004, 005)
//===--------------------------------------------------------------------===//

TEST_CASE("DataChunkWireCodec round-trips primitives, NULLs, strings, nested types, batch index, and EOS "
          "(DSK-EXCHANGE-001, DSK-EXCHANGE-004, DSK-EXCHANGE-005)",
          "[duckskein][exchange]") {
	SECTION(
	    "primitives, NULLs, strings, nested structs/lists/maps, compressed and uncompressed, BufferManager allocator") {
		DuckDB db(nullptr);
		Connection con(db);
		auto res = con.Query("SELECT "
		                     "  i::BIGINT AS id, "
		                     "  CASE WHEN i % 4 = 0 THEN NULL ELSE repeat('x', 96) || i::VARCHAR END AS txt, "
		                     "  CASE WHEN i % 3 = 0 THEN NULL ELSE {'k': i, 'label': 's_' || i::VARCHAR} END AS st, "
		                     "  CASE WHEN i % 5 = 0 THEN NULL ELSE [i, i + 1, NULL, i * 2] END AS lst, "
		                     "  CASE WHEN i % 6 = 0 THEN NULL ELSE map(['a', 'b'], [i, i + 10]) END AS mp "
		                     "FROM range(48) r(i)");
		RequireQuerySucceeded(*res);
		auto source_chunk = res->FetchRaw();
		REQUIRE(source_chunk != nullptr);
		REQUIRE(source_chunk->size() == 48);

		AccountingAllocator alloc;
		const uint64_t ordered_batch = (uint64_t(3) << 32) | uint64_t(17);

		// Compressed frame WITH HAS_BATCH_INDEX (ORDERED_GATHER edge).
		{
			auto frame = DataChunkWireCodec::EncodeChunk(*source_chunk, 7, 2, 11, optional_idx(ordered_batch), true);
			DataChunk decoded;
			DataChunkFrameHeader header;
			REQUIRE(DataChunkWireCodec::DecodeFrame(frame, alloc.Get(), decoded, header));
			REQUIRE(alloc.LiveBytes() > 0);
			REQUIRE(header.magic == DATA_CHUNK_FRAME_MAGIC);
			REQUIRE(header.version == DATA_CHUNK_FRAME_VERSION);
			REQUIRE(header.HasBatchIndex());
			REQUIRE(header.IsCompressed());
			REQUIRE(!header.IsEndOfStream());
			REQUIRE(header.exchange_id == 7);
			REQUIRE(header.partition_id == 2);
			REQUIRE(header.sequence_no == 11);
			REQUIRE(header.batch_index == ordered_batch);
			REQUIRE(header.payload_bytes == frame.size() - DATA_CHUNK_FRAME_HEADER_BYTES);
			RequireChunksEqual(*source_chunk, decoded);
		}
		REQUIRE(alloc.LiveBytes() == 0);
		REQUIRE(alloc.LiveAllocations() == 0);

		// Uncompressed frame WITHOUT batch index decoded onto BufferManager::GetBufferAllocator().
		{
			auto &bm_allocator = BufferManager::GetBufferManager(*db.instance).GetBufferAllocator();
			auto frame = DataChunkWireCodec::EncodeChunk(*source_chunk, 9, 4, 12, optional_idx(), false);
			DataChunk decoded;
			DataChunkFrameHeader header;
			REQUIRE(DataChunkWireCodec::DecodeFrame(frame, bm_allocator, decoded, header));
			REQUIRE(!header.HasBatchIndex());
			REQUIRE(!header.IsCompressed());
			REQUIRE(!header.IsEndOfStream());
			REQUIRE(header.batch_index == 0);
			RequireChunksEqual(*source_chunk, decoded);
		}
	}

	SECTION("END_OF_STREAM frame returns false and leaves output chunk untouched") {
		auto eos_frame = DataChunkWireCodec::EncodeEos(42, 5, 99);
		REQUIRE(eos_frame.size() == DATA_CHUNK_FRAME_HEADER_BYTES);

		auto sentinel = MakeSimpleChunk(100, 4);
		DataChunk out_chunk;
		out_chunk.Initialize(Allocator::DefaultAllocator(), sentinel->GetTypes(), 4);
		sentinel->Copy(out_chunk);

		AccountingAllocator alloc;
		DataChunkFrameHeader header;
		REQUIRE(!DataChunkWireCodec::DecodeFrame(eos_frame, alloc.Get(), out_chunk, header));
		REQUIRE(header.IsEndOfStream());
		REQUIRE(!header.HasBatchIndex());
		REQUIRE(header.exchange_id == 42);
		REQUIRE(header.partition_id == 5);
		REQUIRE(header.sequence_no == 99);
		REQUIRE(header.payload_bytes == 0);
		REQUIRE(alloc.LiveBytes() == 0);
		RequireChunksEqual(*sentinel, out_chunk);
	}

	SECTION("validation, corruption, truncation, encode limit, and OOM rejection paths") {
		AccountingAllocator alloc;
		DataChunk out_chunk;
		DataChunkFrameHeader header;

		// Zero-column chunk rejected on encode.
		DataChunk empty_schema_chunk;
		REQUIRE_THROWS_WITH(DataChunkWireCodec::EncodeChunk(empty_schema_chunk, 1, 0, 0, optional_idx(), true),
		                    Catch::Contains("DuckSkein EXCHANGE_FAILED:") && Catch::Contains("EMPTY_CHUNK_SCHEMA"));

		auto valid_chunk = MakeSimpleChunk(1, 16);
		// Exceeding max_frame_bytes throws ENCODE_LIMIT_EXCEEDED.
		REQUIRE_THROWS_WITH(DataChunkWireCodec::EncodeChunk(*valid_chunk, 1, 0, 0, optional_idx(), true, 48),
		                    Catch::Contains("DuckSkein EXCHANGE_FAILED:") && Catch::Contains("ENCODE_LIMIT_EXCEEDED"));

		auto valid_frame = DataChunkWireCodec::EncodeChunk(*valid_chunk, 1, 0, 0, optional_idx(), false);

		// Truncated header (< 40 bytes).
		vector<data_t> short_frame(valid_frame.begin(), valid_frame.begin() + 12);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(short_frame, alloc.Get(), out_chunk, header),
		                    Catch::Contains("TRUNCATED_FRAME_HEADER"));

		// Corrupt magic.
		auto bad_magic = valid_frame;
		WriteLeU32Test(bad_magic.data() + 0, 0xDEADBEEFU);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_magic, alloc.Get(), out_chunk, header),
		                    Catch::Contains("INVALID_FRAME_MAGIC"));

		// Unsupported version.
		auto bad_version = valid_frame;
		WriteLeU16Test(bad_version.data() + 4, 99);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_version, alloc.Get(), out_chunk, header),
		                    Catch::Contains("UNSUPPORTED_FRAME_VERSION"));

		// Unknown flags.
		auto bad_flags = valid_frame;
		WriteLeU16Test(bad_flags.data() + 6, 0x8000U);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_flags, alloc.Get(), out_chunk, header),
		                    Catch::Contains("INVALID_FRAME_FLAGS"));

		// Payload length mismatch.
		auto truncated_payload = valid_frame;
		truncated_payload.pop_back();
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(truncated_payload, alloc.Get(), out_chunk, header),
		                    Catch::Contains("FRAME_LENGTH_MISMATCH"));

		// Bit-flipped payload caught by CRC32.
		auto bad_crc = valid_frame;
		bad_crc.back() ^= 0x55U;
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_crc, alloc.Get(), out_chunk, header),
		                    Catch::Contains("FRAME_CHECKSUM_MISMATCH"));

		// Invalid EOS frame carrying HAS_BATCH_INDEX flag.
		auto bad_eos = DataChunkWireCodec::EncodeEos(1, 0, 1);
		WriteLeU16Test(bad_eos.data() + 6, FRAME_FLAG_END_OF_STREAM | FRAME_FLAG_HAS_BATCH_INDEX);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_eos, alloc.Get(), out_chunk, header),
		                    Catch::Contains("INVALID_EOS_FRAME"));

		// Data frame with zero payload bytes (valid CRC32 of empty).
		auto empty_data = DataChunkWireCodec::EncodeEos(1, 0, 1);
		WriteLeU16Test(empty_data.data() + 6, 0);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(empty_data, alloc.Get(), out_chunk, header),
		                    Catch::Contains("EMPTY_DATA_PAYLOAD"));

		// A chunk whose type nests deeper than MAX_WIRE_NESTING_LEVEL is refused instead of recursing further.
		{
			auto deep_type = LogicalType(LogicalType::INTEGER);
			for (idx_t depth = 0; depth < MAX_WIRE_NESTING_LEVEL; depth++) {
				deep_type = LogicalType::LIST(deep_type);
			}
			DataChunk deep_chunk;
			deep_chunk.Initialize(Allocator::DefaultAllocator(), {deep_type});
			deep_chunk.data[0].Append(Value(deep_type));
			deep_chunk.SetChildCardinality(1);
			const auto deep_frame = DataChunkWireCodec::EncodeChunk(deep_chunk, 1, 0, 0, optional_idx(), false);
			DataChunk decoded;
			DataChunkFrameHeader deep_header;
			REQUIRE_THROWS_WITH(
			    DataChunkWireCodec::DecodeFrame(deep_frame, Allocator::DefaultAllocator(), decoded, deep_header),
			    Catch::Contains("CHUNK_DESERIALIZE_FAILED") && Catch::Contains("nesting depth"));
		}

		// Truncated serialized DataChunk with recomputed length and CRC32 triggers CHUNK_DESERIALIZE_FAILED.
		auto forged_truncated = valid_frame;
		forged_truncated.resize(DATA_CHUNK_FRAME_HEADER_BYTES + 6);
		WriteLeU32Test(forged_truncated.data() + 32, 6);
		const uint32_t forged_crc =
		    DataChunkWireCodec::ComputeCrc32(forged_truncated.data() + DATA_CHUNK_FRAME_HEADER_BYTES, 6);
		WriteLeU32Test(forged_truncated.data() + 36, forged_crc);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(forged_truncated, alloc.Get(), out_chunk, header),
		                    Catch::Contains("CHUNK_DESERIALIZE_FAILED"));

		// Trailing bytes after valid payload with recomputed length and CRC32 triggers TRAILING_PAYLOAD_BYTES.
		auto forged_trailing = valid_frame;
		forged_trailing.push_back(0xAA);
		forged_trailing.push_back(0xBB);
		const uint32_t trailing_payload_len =
		    static_cast<uint32_t>(forged_trailing.size() - DATA_CHUNK_FRAME_HEADER_BYTES);
		WriteLeU32Test(forged_trailing.data() + 32, trailing_payload_len);
		const uint32_t trailing_crc = DataChunkWireCodec::ComputeCrc32(
		    forged_trailing.data() + DATA_CHUNK_FRAME_HEADER_BYTES, trailing_payload_len);
		WriteLeU32Test(forged_trailing.data() + 36, trailing_crc);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(forged_trailing, alloc.Get(), out_chunk, header),
		                    Catch::Contains("TRAILING_PAYLOAD_BYTES"));

		// OOM during deserialization propagates OutOfMemoryException and leaves zero leaked allocations.
		AccountingAllocator oom_alloc;
		oom_alloc.SetFailOnAllocation(1);
		DataChunk oom_chunk;
		REQUIRE_THROWS_AS(DataChunkWireCodec::DecodeFrame(valid_frame, oom_alloc.Get(), oom_chunk, header),
		                  OutOfMemoryException);
		REQUIRE(oom_alloc.LiveBytes() == 0);
		REQUIRE(oom_alloc.LiveAllocations() == 0);
	}
}

//===--------------------------------------------------------------------===//
// 2. ExchangeChannel Tests (DSK-EXCHANGE-002, 003, 004, DSK-START-011)
//===--------------------------------------------------------------------===//

TEST_CASE("ExchangeChannel credit backpressure, InterruptState callbacks, BufferManager accounting, and Fail/Close "
          "(DSK-EXCHANGE-002, DSK-EXCHANGE-003, DSK-EXCHANGE-004, DSK-START-011)",
          "[duckskein][exchange]") {
	SECTION("invalid credit limit and CREDIT_VIOLATION rejection") {
		REQUIRE_THROWS_WITH(ExchangeChannel(0), Catch::Contains("DuckSkein INVALID_ARGUMENT:"));

		auto chunk = MakeSimpleChunk(0, 16);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 1, 0, 0, optional_idx(), false);
		REQUIRE(frame.size() > 64);

		ExchangeChannel channel(64);
		REQUIRE(channel.CreditLimitBytes() == 64);
		REQUIRE_THROWS_WITH(channel.PushFrame(frame, InterruptState()),
		                    Catch::Contains("DuckSkein EXCHANGE_FAILED:") && Catch::Contains("CREDIT_VIOLATION"));
		REQUIRE(channel.InFlightBytes() == 0);
	}

	SECTION("multi-threaded producer/consumer with credit backpressure and BufferManager reservations") {
		DuckDB db(nullptr);
		auto &bm = BufferManager::GetBufferManager(*db.instance);
		const idx_t baseline_used = bm.GetUsedMemory();

		constexpr idx_t NUM_CHUNKS = 24;
		vector<unique_ptr<DataChunk>> sent_chunks;
		vector<vector<data_t>> encoded_frames;
		uint64_t max_frame_size = 0;
		for (idx_t i = 0; i < NUM_CHUNKS; i++) {
			sent_chunks.push_back(MakeSimpleChunk(static_cast<int64_t>(i * 10), 10));
			auto frame = DataChunkWireCodec::EncodeChunk(*sent_chunks.back(), 3, 1, i, optional_idx(i), true);
			max_frame_size = std::max<uint64_t>(max_frame_size, frame.size());
			encoded_frames.push_back(std::move(frame));
		}

		// Credit window allows ~2 frames in flight, forcing deterministic producer backpressure.
		const uint64_t credit_limit = max_frame_size * 2;
		ExchangeChannel channel(credit_limit, &bm);

		auto producer_signal = make_shared_ptr<InterruptDoneSignalState>();
		auto consumer_signal = make_shared_ptr<InterruptDoneSignalState>();
		InterruptState producer_interrupt(producer_signal);
		InterruptState consumer_interrupt(consumer_signal);

		std::mutex gate_mu;
		std::condition_variable gate_cv;
		bool producer_hit_block = false;
		bool release_consumer = false;

		std::thread producer([&]() {
			for (idx_t i = 0; i < NUM_CHUNKS; i++) {
				auto frame = encoded_frames[i];
				while (true) {
					const auto status = channel.PushFrame(frame, producer_interrupt);
					REQUIRE(channel.InFlightBytes() <= credit_limit);
					if (status == PushStatus::ACCEPTED) {
						break;
					}
					REQUIRE(status == PushStatus::BLOCKED);
					{
						std::lock_guard<std::mutex> lk(gate_mu);
						producer_hit_block = true;
					}
					gate_cv.notify_all();
					producer_signal->Await();
				}
			}
			channel.FinishProducer();
			// Idempotent second FinishProducer and PushFrame after finish.
			channel.FinishProducer();
			REQUIRE(channel.PushFrame(DataChunkWireCodec::EncodeEos(3, 1, NUM_CHUNKS), producer_interrupt) ==
			        PushStatus::CLOSED);
		});

		// Wait deterministically until producer has saturated credit and blocked at least once.
		{
			std::unique_lock<std::mutex> lk(gate_mu);
			gate_cv.wait(lk, [&]() { return producer_hit_block; });
			release_consumer = true;
		}
		REQUIRE(release_consumer);
		REQUIRE(channel.ProducerBlockCount() >= 1);
		REQUIRE(bm.GetUsedMemory() >= baseline_used + channel.InFlightBytes());

		AccountingAllocator decode_alloc;
		vector<unique_ptr<DataChunk>> received_chunks;
		vector<DataChunkFrameHeader> received_headers;

		while (true) {
			auto out = make_uniq<DataChunk>();
			DataChunkFrameHeader hdr;
			const auto status = channel.PopChunk(decode_alloc.Get(), *out, hdr, consumer_interrupt);
			if (status == PopStatus::BLOCKED) {
				consumer_signal->Await();
				continue;
			}
			if (status == PopStatus::FINISHED) {
				break;
			}
			REQUIRE(status == PopStatus::CHUNK);
			received_chunks.push_back(std::move(out));
			received_headers.push_back(hdr);
		}

		producer.join();

		REQUIRE(received_chunks.size() == NUM_CHUNKS);
		for (idx_t i = 0; i < NUM_CHUNKS; i++) {
			REQUIRE(received_headers[i].sequence_no == i);
			REQUIRE(received_headers[i].batch_index == i);
			RequireChunksEqual(*sent_chunks[i], *received_chunks[i]);
		}
		received_chunks.clear();
		REQUIRE(decode_alloc.LiveBytes() == 0);
		REQUIRE(channel.InFlightBytes() == 0);
		REQUIRE(channel.TotalBytesExchanged() > 0);
		REQUIRE(bm.GetUsedMemory() == baseline_used);
	}

	SECTION("InterruptMode::TASK reschedules blocked consumer and producer, and explicit EOS frame finishes PopChunk") {
		auto chunk = MakeSimpleChunk(1, 8);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 5, 0, 0, optional_idx(), false);
		auto eos_frame = DataChunkWireCodec::EncodeEos(5, 0, 1);

		ExchangeChannel channel(frame.size());
		auto consumer_task = make_shared_ptr<CountingRescheduleTask>();
		auto producer_task = make_shared_ptr<CountingRescheduleTask>();
		InterruptState consumer_int {weak_ptr<Task>(consumer_task)};
		InterruptState producer_int {weak_ptr<Task>(producer_task)};

		// Empty channel blocks consumer and wakes it via Task::Reschedule on PushFrame.
		DataChunk decoded;
		DataChunkFrameHeader hdr;
		REQUIRE(channel.PopChunk(Allocator::DefaultAllocator(), decoded, hdr, consumer_int) == PopStatus::BLOCKED);
		REQUIRE(channel.ConsumerBlockCount() == 1);
		REQUIRE(consumer_task->reschedule_calls.load() == 0);

		REQUIRE(channel.PushFrame(frame, producer_int) == PushStatus::ACCEPTED);
		REQUIRE(consumer_task->reschedule_calls.load() == 1);

		// Full channel blocks producer and wakes it via Task::Reschedule on PopChunk.
		REQUIRE(channel.PushFrame(eos_frame, producer_int) == PushStatus::BLOCKED);
		REQUIRE(channel.ProducerBlockCount() == 1);
		REQUIRE(producer_task->reschedule_calls.load() == 0);

		REQUIRE(channel.PopChunk(Allocator::DefaultAllocator(), decoded, hdr, consumer_int) == PopStatus::CHUNK);
		REQUIRE(producer_task->reschedule_calls.load() == 1);
		RequireChunksEqual(*chunk, decoded);

		// Pushing explicit EOS frame causes PopChunk to return FINISHED.
		REQUIRE(channel.PushFrame(eos_frame, producer_int) == PushStatus::ACCEPTED);
		REQUIRE(channel.PopChunk(Allocator::DefaultAllocator(), decoded, hdr, consumer_int) == PopStatus::FINISHED);
		REQUIRE(hdr.IsEndOfStream());
		REQUIRE(channel.InFlightBytes() == 0);
	}

	SECTION("Fail() and Close() wake blocked producer and consumer threads with zero leaked bytes") {
		DuckDB db(nullptr);
		auto &bm = BufferManager::GetBufferManager(*db.instance);
		const idx_t baseline_used = bm.GetUsedMemory();

		auto chunk = MakeSimpleChunk(1, 8);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 2, 0, 0, optional_idx(), false);

		// 1. Fail() wakes a blocked producer and frees buffered bytes.
		{
			ExchangeChannel ch(frame.size(), &bm);
			auto prod_sig = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState prod_int(prod_sig);

			REQUIRE(ch.PushFrame(frame, prod_int) == PushStatus::ACCEPTED);
			REQUIRE(ch.InFlightBytes() == frame.size());

			std::mutex mu;
			std::condition_variable cv;
			bool blocked = false;
			PushStatus post_fail_status = PushStatus::ACCEPTED;

			std::thread prod_thread([&]() {
				REQUIRE(ch.PushFrame(frame, prod_int) == PushStatus::BLOCKED);
				{
					std::lock_guard<std::mutex> lk(mu);
					blocked = true;
				}
				cv.notify_one();
				prod_sig->Await();
				post_fail_status = ch.PushFrame(frame, prod_int);
			});

			{
				std::unique_lock<std::mutex> lk(mu);
				cv.wait(lk, [&]() { return blocked; });
			}
			ch.Fail("transport disconnected");
			prod_thread.join();

			REQUIRE(post_fail_status == PushStatus::FAILED);
			REQUIRE(ch.IsFailed());
			REQUIRE(ch.FailureReason() == "transport disconnected");
			REQUIRE(ch.InFlightBytes() == 0);
			REQUIRE(bm.GetUsedMemory() == baseline_used);

			DataChunk out;
			DataChunkFrameHeader hdr;
			REQUIRE_THROWS_WITH(ch.PopChunk(Allocator::DefaultAllocator(), out, hdr, InterruptState()),
			                    Catch::Contains("DuckSkein EXCHANGE_FAILED:") &&
			                        Catch::Contains("transport disconnected"));
		}

		// 2. Fail("") wakes a blocked consumer with default failure reason.
		{
			ExchangeChannel ch(frame.size());
			auto cons_sig = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState cons_int(cons_sig);

			std::mutex mu;
			std::condition_variable cv;
			bool blocked = false;
			bool caught_exchange_error = false;

			std::thread cons_thread([&]() {
				DataChunk out;
				DataChunkFrameHeader hdr;
				REQUIRE(ch.PopChunk(Allocator::DefaultAllocator(), out, hdr, cons_int) == PopStatus::BLOCKED);
				{
					std::lock_guard<std::mutex> lk(mu);
					blocked = true;
				}
				cv.notify_one();
				cons_sig->Await();
				try {
					ch.PopChunk(Allocator::DefaultAllocator(), out, hdr, cons_int);
				} catch (const IOException &ex) {
					caught_exchange_error = StringUtil::Contains(ex.what(), "DuckSkein EXCHANGE_FAILED:");
				}
			});

			{
				std::unique_lock<std::mutex> lk(mu);
				cv.wait(lk, [&]() { return blocked; });
			}
			ch.Fail("");
			cons_thread.join();
			REQUIRE(caught_exchange_error);
			REQUIRE(ch.FailureReason() == "exchange channel failed");
		}

		// 3. Close() wakes blocked producer and consumer and releases all buffered bytes.
		{
			ExchangeChannel ch(frame.size(), &bm);
			auto prod_sig = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState prod_int(prod_sig);
			REQUIRE(ch.PushFrame(frame, prod_int) == PushStatus::ACCEPTED);

			std::mutex mu;
			std::condition_variable cv;
			bool blocked = false;
			PushStatus after_close = PushStatus::ACCEPTED;

			std::thread prod_thread([&]() {
				REQUIRE(ch.PushFrame(frame, prod_int) == PushStatus::BLOCKED);
				{
					std::lock_guard<std::mutex> lk(mu);
					blocked = true;
				}
				cv.notify_one();
				prod_sig->Await();
				after_close = ch.PushFrame(frame, prod_int);
			});

			{
				std::unique_lock<std::mutex> lk(mu);
				cv.wait(lk, [&]() { return blocked; });
			}
			ch.Close();
			prod_thread.join();

			REQUIRE(after_close == PushStatus::CLOSED);
			REQUIRE(ch.IsClosed());
			REQUIRE(ch.InFlightBytes() == 0);
			REQUIRE(bm.GetUsedMemory() == baseline_used);

			DataChunk out;
			DataChunkFrameHeader hdr;
			REQUIRE(ch.PopChunk(Allocator::DefaultAllocator(), out, hdr, InterruptState()) == PopStatus::FINISHED);
		}

		// 4. Destructor releases buffered BufferManager reservations cleanly.
		{
			ExchangeChannel ch(frame.size() * 4, &bm);
			REQUIRE(ch.PushFrame(frame, InterruptState()) == PushStatus::ACCEPTED);
			REQUIRE(ch.InFlightBytes() == frame.size());
		}
		REQUIRE(bm.GetUsedMemory() == baseline_used);
	}

	SECTION("BufferManager OOM on PushFrame fails fast with zero leaked in-flight bytes (DSK-EXCHANGE-003)") {
		DBConfig config;
		config.options.maximum_memory = 1ULL * 1024ULL * 1024ULL;
		DuckDB tight_db(nullptr, &config);
		auto &tight_bm = BufferManager::GetBufferManager(*tight_db.instance);

		// Oversized raw frame exceeding the 1 MiB BufferManager memory limit.
		vector<data_t> huge_frame(2ULL * 1024ULL * 1024ULL, 0);
		ExchangeChannel channel(4ULL * 1024ULL * 1024ULL, &tight_bm);
		REQUIRE_THROWS_AS(channel.PushFrame(std::move(huge_frame), InterruptState()), OutOfMemoryException);
		REQUIRE(channel.InFlightBytes() == 0);
	}
}

//===--------------------------------------------------------------------===//
// 3. SharedSpoolExchange Tests (DSK-EXCHANGE-018)
//===--------------------------------------------------------------------===//

TEST_CASE("SharedSpoolExchange writes, verifies, reads, and cleans up native DataChunk segments (DSK-EXCHANGE-018)",
          "[duckskein][exchange][spool]") {
	TempSpoolDir tmp;

	SECTION("path construction and validation") {
		REQUIRE_THROWS_WITH(SharedSpoolExchange::BuildQueryDirectoryPath("", "q1"),
		                    Catch::Contains("MISSING_EXCHANGE_SPOOL_URI"));
		REQUIRE_THROWS_WITH(SharedSpoolExchange::BuildQueryDirectoryPath(tmp.path, ""),
		                    Catch::Contains("INVALID_SPOOL_QUERY_ID"));
		REQUIRE_THROWS_WITH(SharedSpoolExchange::BuildQueryDirectoryPath(tmp.path, "../escape"),
		                    Catch::Contains("INVALID_SPOOL_QUERY_ID"));
		REQUIRE_THROWS_WITH(SharedSpoolExchange::BuildQueryDirectoryPath(tmp.path, "a/b"),
		                    Catch::Contains("INVALID_SPOOL_QUERY_ID"));

		const string dir = SharedSpoolExchange::BuildQueryDirectoryPath(tmp.path + "///", "query_42");
		REQUIRE(dir == tmp.path + "/query_42");
		const string seg = SharedSpoolExchange::BuildSegmentPath(tmp.path + "/", "query_42", 7, 3);
		REQUIRE(seg == tmp.path + "/query_42/ex_7_p_3.dskseg");
	}

	SECTION("multi-chunk and empty-segment round-trip with AccountingAllocator and CleanupQuerySpool") {
		auto c0 = MakeSimpleChunk(0, 12);
		auto c1 = MakeSimpleChunk(100, 18);

		auto writer = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_spool_1", 11, 2, true);
		REQUIRE(!writer->IsSealed());
		REQUIRE(writer->SegmentPath() == tmp.path + "/q_spool_1/ex_11_p_2.dskseg");
		writer->AppendChunk(*c0, optional_idx(10));
		writer->AppendChunk(*c1, optional_idx(11));
		const auto seal = writer->SealSegment();
		REQUIRE(writer->IsSealed());
		REQUIRE(seal.frame_count == 2);
		REQUIRE(seal.exchange_id == 11);
		REQUIRE(seal.partition_id == 2);
		REQUIRE(seal.total_bytes == seal.body_bytes + SharedSpoolExchange::SPOOL_TRAILER_BYTES);
		REQUIRE(seal.segment_digest_hex.size() == 64);

		// Appending or sealing again after SealSegment is rejected.
		REQUIRE_THROWS_WITH(writer->AppendChunk(*c0), Catch::Contains("SEGMENT_ALREADY_SEALED"));
		REQUIRE_THROWS_WITH(writer->SealSegment(), Catch::Contains("SEGMENT_ALREADY_SEALED"));

		AccountingAllocator alloc;
		{
			vector<DataChunkFrameHeader> headers;
			auto read_chunks = SharedSpoolExchange::ReadSegment(tmp.fs, seal.segment_path, alloc.Get(), 11, 2,
			                                                    seal.segment_digest_hex, &headers);
			REQUIRE(read_chunks.size() == 2);
			REQUIRE(headers.size() == 2);
			REQUIRE(alloc.LiveBytes() > 0);
			REQUIRE(headers[0].sequence_no == 0);
			REQUIRE(headers[0].batch_index == 10);
			REQUIRE(headers[1].sequence_no == 1);
			REQUIRE(headers[1].batch_index == 11);
			RequireChunksEqual(*c0, *read_chunks[0]);
			RequireChunksEqual(*c1, *read_chunks[1]);
		}
		REQUIRE(alloc.LiveBytes() == 0);
		REQUIRE(alloc.LiveAllocations() == 0);

		// Empty (0-chunk) sealed segment round-trips cleanly.
		auto empty_writer = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_spool_1", 11, 3, true);
		const auto empty_seal = empty_writer->SealSegment();
		REQUIRE(empty_seal.frame_count == 0);
		REQUIRE(empty_seal.body_bytes == 0);
		auto empty_read = SharedSpoolExchange::ReadSegment(tmp.fs, empty_seal.segment_path, alloc.Get(), 11, 3,
		                                                   empty_seal.segment_digest_hex);
		REQUIRE(empty_read.empty());

		// Cleanup removes directory and is idempotent on repeated calls.
		SharedSpoolExchange::CleanupQuerySpool(tmp.fs, tmp.path, "q_spool_1");
		REQUIRE(!tmp.fs.DirectoryExists(tmp.path + "/q_spool_1"));
		REQUIRE_NOTHROW(SharedSpoolExchange::CleanupQuerySpool(tmp.fs, tmp.path, "q_spool_1"));
	}

	SECTION("missing, unsealed, truncated, tampered, and short-I/O segment rejections") {
		AccountingAllocator alloc;

		// Missing segment.
		REQUIRE_THROWS_WITH(
		    SharedSpoolExchange::ReadSegment(tmp.fs, tmp.path + "/does_not_exist.dskseg", alloc.Get(), 1, 0),
		    Catch::Contains("SPOOL_SEGMENT_MISSING"));

		// Truncated file smaller than trailer.
		const string tiny_path = tmp.path + "/tiny.dskseg";
		{
			auto fh = tmp.fs.OpenFile(tiny_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			data_t buf[16] = {};
			fh->Write(buf, sizeof(buf));
			fh->Close();
		}
		REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, tiny_path, alloc.Get(), 1, 0),
		                    Catch::Contains("SPOOL_SEGMENT_TRUNCATED"));

		// Unsealed segment (writer destroyed before SealSegment): atomic staging cleans up temp file and never
		// publishes.
		string unsealed_path;
		string unsealed_staging;
		{
			auto c0 = MakeSimpleChunk(1, 20);
			auto w = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_unsealed", 1, 0, false);
			unsealed_path = w->SegmentPath();
			unsealed_staging = w->StagingPath();
			REQUIRE(!unsealed_staging.empty());
			REQUIRE(unsealed_staging != unsealed_path);
			w->AppendChunk(*c0);
			REQUIRE(tmp.fs.FileExists(unsealed_staging));
			REQUIRE(!tmp.fs.FileExists(unsealed_path));
		}
		REQUIRE(!tmp.fs.FileExists(unsealed_path));
		REQUIRE(!tmp.fs.FileExists(unsealed_staging));
		REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, unsealed_path, alloc.Get(), 1, 0),
		                    Catch::Contains("SPOOL_SEGMENT_MISSING"));

		// Raw corrupt/unsealed file >= trailer size with invalid trailer magic is rejected.
		const string corrupt_trailer_path = tmp.path + "/corrupt_trailer.dskseg";
		{
			auto fh = tmp.fs.OpenFile(corrupt_trailer_path,
			                          FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			vector<data_t> garbage_bytes(SharedSpoolExchange::SPOOL_TRAILER_BYTES + 32, data_t(0xAB));
			fh->Write(garbage_bytes.data(), garbage_bytes.size());
			fh->Close();
		}
		REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, corrupt_trailer_path, alloc.Get(), 1, 0),
		                    Catch::Contains("SPOOL_SEGMENT_UNSEALED_OR_CORRUPT"));

		// Build a valid sealed segment and test all tampering vectors on copies.
		auto c0 = MakeSimpleChunk(10, 6);
		auto c1 = MakeSimpleChunk(20, 6);
		auto w = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_tamper", 5, 2, false);
		w->AppendChunk(*c0);
		const auto seal = w->SealSegment();

		auto read_all_bytes = [&](const string &p) {
			auto fh = tmp.fs.OpenFile(p, FileFlags::FILE_FLAGS_READ);
			const auto sz = static_cast<idx_t>(tmp.fs.GetFileSize(*fh));
			vector<data_t> bytes(sz);
			fh->Read(bytes.data(), sz);
			fh->Close();
			return bytes;
		};
		auto write_all_bytes = [&](const string &p, vector<data_t> bytes) {
			auto fh = tmp.fs.OpenFile(p, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			fh->Write(bytes.data(), bytes.size());
			fh->Close();
		};
		const auto orig_bytes = read_all_bytes(seal.segment_path);
		const idx_t trailer_pos = orig_bytes.size() - SharedSpoolExchange::SPOOL_TRAILER_BYTES;

		// Wrong expected_digest_hex.
		REQUIRE_THROWS_WITH(
		    SharedSpoolExchange::ReadSegment(tmp.fs, seal.segment_path, alloc.Get(), 5, 2, string(64, '0')),
		    Catch::Contains("SPOOL_SEGMENT_DIGEST_MISMATCH"));

		// Wrong declared body_bytes in trailer.
		{
			auto bad = orig_bytes;
			WriteLeU64Test(bad.data() + trailer_pos + 16, seal.body_bytes + 8);
			const string p = tmp.path + "/bad_size.dskseg";
			write_all_bytes(p, std::move(bad));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, p, alloc.Get(), 5, 2),
			                    Catch::Contains("SPOOL_SEGMENT_SIZE_MISMATCH"));
		}

		// Truncated frame length prefix (< 4 bytes remaining in body).
		{
			auto bad = orig_bytes;
			bad.insert(bad.begin() + static_cast<std::ptrdiff_t>(trailer_pos), {data_t(0x01), data_t(0x02)});
			WriteLeU64Test(bad.data() + trailer_pos + 2 + 16, seal.body_bytes + 2);
			const string p = tmp.path + "/short_len_prefix.dskseg";
			write_all_bytes(p, std::move(bad));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, p, alloc.Get(), 5, 2),
			                    Catch::Contains("SPOOL_FRAME_TRUNCATED"));
		}

		// Corrupted frame_len exceeding remaining body bytes.
		{
			auto bad = orig_bytes;
			WriteLeU32Test(bad.data(), 999999);
			const string p = tmp.path + "/bad_frame_len.dskseg";
			write_all_bytes(p, std::move(bad));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, p, alloc.Get(), 5, 2),
			                    Catch::Contains("SPOOL_FRAME_TRUNCATED"));
		}

		// Wrong expected exchange_id / partition_id triggers SPOOL_FRAME_IDENTITY_MISMATCH.
		REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, seal.segment_path, alloc.Get(), 99, 2),
		                    Catch::Contains("SPOOL_FRAME_IDENTITY_MISMATCH"));

		// Tampered trailer declared_frames triggers SPOOL_FRAME_COUNT_MISMATCH.
		{
			auto bad = orig_bytes;
			WriteLeU64Test(bad.data() + trailer_pos + 8, 99);
			const string p = tmp.path + "/bad_frame_count.dskseg";
			write_all_bytes(p, std::move(bad));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, p, alloc.Get(), 5, 2),
			                    Catch::Contains("SPOOL_FRAME_COUNT_MISMATCH"));
		}

		// Frame replaced with another valid-CRC32 same-identity chunk caught by trailer SHA-256 digest!
		{
			auto replacement = DataChunkWireCodec::EncodeChunk(*c1, 5, 2, 0, optional_idx(), false);
			vector<data_t> bad;
			bad.resize(4 + replacement.size() + SharedSpoolExchange::SPOOL_TRAILER_BYTES);
			WriteLeU32Test(bad.data(), static_cast<uint32_t>(replacement.size()));
			std::memcpy(bad.data() + 4, replacement.data(), replacement.size());
			std::memcpy(bad.data() + 4 + replacement.size(), orig_bytes.data() + trailer_pos,
			            SharedSpoolExchange::SPOOL_TRAILER_BYTES);
			// Patch body_bytes in trailer so it reaches the final digest verification.
			WriteLeU64Test(bad.data() + 4 + replacement.size() + 16, 4ULL + replacement.size());
			const string p = tmp.path + "/forged_frame_bad_digest.dskseg";
			write_all_bytes(p, std::move(bad));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, p, alloc.Get(), 5, 2),
			                    Catch::Contains("SPOOL_SEGMENT_DIGEST_MISMATCH"));
		}

		// Short write & short read I/O failure paths via ShortIOFileSystem.
		{
			ShortIOFileSystem short_fs;
			short_fs.fail_write = true;
			auto sw = SharedSpoolExchange::CreateWriter(short_fs, tmp.path, "q_short_io", 1, 0, false);
			REQUIRE_THROWS_WITH(sw->AppendChunk(*c0), Catch::Contains("SPOOL_IO_SHORT_WRITE"));

			short_fs.fail_write = false;
			short_fs.fail_read = true;
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(short_fs, seal.segment_path, alloc.Get(), 5, 2),
			                    Catch::Contains("SPOOL_IO_SHORT_READ"));
		}
	}
}

//===--------------------------------------------------------------------===//
// 4. QueryRegistry Tests (DSK-FAIL-003, Doc 12 section 8.1/8.2, Doc 09 section 7.2)
//===--------------------------------------------------------------------===//

TEST_CASE("QueryRegistry tracks active queries, enforces idempotent CancelQuery, and merges deadlines",
          "[duckskein][runtime]") {
	QueryRegistry registry;

	SECTION("validation errors on RegisterQuery, UpdateQuery, FinishQuery, and CancelQuery") {
		QueryRuntimeRecord bad;
		REQUIRE_THROWS_WITH(registry.RegisterQuery(bad), Catch::Contains("EMPTY_QUERY_ID"));

		bad.query_id = "q1";
		bad.role = "INVALID";
		REQUIRE_THROWS_WITH(registry.RegisterQuery(bad), Catch::Contains("INVALID_QUERY_ROLE"));

		bad.role = "COORDINATOR";
		bad.state = "BOGUS";
		REQUIRE_THROWS_WITH(registry.RegisterQuery(bad), Catch::Contains("INVALID_QUERY_STATE"));

		REQUIRE_THROWS_WITH(registry.UpdateQuery("q1", nullptr), Catch::Contains("NULL_UPDATER"));
		REQUIRE_THROWS_WITH(registry.UpdateQuery("missing", [](QueryRuntimeRecord &) {}),
		                    Catch::Contains("UNKNOWN_QUERY"));
		REQUIRE_THROWS_WITH(registry.FinishQuery("q1", "RUNNING"), Catch::Contains("INVALID_TERMINAL_STATE"));
		REQUIRE_THROWS_WITH(registry.FinishQuery("missing", "FINISHED"), Catch::Contains("UNKNOWN_QUERY"));
		REQUIRE_THROWS_WITH(registry.CancelQuery("missing"),
		                    Catch::Contains("DuckSkein INVALID_ARGUMENT:") && Catch::Contains("UNKNOWN_QUERY"));
	}

	SECTION("register, update, deterministic snapshot, idempotent cancel, and finished-cancel rejection") {
		atomic<uint64_t> cancel_calls {0};

		QueryRuntimeRecord q2;
		q2.query_id = "q_b";
		q2.role = "WORKER";
		q2.connection_id = 20;
		q2.decision = "REMOTE";
		q2.worker_positions = 4;
		q2.state = "PLANNING";
		q2.started_at_ms = 2000;
		q2.deadline_ms = 12000;

		QueryRuntimeRecord q1;
		q1.query_id = "q_a";
		q1.role = "COORDINATOR";
		q1.connection_id = 10;
		q1.decision = "REMOTE";
		q1.cluster_name = "analytics";
		q1.worker_positions = 4;
		q1.state = "RUNNING";
		q1.started_at_ms = 1000;
		q1.deadline_ms = 11000;
		q1.tasks_live = 8;
		q1.cancel_callback = [&]() {
			cancel_calls++;
		};

		QueryRuntimeRecord q3;
		q3.query_id = "q_c";
		q3.role = "COORDINATOR";
		q3.state = "RUNNING";
		q3.started_at_ms = 1000;

		registry.RegisterQuery(q2);
		registry.RegisterQuery(q3);
		registry.RegisterQuery(q1);
		REQUIRE_THROWS_WITH(registry.RegisterQuery(q1), Catch::Contains("DUPLICATE_QUERY_ID"));

		registry.UpdateQuery("q_b", [](QueryRuntimeRecord &rec) {
			rec.state = "RUNNING";
			rec.bytes_exchanged = 4096;
			rec.tasks_live = 3;
		});

		const auto snap = registry.SnapshotActiveQueries();
		REQUIRE(snap.size() == 3);
		REQUIRE(snap[0].query_id == "q_a");
		REQUIRE(snap[1].query_id == "q_c");
		REQUIRE(snap[2].query_id == "q_b");
		REQUIRE(snap[2].bytes_exchanged == 4096);
		REQUIRE(snap[2].tasks_live == 3);

		// First CancelQuery transitions to CANCELLING and invokes cancel_callback once; second is idempotent.
		REQUIRE(registry.CancelQuery("q_a"));
		REQUIRE(cancel_calls.load() == 1);
		REQUIRE(!registry.CancelQuery("q_a"));
		REQUIRE(cancel_calls.load() == 1);

		// Finishing queries removes them from active snapshot and makes CancelQuery throw INVALID_ARGUMENT.
		registry.FinishQuery("q_a", "FAILED", "cancelled");
		registry.FinishQuery("q_b", "FINISHED");
		registry.FinishQuery("q_c", "FAILED", "worker_lost");

		REQUIRE(registry.SnapshotActiveQueries().empty());
		REQUIRE_THROWS_WITH(registry.CancelQuery("q_a"), Catch::Contains("DuckSkein INVALID_ARGUMENT:") &&
		                                                     Catch::Contains("QUERY_ALREADY_FINISHED"));
		REQUIRE_THROWS_WITH(registry.CancelQuery("q_b"), Catch::Contains("DuckSkein INVALID_ARGUMENT:") &&
		                                                     Catch::Contains("QUERY_ALREADY_FINISHED"));
	}

	SECTION("ComputeEffectiveDeadlineMs merges finite deadlines and saturates on overflow") {
		REQUIRE_THROWS_WITH(QueryRegistry::ComputeEffectiveDeadlineMs(1000, 0, 0), Catch::Contains("INVALID_DEADLINE"));
		REQUIRE(QueryRegistry::ComputeEffectiveDeadlineMs(1000, 0, 5000) == 6000);
		REQUIRE(QueryRegistry::ComputeEffectiveDeadlineMs(1000, 2000, 5000) == 3000);
		REQUIRE(QueryRegistry::ComputeEffectiveDeadlineMs(1000, 9000, 5000) == 6000);

		const uint64_t max_u64 = NumericLimits<uint64_t>::Maximum();
		REQUIRE(QueryRegistry::ComputeEffectiveDeadlineMs(max_u64 - 100, 0, 500) == max_u64);
	}
}

//===--------------------------------------------------------------------===//
// 5. WorkerQueryDriverPool Tests (DSK-START-001..005, 007, 010, 012, 013)
//===--------------------------------------------------------------------===//

TEST_CASE("WorkerQueryDriverPool executes physical plans via Core Seams #1/#2/#4/#5 with zero re-planning, "
          "digest verification, deduplication, and WORKER_QUERY_LIMIT "
          "(DSK-START-001, DSK-START-004, DSK-START-005, DSK-START-007, DSK-START-010, DSK-START-013)",
          "[duckskein][runtime][worker_pool]") {
	SECTION("parameter and payload validation") {
		REQUIRE_THROWS_WITH(WorkerQueryDriverPool(0), Catch::Contains("INVALID_MAX_ACTIVE_QUERIES"));

		DuckDB db(nullptr);
		Connection con(db);
		WorkerQueryDriverPool pool(2);
		PhysicalPlanStartMetadata meta;

		REQUIRE_THROWS_WITH(WorkerQueryDriverPool::ComputePipelineGraphDigest(*con.context, {}, meta),
		                    Catch::Contains("EMPTY_PLAN_PAYLOAD"));
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*con.context, "", "s1", {1, 2}, meta, ""),
		                    Catch::Contains("EMPTY_START_IDENTITY"));
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*con.context, "q1", "", {1, 2}, meta, ""),
		                    Catch::Contains("EMPTY_START_IDENTITY"));
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*con.context, "q1", "s1", {}, meta, ""),
		                    Catch::Contains("EMPTY_PLAN_PAYLOAD"));

		// Corrupt truncated plan bytes hit PlanBytesReadStream EOF -> STRICT_DESERIALIZATION_REJECTED.
		const vector<data_t> garbage = {data_t(0x64), data_t(0x00), data_t(0x05)};
		REQUIRE_THROWS_WITH(WorkerQueryDriverPool::ComputePipelineGraphDigest(*con.context, garbage, meta),
		                    Catch::Contains("STRICT_DESERIALIZATION_REJECTED"));
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*con.context, "q_bad", "s1", garbage, meta, ""),
		                    Catch::Contains("STRICT_DESERIALIZATION_REJECTED"));

		// Non-serialization metadata error in ComputePipelineGraphDigest propagates directly.
		PhysicalPlanStartMetadata invalid_meta;
		invalid_meta.names = {"mismatched_col"};
		REQUIRE_THROWS_WITH(WorkerQueryDriverPool::ComputePipelineGraphDigest(*con.context, garbage, invalid_meta),
		                    Catch::Contains("does not match type count"));
	}

	SECTION(
	    "end-to-end Worker execution with zero Optimizer calls, FORCE_SATURATION determinism, and digest mismatch") {
		DuckDB coord_db(nullptr);
		Connection coord_con(coord_db);
		RequireQuerySucceeded(*coord_con.Query(
		    "CREATE TABLE fact AS SELECT i AS id, i % 10 AS k1, (i * 3) % 7 AS k2, i * 5 AS v FROM range(200) r(i)"));
		RequireQuerySucceeded(*coord_con.Query("CREATE TABLE dim1 AS SELECT i AS id, i * 11 AS v FROM range(10) r(i)"));
		RequireQuerySucceeded(*coord_con.Query("CREATE TABLE dim2 AS SELECT i AS id, i * 13 AS v FROM range(7) r(i)"));

		// Separate Worker DB with counting OptimizerExtension proving zero planning on Worker.
		DuckDB worker_db(nullptr);
		auto opt_info = make_shared_ptr<CountingOptimizerInfo>();
		OptimizerExtension ext;
		ext.pre_optimize_function = CountPreOptimize;
		ext.optimize_function = CountOptimize;
		ext.optimizer_info = opt_info;
		OptimizerExtension::Register(DBConfig::GetConfig(*worker_db.instance), ext);

		Connection worker_con(worker_db);
		RequireQuerySucceeded(*worker_con.Query(
		    "CREATE TABLE fact AS SELECT i AS id, i % 10 AS k1, (i * 3) % 7 AS k2, i * 5 AS v FROM range(200) r(i)"));
		RequireQuerySucceeded(
		    *worker_con.Query("CREATE TABLE dim1 AS SELECT i AS id, i * 11 AS v FROM range(10) r(i)"));
		RequireQuerySucceeded(*worker_con.Query("CREATE TABLE dim2 AS SELECT i AS id, i * 13 AS v FROM range(7) r(i)"));

		const string sql = "SELECT f.id, f.v + d1.v + d2.v AS total "
		                   "FROM fact f JOIN dim1 d1 ON f.k1 = d1.id JOIN dim2 d2 ON f.k2 = d2.id "
		                   "ORDER BY f.id";
		auto oracle_res = coord_con.Query(sql);
		RequireQuerySucceeded(*oracle_res);
		const auto expected_rows = CollectQueryResultRows(*oracle_res, false);

		auto encoded = EncodeSqlPlan(coord_con, sql, "", PhysicalPlanCollectorMode::DEFAULT_BATCH_ORDERED);

		// DSK-START-005: FORCE_SATURATION digest is identical across threads = 1 and threads = 8.
		RequireQuerySucceeded(*coord_con.Query("SET threads = 1"));
		const string digest_t1 = WorkerQueryDriverPool::ComputePipelineGraphDigest(*coord_con.context, encoded.bytes,
		                                                                           encoded.metadata, true);
		REQUIRE(digest_t1.size() == 64);

		RequireQuerySucceeded(*coord_con.Query("SET threads = 8"));
		const string digest_t8 = WorkerQueryDriverPool::ComputePipelineGraphDigest(*coord_con.context, encoded.bytes,
		                                                                           encoded.metadata, true);
		REQUIRE(digest_t8 == digest_t1);

		const string digest_respect = WorkerQueryDriverPool::ComputePipelineGraphDigest(
		    *coord_con.context, encoded.bytes, encoded.metadata, false);
		REQUIRE(digest_respect.size() == 64);

		// Explicitly set local pipeline_dependency_mode on worker_con to verify SavePipelineDependencyMode restores it.
		RequireQuerySucceeded(*worker_con.Query("SET pipeline_dependency_mode = 'respect_parallelism'"));

		// Sanity check: normal SQL invokes optimizer on worker_con; direct physical plan start does NOT.
		opt_info->pre_optimize_calls = 0;
		opt_info->optimize_calls = 0;
		RequireQuerySucceeded(*worker_con.Query("SELECT 1"));
		REQUIRE(opt_info->optimize_calls.load() > 0);

		opt_info->pre_optimize_calls = 0;
		opt_info->optimize_calls = 0;

		WorkerQueryDriverPool pool(4);
		REQUIRE(pool.MaxActiveQueries() == 4);
		const auto exec_res = pool.ExecuteWorkerPlan(*worker_con.context, "q_exec_1", "sess_1", encoded.bytes,
		                                             encoded.metadata, digest_t1, true);
		REQUIRE(exec_res.succeeded);
		REQUIRE(!exec_res.deduplicated_replay);
		REQUIRE(exec_res.actual_pipeline_graph_digest == digest_t1);
		REQUIRE(exec_res.pipelines_built_count == 1);
		REQUIRE(exec_res.schedule_committed_count == 1);
		REQUIRE(exec_res.tasks_started_count > 0);
		REQUIRE(exec_res.executor_created_count == 1);
		REQUIRE(FormatRows(exec_res.rows, false) == expected_rows);
		REQUIRE(opt_info->pre_optimize_calls.load() == 0);
		REQUIRE(opt_info->optimize_calls.load() == 0);
		REQUIRE(pool.ActiveQueries() == 0);
		REQUIRE(!pool.HasPublishedScope("q_exec_1", "sess_1"));
		REQUIRE(Settings::Get<PipelineDependencyModeSetting>(*worker_con.context) ==
		        PipelineDependencyMode::RESPECT_PARALLELISM);

		// DSK-START-004: mismatched expected_pipeline_graph_digest stops with ZERO scheduled tasks.
		auto observer = make_shared_ptr<CheckpointBarrierState>();
		observer->Release();
		worker_con.context->registered_state->Insert("mismatch_observer", observer);
		const string wrong_digest(64, 'a');
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*worker_con.context, "q_mismatch", "sess_1", encoded.bytes,
		                                           encoded.metadata, wrong_digest, true),
		                    Catch::Contains("DuckSkein PIPELINE_GRAPH_DIGEST_MISMATCH:"));
		REQUIRE(observer->schedule_committed.load() == 0);
		REQUIRE(observer->tasks_started.load() == 0);
		worker_con.context->registered_state->Remove("mismatch_observer");

		// Replaying the failed Start returns the cached PIPELINE_GRAPH_DIGEST_MISMATCH without a new Executor.
		const uint64_t execs_before = pool.TotalExecutorsCreated();
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*worker_con.context, "q_mismatch", "sess_1", encoded.bytes,
		                                           encoded.metadata, wrong_digest, true),
		                    Catch::Contains("DuckSkein PIPELINE_GRAPH_DIGEST_MISMATCH:"));
		REQUIRE(pool.TotalExecutorsCreated() == execs_before);

		// DSK-START-004 (Release build): perturbing force_saturation=false at threads=16 diverges from
		// FORCE_SATURATION.
#ifndef DEBUG
		RequireQuerySucceeded(*worker_con.Query("SET threads = 16"));
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*worker_con.context, "q_respect_diverge", "sess_1", encoded.bytes,
		                                           encoded.metadata, digest_t1, false),
		                    Catch::Contains("DuckSkein PIPELINE_GRAPH_DIGEST_MISMATCH:"));
#endif

		// Pre-interrupted worker context returns QUERY_CANCELLED.
		worker_con.context->Interrupt();
		REQUIRE_THROWS_WITH(pool.ExecuteWorkerPlan(*worker_con.context, "q_interrupted", "sess_1", encoded.bytes,
		                                           encoded.metadata, digest_t1, true),
		                    Catch::Contains("DuckSkein QUERY_CANCELLED:"));
		worker_con.context->ClearInterrupt();

		// Runtime execution error (non-DuckSkein, non-constant-foldable table cast) propagates and caches exact
		// ExceptionType via ErrorData::Throw() on replay (M2-8).
		auto cast_err_plan = EncodeSqlPlan(coord_con, "SELECT ('bad_' || id::VARCHAR)::INTEGER FROM dim1");
		const auto cast_digest = WorkerQueryDriverPool::ComputePipelineGraphDigest(
		    *coord_con.context, cast_err_plan.bytes, cast_err_plan.metadata, true);
		ExceptionType first_err_type = ExceptionType::INVALID;
		try {
			pool.ExecuteWorkerPlan(*worker_con.context, "q_cast_err", "sess_1", cast_err_plan.bytes,
			                       cast_err_plan.metadata, cast_digest, true);
			FAIL("Expected ConversionException on first execution");
		} catch (const duckdb::Exception &ex) {
			first_err_type = ErrorData(ex).Type();
		}
		REQUIRE(first_err_type == ExceptionType::CONVERSION);

		const uint64_t execs_after_cast = pool.TotalExecutorsCreated();
		ExceptionType replay_err_type = ExceptionType::INVALID;
		try {
			pool.ExecuteWorkerPlan(*worker_con.context, "q_cast_err", "sess_1", cast_err_plan.bytes,
			                       cast_err_plan.metadata, cast_digest, true);
			FAIL("Expected ConversionException on cached replay");
		} catch (const duckdb::Exception &ex) {
			replay_err_type = ErrorData(ex).Type();
		}
		REQUIRE(replay_err_type == ExceptionType::CONVERSION);
		REQUIRE(pool.TotalExecutorsCreated() == execs_after_cast);
	}

	SECTION("idempotent Start deduplication (sequential and concurrent) and WORKER_QUERY_LIMIT "
	        "(DSK-START-007, DSK-START-010)") {
		DuckDB db(nullptr);
		Connection plan_con(db);
		Connection worker_con1(db);
		Connection worker_con2(db);
		Connection worker_con3(db);

		const string sql = "SELECT i, i * 2 AS doubled FROM range(20) r(i) WHERE i % 2 = 0";
		auto encoded = EncodeSqlPlan(plan_con, sql, "dedupe_and_limit_plan");
		auto other_encoded = EncodeSqlPlan(plan_con, "SELECT i FROM range(5) r(i)", "other_plan");
		const string expected_digest =
		    WorkerQueryDriverPool::ComputePipelineGraphDigest(*plan_con.context, encoded.bytes, encoded.metadata, true);

		// Pool with max_active_queries = 1 and admission_wait_ms = 0 for immediate WORKER_QUERY_LIMIT rejection.
		WorkerQueryDriverPool tight_pool(1, 0);
		auto barrier = make_shared_ptr<CheckpointBarrierState>();
		worker_con1.context->registered_state->Insert("test_barrier", barrier);

		WorkerPlanExecutionResult first_res;
		std::thread t1([&]() {
			first_res = tight_pool.ExecuteWorkerPlan(*worker_con1.context, "q_dup", "sess_A", encoded.bytes,
			                                         encoded.metadata, expected_digest, true);
		});

		barrier->WaitUntilEntered();
		REQUIRE(tight_pool.ActiveQueries() == 1);
		REQUIRE(tight_pool.HasPublishedScope("q_dup", "sess_A"));

		// Conflicting payload for identical (query_id, worker_session_id) rejected with START_IDEMPOTENCY_CONFLICT.
		REQUIRE_THROWS_WITH(tight_pool.ExecuteWorkerPlan(*worker_con2.context, "q_dup", "sess_A", other_encoded.bytes,
		                                                 other_encoded.metadata, expected_digest, true),
		                    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));

		// Distinct query while pool is full rejected immediately with WORKER_QUERY_LIMIT (0 new Executors).
		const uint64_t execs_while_full = tight_pool.TotalExecutorsCreated();
		REQUIRE_THROWS_WITH(tight_pool.ExecuteWorkerPlan(*worker_con2.context, "q_rejected", "sess_A", encoded.bytes,
		                                                 encoded.metadata, expected_digest, true),
		                    Catch::Contains("DuckSkein WORKER_QUERY_LIMIT:"));
		REQUIRE(tight_pool.TotalExecutorsCreated() == execs_while_full);

		// Concurrent identical duplicate Start attaches to in-flight execution without creating a second Executor.
		WorkerPlanExecutionResult dup_res;
		std::thread t_dup([&]() {
			dup_res = tight_pool.ExecuteWorkerPlan(*worker_con3.context, "q_dup", "sess_A", encoded.bytes,
			                                       encoded.metadata, expected_digest, true);
		});

		barrier->Release();
		t1.join();
		t_dup.join();
		worker_con1.context->registered_state->Remove("test_barrier");

		REQUIRE(first_res.succeeded);
		REQUIRE(!first_res.deduplicated_replay);
		REQUIRE(dup_res.succeeded);
		REQUIRE(dup_res.deduplicated_replay);
		REQUIRE(FormatRows(dup_res.rows, true) == FormatRows(first_res.rows, true));
		REQUIRE(tight_pool.TotalExecutorsCreated() == 1);
		REQUIRE(tight_pool.ActiveQueries() == 0);

		// Sequential duplicate replay after completion also returns cached result with 0 new Executors.
		const auto seq_replay = tight_pool.ExecuteWorkerPlan(*worker_con2.context, "q_dup", "sess_A", encoded.bytes,
		                                                     encoded.metadata, expected_digest, true);
		REQUIRE(seq_replay.deduplicated_replay);
		REQUIRE(FormatRows(seq_replay.rows, true) == FormatRows(first_res.rows, true));
		REQUIRE(tight_pool.TotalExecutorsCreated() == 1);

		// Bounded admission wait: queued query waits on cv and succeeds immediately when slot frees.
		WorkerQueryDriverPool wait_pool(1, 5000);
		auto wait_barrier = make_shared_ptr<CheckpointBarrierState>();
		worker_con1.context->registered_state->Insert("wait_barrier", wait_barrier);

		WorkerPlanExecutionResult w1_res;
		WorkerPlanExecutionResult w2_res;
		std::thread wt1([&]() {
			w1_res = wait_pool.ExecuteWorkerPlan(*worker_con1.context, "q_wait_1", "sess_B", encoded.bytes,
			                                     encoded.metadata, expected_digest, true);
		});
		wait_barrier->WaitUntilEntered();

		std::thread wt2([&]() {
			w2_res = wait_pool.ExecuteWorkerPlan(*worker_con2.context, "q_wait_2", "sess_B", encoded.bytes,
			                                     encoded.metadata, expected_digest, true);
		});
		// Wait deterministically for wt2 to enter the admission wait queue before releasing wt1.
		while (wait_pool.QueuedWaiters() == 0) {
			std::this_thread::yield();
		}
		wait_barrier->Release();
		wt1.join();
		wt2.join();
		worker_con1.context->registered_state->Remove("wait_barrier");

		REQUIRE(w1_res.succeeded);
		REQUIRE(w2_res.succeeded);
		REQUIRE(wait_pool.TotalExecutorsCreated() == 2);
		REQUIRE(wait_pool.ActiveQueries() == 0);
		REQUIRE(wait_pool.QueuedWaiters() == 0);
	}
}

//===--------------------------------------------------------------------===//
// 6. SpeculativeRaceCoordinator & QueryCompletionLatch (DSK-START-014)
//===--------------------------------------------------------------------===//

TEST_CASE("SpeculativeRaceCoordinator and QueryCompletionLatch arbitrate local vs distributed racing (DSK-START-014)",
          "[duckskein][runtime][race]") {
	SECTION("QueryCompletionLatch single-winner semantics and late-callback firing") {
		QueryCompletionLatch latch;
		atomic<uint64_t> local_cancels {0};
		atomic<uint64_t> dist_cancels {0};
		atomic<uint64_t> state_changes {0};

		latch.SetCancelCallback(RaceBranch::LOCAL, [&]() { local_cancels++; });
		latch.SetCancelCallback(RaceBranch::DISTRIBUTED, [&]() { dist_cancels++; });
		latch.SetStateChangeCallback([&]() { state_changes++; });

		REQUIRE(latch.IsPending());
		REQUIRE(latch.TryClaimWinner(RaceBranch::LOCAL));
		REQUIRE(!latch.TryClaimWinner(RaceBranch::DISTRIBUTED));
		REQUIRE(!latch.TryCancel());
		REQUIRE(latch.State() == CompletionState::LOCAL_WON);
		REQUIRE(local_cancels.load() == 0);
		REQUIRE(dist_cancels.load() == 1);
		REQUIRE(state_changes.load() == 1);

		// Late state-change and loser cancel callback registration fires immediately.
		atomic<uint64_t> late_state_cb {0};
		latch.SetStateChangeCallback([&]() { late_state_cb++; });
		REQUIRE(late_state_cb.load() == 1);

		QueryCompletionLatch late_latch;
		REQUIRE(late_latch.TryCancel());
		REQUIRE(!late_latch.TryCancel());
		atomic<uint64_t> late_local {0};
		atomic<uint64_t> late_dist {0};
		late_latch.SetCancelCallback(RaceBranch::LOCAL, [&]() { late_local++; });
		late_latch.SetCancelCallback(RaceBranch::DISTRIBUTED, [&]() { late_dist++; });
		REQUIRE(late_local.load() == 1);
		REQUIRE(late_dist.load() == 1);

		// TryCancel with both branch callbacks and state-change callback pre-registered fires all three once.
		QueryCompletionLatch pre_reg_latch;
		atomic<uint64_t> pre_local {0};
		atomic<uint64_t> pre_dist {0};
		atomic<uint64_t> pre_state {0};
		pre_reg_latch.SetCancelCallback(RaceBranch::LOCAL, [&]() { pre_local++; });
		pre_reg_latch.SetCancelCallback(RaceBranch::DISTRIBUTED, [&]() { pre_dist++; });
		pre_reg_latch.SetStateChangeCallback([&]() { pre_state++; });
		REQUIRE(pre_reg_latch.TryCancel());
		REQUIRE(pre_local.load() == 1);
		REQUIRE(pre_dist.load() == 1);
		REQUIRE(pre_state.load() == 1);
	}

	SECTION("validation, race_delay_ms == 0, fast local win, and pre-cancelled latch") {
		REQUIRE_THROWS_WITH(SpeculativeRaceCoordinator::RunRace(100, nullptr, nullptr, nullptr, nullptr),
		                    Catch::Contains("NULL_LOCAL_BRANCH"));

		// race_delay_ms == 0 disables race completely.
		atomic<bool> dist_ran {false};
		auto r_disabled = SpeculativeRaceCoordinator::RunRace(
		    0, []() { return RaceBranchOutcome {true, "local_only", ""}; },
		    [&]() {
			    dist_ran = true;
			    return RaceBranchOutcome {true, "dist", ""};
		    },
		    nullptr, nullptr);
		REQUIRE(r_disabled.winner == CompletionState::LOCAL_WON);
		REQUIRE(!r_disabled.distributed_launched);
		REQUIRE(!dist_ran.load());
		REQUIRE(!r_disabled.distributed_cancelled);
		REQUIRE(r_disabled.winner_payload == "local_only");

		// race_delay_ms == 0 error propagation.
		auto r_disabled_err = SpeculativeRaceCoordinator::RunRace(
		    0, []() { return RaceBranchOutcome {false, "", "local failed"}; }, nullptr, nullptr, nullptr);
		REQUIRE(r_disabled_err.winner == CompletionState::PENDING);
		REQUIRE(r_disabled_err.error_message == "local failed");

		// Fast local finishes before large race_delay_ms (60s) -> wakes immediately, never launches cluster.
		auto r_fast = SpeculativeRaceCoordinator::RunRace(
		    60000, []() { return RaceBranchOutcome {true, "fast_local", ""}; },
		    [&]() {
			    dist_ran = true;
			    return RaceBranchOutcome {true, "dist", ""};
		    },
		    nullptr, nullptr);
		REQUIRE(r_fast.winner == CompletionState::LOCAL_WON);
		REQUIRE(!r_fast.distributed_launched);
		REQUIRE(!dist_ran.load());
		REQUIRE(!r_fast.distributed_cancelled);
		REQUIRE(r_fast.winner_payload == "fast_local");

		// Pre-cancelled latch runs neither branch.
		auto pre_cancelled = make_shared_ptr<QueryCompletionLatch>();
		pre_cancelled->TryCancel();
		atomic<bool> local_ran {false};
		auto r_precancel = SpeculativeRaceCoordinator::RunRace(
		    1000,
		    [&]() {
			    local_ran = true;
			    return RaceBranchOutcome {true, "x", ""};
		    },
		    nullptr, nullptr, nullptr, pre_cancelled);
		REQUIRE(r_precancel.winner == CompletionState::CANCELLED);
		REQUIRE(!local_ran.load());
		REQUIRE(!r_precancel.distributed_launched);
	}

	SECTION("slow local triggers race: distributed wins and cancels local cleanly") {
		std::mutex mu;
		std::condition_variable cv;
		bool local_cancel_called = false;
		std::function<void()> fire_delay;

		auto res = SpeculativeRaceCoordinator::RunRace(
		    60000,
		    [&]() {
			    fire_delay();
			    std::unique_lock<std::mutex> lk(mu);
			    cv.wait(lk, [&]() { return local_cancel_called; });
			    return RaceBranchOutcome {false, "", "cancelled"};
		    },
		    [&]() { return RaceBranchOutcome {true, "distributed_winner", ""}; },
		    [&]() {
			    {
				    std::lock_guard<std::mutex> lk(mu);
				    local_cancel_called = true;
			    }
			    cv.notify_all();
		    },
		    nullptr, nullptr, [&](std::function<void()> trigger) { fire_delay = std::move(trigger); });

		REQUIRE(res.winner == CompletionState::DISTRIBUTED_WON);
		REQUIRE(res.distributed_launched);
		REQUIRE(res.local_cancelled);
		REQUIRE(!res.distributed_cancelled);
		REQUIRE(res.winner_payload == "distributed_winner");
	}

	SECTION("slow local triggers race: local wins and cancels distributed cleanly (real timer expiry)") {
		std::mutex mu;
		std::condition_variable cv;
		bool dist_started = false;
		bool dist_cancelled = false;

		auto res = SpeculativeRaceCoordinator::RunRace(
		    1,
		    [&]() {
			    std::unique_lock<std::mutex> lk(mu);
			    cv.wait(lk, [&]() { return dist_started; });
			    return RaceBranchOutcome {true, "local_race_winner", ""};
		    },
		    [&]() {
			    {
				    std::lock_guard<std::mutex> lk(mu);
				    dist_started = true;
			    }
			    cv.notify_all();
			    std::unique_lock<std::mutex> lk(mu);
			    cv.wait(lk, [&]() { return dist_cancelled; });
			    return RaceBranchOutcome {false, "", "cancelled"};
		    },
		    nullptr,
		    [&]() {
			    {
				    std::lock_guard<std::mutex> lk(mu);
				    dist_cancelled = true;
			    }
			    cv.notify_all();
		    });

		REQUIRE(res.winner == CompletionState::LOCAL_WON);
		REQUIRE(res.distributed_launched);
		REQUIRE(!res.local_cancelled);
		REQUIRE(res.distributed_cancelled);
		REQUIRE(res.winner_payload == "local_race_winner");
	}

	SECTION("external cancellation before either branch wins") {
		{
			auto latch = make_shared_ptr<QueryCompletionLatch>();
			std::mutex mu;
			std::condition_variable cv;
			bool local_started = false;
			bool local_cancelled = false;

			std::thread canceller([&]() {
				{
					std::unique_lock<std::mutex> lk(mu);
					cv.wait(lk, [&]() { return local_started; });
				}
				latch->TryCancel();
			});

			auto res = SpeculativeRaceCoordinator::RunRace(
			    60000,
			    [&]() {
				    {
					    std::lock_guard<std::mutex> lk(mu);
					    local_started = true;
				    }
				    cv.notify_all();
				    std::unique_lock<std::mutex> lk(mu);
				    cv.wait(lk, [&]() { return local_cancelled; });
				    return RaceBranchOutcome {false, "", "cancelled"};
			    },
			    []() { return RaceBranchOutcome {true, "unreachable", ""}; },
			    [&]() {
				    {
					    std::lock_guard<std::mutex> lk(mu);
					    local_cancelled = true;
				    }
				    cv.notify_all();
			    },
			    nullptr, latch);
			canceller.join();

			REQUIRE(res.winner == CompletionState::CANCELLED);
			REQUIRE(res.local_cancelled);
			REQUIRE(!res.distributed_launched);
		}
	}

	SECTION("both branches fail during race") {
		{
			std::function<void()> fire_delay;
			std::mutex mu;
			std::condition_variable cv;
			bool dist_started = false;

			auto res = SpeculativeRaceCoordinator::RunRace(
			    60000,
			    [&]() {
				    fire_delay();
				    std::unique_lock<std::mutex> lk(mu);
				    cv.wait(lk, [&]() { return dist_started; });
				    return RaceBranchOutcome {false, "", "local boom"};
			    },
			    [&]() {
				    {
					    std::lock_guard<std::mutex> lk(mu);
					    dist_started = true;
				    }
				    cv.notify_all();
				    return RaceBranchOutcome {false, "", "dist boom"};
			    },
			    nullptr, nullptr, nullptr, [&](std::function<void()> trigger) { fire_delay = std::move(trigger); });

			REQUIRE(res.winner == CompletionState::PENDING);
			REQUIRE(res.distributed_launched);
			REQUIRE(res.error_message == "local boom");
		}
	}

	SECTION("real Executor::TryWinStopBeforeSchedule + ClientContext::Interrupt integration") {
		{
			DuckDB db(nullptr);
			Connection con(db);
			con.BeginTransaction();

			Parser parser(*con.context);
			parser.ParseQuery("SELECT sum(i) FROM range(100) r(i)");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));

			auto prepared = make_uniq<PreparedStatementData>(StatementType::SELECT_STATEMENT);
			prepared->properties = planner.properties;
			prepared->names = planner.names;
			prepared->types = planner.types;
			prepared->physical_plan = PhysicalPlanGenerator(*con.context).Plan(std::move(logical));
			auto collector = PhysicalResultCollector::GetResultCollector(*con.context, *prepared);
			auto &sink = collector->Cast<PhysicalResultSink>();
			ResultFormatContext fmt_ctx {prepared->types, prepared->names, con.context->GetClientProperties(),
			                             sink.ordering};
			auto buffer = make_shared_ptr<SimpleBufferedData>(*con.context, ResultLifetime::RETAINED,
			                                                  std::move(fmt_ctx), nullptr);
			sink.SetResultBuffer(buffer);

			Executor local_executor(*con.context);
			local_executor.SetResultBuffer(buffer);
			auto gate_barrier = make_shared_ptr<CheckpointBarrierState>();
			con.context->registered_state->Insert("race_gate_barrier", gate_barrier);

			std::function<void()> fire_delay;
			atomic<bool> won_stop_before_schedule {false};

			auto race_res = SpeculativeRaceCoordinator::RunRace(
			    60000,
			    [&]() {
				    fire_delay();
				    try {
					    local_executor.Initialize(*collector);
					    return RaceBranchOutcome {true, "local", ""};
				    } catch (const InterruptException &) {
					    return RaceBranchOutcome {false, "", "local stopped before schedule"};
				    }
			    },
			    [&]() {
				    gate_barrier->WaitUntilEntered();
				    return RaceBranchOutcome {true, "distributed_fast", ""};
			    },
			    [&]() {
				    won_stop_before_schedule.store(local_executor.TryWinStopBeforeSchedule(),
				                                   std::memory_order_release);
				    con.context->Interrupt();
				    gate_barrier->Release();
			    },
			    nullptr, nullptr, [&](std::function<void()> trigger) { fire_delay = std::move(trigger); });

			con.context->registered_state->Remove("race_gate_barrier");
			con.context->ClearInterrupt();
			con.Commit();

			REQUIRE(race_res.winner == CompletionState::DISTRIBUTED_WON);
			REQUIRE(race_res.local_cancelled);
			REQUIRE(won_stop_before_schedule.load());
			REQUIRE(local_executor.GetScheduleGateState() == ExecutorScheduleGateState::STOP_WON);
			REQUIRE(gate_barrier->schedule_committed.load() == 0);
			REQUIRE(gate_barrier->tasks_started.load() == 0);
		}
	}
}

//===--------------------------------------------------------------------===//
// 7. StatementRetryController Tests (DSK-FAIL-013)
//===--------------------------------------------------------------------===//

TEST_CASE("StatementRetryController enforces pre-first-row read-only retry and fail-fast boundaries (DSK-FAIL-013)",
          "[duckskein][runtime][retry]") {
	const string pinned_token = "read_view_snap_v100_immutable";
	const vector<string> workers = {"w1:9001", "w2:9002", "w3:9003"};

	SECTION("validation and immediate success") {
		REQUIRE_THROWS_WITH(StatementRetryController::ExecuteWithRetry(true, 1, pinned_token, workers, nullptr),
		                    Catch::Contains("NULL_ATTEMPT_CALLBACK"));
		REQUIRE_THROWS_WITH(
		    StatementRetryController::ExecuteWithRetry(true, 1, pinned_token, {},
		                                               [](uint32_t, const string &, const vector<string> &) {
			                                               return StatementAttemptResult {true, false, false, "", ""};
		                                               }),
		    Catch::Contains("DuckSkein NO_AVAILABLE_WORKERS:"));

		const auto ok = StatementRetryController::ExecuteWithRetry(
		    true, 1, pinned_token, workers, [&](uint32_t attempt, const string &token, const vector<string> &cands) {
			    REQUIRE(attempt == 0);
			    REQUIRE(token == pinned_token);
			    REQUIRE(cands == workers);
			    return StatementAttemptResult {true, true, false, "", ""};
		    });
		REQUIRE(ok.succeeded);
		REQUIRE(ok.attempts_made == 1);
		REQUIRE(ok.retries_performed == 0);
		REQUIRE(ok.excluded_workers.empty());
	}

	SECTION("pre-first-row read-only retry preserves pinned ReadViewToken and excludes failed worker") {
		vector<string> seen_tokens;
		vector<vector<string>> seen_candidates;
		const auto outcome = StatementRetryController::ExecuteWithRetry(
		    true, 1, pinned_token, workers, [&](uint32_t attempt, const string &token, const vector<string> &cands) {
			    seen_tokens.push_back(token);
			    seen_candidates.push_back(cands);
			    if (attempt == 0) {
				    return StatementAttemptResult {false, false, true, "w1:9001", "WORKER_LOST on w1"};
			    }
			    return StatementAttemptResult {true, true, false, "", ""};
		    });

		REQUIRE(outcome.succeeded);
		REQUIRE(outcome.attempts_made == 2);
		REQUIRE(outcome.retries_performed == 1);
		REQUIRE(outcome.excluded_workers == vector<string> {"w1:9001"});
		REQUIRE(seen_tokens == vector<string> {pinned_token, pinned_token});
		REQUIRE(seen_candidates[0] == vector<string> {"w1:9001", "w2:9002", "w3:9003"});
		REQUIRE(seen_candidates[1] == vector<string> {"w2:9002", "w3:9003"});
	}

	SECTION("retry budget exhaustion and worker exhaustion") {
		// Control: max_retries = 0 fails immediately.
		const auto zero_retry = StatementRetryController::ExecuteWithRetry(
		    true, 0, pinned_token, workers, [](uint32_t, const string &, const vector<string> &) {
			    return StatementAttemptResult {false, false, true, "w1:9001", "WORKER_LOST"};
		    });
		REQUIRE(!zero_retry.succeeded);
		REQUIRE(zero_retry.attempts_made == 1);
		REQUIRE(zero_retry.retries_performed == 0);

		// Exhausts max_retries = 2 with 4 workers.
		const vector<string> four_workers = {"w1", "w2", "w3", "w4"};
		const auto exhausted_budget = StatementRetryController::ExecuteWithRetry(
		    true, 2, pinned_token, four_workers, [](uint32_t attempt, const string &, const vector<string> &cands) {
			    return StatementAttemptResult {false, false, true, cands.front(),
			                                   "worker failed attempt " + std::to_string(attempt)};
		    });
		REQUIRE(!exhausted_budget.succeeded);
		REQUIRE(exhausted_budget.attempts_made == 3);
		REQUIRE(exhausted_budget.retries_performed == 2);
		REQUIRE(exhausted_budget.excluded_workers == vector<string> {"w1", "w2"});
		REQUIRE(exhausted_budget.final_error == "worker failed attempt 2");

		// Exhausts all workers -> throws NO_AVAILABLE_WORKERS.
		const vector<string> two_workers = {"w1", "w2"};
		REQUIRE_THROWS_WITH(
		    StatementRetryController::ExecuteWithRetry(true, 3, pinned_token, two_workers,
		                                               [](uint32_t, const string &, const vector<string> &cands) {
			                                               return StatementAttemptResult {
			                                                   false, false, true, cands.front(), "worker crashed"};
		                                               }),
		    Catch::Contains("DuckSkein NO_AVAILABLE_WORKERS:") && Catch::Contains("RETRY_WORKERS_EXHAUSTED"));
	}

	SECTION("fail-fast (0 retries) on post-first-row, write/DML/DDL, and non-retryable errors") {
		// Post-first-row failure -> 0 retries.
		const auto post_row = StatementRetryController::ExecuteWithRetry(
		    true, 2, pinned_token, workers, [](uint32_t, const string &, const vector<string> &) {
			    return StatementAttemptResult {false, true, true, "w1:9001", "mid-stream WORKER_LOST"};
		    });
		REQUIRE(!post_row.succeeded);
		REQUIRE(post_row.attempts_made == 1);
		REQUIRE(post_row.retries_performed == 0);

		// Write / DML / DDL statement -> 0 retries even before first row.
		const auto write_stmt = StatementRetryController::ExecuteWithRetry(
		    false, 2, pinned_token, workers, [](uint32_t, const string &, const vector<string> &) {
			    return StatementAttemptResult {false, false, true, "w1:9001", "write worker lost"};
		    });
		REQUIRE(!write_stmt.succeeded);
		REQUIRE(write_stmt.attempts_made == 1);
		REQUIRE(write_stmt.retries_performed == 0);

		// Non-retryable SQL/data error -> 0 retries.
		const auto user_err = StatementRetryController::ExecuteWithRetry(
		    true, 2, pinned_token, workers, [](uint32_t, const string &, const vector<string> &) {
			    return StatementAttemptResult {false, false, false, "w1:9001", "Conversion Error: invalid int"};
		    });
		REQUIRE(!user_err.succeeded);
		REQUIRE(user_err.attempts_made == 1);
		REQUIRE(user_err.retries_performed == 0);
	}
}

//===--------------------------------------------------------------------===//
// 8. Owner-Loss Watchdog Policy Tests (DSK-FAIL-006, DSK-FAIL-007)
//===--------------------------------------------------------------------===//

TEST_CASE("CheckOwnerLoss and TriggerOwnerLossIfExpired enforce heartbeat timeout boundaries "
          "(DSK-FAIL-006, DSK-FAIL-007)",
          "[duckskein][runtime][watchdog]") {
	REQUIRE_THROWS_WITH(CheckOwnerLoss(1000, 2000, 0), Catch::Contains("INVALID_OWNER_LOSS_TIMEOUT"));

	// Clock skew / non-advancing clock never falsely triggers owner loss.
	REQUIRE(!CheckOwnerLoss(5000, 4000, 10000));
	REQUIRE(!CheckOwnerLoss(5000, 5000, 10000));

	// DSK-FAIL-007: 9s drop continues, exact 10s boundary does not exceed (>), > 10s triggers OWNER_UNREACHABLE.
	REQUIRE(!CheckOwnerLoss(1000, 10000, 10000));
	REQUIRE(!CheckOwnerLoss(1000, 11000, 10000));
	REQUIRE(CheckOwnerLoss(1000, 11001, 10000));
	REQUIRE(CheckOwnerLoss(1000, 12000, 10000));

	// Watchdog integration with QueryRegistry triggers OWNER_UNREACHABLE cancellation.
	QueryRegistry registry;
	atomic<uint64_t> cancel_count {0};
	QueryRuntimeRecord rec;
	rec.query_id = "q_worker_live";
	rec.role = "WORKER";
	rec.state = "RUNNING";
	rec.started_at_ms = 1000;
	rec.cancel_callback = [&]() {
		cancel_count++;
	};
	registry.RegisterQuery(std::move(rec));

	REQUIRE(!TriggerOwnerLossIfExpired(registry, "q_worker_live", 1000, 10000, 10000));
	REQUIRE(cancel_count.load() == 0);

	REQUIRE(TriggerOwnerLossIfExpired(registry, "q_worker_live", 1000, 12000, 10000));
	REQUIRE(cancel_count.load() == 1);

	const auto active = registry.SnapshotActiveQueries();
	REQUIRE(active.size() == 1);
	REQUIRE(active[0].state == "CANCELLING");
	REQUIRE(StringUtil::Contains(active[0].primary_error, "DuckSkein OWNER_UNREACHABLE:"));
}

//===--------------------------------------------------------------------===//
// 9. Deep-Review Hardening Tests (M2-1..M2-15, SharedSpoolSegmentReader, M5-7)
//===--------------------------------------------------------------------===//

TEST_CASE("M2-1: DataChunkWireCodec::DecodeFrame supports DataChunk reuse and strong exception safety",
          "[duckskein][exchange][hardening]") {
	AccountingAllocator alloc;

	auto chunk_two_col = MakeSimpleChunk(10, 6);
	auto chunk_one_col = make_uniq<DataChunk>();
	chunk_one_col->Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 4);
	for (idx_t r = 0; r < 4; r++) {
		FlatVector::GetDataMutable<int32_t>(chunk_one_col->data[0])[r] = static_cast<int32_t>(r * 100);
	}
	chunk_one_col->SetChildCardinality(4);

	const auto frame0 = DataChunkWireCodec::EncodeChunk(*chunk_two_col, 1, 0, 0, optional_idx(0), false);
	const auto frame1 = DataChunkWireCodec::EncodeChunk(*chunk_one_col, 1, 0, 1, optional_idx(1), true);
	const auto frame2 = DataChunkWireCodec::EncodeChunk(*chunk_two_col, 1, 0, 2, optional_idx(2), true);
	const auto eos_frame = DataChunkWireCodec::EncodeEos(1, 0, 3);

	{
		// Sequential DecodeFrame calls reusing the exact same DataChunk across varying schemas without column doubling.
		DataChunk reused;
		DataChunkFrameHeader hdr;
		REQUIRE(DataChunkWireCodec::DecodeFrame(frame0, alloc.Get(), reused, hdr));
		RequireChunksEqual(*chunk_two_col, reused);

		REQUIRE(DataChunkWireCodec::DecodeFrame(frame1, alloc.Get(), reused, hdr));
		REQUIRE(reused.ColumnCount() == 1);
		RequireChunksEqual(*chunk_one_col, reused);

		REQUIRE(DataChunkWireCodec::DecodeFrame(frame2, alloc.Get(), reused, hdr));
		REQUIRE(reused.ColumnCount() == 2);
		RequireChunksEqual(*chunk_two_col, reused);

		// Strong exception guarantee on TRAILING_PAYLOAD_BYTES: `reused` and `hdr` remain untouched.
		auto trailing_frame = frame1;
		trailing_frame.push_back(data_t(0xDE));
		trailing_frame.push_back(data_t(0xAD));
		const uint32_t new_payload = static_cast<uint32_t>(trailing_frame.size() - DATA_CHUNK_FRAME_HEADER_BYTES);
		WriteLeU32Test(trailing_frame.data() + 32, new_payload);
		WriteLeU32Test(
		    trailing_frame.data() + 36,
		    DataChunkWireCodec::ComputeCrc32(trailing_frame.data() + DATA_CHUNK_FRAME_HEADER_BYTES, new_payload));
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(trailing_frame, alloc.Get(), reused, hdr),
		                    Catch::Contains("TRAILING_PAYLOAD_BYTES"));
		REQUIRE(hdr.sequence_no == 2);
		RequireChunksEqual(*chunk_two_col, reused);

		// Strong exception guarantee on nullptr pointer input.
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(nullptr, 64, alloc.Get(), reused, hdr),
		                    Catch::Contains("TRUNCATED_FRAME_HEADER"));
		RequireChunksEqual(*chunk_two_col, reused);

		// Sequential ExchangeChannel::PopChunk calls reusing the same DataChunk, ending cleanly on EOS.
		ExchangeChannel ch(64ULL * 1024ULL);
		REQUIRE(ch.PushFrame(frame0, InterruptState()) == PushStatus::ACCEPTED);
		REQUIRE(ch.PushFrame(frame1, InterruptState()) == PushStatus::ACCEPTED);
		REQUIRE(ch.PushFrame(eos_frame, InterruptState()) == PushStatus::ACCEPTED);

		REQUIRE(ch.PopChunk(alloc.Get(), reused, hdr, InterruptState()) == PopStatus::CHUNK);
		RequireChunksEqual(*chunk_two_col, reused);
		REQUIRE(ch.PopChunk(alloc.Get(), reused, hdr, InterruptState()) == PopStatus::CHUNK);
		RequireChunksEqual(*chunk_one_col, reused);
		REQUIRE(ch.PopChunk(alloc.Get(), reused, hdr, InterruptState()) == PopStatus::FINISHED);
		REQUIRE(hdr.IsEndOfStream());
		// EOS leaves `reused` untouched.
		RequireChunksEqual(*chunk_one_col, reused);
	}
	REQUIRE(alloc.LiveBytes() == 0);
	REQUIRE(alloc.LiveAllocations() == 0);
}

TEST_CASE("M2-2, M2-3, M2-4, M2-5: SharedSpoolExchange hardening, atomic publication, and SharedSpoolSegmentReader",
          "[duckskein][exchange][spool][hardening]") {
	TempSpoolDir tmp;

	SECTION("M2-2: ValidateQueryId rejects control chars, NUL, dots, slashes, backslashes, and colons") {
		const vector<string> bad_ids = {
		    "",        ".",       "..",      "foo..bar", string("q\0id", 4), "q\nid",
		    "q\x1fid", "q\x7fid", "dir/sub", "dir\\sub", "C:drive",
		};
		for (const auto &bad_id : bad_ids) {
			REQUIRE_THROWS_WITH(SharedSpoolExchange::ValidateQueryId(bad_id),
			                    Catch::Contains("DuckSkein EXCHANGE_FAILED:") &&
			                        Catch::Contains("INVALID_SPOOL_QUERY_ID"));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::BuildQueryDirectoryPath(tmp.path, bad_id),
			                    Catch::Contains("INVALID_SPOOL_QUERY_ID"));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::BuildSegmentPath(tmp.path, bad_id, 1, 0),
			                    Catch::Contains("INVALID_SPOOL_QUERY_ID"));
			REQUIRE_THROWS_WITH(SharedSpoolExchange::CleanupQuerySpool(tmp.fs, tmp.path, bad_id),
			                    Catch::Contains("INVALID_SPOOL_QUERY_ID"));
		}
		REQUIRE_NOTHROW(SharedSpoolExchange::ValidateQueryId("query_valid-123.v1"));
	}

	SECTION("M2-3 & M2-4: atomic staging, concurrent writers, failure rollback, remote path, and noexcept destructor") {
		auto c0 = MakeSimpleChunk(0, 8);
		auto c1 = MakeSimpleChunk(100, 10);
		auto c2 = MakeSimpleChunk(200, 12);

		// Seal initial segment S with c0.
		auto w0 = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_atomic", 3, 1, false);
		const string seg_path = w0->SegmentPath();
		w0->AppendChunk(*c0);
		const auto seal0 = w0->SealSegment();
		REQUIRE(tmp.fs.FileExists(seg_path));

		// Concurrent writers targeting the same segment write to distinct staging files without clobbering live S.
		auto w_a = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_atomic", 3, 1, false);
		auto w_b = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_atomic", 3, 1, false);
		REQUIRE(w_a->StagingPath() != w_b->StagingPath());
		w_a->AppendChunk(*c1);
		w_b->AppendChunk(*c2);

		// Live sealed segment S still returns c0 untouched while w_a and w_b are in flight.
		AccountingAllocator alloc;
		{
			auto live = SharedSpoolExchange::ReadSegment(tmp.fs, seg_path, alloc.Get(), 3, 1, seal0.segment_digest_hex);
			REQUIRE(live.size() == 1);
			RequireChunksEqual(*c0, *live[0]);
		}
		REQUIRE(alloc.LiveBytes() == 0);

		// Destroying unsealed w_b removes its staging file and leaves w_a and live S intact.
		const string wb_staging = w_b->StagingPath();
		w_b.reset();
		REQUIRE(!tmp.fs.FileExists(wb_staging));

		// Sealing w_a atomically replaces S with c1 and removes w_a's staging file.
		const string wa_staging = w_a->StagingPath();
		const auto seal_a = w_a->SealSegment();
		REQUIRE(!tmp.fs.FileExists(wa_staging));
		{
			auto replaced =
			    SharedSpoolExchange::ReadSegment(tmp.fs, seg_path, alloc.Get(), 3, 1, seal_a.segment_digest_hex);
			REQUIRE(replaced.size() == 1);
			RequireChunksEqual(*c1, *replaced[0]);
		}
		REQUIRE(alloc.LiveBytes() == 0);

		// Fault injection: FileSync failure closes handle once, removes staging file, and leaves SEGMENT_NOT_OPEN.
		{
			FaultySpoolFileSystem faulty_fs;
			faulty_fs.fail_sync = true;
			auto fw = SharedSpoolExchange::CreateWriter(faulty_fs, tmp.path, "q_fail_sync", 2, 0, false);
			const string staging = fw->StagingPath();
			fw->AppendChunk(*c0);
			REQUIRE_THROWS_WITH(fw->SealSegment(), Catch::Contains("Injected FileSync failure"));
			REQUIRE(faulty_fs.abort_calls.load() == 1);
			REQUIRE(!tmp.fs.FileExists(staging));
			REQUIRE(!tmp.fs.FileExists(fw->SegmentPath()));
			REQUIRE_THROWS_WITH(fw->AppendChunk(*c0), Catch::Contains("SEGMENT_NOT_OPEN"));
			REQUIRE_THROWS_WITH(fw->SealSegment(), Catch::Contains("SEGMENT_NOT_OPEN"));
			// Destructor does not double-abort or throw.
			fw.reset();
			REQUIRE(faulty_fs.abort_calls.load() == 1);
		}

		// Fault injection: MoveFile failure cleans up staging file and never publishes target.
		{
			FaultySpoolFileSystem faulty_fs;
			faulty_fs.fail_move = true;
			auto fw = SharedSpoolExchange::CreateWriter(faulty_fs, tmp.path, "q_fail_move", 2, 1, false);
			const string staging = fw->StagingPath();
			fw->AppendChunk(*c0);
			REQUIRE_THROWS_WITH(fw->SealSegment(), Catch::Contains("Injected MoveFile failure"));
			REQUIRE(faulty_fs.move_calls.load() == 1);
			REQUIRE(!tmp.fs.FileExists(staging));
			REQUIRE(!tmp.fs.FileExists(fw->SegmentPath()));
		}

		// Fault injection: throwing AbortFileWrite and TryRemoveFile in ~SharedSpoolSegmentWriter never terminate.
		{
			FaultySpoolFileSystem faulty_fs;
			faulty_fs.fail_abort = true;
			faulty_fs.fail_try_remove = true;
			string leaked_staging;
			{
				auto fw = SharedSpoolExchange::CreateWriter(faulty_fs, tmp.path, "q_fail_dtor", 2, 2, false);
				leaked_staging = fw->StagingPath();
				fw->AppendChunk(*c0);
			}
			REQUIRE(faulty_fs.abort_calls.load() == 1);
			tmp.fs.TryRemoveFile(leaked_staging);
		}

		// Remote URI path (IsRemoteFile == true) writes directly without local MoveFile staging.
		{
			FaultySpoolFileSystem remote_fs;
			remote_fs.remote_prefix = "s3://mock_spool/";
			remote_fs.local_root = tmp.path + "/remote_backing";
			auto rw = SharedSpoolExchange::CreateWriter(remote_fs, "s3://mock_spool", "q_remote", 4, 0, false);
			REQUIRE(rw->StagingPath().empty());
			rw->AppendChunk(*c0);
			const auto rseal = rw->SealSegment();
			REQUIRE(remote_fs.move_calls.load() == 0);
			auto rchunks = SharedSpoolExchange::ReadSegment(remote_fs, rseal.segment_path, alloc.Get(), 4, 0,
			                                                rseal.segment_digest_hex);
			REQUIRE(rchunks.size() == 1);
			RequireChunksEqual(*c0, *rchunks[0]);
		}
	}

	SECTION("M2-5 & SharedSpoolSegmentReader: streaming decode, max_frame_bytes guard, allocator tracking, and header "
	        "staging") {
		auto small_c = MakeSimpleChunk(1, 4);
		auto large_c = MakeSimpleChunk(100, 32);
		auto w = SharedSpoolExchange::CreateWriter(tmp.fs, tmp.path, "q_stream", 9, 4, false);
		w->AppendChunk(*small_c, optional_idx(10));
		w->AppendChunk(*large_c, optional_idx(20));
		const auto seal = w->SealSegment();

		// Streaming SharedSpoolSegmentReader reuses one DataChunk and releases scratch buffer at verified EOF.
		AccountingAllocator alloc;
		{
			SharedSpoolSegmentReader reader(tmp.fs, seal.segment_path, 9, 4, seal.segment_digest_hex);
			REQUIRE(reader.DeclaredFrames() == 2);
			REQUIRE(reader.DeclaredBodyBytes() == seal.body_bytes);
			REQUIRE(reader.TrailerDigestHex() == seal.segment_digest_hex);

			DataChunk chunk;
			DataChunkFrameHeader hdr;
			REQUIRE(reader.NextChunk(alloc.Get(), chunk, &hdr));
			REQUIRE(hdr.sequence_no == 0);
			REQUIRE(hdr.batch_index == 10);
			RequireChunksEqual(*small_c, chunk);

			// Second chunk is larger, exercising scratch_buffer growth and chunk reuse.
			REQUIRE(reader.NextChunk(alloc.Get(), chunk, &hdr));
			REQUIRE(hdr.sequence_no == 1);
			REQUIRE(hdr.batch_index == 20);
			RequireChunksEqual(*large_c, chunk);

			// Verified EOF returns false, releases scratch buffer, and is idempotent on repeat calls.
			REQUIRE(!reader.NextChunk(alloc.Get(), chunk, &hdr));
			REQUIRE(!reader.NextChunk(alloc.Get(), chunk, &hdr));
			chunk.Destroy();
			REQUIRE(alloc.LiveBytes() == 0);
			REQUIRE(alloc.LiveAllocations() == 0);
		}

		// max_frame_bytes rejects oversized frames BEFORE allocating any buffer from `allocator`.
		{
			AccountingAllocator strict_alloc;
			REQUIRE_THROWS_WITH(
			    SharedSpoolExchange::ReadSegment(tmp.fs, seal.segment_path, strict_alloc.Get(), 9, 4, "", nullptr, 64),
			    Catch::Contains("DuckSkein EXCHANGE_FAILED:") && Catch::Contains("SPOOL_FRAME_TOO_LARGE"));
			REQUIRE(strict_alloc.LiveBytes() == 0);
			REQUIRE(strict_alloc.LiveAllocations() == 0);
		}

		// Zero frame_len is rejected with SPOOL_FRAME_TOO_LARGE before allocation, and subsequent NextChunk throws
		// SPOOL_READER_CLOSED.
		{
			auto fh = tmp.fs.OpenFile(seal.segment_path, FileFlags::FILE_FLAGS_READ);
			const auto sz = static_cast<idx_t>(tmp.fs.GetFileSize(*fh));
			vector<data_t> bad(sz);
			fh->Read(bad.data(), sz);
			fh->Close();

			WriteLeU32Test(bad.data(), 0);
			const string zero_len_path = tmp.path + "/zero_frame_len.dskseg";
			auto out_fh =
			    tmp.fs.OpenFile(zero_len_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			out_fh->Write(bad.data(), bad.size());
			out_fh->Close();

			AccountingAllocator zero_alloc;
			SharedSpoolSegmentReader reader(tmp.fs, zero_len_path, 9, 4);
			DataChunk out;
			REQUIRE_THROWS_WITH(reader.NextChunk(zero_alloc.Get(), out), Catch::Contains("SPOOL_FRAME_TOO_LARGE"));
			REQUIRE(zero_alloc.LiveBytes() == 0);
			REQUIRE_THROWS_WITH(reader.NextChunk(zero_alloc.Get(), out), Catch::Contains("SPOOL_READER_CLOSED"));
		}

		// ReadSegment stages headers locally: tampered frame count does NOT pollute caller's `*out_headers`.
		{
			auto fh = tmp.fs.OpenFile(seal.segment_path, FileFlags::FILE_FLAGS_READ);
			const auto sz = static_cast<idx_t>(tmp.fs.GetFileSize(*fh));
			vector<data_t> bad(sz);
			fh->Read(bad.data(), sz);
			fh->Close();

			const idx_t trailer_pos = sz - SharedSpoolExchange::SPOOL_TRAILER_BYTES;
			WriteLeU64Test(bad.data() + trailer_pos + 8, 99);
			const string bad_cnt_path = tmp.path + "/staged_hdr_bad_count.dskseg";
			auto out_fh =
			    tmp.fs.OpenFile(bad_cnt_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			out_fh->Write(bad.data(), bad.size());
			out_fh->Close();

			vector<DataChunkFrameHeader> headers;
			DataChunkFrameHeader sentinel_hdr;
			sentinel_hdr.sequence_no = 777;
			headers.push_back(sentinel_hdr);

			REQUIRE_THROWS_WITH(SharedSpoolExchange::ReadSegment(tmp.fs, bad_cnt_path, alloc.Get(), 9, 4, "", &headers),
			                    Catch::Contains("SPOOL_FRAME_COUNT_MISMATCH"));
			REQUIRE(headers.size() == 1);
			REQUIRE(headers[0].sequence_no == 777);
			REQUIRE(alloc.LiveBytes() == 0);
		}
	}
}

TEST_CASE("M2-6 & M5-7: ExchangeChannel rejects empty frames, wakes producers on FinishProducer, and reserves outside "
          "mutex",
          "[duckskein][exchange][hardening]") {
	DuckDB db(nullptr);
	auto &bm = BufferManager::GetBufferManager(*db.instance);
	const idx_t baseline_used = bm.GetUsedMemory();

	auto chunk = MakeSimpleChunk(1, 8);
	const auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 1, 0, 0, optional_idx(), false);

	// M2-6(b): 0-byte frame rejected immediately with EMPTY_EXCHANGE_FRAME.
	ExchangeChannel ch(frame.size(), &bm);
	REQUIRE(!ch.IsProducerFinished());
	REQUIRE_THROWS_WITH(ch.PushFrame({}, InterruptState()),
	                    Catch::Contains("DuckSkein EXCHANGE_FAILED:") && Catch::Contains("EMPTY_EXCHANGE_FRAME"));
	REQUIRE(ch.InFlightBytes() == 0);

	// Credit-blocked producer is woken immediately by FinishProducer() (M5-7).
	REQUIRE(ch.PushFrame(frame, InterruptState()) == PushStatus::ACCEPTED);
	auto prod_task = make_shared_ptr<CountingRescheduleTask>();
	InterruptState prod_int {weak_ptr<Task>(prod_task)};
	REQUIRE(ch.PushFrame(frame, prod_int) == PushStatus::BLOCKED);
	REQUIRE(prod_task->reschedule_calls.load() == 0);

	ch.FinishProducer();
	REQUIRE(ch.IsProducerFinished());
	REQUIRE(prod_task->reschedule_calls.load() == 1);
	REQUIRE(ch.PushFrame(frame, InterruptState()) == PushStatus::CLOSED);

	// Drain remaining frame and verify zero leaked BufferManager memory.
	DataChunk out;
	DataChunkFrameHeader hdr;
	REQUIRE(ch.PopChunk(Allocator::DefaultAllocator(), out, hdr, InterruptState()) == PopStatus::CHUNK);
	REQUIRE(ch.PopChunk(Allocator::DefaultAllocator(), out, hdr, InterruptState()) == PopStatus::FINISHED);
	REQUIRE(ch.InFlightBytes() == 0);
	REQUIRE(bm.GetUsedMemory() == baseline_used);

	// BufferManager precheck paths (CREDIT_VIOLATION, FAILED, CLOSED) never leak reservations.
	{
		ExchangeChannel small_ch(16, &bm);
		REQUIRE_THROWS_WITH(small_ch.PushFrame(frame, InterruptState()), Catch::Contains("CREDIT_VIOLATION"));
		small_ch.Fail("forced fail");
		REQUIRE(small_ch.PushFrame(frame, InterruptState()) == PushStatus::FAILED);
		REQUIRE(bm.GetUsedMemory() == baseline_used);
	}

	// Concurrent producers contending on tight 1-frame credit with BufferManager attached release rolled-back
	// reservations cleanly outside mutex.
	{
		ExchangeChannel tight_ch(frame.size(), &bm);
		constexpr idx_t PER_PRODUCER = 8;
		auto run_producer = [&]() {
			for (idx_t i = 0; i < PER_PRODUCER; i++) {
				while (true) {
					auto sig = make_shared_ptr<InterruptDoneSignalState>();
					InterruptState prod_state(sig);
					const auto st = tight_ch.PushFrame(frame, prod_state);
					if (st == PushStatus::ACCEPTED) {
						break;
					}
					REQUIRE(st == PushStatus::BLOCKED);
					sig->Await();
				}
			}
		};
		std::thread p1(run_producer);
		std::thread p2(run_producer);

		idx_t popped = 0;
		DataChunk pop_chunk;
		DataChunkFrameHeader pop_hdr;
		while (popped < PER_PRODUCER * 2) {
			auto sig = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState cons_state(sig);
			const auto st = tight_ch.PopChunk(Allocator::DefaultAllocator(), pop_chunk, pop_hdr, cons_state);
			if (st == PopStatus::CHUNK) {
				popped++;
			} else {
				REQUIRE(st == PopStatus::BLOCKED);
				sig->Await();
			}
		}
		p1.join();
		p2.join();
		tight_ch.Close();
		REQUIRE(popped == PER_PRODUCER * 2);
		REQUIRE(tight_ch.InFlightBytes() == 0);
		REQUIRE(bm.GetUsedMemory() == baseline_used);
	}
}

TEST_CASE("M2-7, M2-8, M2-9, M2-11, M2-15: WorkerQueryDriverPool admission retry, bounded cache, metadata digest, "
          "key collision resistance, and trailing plan bytes",
          "[duckskein][runtime][worker_pool][hardening]") {
	DuckDB db(nullptr);
	Connection plan_con(db);
	Connection wcon1(db);
	Connection wcon2(db);
	Connection wcon3(db);

	auto plan_a = EncodeSqlPlan(plan_con, "SELECT i FROM range(4) r(i)", "plan_a");
	auto plan_b = EncodeSqlPlan(plan_con, "SELECT i * 10 AS v FROM range(4) r(i)", "plan_b");
	const string digest_a =
	    WorkerQueryDriverPool::ComputePipelineGraphDigest(*plan_con.context, plan_a.bytes, plan_a.metadata, true);
	const string digest_b =
	    WorkerQueryDriverPool::ComputePipelineGraphDigest(*plan_con.context, plan_b.bytes, plan_b.metadata, true);

	SECTION("M2-15: trailing plan bytes rejected, MakeExecutionKey collision-free, and metadata included in digest") {
		auto trailing_plan = plan_a.bytes;
		trailing_plan.push_back(data_t(0xAA));
		REQUIRE_THROWS_WITH(
		    WorkerQueryDriverPool::ComputePipelineGraphDigest(*plan_con.context, trailing_plan, plan_a.metadata, true),
		    Catch::Contains("STRICT_DESERIALIZATION_REJECTED") && Catch::Contains("TRAILING_PLAN_BYTES"));

		WorkerQueryDriverPool pool(4);
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_trail", "s1", trailing_plan, plan_a.metadata, digest_a, true),
		    Catch::Contains("STRICT_DESERIALIZATION_REJECTED") && Catch::Contains("TRAILING_PLAN_BYTES"));

		// Length-prefixed execution keys prevent separator collisions on '\x1f' and ':'.
		const string key_ab = string("a") + '\x1f' + "b";
		const string key_bc = string("b") + '\x1f' + "c";
		const auto r1 =
		    pool.ExecuteWorkerPlan(*wcon1.context, key_ab, "c", plan_a.bytes, plan_a.metadata, digest_a, true);
		const auto r2 =
		    pool.ExecuteWorkerPlan(*wcon1.context, "a", key_bc, plan_b.bytes, plan_b.metadata, digest_b, true);
		const auto r3 =
		    pool.ExecuteWorkerPlan(*wcon1.context, "a:b", "c", plan_a.bytes, plan_a.metadata, digest_a, true);
		const auto r4 =
		    pool.ExecuteWorkerPlan(*wcon1.context, "a", "b:c", plan_b.bytes, plan_b.metadata, digest_b, true);
		REQUIRE(r1.succeeded);
		REQUIRE(r2.succeeded);
		REQUIRE(r3.succeeded);
		REQUIRE(r4.succeeded);
		REQUIRE(!r2.deduplicated_replay);
		REQUIRE(!r4.deduplicated_replay);

		// Mutating PhysicalPlanStartMetadata fields changes request_digest and triggers START_IDEMPOTENCY_CONFLICT.
		auto rich_meta = plan_a.metadata;
		rich_meta.properties.read_databases[Identifier("memory")] = {42, optional_idx(7)};
		rich_meta.properties.read_databases[Identifier("temp")] = {43, optional_idx()};
		DatabaseModificationType all_mods(
		    DatabaseModificationType::INSERT_DATA | DatabaseModificationType::DELETE_DATA |
		    DatabaseModificationType::UPDATE_DATA | DatabaseModificationType::ALTER_TABLE |
		    DatabaseModificationType::CREATE_CATALOG_ENTRY | DatabaseModificationType::DROP_CATALOG_ENTRY |
		    DatabaseModificationType::SEQUENCE | DatabaseModificationType::CREATE_INDEX);
		rich_meta.properties.modified_databases[Identifier("memory")] = {{99, optional_idx(3)}, all_mods};
		const auto base_res =
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, rich_meta, digest_a, true);
		REQUIRE(base_res.succeeded);

		auto diff_collector = rich_meta;
		diff_collector.collector_mode = PhysicalPlanCollectorMode::DEFAULT_BATCH_ORDERED;
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, diff_collector, digest_a, true),
		    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));

		auto diff_stmt = rich_meta;
		diff_stmt.statement_type = StatementType::INSERT_STATEMENT;
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, diff_stmt, digest_a, true),
		    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));

		auto diff_name = rich_meta;
		diff_name.names = {"renamed_col"};
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, diff_name, digest_a, true),
		    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));

		auto diff_type = rich_meta;
		diff_type.types = {LogicalType::INTEGER};
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, diff_type, digest_a, true),
		    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));

		auto diff_props = rich_meta;
		diff_props.properties.parameter_count = 3;
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, diff_props, digest_a, true),
		    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));

		auto diff_mods = rich_meta;
		diff_mods.properties.modified_databases[Identifier("memory")].modifications =
		    DatabaseModificationType(DatabaseModificationType::INSERT_DATA);
		REQUIRE_THROWS_WITH(
		    pool.ExecuteWorkerPlan(*wcon1.context, "q_meta", "s1", plan_a.bytes, diff_mods, digest_a, true),
		    Catch::Contains("START_IDEMPOTENCY_CONFLICT"));
	}

	SECTION("M2-7 & M2-11: transient WORKER_QUERY_LIMIT is not permanently cached and UINT64_MAX wait is safe") {
		WorkerQueryDriverPool tight_pool(1, 0);
		auto barrier = make_shared_ptr<CheckpointBarrierState>();
		wcon1.context->registered_state->Insert("m2_7_barrier", barrier);

		std::thread holder([&]() {
			const auto res =
			    tight_pool.ExecuteWorkerPlan(*wcon1.context, "q_hold", "s1", plan_a.bytes, plan_a.metadata, digest_a);
			REQUIRE(res.succeeded);
		});
		barrier->WaitUntilEntered();

		REQUIRE_THROWS_WITH(
		    tight_pool.ExecuteWorkerPlan(*wcon2.context, "q_retryable", "s1", plan_a.bytes, plan_a.metadata, digest_a),
		    Catch::Contains("WORKER_QUERY_LIMIT"));

		barrier->Release();
		holder.join();
		wcon1.context->registered_state->Remove("m2_7_barrier");

		// Retrying the exact same (query_id, worker_session_id) after drain succeeds cleanly!
		const auto retried =
		    tight_pool.ExecuteWorkerPlan(*wcon2.context, "q_retryable", "s1", plan_a.bytes, plan_a.metadata, digest_a);
		REQUIRE(retried.succeeded);
		REQUIRE(!retried.deduplicated_replay);

		// M2-11: UINT64_MAX admission_wait_ms clamps safely without int64_t overflow UB.
		WorkerQueryDriverPool max_wait_pool(1, NumericLimits<uint64_t>::Maximum());
		auto max_barrier = make_shared_ptr<CheckpointBarrierState>();
		wcon1.context->registered_state->Insert("m2_11_barrier", max_barrier);

		std::thread t_hold([&]() {
			const auto res = max_wait_pool.ExecuteWorkerPlan(*wcon1.context, "q_max_1", "s1", plan_a.bytes,
			                                                 plan_a.metadata, digest_a);
			REQUIRE(res.succeeded);
		});
		max_barrier->WaitUntilEntered();

		WorkerPlanExecutionResult t_wait_res;
		std::thread t_wait([&]() {
			t_wait_res = max_wait_pool.ExecuteWorkerPlan(*wcon2.context, "q_max_2", "s1", plan_a.bytes, plan_a.metadata,
			                                             digest_a);
		});
		while (max_wait_pool.QueuedWaiters() == 0) {
			std::this_thread::yield();
		}
		max_barrier->Release();
		t_hold.join();
		t_wait.join();
		wcon1.context->registered_state->Remove("m2_11_barrier");
		REQUIRE(t_wait_res.succeeded);
	}

	SECTION("M2-9: bounded FIFO completed cache, EvictExecution, and zero-cache mode") {
		WorkerQueryDriverPool bounded_pool(2, 0, 2);
		REQUIRE(bounded_pool.ExecuteWorkerPlan(*wcon1.context, "q1", "s1", plan_a.bytes, plan_a.metadata, digest_a)
		            .succeeded);
		REQUIRE(bounded_pool.ExecuteWorkerPlan(*wcon1.context, "q2", "s1", plan_a.bytes, plan_a.metadata, digest_a)
		            .succeeded);
		REQUIRE(bounded_pool.ExecuteWorkerPlan(*wcon1.context, "q3", "s1", plan_a.bytes, plan_a.metadata, digest_a)
		            .succeeded);
		REQUIRE(bounded_pool.CachedExecutionCount() == 2);
		REQUIRE(bounded_pool.TotalExecutorsCreated() == 3);

		// q2 and q3 remain cached; q1 was FIFO-evicted and re-executes fresh.
		REQUIRE(bounded_pool.ExecuteWorkerPlan(*wcon1.context, "q2", "s1", plan_a.bytes, plan_a.metadata, digest_a)
		            .deduplicated_replay);
		REQUIRE(bounded_pool.TotalExecutorsCreated() == 3);

		const auto q1_reexec =
		    bounded_pool.ExecuteWorkerPlan(*wcon1.context, "q1", "s1", plan_a.bytes, plan_a.metadata, digest_a);
		REQUIRE(!q1_reexec.deduplicated_replay);
		REQUIRE(bounded_pool.TotalExecutorsCreated() == 4);
		REQUIRE(bounded_pool.CachedExecutionCount() == 2);

		// EvictExecution: false on missing, true on completed, false while active.
		REQUIRE(!bounded_pool.EvictExecution("nonexistent", "s1"));
		REQUIRE(bounded_pool.EvictExecution("q1", "s1"));
		REQUIRE(bounded_pool.CachedExecutionCount() == 1);

		auto active_barrier = make_shared_ptr<CheckpointBarrierState>();
		wcon1.context->registered_state->Insert("evict_barrier", active_barrier);
		std::thread active_t([&]() {
			REQUIRE(
			    bounded_pool.ExecuteWorkerPlan(*wcon1.context, "q_live", "s1", plan_a.bytes, plan_a.metadata, digest_a)
			        .succeeded);
		});
		active_barrier->WaitUntilEntered();
		REQUIRE(!bounded_pool.EvictExecution("q_live", "s1"));
		active_barrier->Release();
		active_t.join();
		wcon1.context->registered_state->Remove("evict_barrier");
		REQUIRE(bounded_pool.EvictExecution("q_live", "s1"));

		// Zero-cache mode (max_cached_completed == 0): unshared single run caches nothing; in-flight duplicate still
		// receives the deduplicated result cleanly.
		WorkerQueryDriverPool zero_cache_pool(2, 0, 0);
		const auto single_res =
		    zero_cache_pool.ExecuteWorkerPlan(*wcon1.context, "q_zc_1", "s1", plan_a.bytes, plan_a.metadata, digest_a);
		REQUIRE(single_res.succeeded);
		REQUIRE(zero_cache_pool.CachedExecutionCount() == 0);

		auto zc_barrier = make_shared_ptr<CheckpointBarrierState>();
		wcon1.context->registered_state->Insert("zc_barrier", zc_barrier);
		WorkerPlanExecutionResult zc_first;
		WorkerPlanExecutionResult zc_dup;
		std::thread zc_t1([&]() {
			zc_first = zero_cache_pool.ExecuteWorkerPlan(*wcon1.context, "q_zc_dup", "s1", plan_a.bytes,
			                                             plan_a.metadata, digest_a);
		});
		zc_barrier->WaitUntilEntered();
		std::thread zc_t2([&]() {
			zc_dup = zero_cache_pool.ExecuteWorkerPlan(*wcon2.context, "q_zc_dup", "s1", plan_a.bytes, plan_a.metadata,
			                                           digest_a);
		});
		while (zero_cache_pool.DuplicateWaiters() == 0) {
			std::this_thread::yield();
		}
		zc_barrier->Release();
		zc_t1.join();
		zc_t2.join();
		wcon1.context->registered_state->Remove("zc_barrier");
		REQUIRE(zc_first.succeeded);
		REQUIRE(zc_dup.succeeded);
		REQUIRE(zc_dup.deduplicated_replay);
		REQUIRE(zero_cache_pool.CachedExecutionCount() == 0);
	}
}

TEST_CASE("M2-10 & M2-14: QueryRegistry bounded terminal retention, O(active) snapshots, immutable query_id, and "
          "atomic owner-loss cancellation",
          "[duckskein][runtime][hardening]") {
	QueryRegistry reg(2);

	auto make_rec = [](const string &qid, const string &state, uint64_t ts) {
		QueryRuntimeRecord r;
		r.query_id = qid;
		r.role = "WORKER";
		r.state = state;
		r.started_at_ms = ts;
		return r;
	};

	reg.RegisterQuery(make_rec("q1", "RUNNING", 10));
	reg.RegisterQuery(make_rec("q2", "RUNNING", 20));
	reg.RegisterQuery(make_rec("q3", "RUNNING", 30));
	reg.RegisterQuery(make_rec("q4", "RUNNING", 40));
	REQUIRE(reg.TotalRecordCount() == 4);

	// M2-14: UpdateQuery rejects query_id mutation and restores the original key.
	REQUIRE_THROWS_WITH(reg.UpdateQuery("q1", [](QueryRuntimeRecord &r) { r.query_id = "hijacked"; }),
	                    Catch::Contains("IMMUTABLE_QUERY_ID"));
	reg.UpdateQuery("q1", [](QueryRuntimeRecord &r) { REQUIRE(r.query_id == "q1"); });

	// M2-10: Finishing q1, q2, q3 evicts oldest terminal record (q1), keeping 1 active (q4) + 2 terminal (q2, q3).
	reg.FinishQuery("q1", "FINISHED");
	reg.FinishQuery("q2", "FAILED", "boom");
	reg.FinishQuery("q3", "FINISHED");
	REQUIRE(reg.TotalRecordCount() == 3);
	REQUIRE_THROWS_WITH(reg.CancelQuery("q1"), Catch::Contains("UNKNOWN_QUERY"));
	REQUIRE_THROWS_WITH(reg.CancelQuery("q2"), Catch::Contains("QUERY_ALREADY_FINISHED"));

	const auto active_snap = reg.SnapshotActiveQueries();
	REQUIRE(active_snap.size() == 1);
	REQUIRE(active_snap[0].query_id == "q4");

	// Directly registering a terminal record also honors bounded terminal eviction.
	reg.RegisterQuery(make_rec("q_term", "FINISHED", 50));
	REQUIRE(reg.TotalRecordCount() == 3);
	REQUIRE_THROWS_WITH(reg.CancelQuery("q2"), Catch::Contains("UNKNOWN_QUERY"));

	// UpdateQuery state transitions synchronize active_ids cleanly.
	reg.UpdateQuery("q4", [](QueryRuntimeRecord &r) { r.state = "FINISHED"; });
	REQUIRE(reg.SnapshotActiveQueries().empty());
	reg.UpdateQuery("q4", [](QueryRuntimeRecord &r) { r.state = "RUNNING"; });
	REQUIRE(reg.SnapshotActiveQueries().size() == 1);

	// M2-14: Atomic TryMarkOwnerLossAndCancel & TriggerOwnerLossIfExpired never corrupt terminal/cancelling records
	// or throw QUERY_ALREADY_FINISHED.
	atomic<uint64_t> owner_cancels {0};
	QueryRuntimeRecord live = make_rec("q_owner", "RUNNING", 100);
	live.cancel_callback = [&]() {
		owner_cancels++;
	};
	reg.RegisterQuery(std::move(live));

	REQUIRE(TriggerOwnerLossIfExpired(reg, "q_owner", 1000, 12000, 10000));
	REQUIRE(owner_cancels.load() == 1);
	// Repeated trigger on already-CANCELLING query returns false without re-invoking callback or mutating error.
	REQUIRE(!TriggerOwnerLossIfExpired(reg, "q_owner", 1000, 15000, 10000));
	REQUIRE(owner_cancels.load() == 1);

	// Already FINISHED query: returns false without throwing and preserves primary_error untouched.
	QueryRuntimeRecord done = make_rec("q_done", "RUNNING", 101);
	reg.RegisterQuery(std::move(done));
	reg.FinishQuery("q_done", "FAILED", "original_error");
	REQUIRE(!TriggerOwnerLossIfExpired(reg, "q_done", 1000, 20000, 10000));
	reg.UpdateQuery("q_done", [](QueryRuntimeRecord &r) { REQUIRE(r.primary_error == "original_error"); });

	// Unknown / evicted query_id returns false cleanly without throwing.
	REQUIRE(!TriggerOwnerLossIfExpired(reg, "q_does_not_exist", 1000, 20000, 10000));
}

TEST_CASE("M2-11, M2-12, M2-13: SpeculativeRaceCoordinator exception safety, UINT64_MAX timeout clamp, and atomic "
          "TryArmDistributedBranch",
          "[duckskein][runtime][race][hardening]") {
	// M2-13: TryArmDistributedBranch atomically rejects already-decided latches without invoking cancel_cb.
	{
		QueryCompletionLatch latch;
		atomic<uint64_t> dist_cancel_calls {0};
		REQUIRE(latch.TryArmDistributedBranch([&]() { dist_cancel_calls++; }));
		REQUIRE(latch.TryClaimWinner(RaceBranch::LOCAL));
		REQUIRE(dist_cancel_calls.load() == 1);

		atomic<uint64_t> late_arm_calls {0};
		REQUIRE(!latch.TryArmDistributedBranch([&]() { late_arm_calls++; }));
		REQUIRE(late_arm_calls.load() == 0);

		QueryCompletionLatch cancelled_latch;
		REQUIRE(cancelled_latch.TryCancel());
		REQUIRE(!cancelled_latch.TryArmDistributedBranch([&]() { late_arm_calls++; }));
		REQUIRE(late_arm_calls.load() == 0);
	}

	// M2-11: UINT64_MAX race_delay_ms clamps safely without signed steady_clock overflow UB.
	{
		const auto res = SpeculativeRaceCoordinator::RunRace(
		    NumericLimits<uint64_t>::Maximum(), []() { return RaceBranchOutcome {true, "fast_ok", ""}; },
		    []() { return RaceBranchOutcome {true, "unused_dist", ""}; }, nullptr, nullptr);
		REQUIRE(res.winner == CompletionState::LOCAL_WON);
		REQUIRE(!res.distributed_launched);
		REQUIRE(res.winner_payload == "fast_ok");
	}

	// M2-12: Exceptions thrown by local_fn / distributed_fn (std::exception and non-std::exception) never terminate.
	{
		const auto r_local_std = SpeculativeRaceCoordinator::RunRace(
		    0, []() -> RaceBranchOutcome { throw std::runtime_error("local std boom"); }, nullptr, nullptr, nullptr);
		REQUIRE(r_local_std.winner == CompletionState::PENDING);
		REQUIRE(r_local_std.error_message == "local std boom");

		const auto r_local_unknown =
		    SpeculativeRaceCoordinator::RunRace(0, []() -> RaceBranchOutcome { throw 42; }, nullptr, nullptr, nullptr);
		REQUIRE(r_local_unknown.winner == CompletionState::PENDING);
		REQUIRE(StringUtil::Contains(r_local_unknown.error_message, "Unknown exception"));

		// Threaded race: local throws std::exception while distributed wins cleanly.
		std::function<void()> fire_delay;
		std::mutex mu;
		std::condition_variable cv;
		bool dist_started = false;
		const auto r_dist_wins_after_local_throw = SpeculativeRaceCoordinator::RunRace(
		    60000,
		    [&]() -> RaceBranchOutcome {
			    fire_delay();
			    std::unique_lock<std::mutex> lk(mu);
			    cv.wait(lk, [&]() { return dist_started; });
			    throw std::runtime_error("local thread boom");
		    },
		    [&]() {
			    {
				    std::lock_guard<std::mutex> lk(mu);
				    dist_started = true;
			    }
			    cv.notify_all();
			    return RaceBranchOutcome {true, "dist_saved_day", ""};
		    },
		    nullptr, nullptr, nullptr, [&](std::function<void()> trigger) { fire_delay = std::move(trigger); });
		REQUIRE(r_dist_wins_after_local_throw.winner == CompletionState::DISTRIBUTED_WON);
		REQUIRE(r_dist_wins_after_local_throw.distributed_launched);
		REQUIRE(r_dist_wins_after_local_throw.winner_payload == "dist_saved_day");

		// Threaded race: distributed throws non-std::exception while local fails.
		std::function<void()> fire_delay2;
		bool dist_started2 = false;
		const auto r_both_throw = SpeculativeRaceCoordinator::RunRace(
		    60000,
		    [&]() -> RaceBranchOutcome {
			    fire_delay2();
			    std::unique_lock<std::mutex> lk(mu);
			    cv.wait(lk, [&]() { return dist_started2; });
			    return RaceBranchOutcome {false, "", ""};
		    },
		    [&]() -> RaceBranchOutcome {
			    {
				    std::lock_guard<std::mutex> lk(mu);
				    dist_started2 = true;
			    }
			    cv.notify_all();
			    throw 99;
		    },
		    nullptr, nullptr, nullptr, [&](std::function<void()> trigger) { fire_delay2 = std::move(trigger); });
		REQUIRE(r_both_throw.winner == CompletionState::PENDING);
		REQUIRE(r_both_throw.distributed_launched);
		REQUIRE(StringUtil::Contains(r_both_throw.error_message, "Unknown exception"));
	}
}
