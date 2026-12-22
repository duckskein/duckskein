#include "catch.hpp"

#include "duckskein/common/crc32c.hpp"
#include "duckskein/common/wire_utils.hpp"
#include "duckskein/error.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <condition_variable>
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

	SECTION("a chunk that is too large for one frame is divided by rows") {
		Allocator &allocator = Allocator::DefaultAllocator();
		// 100 rows of a list and a string; every seventh row is NULL. All lists share one child vector.
		DataChunk chunk;
		chunk.Initialize(allocator, {LogicalType::LIST(LogicalType::BIGINT), LogicalType::VARCHAR});
		for (idx_t row = 0; row < 100; row++) {
			vector<Value> numbers;
			for (idx_t i = 0; i < 50; i++) {
				numbers.push_back(Value::BIGINT(static_cast<int64_t>(row * 1000 + i)));
			}
			chunk.data[0].Append(row % 7 == 0 ? Value(chunk.data[0].GetType())
			                                  : Value::LIST(LogicalType::BIGINT, std::move(numbers)));
			chunk.data[1].Append(row % 7 == 0 ? Value(LogicalType::VARCHAR) : Value(string(row, 'x')));
		}
		REQUIRE(chunk.size() == 100);

		constexpr uint64_t SPLIT_BYTES = 8192;
		REQUIRE(DataChunkWireCodec::EncodeChunk(chunk, 3, 1, 0, optional_idx(), true).size() > 4 * SPLIT_BYTES);
		uint64_t next_seq_no = 5;
		const auto frames = DataChunkWireCodec::EncodeFrames(chunk, 3, 1, next_seq_no, optional_idx(9), true,
		                                                     DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES, SPLIT_BYTES);
		REQUIRE(frames.size() > 4);
		REQUIRE(next_seq_no == 5 + frames.size());
		idx_t row = 0;
		for (idx_t f = 0; f < frames.size(); f++) {
			REQUIRE(frames[f].size() <= SPLIT_BYTES + DATA_CHUNK_FRAME_HEADER_BYTES);
			DataChunk part;
			DataChunkFrameHeader header;
			REQUIRE(DataChunkWireCodec::DecodeFrame(frames[f], allocator, part, header));
			REQUIRE(header.sequence_no == 5 + f);
			REQUIRE(header.batch_index == 9);
			for (idx_t i = 0; i < part.size(); i++, row++) {
				REQUIRE(Value::NotDistinctFrom(part.GetValue(0, i), chunk.GetValue(0, row)));
				REQUIRE(Value::NotDistinctFrom(part.GetValue(1, i), chunk.GetValue(1, row)));
			}
		}
		REQUIRE(row == 100);

		// One row cannot be divided. It may exceed the split size, but not the size of a frame.
		auto one_row = MakeSimpleChunk(1, 1);
		REQUIRE(DataChunkWireCodec::EncodeFrames(*one_row, 3, 1, next_seq_no, optional_idx(), true,
		                                         DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES, 1)
		            .size() == 1);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::EncodeFrames(*one_row, 3, 1, next_seq_no, optional_idx(), true, 48, 1),
		                    Catch::Contains("ENCODE_LIMIT_EXCEEDED"));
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

		// Bit-flipped payload caught by CRC32C.
		auto bad_crc = valid_frame;
		bad_crc.back() ^= 0x55U;
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_crc, alloc.Get(), out_chunk, header),
		                    Catch::Contains("FRAME_CHECKSUM_MISMATCH"));

		// Invalid EOS frame carrying HAS_BATCH_INDEX flag.
		auto bad_eos = DataChunkWireCodec::EncodeEos(1, 0, 1);
		WriteLeU16Test(bad_eos.data() + 6, FRAME_FLAG_END_OF_STREAM | FRAME_FLAG_HAS_BATCH_INDEX);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(bad_eos, alloc.Get(), out_chunk, header),
		                    Catch::Contains("INVALID_EOS_FRAME"));

		// Data frame with zero payload bytes (valid CRC32C of empty).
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

		// Truncated serialized DataChunk with recomputed length and CRC32C triggers CHUNK_DESERIALIZE_FAILED.
		auto forged_truncated = valid_frame;
		forged_truncated.resize(DATA_CHUNK_FRAME_HEADER_BYTES + 6);
		WriteLeU32Test(forged_truncated.data() + 32, 6);
		const uint32_t forged_crc = Crc32c(forged_truncated.data() + DATA_CHUNK_FRAME_HEADER_BYTES, 6);
		WriteLeU32Test(forged_truncated.data() + 36, forged_crc);
		REQUIRE_THROWS_WITH(DataChunkWireCodec::DecodeFrame(forged_truncated, alloc.Get(), out_chunk, header),
		                    Catch::Contains("CHUNK_DESERIALIZE_FAILED"));

		// Trailing bytes after valid payload with recomputed length and CRC32C triggers TRAILING_PAYLOAD_BYTES.
		auto forged_trailing = valid_frame;
		forged_trailing.push_back(0xAA);
		forged_trailing.push_back(0xBB);
		const uint32_t trailing_payload_len =
		    static_cast<uint32_t>(forged_trailing.size() - DATA_CHUNK_FRAME_HEADER_BYTES);
		WriteLeU32Test(forged_trailing.data() + 32, trailing_payload_len);
		const uint32_t trailing_crc =
		    Crc32c(forged_trailing.data() + DATA_CHUNK_FRAME_HEADER_BYTES, trailing_payload_len);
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
	SECTION("invalid credit limit, and a frame larger than the credit") {
		REQUIRE_THROWS_WITH(ExchangeChannel(0), Catch::Contains("DuckSkein INVALID_ARGUMENT:"));

		auto chunk = MakeSimpleChunk(0, 16);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 1, 0, 0, optional_idx(), false);
		REQUIRE(frame.size() > 64);

		ExchangeChannel channel(64);
		REQUIRE(channel.CreditLimitBytes() == 64);
		// Waiting would not help such a frame, so it passes when it is the only one.
		REQUIRE(channel.PushFrame(frame, InterruptState()) == PushStatus::ACCEPTED);
		REQUIRE(channel.InFlightBytes() == frame.size());
		REQUIRE(channel.PushFrame(frame, InterruptState()) == PushStatus::BLOCKED);
		DataChunk out;
		DataChunkFrameHeader header;
		REQUIRE(channel.PopChunk(Allocator::DefaultAllocator(), out, header, InterruptState()) == PopStatus::CHUNK);
		RequireChunksEqual(*chunk, out);
		REQUIRE(channel.InFlightBytes() == 0);
		REQUIRE(channel.PushFrame(frame, InterruptState()) == PushStatus::ACCEPTED);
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

		// Frame replaced with another valid-CRC32C same-identity chunk caught by trailer SHA-256 digest!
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
// 4. Deep-Review Hardening Tests (M2-1..M2-15, SharedSpoolSegmentReader, M5-7)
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
		WriteLeU32Test(trailing_frame.data() + 36,
		               Crc32c(trailing_frame.data() + DATA_CHUNK_FRAME_HEADER_BYTES, new_payload));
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

	// A push that is not accepted never leaks a reservation.
	{
		ExchangeChannel small_ch(16, &bm);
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
