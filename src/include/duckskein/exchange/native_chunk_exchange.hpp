#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <deque>
#include <mutex>

namespace duckdb {
namespace duckskein {

// Fixed wire-header constants for zero-Arrow native DataChunk exchange frames.
static constexpr uint32_t DATA_CHUNK_FRAME_MAGIC = 0x44534B46U; // "DSKF"
static constexpr uint16_t DATA_CHUNK_FRAME_VERSION = 2U;
static constexpr uint16_t FRAME_FLAG_HAS_BATCH_INDEX = 1U << 0;
static constexpr uint16_t FRAME_FLAG_COMPRESSED = 1U << 1;
static constexpr uint16_t FRAME_FLAG_END_OF_STREAM = 1U << 2;
static constexpr uint16_t FRAME_FLAG_KNOWN_MASK =
    FRAME_FLAG_HAS_BATCH_INDEX | FRAME_FLAG_COMPRESSED | FRAME_FLAG_END_OF_STREAM;
static constexpr idx_t DATA_CHUNK_FRAME_HEADER_BYTES = 40;

// Fixed binary header preceding every serialized native DataChunk (or EOS) frame.
struct DataChunkFrameHeader {
	uint32_t magic = DATA_CHUNK_FRAME_MAGIC;
	uint16_t version = DATA_CHUNK_FRAME_VERSION;
	uint16_t flags = 0;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	uint64_t sequence_no = 0;
	// Valid only when FRAME_FLAG_HAS_BATCH_INDEX is set (ORDERED_GATHER edges).
	uint64_t batch_index = 0;
	uint32_t payload_bytes = 0;
	uint32_t payload_crc32c = 0;

	bool HasBatchIndex() const {
		return (flags & FRAME_FLAG_HAS_BATCH_INDEX) != 0;
	}
	bool IsCompressed() const {
		return (flags & FRAME_FLAG_COMPRESSED) != 0;
	}
	bool IsEndOfStream() const {
		return (flags & FRAME_FLAG_END_OF_STREAM) != 0;
	}
};

// Zero-Arrow wire framing codec for DuckDB native DataChunks (Core Seam #6).
class DataChunkWireCodec {
public:
	// EncodeFrames divides larger chunks by rows.
	static constexpr uint64_t SPLIT_FRAME_BYTES = 64ULL * 1024ULL * 1024ULL;
	// A row cannot be divided, and a list() over a whole table is one row.
	static constexpr uint64_t DEFAULT_MAX_FRAME_BYTES = 1024ULL * 1024ULL * 1024ULL;

	// Encodes `chunk` via DataChunk::Serialize with framing header and CRC32C checksum.
	// Throws EXCHANGE_FAILED (ENCODE_LIMIT_EXCEEDED) if total frame exceeds `max_frame_bytes`.
	static vector<data_t> EncodeChunk(const DataChunk &chunk, uint32_t exchange_id, uint32_t partition_id,
	                                  uint64_t seq_no, optional_idx batch_index, bool compressed,
	                                  uint64_t max_frame_bytes = DEFAULT_MAX_FRAME_BYTES);

	// Encodes `chunk` as one frame, or as several if one would exceed `split_frame_bytes`. The frames get consecutive
	// sequence numbers from `next_seq_no`, which is advanced.
	static vector<vector<data_t>> EncodeFrames(const DataChunk &chunk, uint32_t exchange_id, uint32_t partition_id,
	                                           uint64_t &next_seq_no, optional_idx batch_index, bool compressed,
	                                           uint64_t max_frame_bytes = DEFAULT_MAX_FRAME_BYTES,
	                                           uint64_t split_frame_bytes = SPLIT_FRAME_BYTES);

	// Encodes a 40-byte end-of-stream marker frame carrying no payload.
	static vector<data_t> EncodeEos(uint32_t exchange_id, uint32_t partition_id, uint64_t seq_no);

	// Validates framing header and checksum, then decodes strictly onto `allocator` via Core Seam #6.
	// Stages deserialization so `out_chunk` can be reused across calls and stays untouched on error or EOS.
	// Returns false for END_OF_STREAM frames (leaving `out_chunk` untouched), true for data frames.
	static bool DecodeFrame(const data_t *frame_data, idx_t frame_len, Allocator &allocator, DataChunk &out_chunk,
	                        DataChunkFrameHeader &out_header);
	static bool DecodeFrame(const vector<data_t> &frame_bytes, Allocator &allocator, DataChunk &out_chunk,
	                        DataChunkFrameHeader &out_header);
};

enum class PushStatus : uint8_t { ACCEPTED = 0, BLOCKED = 1, CLOSED = 2, FAILED = 3 };

enum class PopStatus : uint8_t { CHUNK = 0, BLOCKED = 1, FINISHED = 2 };

// Credit-bounded streaming channel pairing DuckDB BLOCKED scheduling with InterruptState::Callback wakeups.
// Never blocks calling DuckDB worker threads; optional BufferManager tracks in-flight ingress reservations.
class ExchangeChannel {
public:
	explicit ExchangeChannel(uint64_t credit_limit_bytes, optional_ptr<BufferManager> buffer_manager = nullptr);
	~ExchangeChannel();

	ExchangeChannel(const ExchangeChannel &) = delete;
	ExchangeChannel &operator=(const ExchangeChannel &) = delete;

	// Enqueues a framed chunk if credit permits; returns BLOCKED and registers `producer_interrupt` otherwise.
	// A frame larger than `credit_limit_bytes` is accepted while no other frame is in flight.
	PushStatus PushFrame(vector<data_t> frame_bytes, const InterruptState &producer_interrupt);

	// Signals normal end-of-stream from the producer and wakes blocked producers and consumers.
	void FinishProducer();

	// Pops and decodes the next chunk onto `allocator`, replenishing credit and waking blocked producers.
	// Throws EXCHANGE_FAILED if the channel is in a failed state.
	PopStatus PopChunk(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader &out_header,
	                   const InterruptState &consumer_interrupt);

	// Transitions channel to FAILED, drops buffered frames, releases all reservations, and wakes all waiters.
	void Fail(const string &reason);

	// Closes channel, drops buffered frames, releases all reservations, and wakes all waiters.
	void Close();

	uint64_t CreditLimitBytes() const;
	uint64_t InFlightBytes() const;
	uint64_t TotalBytesExchanged() const;
	uint64_t ProducerBlockCount() const;
	uint64_t ConsumerBlockCount() const;
	bool IsFailed() const;
	bool IsClosed() const;
	bool IsProducerFinished() const;
	string FailureReason() const;

private:
	// Validates terminal/credit state under `mutex` and registers `producer_interrupt` on BLOCKED.
	PushStatus CheckPushStateLocked(uint64_t frame_size, const InterruptState &producer_interrupt);
	// Clears queued frames under `mutex` and returns the byte count to free outside `mutex`.
	uint64_t DrainQueueLocked();
	static void WakeWaiters(vector<InterruptState> &waiters);

private:
	const uint64_t credit_limit_bytes;
	optional_ptr<BufferManager> buffer_manager;

	mutable std::mutex mutex;
	std::deque<vector<data_t>> queue;
	uint64_t in_flight_bytes = 0;
	uint64_t total_bytes_exchanged = 0;
	uint64_t producer_block_count = 0;
	uint64_t consumer_block_count = 0;
	bool producer_finished = false;
	bool closed = false;
	bool failed = false;
	string failure_reason;
	vector<InterruptState> producer_waiters;
	vector<InterruptState> consumer_waiters;
};

// Metadata produced when sealing a native DataChunk SHARED_SPOOL segment.
struct SpoolSegmentSealInfo {
	string segment_path;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	uint64_t frame_count = 0;
	uint64_t body_bytes = 0;
	uint64_t total_bytes = 0;
	string segment_digest_hex;
};

// Streaming writer for immutable native DataChunk segments stored via DuckDB FileSystem (DSK-EXCHANGE-018).
class SharedSpoolSegmentWriter {
public:
	SharedSpoolSegmentWriter(FileSystem &fs, const string &spool_uri, const string &query_id, uint32_t exchange_id,
	                         uint32_t partition_id, bool compressed = true,
	                         uint64_t max_frame_bytes = DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES);
	~SharedSpoolSegmentWriter();

	SharedSpoolSegmentWriter(const SharedSpoolSegmentWriter &) = delete;
	SharedSpoolSegmentWriter &operator=(const SharedSpoolSegmentWriter &) = delete;

	void AppendChunk(const DataChunk &chunk, optional_idx batch_index = optional_idx());
	SpoolSegmentSealInfo SealSegment();

	bool IsSealed() const {
		return sealed;
	}
	const string &SegmentPath() const {
		return segment_path;
	}
	const string &StagingPath() const {
		return staging_path;
	}

private:
	FileSystem &fs;
	string segment_path;
	string staging_path;
	uint32_t exchange_id;
	uint32_t partition_id;
	bool compressed;
	uint64_t max_frame_bytes;
	unique_ptr<FileHandle> file_handle;
	uint64_t next_seq_no = 0;
	uint64_t frame_count = 0;
	uint64_t body_bytes = 0;
	string running_digest;
	bool sealed = false;
};

// Streaming reader for a sealed native DataChunk SHARED_SPOOL segment (DSK-EXCHANGE-018).
// Reads and decodes one chunk at a time into caller-provided Allocator memory while verifying
// frame size limits, frame identity/sequence order, frame count, and SHA-256 segment trailer integrity.
class SharedSpoolSegmentReader {
public:
	SharedSpoolSegmentReader(FileSystem &fs, const string &segment_path, uint32_t expected_exchange_id,
	                         uint32_t expected_partition_id, const string &expected_digest_hex = "",
	                         uint64_t max_frame_bytes = DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES);
	~SharedSpoolSegmentReader();

	SharedSpoolSegmentReader(const SharedSpoolSegmentReader &) = delete;
	SharedSpoolSegmentReader &operator=(const SharedSpoolSegmentReader &) = delete;

	// Decodes the next chunk onto `allocator`, writing its header into `*out_header` if non-null.
	// Returns true when a chunk was produced, or false at verified EOF after checking frame count and trailer digest.
	bool NextChunk(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader *out_header = nullptr);

	uint64_t DeclaredFrames() const {
		return declared_frames;
	}
	uint64_t DeclaredBodyBytes() const {
		return declared_body_bytes;
	}
	const string &TrailerDigestHex() const {
		return trailer_digest;
	}

private:
	void CloseHandleNoThrow();

private:
	string segment_path;
	uint32_t expected_exchange_id;
	uint32_t expected_partition_id;
	uint64_t max_frame_bytes;
	unique_ptr<FileHandle> file_handle;
	uint64_t declared_frames = 0;
	uint64_t declared_body_bytes = 0;
	string trailer_digest;
	string running_digest;
	uint64_t offset = 0;
	uint64_t actual_frames = 0;
	bool finished = false;
	AllocatedData scratch_buffer;
};

// Native DataChunk object-store / SHARED_SPOOL exchange helpers (zero Arrow/Parquet conversion).
class SharedSpoolExchange {
public:
	static constexpr uint32_t SPOOL_TRAILER_MAGIC = 0x44534B54U;     // "DSKT"
	static constexpr uint32_t SPOOL_TRAILER_END_MAGIC = 0x544B5344U; // "TKSD"
	static constexpr uint32_t SPOOL_TRAILER_VERSION = 1U;
	static constexpr idx_t SPOOL_DIGEST_HEX_BYTES = 64;
	static constexpr idx_t SPOOL_TRAILER_BYTES = 4 + 4 + 8 + 8 + SPOOL_DIGEST_HEX_BYTES + 4;

	// Validates `query_id` as a safe single path component (throws EXCHANGE_FAILED [INVALID_SPOOL_QUERY_ID]).
	static void ValidateQueryId(const string &query_id);
	static string BuildQueryDirectoryPath(const string &spool_uri, const string &query_id);
	static string BuildSegmentPath(const string &spool_uri, const string &query_id, uint32_t exchange_id,
	                               uint32_t partition_id);

	static unique_ptr<SharedSpoolSegmentWriter>
	CreateWriter(FileSystem &fs, const string &spool_uri, const string &query_id, uint32_t exchange_id,
	             uint32_t partition_id, bool compressed = true,
	             uint64_t max_frame_bytes = DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES);

	// Reads and verifies a sealed spool segment, decoding all chunks strictly onto `allocator`.
	static vector<unique_ptr<DataChunk>>
	ReadSegment(FileSystem &fs, const string &segment_path, Allocator &allocator, uint32_t expected_exchange_id,
	            uint32_t expected_partition_id, const string &expected_digest_hex = "",
	            vector<DataChunkFrameHeader> *out_headers = nullptr,
	            uint64_t max_frame_bytes = DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES);

	// Removes all spooled segments for `query_id` under `spool_uri` (idempotent if already removed).
	static void CleanupQuerySpool(FileSystem &fs, const string &spool_uri, const string &query_id);
};

} // namespace duckskein
} // namespace duckdb
