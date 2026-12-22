#include "duckskein/exchange/native_chunk_exchange.hpp"

#include "duckskein/common/crc32c.hpp"
#include "duckskein/common/wire_utils.hpp"
#include "duckskein/error.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string_util.hpp"

#include <array>
#include <cstring>
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace duckdb {
namespace duckskein {

namespace {

void WriteLeU16(data_t *dst, uint16_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
}

void WriteLeU32(data_t *dst, uint32_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
	dst[2] = static_cast<data_t>((val >> 16U) & 0xFFU);
	dst[3] = static_cast<data_t>((val >> 24U) & 0xFFU);
}

void WriteLeU64(data_t *dst, uint64_t val) {
	for (idx_t i = 0; i < 8; i++) {
		dst[i] = static_cast<data_t>((val >> (i * 8U)) & 0xFFU);
	}
}

uint16_t ReadLeU16(const data_t *src) {
	return static_cast<uint16_t>(static_cast<uint16_t>(src[0]) | (static_cast<uint16_t>(src[1]) << 8U));
}

uint32_t ReadLeU32(const data_t *src) {
	return static_cast<uint32_t>(src[0]) | (static_cast<uint32_t>(src[1]) << 8U) |
	       (static_cast<uint32_t>(src[2]) << 16U) | (static_cast<uint32_t>(src[3]) << 24U);
}

uint64_t ReadLeU64(const data_t *src) {
	uint64_t val = 0;
	for (idx_t i = 0; i < 8; i++) {
		val |= static_cast<uint64_t>(src[i]) << (i * 8U);
	}
	return val;
}

void EncodeFrameHeader(const DataChunkFrameHeader &header, data_t *dst) {
	WriteLeU32(dst + 0, header.magic);
	WriteLeU16(dst + 4, header.version);
	WriteLeU16(dst + 6, header.flags);
	WriteLeU32(dst + 8, header.exchange_id);
	WriteLeU32(dst + 12, header.partition_id);
	WriteLeU64(dst + 16, header.sequence_no);
	WriteLeU64(dst + 24, header.batch_index);
	WriteLeU32(dst + 32, header.payload_bytes);
	WriteLeU32(dst + 36, header.payload_crc32c);
}

DataChunkFrameHeader DecodeFrameHeader(const data_t *src) {
	DataChunkFrameHeader header;
	header.magic = ReadLeU32(src + 0);
	header.version = ReadLeU16(src + 4);
	header.flags = ReadLeU16(src + 6);
	header.exchange_id = ReadLeU32(src + 8);
	header.partition_id = ReadLeU32(src + 12);
	header.sequence_no = ReadLeU64(src + 16);
	header.batch_index = ReadLeU64(src + 24);
	header.payload_bytes = ReadLeU32(src + 32);
	header.payload_crc32c = ReadLeU32(src + 36);
	return header;
}

string InitSpoolDigest(uint32_t exchange_id, uint32_t partition_id) {
	return ComputeSha256Hex("DUCKSKEIN_SPOOL_INIT", StringUtil::Format("%u:%u", exchange_id, partition_id));
}

string ChainSpoolDigest(const string &running_digest, const data_t *frame_data, idx_t frame_len) {
	const auto frame_digest = ComputeSha256Hex("DUCKSKEIN_SPOOL_FRAME", frame_data, frame_len);
	return ComputeSha256Hex("DUCKSKEIN_SPOOL_CHAIN", running_digest + ":" + frame_digest);
}

string FinalizeSpoolDigest(const string &running_digest, uint64_t frame_count, uint64_t body_bytes) {
	return ComputeSha256Hex("DUCKSKEIN_SPOOL_SEAL",
	                        StringUtil::Format("%s:%llu:%llu", running_digest, frame_count, body_bytes));
}

void WriteExact(FileHandle &handle, data_t *buffer, idx_t len) {
	idx_t written = 0;
	while (written < len) {
		const int64_t n = handle.Write(buffer + written, len - written);
		if (n <= 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_IO_SHORT_WRITE",
			                    "Failed to write full buffer to spool segment '" + handle.GetPath() + "'");
		}
		written += static_cast<idx_t>(n);
	}
}

void ReadExact(FileHandle &handle, data_t *buffer, idx_t len) {
	idx_t total_read = 0;
	while (total_read < len) {
		const int64_t n = handle.Read(buffer + total_read, len - total_read);
		if (n <= 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_IO_SHORT_READ",
			                    "Unexpected EOF reading spool segment '" + handle.GetPath() + "'");
		}
		total_read += static_cast<idx_t>(n);
	}
}

uint64_t CurrentProcessId() {
#ifdef _WIN32
	return static_cast<uint64_t>(_getpid());
#else
	return static_cast<uint64_t>(::getpid());
#endif
}

string MakeUniqueStagingPath(const string &segment_path) {
	static atomic<uint64_t> staging_nonce {0};
	const uint64_t nonce = staging_nonce.fetch_add(1, std::memory_order_relaxed);
	return StringUtil::Format("%s.tmp.%llu.%llu", segment_path, CurrentProcessId(), nonce);
}

} // namespace

//===--------------------------------------------------------------------===//
// DataChunkWireCodec
//===--------------------------------------------------------------------===//

namespace {

void SerializeChunk(const DataChunk &chunk, bool compressed, MemoryStream &stream) {
	if (chunk.ColumnCount() == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "EMPTY_CHUNK_SCHEMA",
		                    "Cannot encode a DataChunk with zero columns");
	}
	BinarySerializer serializer(stream);
	serializer.Begin();
	chunk.Serialize(serializer, compressed);
	serializer.End();
}

vector<data_t> EncodeFrame(const MemoryStream &stream, uint32_t exchange_id, uint32_t partition_id, uint64_t seq_no,
                           optional_idx batch_index, bool compressed, uint64_t max_frame_bytes) {
	const idx_t payload_size = stream.GetPosition();
	const uint64_t total_frame_bytes =
	    static_cast<uint64_t>(DATA_CHUNK_FRAME_HEADER_BYTES) + static_cast<uint64_t>(payload_size);
	if (total_frame_bytes > max_frame_bytes || payload_size > NumericLimits<uint32_t>::Maximum()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "ENCODE_LIMIT_EXCEEDED",
		                    StringUtil::Format("Encoded frame size %llu exceeds max_frame_bytes %llu",
		                                       total_frame_bytes, max_frame_bytes));
	}

	DataChunkFrameHeader header;
	header.magic = DATA_CHUNK_FRAME_MAGIC;
	header.version = DATA_CHUNK_FRAME_VERSION;
	header.flags = 0;
	if (batch_index.IsValid()) {
		header.flags |= FRAME_FLAG_HAS_BATCH_INDEX;
		header.batch_index = batch_index.GetIndex();
	}
	if (compressed) {
		header.flags |= FRAME_FLAG_COMPRESSED;
	}
	header.exchange_id = exchange_id;
	header.partition_id = partition_id;
	header.sequence_no = seq_no;
	header.payload_bytes = static_cast<uint32_t>(payload_size);
	header.payload_crc32c = Crc32c(stream.GetData(), payload_size);

	vector<data_t> frame(static_cast<idx_t>(total_frame_bytes));
	EncodeFrameHeader(header, frame.data());
	if (payload_size > 0) {
		std::memcpy(frame.data() + DATA_CHUNK_FRAME_HEADER_BYTES, stream.GetData(), payload_size);
	}
	return frame;
}

// A slice would not do: DuckDB serializes the whole child vector of a list, also for a part of its rows.
unique_ptr<DataChunk> CopyRows(const DataChunk &chunk, idx_t begin, idx_t end) {
	auto result = make_uniq<DataChunk>();
	result->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes(), end - begin);
	chunk.Copy(*result, *FlatVector::IncrementalSelectionVector(), end, begin);
	return result;
}

} // namespace

vector<data_t> DataChunkWireCodec::EncodeChunk(const DataChunk &chunk, uint32_t exchange_id, uint32_t partition_id,
                                               uint64_t seq_no, optional_idx batch_index, bool compressed,
                                               uint64_t max_frame_bytes) {
	MemoryStream stream;
	SerializeChunk(chunk, compressed, stream);
	return EncodeFrame(stream, exchange_id, partition_id, seq_no, batch_index, compressed, max_frame_bytes);
}

vector<vector<data_t>> DataChunkWireCodec::EncodeFrames(const DataChunk &chunk, uint32_t exchange_id,
                                                        uint32_t partition_id, uint64_t &next_seq_no,
                                                        optional_idx batch_index, bool compressed,
                                                        uint64_t max_frame_bytes, uint64_t split_frame_bytes) {
	vector<vector<data_t>> frames;
	{
		MemoryStream stream;
		SerializeChunk(chunk, compressed, stream);
		if (stream.GetPosition() <= split_frame_bytes || chunk.size() <= 1) {
			frames.push_back(
			    EncodeFrame(stream, exchange_id, partition_id, next_seq_no, batch_index, compressed, max_frame_bytes));
			next_seq_no++;
			return frames;
		}
	}
	const idx_t middle = chunk.size() / 2;
	for (const auto &half : {std::make_pair(idx_t(0), middle), std::make_pair(middle, chunk.size())}) {
		auto encoded = EncodeFrames(*CopyRows(chunk, half.first, half.second), exchange_id, partition_id, next_seq_no,
		                            batch_index, compressed, max_frame_bytes, split_frame_bytes);
		std::move(encoded.begin(), encoded.end(), std::back_inserter(frames));
	}
	return frames;
}

vector<data_t> DataChunkWireCodec::EncodeEos(uint32_t exchange_id, uint32_t partition_id, uint64_t seq_no) {
	DataChunkFrameHeader header;
	header.magic = DATA_CHUNK_FRAME_MAGIC;
	header.version = DATA_CHUNK_FRAME_VERSION;
	header.flags = FRAME_FLAG_END_OF_STREAM;
	header.exchange_id = exchange_id;
	header.partition_id = partition_id;
	header.sequence_no = seq_no;
	header.batch_index = 0;
	header.payload_bytes = 0;
	header.payload_crc32c = Crc32c(nullptr, 0);

	vector<data_t> frame(DATA_CHUNK_FRAME_HEADER_BYTES);
	EncodeFrameHeader(header, frame.data());
	return frame;
}

bool DataChunkWireCodec::DecodeFrame(const data_t *frame_data, idx_t frame_len, Allocator &allocator,
                                     DataChunk &out_chunk, DataChunkFrameHeader &out_header) {
	if (!frame_data || frame_len < DATA_CHUNK_FRAME_HEADER_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "TRUNCATED_FRAME_HEADER",
		                    StringUtil::Format("Frame length %llu is smaller than header size %llu", frame_len,
		                                       DATA_CHUNK_FRAME_HEADER_BYTES));
	}

	const auto header = DecodeFrameHeader(frame_data);
	if (header.magic != DATA_CHUNK_FRAME_MAGIC) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_FRAME_MAGIC",
		                    StringUtil::Format("Unexpected frame magic 0x%08x", header.magic));
	}
	if (header.version != DATA_CHUNK_FRAME_VERSION) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNSUPPORTED_FRAME_VERSION",
		                    StringUtil::Format("Unsupported frame version %u", header.version));
	}
	if ((header.flags & ~FRAME_FLAG_KNOWN_MASK) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_FRAME_FLAGS",
		                    StringUtil::Format("Unknown frame flags 0x%04x", header.flags));
	}

	const idx_t actual_payload_bytes = frame_len - DATA_CHUNK_FRAME_HEADER_BYTES;
	if (actual_payload_bytes != static_cast<idx_t>(header.payload_bytes)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "FRAME_LENGTH_MISMATCH",
		                    StringUtil::Format("Header declared %u payload bytes but frame carries %llu",
		                                       header.payload_bytes, actual_payload_bytes));
	}

	const data_t *payload_ptr = header.payload_bytes > 0 ? (frame_data + DATA_CHUNK_FRAME_HEADER_BYTES) : nullptr;
	const uint32_t actual_crc = Crc32c(payload_ptr, header.payload_bytes);
	if (actual_crc != header.payload_crc32c) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "FRAME_CHECKSUM_MISMATCH",
		    StringUtil::Format("Expected CRC32C 0x%08x but computed 0x%08x", header.payload_crc32c, actual_crc));
	}

	if (header.IsEndOfStream()) {
		if (header.payload_bytes != 0 || header.HasBatchIndex()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_EOS_FRAME",
			                    "END_OF_STREAM frame must carry zero payload bytes and no batch index");
		}
		out_header = header;
		return false;
	}

	if (header.payload_bytes == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "EMPTY_DATA_PAYLOAD",
		                    "Data frame must contain a serialized DataChunk payload");
	}

	// Core Seam #6: deserialize strictly onto `allocator` into a fresh staged chunk so callers may reuse
	// `out_chunk` across frames and preserve strong exception safety on trailing/corrupt payloads.
	DataChunk staged;
	ConstBytesReadStream read_stream(payload_ptr, header.payload_bytes);
	BinaryDeserializer deserializer(read_stream);
	deserializer.SetMaxNestingLevel(MAX_WIRE_NESTING_LEVEL);
	try {
		deserializer.Begin();
		staged.Deserialize(deserializer, allocator);
		deserializer.End();
	} catch (const OutOfMemoryException &) {
		throw;
	} catch (const std::exception &ex) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CHUNK_DESERIALIZE_FAILED", ex.what());
	}

	if (read_stream.Remaining() != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "TRAILING_PAYLOAD_BYTES",
		                    StringUtil::Format("Found %llu unexpected trailing bytes after DataChunk payload",
		                                       read_stream.Remaining()));
	}

	out_chunk.Destroy();
	out_chunk.Move(staged);
	out_header = header;
	return true;
}

bool DataChunkWireCodec::DecodeFrame(const vector<data_t> &frame_bytes, Allocator &allocator, DataChunk &out_chunk,
                                     DataChunkFrameHeader &out_header) {
	return DecodeFrame(frame_bytes.data(), frame_bytes.size(), allocator, out_chunk, out_header);
}

//===--------------------------------------------------------------------===//
// ExchangeChannel
//===--------------------------------------------------------------------===//

ExchangeChannel::ExchangeChannel(uint64_t credit_limit_bytes_p, optional_ptr<BufferManager> buffer_manager_p)
    : credit_limit_bytes(credit_limit_bytes_p), buffer_manager(buffer_manager_p) {
	if (credit_limit_bytes == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CREDIT_LIMIT",
		                    "credit_limit_bytes must be strictly positive");
	}
}

ExchangeChannel::~ExchangeChannel() {
	uint64_t freed_bytes = 0;
	{
		std::lock_guard<std::mutex> lock(mutex);
		freed_bytes = DrainQueueLocked();
	}
	if (buffer_manager && freed_bytes > 0) {
		buffer_manager->FreeReservedMemory(freed_bytes);
	}
}

uint64_t ExchangeChannel::DrainQueueLocked() {
	queue.clear();
	const uint64_t freed_bytes = in_flight_bytes;
	in_flight_bytes = 0;
	return freed_bytes;
}

void ExchangeChannel::WakeWaiters(vector<InterruptState> &waiters) {
	for (auto &waiter : waiters) {
		if (waiter.CanCallback()) {
			waiter.Callback();
		}
	}
}

PushStatus ExchangeChannel::CheckPushStateLocked(uint64_t frame_size, const InterruptState &producer_interrupt) {
	if (failed) {
		return PushStatus::FAILED;
	}
	if (closed || producer_finished) {
		return PushStatus::CLOSED;
	}
	if (in_flight_bytes > 0 &&
	    (in_flight_bytes >= credit_limit_bytes || frame_size > credit_limit_bytes - in_flight_bytes)) {
		if (producer_interrupt.CanCallback()) {
			producer_waiters.push_back(producer_interrupt);
		}
		producer_block_count++;
		return PushStatus::BLOCKED;
	}
	return PushStatus::ACCEPTED;
}

PushStatus ExchangeChannel::PushFrame(vector<data_t> frame_bytes, const InterruptState &producer_interrupt) {
	if (frame_bytes.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "EMPTY_EXCHANGE_FRAME",
		                    "Exchange frame payload must not be empty");
	}
	const uint64_t frame_size = static_cast<uint64_t>(frame_bytes.size());
	if (buffer_manager) {
		{
			std::lock_guard<std::mutex> lock(mutex);
			const PushStatus precheck = CheckPushStateLocked(frame_size, producer_interrupt);
			if (precheck != PushStatus::ACCEPTED) {
				return precheck;
			}
		}
		// Reserve strictly outside `mutex` to prevent lock-order inversions with BufferManager eviction/locks.
		buffer_manager->ReserveMemory(frame_size);
	}

	bool release_reservation = (buffer_manager != nullptr);
	PushStatus status = PushStatus::ACCEPTED;
	vector<InterruptState> consumers_to_wake;
	try {
		std::lock_guard<std::mutex> lock(mutex);
		status = CheckPushStateLocked(frame_size, producer_interrupt);
		if (status == PushStatus::ACCEPTED) {
			queue.push_back(std::move(frame_bytes));
			in_flight_bytes += frame_size;
			total_bytes_exchanged += frame_size;
			consumers_to_wake.swap(consumer_waiters);
			release_reservation = false;
		}
	} catch (...) {
		if (release_reservation) {
			buffer_manager->FreeReservedMemory(frame_size);
		}
		throw;
	}
	if (release_reservation) {
		buffer_manager->FreeReservedMemory(frame_size);
		return status;
	}
	if (status != PushStatus::ACCEPTED) {
		return status;
	}
	// Invoke callbacks outside `mutex` to prevent lock-order inversions with TaskScheduler/Executor.
	WakeWaiters(consumers_to_wake);
	return PushStatus::ACCEPTED;
}

void ExchangeChannel::FinishProducer() {
	vector<InterruptState> producers_to_wake;
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (producer_finished || closed || failed) {
			return;
		}
		producer_finished = true;
		producers_to_wake.swap(producer_waiters);
		consumers_to_wake.swap(consumer_waiters);
	}
	WakeWaiters(producers_to_wake);
	WakeWaiters(consumers_to_wake);
}

PopStatus ExchangeChannel::PopChunk(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader &out_header,
                                    const InterruptState &consumer_interrupt) {
	vector<data_t> frame;
	uint64_t frame_size = 0;
	vector<InterruptState> producers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (failed) {
			ThrowRemoteError(failure_reason, "CHANNEL_FAILED");
		}
		if (queue.empty()) {
			if (producer_finished || closed) {
				return PopStatus::FINISHED;
			}
			if (consumer_interrupt.CanCallback()) {
				consumer_waiters.push_back(consumer_interrupt);
			}
			consumer_block_count++;
			return PopStatus::BLOCKED;
		}
		frame = std::move(queue.front());
		queue.pop_front();
		frame_size = static_cast<uint64_t>(frame.size());
		D_ASSERT(in_flight_bytes >= frame_size);
		in_flight_bytes -= frame_size;
		producers_to_wake.swap(producer_waiters);
	}
	if (buffer_manager && frame_size > 0) {
		buffer_manager->FreeReservedMemory(frame_size);
	}
	WakeWaiters(producers_to_wake);

	const bool has_data = DataChunkWireCodec::DecodeFrame(frame, allocator, out_chunk, out_header);
	return has_data ? PopStatus::CHUNK : PopStatus::FINISHED;
}

void ExchangeChannel::Fail(const string &reason) {
	uint64_t freed_bytes = 0;
	vector<InterruptState> producers_to_wake;
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (!failed) {
			failed = true;
			failure_reason = reason.empty() ? "exchange channel failed" : reason;
		}
		freed_bytes = DrainQueueLocked();
		producers_to_wake.swap(producer_waiters);
		consumers_to_wake.swap(consumer_waiters);
	}
	if (buffer_manager && freed_bytes > 0) {
		buffer_manager->FreeReservedMemory(freed_bytes);
	}
	WakeWaiters(producers_to_wake);
	WakeWaiters(consumers_to_wake);
}

void ExchangeChannel::Close() {
	uint64_t freed_bytes = 0;
	vector<InterruptState> producers_to_wake;
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		closed = true;
		freed_bytes = DrainQueueLocked();
		producers_to_wake.swap(producer_waiters);
		consumers_to_wake.swap(consumer_waiters);
	}
	if (buffer_manager && freed_bytes > 0) {
		buffer_manager->FreeReservedMemory(freed_bytes);
	}
	WakeWaiters(producers_to_wake);
	WakeWaiters(consumers_to_wake);
}

uint64_t ExchangeChannel::CreditLimitBytes() const {
	return credit_limit_bytes;
}

uint64_t ExchangeChannel::InFlightBytes() const {
	std::lock_guard<std::mutex> lock(mutex);
	return in_flight_bytes;
}

uint64_t ExchangeChannel::TotalBytesExchanged() const {
	std::lock_guard<std::mutex> lock(mutex);
	return total_bytes_exchanged;
}

uint64_t ExchangeChannel::ProducerBlockCount() const {
	std::lock_guard<std::mutex> lock(mutex);
	return producer_block_count;
}

uint64_t ExchangeChannel::ConsumerBlockCount() const {
	std::lock_guard<std::mutex> lock(mutex);
	return consumer_block_count;
}

bool ExchangeChannel::IsFailed() const {
	std::lock_guard<std::mutex> lock(mutex);
	return failed;
}

bool ExchangeChannel::IsClosed() const {
	std::lock_guard<std::mutex> lock(mutex);
	return closed;
}

bool ExchangeChannel::IsProducerFinished() const {
	std::lock_guard<std::mutex> lock(mutex);
	return producer_finished;
}

string ExchangeChannel::FailureReason() const {
	std::lock_guard<std::mutex> lock(mutex);
	return failure_reason;
}

//===--------------------------------------------------------------------===//
// SharedSpoolSegmentWriter, SharedSpoolSegmentReader & SharedSpoolExchange
//===--------------------------------------------------------------------===//

void SharedSpoolExchange::ValidateQueryId(const string &query_id) {
	if (query_id.empty() || query_id == "." || query_id == ".." || StringUtil::Contains(query_id, "..")) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_SPOOL_QUERY_ID",
		                    "query_id must be a non-empty single path component without traversal segments");
	}
	for (const char c : query_id) {
		const unsigned char uc = static_cast<unsigned char>(c);
		if (uc < 0x20U || uc == 0x7FU || c == '/' || c == '\\' || c == ':') {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_SPOOL_QUERY_ID",
			                    "query_id contains forbidden control, separator, or drive characters");
		}
	}
}

string SharedSpoolExchange::BuildQueryDirectoryPath(const string &spool_uri, const string &query_id) {
	if (spool_uri.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
		                    "spool_uri must not be empty");
	}
	ValidateQueryId(query_id);
	string base = spool_uri;
	while (base.size() > 1 && base.back() == '/') {
		base.pop_back();
	}
	return base + "/" + query_id;
}

string SharedSpoolExchange::BuildSegmentPath(const string &spool_uri, const string &query_id, uint32_t exchange_id,
                                             uint32_t partition_id) {
	const auto dir = BuildQueryDirectoryPath(spool_uri, query_id);
	return StringUtil::Format("%s/ex_%u_p_%u.dskseg", dir, exchange_id, partition_id);
}

SharedSpoolSegmentWriter::SharedSpoolSegmentWriter(FileSystem &fs_p, const string &spool_uri, const string &query_id,
                                                   uint32_t exchange_id_p, uint32_t partition_id_p, bool compressed_p,
                                                   uint64_t max_frame_bytes_p)
    : fs(fs_p), exchange_id(exchange_id_p), partition_id(partition_id_p), compressed(compressed_p),
      max_frame_bytes(max_frame_bytes_p) {
	const auto query_dir = SharedSpoolExchange::BuildQueryDirectoryPath(spool_uri, query_id);
	segment_path = SharedSpoolExchange::BuildSegmentPath(spool_uri, query_id, exchange_id, partition_id);
	fs.CreateDirectoriesRecursive(query_dir);
	if (!FileSystem::IsRemoteFile(segment_path)) {
		// Stage local/POSIX writes into a unique temp file opened exclusively so concurrent writers cannot
		// clobber each other or expose an unsealed segment before atomic MoveFile publication.
		staging_path = MakeUniqueStagingPath(segment_path);
		file_handle = fs.OpenFile(staging_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
		                                            FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
	} else {
		file_handle = fs.OpenFile(segment_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	}
	running_digest = InitSpoolDigest(exchange_id, partition_id);
}

SharedSpoolSegmentWriter::~SharedSpoolSegmentWriter() {
	if (file_handle) {
		try {
			file_handle->AbortWrite();
		} catch (...) {
		}
		file_handle.reset();
	}
	if (!sealed && !staging_path.empty()) {
		try {
			fs.TryRemoveFile(staging_path);
		} catch (...) {
		}
	}
}

void SharedSpoolSegmentWriter::AppendChunk(const DataChunk &chunk, optional_idx batch_index) {
	if (sealed) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SEGMENT_ALREADY_SEALED",
		                    "Cannot append chunk to already sealed spool segment '" + segment_path + "'");
	}
	if (!file_handle) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SEGMENT_NOT_OPEN",
		                    "Cannot append chunk to closed spool segment '" + segment_path + "'");
	}
	auto frames = DataChunkWireCodec::EncodeFrames(chunk, exchange_id, partition_id, next_seq_no, batch_index,
	                                               compressed, max_frame_bytes);
	for (auto &frame : frames) {
		std::array<data_t, 4> len_buf {};
		WriteLeU32(len_buf.data(), static_cast<uint32_t>(frame.size()));
		WriteExact(*file_handle, len_buf.data(), len_buf.size());
		WriteExact(*file_handle, frame.data(), frame.size());

		running_digest = ChainSpoolDigest(running_digest, frame.data(), frame.size());
		frame_count++;
		body_bytes += 4ULL + static_cast<uint64_t>(frame.size());
	}
}

SpoolSegmentSealInfo SharedSpoolSegmentWriter::SealSegment() {
	if (sealed) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SEGMENT_ALREADY_SEALED",
		                    "Spool segment '" + segment_path + "' is already sealed");
	}
	if (!file_handle) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SEGMENT_NOT_OPEN",
		                    "Spool segment '" + segment_path + "' handle is no longer open");
	}
	const string final_digest = FinalizeSpoolDigest(running_digest, frame_count, body_bytes);
	D_ASSERT(final_digest.size() == SharedSpoolExchange::SPOOL_DIGEST_HEX_BYTES);

	std::array<data_t, SharedSpoolExchange::SPOOL_TRAILER_BYTES> trailer {};
	WriteLeU32(trailer.data() + 0, SharedSpoolExchange::SPOOL_TRAILER_MAGIC);
	WriteLeU32(trailer.data() + 4, SharedSpoolExchange::SPOOL_TRAILER_VERSION);
	WriteLeU64(trailer.data() + 8, frame_count);
	WriteLeU64(trailer.data() + 16, body_bytes);
	std::memcpy(trailer.data() + 24, final_digest.data(), SharedSpoolExchange::SPOOL_DIGEST_HEX_BYTES);
	WriteLeU32(trailer.data() + 24 + SharedSpoolExchange::SPOOL_DIGEST_HEX_BYTES,
	           SharedSpoolExchange::SPOOL_TRAILER_END_MAGIC);

	// Take ownership into a local handle so `file_handle` is null even if Sync/Close/MoveFile throws,
	// preventing double-close in `~SharedSpoolSegmentWriter()`.
	auto handle = std::move(file_handle);
	bool close_attempted = false;
	try {
		WriteExact(*handle, trailer.data(), trailer.size());
		handle->Sync();
		close_attempted = true;
		handle->Close();
		handle.reset();
		if (!staging_path.empty()) {
			fs.MoveFile(staging_path, segment_path);
		}
	} catch (...) {
		if (handle) {
			if (!close_attempted) {
				try {
					handle->AbortWrite();
				} catch (...) {
				}
			}
			handle.reset();
		}
		if (!staging_path.empty()) {
			try {
				fs.TryRemoveFile(staging_path);
			} catch (...) {
			}
		}
		throw;
	}
	sealed = true;

	SpoolSegmentSealInfo info;
	info.segment_path = segment_path;
	info.exchange_id = exchange_id;
	info.partition_id = partition_id;
	info.frame_count = frame_count;
	info.body_bytes = body_bytes;
	info.total_bytes = body_bytes + SharedSpoolExchange::SPOOL_TRAILER_BYTES;
	info.segment_digest_hex = final_digest;
	return info;
}

SharedSpoolSegmentReader::SharedSpoolSegmentReader(FileSystem &fs, const string &segment_path_p,
                                                   uint32_t expected_exchange_id_p, uint32_t expected_partition_id_p,
                                                   const string &expected_digest_hex, uint64_t max_frame_bytes_p)
    : segment_path(segment_path_p), expected_exchange_id(expected_exchange_id_p),
      expected_partition_id(expected_partition_id_p), max_frame_bytes(max_frame_bytes_p) {
	if (!fs.FileExists(segment_path)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_MISSING",
		                    "Spool segment does not exist: '" + segment_path + "'");
	}
	file_handle = fs.OpenFile(segment_path, FileFlags::FILE_FLAGS_READ);
	const int64_t raw_file_size = fs.GetFileSize(*file_handle);
	if (raw_file_size < static_cast<int64_t>(SharedSpoolExchange::SPOOL_TRAILER_BYTES)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_TRUNCATED",
		                    "Spool segment is smaller than integrity trailer: '" + segment_path + "'");
	}

	const uint64_t file_size = static_cast<uint64_t>(raw_file_size);
	const uint64_t trailer_offset = file_size - SharedSpoolExchange::SPOOL_TRAILER_BYTES;
	std::array<data_t, SharedSpoolExchange::SPOOL_TRAILER_BYTES> trailer {};
	file_handle->Seek(trailer_offset);
	ReadExact(*file_handle, trailer.data(), trailer.size());

	const uint32_t magic = ReadLeU32(trailer.data() + 0);
	const uint32_t version = ReadLeU32(trailer.data() + 4);
	declared_frames = ReadLeU64(trailer.data() + 8);
	declared_body_bytes = ReadLeU64(trailer.data() + 16);
	trailer_digest.assign(reinterpret_cast<const char *>(trailer.data() + 24),
	                      SharedSpoolExchange::SPOOL_DIGEST_HEX_BYTES);
	const uint32_t end_magic = ReadLeU32(trailer.data() + 24 + SharedSpoolExchange::SPOOL_DIGEST_HEX_BYTES);

	if (magic != SharedSpoolExchange::SPOOL_TRAILER_MAGIC || version != SharedSpoolExchange::SPOOL_TRAILER_VERSION ||
	    end_magic != SharedSpoolExchange::SPOOL_TRAILER_END_MAGIC) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_UNSEALED_OR_CORRUPT",
		                    "Spool segment trailer magic or version is invalid: '" + segment_path + "'");
	}
	if (declared_body_bytes != trailer_offset) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_SIZE_MISMATCH",
		                    StringUtil::Format("Spool segment declared %llu body bytes but file contains %llu",
		                                       declared_body_bytes, trailer_offset));
	}
	if (!expected_digest_hex.empty() && trailer_digest != expected_digest_hex) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_DIGEST_MISMATCH",
		                    "Spool segment trailer digest does not match expected sealed digest");
	}

	file_handle->Seek(0);
	running_digest = InitSpoolDigest(expected_exchange_id, expected_partition_id);
}

SharedSpoolSegmentReader::~SharedSpoolSegmentReader() {
	CloseHandleNoThrow();
	scratch_buffer.Reset();
}

void SharedSpoolSegmentReader::CloseHandleNoThrow() {
	if (file_handle) {
		try {
			file_handle->Close();
		} catch (...) {
		}
		file_handle.reset();
	}
}

bool SharedSpoolSegmentReader::NextChunk(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader *out_header) {
	if (finished) {
		return false;
	}
	if (offset >= declared_body_bytes) {
		scratch_buffer.Reset();
		CloseHandleNoThrow();
		if (actual_frames != declared_frames) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_COUNT_MISMATCH",
			                    StringUtil::Format("Spool segment declared %llu frames but decoded %llu",
			                                       declared_frames, actual_frames));
		}
		const string actual_digest = FinalizeSpoolDigest(running_digest, actual_frames, declared_body_bytes);
		if (actual_digest != trailer_digest) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_DIGEST_MISMATCH",
			                    "Spool segment computed digest does not match integrity trailer");
		}
		finished = true;
		return false;
	}

	try {
		if (!file_handle) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_READER_CLOSED",
			                    "Spool segment reader is closed: '" + segment_path + "'");
		}
		if (declared_body_bytes - offset < 4ULL) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_TRUNCATED",
			                    "Truncated frame length prefix in spool segment '" + segment_path + "'");
		}
		std::array<data_t, 4> len_buf {};
		ReadExact(*file_handle, len_buf.data(), len_buf.size());
		const uint32_t frame_len = ReadLeU32(len_buf.data());
		if (frame_len == 0 || static_cast<uint64_t>(frame_len) > max_frame_bytes) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_TOO_LARGE",
			    StringUtil::Format("Spool frame length %u is invalid or exceeds max_frame_bytes %llu in '%s'",
			                       frame_len, max_frame_bytes, segment_path));
		}
		if (frame_len < DATA_CHUNK_FRAME_HEADER_BYTES ||
		    static_cast<uint64_t>(frame_len) > declared_body_bytes - offset - 4ULL) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_TRUNCATED",
			                    "Invalid or truncated frame length in spool segment '" + segment_path + "'");
		}

		// Reuse an Allocator-tracked scratch buffer instead of untracked std::vector allocations.
		if (!scratch_buffer.IsSet() || scratch_buffer.GetAllocator().get() != &allocator ||
		    scratch_buffer.GetSize() < frame_len) {
			scratch_buffer.Reset();
			scratch_buffer = allocator.Allocate(frame_len);
		}
		ReadExact(*file_handle, scratch_buffer.get(), frame_len);

		DataChunk staged;
		DataChunkFrameHeader header;
		const bool has_data =
		    DataChunkWireCodec::DecodeFrame(scratch_buffer.get(), frame_len, allocator, staged, header);
		if (!has_data || header.exchange_id != expected_exchange_id || header.partition_id != expected_partition_id ||
		    header.sequence_no != actual_frames) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_IDENTITY_MISMATCH",
			                    "Spool frame exchange_id, partition_id, or sequence_no does not match segment");
		}

		running_digest = ChainSpoolDigest(running_digest, scratch_buffer.get(), frame_len);
		offset += 4ULL + static_cast<uint64_t>(frame_len);
		actual_frames++;
		out_chunk.Destroy();
		out_chunk.Move(staged);
		if (out_header) {
			*out_header = header;
		}
		return true;
	} catch (...) {
		scratch_buffer.Reset();
		CloseHandleNoThrow();
		throw;
	}
}

unique_ptr<SharedSpoolSegmentWriter> SharedSpoolExchange::CreateWriter(FileSystem &fs, const string &spool_uri,
                                                                       const string &query_id, uint32_t exchange_id,
                                                                       uint32_t partition_id, bool compressed,
                                                                       uint64_t max_frame_bytes) {
	return make_uniq<SharedSpoolSegmentWriter>(fs, spool_uri, query_id, exchange_id, partition_id, compressed,
	                                           max_frame_bytes);
}

vector<unique_ptr<DataChunk>> SharedSpoolExchange::ReadSegment(FileSystem &fs, const string &segment_path,
                                                               Allocator &allocator, uint32_t expected_exchange_id,
                                                               uint32_t expected_partition_id,
                                                               const string &expected_digest_hex,
                                                               vector<DataChunkFrameHeader> *out_headers,
                                                               uint64_t max_frame_bytes) {
	SharedSpoolSegmentReader reader(fs, segment_path, expected_exchange_id, expected_partition_id, expected_digest_hex,
	                                max_frame_bytes);
	vector<unique_ptr<DataChunk>> chunks;
	vector<DataChunkFrameHeader> staged_headers;
	while (true) {
		auto chunk = make_uniq<DataChunk>();
		DataChunkFrameHeader header;
		if (!reader.NextChunk(allocator, *chunk, out_headers ? &header : nullptr)) {
			break;
		}
		chunks.push_back(std::move(chunk));
		if (out_headers) {
			staged_headers.push_back(header);
		}
	}
	// Commit headers only after frame count and SHA-256 trailer digest verification succeed.
	if (out_headers && !staged_headers.empty()) {
		out_headers->insert(out_headers->end(), staged_headers.begin(), staged_headers.end());
	}
	return chunks;
}

void SharedSpoolExchange::CleanupQuerySpool(FileSystem &fs, const string &spool_uri, const string &query_id) {
	const auto query_dir = BuildQueryDirectoryPath(spool_uri, query_id);
	if (fs.DirectoryExists(query_dir)) {
		fs.RemoveDirectory(query_dir);
	}
}

} // namespace duckskein
} // namespace duckdb
