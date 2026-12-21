#include "duckskein/exchange/native_chunk_exchange.hpp"

#include "duckskein/error.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string_util.hpp"

#include <array>
#include <cstring>

namespace duckdb {
namespace duckskein {

namespace {

// Read-only view over caller-owned bytes without copying or const_cast.
class ConstMemoryReadStream : public ReadStream {
public:
	ConstMemoryReadStream(const_data_ptr_t data_p, idx_t size_p) : data(data_p), size(size_p), position(0) {
	}

	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		ReadData(QueryContext(), buffer, read_size);
	}

	void ReadData(QueryContext, data_ptr_t buffer, idx_t read_size) override {
		if (read_size > size - position) {
			throw SerializationException("Failed to deserialize: not enough data in buffer to fulfill read request");
		}
		if (read_size > 0) {
			std::memcpy(buffer, data + position, read_size);
			position += read_size;
		}
	}

	idx_t Remaining() const {
		return size - position;
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t position;
};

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
	WriteLeU32(dst + 36, header.payload_crc32);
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
	header.payload_crc32 = ReadLeU32(src + 36);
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

} // namespace

//===--------------------------------------------------------------------===//
// DataChunkWireCodec
//===--------------------------------------------------------------------===//

uint32_t DataChunkWireCodec::ComputeCrc32(const data_t *data, idx_t len) {
	static const auto table = []() {
		std::array<uint32_t, 256> t {};
		for (uint32_t i = 0; i < 256; i++) {
			uint32_t c = i;
			for (int bit = 0; bit < 8; bit++) {
				c = (c & 1U) ? (0xEDB88320U ^ (c >> 1U)) : (c >> 1U);
			}
			t[i] = c;
		}
		return t;
	}();
	uint32_t crc = 0xFFFFFFFFU;
	for (idx_t i = 0; i < len; i++) {
		crc = table[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8U);
	}
	return crc ^ 0xFFFFFFFFU;
}

vector<data_t> DataChunkWireCodec::EncodeChunk(const DataChunk &chunk, uint32_t exchange_id, uint32_t partition_id,
                                               uint64_t seq_no, optional_idx batch_index, bool compressed,
                                               uint64_t max_frame_bytes) {
	if (chunk.ColumnCount() == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "EMPTY_CHUNK_SCHEMA",
		                    "Cannot encode a DataChunk with zero columns");
	}

	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	chunk.Serialize(serializer, compressed);
	serializer.End();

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
	header.payload_crc32 = ComputeCrc32(stream.GetData(), payload_size);

	vector<data_t> frame(static_cast<idx_t>(total_frame_bytes));
	EncodeFrameHeader(header, frame.data());
	if (payload_size > 0) {
		std::memcpy(frame.data() + DATA_CHUNK_FRAME_HEADER_BYTES, stream.GetData(), payload_size);
	}
	return frame;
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
	header.payload_crc32 = ComputeCrc32(nullptr, 0);

	vector<data_t> frame(DATA_CHUNK_FRAME_HEADER_BYTES);
	EncodeFrameHeader(header, frame.data());
	return frame;
}

bool DataChunkWireCodec::DecodeFrame(const vector<data_t> &frame_bytes, Allocator &allocator, DataChunk &out_chunk,
                                     DataChunkFrameHeader &out_header) {
	if (frame_bytes.size() < DATA_CHUNK_FRAME_HEADER_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "TRUNCATED_FRAME_HEADER",
		                    StringUtil::Format("Frame length %llu is smaller than header size %llu", frame_bytes.size(),
		                                       DATA_CHUNK_FRAME_HEADER_BYTES));
	}

	const auto header = DecodeFrameHeader(frame_bytes.data());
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

	const idx_t actual_payload_bytes = frame_bytes.size() - DATA_CHUNK_FRAME_HEADER_BYTES;
	if (actual_payload_bytes != static_cast<idx_t>(header.payload_bytes)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "FRAME_LENGTH_MISMATCH",
		                    StringUtil::Format("Header declared %u payload bytes but frame carries %llu",
		                                       header.payload_bytes, actual_payload_bytes));
	}

	const data_t *payload_ptr =
	    header.payload_bytes > 0 ? (frame_bytes.data() + DATA_CHUNK_FRAME_HEADER_BYTES) : nullptr;
	const uint32_t actual_crc = ComputeCrc32(payload_ptr, header.payload_bytes);
	if (actual_crc != header.payload_crc32) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "FRAME_CHECKSUM_MISMATCH",
		    StringUtil::Format("Expected CRC32 0x%08x but computed 0x%08x", header.payload_crc32, actual_crc));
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

	// Core Seam #6: deserialize strictly onto `allocator` so all chunk buffers are memory-accounted.
	ConstMemoryReadStream read_stream(payload_ptr, header.payload_bytes);
	BinaryDeserializer deserializer(read_stream);
	try {
		deserializer.Begin();
		out_chunk.Deserialize(deserializer, allocator);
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

	out_header = header;
	return true;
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
	std::lock_guard<std::mutex> lock(mutex);
	ReleaseQueueLocked();
}

void ExchangeChannel::ReleaseQueueLocked() {
	queue.clear();
	if (buffer_manager && in_flight_bytes > 0) {
		buffer_manager->FreeReservedMemory(in_flight_bytes);
	}
	in_flight_bytes = 0;
}

void ExchangeChannel::WakeWaiters(vector<InterruptState> &waiters) {
	for (auto &waiter : waiters) {
		if (waiter.CanCallback()) {
			waiter.Callback();
		}
	}
}

PushStatus ExchangeChannel::PushFrame(vector<data_t> frame_bytes, const InterruptState &producer_interrupt) {
	const uint64_t frame_size = static_cast<uint64_t>(frame_bytes.size());
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (failed) {
			return PushStatus::FAILED;
		}
		if (closed || producer_finished) {
			return PushStatus::CLOSED;
		}
		if (frame_size > credit_limit_bytes) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CREDIT_VIOLATION",
			                    StringUtil::Format("Single frame size %llu exceeds channel credit_limit_bytes %llu",
			                                       frame_size, credit_limit_bytes));
		}
		if (in_flight_bytes > 0 && in_flight_bytes + frame_size > credit_limit_bytes) {
			if (producer_interrupt.CanCallback()) {
				producer_waiters.push_back(producer_interrupt);
			}
			producer_block_count++;
			return PushStatus::BLOCKED;
		}
		if (buffer_manager && frame_size > 0) {
			// Reserve before mutating queue state so OOM leaves channel accounting untouched.
			buffer_manager->ReserveMemory(frame_size);
		}
		try {
			queue.push_back(std::move(frame_bytes));
		} catch (...) {
			if (buffer_manager && frame_size > 0) {
				buffer_manager->FreeReservedMemory(frame_size);
			}
			throw;
		}
		in_flight_bytes += frame_size;
		total_bytes_exchanged += frame_size;
		consumers_to_wake.swap(consumer_waiters);
	}
	// Invoke callbacks outside `mutex` to prevent lock-order inversions with TaskScheduler/Executor.
	WakeWaiters(consumers_to_wake);
	return PushStatus::ACCEPTED;
}

void ExchangeChannel::FinishProducer() {
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (producer_finished || closed || failed) {
			return;
		}
		producer_finished = true;
		consumers_to_wake.swap(consumer_waiters);
	}
	WakeWaiters(consumers_to_wake);
}

PopStatus ExchangeChannel::PopChunk(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader &out_header,
                                    const InterruptState &consumer_interrupt) {
	vector<data_t> frame;
	vector<InterruptState> producers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (failed) {
			const string reason = failure_reason;
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CHANNEL_FAILED", reason);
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
		const uint64_t frame_size = static_cast<uint64_t>(frame.size());
		D_ASSERT(in_flight_bytes >= frame_size);
		in_flight_bytes -= frame_size;
		if (buffer_manager && frame_size > 0) {
			buffer_manager->FreeReservedMemory(frame_size);
		}
		producers_to_wake.swap(producer_waiters);
	}
	WakeWaiters(producers_to_wake);

	const bool has_data = DataChunkWireCodec::DecodeFrame(frame, allocator, out_chunk, out_header);
	return has_data ? PopStatus::CHUNK : PopStatus::FINISHED;
}

void ExchangeChannel::Fail(const string &reason) {
	vector<InterruptState> producers_to_wake;
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		if (!failed) {
			failed = true;
			failure_reason = reason.empty() ? "exchange channel failed" : reason;
		}
		ReleaseQueueLocked();
		producers_to_wake.swap(producer_waiters);
		consumers_to_wake.swap(consumer_waiters);
	}
	WakeWaiters(producers_to_wake);
	WakeWaiters(consumers_to_wake);
}

void ExchangeChannel::Close() {
	vector<InterruptState> producers_to_wake;
	vector<InterruptState> consumers_to_wake;
	{
		std::lock_guard<std::mutex> lock(mutex);
		closed = true;
		ReleaseQueueLocked();
		producers_to_wake.swap(producer_waiters);
		consumers_to_wake.swap(consumer_waiters);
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

string ExchangeChannel::FailureReason() const {
	std::lock_guard<std::mutex> lock(mutex);
	return failure_reason;
}

//===--------------------------------------------------------------------===//
// SharedSpoolSegmentWriter & SharedSpoolExchange
//===--------------------------------------------------------------------===//

string SharedSpoolExchange::BuildQueryDirectoryPath(const string &spool_uri, const string &query_id) {
	if (spool_uri.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
		                    "spool_uri must not be empty");
	}
	if (query_id.empty() || StringUtil::Contains(query_id, "/") || StringUtil::Contains(query_id, "\\") ||
	    StringUtil::Contains(query_id, "..")) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SPOOL_QUERY_ID",
		                    "query_id must be non-empty and must not contain path separators or traversal segments");
	}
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
	file_handle = fs.OpenFile(segment_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	running_digest = InitSpoolDigest(exchange_id, partition_id);
}

SharedSpoolSegmentWriter::~SharedSpoolSegmentWriter() {
	if (file_handle) {
		file_handle->Close();
	}
}

void SharedSpoolSegmentWriter::AppendChunk(const DataChunk &chunk, optional_idx batch_index) {
	if (sealed) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SEGMENT_ALREADY_SEALED",
		                    "Cannot append chunk to already sealed spool segment '" + segment_path + "'");
	}
	auto frame = DataChunkWireCodec::EncodeChunk(chunk, exchange_id, partition_id, next_seq_no, batch_index, compressed,
	                                             max_frame_bytes);
	std::array<data_t, 4> len_buf {};
	WriteLeU32(len_buf.data(), static_cast<uint32_t>(frame.size()));
	WriteExact(*file_handle, len_buf.data(), len_buf.size());
	WriteExact(*file_handle, frame.data(), frame.size());

	running_digest = ChainSpoolDigest(running_digest, frame.data(), frame.size());
	next_seq_no++;
	frame_count++;
	body_bytes += 4ULL + static_cast<uint64_t>(frame.size());
}

SpoolSegmentSealInfo SharedSpoolSegmentWriter::SealSegment() {
	if (sealed) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SEGMENT_ALREADY_SEALED",
		                    "Spool segment '" + segment_path + "' is already sealed");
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

	WriteExact(*file_handle, trailer.data(), trailer.size());
	file_handle->Sync();
	file_handle->Close();
	file_handle.reset();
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
                                                               vector<DataChunkFrameHeader> *out_headers) {
	if (!fs.FileExists(segment_path)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_MISSING",
		                    "Spool segment does not exist: '" + segment_path + "'");
	}
	auto handle = fs.OpenFile(segment_path, FileFlags::FILE_FLAGS_READ);
	const int64_t raw_file_size = fs.GetFileSize(*handle);
	if (raw_file_size < static_cast<int64_t>(SPOOL_TRAILER_BYTES)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_TRUNCATED",
		                    "Spool segment is smaller than integrity trailer: '" + segment_path + "'");
	}

	const uint64_t file_size = static_cast<uint64_t>(raw_file_size);
	const uint64_t trailer_offset = file_size - SPOOL_TRAILER_BYTES;
	std::array<data_t, SPOOL_TRAILER_BYTES> trailer {};
	handle->Seek(trailer_offset);
	ReadExact(*handle, trailer.data(), trailer.size());

	const uint32_t magic = ReadLeU32(trailer.data() + 0);
	const uint32_t version = ReadLeU32(trailer.data() + 4);
	const uint64_t declared_frames = ReadLeU64(trailer.data() + 8);
	const uint64_t declared_body_bytes = ReadLeU64(trailer.data() + 16);
	const string trailer_digest(reinterpret_cast<const char *>(trailer.data() + 24), SPOOL_DIGEST_HEX_BYTES);
	const uint32_t end_magic = ReadLeU32(trailer.data() + 24 + SPOOL_DIGEST_HEX_BYTES);

	if (magic != SPOOL_TRAILER_MAGIC || version != SPOOL_TRAILER_VERSION || end_magic != SPOOL_TRAILER_END_MAGIC) {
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

	handle->Seek(0);
	string running_digest = InitSpoolDigest(expected_exchange_id, expected_partition_id);
	vector<unique_ptr<DataChunk>> chunks;
	uint64_t offset = 0;
	uint64_t actual_frames = 0;

	while (offset < declared_body_bytes) {
		if (declared_body_bytes - offset < 4ULL) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_TRUNCATED",
			                    "Truncated frame length prefix in spool segment '" + segment_path + "'");
		}
		std::array<data_t, 4> len_buf {};
		ReadExact(*handle, len_buf.data(), len_buf.size());
		const uint32_t frame_len = ReadLeU32(len_buf.data());
		if (frame_len < DATA_CHUNK_FRAME_HEADER_BYTES ||
		    static_cast<uint64_t>(frame_len) > declared_body_bytes - offset - 4ULL) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_TRUNCATED",
			                    "Invalid or truncated frame length in spool segment '" + segment_path + "'");
		}

		vector<data_t> frame(frame_len);
		ReadExact(*handle, frame.data(), frame.size());
		running_digest = ChainSpoolDigest(running_digest, frame.data(), frame.size());

		auto chunk = make_uniq<DataChunk>();
		DataChunkFrameHeader header;
		const bool has_data = DataChunkWireCodec::DecodeFrame(frame, allocator, *chunk, header);
		if (!has_data || header.exchange_id != expected_exchange_id || header.partition_id != expected_partition_id ||
		    header.sequence_no != actual_frames) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_IDENTITY_MISMATCH",
			                    "Spool frame exchange_id, partition_id, or sequence_no does not match segment");
		}

		chunks.push_back(std::move(chunk));
		if (out_headers) {
			out_headers->push_back(header);
		}
		offset += 4ULL + static_cast<uint64_t>(frame_len);
		actual_frames++;
	}

	if (actual_frames != declared_frames) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FRAME_COUNT_MISMATCH",
		    StringUtil::Format("Spool segment declared %llu frames but decoded %llu", declared_frames, actual_frames));
	}

	const string actual_digest = FinalizeSpoolDigest(running_digest, actual_frames, declared_body_bytes);
	if (actual_digest != trailer_digest) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_SEGMENT_DIGEST_MISMATCH",
		                    "Spool segment computed digest does not match integrity trailer");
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
