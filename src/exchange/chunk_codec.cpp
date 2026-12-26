#include "duckskein/exchange/chunk_codec.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/common/error.hpp"
#include "lz4.hpp"

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t CODEC_HEADER_BYTES = ChunkCodec::HEADER_BYTES + sizeof(uint8_t);
constexpr idx_t LZ4_HEADER_BYTES = CODEC_HEADER_BYTES + sizeof(uint32_t);

[[noreturn]] void ThrowMalformed(const string &detail) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_ROWS", detail);
}

// A slice would not do: DuckDB serializes the whole child vector of a list, also for a part of its rows.
unique_ptr<DataChunk> CopyRows(const DataChunk &chunk, idx_t begin, idx_t end, Allocator &allocator) {
	auto result = make_uniq<DataChunk>();
	result->Initialize(allocator, chunk.GetTypes(), end - begin);
	chunk.Copy(*result, *FlatVector::IncrementalSelectionVector(), end, begin);
	return result;
}

shared_ptr<MemoryStream> TryCompressLZ4(uint32_t exchange, uint32_t rows, const MemoryStream &raw_stream,
                                        Allocator &allocator) {
	static_assert(ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES <= static_cast<idx_t>(LZ4_MAX_INPUT_SIZE),
	              "MAX_UNCOMPRESSED_CHUNK_BYTES must fit in LZ4 input size");
	const idx_t raw_bytes = raw_stream.GetPosition() - CODEC_HEADER_BYTES;
	if (raw_bytes < ChunkCodec::MIN_LZ4_BYTES || raw_bytes > ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES) {
		return nullptr;
	}
	// Cap destination capacity so LZ4 aborts early unless compression yields >= 10% net wire reduction.
	const idx_t max_dst = raw_bytes * 9 / 10 - sizeof(uint32_t) - 1;
	auto compressed_buf = allocator.Allocate(max_dst);
	const int compressed_size = duckskein_lz4::LZ4_compress_default(
	    const_char_ptr_cast(raw_stream.GetData() + CODEC_HEADER_BYTES), char_ptr_cast(compressed_buf.get()),
	    static_cast<int>(raw_bytes), static_cast<int>(max_dst));
	if (compressed_size <= 0) {
		return nullptr;
	}
	const idx_t compressed_bytes = static_cast<idx_t>(compressed_size);
	auto lz4_stream = make_shared_ptr<MemoryStream>(allocator, NextPowerOfTwo(LZ4_HEADER_BYTES + compressed_bytes));
	lz4_stream->Write(exchange);
	lz4_stream->Write(rows);
	lz4_stream->Write(ChunkCodec::CODEC_LZ4);
	lz4_stream->Write(NumericCast<uint32_t>(raw_bytes));
	lz4_stream->WriteData(compressed_buf.get(), compressed_bytes);
	return lz4_stream;
}

} // namespace

vector<shared_ptr<const MemoryStream>> ChunkCodec::Encode(uint32_t exchange, const DataChunk &chunk, bool compressed,
                                                          Allocator &allocator, idx_t max_message_bytes) {
	vector<shared_ptr<const MemoryStream>> result;
	auto stream = make_shared_ptr<MemoryStream>(allocator);
	const auto rows = NumericCast<uint32_t>(chunk.size());
	stream->Write(exchange);
	stream->Write(rows);
	stream->Write(CODEC_RAW);
	BinarySerializer serializer(*stream);
	serializer.Begin();
	serializer.WriteList(100, "columns", chunk.ColumnCount(), [&](Serializer::List &list, idx_t column) {
		// Serializing may change the form of a vector.
		Vector vector(chunk.data[column].GetType());
		vector.Reference(chunk.data[column]);
		list.WriteObject([&](Serializer &object) { vector.Serialize(object, compressed); });
	});
	serializer.End();
	if (compressed) {
		if (auto lz4_stream = TryCompressLZ4(exchange, rows, *stream, allocator)) {
			stream = std::move(lz4_stream);
		}
	}
	if (stream->GetPosition() <= max_message_bytes || chunk.size() <= 1) {
		result.push_back(std::move(stream));
		return result;
	}
	stream.reset();
	const idx_t middle = chunk.size() / 2;
	for (const auto &half : {CopyRows(chunk, 0, middle, allocator), CopyRows(chunk, middle, chunk.size(), allocator)}) {
		for (auto &message : Encode(exchange, *half, compressed, allocator, max_message_bytes)) {
			result.push_back(std::move(message));
		}
	}
	return result;
}

uint32_t ChunkCodec::DecodeExchange(const_data_ptr_t message, idx_t size) {
	if (size < sizeof(uint32_t)) {
		ThrowMalformed("the message is too short");
	}
	return Load<uint32_t>(message);
}

idx_t ChunkCodec::DecodeRowCount(const_data_ptr_t message, idx_t size) {
	if (size < HEADER_BYTES) {
		ThrowMalformed("the message is too short");
	}
	return Load<uint32_t>(message + sizeof(uint32_t));
}

void ChunkCodec::DecodeRows(const_data_ptr_t message, idx_t size, const vector<LogicalType> &types, DataChunk &result,
                            Allocator &allocator) {
	const auto rows = DecodeRowCount(message, size);
	if (rows > STANDARD_VECTOR_SIZE) {
		ThrowMalformed("too many rows");
	}
	if (size <= HEADER_BYTES) {
		ThrowMalformed("the message is too short");
	}
	const auto codec = message[HEADER_BYTES];
	AllocatedData uncompressed;
	const_data_ptr_t payload_ptr = nullptr;
	idx_t payload_size = 0;
	if (codec == CODEC_RAW) {
		payload_ptr = message + CODEC_HEADER_BYTES;
		payload_size = size - CODEC_HEADER_BYTES;
	} else if (codec == CODEC_LZ4) {
		if (size <= LZ4_HEADER_BYTES) {
			ThrowMalformed("truncated compressed rows");
		}
		const auto uncompressed_size = Load<uint32_t>(message + CODEC_HEADER_BYTES);
		const idx_t compressed_size = size - LZ4_HEADER_BYTES;
		if (uncompressed_size == 0 || uncompressed_size > MAX_UNCOMPRESSED_CHUNK_BYTES ||
		    compressed_size > static_cast<idx_t>(NumericLimits<int32_t>::Maximum())) {
			ThrowMalformed("invalid compressed rows header");
		}
		uncompressed = allocator.Allocate(uncompressed_size);
		const int decompressed = duckskein_lz4::LZ4_decompress_safe(
		    const_char_ptr_cast(message + LZ4_HEADER_BYTES), char_ptr_cast(uncompressed.get()),
		    static_cast<int>(compressed_size), static_cast<int>(uncompressed_size));
		if (decompressed < 0 || static_cast<idx_t>(decompressed) != uncompressed_size) {
			ThrowMalformed("corrupted compressed rows");
		}
		payload_ptr = uncompressed.get();
		payload_size = uncompressed_size;
	} else {
		ThrowMalformed("unknown chunk compression codec");
	}
	BytesReadStream stream(payload_ptr, payload_size);
	try {
		BinaryDeserializer deserializer(stream);
		deserializer.SetMaxNestingLevel(MAX_WIRE_NESTING_LEVEL);
		deserializer.Begin();
		result.Initialize(allocator, types);
		idx_t columns = 0;
		deserializer.ReadList(100, "columns", [&](Deserializer::List &list, idx_t column) {
			if (column >= types.size()) {
				throw SerializationException("too many columns");
			}
			list.ReadObject([&](Deserializer &object) { result.data[column].Deserialize(object, rows); });
			columns++;
		});
		if (columns != types.size()) {
			throw SerializationException("too few columns");
		}
		result.SetChildCardinality(rows);
		deserializer.End();
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		// The loadable extension has a class of its own for this exception, so it cannot be caught by its class.
		if (error.Type() == ExceptionType::OUT_OF_MEMORY) {
			throw;
		}
		ThrowMalformed(error.RawMessage());
	}
	if (stream.Remaining() != 0) {
		ThrowMalformed("unexpected bytes after the rows");
	}
}

} // namespace duckskein
} // namespace duckdb
