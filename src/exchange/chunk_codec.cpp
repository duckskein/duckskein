#include "duckskein/exchange/chunk_codec.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/common/error.hpp"

namespace duckdb {
namespace duckskein {

namespace {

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

} // namespace

vector<shared_ptr<const MemoryStream>> ChunkCodec::Encode(uint32_t exchange, const DataChunk &chunk, bool compressed,
                                                          Allocator &allocator, idx_t max_message_bytes) {
	vector<shared_ptr<const MemoryStream>> result;
	auto stream = make_shared_ptr<MemoryStream>(allocator);
	stream->Write(exchange);
	stream->Write(NumericCast<uint32_t>(chunk.size()));
	BinarySerializer serializer(*stream);
	serializer.Begin();
	serializer.WriteList(100, "columns", chunk.ColumnCount(), [&](Serializer::List &list, idx_t column) {
		// Serializing may change the form of a vector.
		Vector vector(chunk.data[column].GetType());
		vector.Reference(chunk.data[column]);
		list.WriteObject([&](Serializer &object) { vector.Serialize(object, compressed); });
	});
	serializer.End();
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
	BytesReadStream stream(message + HEADER_BYTES, size - HEADER_BYTES);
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
