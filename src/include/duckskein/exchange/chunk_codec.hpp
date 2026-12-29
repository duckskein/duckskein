#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"

namespace duckdb {
namespace duckskein {

// The number of an exchange, the number of rows, and the rows in the serialization format of DuckDB. Their types are
// not part of the message, since the plan has told them to both sides.
struct ChunkCodec {
	static constexpr idx_t HEADER_BYTES = 2 * sizeof(uint32_t);
	static constexpr uint8_t CODEC_RAW = 0;
	static constexpr uint8_t CODEC_LZ4 = 1;
	// Minimum serialized payload size to attempt LZ4 block compression.
	static constexpr idx_t MIN_LZ4_BYTES = 1024;
	// Upper bound on a single decompressed chunk payload to reject malicious frames before allocation.
	static constexpr idx_t MAX_UNCOMPRESSED_CHUNK_BYTES = 256ULL * 1024ULL * 1024ULL;
	// Rows that need more are divided into several messages. A single row cannot be divided.
	static constexpr idx_t MAX_MESSAGE_BYTES = 64ULL * 1024ULL * 1024ULL;

	static vector<shared_ptr<const MemoryStream>> Encode(uint32_t exchange, const DataChunk &chunk, bool compressed,
	                                                     Allocator &allocator,
	                                                     idx_t max_message_bytes = MAX_MESSAGE_BYTES);

	// All messages about an exchange start with its number.
	static uint32_t DecodeExchange(const_data_ptr_t message, idx_t size);
	static idx_t DecodeRowCount(const_data_ptr_t message, idx_t size);
	// Fails if the message, which comes from another process, does not hold exactly one chunk.
	static void DecodeRows(const_data_ptr_t message, idx_t size, const vector<LogicalType> &types, DataChunk &result,
	                       Allocator &allocator = Allocator::DefaultAllocator());
};

} // namespace duckskein
} // namespace duckdb
