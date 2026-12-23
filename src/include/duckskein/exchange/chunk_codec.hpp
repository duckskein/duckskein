#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"

namespace duckdb {
namespace duckskein {

// Rows in the serialization format of DuckDB, behind the number of the exchange that they belong to. Their types are
// not part of the message, since the plan has told them to both sides.
struct ChunkCodec {
	static constexpr idx_t HEADER_BYTES = sizeof(uint32_t);
	// Rows that need more are divided into several messages. A single row cannot be divided.
	static constexpr idx_t MAX_MESSAGE_BYTES = 64ULL * 1024ULL * 1024ULL;

	static vector<shared_ptr<const MemoryStream>> Encode(uint32_t exchange, const DataChunk &chunk, bool compressed,
	                                                     Allocator &allocator,
	                                                     idx_t max_message_bytes = MAX_MESSAGE_BYTES);

	static uint32_t DecodeExchange(const_data_ptr_t message, idx_t size);
	// Fails if the message, which comes from another process, does not hold exactly one chunk.
	static void DecodeRows(const_data_ptr_t message, idx_t size, const vector<LogicalType> &types, DataChunk &result,
	                       Allocator &allocator = Allocator::DefaultAllocator());
};

} // namespace duckskein
} // namespace duckdb
