#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include <functional>

namespace duckdb {
namespace duckskein {

// The rows of one thread for one destination, which wait until there are enough of them for a message.
class RowBatch {
public:
	// Sends the rows and leaves the chunk empty, or takes it.
	using send_t = std::function<void(unique_ptr<DataChunk> &rows)>;

	RowBatch(Allocator &allocator, const vector<LogicalType> &types);

	void Append(const DataChunk &chunk, const SelectionVector &rows, idx_t count, const send_t &send);
	void Flush(const send_t &send);

private:
	bool IsFull() const;

	Allocator &allocator;
	const vector<LogicalType> &types;
	// How many rows fit into a batch
	const idx_t capacity;
	const bool has_constant_size;
	unique_ptr<DataChunk> batch;
	// The memory of a batch without rows
	idx_t empty_bytes = 0;
	idx_t rows_sent = 0;
};

} // namespace duckskein
} // namespace duckdb
