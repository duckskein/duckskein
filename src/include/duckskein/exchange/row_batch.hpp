#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include <functional>

namespace duckdb {
namespace duckskein {

// The rows of one thread for one destination, which wait until there are enough of them for a message.
class RowBatch {
public:
	// Strings and nested values can have any size. A batch with more bytes than this is sent, however few rows it has.
	static constexpr idx_t MAX_BYTES = 1024ULL * 1024ULL;

	// Sends the rows and leaves the chunk empty, or takes it.
	using send_t = std::function<void(unique_ptr<DataChunk> &rows)>;

	RowBatch(Allocator &allocator, const vector<LogicalType> &types);

	// Chooses how many rows starting at `offset` in `chunk` fit within `max_bytes` of logical expanded row data
	// (accounting for CONSTANT_VECTOR, DICTIONARY_VECTOR, and skewed FLAT_VECTOR rows). Always returns >= 1 when
	// `offset < chunk.size()`.
	static idx_t ChooseCreditStepRows(const DataChunk &chunk, idx_t offset, idx_t max_bytes = MAX_BYTES);

	// Appends up to `count` selected rows from `chunk`, returning the number of rows consumed. When
	// `stop_after_flush` is true, returns immediately after the first Flush(send) so callers can re-acquire exchange
	// credit before routing any remaining rows.
	idx_t Append(const DataChunk &chunk, const SelectionVector &rows, idx_t count, const send_t &send,
	             bool stop_after_flush = false);
	void Flush(const send_t &send);
	bool HasPending() const {
		return batch && batch->size() > 0;
	}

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
	// Accumulated logical expanded bytes of rows appended since the last Flush (tracks aliased strings/lists whose
	// GetAllocationSize() stays small on the batch while expanding on the wire).
	idx_t logical_bytes = 0;
	idx_t rows_sent = 0;
};

} // namespace duckskein
} // namespace duckdb
