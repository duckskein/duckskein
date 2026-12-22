#include "duckskein/exchange/row_batch.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

namespace {

// Strings and nested values can have any size. A batch with more bytes than this is sent, however few rows it has.
constexpr idx_t MAX_BYTES = 1024ULL * 1024ULL;
// How many rows with such values are appended before the size is checked
constexpr idx_t ROWS_PER_CHECK = 256;

} // namespace

RowBatch::RowBatch(Allocator &allocator_p, const vector<LogicalType> &types_p)
    : allocator(allocator_p), types(types_p),
      has_constant_size(std::all_of(types.begin(), types.end(),
                                    [](const LogicalType &type) { return TypeIsConstantSize(type.InternalType()); })) {
}

// The first batches are small: the consumer may only want a few rows, and stop the stage once it has them.
bool RowBatch::IsFull() const {
	return batch->size() >= MinValue<idx_t>(rows_sent, STANDARD_VECTOR_SIZE) ||
	       batch->GetAllocationSize() - empty_bytes >= MAX_BYTES;
}

void RowBatch::Append(const DataChunk &chunk, const SelectionVector &rows, idx_t count, const send_t &send) {
	static const auto ALL_ROWS = SelectionVector::Incremental(STANDARD_VECTOR_SIZE);
	SelectionVector indexes(rows.IsSet() ? rows : ALL_ROWS);
	for (idx_t done = 0; done < count;) {
		if (!batch) {
			batch = make_uniq<DataChunk>();
			batch->Initialize(allocator, types);
			empty_bytes = batch->GetAllocationSize();
		}
		auto step = MinValue<idx_t>(count - done, STANDARD_VECTOR_SIZE - batch->size());
		if (!has_constant_size) {
			step = MinValue(step, ROWS_PER_CHECK);
		}
		batch->Append(chunk, SelectionVector(indexes.data() + done, count - done), step);
		done += step;
		if (IsFull()) {
			Flush(send);
		}
	}
}

void RowBatch::Flush(const send_t &send) {
	if (batch && batch->size() > 0) {
		rows_sent += batch->size();
		send(batch);
	}
}

} // namespace duckskein
} // namespace duckdb
