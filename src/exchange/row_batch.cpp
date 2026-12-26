#include "duckskein/exchange/row_batch.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

namespace {

// Strings and nested values can have any size. A batch with more bytes than this is sent, however few rows it has.
constexpr idx_t MAX_BYTES = 1024ULL * 1024ULL;
// How many rows with such values are appended before the size is checked
constexpr idx_t ROWS_PER_CHECK = 256;
constexpr idx_t MAX_EMPTY_BYTES = 256ULL * 1024ULL;

idx_t SaturatingAdd(idx_t a, idx_t b) {
	const auto capped = MinValue(b, MAX_EMPTY_BYTES);
	return a >= MAX_EMPTY_BYTES - capped ? MAX_EMPTY_BYTES : a + capped;
}

// The bytes that a chunk allocates for each row, saturated at MAX_EMPTY_BYTES so nested arrays cannot overflow.
idx_t GetRowBytes(const LogicalType &type) {
	idx_t bytes = MinValue(GetTypeIdSize(type.InternalType()), MAX_EMPTY_BYTES);
	if (type.InternalType() == PhysicalType::ARRAY) {
		const auto size = ArrayType::GetSize(type);
		const auto child = GetRowBytes(ArrayType::GetChildType(type));
		bytes = (child > 0 && size > MAX_EMPTY_BYTES / child) ? MAX_EMPTY_BYTES : size * child;
	} else if (type.InternalType() == PhysicalType::LIST) {
		bytes = SaturatingAdd(bytes, GetRowBytes(ListType::GetChildType(type)));
	} else if (type.InternalType() == PhysicalType::STRUCT) {
		for (const auto &child : StructType::GetChildTypes(type)) {
			bytes = SaturatingAdd(bytes, GetRowBytes(child.second));
		}
	}
	return bytes;
}

// Every thread has a batch for every consumer. So a table with hundreds of columns or with long arrays gets batches
// with fewer rows.
idx_t GetCapacity(const vector<LogicalType> &types) {
	constexpr idx_t MIN_ROWS = 128;
	idx_t row_bytes = 1;
	for (const auto &type : types) {
		row_bytes = SaturatingAdd(row_bytes, GetRowBytes(type));
	}
	return MinValue<idx_t>(MaxValue(MAX_EMPTY_BYTES / row_bytes, MIN_ROWS), STANDARD_VECTOR_SIZE);
}

} // namespace

RowBatch::RowBatch(Allocator &allocator_p, const vector<LogicalType> &types_p)
    : allocator(allocator_p), types(types_p), capacity(GetCapacity(types)),
      has_constant_size(std::all_of(types.begin(), types.end(),
                                    [](const LogicalType &type) { return TypeIsConstantSize(type.InternalType()); })) {
}

// The first batches are small: the consumer may only want a few rows, and stop the stage once it has them.
bool RowBatch::IsFull() const {
	return batch->size() >= MinValue(rows_sent, capacity) || batch->GetAllocationSize() - empty_bytes >= MAX_BYTES;
}

void RowBatch::Append(const DataChunk &chunk, const SelectionVector &rows, idx_t count, const send_t &send) {
	static const auto ALL_ROWS = SelectionVector::Incremental(STANDARD_VECTOR_SIZE);
	SelectionVector indexes(rows.IsSet() ? rows : ALL_ROWS);
	for (idx_t done = 0; done < count;) {
		if (!batch) {
			batch = make_uniq<DataChunk>();
			batch->Initialize(allocator, types, capacity);
			empty_bytes = batch->GetAllocationSize();
		}
		auto step = MinValue(count - done, capacity - batch->size());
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
		// LIST/MAP buffers keep their peak capacity across Reset(); release oversized chunks so batching resumes.
		if (batch && batch->GetAllocationSize() - empty_bytes >= MAX_BYTES) {
			batch.reset();
		}
	}
}

} // namespace duckskein
} // namespace duckdb
