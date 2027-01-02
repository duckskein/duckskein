#include "duckskein/exchange/row_batch.hpp"

#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/fsst_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/shredded_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

namespace {

// How many rows with variable-sized values are appended before the size is checked (shrunk adaptively for wide rows).
constexpr idx_t ROWS_PER_CHECK = 256;
constexpr idx_t MAX_EMPTY_BYTES = 256ULL * 1024ULL;
constexpr idx_t FAST_CHUNK_BYTES = 64ULL * 1024ULL;

idx_t SaturatingAdd(idx_t a, idx_t b, idx_t cap = MAX_EMPTY_BYTES) {
	const auto capped = MinValue(b, cap);
	return a >= cap - capped ? cap : a + capped;
}

// Fixed-slot bytes allocated and serialized for a single row of `type` even when the outer entry is NULL
// (VectorArrayBuffer, VectorStructBuffer, and Vector::Serialize always allocate/serialize full fixed child slots).
idx_t GetFixedSlotRowBytes(const LogicalType &type, idx_t cap, idx_t depth = 0) {
	if (depth > 32) {
		return cap;
	}
	const auto physical = type.InternalType();
	if (physical == PhysicalType::ARRAY) {
		const idx_t array_size = ArrayType::GetSize(type);
		const idx_t child_bytes = GetFixedSlotRowBytes(ArrayType::GetChildType(type), cap, depth + 1);
		return (child_bytes > 0 && array_size > cap / child_bytes) ? cap : array_size * child_bytes;
	}
	if (physical == PhysicalType::STRUCT) {
		idx_t total = 1;
		for (const auto &child : StructType::GetChildTypes(type)) {
			total = SaturatingAdd(total, GetFixedSlotRowBytes(child.second, cap, depth + 1), cap);
			if (total >= cap) {
				break;
			}
		}
		return total;
	}
	if (physical == PhysicalType::LIST) {
		return MinValue<idx_t>(sizeof(list_entry_t), cap);
	}
	return MinValue<idx_t>(MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL), cap);
}

// Estimates the logical materialized bytes of a single row `row_idx` in `vec`, saturating at `cap` so deeply nested or
// wide values exit in O(1) once they exceed the slice budget.
idx_t EstimateExpandedRowBytes(const Vector &vec, idx_t row_idx, idx_t cap, idx_t depth = 0) {
	if (depth > 32) {
		return cap;
	}
	const auto vtype = vec.GetVectorType();
	if (vtype == VectorType::DICTIONARY_VECTOR) {
		const auto &sel = DictionaryVector::SelVector(vec);
		return EstimateExpandedRowBytes(DictionaryVector::Child(vec), sel.get_index(row_idx), cap, depth + 1);
	}
	if (vtype == VectorType::SHREDDED_VECTOR) {
		const idx_t unshred =
		    EstimateExpandedRowBytes(ShreddedVector::GetUnshreddedVector(vec), row_idx, cap, depth + 1);
		return SaturatingAdd(
		    unshred, EstimateExpandedRowBytes(ShreddedVector::GetShreddedVector(vec), row_idx, cap, depth + 1), cap);
	}
	if (vtype == VectorType::FSST_VECTOR) {
		if (!FSSTVector::Validity(vec).RowIsValid(row_idx)) {
			return 1;
		}
		const idx_t comp_len = FSSTVector::GetCompressedData(vec)[row_idx].GetSize();
		// FSST expands each compressed byte by at most 8 bytes when flattened/copied.
		const idx_t expanded = comp_len > cap / 8 ? cap : comp_len * 8;
		return SaturatingAdd(sizeof(string_t), expanded, cap);
	}
	const auto physical = vec.GetType().InternalType();
	if (vtype == VectorType::SEQUENCE_VECTOR) {
		return MinValue<idx_t>(GetTypeIdSize(physical), cap);
	}
	const bool is_const = vtype == VectorType::CONSTANT_VECTOR;
	if (is_const) {
		if (ConstantVector::IsNull(vec)) {
			return GetFixedSlotRowBytes(vec.GetType(), cap, depth);
		}
		row_idx = 0;
	} else if (vtype == VectorType::FLAT_VECTOR) {
		if (!FlatVector::Validity(vec).RowIsValid(row_idx)) {
			return GetFixedSlotRowBytes(vec.GetType(), cap, depth);
		}
	} else {
		return MinValue<idx_t>(GetTypeIdSize(physical), cap);
	}

	switch (physical) {
	case PhysicalType::VARCHAR: {
		const auto *data = is_const ? ConstantVector::GetData<string_t>(vec) : FlatVector::GetData<string_t>(vec);
		return SaturatingAdd(sizeof(string_t), data[row_idx].GetSize(), cap);
	}
	case PhysicalType::LIST: {
		const auto *entries =
		    is_const ? ConstantVector::GetData<list_entry_t>(vec) : FlatVector::GetData<list_entry_t>(vec);
		const auto entry = entries[row_idx];
		const auto &child = ListVector::GetChild(vec);
		const auto child_physical = child.GetType().InternalType();
		if (TypeIsConstantSize(child_physical)) {
			const idx_t elem_size = MaxValue<idx_t>(GetTypeIdSize(child_physical), 1ULL);
			const idx_t list_bytes = entry.length > cap / elem_size ? cap : entry.length * elem_size;
			return SaturatingAdd(sizeof(list_entry_t), list_bytes, cap);
		}
		idx_t total = sizeof(list_entry_t);
		for (idx_t k = 0; k < entry.length && total < cap; k++) {
			total = SaturatingAdd(total, EstimateExpandedRowBytes(child, entry.offset + k, cap, depth + 1), cap);
		}
		return total;
	}
	case PhysicalType::STRUCT: {
		idx_t total = 1;
		for (const auto &child : StructVector::GetEntries(vec)) {
			total = SaturatingAdd(total, EstimateExpandedRowBytes(child, row_idx, cap, depth + 1), cap);
			if (total >= cap) {
				break;
			}
		}
		return total;
	}
	case PhysicalType::ARRAY: {
		const auto array_size = ArrayType::GetSize(vec.GetType());
		const auto &child = ArrayVector::GetChild(vec);
		const auto child_physical = child.GetType().InternalType();
		if (TypeIsConstantSize(child_physical)) {
			const idx_t elem_size = MaxValue<idx_t>(GetTypeIdSize(child_physical), 1ULL);
			return array_size > cap / elem_size ? cap : array_size * elem_size;
		}
		idx_t total = 1;
		const idx_t base = row_idx * array_size;
		for (idx_t k = 0; k < array_size && total < cap; k++) {
			total = SaturatingAdd(total, EstimateExpandedRowBytes(child, base + k, cap, depth + 1), cap);
		}
		return total;
	}
	default:
		return MinValue<idx_t>(MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL), cap);
	}
}

// Accumulates per-row materialized bytes for compact/aliased/sliced vectors (CONSTANT, SEQUENCE, STRUCT-of-constants,
// wide sliced FLAT schemas) into `acc_row_bytes` and returns true immediately if `vec` may expand past `row_budget`.
bool AccumulateExpandedChunkCheck(const Vector &vec, idx_t chunk_size, idx_t max_bytes, idx_t row_budget,
                                  idx_t &acc_row_bytes, idx_t depth = 0) {
	if (depth > 32) {
		return true;
	}
	const auto vtype = vec.GetVectorType();
	const auto physical = vec.GetType().InternalType();
	if (vtype == VectorType::CONSTANT_VECTOR) {
		acc_row_bytes = SaturatingAdd(acc_row_bytes, EstimateExpandedRowBytes(vec, 0, max_bytes, depth), max_bytes);
		return chunk_size > 0 && acc_row_bytes > row_budget;
	}
	if (vtype == VectorType::SEQUENCE_VECTOR) {
		acc_row_bytes = SaturatingAdd(acc_row_bytes, MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL), max_bytes);
		return chunk_size > 0 && acc_row_bytes > row_budget;
	}
	if (vtype == VectorType::DICTIONARY_VECTOR) {
		if (TypeIsConstantSize(physical)) {
			acc_row_bytes = SaturatingAdd(acc_row_bytes, MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL), max_bytes);
			return chunk_size > 0 && acc_row_bytes > row_budget;
		}
		return true;
	}
	if (vtype == VectorType::FSST_VECTOR) {
		return true;
	}
	if (vtype == VectorType::SHREDDED_VECTOR) {
		return AccumulateExpandedChunkCheck(ShreddedVector::GetUnshreddedVector(vec), chunk_size, max_bytes, row_budget,
		                                    acc_row_bytes, depth + 1) ||
		       AccumulateExpandedChunkCheck(ShreddedVector::GetShreddedVector(vec), chunk_size, max_bytes, row_budget,
		                                    acc_row_bytes, depth + 1);
	}
	if (vtype == VectorType::FLAT_VECTOR && physical == PhysicalType::VARCHAR) {
		// Scan string_t lengths directly so zero-copy vectors whose strings live in external scan/sort state
		// (ColumnDataCollection::Scan, TupleDataCollection::Scan, auxiliary holders) are always detected accurately
		// while short/inline VARCHAR chunks still take the fast path.
		const auto *strings = FlatVector::GetData<string_t>(vec);
		const auto &validity = FlatVector::Validity(vec);
		const idx_t total_budget = max_bytes / 4;
		idx_t total_bytes = 0;
		const bool no_nulls = validity.CannotHaveNull();
		for (idx_t r = 0; r < chunk_size; r++) {
			const idx_t len = (no_nulls || validity.RowIsValid(r)) ? strings[r].GetSize() : 0;
			total_bytes = SaturatingAdd(total_bytes, sizeof(string_t) + len, total_budget + 1);
			if (total_bytes > total_budget) {
				return true;
			}
		}
		const idx_t avg_bytes = chunk_size > 0 ? (total_bytes + chunk_size - 1) / chunk_size : sizeof(string_t);
		acc_row_bytes = SaturatingAdd(acc_row_bytes, avg_bytes, max_bytes);
		return chunk_size > 0 && acc_row_bytes > row_budget;
	}
	if (physical == PhysicalType::STRUCT) {
		acc_row_bytes = SaturatingAdd(acc_row_bytes, 1, max_bytes);
		if (chunk_size > 0 && acc_row_bytes > row_budget) {
			return true;
		}
		for (const auto &child : StructVector::GetEntries(vec)) {
			if (AccumulateExpandedChunkCheck(child, chunk_size, max_bytes, row_budget, acc_row_bytes, depth + 1)) {
				return true;
			}
		}
		return false;
	}
	if (physical == PhysicalType::LIST) {
		// Non-empty flat LIST vectors can alias the same large child slice across many rows (e.g. CASE).
		if (vtype == VectorType::FLAT_VECTOR && ListVector::GetListSize(vec) > 0) {
			return true;
		}
		acc_row_bytes = SaturatingAdd(acc_row_bytes, sizeof(list_entry_t), max_bytes);
		return chunk_size > 0 && acc_row_bytes > row_budget;
	}
	if (physical == PhysicalType::ARRAY) {
		const idx_t array_size = ArrayType::GetSize(vec.GetType());
		const auto &child = ArrayVector::GetChild(vec);
		const auto child_physical = child.GetType().InternalType();
		if (TypeIsConstantSize(child_physical)) {
			const idx_t elem_size = MaxValue<idx_t>(GetTypeIdSize(child_physical), 1ULL);
			const idx_t arr_bytes = array_size > max_bytes / elem_size ? max_bytes : array_size * elem_size;
			acc_row_bytes = SaturatingAdd(acc_row_bytes, arr_bytes, max_bytes);
			return chunk_size > 0 && acc_row_bytes > row_budget;
		}
		if (array_size == 0 || chunk_size > NumericLimits<idx_t>::Maximum() / array_size) {
			return array_size > 0;
		}
		idx_t child_acc = 0;
		const idx_t child_budget = row_budget / array_size;
		if (AccumulateExpandedChunkCheck(child, chunk_size * array_size, max_bytes, child_budget, child_acc,
		                                 depth + 1)) {
			return true;
		}
		const idx_t arr_bytes =
		    (child_acc > 0 && array_size > max_bytes / child_acc) ? max_bytes : array_size * child_acc;
		acc_row_bytes = SaturatingAdd(acc_row_bytes, arr_bytes, max_bytes);
		return chunk_size > 0 && acc_row_bytes > row_budget;
	}
	acc_row_bytes = SaturatingAdd(acc_row_bytes, MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL), max_bytes);
	return chunk_size > 0 && acc_row_bytes > row_budget;
}

bool ChunkNeedsRowSizing(const DataChunk &chunk, idx_t max_bytes, idx_t min_rows = 0) {
	if (chunk.GetAllocationSize() > MinValue<idx_t>(FAST_CHUNK_BYTES, max_bytes / 4)) {
		return true;
	}
	const idx_t effective_rows = MaxValue<idx_t>(chunk.size(), min_rows);
	const idx_t row_budget = effective_rows > 0 ? (max_bytes / 4) / effective_rows : max_bytes;
	idx_t acc_row_bytes = 0;
	for (idx_t col = 0; col < chunk.ColumnCount(); col++) {
		if (AccumulateExpandedChunkCheck(chunk.data[col], chunk.size(), max_bytes, row_budget, acc_row_bytes)) {
			return true;
		}
	}
	return false;
}

idx_t ChooseSelectedStepRows(const DataChunk &chunk, const SelectionVector &indexes, idx_t done, idx_t count,
                             idx_t max_bytes, idx_t row_limit, idx_t *out_bytes = nullptr, bool allow_zero = false) {
	const idx_t remaining = MinValue<idx_t>(count - done, row_limit);
	if (remaining == 0 || (!out_bytes && (remaining == 1 || !ChunkNeedsRowSizing(chunk, max_bytes)))) {
		return remaining;
	}
	const idx_t cap = MaxValue<idx_t>(max_bytes, 1ULL);
	const idx_t row_cap = cap < NumericLimits<idx_t>::Maximum() ? cap + 1 : cap;
	idx_t acc_bytes = 0;
	idx_t step = 0;
	for (; step < remaining; step++) {
		const idx_t row_idx = indexes.get_index(done + step);
		idx_t row_bytes = 0;
		for (idx_t col = 0; col < chunk.ColumnCount(); col++) {
			row_bytes = SaturatingAdd(row_bytes, EstimateExpandedRowBytes(chunk.data[col], row_idx, row_cap), row_cap);
			if (row_bytes >= row_cap) {
				break;
			}
		}
		if ((step > 0 || allow_zero) && row_bytes > cap - acc_bytes) {
			// Cannot fit the next row within `cap`, so report `cap` to trigger an immediate flush of the full batch.
			acc_bytes = cap;
			break;
		}
		acc_bytes = SaturatingAdd(acc_bytes, row_bytes, cap);
		if (acc_bytes >= cap) {
			step++;
			break;
		}
	}
	if (out_bytes) {
		*out_bytes = acc_bytes;
	}
	return allow_zero ? step : MaxValue<idx_t>(step, 1ULL);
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
		bytes = SaturatingAdd(bytes, 1);
		for (const auto &child : StructType::GetChildTypes(type)) {
			bytes = SaturatingAdd(bytes, GetRowBytes(child.second));
		}
	}
	return bytes;
}

// Every thread has a batch for every consumer. So a table with hundreds of columns or with long arrays gets batches
// with fewer rows.
idx_t GetCapacity(const vector<LogicalType> &types) {
	constexpr idx_t MIN_ROWS = 1;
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

idx_t RowBatch::ChooseCreditStepRows(const DataChunk &chunk, idx_t offset, idx_t max_bytes) {
	if (offset >= chunk.size()) {
		return 0;
	}
	static const auto ALL_ROWS = SelectionVector::Incremental(STANDARD_VECTOR_SIZE);
	return ChooseSelectedStepRows(chunk, ALL_ROWS, offset, chunk.size(), max_bytes, chunk.size() - offset);
}

// The first batches are small: the consumer may only want a few rows, and stop the stage once it has them.
bool RowBatch::IsFull() const {
	return batch->size() >= MinValue(rows_sent, capacity) || logical_bytes >= MAX_BYTES ||
	       batch->GetAllocationSize() - empty_bytes >= MAX_BYTES;
}

idx_t RowBatch::Append(const DataChunk &chunk, const SelectionVector &rows, idx_t count, const send_t &send,
                       bool stop_after_flush) {
	static const auto ALL_ROWS = SelectionVector::Incremental(STANDARD_VECTOR_SIZE);
	SelectionVector indexes(rows.IsSet() ? rows : ALL_ROWS);
	const bool check_row_sizing = !has_constant_size && count > 0 && ChunkNeedsRowSizing(chunk, MAX_BYTES, capacity);
	idx_t done = 0;
	while (done < count) {
		if (!batch) {
			batch = make_uniq<DataChunk>();
			batch->Initialize(allocator, types, capacity);
			empty_bytes = batch->GetAllocationSize();
			logical_bytes = 0;
		}
		auto step = MinValue(count - done, capacity - batch->size());
		idx_t step_bytes = 0;
		if (!has_constant_size) {
			if (check_row_sizing) {
				const idx_t alloc_used =
				    batch->GetAllocationSize() > empty_bytes ? batch->GetAllocationSize() - empty_bytes : 0;
				const idx_t used_bytes = MaxValue(logical_bytes, alloc_used);
				const idx_t room_bytes = used_bytes < MAX_BYTES ? MAX_BYTES - used_bytes : 1;
				step = ChooseSelectedStepRows(chunk, indexes, done, count, room_bytes,
				                              MinValue<idx_t>(step, ROWS_PER_CHECK), &step_bytes, batch->size() > 0);
				if (step == 0) {
					Flush(send);
					if (stop_after_flush && done > 0) {
						return done;
					}
					continue;
				}
			} else {
				step = MinValue(step, ROWS_PER_CHECK);
			}
		}
		batch->Append(chunk, SelectionVector(indexes.data() + done, count - done), step);
		logical_bytes = SaturatingAdd(logical_bytes, step_bytes, MAX_BYTES);
		done += step;
		if (IsFull()) {
			Flush(send);
			if (stop_after_flush) {
				return done;
			}
		}
	}
	return done;
}

void RowBatch::Flush(const send_t &send) {
	logical_bytes = 0;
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
