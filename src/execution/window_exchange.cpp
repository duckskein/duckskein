#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckskein/planning/snapshot_scan.hpp"
#include "duckskein/execution/window_exchange.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/aggregate_operators.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/exchange/row_batch.hpp"

#include <cstring>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_HALO_ROWS = 100000;
constexpr idx_t MAX_HALO_CHUNK_SPLIT_BYTES = 16ULL * 1024ULL * 1024ULL;
constexpr idx_t MAX_HALO_EXPRS = 256;
constexpr idx_t MAX_HALO_EXPR_BYTES = 64ULL * 1024ULL;
constexpr idx_t MAX_HALO_SORT_KEY_BYTES = 1024;
constexpr idx_t MAX_PATCH_OPS = 1024;
constexpr idx_t MAX_I64_IDX = static_cast<idx_t>(NumericLimits<int64_t>::Maximum());

void ValidateHaloSortKey(bool present, const string &key, const char *label) {
	if (!present) {
		if (!key.empty()) {
			throw SerializationException("unexpected %s sort key when absent", label);
		}
		return;
	}
	if (key.size() > MAX_HALO_SORT_KEY_BYTES) {
		throw SerializationException("window halo %s sort key exceeds limit", label);
	}
}

void ValidateNonNullInt64(const Vector &vec, idx_t count) {
	const auto vals = vec.Values<int64_t>();
	if (!vals.CanHaveNull()) {
		return;
	}
	for (idx_t r = 0; r < count; r++) {
		if (!vals[r].IsValid()) {
			throw SerializationException("window patch stage produced NULL value");
		}
	}
}

idx_t ExpectedAggValueCount(const WindowPatchSpec &spec) {
	idx_t expected = 0;
	for (const auto &op : spec.ops) {
		if (op.kind == WindowPatchKind::RUNNING_COUNT || op.kind == WindowPatchKind::RUNNING_SUM ||
		    op.kind == WindowPatchKind::RUNNING_MIN || op.kind == WindowPatchKind::RUNNING_MAX) {
			expected += 1;
		} else if (op.kind == WindowPatchKind::RUNNING_AVG) {
			expected += 2;
		}
	}
	return expected;
}

// Exact NTILE bucket formula matching DuckDB's WindowNtileExecutor::GetData.
// Caller must validate 0 < total_rows <= INT64_MAX, requested_buckets >= 1, and global_row_idx < total_rows.
int64_t ComputeNtileBucket(idx_t global_row_idx, idx_t total_rows, int64_t requested_buckets) {
	const auto n_total = static_cast<int64_t>(total_rows);
	const int64_t n_param = MinValue<int64_t>(requested_buckets, n_total);
	const int64_t n_size = n_total / n_param;
	const int64_t n_large = n_total - n_param * n_size;
	const int64_t i_small = n_large * (n_size + 1);
	const auto adjusted_idx = static_cast<int64_t>(global_row_idx);
	if (adjusted_idx < i_small) {
		return 1 + adjusted_idx / (n_size + 1);
	}
	return 1 + n_large + (adjusted_idx - i_small) / n_size;
}

hugeint_t AddHugeintChecked(hugeint_t lhs, hugeint_t rhs) {
	hugeint_t out;
	if (!TryAddOperator::Operation(lhs, rhs, out)) {
		throw OutOfRangeException("Overflow in addition of HUGEINT");
	}
	return out;
}

hugeint_t AddDecimalChecked(hugeint_t lhs, hugeint_t rhs, uint8_t width) {
	const auto sum = AddHugeintChecked(lhs, rhs);
	const auto &limit = Hugeint::POWERS_OF_TEN[width];
	if (sum >= limit || sum <= -limit) {
		throw OutOfRangeException("Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(%d)", width);
	}
	return sum;
}

uhugeint_t AddUhugeintChecked(uhugeint_t lhs, uhugeint_t rhs) {
	uhugeint_t out;
	if (!TryAddOperator::Operation(lhs, rhs, out)) {
		throw OutOfRangeException("Overflow in addition of UHUGEINT");
	}
	return out;
}

int64_t AddInt64Checked(int64_t lhs, int64_t rhs) {
	int64_t out;
	if (!TryAddOperator::Operation(lhs, rhs, out)) {
		throw OutOfRangeException("Overflow in addition of BIGINT");
	}
	return out;
}

void ValidateDecimalWireValue(const Value &val, const LogicalType &type) {
	if (val.IsNull() || type.id() != LogicalTypeId::DECIMAL) {
		return;
	}
	const auto width = DecimalType::GetWidth(type);
	if (width > Decimal::MAX_WIDTH_DECIMAL) {
		throw SerializationException("invalid DECIMAL width in window patch");
	}
	const auto raw = HugeIntValue::Get(val);
	const auto &limit = Hugeint::POWERS_OF_TEN[width];
	if (raw >= limit || raw <= -limit) {
		throw SerializationException("DECIMAL value out of range for DECIMAL(%d)", width);
	}
}

Value CombineSumValue(const Value &lhs, const Value &rhs, const LogicalType &type) {
	if (lhs.IsNull()) {
		return rhs;
	}
	if (rhs.IsNull()) {
		return lhs;
	}
	switch (type.id()) {
	case LogicalTypeId::BIGINT:
		return Value::BIGINT(AddInt64Checked(BigIntValue::Get(lhs), BigIntValue::Get(rhs)));
	case LogicalTypeId::HUGEINT:
		return Value::HUGEINT(AddHugeintChecked(HugeIntValue::Get(lhs), HugeIntValue::Get(rhs)));
	case LogicalTypeId::UHUGEINT:
		return Value::UHUGEINT(AddUhugeintChecked(UhugeIntValue::Get(lhs), UhugeIntValue::Get(rhs)));
	case LogicalTypeId::DOUBLE:
		return Value::DOUBLE(DoubleValue::Get(lhs) + DoubleValue::Get(rhs));
	case LogicalTypeId::DECIMAL: {
		const auto width = DecimalType::GetWidth(type);
		const auto scale = DecimalType::GetScale(type);
		const auto sum = AddDecimalChecked(HugeIntValue::Get(lhs), HugeIntValue::Get(rhs), width);
		return Value::DECIMAL(sum, width, scale);
	}
	default:
		throw InternalException("Unsupported type for running SUM patch: %s", type.ToString());
	}
}

Value CombineMinMaxValue(const Value &lhs, const Value &rhs, bool is_min) {
	if (lhs.IsNull()) {
		return rhs;
	}
	if (rhs.IsNull()) {
		return lhs;
	}
	if (lhs.type().id() == LogicalTypeId::FLOAT) {
		const float l = FloatValue::Get(lhs);
		const float r = FloatValue::Get(rhs);
		return Value::FLOAT(is_min ? Min::Operation<float>(l, r) : Max::Operation<float>(l, r));
	}
	if (lhs.type().id() == LogicalTypeId::DOUBLE) {
		const double l = DoubleValue::Get(lhs);
		const double r = DoubleValue::Get(rhs);
		return Value::DOUBLE(is_min ? Min::Operation<double>(l, r) : Max::Operation<double>(l, r));
	}
	return is_min ? (rhs < lhs ? rhs : lhs) : (lhs < rhs ? rhs : lhs);
}

void PatchRunningSumVector(const Vector &local_vec, const Value &prefix, const LogicalType &type, idx_t count,
                           Vector &out) {
	if (prefix.IsNull()) {
		out.Reference(local_vec);
		return;
	}
	switch (type.id()) {
	case LogicalTypeId::BIGINT: {
		const auto pref = BigIntValue::Get(prefix);
		const auto vals = local_vec.Values<int64_t>();
		auto writer = FlatVector::Writer<int64_t>(out, count);
		for (idx_t i = 0; i < count; i++) {
			const auto entry = vals[i];
			writer.WriteValue(entry.IsValid() ? AddInt64Checked(pref, entry.GetValue()) : pref);
		}
		break;
	}
	case LogicalTypeId::HUGEINT: {
		const auto pref = HugeIntValue::Get(prefix);
		const auto vals = local_vec.Values<hugeint_t>();
		auto writer = FlatVector::Writer<hugeint_t>(out, count);
		for (idx_t i = 0; i < count; i++) {
			const auto entry = vals[i];
			writer.WriteValue(entry.IsValid() ? AddHugeintChecked(pref, entry.GetValue()) : pref);
		}
		break;
	}
	case LogicalTypeId::DECIMAL: {
		const auto width = DecimalType::GetWidth(type);
		const auto pref = HugeIntValue::Get(prefix);
		const auto vals = local_vec.Values<hugeint_t>();
		auto writer = FlatVector::Writer<hugeint_t>(out, count);
		for (idx_t i = 0; i < count; i++) {
			const auto entry = vals[i];
			writer.WriteValue(entry.IsValid() ? AddDecimalChecked(pref, entry.GetValue(), width) : pref);
		}
		break;
	}
	case LogicalTypeId::UHUGEINT: {
		const auto pref = UhugeIntValue::Get(prefix);
		const auto vals = local_vec.Values<uhugeint_t>();
		auto writer = FlatVector::Writer<uhugeint_t>(out, count);
		for (idx_t i = 0; i < count; i++) {
			const auto entry = vals[i];
			writer.WriteValue(entry.IsValid() ? AddUhugeintChecked(pref, entry.GetValue()) : pref);
		}
		break;
	}
	case LogicalTypeId::DOUBLE: {
		const auto pref = DoubleValue::Get(prefix);
		const auto vals = local_vec.Values<double>();
		auto writer = FlatVector::Writer<double>(out, count);
		for (idx_t i = 0; i < count; i++) {
			const auto entry = vals[i];
			writer.WriteValue(entry.IsValid() ? pref + entry.GetValue() : pref);
		}
		break;
	}
	default:
		throw InternalException("Unsupported type for running SUM patch: %s", type.ToString());
	}
}

template <class T, class ADD_FN, class DIV_FN>
void PatchRunningAvgTyped(const Vector &local_sum, const Vector &local_cnt, const Value &prefix_sum, int64_t prefix_cnt,
                          idx_t count, Vector &out, T prefix_val, ADD_FN &&add_fn, DIV_FN &&div_fn) {
	const bool has_pref = !prefix_sum.IsNull();
	const auto sum_vals = local_sum.Values<T>();
	const auto cnt_vals = local_cnt.Values<int64_t>();
	auto writer = FlatVector::Writer<double>(out, count);
	for (idx_t i = 0; i < count; i++) {
		const auto centry = cnt_vals[i];
		const int64_t lcnt = centry.IsValid() ? centry.GetValue() : 0;
		if (lcnt < 0) {
			throw SerializationException("negative running avg count");
		}
		const int64_t total_cnt = AddInt64Checked(prefix_cnt, lcnt);
		if (total_cnt == 0) {
			writer.WriteNull();
			continue;
		}
		const auto sentry = sum_vals[i];
		T total_sum;
		if (has_pref && sentry.IsValid()) {
			total_sum = add_fn(prefix_val, sentry.GetValue());
		} else if (has_pref) {
			total_sum = prefix_val;
		} else if (sentry.IsValid()) {
			total_sum = sentry.GetValue();
		} else {
			throw SerializationException("running avg has non-zero count with NULL sum");
		}
		writer.WriteValue(div_fn(total_sum, total_cnt));
	}
}

void PatchRunningAvgVector(const Vector &local_sum, const Vector &local_cnt, const Value &prefix_sum,
                           int64_t prefix_cnt, const LogicalType &sum_type, idx_t count, Vector &out) {
	switch (sum_type.id()) {
	case LogicalTypeId::BIGINT: {
		const int64_t pref = prefix_sum.IsNull() ? 0 : BigIntValue::Get(prefix_sum);
		PatchRunningAvgTyped<int64_t>(
		    local_sum, local_cnt, prefix_sum, prefix_cnt, count, out, pref, AddInt64Checked,
		    [](int64_t s, int64_t c) { return static_cast<double>(s) / static_cast<double>(c); });
		break;
	}
	case LogicalTypeId::HUGEINT: {
		const hugeint_t pref = prefix_sum.IsNull() ? hugeint_t(0) : HugeIntValue::Get(prefix_sum);
		PatchRunningAvgTyped<hugeint_t>(local_sum, local_cnt, prefix_sum, prefix_cnt, count, out, pref,
		                                AddHugeintChecked, [](hugeint_t s, int64_t c) {
			                                return static_cast<double>(Hugeint::Cast<long double>(s) /
			                                                           static_cast<long double>(c));
		                                });
		break;
	}
	case LogicalTypeId::DECIMAL: {
		const auto width = DecimalType::GetWidth(sum_type);
		const auto scale = DecimalType::GetScale(sum_type);
		// Match DuckDB's BindDecimalAvg / IntegerAverageOperationHugeint exact divisor calculation.
		const double scale_factor = Hugeint::Cast<double>(Hugeint::POWERS_OF_TEN[scale]);
		const hugeint_t pref = prefix_sum.IsNull() ? hugeint_t(0) : HugeIntValue::Get(prefix_sum);
		PatchRunningAvgTyped<hugeint_t>(
		    local_sum, local_cnt, prefix_sum, prefix_cnt, count, out, pref,
		    [width](hugeint_t a, hugeint_t b) { return AddDecimalChecked(a, b, width); },
		    [scale_factor](hugeint_t s, int64_t c) {
			    const long double divisor = static_cast<long double>(c) * static_cast<long double>(scale_factor);
			    return static_cast<double>(Hugeint::Cast<long double>(s) / divisor);
		    });
		break;
	}
	case LogicalTypeId::UHUGEINT: {
		const uhugeint_t pref = prefix_sum.IsNull() ? uhugeint_t(0) : UhugeIntValue::Get(prefix_sum);
		PatchRunningAvgTyped<uhugeint_t>(
		    local_sum, local_cnt, prefix_sum, prefix_cnt, count, out, pref, AddUhugeintChecked,
		    [](uhugeint_t s, int64_t c) { return Uhugeint::Cast<double>(s) / static_cast<double>(c); });
		break;
	}
	case LogicalTypeId::DOUBLE: {
		const double pref = prefix_sum.IsNull() ? 0.0 : DoubleValue::Get(prefix_sum);
		PatchRunningAvgTyped<double>(
		    local_sum, local_cnt, prefix_sum, prefix_cnt, count, out, pref, [](double a, double b) { return a + b; },
		    [](double s, int64_t c) { return s / static_cast<double>(c); });
		break;
	}
	default:
		throw InternalException("Unsupported type for running AVG patch: %s", sum_type.ToString());
	}
}

template <class T>
T ReduceMinMaxScalar(T lhs, T rhs, bool is_min) {
	return is_min ? Min::Operation<T>(lhs, rhs) : Max::Operation<T>(lhs, rhs);
}

template <>
string_t ReduceMinMaxScalar<string_t>(string_t lhs, string_t rhs, bool is_min) {
	return is_min ? (LessThan::Operation<string_t>(rhs, lhs) ? rhs : lhs)
	              : (GreaterThan::Operation<string_t>(rhs, lhs) ? rhs : lhs);
}

template <class T>
bool SurpassesPrefix(T local_val, T pref_val, bool is_min) {
	return is_min ? !LessThan::Operation<T>(pref_val, local_val) : !GreaterThan::Operation<T>(pref_val, local_val);
}

template <class T>
void PatchRunningMinMaxTyped(const Vector &local_vec, T pref, bool is_min, idx_t count, Vector &out) {
	const auto vals = local_vec.Values<T>();
	// Monotonic fast path: if all rows are valid and both endpoints already beat or tie `pref`, every row in this
	// running MIN/MAX chunk already dominates `pref` and can be referenced in O(1).
	if (count > 0 && !vals.CanHaveNull() && SurpassesPrefix<T>(vals[0].GetValue(), pref, is_min) &&
	    SurpassesPrefix<T>(vals[count - 1].GetValue(), pref, is_min)) {
		out.Reference(local_vec);
		return;
	}
	auto writer = FlatVector::Writer<T>(out, count);
	for (idx_t i = 0; i < count; i++) {
		const auto entry = vals[i];
		writer.WriteValue(entry.IsValid() ? ReduceMinMaxScalar<T>(pref, entry.GetValue(), is_min) : pref);
	}
}

void PatchRunningMinMaxVector(const Vector &local_vec, const Value &prefix, bool is_min, idx_t count, Vector &out) {
	if (prefix.IsNull()) {
		out.Reference(local_vec);
		return;
	}
	switch (local_vec.GetType().InternalType()) {
	case PhysicalType::BOOL:
		PatchRunningMinMaxTyped<bool>(local_vec, prefix.GetValueUnsafe<bool>(), is_min, count, out);
		break;
	case PhysicalType::INT8:
		PatchRunningMinMaxTyped<int8_t>(local_vec, prefix.GetValueUnsafe<int8_t>(), is_min, count, out);
		break;
	case PhysicalType::INT16:
		PatchRunningMinMaxTyped<int16_t>(local_vec, prefix.GetValueUnsafe<int16_t>(), is_min, count, out);
		break;
	case PhysicalType::INT32:
		PatchRunningMinMaxTyped<int32_t>(local_vec, prefix.GetValueUnsafe<int32_t>(), is_min, count, out);
		break;
	case PhysicalType::INT64:
		PatchRunningMinMaxTyped<int64_t>(local_vec, prefix.GetValueUnsafe<int64_t>(), is_min, count, out);
		break;
	case PhysicalType::UINT8:
		PatchRunningMinMaxTyped<uint8_t>(local_vec, prefix.GetValueUnsafe<uint8_t>(), is_min, count, out);
		break;
	case PhysicalType::UINT16:
		PatchRunningMinMaxTyped<uint16_t>(local_vec, prefix.GetValueUnsafe<uint16_t>(), is_min, count, out);
		break;
	case PhysicalType::UINT32:
		PatchRunningMinMaxTyped<uint32_t>(local_vec, prefix.GetValueUnsafe<uint32_t>(), is_min, count, out);
		break;
	case PhysicalType::UINT64:
		PatchRunningMinMaxTyped<uint64_t>(local_vec, prefix.GetValueUnsafe<uint64_t>(), is_min, count, out);
		break;
	case PhysicalType::INT128:
		PatchRunningMinMaxTyped<hugeint_t>(local_vec, prefix.GetValueUnsafe<hugeint_t>(), is_min, count, out);
		break;
	case PhysicalType::UINT128:
		PatchRunningMinMaxTyped<uhugeint_t>(local_vec, prefix.GetValueUnsafe<uhugeint_t>(), is_min, count, out);
		break;
	case PhysicalType::FLOAT:
		PatchRunningMinMaxTyped<float>(local_vec, prefix.GetValueUnsafe<float>(), is_min, count, out);
		break;
	case PhysicalType::DOUBLE:
		PatchRunningMinMaxTyped<double>(local_vec, prefix.GetValueUnsafe<double>(), is_min, count, out);
		break;
	case PhysicalType::INTERVAL:
		PatchRunningMinMaxTyped<interval_t>(local_vec, prefix.GetValueUnsafe<interval_t>(), is_min, count, out);
		break;
	case PhysicalType::VARCHAR: {
		const auto &str = StringValue::Get(prefix);
		PatchRunningMinMaxTyped<string_t>(local_vec, string_t(str.data(), NumericCast<uint32_t>(str.size())), is_min,
		                                  count, out);
		break;
	}
	default:
		throw InternalException("Unsupported type for running MIN/MAX patch: %s", local_vec.GetType().ToString());
	}
}

string ToBytes(const MemoryStream &stream) {
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

void EncodeRowSlice(const ColumnDataCollection &collection, idx_t begin_row, idx_t end_row, bool compressed,
                    Allocator &allocator, vector<string> &out_chunks) {
	if (begin_row >= end_row || begin_row >= collection.Count()) {
		return;
	}
	end_row = MinValue(end_row, collection.Count());
	ColumnDataScanState state;
	collection.InitializeScan(state);
	DataChunk scan_chunk;
	collection.InitializeScanChunk(allocator, scan_chunk);
	// Batch wide rows before compression so transient serialization/LZ4 buffers stay bounded under tight memory limits.
	RowBatch batch(allocator, collection.Types());
	const auto flush = [&](unique_ptr<DataChunk> &rows) {
		for (const auto &msg :
		     ChunkCodec::Encode(/*exchange=*/0, *rows, compressed, allocator, MAX_HALO_CHUNK_SPLIT_BYTES)) {
			out_chunks.push_back(ToBytes(*msg));
		}
		rows->Reset();
	};

	idx_t cur = begin_row;
	while (cur < end_row && collection.Seek(cur, state, scan_chunk)) {
		const idx_t chunk_begin = state.current_row_index;
		const idx_t chunk_end = state.next_row_index;
		const idx_t from = cur - chunk_begin;
		const idx_t to = MinValue(end_row, chunk_end) - chunk_begin;
		const idx_t take = to - from;
		if (take == 0) {
			break;
		}
		SelectionVector sel(take);
		for (idx_t i = 0; i < take; i++) {
			sel.set_index(i, from + i);
		}
		batch.Append(scan_chunk, sel, take, flush);
		cur += take;
	}
	batch.Flush(flush);
}

// Decodes a list of ChunkCodec-encoded chunks into a ColumnDataCollection.
unique_ptr<ColumnDataCollection> DecodeChunksToCollection(const vector<string> &chunks,
                                                          const vector<LogicalType> &types, Allocator &allocator) {
	auto coll = make_uniq<ColumnDataCollection>(allocator, types);
	ColumnDataAppendState append_state;
	coll->InitializeAppend(append_state);
	for (const auto &bytes : chunks) {
		DataChunk decoded;
		ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), types, decoded, allocator);
		if (decoded.size() > 0) {
			coll->Append(append_state, decoded);
		}
	}
	return coll;
}

// Hoists scan/eval/sort-key buffers across repeated single-row sort-key evaluations during binary search.
struct SortKeyEvaluator {
	SortKeyEvaluator(const ColumnDataCollection &collection_p, OrderModifiers modifiers_p, Allocator &allocator)
	    : collection(collection_p), modifiers(modifiers_p), sort_key_cache(allocator, LogicalType::BLOB, 1),
	      sort_key(sort_key_cache) {
		collection.InitializeScan(scan_state);
		collection.InitializeScanChunk(allocator, scan_chunk);
		row_chunk.Initialize(allocator, collection.Types(), 1);
	}

	bool EvaluateAt(idx_t row_idx, ExpressionExecutor &executor, DataChunk &eval_chunk, string &out_key) {
		if (!collection.Seek(row_idx, scan_state, scan_chunk)) {
			return false;
		}
		const idx_t local_idx = row_idx - scan_state.current_row_index;
		row_chunk.Reset();
		scan_chunk.Copy(row_chunk, *FlatVector::IncrementalSelectionVector(), local_idx + 1, local_idx);
		eval_chunk.Reset();
		executor.Execute(row_chunk, eval_chunk);
		const auto val = eval_chunk.data[0].GetValue(0);
		if (val.IsNull()) {
			return false;
		}
		sort_key.ResetFromCache(sort_key_cache);
		if (eval_chunk.data[0].GetType().id() == LogicalTypeId::INTERVAL) {
			// DuckDB's INTERVAL arithmetic returns raw (months, days, micros); normalize to match
			// interval_t::operator<.
			Vector normalized(Value::INTERVAL(IntervalValue::Get(val).Normalize()), count_t(1));
			CreateSortKeyHelpers::CreateSortKey(normalized, 1, modifiers, sort_key);
		} else {
			CreateSortKeyHelpers::CreateSortKey(eval_chunk.data[0], 1, modifiers, sort_key);
		}
		const auto blob = sort_key.Values<string_t>()[0].GetValue();
		out_key.assign(blob.GetData(), blob.GetSize());
		return true;
	}

	const ColumnDataCollection &collection;
	OrderModifiers modifiers;
	ColumnDataScanState scan_state;
	DataChunk scan_chunk;
	DataChunk row_chunk;
	VectorCache sort_key_cache;
	Vector sort_key;
};

// Finds the half-open [valid_begin, valid_end) range of non-NULL order keys in a sorted collection in O(log N)
// with an O(1) fast path when the collection has no NULL order keys.
pair<idx_t, idx_t> FindValidRange(const ColumnDataCollection &collection, SortKeyEvaluator &evaluator,
                                  ExpressionExecutor &order_exec, DataChunk &eval_chunk) {
	const idx_t n = collection.Count();
	if (n == 0) {
		return {0, 0};
	}
	string key_buf;
	const auto is_valid = [&](idx_t row) {
		return evaluator.EvaluateAt(row, order_exec, eval_chunk, key_buf);
	};

	if (evaluator.modifiers.null_type == OrderByNullType::NULLS_FIRST) {
		if (is_valid(0)) {
			return {0, n};
		}
		if (!is_valid(n - 1)) {
			return {n, n};
		}
		idx_t lo = 1;
		idx_t hi = n - 1;
		while (lo < hi) {
			const idx_t mid = lo + (hi - lo) / 2;
			if (is_valid(mid)) {
				hi = mid;
			} else {
				lo = mid + 1;
			}
		}
		return {lo, n};
	}
	if (is_valid(n - 1)) {
		return {0, n};
	}
	if (!is_valid(0)) {
		return {0, 0};
	}
	idx_t lo = 1;
	idx_t hi = n - 1;
	while (lo < hi) {
		const idx_t mid = lo + (hi - lo) / 2;
		if (is_valid(mid)) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return {0, lo};
}

constexpr idx_t MAX_WINDOW_EXPR_CHUNK_BYTES = 128ULL * 1024 * 1024;
constexpr idx_t MAX_WINDOW_EXPR_NODES = 65536;

bool TryValidateWindowExpression(const Expression &expr, string &error, idx_t &total_chunk_bytes,
                                 idx_t &remaining_nodes) {
	if (remaining_nodes == 0) {
		error = "window range expression exceeds maximum node count";
		return false;
	}
	remaining_nodes--;
	const auto expr_class = expr.GetExpressionClass();
	if (expr_class == ExpressionClass::BOUND_FUNCTION &&
	    TableFilterFunctions::IsTableFilterFunction(expr.Cast<BoundFunctionExpression>().Function())) {
		error = "table filter functions are disallowed in window range expression";
		return false;
	}
	if (expr.IsVolatile()) {
		error = "window range expression must not be volatile";
		return false;
	}
	if (expr_class != ExpressionClass::BOUND_LAMBDA) {
		try {
			if (expr_class != ExpressionClass::BOUND_REF && expr_class != ExpressionClass::BOUND_CONSTANT &&
			    expr_class != ExpressionClass::BOUND_PARAMETER) {
				ValidateWireTypeWithBudget(expr.GetReturnType(), 0, total_chunk_bytes, MAX_WINDOW_EXPR_CHUNK_BYTES);
			} else {
				ValidateWireType(expr.GetReturnType());
			}
		} catch (const std::exception &ex) {
			error = ErrorData(ex).RawMessage();
			return false;
		}
	}
	switch (expr_class) {
	case ExpressionClass::BOUND_REF:
		// Index and type bounds are already verified by PhysicalPlanCodec::ValidateExpression().
		return true;
	case ExpressionClass::BOUND_CONSTANT: {
		try {
			ValidateSnapshotValue(expr.Cast<BoundConstantExpression>().GetValue());
		} catch (const std::exception &ex) {
			error = ErrorData(ex).RawMessage();
			return false;
		}
		return true;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		const auto &func = expr.Cast<BoundFunctionExpression>();
		if (const auto *lambda_data = dynamic_cast<const LambdaFunctionData *>(func.BindInfo().get())) {
			if (const auto body = lambda_data->GetLambdaExpression()) {
				if (!TryValidateWindowExpression(*body, error, total_chunk_bytes, remaining_nodes)) {
					return false;
				}
			}
		}
		break;
	}
	case ExpressionClass::BOUND_LAMBDA: {
		const auto &lambda = expr.Cast<BoundLambdaExpression>();
		if (lambda.LambdaExpr() &&
		    !TryValidateWindowExpression(*lambda.LambdaExpr(), error, total_chunk_bytes, remaining_nodes)) {
			return false;
		}
		for (const auto &capture : lambda.Captures()) {
			if (capture && !TryValidateWindowExpression(*capture, error, total_chunk_bytes, remaining_nodes)) {
				return false;
			}
		}
		return true;
	}
	case ExpressionClass::BOUND_OPERATOR:
	case ExpressionClass::BOUND_CASE:
	case ExpressionClass::BOUND_CONJUNCTION:
		break;
	default:
		error = "disallowed expression class in window range expression";
		return false;
	}
	bool ok = true;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (ok && !TryValidateWindowExpression(child, error, total_chunk_bytes, remaining_nodes)) {
			ok = false;
		}
	});
	return ok;
}

void ValidateWindowExpression(const Expression &expr, const vector<LogicalType> &input_types,
                              idx_t *shared_chunk_bytes = nullptr, idx_t *shared_remaining_nodes = nullptr) {
	PhysicalPlanCodec::ValidateExpression(expr, input_types, "window range expression", /*allow_aggregate=*/false);
	idx_t local_chunk_bytes = 0;
	idx_t local_remaining_nodes = MAX_WINDOW_EXPR_NODES;
	idx_t &total_chunk_bytes = shared_chunk_bytes ? *shared_chunk_bytes : local_chunk_bytes;
	idx_t &remaining_nodes = shared_remaining_nodes ? *shared_remaining_nodes : local_remaining_nodes;
	string error;
	if (!TryValidateWindowExpression(expr, error, total_chunk_bytes, remaining_nodes)) {
		throw SerializationException(error);
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// WindowPatchSpec & Messages Serialization
//===--------------------------------------------------------------------===//

bool IsSupportedWindowSumType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DOUBLE:
		return true;
	case LogicalTypeId::DECIMAL:
		return type.InternalType() == PhysicalType::INT128 && DecimalType::GetWidth(type) <= Decimal::MAX_WIDTH_DECIMAL;
	default:
		return false;
	}
}

bool IsSupportedWindowMinMaxType(const LogicalType &type) {
	if (type.InternalType() == PhysicalType::INVALID) {
		return false;
	}
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UUID:
		return true;
	case LogicalTypeId::VARCHAR:
		// Collated VARCHAR requires collation-aware comparison; keep collated MIN/MAX on Coordinator.
		return StringType::GetCollation(type).empty();
	default:
		return false;
	}
}

void WindowPatchOp::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "kind", static_cast<uint8_t>(kind));
	serializer.WriteProperty(101, "stage_col", stage_col);
	serializer.WriteProperty(102, "stage_col_aux", stage_col_aux);
	serializer.WriteProperty(103, "ntile_buckets", ntile_buckets);
}

WindowPatchOp WindowPatchOp::Deserialize(Deserializer &deserializer) {
	WindowPatchOp result;
	const auto raw = deserializer.ReadProperty<uint8_t>(100, "kind");
	if (raw > static_cast<uint8_t>(WindowPatchKind::RUNNING_AVG)) {
		throw SerializationException("unknown window patch kind");
	}
	result.kind = static_cast<WindowPatchKind>(raw);
	deserializer.ReadProperty(101, "stage_col", result.stage_col);
	deserializer.ReadProperty(102, "stage_col_aux", result.stage_col_aux);
	deserializer.ReadProperty(103, "ntile_buckets", result.ntile_buckets);
	return result;
}

void WindowPatchSpec::Validate(const vector<LogicalType> &exchange_types) const {
	if (!enabled) {
		return;
	}
	ValidateWireTypes(exchange_types);
	ValidateWireTypes(stage_types);
	if (ops.size() > MAX_PATCH_OPS || input_column_count > exchange_types.size() ||
	    ops.size() != exchange_types.size() - input_column_count || input_column_count > stage_types.size()) {
		throw SerializationException("invalid window patch specification");
	}
	for (idx_t i = 0; i < input_column_count; i++) {
		if (stage_types[i] != exchange_types[i]) {
			throw SerializationException("window patch input column type mismatch");
		}
	}
	for (idx_t i = 0; i < ops.size(); i++) {
		const auto &op = ops[i];
		const auto &out_type = exchange_types[input_column_count + i];
		if (op.stage_col >= stage_types.size()) {
			throw SerializationException("window patch stage column out of range");
		}
		const auto &in_type = stage_types[op.stage_col];
		switch (op.kind) {
		case WindowPatchKind::PASSTHROUGH:
			if (in_type != out_type) {
				throw SerializationException("window patch passthrough type mismatch");
			}
			break;
		case WindowPatchKind::ADD_PREFIX_ROWS:
		case WindowPatchKind::ADD_PREFIX_GROUPS:
		case WindowPatchKind::RUNNING_COUNT:
			if (in_type != LogicalType::BIGINT || out_type != LogicalType::BIGINT) {
				throw SerializationException("window patch integer column type mismatch");
			}
			break;
		case WindowPatchKind::NTILE:
			if (op.ntile_buckets < 1 || in_type != LogicalType::BIGINT || out_type != LogicalType::BIGINT) {
				throw SerializationException("invalid window patch NTILE specification");
			}
			break;
		case WindowPatchKind::PERCENT_RANK:
		case WindowPatchKind::CUME_DIST:
			if (in_type != LogicalType::BIGINT || out_type != LogicalType::DOUBLE) {
				throw SerializationException("window patch rank fraction type mismatch");
			}
			break;
		case WindowPatchKind::RUNNING_SUM:
			if (in_type != out_type || !IsSupportedWindowSumType(in_type)) {
				throw SerializationException("window patch running SUM type mismatch");
			}
			break;
		case WindowPatchKind::RUNNING_MIN:
		case WindowPatchKind::RUNNING_MAX:
			if (in_type != out_type || !IsSupportedWindowMinMaxType(in_type)) {
				throw SerializationException("window patch running MIN/MAX type mismatch");
			}
			break;
		case WindowPatchKind::RUNNING_AVG:
			if (op.stage_col_aux >= stage_types.size() || !IsSupportedWindowSumType(in_type) ||
			    stage_types[op.stage_col_aux] != LogicalType::BIGINT || out_type != LogicalType::DOUBLE) {
				throw SerializationException("window patch running AVG type mismatch");
			}
			break;
		}
	}
}

void WindowPatchSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "enabled", enabled);
	if (!enabled) {
		return;
	}
	serializer.WriteProperty(101, "stage_types", stage_types);
	serializer.WriteProperty(102, "input_column_count", input_column_count);
	serializer.WriteProperty(103, "ops", ops);
}

WindowPatchSpec WindowPatchSpec::Deserialize(Deserializer &deserializer) {
	WindowPatchSpec result;
	deserializer.ReadProperty(100, "enabled", result.enabled);
	if (!result.enabled) {
		return result;
	}
	result.stage_types = ReadCheckedWireTypes(deserializer, 101, "stage_types");
	ValidateWireTypes(result.stage_types);
	deserializer.ReadProperty(102, "input_column_count", result.input_column_count);
	deserializer.ReadList(103, "ops", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_PATCH_OPS) {
			throw SerializationException("too many window patch operations");
		}
		result.ops.push_back(list.ReadElement<WindowPatchOp>());
	});
	return result;
}

void WindowSummaryData::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "row_count", row_count);
	serializer.WriteProperty(101, "distinct_groups", distinct_groups);
	serializer.WriteProperty(102, "agg_totals", agg_totals);
}

WindowSummaryData WindowSummaryData::Deserialize(Deserializer &deserializer) {
	WindowSummaryData result;
	deserializer.ReadProperty(100, "row_count", result.row_count);
	deserializer.ReadProperty(101, "distinct_groups", result.distinct_groups);
	result.agg_totals = ReadCheckedWireScalarValues(deserializer, 102, "agg_totals", MAX_PATCH_OPS * 2);
	return result;
}

void WindowPatchData::Validate(const WindowPatchSpec &spec, idx_t local_rows) const {
	if (total_rows > MAX_I64_IDX || prefix_rows > MAX_I64_IDX || prefix_groups > MAX_I64_IDX) {
		throw SerializationException("window patch row or group count exceeds BIGINT range");
	}
	if (local_rows > total_rows || prefix_rows > total_rows - local_rows) {
		throw SerializationException("window patch row counts are inconsistent with local partition");
	}
	if (prefix_agg_values.size() != ExpectedAggValueCount(spec)) {
		throw SerializationException("window patch aggregate count mismatch");
	}
	idx_t agg_idx = 0;
	for (const auto &op : spec.ops) {
		switch (op.kind) {
		case WindowPatchKind::RUNNING_COUNT: {
			const auto &val = prefix_agg_values[agg_idx++];
			if (val.IsNull() || val.type() != LogicalType::BIGINT || BigIntValue::Get(val) < 0) {
				throw SerializationException("invalid running count prefix value");
			}
			break;
		}
		case WindowPatchKind::RUNNING_SUM: {
			const auto &type = spec.stage_types[op.stage_col];
			const auto &val = prefix_agg_values[agg_idx++];
			if (val.type() != type) {
				throw SerializationException("invalid running sum prefix value type");
			}
			ValidateDecimalWireValue(val, type);
			break;
		}
		case WindowPatchKind::RUNNING_MIN:
		case WindowPatchKind::RUNNING_MAX: {
			const auto &type = spec.stage_types[op.stage_col];
			const auto &val = prefix_agg_values[agg_idx++];
			if (val.type() != type) {
				throw SerializationException("invalid running min/max prefix value type");
			}
			break;
		}
		case WindowPatchKind::RUNNING_AVG: {
			const auto &sum_type = spec.stage_types[op.stage_col];
			const auto &sum_val = prefix_agg_values[agg_idx++];
			const auto &cnt_val = prefix_agg_values[agg_idx++];
			if (sum_val.type() != sum_type || cnt_val.IsNull() || cnt_val.type() != LogicalType::BIGINT ||
			    BigIntValue::Get(cnt_val) < 0) {
				throw SerializationException("invalid running avg prefix value");
			}
			if (BigIntValue::Get(cnt_val) > 0 && sum_val.IsNull()) {
				throw SerializationException("invalid running avg prefix: non-zero count with NULL sum");
			}
			ValidateDecimalWireValue(sum_val, sum_type);
			break;
		}
		default:
			break;
		}
	}
}

void WindowPatchData::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "total_rows", total_rows);
	serializer.WriteProperty(101, "prefix_rows", prefix_rows);
	serializer.WriteProperty(102, "prefix_groups", prefix_groups);
	serializer.WriteProperty(103, "prefix_agg_values", prefix_agg_values);
}

WindowPatchData WindowPatchData::Deserialize(Deserializer &deserializer) {
	WindowPatchData result;
	deserializer.ReadProperty(100, "total_rows", result.total_rows);
	deserializer.ReadProperty(101, "prefix_rows", result.prefix_rows);
	deserializer.ReadProperty(102, "prefix_groups", result.prefix_groups);
	result.prefix_agg_values = ReadCheckedWireScalarValues(deserializer, 103, "prefix_agg_values", MAX_PATCH_OPS * 2);
	return result;
}

//===--------------------------------------------------------------------===//
// Class B Execution
//===--------------------------------------------------------------------===//

WindowSummaryData ExtractWindowSummary(const ColumnDataCollection &collection, const WindowPatchSpec &spec) {
	WindowSummaryData summary;
	summary.row_count = collection.Count();

	DataChunk last_chunk;
	idx_t last_local_row = 0;
	if (summary.row_count > 0) {
		ColumnDataScanState scan_state;
		collection.InitializeScan(scan_state);
		collection.InitializeScanChunk(last_chunk);
		collection.Seek(summary.row_count - 1, scan_state, last_chunk);
		last_local_row = (summary.row_count - 1) - scan_state.current_row_index;
	}

	for (const auto &op : spec.ops) {
		switch (op.kind) {
		case WindowPatchKind::ADD_PREFIX_GROUPS:
			if (summary.row_count > 0) {
				const auto last_val = last_chunk.GetValue(op.stage_col, last_local_row);
				if (last_val.IsNull()) {
					throw SerializationException("window summary dense rank value is NULL");
				}
				const auto last_rank = last_val.GetValue<int64_t>();
				summary.distinct_groups =
				    MaxValue(summary.distinct_groups, NumericCast<idx_t>(MaxValue<int64_t>(0, last_rank)));
			}
			break;
		case WindowPatchKind::RUNNING_COUNT:
			summary.agg_totals.push_back(summary.row_count > 0 ? last_chunk.GetValue(op.stage_col, last_local_row)
			                                                   : Value::BIGINT(0));
			break;
		case WindowPatchKind::RUNNING_SUM:
		case WindowPatchKind::RUNNING_MIN:
		case WindowPatchKind::RUNNING_MAX:
			summary.agg_totals.push_back(summary.row_count > 0 ? last_chunk.GetValue(op.stage_col, last_local_row)
			                                                   : Value(spec.stage_types[op.stage_col]));
			break;
		case WindowPatchKind::RUNNING_AVG:
			summary.agg_totals.push_back(summary.row_count > 0 ? last_chunk.GetValue(op.stage_col, last_local_row)
			                                                   : Value(spec.stage_types[op.stage_col]));
			summary.agg_totals.push_back(summary.row_count > 0 ? last_chunk.GetValue(op.stage_col_aux, last_local_row)
			                                                   : Value::BIGINT(0));
			break;
		default:
			break;
		}
	}
	return summary;
}

vector<WindowPatchData> ComputeWindowPatches(const WindowPatchSpec &spec, const vector<WindowSummaryData> &summaries) {
	const idx_t expected_aggs = ExpectedAggValueCount(spec);
	idx_t total_rows = 0;
	for (const auto &summary : summaries) {
		if (summary.agg_totals.size() != expected_aggs) {
			throw SerializationException("window summary aggregate count mismatch");
		}
		if (summary.row_count > MAX_I64_IDX - total_rows) {
			throw SerializationException("window summary total row count overflow");
		}
		total_rows += summary.row_count;
	}

	vector<Value> running_prefix;
	running_prefix.reserve(expected_aggs);
	for (const auto &op : spec.ops) {
		switch (op.kind) {
		case WindowPatchKind::RUNNING_COUNT:
			running_prefix.push_back(Value::BIGINT(0));
			break;
		case WindowPatchKind::RUNNING_SUM:
		case WindowPatchKind::RUNNING_MIN:
		case WindowPatchKind::RUNNING_MAX:
			running_prefix.push_back(Value(spec.stage_types[op.stage_col]));
			break;
		case WindowPatchKind::RUNNING_AVG:
			running_prefix.push_back(Value(spec.stage_types[op.stage_col]));
			running_prefix.push_back(Value::BIGINT(0));
			break;
		default:
			break;
		}
	}

	vector<WindowPatchData> patches(summaries.size());
	idx_t prefix_rows = 0;
	idx_t prefix_groups = 0;
	for (idx_t p = 0; p < summaries.size(); p++) {
		patches[p].total_rows = total_rows;
		patches[p].prefix_rows = prefix_rows;
		patches[p].prefix_groups = prefix_groups;
		patches[p].prefix_agg_values = running_prefix;

		prefix_rows += summaries[p].row_count;
		if (summaries[p].distinct_groups > MAX_I64_IDX - prefix_groups) {
			throw SerializationException("window summary group count overflow");
		}
		prefix_groups += summaries[p].distinct_groups;
		idx_t agg_idx = 0;
		for (const auto &op : spec.ops) {
			switch (op.kind) {
			case WindowPatchKind::RUNNING_COUNT: {
				const auto &val = summaries[p].agg_totals[agg_idx];
				if (val.IsNull() || val.type() != LogicalType::BIGINT || BigIntValue::Get(val) < 0) {
					throw SerializationException("invalid running count summary value");
				}
				running_prefix[agg_idx] =
				    Value::BIGINT(AddInt64Checked(BigIntValue::Get(running_prefix[agg_idx]), BigIntValue::Get(val)));
				agg_idx++;
				break;
			}
			case WindowPatchKind::RUNNING_SUM: {
				const auto &type = spec.stage_types[op.stage_col];
				const auto &val = summaries[p].agg_totals[agg_idx];
				if (val.type() != type) {
					throw SerializationException("invalid running sum summary value type");
				}
				ValidateDecimalWireValue(val, type);
				running_prefix[agg_idx] = CombineSumValue(running_prefix[agg_idx], val, type);
				agg_idx++;
				break;
			}
			case WindowPatchKind::RUNNING_MIN:
			case WindowPatchKind::RUNNING_MAX: {
				const auto &type = spec.stage_types[op.stage_col];
				const auto &val = summaries[p].agg_totals[agg_idx];
				if (val.type() != type) {
					throw SerializationException("invalid running min/max summary value type");
				}
				running_prefix[agg_idx] =
				    CombineMinMaxValue(running_prefix[agg_idx], val, op.kind == WindowPatchKind::RUNNING_MIN);
				agg_idx++;
				break;
			}
			case WindowPatchKind::RUNNING_AVG: {
				const auto &sum_type = spec.stage_types[op.stage_col];
				const auto &sum_val = summaries[p].agg_totals[agg_idx];
				const auto &cnt_val = summaries[p].agg_totals[agg_idx + 1];
				if (sum_val.type() != sum_type || cnt_val.IsNull() || cnt_val.type() != LogicalType::BIGINT ||
				    BigIntValue::Get(cnt_val) < 0) {
					throw SerializationException("invalid running avg summary value");
				}
				if (BigIntValue::Get(cnt_val) > 0 && sum_val.IsNull()) {
					throw SerializationException("invalid running avg summary: non-zero count with NULL sum");
				}
				ValidateDecimalWireValue(sum_val, sum_type);
				running_prefix[agg_idx] = CombineSumValue(running_prefix[agg_idx], sum_val, sum_type);
				running_prefix[agg_idx + 1] = Value::BIGINT(
				    AddInt64Checked(BigIntValue::Get(running_prefix[agg_idx + 1]), BigIntValue::Get(cnt_val)));
				agg_idx += 2;
				break;
			}
			default:
				break;
			}
		}
	}
	return patches;
}

unique_ptr<ColumnDataCollection> ApplyWindowPatch(const ColumnDataCollection &input,
                                                  const vector<LogicalType> &output_types, const WindowPatchSpec &spec,
                                                  const WindowPatchData &patch, BufferManager &buffer_manager) {
	auto result = make_uniq<ColumnDataCollection>(buffer_manager, output_types);
	patch.Validate(spec, input.Count());
	if (input.Count() == 0) {
		return result;
	}

	// Only allocate vector storage for columns that actually transform values; passthrough columns and Worker-0
	// zero/NULL-prefix identity ops reference input vectors directly without copying.
	vector<bool> initialize_cols(output_types.size(), false);
	{
		idx_t agg_idx = 0;
		for (idx_t op_i = 0; op_i < spec.ops.size(); op_i++) {
			const auto &op = spec.ops[op_i];
			bool is_identity = false;
			switch (op.kind) {
			case WindowPatchKind::PASSTHROUGH:
				is_identity = true;
				break;
			case WindowPatchKind::ADD_PREFIX_ROWS:
				is_identity = (patch.prefix_rows == 0);
				break;
			case WindowPatchKind::ADD_PREFIX_GROUPS:
				is_identity = (patch.prefix_groups == 0);
				break;
			case WindowPatchKind::RUNNING_COUNT:
				is_identity = (BigIntValue::Get(patch.prefix_agg_values[agg_idx++]) == 0);
				break;
			case WindowPatchKind::RUNNING_SUM:
			case WindowPatchKind::RUNNING_MIN:
			case WindowPatchKind::RUNNING_MAX:
				is_identity = patch.prefix_agg_values[agg_idx++].IsNull();
				break;
			case WindowPatchKind::RUNNING_AVG:
				agg_idx += 2;
				break;
			default:
				break;
			}
			initialize_cols[spec.input_column_count + op_i] = !is_identity;
		}
	}

	auto &allocator = buffer_manager.GetBufferAllocator();
	DataChunk scan_chunk;
	input.InitializeScanChunk(allocator, scan_chunk);
	DataChunk out_chunk;
	out_chunk.Initialize(allocator, output_types, initialize_cols);
	ColumnDataScanState scan_state;
	input.InitializeScan(scan_state);
	ColumnDataAppendState append_state;
	result->InitializeAppend(append_state);

	while (input.Scan(scan_state, scan_chunk)) {
		const idx_t count = scan_chunk.size();
		if (count == 0) {
			continue;
		}
		out_chunk.Reset();
		for (idx_t c = 0; c < spec.input_column_count; c++) {
			out_chunk.data[c].Reference(scan_chunk.data[c]);
		}
		idx_t agg_idx = 0;
		for (idx_t op_i = 0; op_i < spec.ops.size(); op_i++) {
			const auto &op = spec.ops[op_i];
			auto &out_vec = out_chunk.data[spec.input_column_count + op_i];
			const auto &in_vec = scan_chunk.data[op.stage_col];

			switch (op.kind) {
			case WindowPatchKind::PASSTHROUGH:
				out_vec.Reference(in_vec);
				break;
			case WindowPatchKind::ADD_PREFIX_ROWS: {
				ValidateNonNullInt64(in_vec, count);
				if (patch.prefix_rows == 0) {
					out_vec.Reference(in_vec);
					break;
				}
				const auto offset = static_cast<int64_t>(patch.prefix_rows);
				const auto vals = in_vec.Values<int64_t>();
				auto writer = FlatVector::Writer<int64_t>(out_vec, count);
				for (idx_t r = 0; r < count; r++) {
					writer.WriteValue(AddInt64Checked(vals[r].GetValue(), offset));
				}
				break;
			}
			case WindowPatchKind::ADD_PREFIX_GROUPS: {
				ValidateNonNullInt64(in_vec, count);
				if (patch.prefix_groups == 0) {
					out_vec.Reference(in_vec);
					break;
				}
				const auto offset = static_cast<int64_t>(patch.prefix_groups);
				const auto vals = in_vec.Values<int64_t>();
				auto writer = FlatVector::Writer<int64_t>(out_vec, count);
				for (idx_t r = 0; r < count; r++) {
					writer.WriteValue(AddInt64Checked(vals[r].GetValue(), offset));
				}
				break;
			}
			case WindowPatchKind::NTILE: {
				ValidateNonNullInt64(in_vec, count);
				const auto vals = in_vec.Values<int64_t>();
				auto writer = FlatVector::Writer<int64_t>(out_vec, count);
				const idx_t max_local_offset = patch.total_rows - patch.prefix_rows;
				for (idx_t r = 0; r < count; r++) {
					const auto local_rn = vals[r].GetValue();
					if (local_rn < 1 || static_cast<idx_t>(local_rn - 1) >= max_local_offset) {
						throw SerializationException("window patch NTILE row index out of range");
					}
					const idx_t global_idx = static_cast<idx_t>(local_rn - 1) + patch.prefix_rows;
					writer.WriteValue(ComputeNtileBucket(global_idx, patch.total_rows, op.ntile_buckets));
				}
				break;
			}
			case WindowPatchKind::PERCENT_RANK: {
				ValidateNonNullInt64(in_vec, count);
				const auto vals = in_vec.Values<int64_t>();
				auto writer = FlatVector::Writer<double>(out_vec, count);
				const double denom =
				    patch.total_rows <= 1 ? 1.0 : static_cast<double>(static_cast<int64_t>(patch.total_rows - 1));
				for (idx_t r = 0; r < count; r++) {
					if (patch.total_rows <= 1) {
						writer.WriteValue(0.0);
					} else {
						const auto global_rank =
						    static_cast<double>(vals[r].GetValue()) + static_cast<double>(patch.prefix_rows);
						writer.WriteValue((global_rank - 1.0) / denom);
					}
				}
				break;
			}
			case WindowPatchKind::CUME_DIST: {
				ValidateNonNullInt64(in_vec, count);
				const auto vals = in_vec.Values<int64_t>();
				auto writer = FlatVector::Writer<double>(out_vec, count);
				const double denom = static_cast<double>(static_cast<int64_t>(patch.total_rows));
				for (idx_t r = 0; r < count; r++) {
					const auto global_peer_end =
					    static_cast<double>(vals[r].GetValue()) + static_cast<double>(patch.prefix_rows);
					writer.WriteValue(global_peer_end / denom);
				}
				break;
			}
			case WindowPatchKind::RUNNING_COUNT: {
				ValidateNonNullInt64(in_vec, count);
				const auto pref = BigIntValue::Get(patch.prefix_agg_values[agg_idx++]);
				if (pref == 0) {
					out_vec.Reference(in_vec);
					break;
				}
				const auto vals = in_vec.Values<int64_t>();
				auto writer = FlatVector::Writer<int64_t>(out_vec, count);
				for (idx_t r = 0; r < count; r++) {
					writer.WriteValue(AddInt64Checked(vals[r].GetValue(), pref));
				}
				break;
			}
			case WindowPatchKind::RUNNING_SUM: {
				const auto &pref = patch.prefix_agg_values[agg_idx++];
				PatchRunningSumVector(in_vec, pref, spec.stage_types[op.stage_col], count, out_vec);
				break;
			}
			case WindowPatchKind::RUNNING_MIN:
			case WindowPatchKind::RUNNING_MAX: {
				const auto &pref = patch.prefix_agg_values[agg_idx++];
				PatchRunningMinMaxVector(in_vec, pref, op.kind == WindowPatchKind::RUNNING_MIN, count, out_vec);
				break;
			}
			case WindowPatchKind::RUNNING_AVG: {
				const auto &pref_sum = patch.prefix_agg_values[agg_idx++];
				const auto pref_cnt = BigIntValue::Get(patch.prefix_agg_values[agg_idx++]);
				PatchRunningAvgVector(in_vec, scan_chunk.data[op.stage_col_aux], pref_sum, pref_cnt,
				                      spec.stage_types[op.stage_col], count, out_vec);
				break;
			}
			}
		}
		out_chunk.SetChildCardinality(count);
		result->Append(append_state, out_chunk);
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Class C: WindowHaloSpec & Messages Serialization
//===--------------------------------------------------------------------===//

void WindowHaloSpec::Validate(const vector<LogicalType> &exchange_types) const {
	if (!enabled) {
		return;
	}
	ValidateWireTypes(input_types);
	if (exchange_types.size() != input_types.size() + 2 || exchange_types[input_types.size()] != LogicalType::BOOLEAN ||
	    exchange_types[input_types.size() + 1] != LogicalType::BIGINT) {
		throw SerializationException("invalid window halo output types");
	}
	for (idx_t i = 0; i < input_types.size(); i++) {
		if (exchange_types[i] != input_types[i]) {
			throw SerializationException("window halo input type mismatch");
		}
	}
	if (rows_preceding > MAX_HALO_ROWS || rows_following > MAX_HALO_ROWS || global_first_rows > MAX_HALO_ROWS ||
	    global_last_rows > MAX_HALO_ROWS) {
		throw SerializationException("window halo row count exceeds limit");
	}
	if (global_first_needs_trailing &&
	    (global_first_rows <= 1 || global_last_rows > 0 || rows_preceding > 0 || rows_following > 0)) {
		throw SerializationException("invalid window global-first trailing halo specification");
	}
	if (has_range_halo) {
		if (rows_preceding > 0 || rows_following > 0 || global_first_rows > 0 || global_last_rows > 0 ||
		    global_first_needs_trailing) {
			throw SerializationException("window halo cannot mix row-count and range halos");
		}
		if (range_order_expr.empty() || range_leading_exprs.size() > MAX_HALO_EXPRS ||
		    range_trailing_exprs.size() > MAX_HALO_EXPRS) {
			throw SerializationException("invalid window range halo specification");
		}
	}
}

void WindowHaloSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "enabled", enabled);
	if (!enabled) {
		return;
	}
	serializer.WriteProperty(101, "input_types", input_types);
	serializer.WriteProperty(102, "rows_preceding", rows_preceding);
	serializer.WriteProperty(103, "rows_following", rows_following);
	serializer.WriteProperty(104, "global_first_rows", global_first_rows);
	serializer.WriteProperty(105, "global_last_rows", global_last_rows);
	serializer.WriteProperty(106, "has_range_halo", has_range_halo);
	if (has_range_halo) {
		serializer.WriteProperty(107, "range_order_type", static_cast<uint8_t>(range_order_type));
		serializer.WriteProperty(108, "range_null_order", static_cast<uint8_t>(range_null_order));
		serializer.WriteProperty(109, "range_order_expr", range_order_expr);
		serializer.WriteProperty(110, "range_leading_exprs", range_leading_exprs);
		serializer.WriteProperty(111, "range_trailing_exprs", range_trailing_exprs);
	}
	serializer.WriteProperty(112, "global_first_needs_trailing", global_first_needs_trailing);
}

WindowHaloSpec WindowHaloSpec::Deserialize(Deserializer &deserializer) {
	WindowHaloSpec result;
	deserializer.ReadProperty(100, "enabled", result.enabled);
	if (!result.enabled) {
		return result;
	}
	result.input_types = ReadCheckedWireTypes(deserializer, 101, "input_types");
	ValidateWireTypes(result.input_types);
	deserializer.ReadProperty(102, "rows_preceding", result.rows_preceding);
	deserializer.ReadProperty(103, "rows_following", result.rows_following);
	deserializer.ReadProperty(104, "global_first_rows", result.global_first_rows);
	deserializer.ReadProperty(105, "global_last_rows", result.global_last_rows);
	deserializer.ReadProperty(106, "has_range_halo", result.has_range_halo);
	if (result.has_range_halo) {
		const auto raw_order = deserializer.ReadProperty<uint8_t>(107, "range_order_type");
		if (raw_order != static_cast<uint8_t>(OrderType::ASCENDING) &&
		    raw_order != static_cast<uint8_t>(OrderType::DESCENDING)) {
			throw SerializationException("invalid window halo order type");
		}
		result.range_order_type = static_cast<OrderType>(raw_order);
		const auto raw_null = deserializer.ReadProperty<uint8_t>(108, "range_null_order");
		if (raw_null != static_cast<uint8_t>(OrderByNullType::NULLS_FIRST) &&
		    raw_null != static_cast<uint8_t>(OrderByNullType::NULLS_LAST)) {
			throw SerializationException("invalid window halo null order");
		}
		result.range_null_order = static_cast<OrderByNullType>(raw_null);
		deserializer.ReadProperty(109, "range_order_expr", result.range_order_expr);
		if (result.range_order_expr.size() > MAX_HALO_EXPR_BYTES) {
			throw SerializationException("window halo range specification exceeds limits");
		}
		deserializer.ReadList(110, "range_leading_exprs", [&](Deserializer::List &list, idx_t i) {
			if (i >= MAX_HALO_EXPRS) {
				throw SerializationException("too many window halo range leading expressions");
			}
			auto expr = list.ReadElement<string>();
			if (expr.size() > MAX_HALO_EXPR_BYTES) {
				throw SerializationException("window halo leading bound expression exceeds limit");
			}
			result.range_leading_exprs.push_back(std::move(expr));
		});
		deserializer.ReadList(111, "range_trailing_exprs", [&](Deserializer::List &list, idx_t i) {
			if (i >= MAX_HALO_EXPRS) {
				throw SerializationException("too many window halo range trailing expressions");
			}
			auto expr = list.ReadElement<string>();
			if (expr.size() > MAX_HALO_EXPR_BYTES) {
				throw SerializationException("window halo trailing bound expression exceeds limit");
			}
			result.range_trailing_exprs.push_back(std::move(expr));
		});
	}
	deserializer.ReadProperty(112, "global_first_needs_trailing", result.global_first_needs_trailing);
	return result;
}

namespace {

void ReadBoundedHaloChunkList(Deserializer &deserializer, field_id_t field_id, const char *tag, idx_t max_count,
                              idx_t &total_bytes, const char *label, vector<string> &out) {
	deserializer.ReadList(field_id, tag, [&](Deserializer::List &list, idx_t i) {
		if (i >= max_count) {
			throw SerializationException("too many window halo %s chunks", label);
		}
		auto chunk = list.ReadElement<string>();
		if (chunk.size() > MAX_HALO_TOTAL_BYTES - total_bytes) {
			throw SerializationException("window halo %s payload exceeds limit", label);
		}
		total_bytes += chunk.size();
		out.push_back(std::move(chunk));
	});
}

} // namespace

void ValidateHaloFrameChunks(const vector<string> &first, const vector<string> &second, const char *label,
                             idx_t max_multi_chunk_bytes, idx_t max_single_chunk_bytes) {
	if (first.size() > MAX_HALO_FRAME_CHUNKS || second.size() > MAX_HALO_FRAME_CHUNKS - first.size()) {
		throw SerializationException("too many window halo %s chunks", label);
	}
	// A single wide boundary row cannot be split further by ChunkCodec::Encode, so a 1-chunk frame is allowed up to
	// `max_single_chunk_bytes` while receivers still enforce memory_limit; multi-chunk frames obey the batch cap.
	const idx_t max_bytes = (first.size() + second.size() == 1) ? max_single_chunk_bytes : max_multi_chunk_bytes;
	idx_t total_bytes = 0;
	for (const auto *chunks : {&first, &second}) {
		for (const auto &c : *chunks) {
			if (c.empty()) {
				throw SerializationException("empty window halo %s chunk", label);
			}
			if (c.size() > max_bytes - total_bytes) {
				throw SerializationException("window halo %s payload exceeds limit", label);
			}
			total_bytes += c.size();
		}
	}
}

void WindowHaloInfoData::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "row_count", row_count);
	serializer.WriteProperty(101, "head_chunks", head_chunks);
	serializer.WriteProperty(102, "tail_chunks", tail_chunks);
	serializer.WriteProperty(103, "has_non_null", has_non_null);
	serializer.WriteProperty(104, "first_sort_key", first_sort_key);
	serializer.WriteProperty(105, "last_sort_key", last_sort_key);
	serializer.WriteProperty(106, "has_need_leading", has_need_leading);
	serializer.WriteProperty(107, "need_leading_sort_key", need_leading_sort_key);
	serializer.WriteProperty(108, "has_need_trailing", has_need_trailing);
	serializer.WriteProperty(109, "need_trailing_sort_key", need_trailing_sort_key);
}

WindowHaloInfoData WindowHaloInfoData::Deserialize(Deserializer &deserializer) {
	WindowHaloInfoData result;
	idx_t total_bytes = 0;
	deserializer.ReadProperty(100, "row_count", result.row_count);
	ReadBoundedHaloChunkList(deserializer, 101, "head_chunks", MAX_HALO_FRAME_CHUNKS, total_bytes, "info",
	                         result.head_chunks);
	ReadBoundedHaloChunkList(deserializer, 102, "tail_chunks", MAX_HALO_FRAME_CHUNKS - result.head_chunks.size(),
	                         total_bytes, "info", result.tail_chunks);
	deserializer.ReadProperty(103, "has_non_null", result.has_non_null);
	deserializer.ReadProperty(104, "first_sort_key", result.first_sort_key);
	deserializer.ReadProperty(105, "last_sort_key", result.last_sort_key);
	deserializer.ReadProperty(106, "has_need_leading", result.has_need_leading);
	deserializer.ReadProperty(107, "need_leading_sort_key", result.need_leading_sort_key);
	deserializer.ReadProperty(108, "has_need_trailing", result.has_need_trailing);
	deserializer.ReadProperty(109, "need_trailing_sort_key", result.need_trailing_sort_key);
	ValidateHaloFrameChunks(result.head_chunks, result.tail_chunks, "info");
	if (!result.has_non_null && (result.has_need_leading || result.has_need_trailing)) {
		throw SerializationException("window halo info cannot request range halo without non-NULL keys");
	}
	ValidateHaloSortKey(result.has_non_null, result.first_sort_key, "first");
	ValidateHaloSortKey(result.has_non_null, result.last_sort_key, "last");
	ValidateHaloSortKey(result.has_need_leading, result.need_leading_sort_key, "leading");
	ValidateHaloSortKey(result.has_need_trailing, result.need_trailing_sort_key, "trailing");
	return result;
}

void WindowHaloRangeSliceRequest::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "target_producer_idx", target_producer_idx);
	serializer.WriteProperty(101, "is_leading", is_leading);
	serializer.WriteProperty(102, "has_min_key", has_min_key);
	serializer.WriteProperty(103, "min_sort_key", min_sort_key);
	serializer.WriteProperty(104, "has_max_key", has_max_key);
	serializer.WriteProperty(105, "max_sort_key", max_sort_key);
}

WindowHaloRangeSliceRequest WindowHaloRangeSliceRequest::Deserialize(Deserializer &deserializer) {
	WindowHaloRangeSliceRequest result;
	deserializer.ReadProperty(100, "target_producer_idx", result.target_producer_idx);
	deserializer.ReadProperty(101, "is_leading", result.is_leading);
	deserializer.ReadProperty(102, "has_min_key", result.has_min_key);
	deserializer.ReadProperty(103, "min_sort_key", result.min_sort_key);
	deserializer.ReadProperty(104, "has_max_key", result.has_max_key);
	deserializer.ReadProperty(105, "max_sort_key", result.max_sort_key);
	ValidateHaloSortKey(result.has_min_key, result.min_sort_key, "min");
	ValidateHaloSortKey(result.has_max_key, result.max_sort_key, "max");
	return result;
}

void WindowHaloDelivery::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "leading_chunks", leading_chunks);
	serializer.WriteProperty(101, "trailing_chunks", trailing_chunks);
}

WindowHaloDelivery WindowHaloDelivery::Deserialize(Deserializer &deserializer) {
	WindowHaloDelivery result;
	idx_t total_bytes = 0;
	ReadBoundedHaloChunkList(deserializer, 100, "leading_chunks", MAX_HALO_FRAME_CHUNKS, total_bytes, "delivery",
	                         result.leading_chunks);
	ReadBoundedHaloChunkList(deserializer, 101, "trailing_chunks", MAX_HALO_FRAME_CHUNKS - result.leading_chunks.size(),
	                         total_bytes, "delivery", result.trailing_chunks);
	ValidateHaloFrameChunks(result.leading_chunks, result.trailing_chunks, "delivery");
	return result;
}

//===--------------------------------------------------------------------===//
// Class C Execution
//===--------------------------------------------------------------------===//

bool IsAllowedWindowRangeExpression(const Expression &expression, const vector<LogicalType> &input_types) {
	try {
		ValidateWindowExpression(expression, input_types);
		return true;
	} catch (const SerializationException &) {
		return false;
	}
}

string EncodeWindowExpression(ClientContext &context, const Expression &expression) {
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	MemoryStream stream;
	StrictFunctionSerialization functions;
	BinarySerializer serializer(stream, options);
	serializer.GetSerializationData().Set<ClientContext &>(context);
	serializer.GetSerializationData().SetCustom(functions);
	serializer.Begin();
	expression.Serialize(serializer);
	serializer.End();
	return ToBytes(stream);
}

namespace {

unique_ptr<Expression> DecodeWindowExpressionWithBudget(ClientContext &context, const string &bytes,
                                                        const vector<LogicalType> &input_types,
                                                        idx_t *shared_chunk_bytes, idx_t *shared_remaining_nodes) {
	unique_ptr<Expression> expr;
	try {
		context.RunFunctionInTransaction([&]() {
			BytesReadStream stream(const_data_ptr_cast(bytes.data()), bytes.size());
			bound_parameter_map_t parameters;
			StrictFunctionSerialization functions;
			BinaryDeserializer deserializer(stream);
			DeserializationPolicy policy;
			policy.Disallow(LogicalTypeId::INVALID);
			policy.Disallow(LogicalTypeId::UNBOUND);
			policy.Disallow(LogicalTypeId::LEGACY_AGGREGATE_STATE);
			policy.Disallow(LogicalTypeId::CHAR);
			policy.Disallow(LogicalTypeId::POINTER);
			policy.Disallow(LogicalTypeId::TABLE);
			policy.Disallow(LogicalTypeId::TEMPLATE);
			policy.Disallow(LogicalTypeId::STRING_LITERAL);
			policy.Disallow(LogicalTypeId::INTEGER_LITERAL);
			policy.Disallow(LogicalTypeId::VALIDITY);
			deserializer.SetPolicy(policy);
			WireLimitsGuard limits(deserializer, stream, MAX_WIRE_NESTING_LEVEL, MAX_WIRE_VALUE_NODES);
			deserializer.Set<ClientContext &>(context);
			deserializer.Set<bound_parameter_map_t &>(parameters);
			deserializer.GetSerializationData().SetCustom(functions);
			deserializer.Begin();
			expr = Expression::Deserialize(deserializer);
			deserializer.End();
			if (!expr || stream.Remaining() != 0) {
				throw SerializationException("malformed window range expression");
			}
		});
	} catch (const SerializationException &) {
		throw;
	} catch (const std::exception &ex) {
		throw SerializationException("malformed window range expression: %s", ErrorData(ex).RawMessage());
	}
	ValidateWindowExpression(*expr, input_types, shared_chunk_bytes, shared_remaining_nodes);
	return expr;
}

} // namespace

unique_ptr<Expression> DecodeWindowExpression(ClientContext &context, const string &bytes,
                                              const vector<LogicalType> &input_types) {
	return DecodeWindowExpressionWithBudget(context, bytes, input_types, nullptr, nullptr);
}

WindowHaloInfoData ExtractWindowHaloInfo(ClientContext &context, const ColumnDataCollection &collection,
                                         const WindowHaloSpec &spec, Allocator &allocator, bool compressed) {
	WindowHaloInfoData info;
	info.row_count = collection.Count();
	if (info.row_count == 0) {
		return info;
	}

	const idx_t head_count = MinValue(info.row_count, MaxValue(spec.rows_following, spec.global_first_rows));
	const idx_t tail_count = MinValue(info.row_count, MaxValue(spec.rows_preceding, spec.global_last_rows));
	EncodeRowSlice(collection, 0, head_count, compressed, allocator, info.head_chunks);
	EncodeRowSlice(collection, info.row_count - tail_count, info.row_count, compressed, allocator, info.tail_chunks);

	if (spec.has_range_halo) {
		const OrderModifiers modifiers(spec.range_order_type, spec.range_null_order);
		idx_t halo_expr_chunk_bytes = 0;
		idx_t halo_expr_remaining_nodes = MAX_WINDOW_EXPR_NODES;
		auto order_expr = DecodeWindowExpressionWithBudget(context, spec.range_order_expr, collection.Types(),
		                                                   &halo_expr_chunk_bytes, &halo_expr_remaining_nodes);
		const auto order_type = order_expr->GetReturnType();
		ExpressionExecutor order_exec(context, *order_expr);

		SortKeyEvaluator evaluator(collection, modifiers, allocator);
		DataChunk eval_chunk;
		eval_chunk.Initialize(allocator, {order_type}, 1);

		const auto valid_range = FindValidRange(collection, evaluator, order_exec, eval_chunk);
		if (valid_range.first < valid_range.second) {
			info.has_non_null = true;
			evaluator.EvaluateAt(valid_range.first, order_exec, eval_chunk, info.first_sort_key);
			evaluator.EvaluateAt(valid_range.second - 1, order_exec, eval_chunk, info.last_sort_key);

			for (const auto &expr_bytes : spec.range_leading_exprs) {
				auto bound_expr = DecodeWindowExpressionWithBudget(context, expr_bytes, collection.Types(),
				                                                   &halo_expr_chunk_bytes, &halo_expr_remaining_nodes);
				if (bound_expr->GetReturnType() != order_type) {
					throw SerializationException("window range leading bound type mismatch");
				}
				ExpressionExecutor bound_exec(context, *bound_expr);
				string key;
				if (evaluator.EvaluateAt(valid_range.first, bound_exec, eval_chunk, key)) {
					if (!UnsignedByteLess(info.first_sort_key, key)) {
						if (!info.has_need_leading || UnsignedByteLess(key, info.need_leading_sort_key)) {
							info.has_need_leading = true;
							info.need_leading_sort_key = std::move(key);
						}
					}
				}
			}
			for (const auto &expr_bytes : spec.range_trailing_exprs) {
				auto bound_expr = DecodeWindowExpressionWithBudget(context, expr_bytes, collection.Types(),
				                                                   &halo_expr_chunk_bytes, &halo_expr_remaining_nodes);
				if (bound_expr->GetReturnType() != order_type) {
					throw SerializationException("window range trailing bound type mismatch");
				}
				ExpressionExecutor bound_exec(context, *bound_expr);
				string key;
				if (evaluator.EvaluateAt(valid_range.second - 1, bound_exec, eval_chunk, key)) {
					if (!UnsignedByteLess(key, info.last_sort_key)) {
						if (!info.has_need_trailing || UnsignedByteLess(info.need_trailing_sort_key, key)) {
							info.has_need_trailing = true;
							info.need_trailing_sort_key = std::move(key);
						}
					}
				}
			}
		}
	}
	return info;
}

WindowHaloDelivery ComputeRowHaloDelivery(const WindowHaloSpec &spec, idx_t target, const vector<idx_t> &row_counts,
                                          const vector<unique_ptr<ColumnDataCollection>> &heads,
                                          const vector<unique_ptr<ColumnDataCollection>> &tails, Allocator &allocator,
                                          bool compressed) {
	WindowHaloDelivery delivery;
	const idx_t producer_count = row_counts.size();
	if (target >= producer_count || row_counts[target] == 0) {
		return delivery;
	}
	// Leading halo for `target` comes from producers [0 .. target - 1].
	if (spec.rows_preceding > 0) {
		vector<pair<idx_t, pair<idx_t, idx_t>>> slices;
		idx_t remaining = spec.rows_preceding;
		for (idx_t src = target; src > 0 && remaining > 0; src--) {
			const idx_t j = src - 1;
			const idx_t avail = tails[j] ? tails[j]->Count() : 0;
			if (avail == 0) {
				continue;
			}
			const idx_t take = MinValue(remaining, avail);
			slices.push_back({j, {avail - take, avail}});
			remaining -= take;
		}
		for (auto it = slices.rbegin(); it != slices.rend(); ++it) {
			EncodeRowSlice(*tails[it->first], it->second.first, it->second.second, compressed, allocator,
			               delivery.leading_chunks);
		}
	} else if (spec.global_first_rows > 0) {
		idx_t remaining = spec.global_first_rows;
		for (idx_t j = 0; j < target && remaining > 0; j++) {
			const idx_t avail = heads[j] ? heads[j]->Count() : 0;
			if (avail == 0) {
				continue;
			}
			const idx_t take = MinValue(remaining, avail);
			EncodeRowSlice(*heads[j], 0, take, compressed, allocator, delivery.leading_chunks);
			remaining -= take;
		}
	}

	// Trailing halo for `target` comes from producers [target + 1 .. producer_count - 1].
	if (spec.rows_following > 0) {
		idx_t remaining = spec.rows_following;
		for (idx_t j = target + 1; j < producer_count && remaining > 0; j++) {
			const idx_t avail = heads[j] ? heads[j]->Count() : 0;
			if (avail == 0) {
				continue;
			}
			const idx_t take = MinValue(remaining, avail);
			EncodeRowSlice(*heads[j], 0, take, compressed, allocator, delivery.trailing_chunks);
			remaining -= take;
		}
	} else if (spec.global_last_rows > 0) {
		vector<pair<idx_t, pair<idx_t, idx_t>>> slices;
		idx_t remaining = spec.global_last_rows;
		for (idx_t src = producer_count; src > target + 1 && remaining > 0; src--) {
			const idx_t j = src - 1;
			const idx_t avail = tails[j] ? tails[j]->Count() : 0;
			if (avail == 0) {
				continue;
			}
			const idx_t take = MinValue(remaining, avail);
			slices.push_back({j, {avail - take, avail}});
			remaining -= take;
		}
		for (auto it = slices.rbegin(); it != slices.rend(); ++it) {
			EncodeRowSlice(*tails[it->first], it->second.first, it->second.second, compressed, allocator,
			               delivery.trailing_chunks);
		}
	} else if (spec.global_first_needs_trailing) {
		// For unbounded NTH_VALUE(x, n), early Workers with fewer than n cumulative rows need the next rows in
		// order from downstream Workers so the nth row of the global frame is present.
		idx_t seen_so_far = 0;
		for (idx_t j = 0; j <= target && seen_so_far < spec.global_first_rows; j++) {
			seen_so_far += MinValue(spec.global_first_rows - seen_so_far, row_counts[j]);
		}
		idx_t remaining = spec.global_first_rows - seen_so_far;
		for (idx_t j = target + 1; j < producer_count && remaining > 0; j++) {
			const idx_t avail = heads[j] ? heads[j]->Count() : 0;
			if (avail == 0) {
				continue;
			}
			const idx_t take = MinValue(remaining, avail);
			EncodeRowSlice(*heads[j], 0, take, compressed, allocator, delivery.trailing_chunks);
			remaining -= take;
		}
	}
	return delivery;
}

vector<WindowHaloDelivery> ComputeRowHaloDeliveries(const WindowHaloSpec &spec, const vector<WindowHaloInfoData> &infos,
                                                    Allocator &allocator, bool compressed) {
	const idx_t producer_count = infos.size();
	vector<idx_t> row_counts(producer_count);
	vector<unique_ptr<ColumnDataCollection>> heads;
	vector<unique_ptr<ColumnDataCollection>> tails;
	heads.reserve(producer_count);
	tails.reserve(producer_count);
	for (idx_t p = 0; p < producer_count; p++) {
		row_counts[p] = infos[p].row_count;
		heads.push_back(DecodeChunksToCollection(infos[p].head_chunks, spec.input_types, allocator));
		tails.push_back(DecodeChunksToCollection(infos[p].tail_chunks, spec.input_types, allocator));
	}
	vector<WindowHaloDelivery> deliveries(producer_count);
	for (idx_t target = 0; target < producer_count; target++) {
		deliveries[target] = ComputeRowHaloDelivery(spec, target, row_counts, heads, tails, allocator, compressed);
	}
	return deliveries;
}

vector<vector<WindowHaloRangeSliceRequest>> ComputeRangeHaloRequests(const WindowHaloSpec &spec,
                                                                     const vector<WindowHaloInfoData> &infos) {
	const idx_t producer_count = infos.size();
	vector<vector<WindowHaloRangeSliceRequest>> requests(producer_count);
	if (!spec.has_range_halo) {
		return requests;
	}
	for (idx_t target = 0; target < producer_count; target++) {
		if (!infos[target].has_non_null) {
			continue;
		}
		if (infos[target].has_need_leading) {
			for (idx_t src = 0; src < target; src++) {
				if (!infos[src].has_non_null) {
					continue;
				}
				// Source contributes leading rows iff need_leading <= src.last_sort_key.
				if (!UnsignedByteLess(infos[src].last_sort_key, infos[target].need_leading_sort_key)) {
					WindowHaloRangeSliceRequest req;
					req.target_producer_idx = target;
					req.is_leading = true;
					req.has_min_key = true;
					req.min_sort_key = infos[target].need_leading_sort_key;
					requests[src].push_back(std::move(req));
				}
			}
		}
		if (infos[target].has_need_trailing) {
			for (idx_t src = target + 1; src < producer_count; src++) {
				if (!infos[src].has_non_null) {
					continue;
				}
				// Source contributes trailing rows iff src.first_sort_key <= need_trailing.
				if (!UnsignedByteLess(infos[target].need_trailing_sort_key, infos[src].first_sort_key)) {
					WindowHaloRangeSliceRequest req;
					req.target_producer_idx = target;
					req.is_leading = false;
					req.has_max_key = true;
					req.max_sort_key = infos[target].need_trailing_sort_key;
					requests[src].push_back(std::move(req));
				}
			}
		}
	}
	return requests;
}

vector<vector<string>> ExtractRangeHaloSlices(ClientContext &context, const ColumnDataCollection &collection,
                                              const WindowHaloSpec &spec,
                                              const vector<WindowHaloRangeSliceRequest> &requests, Allocator &allocator,
                                              bool compressed) {
	vector<vector<string>> results(requests.size());
	if (requests.empty() || collection.Count() == 0 || !spec.has_range_halo) {
		return results;
	}
	const OrderModifiers modifiers(spec.range_order_type, spec.range_null_order);
	auto order_expr = DecodeWindowExpression(context, spec.range_order_expr, collection.Types());
	const auto order_type = order_expr->GetReturnType();
	ExpressionExecutor order_exec(context, *order_expr);

	SortKeyEvaluator evaluator(collection, modifiers, allocator);
	DataChunk eval_chunk;
	eval_chunk.Initialize(allocator, {order_type}, 1);

	const auto valid_range = FindValidRange(collection, evaluator, order_exec, eval_chunk);
	if (valid_range.first >= valid_range.second) {
		return results;
	}
	string key_buf;
	for (idx_t req_idx = 0; req_idx < requests.size(); req_idx++) {
		const auto &request = requests[req_idx];
		idx_t begin_row = valid_range.first;
		idx_t end_row = valid_range.second;

		if (request.has_min_key) {
			idx_t lo = valid_range.first;
			idx_t hi = valid_range.second;
			while (lo < hi) {
				const idx_t mid = lo + (hi - lo) / 2;
				evaluator.EvaluateAt(mid, order_exec, eval_chunk, key_buf);
				if (UnsignedByteLess(key_buf, request.min_sort_key)) {
					lo = mid + 1;
				} else {
					hi = mid;
				}
			}
			begin_row = lo;
		}
		if (request.has_max_key) {
			idx_t lo = begin_row;
			idx_t hi = valid_range.second;
			while (lo < hi) {
				const idx_t mid = lo + (hi - lo) / 2;
				evaluator.EvaluateAt(mid, order_exec, eval_chunk, key_buf);
				if (UnsignedByteLess(request.max_sort_key, key_buf)) {
					hi = mid;
				} else {
					lo = mid + 1;
				}
			}
			end_row = lo;
		}
		EncodeRowSlice(collection, begin_row, end_row, compressed, allocator, results[req_idx]);
	}
	return results;
}

vector<string> ExtractRangeHaloSlice(ClientContext &context, const ColumnDataCollection &collection,
                                     const WindowHaloSpec &spec, const WindowHaloRangeSliceRequest &request,
                                     Allocator &allocator, bool compressed) {
	auto slices = ExtractRangeHaloSlices(context, collection, spec, {request}, allocator, compressed);
	return std::move(slices[0]);
}

unique_ptr<ColumnDataCollection> AssembleWindowHaloCollection(const ColumnDataCollection &local_rows,
                                                              const ColumnDataCollection &leading_rows,
                                                              const ColumnDataCollection &trailing_rows,
                                                              const vector<LogicalType> &output_types,
                                                              BufferManager &buffer_manager) {
	auto result = make_uniq<ColumnDataCollection>(buffer_manager, output_types);
	if (local_rows.Count() == 0) {
		return result;
	}
	auto &allocator = buffer_manager.GetBufferAllocator();
	const auto &input_types = local_rows.Types();
	const idx_t input_cols = input_types.size();

	ColumnDataAppendState append_state;
	result->InitializeAppend(append_state);
	// Only allocate storage for the monotonic BIGINT `row_seq` column; input columns and `is_local` are zero-copy.
	vector<bool> initialize_cols(output_types.size(), false);
	initialize_cols[input_cols + 1] = true;
	DataChunk out_chunk;
	out_chunk.Initialize(allocator, output_types, initialize_cols);
	int64_t next_seq = 0;

	const auto append_collection = [&](const ColumnDataCollection &source, bool is_local) {
		if (source.Count() == 0) {
			return;
		}
		ColumnDataScanState scan_state;
		source.InitializeScan(scan_state);
		DataChunk scan_chunk;
		source.InitializeScanChunk(allocator, scan_chunk);
		while (source.Scan(scan_state, scan_chunk)) {
			const idx_t count = scan_chunk.size();
			if (count == 0) {
				continue;
			}
			out_chunk.Reset();
			for (idx_t c = 0; c < input_cols; c++) {
				out_chunk.data[c].Reference(scan_chunk.data[c]);
			}
			out_chunk.data[input_cols].Reference(Value::BOOLEAN(is_local), count_t(count));
			auto seq_writer = FlatVector::Writer<int64_t>(out_chunk.data[input_cols + 1], count);
			for (idx_t r = 0; r < count; r++) {
				seq_writer.WriteValue(next_seq++);
			}
			out_chunk.SetChildCardinality(count);
			result->Append(append_state, out_chunk);
		}
	};

	append_collection(leading_rows, /*is_local=*/false);
	append_collection(local_rows, /*is_local=*/true);
	append_collection(trailing_rows, /*is_local=*/false);
	return result;
}

unique_ptr<ColumnDataCollection> AssembleWindowHaloCollection(const ColumnDataCollection &local_rows,
                                                              const WindowHaloDelivery &delivery,
                                                              const vector<LogicalType> &output_types,
                                                              BufferManager &buffer_manager) {
	if (local_rows.Count() == 0) {
		return make_uniq<ColumnDataCollection>(buffer_manager, output_types);
	}
	auto &allocator = buffer_manager.GetBufferAllocator();
	const auto &input_types = local_rows.Types();
	auto leading = DecodeChunksToCollection(delivery.leading_chunks, input_types, allocator);
	auto trailing = DecodeChunksToCollection(delivery.trailing_chunks, input_types, allocator);
	return AssembleWindowHaloCollection(local_rows, *leading, *trailing, output_types, buffer_manager);
}

} // namespace duckskein
} // namespace duckdb
