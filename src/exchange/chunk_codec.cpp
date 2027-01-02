#include "duckskein/exchange/chunk_codec.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/variant.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/sequence_vector.hpp"
#include "duckdb/common/vector/shredded_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/variant/variant_shredding.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "lz4.hpp"

#include <algorithm>
#include <array>
#include <functional>
#include <string_view>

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

// Reads typed elements and validity from FLAT, CONSTANT, or DICTIONARY vectors without relying on Vector::size().
template <class T>
struct VectorAccess {
	VectorType vector_type = VectorType::FLAT_VECTOR;
	UnifiedVectorFormat dict_data;
	const T *direct_data = nullptr;
	optional_ptr<const ValidityMask> direct_validity;

	explicit VectorAccess(const Vector &vector) : vector_type(vector.GetVectorType()) {
		if (vector_type == VectorType::DICTIONARY_VECTOR) {
			vector.ToUnifiedFormat(dict_data);
			direct_data = UnifiedVectorFormat::GetData<T>(dict_data);
		} else {
			direct_data = FlatVector::GetData<T>(vector);
			direct_validity = &vector.Buffer().GetValidityMask();
		}
	}

	bool IsValid(idx_t i) const {
		if (vector_type == VectorType::CONSTANT_VECTOR) {
			return direct_validity->RowIsValid(0);
		}
		if (vector_type == VectorType::DICTIONARY_VECTOR) {
			return dict_data.validity.RowIsValid(dict_data.sel->get_index(i));
		}
		return direct_validity->RowIsValid(i);
	}

	const T &Get(idx_t i) const {
		if (vector_type == VectorType::CONSTANT_VECTOR) {
			return direct_data[0];
		}
		if (vector_type == VectorType::DICTIONARY_VECTOR) {
			return direct_data[dict_data.sel->get_index(i)];
		}
		return direct_data[i];
	}

	idx_t ResolvedIndex(idx_t i) const {
		if (vector_type == VectorType::CONSTANT_VECTOR) {
			return 0;
		}
		if (vector_type == VectorType::DICTIONARY_VECTOR) {
			return dict_data.sel->get_index(i);
		}
		return i;
	}
};

// Reads row validity for any already-validated vector without relying on Vector::size() (which DataChunk::DecodeRows
// sets after per-column deserialization). For SHREDDED_VECTOR, matches VariantIterator::RowIsValid so a shredded
// wrapper whose typed_value is NULL and untyped_value_index is absent/NULL/0 is treated as SQL NULL.
struct VectorValidityView {
	VectorType vector_type = VectorType::FLAT_VECTOR;
	UnifiedVectorFormat dict_data;
	optional_ptr<const ValidityMask> direct_validity;
	unique_ptr<VectorValidityView> shredded_typed_validity;
	unique_ptr<VectorAccess<uint32_t>> shredded_untyped_access;

	explicit VectorValidityView(const Vector &vector) {
		const Vector *target = &vector;
		const bool is_shredded = target->GetVectorType() == VectorType::SHREDDED_VECTOR;
		if (is_shredded) {
			target = &ShreddedVector::GetShreddedVector(*target);
		}
		vector_type = target->GetVectorType();
		if (vector_type == VectorType::DICTIONARY_VECTOR) {
			target->ToUnifiedFormat(dict_data);
		} else if (vector_type != VectorType::SEQUENCE_VECTOR) {
			direct_validity = &target->Buffer().GetValidityMask();
		}
		if (is_shredded && target->GetType().id() == LogicalTypeId::STRUCT) {
			const auto &fields = StructVector::GetEntries(*target);
			shredded_typed_validity = make_uniq<VectorValidityView>(fields[0]);
			if (fields.size() > 1) {
				shredded_untyped_access = make_uniq<VectorAccess<uint32_t>>(fields[1]);
			}
		}
	}

	bool CanHaveNull() const {
		if (vector_type == VectorType::SEQUENCE_VECTOR) {
			return false;
		}
		const bool outer_nullable = vector_type == VectorType::DICTIONARY_VECTOR ? dict_data.validity.CanHaveNull()
		                                                                         : direct_validity->CanHaveNull();
		if (outer_nullable) {
			return true;
		}
		return shredded_typed_validity && shredded_typed_validity->CanHaveNull();
	}

	bool IsValid(idx_t i) const {
		if (vector_type == VectorType::SEQUENCE_VECTOR) {
			return true;
		}
		const idx_t idx = vector_type == VectorType::CONSTANT_VECTOR
		                      ? 0
		                      : (vector_type == VectorType::DICTIONARY_VECTOR ? dict_data.sel->get_index(i) : i);
		const bool outer_valid = vector_type == VectorType::DICTIONARY_VECTOR ? dict_data.validity.RowIsValid(idx)
		                                                                      : direct_validity->RowIsValid(idx);
		if (!outer_valid) {
			return false;
		}
		if (!shredded_typed_validity) {
			return true;
		}
		if (shredded_typed_validity->IsValid(idx)) {
			return true;
		}
		return shredded_untyped_access && shredded_untyped_access->IsValid(idx) &&
		       shredded_untyped_access->Get(idx) > 0;
	}
};

bool SequenceBounds(PhysicalType physical, int64_t &min_value, int64_t &max_value) {
	switch (physical) {
	case PhysicalType::INT8:
		min_value = NumericLimits<int8_t>::Minimum();
		max_value = NumericLimits<int8_t>::Maximum();
		return true;
	case PhysicalType::INT16:
		min_value = NumericLimits<int16_t>::Minimum();
		max_value = NumericLimits<int16_t>::Maximum();
		return true;
	case PhysicalType::INT32:
		min_value = NumericLimits<int32_t>::Minimum();
		max_value = NumericLimits<int32_t>::Maximum();
		return true;
	case PhysicalType::INT64:
		min_value = NumericLimits<int64_t>::Minimum();
		max_value = NumericLimits<int64_t>::Maximum();
		return true;
	default:
		return false;
	}
}

bool IsSupportedShreddedScalar(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::UUID:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::BIGNUM:
	case LogicalTypeId::BIT:
	case LogicalTypeId::GEOMETRY:
		return true;
	default:
		return false;
	}
}

// Validates that a shredded VARIANT node conforms to DuckDB's shredded layout: either a flattened scalar/LIST or
// STRUCT(typed_value <scalar|LIST|non-empty OBJECT STRUCT>, [untyped_value_index UINTEGER]).
void ValidateShreddedNode(const LogicalType &type) {
	if (type.id() == LogicalTypeId::STRUCT) {
		const auto &children = StructType::GetChildTypes(type);
		if (children.empty() || children.size() > 2 || children[0].first.GetIdentifierName() != "typed_value") {
			throw SerializationException("shredded variant wrapper must have typed_value and optional overlay");
		}
		if (children.size() == 2 && (children[1].first.GetIdentifierName() != "untyped_value_index" ||
		                             children[1].second != LogicalType::UINTEGER)) {
			throw SerializationException("shredded variant overlay must be untyped_value_index UINTEGER");
		}
		const auto &typed_value = children[0].second;
		if (typed_value.id() == LogicalTypeId::STRUCT) {
			if (StructType::GetChildTypes(typed_value).empty()) {
				throw SerializationException("shredded variant object must have at least one field");
			}
			unordered_set<string> field_names;
			for (const auto &field : StructType::GetChildTypes(typed_value)) {
				const auto &name = field.first.GetIdentifierName();
				if (!field_names.insert(name).second) {
					throw SerializationException("shredded variant object contains duplicate field name");
				}
				ValidateShreddedNode(field.second);
			}
			return;
		}
		if (typed_value.id() == LogicalTypeId::LIST) {
			ValidateShreddedNode(ListType::GetChildType(typed_value));
			return;
		}
		if (!IsSupportedShreddedScalar(typed_value)) {
			throw SerializationException("unsupported shredded variant typed_value type");
		}
		return;
	}
	if (type.id() == LogicalTypeId::LIST) {
		ValidateShreddedNode(ListType::GetChildType(type));
		return;
	}
	if (!IsSupportedShreddedScalar(type)) {
		throw SerializationException("unsupported shredded variant leaf type");
	}
}

bool ShreddedTypeHasOverlay(const LogicalType &type) {
	if (type.id() == LogicalTypeId::STRUCT) {
		const auto &children = StructType::GetChildTypes(type);
		if (children.size() == 2) {
			return true;
		}
		const auto &typed_value = children[0].second;
		if (typed_value.id() == LogicalTypeId::STRUCT) {
			for (const auto &field : StructType::GetChildTypes(typed_value)) {
				if (ShreddedTypeHasOverlay(field.second)) {
					return true;
				}
			}
		} else if (typed_value.id() == LogicalTypeId::LIST) {
			return ShreddedTypeHasOverlay(ListType::GetChildType(typed_value));
		}
		return false;
	}
	if (type.id() == LogicalTypeId::LIST) {
		return ShreddedTypeHasOverlay(ListType::GetChildType(type));
	}
	return false;
}

void ValidateBitPayload(const_data_ptr_t data, idx_t len) {
	if (len < 2 || data[0] >= 8) {
		throw SerializationException("invalid BIT value in vector");
	}
	const auto padding = data[0];
	if (padding != 0) {
		const auto padding_mask = static_cast<uint8_t>(0xFFU << (8 - padding));
		if ((data[1] & padding_mask) != padding_mask) {
			throw SerializationException("invalid BIT padding bits in vector");
		}
	}
}

bool TryDecodeVarintU32(const_data_ptr_t data, idx_t size, idx_t &offset, uint32_t &out) {
	uint32_t result = 0;
	uint8_t shift = 0;
	while (offset < size) {
		const uint8_t byte = data[offset++];
		if (shift >= 32 || (shift == 28 && (byte & 0x70U) != 0)) {
			return false;
		}
		result |= static_cast<uint32_t>(byte & 0x7FU) << shift;
		if ((byte & 0x80U) == 0) {
			out = result;
			return true;
		}
		shift += 7;
	}
	return false;
}

idx_t VariantFixedPayloadSize(VariantLogicalType type_id) {
	switch (type_id) {
	case VariantLogicalType::VARIANT_NULL:
	case VariantLogicalType::BOOL_TRUE:
	case VariantLogicalType::BOOL_FALSE:
		return 0;
	case VariantLogicalType::INT8:
	case VariantLogicalType::UINT8:
		return sizeof(uint8_t);
	case VariantLogicalType::INT16:
	case VariantLogicalType::UINT16:
		return sizeof(uint16_t);
	case VariantLogicalType::INT32:
	case VariantLogicalType::UINT32:
	case VariantLogicalType::FLOAT:
	case VariantLogicalType::DATE:
		return sizeof(uint32_t);
	case VariantLogicalType::INT64:
	case VariantLogicalType::UINT64:
	case VariantLogicalType::DOUBLE:
	case VariantLogicalType::TIME_MICROS:
	case VariantLogicalType::TIME_NANOS:
	case VariantLogicalType::TIMESTAMP_SEC:
	case VariantLogicalType::TIMESTAMP_MILIS:
	case VariantLogicalType::TIMESTAMP_MICROS:
	case VariantLogicalType::TIMESTAMP_NANOS:
	case VariantLogicalType::TIME_MICROS_TZ:
	case VariantLogicalType::TIMESTAMP_MICROS_TZ:
	case VariantLogicalType::TIMESTAMP_NANOS_TZ:
		return sizeof(uint64_t);
	case VariantLogicalType::INT128:
	case VariantLogicalType::UINT128:
	case VariantLogicalType::UUID:
	case VariantLogicalType::INTERVAL:
		return sizeof(interval_t);
	default:
		return DConstants::INVALID_INDEX;
	}
}

idx_t SaturatingAdd(idx_t a, idx_t b) {
	return a > NumericLimits<idx_t>::Maximum() - b ? NumericLimits<idx_t>::Maximum() : a + b;
}

idx_t SaturatingMul(idx_t a, idx_t b) {
	if (a == 0 || b == 0) {
		return 0;
	}
	return a > NumericLimits<idx_t>::Maximum() / b ? NumericLimits<idx_t>::Maximum() : a * b;
}

// Wire-size-scaled validation budget that prevents quadratic/cubic CPU amplification on overlapping list entries
// or repeated VARIANT blob slices and bounds implicit flattening allocations during DICTIONARY_VECTOR Slice().
struct DecodeValidationBudget {
	static constexpr idx_t MIN_STEPS = 1000000ULL;
	static constexpr idx_t MIN_UTF8_BYTES = 1048576ULL;
	static constexpr idx_t MIN_SLICE_BYTES = 1048576ULL;
	static constexpr idx_t MAX_LIST_MATERIALIZE_BYTES = ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES;

	idx_t remaining_steps;
	idx_t remaining_utf8_bytes;
	idx_t remaining_slice_bytes;
	idx_t remaining_list_bytes;

	explicit DecodeValidationBudget(idx_t wire_bytes)
	    : remaining_steps(MaxValue<idx_t>(MIN_STEPS, SaturatingMul(wire_bytes, 4ULL))),
	      remaining_utf8_bytes(MaxValue<idx_t>(MIN_UTF8_BYTES, SaturatingMul(wire_bytes, 4ULL))),
	      remaining_slice_bytes(MaxValue<idx_t>(MIN_SLICE_BYTES, SaturatingMul(wire_bytes, 8ULL))),
	      remaining_list_bytes(MAX_LIST_MATERIALIZE_BYTES) {
	}

	void ConsumeSteps(idx_t steps, const char *detail) {
		if (steps > remaining_steps) {
			throw SerializationException("%s", detail);
		}
		remaining_steps -= steps;
	}

	void ConsumeUtf8Bytes(idx_t bytes) {
		if (bytes > remaining_utf8_bytes) {
			throw SerializationException("UTF-8 validation bytes exceed wire budget");
		}
		remaining_utf8_bytes -= bytes;
	}

	void ConsumeSliceBytes(idx_t bytes) {
		if (bytes > remaining_slice_bytes) {
			throw SerializationException("dictionary slice materialization exceeds wire budget");
		}
		remaining_slice_bytes -= bytes;
	}

	void ConsumeListBytes(idx_t bytes) {
		if (bytes > remaining_list_bytes) {
			throw SerializationException("list materialization exceeds wire budget");
		}
		remaining_list_bytes -= bytes;
	}
};

idx_t EstimateFlattenInPlaceBytes(const Vector &vec, idx_t elem_count, bool reject_shredded = false);

// Upper-bound bytes allocated by FlattenSlice(sel, count) on a vector of any representation.
idx_t EstimateFlatMaterializedBytes(const Vector &vec, idx_t count, bool reject_shredded = false) {
	const auto vtype = vec.GetVectorType();
	const auto &type = vec.GetType();
	const auto physical = type.InternalType();
	const idx_t alloc_count = MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE);
	const idx_t validity_bytes = ValidityMask::ValidityMaskSize(alloc_count);
	if (vtype == VectorType::SHREDDED_VECTOR) {
		if (reject_shredded) {
			// Flattening a SHREDDED_VECTOR invokes VariantUtils::UnshredVariantData on DefaultAllocator, which can
			// amplify nested CONSTANT_VECTOR lists into gigabytes. Vector::Serialize flattens ARRAY descendants before
			// serialization, so legitimate wire payloads never require implicit unshredding during DICTIONARY Slice().
			return NumericLimits<idx_t>::Maximum();
		}
		return SaturatingAdd(
		    validity_bytes,
		    SaturatingAdd(EstimateFlatMaterializedBytes(ShreddedVector::GetUnshreddedVector(vec), count, false),
		                  EstimateFlatMaterializedBytes(ShreddedVector::GetShreddedVector(vec), count, false)));
	}
	if (vtype == VectorType::DICTIONARY_VECTOR) {
		return SaturatingAdd(SaturatingMul(count, sizeof(sel_t)),
		                     EstimateFlatMaterializedBytes(DictionaryVector::Child(vec), count, reject_shredded));
	}
	if (vtype == VectorType::SEQUENCE_VECTOR) {
		const idx_t elem_size = MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL);
		return SaturatingAdd(validity_bytes, SaturatingMul(alloc_count, elem_size));
	}
	if (physical == PhysicalType::ARRAY) {
		const idx_t array_size = ArrayType::GetSize(type);
		if (count > NumericLimits<uint32_t>::Maximum() / array_size) {
			return NumericLimits<idx_t>::Maximum();
		}
		const idx_t child_count = count * array_size;
		const idx_t child_sel_bytes = SaturatingMul(child_count, sizeof(sel_t));
		return SaturatingAdd(SaturatingAdd(validity_bytes, child_sel_bytes),
		                     EstimateFlatMaterializedBytes(ArrayVector::GetChild(vec), child_count, reject_shredded));
	}
	if (physical == PhysicalType::STRUCT) {
		idx_t total = validity_bytes;
		for (const auto &child : StructVector::GetEntries(vec)) {
			total = SaturatingAdd(total, EstimateFlatMaterializedBytes(child, count, reject_shredded));
		}
		return total;
	}
	if (physical == PhysicalType::LIST) {
		const idx_t entries_bytes = SaturatingAdd(validity_bytes, SaturatingMul(alloc_count, sizeof(list_entry_t)));
		return SaturatingAdd(entries_bytes, EstimateFlattenInPlaceBytes(ListVector::GetChild(vec),
		                                                                ListVector::GetListSize(vec), reject_shredded));
	}
	const idx_t elem_size = MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL);
	return SaturatingAdd(validity_bytes, SaturatingMul(alloc_count, elem_size));
}

// Upper-bound bytes allocated by Vector::Flatten() in place on elem_count elements.
idx_t EstimateFlattenInPlaceBytes(const Vector &vec, idx_t elem_count, bool reject_shredded) {
	if (vec.GetVectorType() != VectorType::FLAT_VECTOR) {
		return EstimateFlatMaterializedBytes(vec, elem_count, reject_shredded);
	}
	const auto &type = vec.GetType();
	const auto physical = type.InternalType();
	if (physical == PhysicalType::STRUCT) {
		idx_t total = 0;
		for (const auto &child : StructVector::GetEntries(vec)) {
			total = SaturatingAdd(total, EstimateFlattenInPlaceBytes(child, elem_count, reject_shredded));
		}
		return total;
	}
	if (physical == PhysicalType::LIST) {
		return EstimateFlattenInPlaceBytes(ListVector::GetChild(vec), ListVector::GetListSize(vec), reject_shredded);
	}
	if (physical == PhysicalType::ARRAY) {
		const idx_t array_size = ArrayType::GetSize(type);
		return EstimateFlattenInPlaceBytes(ArrayVector::GetChild(vec), SaturatingMul(elem_count, array_size),
		                                   reject_shredded);
	}
	return 0;
}

// Upper-bound bytes allocated by Vector::Slice(sel, count) before calling dict.Slice(sel, count).
idx_t EstimateSliceFlattenBytes(const Vector &vec, idx_t count) {
	const auto vtype = vec.GetVectorType();
	if (vtype == VectorType::CONSTANT_VECTOR) {
		return 0;
	}
	if (vtype == VectorType::DICTIONARY_VECTOR) {
		return SaturatingMul(count, sizeof(sel_t));
	}
	if (vtype == VectorType::SEQUENCE_VECTOR) {
		return EstimateFlatMaterializedBytes(vec, count, /*reject_shredded=*/true);
	}
	if (vtype == VectorType::SHREDDED_VECTOR) {
		const idx_t validity_bytes = ValidityMask::ValidityMaskSize(MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
		const idx_t parts_bytes =
		    SaturatingAdd(EstimateSliceFlattenBytes(ShreddedVector::GetUnshreddedVector(vec), count),
		                  EstimateSliceFlattenBytes(ShreddedVector::GetShreddedVector(vec), count));
		return SaturatingAdd(validity_bytes, parts_bytes);
	}
	const auto &type = vec.GetType();
	const auto physical = type.InternalType();
	if (physical == PhysicalType::ARRAY) {
		return EstimateFlatMaterializedBytes(vec, count, /*reject_shredded=*/true);
	}
	if (physical == PhysicalType::STRUCT) {
		idx_t total = ValidityMask::ValidityMaskSize(MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
		for (const auto &child : StructVector::GetEntries(vec)) {
			total = SaturatingAdd(total, EstimateSliceFlattenBytes(child, count));
		}
		return total;
	}
	if (physical == PhysicalType::LIST) {
		const idx_t alloc_count = MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE);
		const idx_t entries_bytes = SaturatingAdd(ValidityMask::ValidityMaskSize(alloc_count),
		                                          SaturatingMul(alloc_count, sizeof(list_entry_t)));
		return SaturatingAdd(
		    entries_bytes, EstimateFlattenInPlaceBytes(ListVector::GetChild(vec), ListVector::GetListSize(vec), false));
	}
	return 0;
}

// Sweep-line maximum overlap depth across non-empty valid list entries using DuckDB-accounted allocator memory.
idx_t ComputeListMaxOverlap(const list_entry_t *entries, const ValidityMask &validity, idx_t count,
                            idx_t non_empty_entries, Allocator &allocator) {
	if (non_empty_entries == 0) {
		return 0;
	}
	struct RangeEvent {
		idx_t pos;
		int delta;
	};
	const idx_t event_count = non_empty_entries * 2;
	auto events_buf = allocator.Allocate(event_count * sizeof(RangeEvent));
	auto *events = reinterpret_cast<RangeEvent *>(events_buf.get());
	idx_t idx = 0;
	for (idx_t i = 0; i < count; i++) {
		if (validity.RowIsValid(i) && entries[i].length > 0) {
			events[idx++] = RangeEvent {entries[i].offset, 1};
			events[idx++] = RangeEvent {entries[i].offset + entries[i].length, -1};
		}
	}
	std::sort(events, events + idx, [](const RangeEvent &a, const RangeEvent &b) {
		return a.pos != b.pos ? a.pos < b.pos : a.delta < b.delta;
	});
	idx_t cur_overlap = 0;
	idx_t max_overlap = 0;
	for (idx_t i = 0; i < idx; i++) {
		cur_overlap = static_cast<idx_t>(static_cast<int64_t>(cur_overlap) + events[i].delta);
		if (cur_overlap > max_overlap) {
			max_overlap = cur_overlap;
		}
	}
	return max_overlap;
}

// Upper-bound bytes materialized into DefaultAllocator when flattening/copying/unshredding `elem_count` elements
// replicated `fanout` times, including full string/blob/geometry/bignum/bit payload bytes.
idx_t EstimateExpandedDataBytes(const Vector &vec, idx_t elem_count, idx_t fanout, Allocator &allocator) {
	if (elem_count == 0 || fanout == 0) {
		return 0;
	}
	const auto vtype = vec.GetVectorType();
	const auto &type = vec.GetType();
	const auto physical = type.InternalType();
	if (vtype == VectorType::SHREDDED_VECTOR) {
		return SaturatingAdd(
		    EstimateExpandedDataBytes(ShreddedVector::GetUnshreddedVector(vec), elem_count, fanout, allocator),
		    EstimateExpandedDataBytes(ShreddedVector::GetShreddedVector(vec), elem_count, fanout, allocator));
	}
	if (vtype == VectorType::SEQUENCE_VECTOR) {
		return SaturatingMul(SaturatingMul(elem_count, fanout), MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL));
	}
	if (vtype == VectorType::DICTIONARY_VECTOR) {
		if (physical == PhysicalType::VARCHAR) {
			UnifiedVectorFormat uf;
			vec.ToUnifiedFormat(uf);
			const auto *strings = UnifiedVectorFormat::GetData<string_t>(uf);
			idx_t total = 0;
			for (idx_t i = 0; i < elem_count; i++) {
				const auto sel_idx = uf.sel->get_index(i);
				const idx_t row_bytes = uf.validity.RowIsValid(sel_idx) ? strings[sel_idx].GetSize() : 0ULL;
				total = SaturatingAdd(total, SaturatingAdd(row_bytes, sizeof(string_t)));
			}
			return SaturatingMul(total, fanout);
		}
		const auto &child = DictionaryVector::Child(vec);
		const auto &sel = DictionaryVector::SelVector(vec);
		idx_t dict_count = child.size();
		if (dict_count == 0) {
			for (idx_t i = 0; i < elem_count; i++) {
				dict_count = MaxValue<idx_t>(dict_count, sel.get_index(i) + 1);
			}
		}
		if (dict_count == 0) {
			return 0;
		}
		auto counts_buf = allocator.Allocate(dict_count * sizeof(uint32_t));
		auto *counts = reinterpret_cast<uint32_t *>(counts_buf.get());
		std::fill_n(counts, dict_count, 0U);
		idx_t max_dup = 0;
		for (idx_t i = 0; i < elem_count; i++) {
			const auto idx = sel.get_index(i);
			if (idx < dict_count) {
				const idx_t freq = ++counts[idx];
				if (freq > max_dup) {
					max_dup = freq;
				}
			}
		}
		counts_buf.Reset();
		return EstimateExpandedDataBytes(child, dict_count, SaturatingMul(fanout, MaxValue<idx_t>(max_dup, 1ULL)),
		                                 allocator);
	}
	const bool is_const = vtype == VectorType::CONSTANT_VECTOR;
	const idx_t phys_count = is_const ? 1ULL : elem_count;
	const idx_t eff_fanout = is_const ? SaturatingMul(fanout, elem_count) : fanout;
	if (physical == PhysicalType::VARCHAR) {
		const auto *strings = FlatVector::GetData<string_t>(vec);
		const auto &validity = vec.Buffer().GetValidityMask();
		idx_t total = 0;
		for (idx_t i = 0; i < phys_count; i++) {
			const idx_t row_bytes = validity.RowIsValid(i) ? strings[i].GetSize() : 0ULL;
			total = SaturatingAdd(total, SaturatingAdd(row_bytes, sizeof(string_t)));
		}
		return SaturatingMul(total, eff_fanout);
	}
	if (physical == PhysicalType::STRUCT) {
		idx_t total = ValidityMask::ValidityMaskSize(SaturatingMul(phys_count, eff_fanout));
		for (const auto &child : StructVector::GetEntries(vec)) {
			total = SaturatingAdd(total, EstimateExpandedDataBytes(child, phys_count, eff_fanout, allocator));
		}
		return total;
	}
	if (physical == PhysicalType::ARRAY) {
		const idx_t array_size = ArrayType::GetSize(type);
		const idx_t child_count = SaturatingMul(phys_count, array_size);
		const idx_t sel_bytes =
		    eff_fanout > 1 ? SaturatingMul(SaturatingMul(child_count, eff_fanout), sizeof(sel_t)) : 0ULL;
		return SaturatingAdd(sel_bytes,
		                     EstimateExpandedDataBytes(ArrayVector::GetChild(vec), child_count, eff_fanout, allocator));
	}
	if (physical == PhysicalType::LIST) {
		const auto *entries = FlatVector::GetData<list_entry_t>(vec);
		const auto &validity = vec.Buffer().GetValidityMask();
		const idx_t list_size = ListVector::GetListSize(vec);
		idx_t sum_lengths = 0;
		idx_t non_empty = 0;
		idx_t prev_end = 0;
		bool disjoint = true;
		for (idx_t i = 0; i < phys_count; i++) {
			if (validity.RowIsValid(i) && entries[i].length > 0) {
				sum_lengths = SaturatingAdd(sum_lengths, entries[i].length);
				non_empty++;
				if (entries[i].offset < prev_end) {
					disjoint = false;
				}
				prev_end = MaxValue<idx_t>(prev_end, entries[i].offset + entries[i].length);
			}
		}
		const idx_t max_overlap = disjoint ? (non_empty > 0 ? 1ULL : 0ULL)
		                                   : ComputeListMaxOverlap(entries, validity, phys_count, non_empty, allocator);
		const idx_t sel_bytes = SaturatingMul(SaturatingMul(eff_fanout, sum_lengths), sizeof(sel_t));
		const idx_t child_fanout = list_size > 0 ? MaxValue<idx_t>(1ULL, SaturatingMul(eff_fanout, max_overlap)) : 0ULL;
		return SaturatingAdd(sel_bytes,
		                     EstimateExpandedDataBytes(ListVector::GetChild(vec), list_size, child_fanout, allocator));
	}
	return SaturatingMul(SaturatingMul(phys_count, eff_fanout), MaxValue<idx_t>(GetTypeIdSize(physical), 1ULL));
}

idx_t EstimateChunkMaterializedBytes(const DataChunk &chunk, Allocator &allocator) {
	const idx_t rows = chunk.size();
	if (rows <= 1) {
		return 0;
	}
	idx_t total = 0;
	for (idx_t col = 0; col < chunk.ColumnCount(); col++) {
		const auto &vec = chunk.data[col];
		const auto vtype = vec.GetVectorType();
		const auto physical = vec.GetType().InternalType();
		if (vtype == VectorType::FLAT_VECTOR && TypeIsConstantSize(physical)) {
			total = SaturatingAdd(total, SaturatingMul(rows, GetTypeIdSize(physical)));
			continue;
		}
		total = SaturatingAdd(total, EstimateExpandedDataBytes(vec, rows, 1ULL, allocator));
	}
	return total;
}

struct StringTBlobHash {
	size_t operator()(const string_t &s) const noexcept {
		return std::hash<std::string_view> {}(std::string_view(s.GetData(), s.GetSize()));
	}
};

static constexpr idx_t MAX_VARIANT_DEDUP_ROWS = 65536ULL;

struct IdxArrayHash {
	template <size_t N>
	size_t operator()(const std::array<idx_t, N> &arr) const noexcept {
		size_t h = 0;
		for (idx_t v : arr) {
			h ^= std::hash<idx_t> {}(v) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
		}
		return h;
	}
};

// Zero-copy view over a validated SHREDDED_VECTOR unshredded STRUCT for overlay validation.
struct UnshreddedView {
	static constexpr idx_t MAX_NON_ROOTS_CACHE_ENTRIES = 16384ULL;
	static constexpr idx_t MAX_NON_ROOTS_CACHE_BYTES = 8ULL * 1024ULL * 1024ULL;

	struct NonRootsBitmap {
		AllocatedData bits;
		idx_t num_values = 0;
	};

	bool struct_const = false;
	const ValidityMask &validity;
	VectorAccess<list_entry_t> keys_list;
	bool keys_child_const = false;
	VectorAccess<string_t> keys_strings;
	VectorAccess<list_entry_t> children_list;
	bool children_child_const = false;
	VectorAccess<uint32_t> child_keys_index;
	VectorAccess<uint32_t> child_values_index;
	VectorAccess<list_entry_t> values_list;
	bool values_child_const = false;
	VectorAccess<uint8_t> value_type_ids;
	VectorAccess<uint32_t> value_byte_offsets;
	VectorAccess<string_t> data_blobs;
	AllocatedData flat_blob_ids_buf;
	idx_t *flat_blob_ids_ptr = nullptr;
	mutable unordered_map<std::array<idx_t, 7>, NonRootsBitmap, IdxArrayHash> non_roots_cache;
	mutable idx_t non_roots_cache_bytes = 0;
	mutable bool has_scratch_non_roots = false;
	mutable std::array<idx_t, 7> scratch_non_roots_key {};
	mutable NonRootsBitmap scratch_non_roots;

	UnshreddedView(const Vector &unshredded, idx_t row_count, Allocator &allocator)
	    : struct_const(unshredded.GetVectorType() == VectorType::CONSTANT_VECTOR),
	      validity(unshredded.Buffer().GetValidityMask()), keys_list(StructVector::GetEntries(unshredded)[0]),
	      keys_child_const(ListVector::GetChild(StructVector::GetEntries(unshredded)[0]).GetVectorType() ==
	                       VectorType::CONSTANT_VECTOR),
	      keys_strings(ListVector::GetChild(StructVector::GetEntries(unshredded)[0])),
	      children_list(StructVector::GetEntries(unshredded)[1]),
	      children_child_const(ListVector::GetChild(StructVector::GetEntries(unshredded)[1]).GetVectorType() ==
	                           VectorType::CONSTANT_VECTOR),
	      child_keys_index(StructVector::GetEntries(ListVector::GetChild(StructVector::GetEntries(unshredded)[1]))[0]),
	      child_values_index(
	          StructVector::GetEntries(ListVector::GetChild(StructVector::GetEntries(unshredded)[1]))[1]),
	      values_list(StructVector::GetEntries(unshredded)[2]),
	      values_child_const(ListVector::GetChild(StructVector::GetEntries(unshredded)[2]).GetVectorType() ==
	                         VectorType::CONSTANT_VECTOR),
	      value_type_ids(StructVector::GetEntries(ListVector::GetChild(StructVector::GetEntries(unshredded)[2]))[0]),
	      value_byte_offsets(
	          StructVector::GetEntries(ListVector::GetChild(StructVector::GetEntries(unshredded)[2]))[1]),
	      data_blobs(StructVector::GetEntries(unshredded)[3]) {
		if (!struct_const && data_blobs.vector_type == VectorType::FLAT_VECTOR) {
			D_ASSERT(row_count > 0);
			// Intern identical FLAT_VECTOR blob payloads up to MAX_VARIANT_DEDUP_ROWS so memoization stays O(1) while
			// bounding map growth on high-cardinality LIST(VARIANT) vectors and tracking array memory in Allocator.
			flat_blob_ids_buf = allocator.Allocate(row_count * sizeof(idx_t));
			flat_blob_ids_ptr = reinterpret_cast<idx_t *>(flat_blob_ids_buf.get());
			memset(flat_blob_ids_ptr, 0, row_count * sizeof(idx_t));
			unordered_map<string_t, idx_t, StringTBlobHash> blob_ids;
			for (idx_t r = 0; r < row_count; r++) {
				if (!validity.RowIsValid(r)) {
					continue;
				}
				const auto blob = data_blobs.Get(r);
				const auto it = blob_ids.find(blob);
				if (it != blob_ids.end()) {
					flat_blob_ids_ptr[r] = it->second;
				} else if (blob_ids.size() < MAX_VARIANT_DEDUP_ROWS) {
					const idx_t next_id = blob_ids.size();
					blob_ids.emplace(blob, next_id);
					flat_blob_ids_ptr[r] = next_id;
				} else {
					flat_blob_ids_ptr[r] = MAX_VARIANT_DEDUP_ROWS + r;
				}
			}
		}
	}

	bool IsSingleRow() const {
		return struct_const || (!validity.CanHaveNull() && values_list.vector_type == VectorType::CONSTANT_VECTOR &&
		                        keys_list.vector_type == VectorType::CONSTANT_VECTOR &&
		                        children_list.vector_type == VectorType::CONSTANT_VECTOR &&
		                        data_blobs.vector_type == VectorType::CONSTANT_VECTOR);
	}

	bool RowValid(idx_t row) const {
		return validity.RowIsValid(struct_const ? 0 : row);
	}

	list_entry_t ValuesEntry(idx_t row) const {
		return values_list.Get(struct_const ? 0 : row);
	}

	// Uniquely identifies all unshredded row data consulted by ShreddedOverlayNode for memoizing repeated rows.
	std::array<idx_t, 7> RowStateKey(idx_t row) const {
		if (!RowValid(row)) {
			return {0, 0, 0, 0, 0, 0, 0};
		}
		const idx_t r = struct_const ? 0 : row;
		const auto ke = keys_list.Get(r);
		const auto ce = children_list.Get(r);
		const auto ve = values_list.Get(r);
		const idx_t blob_id = flat_blob_ids_ptr ? flat_blob_ids_ptr[r] : data_blobs.ResolvedIndex(r);
		return {ke.offset, ke.length, ce.offset, ce.length, ve.offset + 1, ve.length, blob_id};
	}

	uint8_t ValueType(list_entry_t entry, uint32_t idx) const {
		return value_type_ids.Get(values_child_const ? 0 : entry.offset + idx);
	}

	bool IsNonRootValue(idx_t row, uint32_t val_idx, DecodeValidationBudget &budget, Allocator &allocator) const {
		const idx_t r = struct_const ? 0 : row;
		const auto children_entry = children_list.Get(r);
		if (children_entry.length == 0) {
			return false;
		}
		const auto TestBit = [](const NonRootsBitmap &bm, uint32_t idx) -> bool {
			return idx < bm.num_values && ((bm.bits.get()[idx >> 3] & static_cast<uint8_t>(1U << (idx & 7U))) != 0);
		};
		const auto ukey = RowStateKey(row);
		const auto it = non_roots_cache.find(ukey);
		if (it != non_roots_cache.end()) {
			return TestBit(it->second, val_idx);
		}
		if (has_scratch_non_roots && scratch_non_roots_key == ukey) {
			return TestBit(scratch_non_roots, val_idx);
		}
		const auto values_entry = values_list.Get(r);
		// Charge budget before allocating the bitmap so crafted oversized rows fail before touching Allocator.
		budget.ConsumeSteps(values_entry.length, "shredded variant overlay expansion exceeds limit");
		const idx_t bitmap_bytes = (values_entry.length + 7ULL) >> 3;
		D_ASSERT(bitmap_bytes > 0);
		const bool can_cache = non_roots_cache.size() < MAX_NON_ROOTS_CACHE_ENTRIES &&
		                       bitmap_bytes <= MAX_NON_ROOTS_CACHE_BYTES - non_roots_cache_bytes;
		NonRootsBitmap local_bm;
		NonRootsBitmap *target = nullptr;
		if (can_cache) {
			local_bm.bits = allocator.Allocate(bitmap_bytes);
			local_bm.num_values = values_entry.length;
			target = &local_bm;
		} else {
			has_scratch_non_roots = false;
			if (scratch_non_roots.bits.GetSize() < bitmap_bytes) {
				scratch_non_roots.bits = allocator.Allocate(bitmap_bytes);
			}
			scratch_non_roots.num_values = values_entry.length;
			target = &scratch_non_roots;
		}
		memset(target->bits.get(), 0, bitmap_bytes);
		const auto blob = data_blobs.Get(r);
		const auto *blob_ptr = const_data_ptr_cast(blob.GetData());
		const idx_t blob_size = blob.GetSize();
		for (idx_t j = 0; j < values_entry.length; j++) {
			const idx_t vidx = values_child_const ? 0 : values_entry.offset + j;
			const auto type_id = static_cast<VariantLogicalType>(value_type_ids.Get(vidx));
			if (type_id != VariantLogicalType::OBJECT && type_id != VariantLogicalType::ARRAY) {
				continue;
			}
			idx_t offset = value_byte_offsets.Get(vidx);
			uint32_t length = 0;
			TryDecodeVarintU32(blob_ptr, blob_size, offset, length);
			if (length == 0) {
				continue;
			}
			uint32_t children_start = 0;
			TryDecodeVarintU32(blob_ptr, blob_size, offset, children_start);
			budget.ConsumeSteps(length, "shredded variant overlay expansion exceeds limit");
			for (idx_t k = 0; k < length; k++) {
				const idx_t cidx = children_child_const ? 0 : children_entry.offset + children_start + k;
				const auto child_val_idx = child_values_index.Get(cidx);
				if (child_val_idx < target->num_values) {
					target->bits.get()[child_val_idx >> 3] |= static_cast<uint8_t>(1U << (child_val_idx & 7U));
				}
			}
		}
		if (can_cache) {
			non_roots_cache_bytes += bitmap_bytes;
			const auto inserted = non_roots_cache.emplace(ukey, std::move(local_bm)).first;
			return TestBit(inserted->second, val_idx);
		}
		scratch_non_roots_key = ukey;
		has_scratch_non_roots = true;
		return TestBit(scratch_non_roots, val_idx);
	}

	// Verifies that an already-validated unshredded OBJECT overlay does not duplicate any field already present in
	// the shredded OBJECT's typed_value struct.
	void CheckObjectOverlayKeys(idx_t row, uint32_t obj_val_idx, const unordered_set<string> &shredded_fields,
	                            DecodeValidationBudget &budget) const {
		const idx_t r = struct_const ? 0 : row;
		const auto values_entry = values_list.Get(r);
		const idx_t vidx = values_child_const ? 0 : values_entry.offset + obj_val_idx;
		idx_t offset = value_byte_offsets.Get(vidx);
		const auto blob = data_blobs.Get(r);
		const auto *blob_ptr = const_data_ptr_cast(blob.GetData());
		const idx_t blob_size = blob.GetSize();
		uint32_t length = 0;
		TryDecodeVarintU32(blob_ptr, blob_size, offset, length);
		if (length == 0) {
			return;
		}
		uint32_t children_start = 0;
		TryDecodeVarintU32(blob_ptr, blob_size, offset, children_start);
		budget.ConsumeSteps(length, "shredded variant overlay expansion exceeds limit");
		const auto children_entry = children_list.Get(r);
		const auto keys_entry = keys_list.Get(r);
		for (idx_t k = 0; k < length; k++) {
			const idx_t cidx = children_child_const ? 0 : children_entry.offset + children_start + k;
			const auto key_idx = child_keys_index.Get(cidx);
			const auto key = keys_strings.Get(keys_child_const ? 0 : keys_entry.offset + key_idx);
			if (shredded_fields.count(string(key.GetData(), key.GetSize())) != 0) {
				throw SerializationException("shredded variant object overlay duplicates shredded field");
			}
		}
	}
};

struct FlatVariantRowKey {
	std::array<idx_t, 6> lists;
	// Stored by value so inline string_t payloads (<= 12 bytes) remain valid inside unordered_set nodes.
	string_t blob;

	bool operator==(const FlatVariantRowKey &other) const noexcept {
		return lists == other.lists && blob == other.blob;
	}
};

struct FlatVariantRowKeyHash {
	size_t operator()(const FlatVariantRowKey &key) const noexcept {
		size_t h = IdxArrayHash {}(key.lists);
		const std::string_view sv(key.blob.GetData(), key.blob.GetSize());
		h ^= std::hash<std::string_view> {}(sv) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
		return h;
	}
};

// Validates the internal keys/children/values/data tables of a VARIANT or shredded-unshredded STRUCT vector before
// any VariantIterator, VariantNormalizer, or UnshredVariantData read.
void ValidateVariantStruct(const Vector &variant_struct, idx_t count, bool is_shredded_unshredded,
                           DecodeValidationBudget &budget, Allocator &allocator) {
	const bool struct_const = variant_struct.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const auto &validity = variant_struct.Buffer().GetValidityMask();
	const auto &fields = StructVector::GetEntries(variant_struct);
	const VectorAccess<list_entry_t> keys_list(fields[0]);
	const VectorAccess<list_entry_t> children_list(fields[1]);
	const VectorAccess<list_entry_t> values_list(fields[2]);
	const VectorAccess<string_t> data_blobs(fields[3]);
	const bool all_fields_const = !validity.CanHaveNull() && keys_list.vector_type == VectorType::CONSTANT_VECTOR &&
	                              children_list.vector_type == VectorType::CONSTANT_VECTOR &&
	                              values_list.vector_type == VectorType::CONSTANT_VECTOR &&
	                              data_blobs.vector_type == VectorType::CONSTANT_VECTOR;
	const idx_t row_count = struct_const ? 1 : (all_fields_const && count > 0 ? 1 : count);

	const auto &keys_child = ListVector::GetChild(fields[0]);
	const bool keys_child_const = keys_child.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const VectorValidityView keys_child_validity(keys_child);
	const VectorAccess<string_t> keys_strings(keys_child);
	const auto &children_child = ListVector::GetChild(fields[1]);
	const bool children_child_const = children_child.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const auto &children_child_validity = children_child.Buffer().GetValidityMask();
	const auto &children_fields = StructVector::GetEntries(children_child);
	const VectorAccess<uint32_t> child_keys_index(children_fields[0]);
	const VectorAccess<uint32_t> child_values_index(children_fields[1]);
	const bool children_all_const =
	    children_child_const ||
	    (!children_child_validity.CanHaveNull() && child_keys_index.vector_type == VectorType::CONSTANT_VECTOR &&
	     child_values_index.vector_type == VectorType::CONSTANT_VECTOR);

	const auto &values_child = ListVector::GetChild(fields[2]);
	const bool values_child_const = values_child.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const auto &values_child_validity = values_child.Buffer().GetValidityMask();
	const auto &values_fields = StructVector::GetEntries(values_child);
	const VectorAccess<uint8_t> value_type_ids(values_fields[0]);
	const VectorAccess<uint32_t> value_byte_offsets(values_fields[1]);
	const bool values_all_const = values_child_const || (!values_child_validity.CanHaveNull() &&
	                                                     value_type_ids.vector_type == VectorType::CONSTANT_VECTOR &&
	                                                     value_byte_offsets.vector_type == VectorType::CONSTANT_VECTOR);

	// Deduplicate identical rows up to MAX_VARIANT_DEDUP_ROWS so repeated rows validate once while bounding
	// unmanaged hash-set memory on high-cardinality LIST(VARIANT) vectors.
	const bool reusable_blobs = data_blobs.vector_type != VectorType::FLAT_VECTOR;
	unordered_set<std::array<idx_t, 7>, IdxArrayHash> seen_rows;
	unordered_set<FlatVariantRowKey, FlatVariantRowKeyHash> seen_flat_rows;

	for (idx_t r = 0; r < row_count; r++) {
		budget.ConsumeSteps(1, "VARIANT validation work exceeds wire budget");
		if (!validity.RowIsValid(r)) {
			continue;
		}
		if (!keys_list.IsValid(r) || !children_list.IsValid(r) || !values_list.IsValid(r) || !data_blobs.IsValid(r)) {
			throw SerializationException("VARIANT internal column cannot be NULL");
		}
		const auto keys_entry = keys_list.Get(r);
		const auto children_entry = children_list.Get(r);
		const auto values_entry = values_list.Get(r);
		const auto blob = data_blobs.Get(r);
		if (reusable_blobs) {
			const std::array<idx_t, 7> row_key = {
			    keys_entry.offset,   keys_entry.length,   children_entry.offset,      children_entry.length,
			    values_entry.offset, values_entry.length, data_blobs.ResolvedIndex(r)};
			if (seen_rows.find(row_key) != seen_rows.end()) {
				continue;
			}
			if (seen_rows.size() < MAX_VARIANT_DEDUP_ROWS) {
				seen_rows.insert(row_key);
			}
		} else {
			const FlatVariantRowKey flat_key {{keys_entry.offset, keys_entry.length, children_entry.offset,
			                                   children_entry.length, values_entry.offset, values_entry.length},
			                                  blob};
			if (seen_flat_rows.find(flat_key) != seen_flat_rows.end()) {
				continue;
			}
			if (seen_flat_rows.size() < MAX_VARIANT_DEDUP_ROWS) {
				seen_flat_rows.insert(flat_key);
			}
		}

		const auto *blob_ptr = const_data_ptr_cast(blob.GetData());
		const idx_t blob_size = blob.GetSize();

		if (keys_child_validity.CanHaveNull()) {
			const idx_t keys_check = (keys_child_const && keys_entry.length > 0) ? 1 : keys_entry.length;
			budget.ConsumeSteps(keys_check, "VARIANT validation work exceeds wire budget");
			for (idx_t k = 0; k < keys_check; k++) {
				if (!keys_child_validity.IsValid(keys_child_const ? 0 : keys_entry.offset + k)) {
					throw SerializationException("VARIANT key cannot be NULL");
				}
			}
		}
		const idx_t children_check = (children_all_const && children_entry.length > 0) ? 1 : children_entry.length;
		budget.ConsumeSteps(children_check, "VARIANT validation work exceeds wire budget");
		for (idx_t c = 0; c < children_check; c++) {
			const idx_t cidx = children_child_const ? 0 : children_entry.offset + c;
			if (!children_child_validity.RowIsValid(cidx)) {
				throw SerializationException("VARIANT child entry cannot be NULL");
			}
			if (child_keys_index.IsValid(cidx) && child_keys_index.Get(cidx) >= keys_entry.length) {
				throw SerializationException("VARIANT keys_index out of bounds");
			}
			if (!child_values_index.IsValid(cidx) || child_values_index.Get(cidx) >= values_entry.length) {
				throw SerializationException("VARIANT values_index out of bounds");
			}
		}
		if (!is_shredded_unshredded && values_entry.length == 0) {
			throw SerializationException("VARIANT values list cannot be empty");
		}

		struct ContainerRange {
			uint32_t start = 0;
			uint32_t length = 0;
			idx_t header_end = 0;
			bool is_object = false;
		};
		const idx_t values_check = (values_all_const && values_entry.length > 1) ? 1 : values_entry.length;
		budget.ConsumeSteps(values_check, "VARIANT validation work exceeds wire budget");
		unordered_map<uint32_t, ContainerRange> nested_ranges;
		vector<pair<uint32_t, uint32_t>> child_intervals;
		vector<pair<idx_t, idx_t>> blob_intervals;
		idx_t total_claimed = 0;
		idx_t total_object_keys = 0;
		idx_t total_blob_bytes = 0;

		auto record_blob_interval = [&](idx_t start, idx_t end) {
			if (end == start) {
				return;
			}
			const idx_t len = end - start;
			if (len > blob_size - total_blob_bytes) {
				throw SerializationException("VARIANT blob payloads overlap");
			}
			total_blob_bytes += len;
			blob_intervals.emplace_back(start, end);
		};

		auto verify_disjoint_blobs = [&]() {
			if (blob_intervals.size() > 1) {
				std::sort(blob_intervals.begin(), blob_intervals.end());
				for (idx_t i = 1; i < blob_intervals.size(); i++) {
					if (blob_intervals[i].first < blob_intervals[i - 1].second) {
						throw SerializationException("VARIANT blob payloads overlap");
					}
				}
			}
		};

		auto check_object_keys = [&](uint32_t children_start, uint32_t length) {
			if (length <= 1) {
				return;
			}
			if (children_child_const || child_keys_index.vector_type == VectorType::CONSTANT_VECTOR ||
			    keys_child_const) {
				throw SerializationException("VARIANT object contains duplicate key");
			}
			budget.ConsumeSteps(length, "VARIANT validation work exceeds wire budget");
			unordered_set<string_t, StringTBlobHash> obj_keys;
			obj_keys.reserve(length);
			for (idx_t k = 0; k < length; k++) {
				const idx_t cidx = children_entry.offset + children_start + k;
				const auto &key = keys_strings.Get(keys_entry.offset + child_keys_index.Get(cidx));
				if (!obj_keys.insert(key).second) {
					throw SerializationException("VARIANT object contains duplicate key");
				}
			}
		};

		auto validate_leaf_payload = [&](idx_t j) -> idx_t {
			const idx_t vidx = values_child_const ? 0 : values_entry.offset + j;
			const auto type_id = static_cast<VariantLogicalType>(value_type_ids.Get(vidx));
			const idx_t byte_offset = value_byte_offsets.Get(vidx);
			const auto fixed_size = VariantFixedPayloadSize(type_id);
			if (fixed_size != DConstants::INVALID_INDEX) {
				if (fixed_size > blob_size - byte_offset) {
					throw SerializationException("VARIANT fixed payload exceeds blob bounds");
				}
				const auto *payload = blob_ptr + byte_offset;
				if (type_id == VariantLogicalType::TIME_MICROS) {
					const auto micros = Load<dtime_t>(payload).value;
					if (micros < 0 || micros > Interval::MICROS_PER_DAY) {
						throw SerializationException("VARIANT TIME_MICROS value out of range");
					}
				} else if (type_id == VariantLogicalType::TIME_NANOS) {
					const auto nanos = Load<dtime_ns_t>(payload).value;
					if (nanos < 0 || nanos > Interval::NANOS_PER_DAY) {
						throw SerializationException("VARIANT TIME_NANOS value out of range");
					}
				} else if (type_id == VariantLogicalType::TIME_MICROS_TZ) {
					const auto time_tz = Load<dtime_tz_t>(payload);
					const auto micros = time_tz.time().value;
					const auto offset = time_tz.offset();
					if (micros < 0 || micros > Interval::MICROS_PER_DAY || offset < dtime_tz_t::MIN_OFFSET ||
					    offset > dtime_tz_t::MAX_OFFSET) {
						throw SerializationException("VARIANT TIME_MICROS_TZ value out of range");
					}
				}
				return byte_offset + fixed_size;
			}
			idx_t offset = byte_offset;
			if (type_id == VariantLogicalType::DECIMAL) {
				uint32_t width = 0;
				uint32_t scale = 0;
				if (!TryDecodeVarintU32(blob_ptr, blob_size, offset, width) ||
				    !TryDecodeVarintU32(blob_ptr, blob_size, offset, scale) || width == 0 ||
				    width > Decimal::MAX_WIDTH_DECIMAL || scale > width ||
				    !Decimal::IsValidWidthScale(static_cast<uint8_t>(width), static_cast<uint8_t>(scale))) {
					throw SerializationException("VARIANT DECIMAL metadata is malformed");
				}
				const idx_t dec_bytes =
				    width <= DecimalWidth<int16_t>::max
				        ? sizeof(int16_t)
				        : (width <= DecimalWidth<int32_t>::max
				               ? sizeof(int32_t)
				               : (width <= DecimalWidth<int64_t>::max ? sizeof(int64_t) : sizeof(hugeint_t)));
				if (dec_bytes > blob_size - offset) {
					throw SerializationException("VARIANT DECIMAL payload exceeds blob bounds");
				}
				const auto *payload = blob_ptr + offset;
				hugeint_t dec_val;
				if (width <= DecimalWidth<int16_t>::max) {
					dec_val = hugeint_t(Load<int16_t>(payload));
				} else if (width <= DecimalWidth<int32_t>::max) {
					dec_val = hugeint_t(Load<int32_t>(payload));
				} else if (width <= DecimalWidth<int64_t>::max) {
					dec_val = hugeint_t(Load<int64_t>(payload));
				} else {
					dec_val = Load<hugeint_t>(payload);
				}
				const auto &limit = Hugeint::POWERS_OF_TEN[width];
				if (dec_val <= -limit || dec_val >= limit) {
					throw SerializationException("VARIANT DECIMAL value exceeds declared width");
				}
				return offset + dec_bytes;
			}
			uint32_t len = 0;
			if (!TryDecodeVarintU32(blob_ptr, blob_size, offset, len) || len > blob_size - offset) {
				throw SerializationException("VARIANT string payload exceeds blob bounds");
			}
			const auto *payload = blob_ptr + offset;
			if (type_id == VariantLogicalType::VARCHAR) {
				budget.ConsumeUtf8Bytes(len);
				if (!Value::StringIsValid(reinterpret_cast<const char *>(payload), len)) {
					throw SerializationException("VARIANT VARCHAR is not valid UTF-8");
				}
			} else if (type_id == VariantLogicalType::BITSTRING) {
				ValidateBitPayload(payload, len);
			} else if (type_id == VariantLogicalType::BIGNUM) {
				ValidateBignumPayload(payload, len);
			} else if (type_id == VariantLogicalType::GEOMETRY) {
				budget.ConsumeUtf8Bytes(len);
				ValidateGeometryPayload(payload, len, "VARIANT GEOMETRY");
			}
			return offset + len;
		};

		// Validate value metadata and OBJECT/ARRAY container headers across all entries (matching VariantUtils::Verify,
		// which inspects all values entries including unreachable ones left behind by zero-copy VariantExtract).
		for (idx_t j = 0; j < values_check; j++) {
			const idx_t vidx = values_child_const ? 0 : values_entry.offset + j;
			if (!values_child_validity.RowIsValid(vidx) || !value_type_ids.IsValid(vidx) ||
			    !value_byte_offsets.IsValid(vidx)) {
				throw SerializationException("VARIANT value metadata cannot be NULL");
			}
			const auto type_id_raw = value_type_ids.Get(vidx);
			const idx_t byte_offset = value_byte_offsets.Get(vidx);
			if (type_id_raw >= static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE) || byte_offset > blob_size ||
			    (!is_shredded_unshredded && j == 0 &&
			     type_id_raw == static_cast<uint8_t>(VariantLogicalType::VARIANT_NULL))) {
				throw SerializationException("VARIANT value type_id or byte_offset is invalid");
			}
			const auto type_id = static_cast<VariantLogicalType>(type_id_raw);
			if (type_id == VariantLogicalType::OBJECT || type_id == VariantLogicalType::ARRAY) {
				idx_t offset = byte_offset;
				uint32_t length = 0;
				if (!TryDecodeVarintU32(blob_ptr, blob_size, offset, length)) {
					throw SerializationException("VARIANT nested length is truncated");
				}
				const bool is_object = type_id == VariantLogicalType::OBJECT;
				uint32_t children_start = 0;
				if (length > 0) {
					if (!TryDecodeVarintU32(blob_ptr, blob_size, offset, children_start) ||
					    children_start > children_entry.length || length > children_entry.length - children_start) {
						throw SerializationException("VARIANT nested children range out of bounds");
					}
					const idx_t key_check =
					    (children_child_const || child_keys_index.vector_type == VectorType::CONSTANT_VECTOR) ? 1
					                                                                                          : length;
					budget.ConsumeSteps(key_check, "VARIANT validation work exceeds wire budget");
					for (idx_t k = 0; k < key_check; k++) {
						const idx_t cidx = children_child_const ? 0 : children_entry.offset + children_start + k;
						if (child_keys_index.IsValid(cidx) != is_object) {
							throw SerializationException("VARIANT child key validity mismatch");
						}
					}
				}
				if (is_shredded_unshredded) {
					if (values_all_const && values_entry.length > 1) {
						throw SerializationException(length > 0 ? "VARIANT nested children range overlaps"
						                                        : "VARIANT blob payloads overlap");
					}
					record_blob_interval(byte_offset, offset);
					if (length > 0) {
						if (length > children_entry.length - total_claimed) {
							throw SerializationException("VARIANT nested children range overlaps");
						}
						if ((children_child_const || child_values_index.vector_type == VectorType::CONSTANT_VECTOR) &&
						    total_claimed + length > 1) {
							throw SerializationException("VARIANT value graph is not a tree");
						}
						if (is_object) {
							if (length > keys_entry.length - total_object_keys) {
								throw SerializationException("VARIANT object keys exceed keys table size");
							}
							total_object_keys += length;
							check_object_keys(children_start, length);
						}
						total_claimed += length;
						child_intervals.emplace_back(children_start, children_start + length);
					}
				}
				nested_ranges.emplace(NumericCast<uint32_t>(j),
				                      ContainerRange {children_start, length, offset, is_object});
			} else if (is_shredded_unshredded) {
				const idx_t payload_end = validate_leaf_payload(j);
				if (values_all_const && values_entry.length > 1 && payload_end > byte_offset) {
					throw SerializationException("VARIANT blob payloads overlap");
				}
				record_blob_interval(byte_offset, payload_end);
			}
		}

		if (!is_shredded_unshredded) {
			// Canonical VARIANT readers always traverse from root 0, and DuckDB's zero-copy VariantExtract legally
			// leaves unreachable duplicate entries in values[1..] referencing the same children/blob slices as
			// values[0]. Validate leaf payloads, disjoint blob ranges, key/child capacities, unique object keys, and
			// strict tree/depth invariants iteratively on the subgraph reachable from root 0.
			unordered_map<uint32_t, uint8_t> node_state;
			idx_t reachable_children = 0;
			idx_t reachable_keys = 0;
			struct ReachFrame {
				uint32_t node = 0;
				idx_t depth = 0;
				uint32_t child_start = 0;
				uint32_t child_len = 0;
				uint32_t next_child = 0;
			};
			vector<ReachFrame> stack;
			auto push_node = [&](uint32_t node, idx_t depth) {
				if (depth > MAX_WIRE_VARIANT_DEPTH) {
					throw SerializationException("VARIANT value graph is cyclic or too deep");
				}
				const auto inserted = node_state.emplace(node, 1);
				if (!inserted.second) {
					if (inserted.first->second == 1) {
						throw SerializationException("VARIANT value graph is cyclic or too deep");
					}
					throw SerializationException("VARIANT value graph is not a tree");
				}
				budget.ConsumeSteps(1, "VARIANT validation work exceeds wire budget");
				const uint32_t lookup = values_all_const ? 0U : node;
				const idx_t vidx = values_child_const ? 0 : values_entry.offset + lookup;
				const auto type_id = static_cast<VariantLogicalType>(value_type_ids.Get(vidx));
				const idx_t byte_offset = value_byte_offsets.Get(vidx);
				if (type_id == VariantLogicalType::OBJECT || type_id == VariantLogicalType::ARRAY) {
					const auto &range = nested_ranges.at(lookup);
					record_blob_interval(byte_offset, range.header_end);
					if (range.length > 0) {
						if ((children_child_const || child_values_index.vector_type == VectorType::CONSTANT_VECTOR) &&
						    range.length > 1) {
							throw SerializationException("VARIANT value graph is not a tree");
						}
						if (range.length > children_entry.length - reachable_children) {
							throw SerializationException("VARIANT reachable children exceed children table size");
						}
						reachable_children += range.length;
						if (range.is_object) {
							if (range.length > keys_entry.length - reachable_keys) {
								throw SerializationException("VARIANT object keys exceed keys table size");
							}
							reachable_keys += range.length;
							check_object_keys(range.start, range.length);
						}
						stack.push_back(ReachFrame {node, depth, range.start, range.length, 0});
						return;
					}
				} else {
					const idx_t payload_end = validate_leaf_payload(lookup);
					record_blob_interval(byte_offset, payload_end);
				}
				node_state[node] = 2;
			};
			push_node(0, 0);
			while (!stack.empty()) {
				auto &top = stack.back();
				if (top.next_child == top.child_len) {
					node_state[top.node] = 2;
					stack.pop_back();
					continue;
				}
				const idx_t cidx = children_child_const ? 0 : children_entry.offset + top.child_start + top.next_child;
				const uint32_t child_node = child_values_index.Get(cidx);
				const idx_t child_depth = top.depth + 1;
				top.next_child++;
				push_node(child_node, child_depth);
			}
			verify_disjoint_blobs();
			continue;
		}

		// SHREDDED_VECTOR unshredded pool: overlays can reference any node j, so enforce disjoint blobs and forest.
		verify_disjoint_blobs();
		if (total_claimed == 0) {
			continue;
		}
		if (child_intervals.size() > 1) {
			std::sort(child_intervals.begin(), child_intervals.end());
			for (idx_t i = 1; i < child_intervals.size(); i++) {
				if (child_intervals[i].first < child_intervals[i - 1].second) {
					throw SerializationException("VARIANT nested children range overlaps");
				}
			}
		}
		unordered_set<uint32_t> has_parent;
		has_parent.reserve(total_claimed);
		for (const auto &entry : nested_ranges) {
			const auto &range = entry.second;
			for (idx_t k = 0; k < range.length; k++) {
				const idx_t cidx = children_child_const ? 0 : children_entry.offset + range.start + k;
				const auto target = child_values_index.Get(cidx);
				if (!has_parent.insert(target).second) {
					throw SerializationException("VARIANT value graph is not a tree");
				}
			}
		}
		unordered_set<uint32_t> visited;
		visited.reserve(nested_ranges.size());
		vector<pair<uint32_t, idx_t>> stack;
		for (const auto &entry : nested_ranges) {
			if (entry.second.length == 0 || has_parent.count(entry.first) > 0) {
				continue;
			}
			stack.emplace_back(entry.first, 0);
			while (!stack.empty()) {
				const auto [node, depth] = stack.back();
				stack.pop_back();
				if (depth > MAX_WIRE_VARIANT_DEPTH || !visited.insert(node).second) {
					throw SerializationException("VARIANT value graph is cyclic or too deep");
				}
				budget.ConsumeSteps(1, "VARIANT validation work exceeds wire budget");
				const auto it = nested_ranges.find(node);
				if (it == nested_ranges.end() || it->second.length == 0) {
					continue;
				}
				const auto &range = it->second;
				for (idx_t k = 0; k < range.length; k++) {
					const idx_t cidx = children_child_const ? 0 : children_entry.offset + range.start + k;
					stack.emplace_back(child_values_index.Get(cidx), depth + 1);
				}
			}
		}
		for (const auto &entry : nested_ranges) {
			if (entry.second.length > 0 && visited.count(entry.first) == 0) {
				throw SerializationException("VARIANT value graph is cyclic or too deep");
			}
		}
	}
	if (!is_shredded_unshredded && keys_child_validity.CanHaveNull()) {
		// VariantUtils::Verify asserts keys_entry.validity.CannotHaveNull() on canonical VARIANT vectors.
		throw SerializationException("VARIANT key cannot be NULL");
	}
}

// Per-SHREDDED_VECTOR memoization budget. Because SHREDDED_VECTOR cannot nest another SHREDDED_VECTOR, at most one
// ShreddedOverlayNode tree is live at any time; scoping the cap per vector prevents earlier columns from starving
// subsequent columns while keeping peak cache memory identical.
struct OverlayCacheBudget {
	static constexpr idx_t MAX_ENTRIES = 65536ULL;
	static constexpr idx_t MAX_VALUES = 262144ULL;

	idx_t remaining_entries = MAX_ENTRIES;
	idx_t remaining_values = MAX_VALUES;

	bool TryConsume(idx_t entries, idx_t values) {
		if (entries > remaining_entries || values > remaining_values) {
			return false;
		}
		remaining_entries -= entries;
		remaining_values -= values;
		return true;
	}
};

// Allocator-backed sparse-reset bitset tracking per-row untyped_value_index uniqueness without unmanaged heap growth.
struct UsedOverlayBitset {
	AllocatedData bits_buf;
	AllocatedData dirty_buf;
	idx_t active_bytes = 0;
	idx_t dirty_cap = 0;
	idx_t dirty_count = 0;
	idx_t inserted_count = 0;
	bool overflowed = false;

	void Reset() {
		if (active_bytes > 0) {
			auto *bits = bits_buf.get();
			if (overflowed) {
				memset(bits, 0, active_bytes);
			} else {
				const auto *dirty = reinterpret_cast<const uint32_t *>(dirty_buf.get());
				for (idx_t i = 0; i < dirty_count; i++) {
					bits[dirty[i]] = 0;
				}
			}
		}
		active_bytes = 0;
		dirty_count = 0;
		inserted_count = 0;
		overflowed = false;
	}

	bool Insert(uint32_t val_idx, idx_t num_values, Allocator &allocator) {
		D_ASSERT(val_idx < num_values);
		if (active_bytes == 0) {
			const idx_t needed_bytes = (num_values + 7ULL) >> 3;
			if (bits_buf.GetSize() < needed_bytes) {
				bits_buf = allocator.Allocate(needed_bytes);
				memset(bits_buf.get(), 0, needed_bytes);
			}
			const idx_t needed_dirty_cap = MaxValue<idx_t>(1ULL, needed_bytes / sizeof(uint32_t));
			if (dirty_buf.GetSize() < needed_dirty_cap * sizeof(uint32_t)) {
				dirty_buf = allocator.Allocate(needed_dirty_cap * sizeof(uint32_t));
			}
			active_bytes = needed_bytes;
			dirty_cap = needed_dirty_cap;
		}
		const idx_t byte_idx = static_cast<idx_t>(val_idx) >> 3;
		D_ASSERT(byte_idx < active_bytes);
		const uint8_t mask = static_cast<uint8_t>(1U << (val_idx & 7U));
		auto *bits = bits_buf.get();
		const uint8_t prev = bits[byte_idx];
		if ((prev & mask) != 0) {
			return false;
		}
		if (prev == 0 && !overflowed) {
			if (dirty_count < dirty_cap) {
				reinterpret_cast<uint32_t *>(dirty_buf.get())[dirty_count++] = static_cast<uint32_t>(byte_idx);
			} else {
				overflowed = true;
			}
		}
		bits[byte_idx] = static_cast<uint8_t>(prev | mask);
		inserted_count++;
		return true;
	}

	idx_t Count() const {
		return inserted_count;
	}
};

// Bounded collector for list_overlays memoization that immediately releases memory if the cache value cap is exceeded.
struct OverlayRecorder {
	vector<uint32_t> values;
	bool overflowed = false;

	void MarkOverflowed() {
		if (!overflowed) {
			overflowed = true;
			values.clear();
			values.shrink_to_fit();
		}
	}

	void Record(uint32_t overlay, idx_t remaining_budget) {
		if (overflowed) {
			return;
		}
		if (values.size() >= remaining_budget) {
			MarkOverflowed();
			return;
		}
		values.push_back(overlay);
	}

	void Append(const vector<uint32_t> &other, idx_t remaining_budget) {
		if (overflowed) {
			return;
		}
		if (other.size() > remaining_budget || values.size() > remaining_budget - other.size()) {
			MarkOverflowed();
			return;
		}
		values.insert(values.end(), other.begin(), other.end());
	}
};

// Compiled per-schema validator for shredded VARIANT untyped_value_index overlays. Validates directly against
// UnshreddedView and memoizes repeated row-level or dictionary-encoded LIST/OBJECT overlays to prevent CPU
// amplification while accepting legitimate dictionary-sliced shredded vectors.
struct ShreddedOverlayNode {
	bool is_struct = false;
	bool is_root = false;
	bool at_row_level = false;
	bool node_const = false;
	bool has_overlay = false;
	bool typed_is_object = false;
	bool list_child_const = false;
	bool list_memoize = false;
	optional_ptr<const ValidityMask> node_validity;
	unique_ptr<VectorValidityView> typed_validity;
	unique_ptr<VectorAccess<uint32_t>> untyped_access;
	unique_ptr<VectorAccess<list_entry_t>> list_access;
	unordered_set<string> shredded_field_names;
	unordered_set<std::array<idx_t, 8>, IdxArrayHash> checked_obj_overlays;
	unordered_map<std::array<idx_t, 9>, vector<uint32_t>, IdxArrayHash> list_overlays;
	vector<ShreddedOverlayNode> children;

	static ShreddedOverlayNode Build(const Vector &node, bool is_root, bool at_row_level) {
		ShreddedOverlayNode out;
		out.is_root = is_root;
		out.at_row_level = at_row_level;
		const auto &type = node.GetType();
		if (type.id() == LogicalTypeId::STRUCT) {
			out.is_struct = true;
			out.node_const = node.GetVectorType() == VectorType::CONSTANT_VECTOR;
			out.node_validity = &node.Buffer().GetValidityMask();
			const auto &fields = StructVector::GetEntries(node);
			const auto &typed_vec = fields[0];
			if (fields.size() == 2) {
				out.has_overlay = true;
				out.typed_is_object = typed_vec.GetType().id() == LogicalTypeId::STRUCT;
				out.typed_validity = make_uniq<VectorValidityView>(typed_vec);
				out.untyped_access = make_uniq<VectorAccess<uint32_t>>(fields[1]);
				if (out.typed_is_object) {
					for (const auto &field : StructType::GetChildTypes(typed_vec.GetType())) {
						out.shredded_field_names.insert(field.first.GetIdentifierName());
					}
				}
			}
			if (typed_vec.GetType().id() == LogicalTypeId::STRUCT) {
				for (const auto &field : StructVector::GetEntries(typed_vec)) {
					if (ShreddedTypeHasOverlay(field.GetType())) {
						out.children.push_back(Build(field, /*is_root=*/false, at_row_level));
					}
				}
			} else if (typed_vec.GetType().id() == LogicalTypeId::LIST && ShreddedTypeHasOverlay(typed_vec.GetType())) {
				out.children.push_back(Build(typed_vec, /*is_root=*/false, at_row_level));
			}
			return out;
		}
		out.node_const = node.GetVectorType() == VectorType::CONSTANT_VECTOR;
		out.list_access = make_uniq<VectorAccess<list_entry_t>>(node);
		const auto &list_child = ListVector::GetChild(node);
		out.list_child_const = list_child.GetVectorType() == VectorType::CONSTANT_VECTOR;
		out.list_memoize = at_row_level || out.list_access->vector_type == VectorType::DICTIONARY_VECTOR;
		if (ListVector::GetListSize(node) > 0) {
			out.children.push_back(Build(list_child, /*is_root=*/false, /*at_row_level=*/false));
		}
		return out;
	}

	void Check(idx_t elem_idx, idx_t row, const UnshreddedView &unshredded, DecodeValidationBudget &budget,
	           OverlayCacheBudget &cache_budget, Allocator &allocator, UsedOverlayBitset &used_overlays,
	           OverlayRecorder *recorded_overlays = nullptr) {
		budget.ConsumeSteps(1, "shredded variant overlay expansion exceeds limit");
		const idx_t idx = node_const ? 0 : elem_idx;
		if (is_struct) {
			if (!node_validity->RowIsValid(idx)) {
				return;
			}
			if (has_overlay) {
				const bool typed_valid = typed_validity->IsValid(idx);
				if ((!typed_valid || typed_is_object) && untyped_access->IsValid(idx)) {
					const auto overlay = untyped_access->Get(idx);
					if (overlay > 0) {
						if (!unshredded.RowValid(row)) {
							throw SerializationException("shredded variant untyped_value_index out of range");
						}
						const auto values_entry = unshredded.ValuesEntry(row);
						if (overlay - 1 >= values_entry.length) {
							throw SerializationException("shredded variant untyped_value_index out of range");
						}
						if (!used_overlays.Insert(overlay - 1, values_entry.length, allocator)) {
							throw SerializationException(
							    "shredded variant untyped_value_index cannot be referenced multiple times in a row");
						}
						if (unshredded.IsNonRootValue(row, overlay - 1, budget, allocator)) {
							throw SerializationException(
							    "shredded variant untyped_value_index cannot reference nested child value");
						}
						if (recorded_overlays) {
							recorded_overlays->Record(overlay, cache_budget.remaining_values);
						}
						const auto target_type = unshredded.ValueType(values_entry, overlay - 1);
						if (is_root && !typed_valid &&
						    target_type == static_cast<uint8_t>(VariantLogicalType::VARIANT_NULL)) {
							throw SerializationException("shredded variant root overlay cannot reference VARIANT_NULL");
						}
						if (typed_valid) {
							if (target_type != static_cast<uint8_t>(VariantLogicalType::OBJECT)) {
								throw SerializationException("shredded variant object overlay must reference OBJECT");
							}
							const auto ukey = unshredded.RowStateKey(row);
							const std::array<idx_t, 8> obj_key = {overlay, ukey[0], ukey[1], ukey[2],
							                                      ukey[3], ukey[4], ukey[5], ukey[6]};
							if (!at_row_level || checked_obj_overlays.find(obj_key) == checked_obj_overlays.end()) {
								unshredded.CheckObjectOverlayKeys(row, overlay - 1, shredded_field_names, budget);
								if (at_row_level && cache_budget.TryConsume(1, 0)) {
									checked_obj_overlays.insert(obj_key);
								}
							}
						}
					}
				}
			}
			for (auto &child : children) {
				child.Check(idx, row, unshredded, budget, cache_budget, allocator, used_overlays, recorded_overlays);
			}
			return;
		}
		if (children.empty() || !list_access->IsValid(idx)) {
			return;
		}
		const auto entry = list_access->Get(idx);
		if (entry.length == 0) {
			return;
		}
		if (list_child_const) {
			const idx_t overlays_before = used_overlays.Count();
			children[0].Check(0, row, unshredded, budget, cache_budget, allocator, used_overlays, recorded_overlays);
			if (entry.length > 1 && used_overlays.Count() > overlays_before) {
				throw SerializationException(
				    "shredded variant constant list elements cannot reuse untyped_value_index");
			}
			return;
		}
		if (list_memoize) {
			const auto ukey = unshredded.RowStateKey(row);
			const std::array<idx_t, 9> cache_key = {entry.offset, entry.length, ukey[0], ukey[1], ukey[2],
			                                        ukey[3],      ukey[4],      ukey[5], ukey[6]};
			const auto it = list_overlays.find(cache_key);
			if (it != list_overlays.end()) {
				const auto &cached = it->second;
				if (!cached.empty()) {
					const idx_t num_values = unshredded.ValuesEntry(row).length;
					budget.ConsumeSteps(cached.size(), "shredded variant overlay expansion exceeds limit");
					for (const uint32_t ov : cached) {
						if (!used_overlays.Insert(ov - 1, num_values, allocator)) {
							throw SerializationException(
							    "shredded variant untyped_value_index cannot be referenced multiple times in a row");
						}
						if (recorded_overlays) {
							recorded_overlays->Record(ov, cache_budget.remaining_values);
						}
					}
				}
				return;
			}
			if (cache_budget.remaining_entries == 0) {
				if (recorded_overlays) {
					recorded_overlays->MarkOverflowed();
				}
				for (idx_t k = 0; k < entry.length; k++) {
					children[0].Check(entry.offset + k, row, unshredded, budget, cache_budget, allocator, used_overlays,
					                  nullptr);
				}
				return;
			}
			OverlayRecorder local_overlays;
			for (idx_t k = 0; k < entry.length; k++) {
				children[0].Check(entry.offset + k, row, unshredded, budget, cache_budget, allocator, used_overlays,
				                  &local_overlays);
			}
			if (!local_overlays.overflowed && cache_budget.TryConsume(1, local_overlays.values.size())) {
				const auto inserted = list_overlays.emplace(cache_key, std::move(local_overlays.values)).first;
				if (recorded_overlays) {
					recorded_overlays->Append(inserted->second, cache_budget.remaining_values);
				}
			} else if (recorded_overlays) {
				recorded_overlays->MarkOverflowed();
			}
			return;
		}
		for (idx_t k = 0; k < entry.length; k++) {
			children[0].Check(entry.offset + k, row, unshredded, budget, cache_budget, allocator, used_overlays,
			                  recorded_overlays);
		}
	}
};

struct WireStringHolder : public AuxiliaryDataHolder {
	AllocatedData data;

	explicit WireStringHolder(AllocatedData &&data_p) : data(std::move(data_p)) {
	}

	idx_t GetAllocationSize() const override {
		return data.GetSize();
	}
};

void ValidateStructInvariants(const Vector &vector, idx_t elem_count, DecodeValidationBudget &budget,
                              Allocator &allocator) {
	const auto &logical_type = vector.GetType();
	const auto &entries = StructVector::GetEntries(vector);
	if (elem_count > 0) {
		const auto &validity = vector.Buffer().GetValidityMask();
		if (validity.CanHaveNull() && !validity.CheckAllValid(elem_count)) {
			for (const auto &entry : entries) {
				const VectorValidityView child_validity(entry);
				if (!child_validity.CanHaveNull()) {
					throw SerializationException("NULL STRUCT row cannot have non-NULL child");
				}
				if (child_validity.vector_type == VectorType::CONSTANT_VECTOR) {
					if (child_validity.IsValid(0)) {
						throw SerializationException("NULL STRUCT row cannot have non-NULL child");
					}
					continue;
				}
				budget.ConsumeSteps(elem_count, "STRUCT validation work exceeds wire budget");
				for (idx_t i = 0; i < elem_count; i++) {
					if (!validity.RowIsValid(i) && child_validity.IsValid(i)) {
						throw SerializationException("NULL STRUCT row cannot have non-NULL child");
					}
				}
			}
		}
		if (logical_type.id() == LogicalTypeId::UNION) {
			const auto member_count = UnionType::GetMemberCount(logical_type);
			const VectorAccess<union_tag_t> tag_access(entries[0]);
			duckdb::vector<VectorValidityView> member_validities;
			member_validities.reserve(member_count);
			for (idx_t m = 0; m < member_count; m++) {
				member_validities.emplace_back(entries[m + 1]);
			}
			const bool all_valid = !validity.CanHaveNull() || validity.CheckAllValid(elem_count);
			if (all_valid && tag_access.vector_type == VectorType::CONSTANT_VECTOR) {
				if (!tag_access.IsValid(0) || tag_access.Get(0) >= member_count) {
					throw SerializationException("UNION tag out of range");
				}
				const auto tag = tag_access.Get(0);
				for (idx_t m = 0; m < member_count; m++) {
					if (m == tag) {
						continue;
					}
					if (!member_validities[m].CanHaveNull()) {
						throw SerializationException("UNION non-selected member must be NULL");
					}
					if (member_validities[m].vector_type == VectorType::CONSTANT_VECTOR) {
						if (member_validities[m].IsValid(0)) {
							throw SerializationException("UNION non-selected member must be NULL");
						}
						continue;
					}
					budget.ConsumeSteps(elem_count, "UNION validation work exceeds wire budget");
					for (idx_t i = 0; i < elem_count; i++) {
						if (member_validities[m].IsValid(i)) {
							throw SerializationException("UNION non-selected member must be NULL");
						}
					}
				}
			} else {
				// Pre-classify members so CONSTANT_VECTOR NULL members are skipped in O(1) and always-valid members
				// enforce a single required tag, bounding per-row work to non-constant nullable members.
				idx_t always_valid_member = DConstants::INVALID_INDEX;
				bool multiple_always_valid = false;
				duckdb::vector<idx_t> nullable_members;
				nullable_members.reserve(member_count);
				for (idx_t m = 0; m < member_count; m++) {
					const auto &mv = member_validities[m];
					const bool always_valid =
					    !mv.CanHaveNull() || (mv.vector_type == VectorType::CONSTANT_VECTOR && mv.IsValid(0));
					if (always_valid) {
						if (always_valid_member == DConstants::INVALID_INDEX) {
							always_valid_member = m;
						} else {
							multiple_always_valid = true;
						}
					} else if (mv.vector_type != VectorType::CONSTANT_VECTOR) {
						nullable_members.push_back(m);
					}
				}
				const idx_t step_cost = SaturatingMul(elem_count, nullable_members.size() + 1);
				budget.ConsumeSteps(step_cost, "UNION validation work exceeds wire budget");
				for (idx_t i = 0; i < elem_count; i++) {
					if (!validity.RowIsValid(i)) {
						continue;
					}
					if (!tag_access.IsValid(i) || tag_access.Get(i) >= member_count) {
						throw SerializationException("UNION tag out of range");
					}
					const auto tag = tag_access.Get(i);
					if (multiple_always_valid ||
					    (always_valid_member != DConstants::INVALID_INDEX && tag != always_valid_member)) {
						throw SerializationException("UNION non-selected member must be NULL");
					}
					for (const idx_t m : nullable_members) {
						if (m != tag && member_validities[m].IsValid(i)) {
							throw SerializationException("UNION non-selected member must be NULL");
						}
					}
				}
			}
		}
	}
	if (logical_type.id() == LogicalTypeId::VARIANT) {
		ValidateVariantStruct(vector, elem_count, /*is_shredded_unshredded=*/false, budget, allocator);
	}
}

void ValidateMapInvariants(const Vector &vector, idx_t elem_count, Allocator &allocator) {
	if (vector.GetType().id() != LogicalTypeId::MAP || elem_count == 0) {
		return;
	}
	const auto &child = ListVector::GetChild(vector);
	const auto *entries = FlatVector::GetData<list_entry_t>(vector);
	const auto &validity = vector.Buffer().GetValidityMask();
	const auto &child_validity = child.Buffer().GetValidityMask();
	const bool child_const = child.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const VectorValidityView key_validity(StructVector::GetEntries(child)[0]);
	const bool key_const = key_validity.vector_type == VectorType::CONSTANT_VECTOR;
	if (child_const || (key_const && !key_validity.IsValid(0))) {
		for (idx_t i = 0; i < elem_count; i++) {
			if (validity.RowIsValid(i) && entries[i].length > 0) {
				if (child_const && !child_validity.RowIsValid(0)) {
					throw SerializationException("MAP entry cannot be NULL");
				}
				if (!key_validity.IsValid(0)) {
					throw SerializationException("MAP key cannot be NULL");
				}
				break;
			}
		}
		return;
	}
	const bool key_needs_scan = !key_const && key_validity.CanHaveNull();
	if (!child_validity.CanHaveNull() && !key_needs_scan) {
		return;
	}
	// Sort and merge referenced [offset, offset + length) intervals using DuckDB-accounted allocator memory so every
	// referenced child entry is validated at most once (O(n log n + list_size)) without unmanaged heap growth.
	idx_t non_empty = 0;
	for (idx_t i = 0; i < elem_count; i++) {
		if (validity.RowIsValid(i) && entries[i].length > 0) {
			non_empty++;
		}
	}
	if (non_empty == 0) {
		return;
	}
	using RangePair = pair<idx_t, idx_t>;
	auto ranges_buf = allocator.Allocate(non_empty * sizeof(RangePair));
	auto *ranges = reinterpret_cast<RangePair *>(ranges_buf.get());
	idx_t idx = 0;
	for (idx_t i = 0; i < elem_count; i++) {
		if (validity.RowIsValid(i) && entries[i].length > 0) {
			ranges[idx++] = RangePair(entries[i].offset, entries[i].offset + entries[i].length);
		}
	}
	std::sort(ranges, ranges + idx);
	idx_t checked_end = 0;
	for (idx_t r = 0; r < idx; r++) {
		const idx_t start = MaxValue<idx_t>(ranges[r].first, checked_end);
		for (idx_t child_idx = start; child_idx < ranges[r].second; child_idx++) {
			if (!child_validity.RowIsValid(child_idx)) {
				throw SerializationException("MAP entry cannot be NULL");
			}
			if (!key_validity.IsValid(child_idx)) {
				throw SerializationException("MAP key cannot be NULL");
			}
		}
		checked_end = MaxValue<idx_t>(checked_end, ranges[r].second);
	}
}

void ValidatePrimitiveVector(Vector &vector, idx_t elem_count) {
	const auto &logical_type = vector.GetType();
	if (logical_type.id() == LogicalTypeId::ENUM) {
		const auto enum_size = EnumType::GetSize(logical_type);
		const auto &validity = vector.Buffer().GetValidityMask();
		const auto physical = logical_type.InternalType();
		for (idx_t i = 0; i < elem_count; i++) {
			if (!validity.RowIsValid(i)) {
				continue;
			}
			uint64_t index = 0;
			if (physical == PhysicalType::UINT8) {
				index = FlatVector::GetData<uint8_t>(vector)[i];
			} else if (physical == PhysicalType::UINT16) {
				index = FlatVector::GetData<uint16_t>(vector)[i];
			} else {
				index = FlatVector::GetData<uint32_t>(vector)[i];
			}
			if (index >= enum_size) {
				throw SerializationException("ENUM index out of range");
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::DECIMAL) {
		const auto width = DecimalType::GetWidth(logical_type);
		const auto &limit = Hugeint::POWERS_OF_TEN[width];
		const auto &validity = vector.Buffer().GetValidityMask();
		const auto physical = logical_type.InternalType();
		for (idx_t i = 0; i < elem_count; i++) {
			if (!validity.RowIsValid(i)) {
				continue;
			}
			hugeint_t value;
			if (physical == PhysicalType::INT16) {
				value = hugeint_t(FlatVector::GetData<int16_t>(vector)[i]);
			} else if (physical == PhysicalType::INT32) {
				value = hugeint_t(FlatVector::GetData<int32_t>(vector)[i]);
			} else if (physical == PhysicalType::INT64) {
				value = hugeint_t(FlatVector::GetData<int64_t>(vector)[i]);
			} else {
				value = FlatVector::GetData<hugeint_t>(vector)[i];
			}
			if (value <= -limit || value >= limit) {
				throw SerializationException("DECIMAL value out of range for declared width");
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::TIME) {
		const auto *times = FlatVector::GetData<dtime_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (validity.RowIsValid(i) && (times[i].value < 0 || times[i].value > Interval::MICROS_PER_DAY)) {
				throw SerializationException("TIME value out of range");
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::TIME_NS) {
		const auto *times = FlatVector::GetData<dtime_ns_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (validity.RowIsValid(i) && (times[i].value < 0 || times[i].value > Interval::NANOS_PER_DAY)) {
				throw SerializationException("TIME_NS value out of range");
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::TIME_TZ) {
		const auto *times = FlatVector::GetData<dtime_tz_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (!validity.RowIsValid(i)) {
				continue;
			}
			const auto micros = times[i].time().value;
			const auto offset = times[i].offset();
			if (micros < 0 || micros > Interval::MICROS_PER_DAY || offset < dtime_tz_t::MIN_OFFSET ||
			    offset > dtime_tz_t::MAX_OFFSET) {
				throw SerializationException("TIME_TZ value out of range");
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::VARCHAR) {
		const auto *strings = FlatVector::GetData<string_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (validity.RowIsValid(i) && !Value::StringIsValid(strings[i].GetData(), strings[i].GetSize())) {
				throw SerializationException("VARCHAR value is not valid UTF-8");
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::BIT) {
		const auto *bits = FlatVector::GetData<string_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (validity.RowIsValid(i)) {
				ValidateBitPayload(const_data_ptr_cast(bits[i].GetData()), bits[i].GetSize());
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::BIGNUM) {
		const auto *nums = FlatVector::GetData<string_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (validity.RowIsValid(i)) {
				ValidateBignumPayload(const_data_ptr_cast(nums[i].GetData()), nums[i].GetSize());
			}
		}
		return;
	}
	if (logical_type.id() == LogicalTypeId::TYPE) {
		const auto *blobs = FlatVector::GetData<string_t>(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		idx_t shared_nodes = MAX_WIRE_VALUE_NODES;
		for (idx_t i = 0; i < elem_count; i++) {
			if (!validity.RowIsValid(i)) {
				continue;
			}
			BytesReadStream type_stream(const_data_ptr_cast(blobs[i].GetData()), blobs[i].GetSize());
			BinaryDeserializer type_deserializer(type_stream);
			WireLimitsGuard type_limits(type_deserializer, type_stream);
			WireValueNodeBudgetScope node_budget(type_deserializer, &shared_nodes);
			type_deserializer.Begin();
			const auto embedded = ReadCheckedWireType(type_deserializer);
			type_deserializer.End();
			if (type_stream.Remaining() != 0) {
				throw SerializationException("unexpected trailing bytes in TYPE value");
			}
			ValidateWireType(embedded, 0);
		}
		return;
	}
	if (logical_type.InternalType() == PhysicalType::BOOL) {
		auto *raw = FlatVector::GetDataMutable(vector);
		const auto &validity = vector.Buffer().GetValidityMask();
		for (idx_t i = 0; i < elem_count; i++) {
			if (!validity.RowIsValid(i)) {
				raw[i] = 0;
			} else if (raw[i] > 1) {
				throw SerializationException("invalid boolean value in vector");
			}
		}
	}
}

// Deserializes and validates every wire vector with pre-allocation stream bounds checks, deferred child allocation for
// LIST/STRUCT/ARRAY, single-pass DICTIONARY_VECTOR validation before Slice(), SHREDDED_VECTOR schema/overlay checks,
// and strict nesting rules so wire payloads cannot trigger InternalException or multi-GiB pre-allocation OOMs.
void DeserializeCheckedVector(Deserializer &deserializer, Vector &vector, idx_t count, const BytesReadStream &stream,
                              DecodeValidationBudget &budget, Allocator &allocator, bool allow_non_flat = true,
                              bool in_constant_struct = false, bool require_flat = false, idx_t logical_fanout = 1) {
	Deserializer::NestingGuard nesting(deserializer);
	const auto &logical_type = vector.GetType();
	const auto vtype =
	    deserializer.ReadPropertyWithExplicitDefault<VectorType>(90, "vector_type", VectorType::FLAT_VECTOR);
	if (require_flat && vtype != VectorType::FLAT_VECTOR) {
		throw SerializationException("ARRAY child vector must be FLAT_VECTOR");
	}
	if (vtype == VectorType::CONSTANT_VECTOR) {
		Vector constant_vec(logical_type, buffer_ptr<VectorBuffer>());
		const bool child_in_const_struct = in_constant_struct || logical_type.InternalType() == PhysicalType::STRUCT;
		const idx_t next_fanout = SaturatingMul(logical_fanout, count);
		DeserializeCheckedVector(deserializer, constant_vec, 1, stream, budget, allocator, /*allow_non_flat=*/false,
		                         child_in_const_struct, /*require_flat=*/false, next_fanout);
		constant_vec.SetVectorType(VectorType::CONSTANT_VECTOR);
		FlatVector::SetSize(constant_vec, count);
		vector.Reference(constant_vec);
		return;
	}
	if (vtype == VectorType::SEQUENCE_VECTOR) {
		if (!allow_non_flat || in_constant_struct) {
			throw SerializationException("unexpected SEQUENCE_VECTOR inside constant container");
		}
		int64_t min_value = 0;
		int64_t max_value = 0;
		if (!logical_type.IsSigned() || !SequenceBounds(logical_type.InternalType(), min_value, max_value)) {
			throw SerializationException("sequence vector requires a signed integer type");
		}
		const auto start = deserializer.ReadProperty<int64_t>(91, "seq_start");
		const auto increment = deserializer.ReadProperty<int64_t>(92, "seq_increment");
		if (start < min_value || start > max_value || increment < min_value || increment > max_value) {
			throw SerializationException("sequence vector value is out of range");
		}
		if (count > 1) {
			// SequenceBuffer::GetValue/ToString computes start + static_cast<int64_t>(uint64_t(increment) * idx),
			// so cap the cumulative offset to int64 range as well as [min_value, max_value].
			if (increment > 0) {
				const uint64_t max_delta =
				    MinValue<uint64_t>(static_cast<uint64_t>(max_value) - static_cast<uint64_t>(start),
				                       static_cast<uint64_t>(NumericLimits<int64_t>::Maximum()));
				if (static_cast<uint64_t>(increment) > max_delta / (count - 1)) {
					throw SerializationException("sequence vector overflows range");
				}
			} else if (increment < 0) {
				const uint64_t step = static_cast<uint64_t>(-(increment + 1)) + 1ULL;
				const uint64_t max_delta =
				    MinValue<uint64_t>(static_cast<uint64_t>(start) - static_cast<uint64_t>(min_value),
				                       static_cast<uint64_t>(NumericLimits<int64_t>::Maximum()) + 1ULL);
				if (step > max_delta / (count - 1)) {
					throw SerializationException("sequence vector underflows range");
				}
			}
		}
		if (logical_fanout > 1) {
			budget.ConsumeListBytes(
			    SaturatingMul(SaturatingMul(logical_fanout, count), GetTypeIdSize(logical_type.InternalType())));
		}
		vector.Sequence(start, increment, count);
		return;
	}
	if (vtype == VectorType::DICTIONARY_VECTOR) {
		if (!allow_non_flat || in_constant_struct) {
			throw SerializationException("unexpected DICTIONARY_VECTOR inside constant container");
		}
		if (count > stream.Remaining() / sizeof(sel_t)) {
			throw SerializationException("dictionary selection vector exceeds remaining message bytes");
		}
		SelectionVector sel(count);
		data_t empty_sel = 0;
		deserializer.ReadProperty(91, "sel_vector", count > 0 ? reinterpret_cast<data_ptr_t>(sel.data()) : &empty_sel,
		                          sizeof(sel_t) * count);
		const auto dict_count = deserializer.ReadProperty<idx_t>(92, "dict_count");
		if (dict_count > count) {
			throw SerializationException("dictionary size exceeds vector size");
		}
		AllocatedData ref_counts_buf;
		uint32_t *ref_counts = nullptr;
		if (dict_count > 0) {
			ref_counts_buf = allocator.Allocate(dict_count * sizeof(uint32_t));
			ref_counts = reinterpret_cast<uint32_t *>(ref_counts_buf.get());
			std::fill_n(ref_counts, dict_count, 0U);
		}
		idx_t max_dup = 0;
		for (idx_t i = 0; i < count; i++) {
			const auto idx = sel.get_index(i);
			if (idx >= dict_count) {
				throw SerializationException("dictionary selection index out of range");
			}
			const idx_t freq = ++ref_counts[idx];
			if (freq > max_dup) {
				max_dup = freq;
			}
		}
		ref_counts_buf.Reset();
		Vector dict(logical_type, buffer_ptr<VectorBuffer>());
		const idx_t dict_fanout = dict_count > 0 ? MaxValue<idx_t>(1ULL, SaturatingMul(logical_fanout, max_dup)) : 0ULL;
		DeserializeCheckedVector(deserializer, dict, dict_count, stream, budget, allocator, /*allow_non_flat=*/true,
		                         /*in_constant_struct=*/false, /*require_flat=*/false, dict_fanout);
		FlatVector::SetSize(dict, dict_count);
		budget.ConsumeSliceBytes(EstimateSliceFlattenBytes(dict, count));
		dict.Slice(sel, count);
		vector.Reference(dict);
		return;
	}
	if (vtype == VectorType::SHREDDED_VECTOR) {
		if (!allow_non_flat || in_constant_struct) {
			throw SerializationException("unexpected SHREDDED_VECTOR inside constant container");
		}
		if (logical_type.id() != LogicalTypeId::VARIANT) {
			throw SerializationException("shredded vectors require VARIANT type");
		}
		const auto shredded_type = deserializer.ReadProperty<CheckedWireType>(91, "shredded_type").type;
		ValidateWireType(shredded_type, 0);
		if (shredded_type.id() != LogicalTypeId::STRUCT || StructType::GetChildCount(shredded_type) != 2) {
			throw SerializationException("shredded vector data must be a struct with two children");
		}
		if (StructType::GetChildType(shredded_type, 0) != VariantShredding::GetUnshreddedType()) {
			throw SerializationException("shredded vector data first child must be canonical VARIANT");
		}
		const auto &inner_shredded_type = StructType::GetChildType(shredded_type, 1);
		if (TypeVisitor::Contains(inner_shredded_type, LogicalTypeId::VARIANT)) {
			throw SerializationException("shredded vector data second child cannot contain VARIANT");
		}
		ValidateShreddedNode(inner_shredded_type);
		Vector shredded_data(shredded_type, buffer_ptr<VectorBuffer>());
		deserializer.ReadObject(92, "shredded_data", [&](Deserializer &obj) {
			DeserializeCheckedVector(obj, shredded_data, count, stream, budget, allocator, /*allow_non_flat=*/true,
			                         /*in_constant_struct=*/false, /*require_flat=*/false, logical_fanout);
		});
		const auto &parts = StructVector::GetEntries(shredded_data);
		const bool shredded_const = shredded_data.GetVectorType() == VectorType::CONSTANT_VECTOR;
		const idx_t row_count = shredded_const ? 1 : count;
		const idx_t shredded_fanout = shredded_const ? SaturatingMul(logical_fanout, count) : logical_fanout;
		budget.ConsumeListBytes(EstimateFlattenInPlaceBytes(parts[1], row_count));
		budget.ConsumeListBytes(EstimateExpandedDataBytes(parts[0], row_count, shredded_fanout, allocator));
		budget.ConsumeListBytes(EstimateExpandedDataBytes(parts[1], row_count, shredded_fanout, allocator));
		ValidateVariantStruct(parts[0], row_count, /*is_shredded_unshredded=*/true, budget, allocator);
		if (row_count > 0 && ShreddedTypeHasOverlay(parts[1].GetType())) {
			const UnshreddedView unshredded_view(parts[0], row_count, allocator);
			auto checker = ShreddedOverlayNode::Build(parts[1], /*is_root=*/true, /*at_row_level=*/true);
			const idx_t check_rows =
			    (unshredded_view.IsSingleRow() && parts[1].GetVectorType() == VectorType::CONSTANT_VECTOR) ? 1
			                                                                                               : row_count;
			UsedOverlayBitset used_overlays;
			OverlayCacheBudget cache_budget;
			for (idx_t r = 0; r < check_rows; r++) {
				used_overlays.Reset();
				checker.Check(r, r, unshredded_view, budget, cache_budget, allocator, used_overlays);
			}
		}
		FlatVector::SetSize(shredded_data, count);
		vector.Shred(shredded_data, count);
		return;
	}
	if (vtype != VectorType::FLAT_VECTOR) {
		throw SerializationException("unsupported vector type in wire chunk");
	}

	if (logical_type.id() == LogicalTypeId::GEOMETRY) {
		const auto geometry_format = deserializer.ReadPropertyWithExplicitDefault<GeometryStorageType>(
		    99, "geometry_format", GeometryStorageType::SPATIAL);
		if (geometry_format != GeometryStorageType::WKB) {
			throw SerializationException("unsupported geometry format in vector");
		}
	}

	const auto has_validity_mask = deserializer.ReadProperty<bool>(100, "has_validity_mask");
	const idx_t capacity = MaxValue<idx_t>(count, 1ULL);
	ValidityMask validity;
	validity.Reset(capacity);
	if (has_validity_mask) {
		const idx_t mask_bytes = ValidityMask::ValidityMaskSize(count);
		if (mask_bytes > stream.Remaining()) {
			throw SerializationException("validity mask exceeds remaining message bytes");
		}
		validity.Initialize(capacity);
		data_t empty_mask = 0;
		deserializer.ReadProperty(101, "validity", count > 0 ? data_ptr_cast(validity.GetData()) : &empty_mask,
		                          mask_bytes);
	}

	const auto physical = logical_type.InternalType();
	if (physical == PhysicalType::STRUCT) {
		const auto &child_types = StructType::GetChildTypes(logical_type);
		duckdb::vector<Vector> children;
		children.reserve(child_types.size());
		idx_t child_count = 0;
		deserializer.ReadList(103, "children", [&](Deserializer::List &list, idx_t i) {
			if (i >= child_types.size()) {
				throw SerializationException("too many struct children in vector");
			}
			child_count++;
			Vector child(child_types[i].second, buffer_ptr<VectorBuffer>());
			list.ReadObject([&](Deserializer &obj) {
				DeserializeCheckedVector(obj, child, count, stream, budget, allocator, /*allow_non_flat=*/true,
				                         in_constant_struct, require_flat, logical_fanout);
			});
			children.push_back(std::move(child));
		});
		if (child_count != child_types.size()) {
			throw SerializationException("struct child count mismatch in vector");
		}
		auto buf = make_buffer<VectorStructBuffer>(std::move(children), capacity_t(capacity));
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		ValidateStructInvariants(vector, count, budget, allocator);
		return;
	}
	if (physical == PhysicalType::LIST) {
		const auto list_size = deserializer.ReadProperty<uint64_t>(104, "list_size");
		if (list_size > NumericLimits<uint32_t>::Maximum()) {
			throw SerializationException("list size exceeds maximum supported size");
		}
		if (count > stream.Remaining()) {
			throw SerializationException("list entry count exceeds remaining message bytes");
		}
		auto child_vec = make_uniq<Vector>(ListType::GetChildType(logical_type), buffer_ptr<VectorBuffer>());
		auto buf = make_buffer<VectorListBuffer>(allocator, capacity_t(capacity), std::move(child_vec));
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		auto *list_entries = reinterpret_cast<list_entry_t *>(buf->GetData());
		const auto &buf_validity = buf->GetValidityMask();
		idx_t entry_count = 0;
		idx_t sum_lengths = 0;
		idx_t non_empty_entries = 0;
		idx_t prev_end = 0;
		bool disjoint_entries = true;
		deserializer.ReadList(105, "entries", [&](Deserializer::List &list, idx_t i) {
			if (i >= count) {
				throw SerializationException("too many list entries in vector");
			}
			entry_count++;
			list.ReadObject([&](Deserializer &obj) {
				list_entries[i].offset = obj.ReadProperty<uint64_t>(100, "offset");
				list_entries[i].length = obj.ReadProperty<uint64_t>(101, "length");
			});
			if (!buf_validity.RowIsValid(i)) {
				list_entries[i] = list_entry_t(0, 0);
			} else if (list_entries[i].offset > list_size ||
			           list_entries[i].length > list_size - list_entries[i].offset) {
				throw SerializationException("list entry out of range of child vector");
			} else if (list_entries[i].length > 0) {
				sum_lengths = SaturatingAdd(sum_lengths, list_entries[i].length);
				non_empty_entries++;
				if (list_entries[i].offset < prev_end) {
					disjoint_entries = false;
				}
				prev_end = MaxValue<idx_t>(prev_end, list_entries[i].offset + list_entries[i].length);
			}
		});
		if (entry_count != count) {
			throw SerializationException("list entry count mismatch in vector");
		}
		// Bound downstream DefaultAllocator expansion in ListLoopHash (hash_t per child slot) and
		// VectorListBuffer::CopyInternal (sel_t per logical expanded element across nested lists).
		budget.ConsumeListBytes(SaturatingMul(list_size, sizeof(hash_t)));
		budget.ConsumeListBytes(SaturatingMul(SaturatingMul(logical_fanout, sum_lengths), sizeof(sel_t)));
		const idx_t max_overlap =
		    disjoint_entries ? (non_empty_entries > 0 ? 1ULL : 0ULL)
		                     : ComputeListMaxOverlap(list_entries, buf_validity, count, non_empty_entries, allocator);
		// Never zero child_fanout when list_size > 0: ListLoopHash unconditionally hashes all list_size child slots
		// even when outer entries have length 0.
		const idx_t child_fanout =
		    list_size > 0 ? MaxValue<idx_t>(1ULL, SaturatingMul(logical_fanout, max_overlap)) : 0ULL;
		deserializer.ReadObject(106, "child", [&](Deserializer &obj) {
			DeserializeCheckedVector(obj, *buf->GetChildMutable(), list_size, stream, budget, allocator,
			                         /*allow_non_flat=*/true, /*in_constant_struct=*/false, /*require_flat=*/false,
			                         child_fanout);
		});
		budget.ConsumeListBytes(EstimateFlattenInPlaceBytes(buf->GetChild(), list_size));
		buf->SetChildSize(list_size);
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		ValidateMapInvariants(vector, count, allocator);
		return;
	}
	if (physical == PhysicalType::ARRAY) {
		const auto array_size = deserializer.ReadProperty<uint64_t>(103, "array_size");
		if (array_size != ArrayType::GetSize(logical_type)) {
			throw SerializationException("array size does not match vector type");
		}
		if (array_size > 0 &&
		    SaturatingMul(SaturatingMul(logical_fanout, count), array_size) > NumericLimits<uint32_t>::Maximum()) {
			throw SerializationException("array child count exceeds maximum supported size");
		}
		auto child_vec = make_uniq<Vector>(ArrayType::GetChildType(logical_type), buffer_ptr<VectorBuffer>());
		deserializer.ReadObject(104, "child", [&](Deserializer &obj) {
			DeserializeCheckedVector(obj, *child_vec, array_size * count, stream, budget, allocator,
			                         /*allow_non_flat=*/false, /*in_constant_struct=*/false, /*require_flat=*/true,
			                         logical_fanout);
		});
		FlatVector::SetSize(*child_vec, array_size * count);
		if (logical_fanout > 1) {
			const idx_t expanded_children = SaturatingMul(SaturatingMul(logical_fanout, count), array_size);
			budget.ConsumeListBytes(SaturatingMul(expanded_children, sizeof(sel_t)));
			budget.ConsumeListBytes(
			    EstimateExpandedDataBytes(*child_vec, array_size * count, logical_fanout, allocator));
		}
		auto buf = make_buffer<VectorArrayBuffer>(std::move(child_vec), array_size, capacity_t(capacity));
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		return;
	}

	if (TypeIsConstantSize(physical)) {
		const idx_t elem_size = GetTypeIdSize(physical);
		if (count > stream.Remaining() / elem_size) {
			throw SerializationException("vector element count exceeds remaining message bytes");
		}
		const idx_t column_size = elem_size * count;
		if (logical_fanout > 1) {
			budget.ConsumeListBytes(SaturatingMul(logical_fanout, column_size));
		}
		auto buf = make_buffer<StandardVectorBuffer>(allocator, capacity_t(capacity), elem_size);
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		if (column_size > 0) {
			auto raw = allocator.Allocate(column_size);
			deserializer.ReadProperty(102, "data", raw.get(), column_size);
			VectorOperations::ReadFromStorage(raw.get(), count, vector);
		} else {
			data_t empty_data = 0;
			deserializer.ReadProperty(102, "data", &empty_data, 0);
		}
		ValidatePrimitiveVector(vector, count);
		return;
	}

	if (logical_type.id() == LogicalTypeId::GEOMETRY) {
		if (count > stream.Remaining()) {
			throw SerializationException("geometry element count exceeds remaining message bytes");
		}
		if (logical_fanout > 1) {
			budget.ConsumeListBytes(SaturatingMul(logical_fanout, SaturatingMul(count, sizeof(string_t))));
		}
		auto buf = make_buffer<VectorStringBuffer>(allocator, capacity_t(capacity));
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		auto *blobs = FlatVector::GetDataMutable<string_t>(vector);
		const auto &buf_validity = vector.Buffer().GetValidityMask();
		idx_t entry_count = 0;
		deserializer.ReadList(102, "data", [&](Deserializer::List &list, idx_t i) {
			if (i >= count) {
				throw SerializationException("too many geometry entries in vector");
			}
			entry_count++;
			auto raw = list.ReadElement<string>();
			if (!buf_validity.RowIsValid(i)) {
				blobs[i] = string_t();
			} else {
				if (logical_fanout > 1) {
					budget.ConsumeListBytes(SaturatingMul(logical_fanout, raw.size()));
				}
				Geometry::FromBinary(string_t(raw.data(), NumericCast<uint32_t>(raw.size())), blobs[i],
				                     StringVector::GetStringHeap(vector), /*strict=*/true);
			}
		});
		if (entry_count != count) {
			throw SerializationException("geometry entry count mismatch in vector");
		}
		return;
	}

	const auto byte_data_length =
	    deserializer.ReadPropertyWithExplicitDefault<optional_idx>(107, "byte_data_length", optional_idx());
	if (byte_data_length.IsValid()) {
		if (count > stream.Remaining() / sizeof(uint32_t)) {
			throw SerializationException("string length table exceeds remaining message bytes");
		}
		const idx_t length_data_length = count * sizeof(uint32_t);
		AllocatedData length_data = length_data_length > 0 ? allocator.Allocate(length_data_length) : AllocatedData();
		data_t empty_len = 0;
		deserializer.ReadProperty(108, "length_data", length_data_length > 0 ? length_data.get() : &empty_len,
		                          length_data_length);
		const idx_t byte_len = byte_data_length.GetIndex();
		deserializer.CheckRemainingBytes(byte_len);
		if (logical_fanout > 1) {
			const idx_t row_bytes = SaturatingAdd(byte_len, SaturatingMul(count, sizeof(string_t)));
			budget.ConsumeListBytes(SaturatingMul(logical_fanout, row_bytes));
		}
		AllocatedData raw_bytes = byte_len > 0 ? allocator.Allocate(byte_len) : AllocatedData();
		data_t empty_bytes = 0;
		deserializer.ReadProperty(109, "byte_data", byte_len > 0 ? raw_bytes.get() : &empty_bytes, byte_len);

		auto buf = make_buffer<VectorStringBuffer>(allocator, capacity_t(capacity));
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		auto *strings = FlatVector::GetDataMutable<string_t>(vector);
		const auto &buf_validity = vector.Buffer().GetValidityMask();
		const auto *lengths_ptr =
		    length_data_length > 0 ? reinterpret_cast<const uint32_t *>(length_data.get()) : nullptr;
		const auto *bytes_ptr = byte_len > 0 ? reinterpret_cast<const char *>(raw_bytes.get()) : nullptr;
		if (byte_len > 0) {
			StringVector::AddAuxiliaryData(vector, make_uniq<WireStringHolder>(std::move(raw_bytes)));
		}
		idx_t remaining_bytes = byte_len;
		for (idx_t i = 0; i < count; i++) {
			if (!buf_validity.RowIsValid(i)) {
				strings[i] = string_t();
				continue;
			}
			const uint32_t len = lengths_ptr[i];
			if (len > remaining_bytes) {
				throw SerializationException("string lengths exceed serialized string data");
			}
			remaining_bytes -= len;
			strings[i] = len > 0 ? string_t(bytes_ptr, len) : string_t();
			bytes_ptr += len;
		}
	} else {
		if (count > stream.Remaining()) {
			throw SerializationException("string element count exceeds remaining message bytes");
		}
		budget.ConsumeSteps(count, "string list count exceeds wire budget");
		if (logical_fanout > 1) {
			budget.ConsumeListBytes(SaturatingMul(logical_fanout, SaturatingMul(count, sizeof(string_t))));
		}
		auto buf = make_buffer<VectorStringBuffer>(allocator, capacity_t(capacity));
		if (has_validity_mask) {
			buf->GetValidityMask() = std::move(validity);
		}
		buf->SetVectorSize(count);
		vector.SetBuffer(std::move(buf));
		auto *strings = FlatVector::GetDataMutable<string_t>(vector);
		const auto &buf_validity = vector.Buffer().GetValidityMask();
		idx_t entry_count = 0;
		deserializer.ReadList(102, "data", [&](Deserializer::List &list, idx_t i) {
			if (i >= count) {
				throw SerializationException("too many string entries in vector");
			}
			entry_count++;
			auto str = list.ReadElement<string>();
			if (!buf_validity.RowIsValid(i)) {
				strings[i] = string_t();
			} else {
				if (logical_fanout > 1) {
					budget.ConsumeListBytes(SaturatingMul(logical_fanout, str.size()));
				}
				strings[i] = StringVector::AddStringOrBlob(vector, str);
			}
		});
		if (entry_count != count) {
			throw SerializationException("string entry count mismatch in vector");
		}
	}
	ValidatePrimitiveVector(vector, count);
}

} // namespace

vector<shared_ptr<const MemoryStream>> ChunkCodec::Encode(uint32_t exchange, const DataChunk &chunk, bool compressed,
                                                          Allocator &allocator, idx_t max_message_bytes) {
	vector<shared_ptr<const MemoryStream>> result;
	constexpr idx_t MAX_SINGLE_MESSAGE_MATERIALIZED = MAX_UNCOMPRESSED_CHUNK_BYTES / 2;
	if (chunk.size() > 1) {
		const idx_t est_materialized = EstimateChunkMaterializedBytes(chunk, allocator);
		if (est_materialized > MAX_SINGLE_MESSAGE_MATERIALIZED) {
			const idx_t target_bytes = MAX_UNCOMPRESSED_CHUNK_BYTES / 4;
			const idx_t step = MaxValue<idx_t>(1ULL, chunk.size() * target_bytes / est_materialized);
			for (idx_t begin = 0; begin < chunk.size(); begin += step) {
				const idx_t end = MinValue<idx_t>(chunk.size(), begin + step);
				auto slice = CopyRows(chunk, begin, end, allocator);
				for (auto &message : Encode(exchange, *slice, compressed, allocator, max_message_bytes)) {
					result.push_back(std::move(message));
				}
			}
			return result;
		}
	}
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
	if (rows == 0 || rows > STANDARD_VECTOR_SIZE) {
		ThrowMalformed(rows == 0 ? "empty rows message" : "too many rows");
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
		if (payload_size > MAX_UNCOMPRESSED_CHUNK_BYTES) {
			ThrowMalformed("rows payload exceeds maximum size");
		}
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
		ValidateWireTypes(types);
		BinaryDeserializer deserializer(stream);
		WireLimitsGuard limits(deserializer, stream);
		deserializer.Begin();
		result.Destroy();
		result.Initialize(allocator, types, vector<bool>(types.size(), false), 0);
		DecodeValidationBudget budget(payload_size);
		idx_t columns = 0;
		deserializer.ReadList(100, "columns", [&](Deserializer::List &list, idx_t column) {
			if (column >= types.size()) {
				throw SerializationException("too many columns");
			}
			list.ReadObject([&](Deserializer &object) {
				DeserializeCheckedVector(object, result.data[column], rows, stream, budget, allocator);
			});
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

void ValidateWireVariantValue(const Value &value) {
	if (value.IsNull()) {
		return;
	}
	if (value.type().id() != LogicalTypeId::VARIANT) {
		throw SerializationException("expected VARIANT wire value");
	}
	const auto &fields = StructValue::GetChildren(value);
	if (fields.size() != 4 || fields[3].IsNull() || fields[3].type().id() != LogicalTypeId::BLOB) {
		throw SerializationException("VARIANT wire value has invalid internal layout");
	}
	const idx_t blob_size = StringValue::Get(fields[3]).size();
	Vector variant_vec(value, count_t(1));
	DecodeValidationBudget budget(MaxValue<idx_t>(DecodeValidationBudget::MIN_STEPS, blob_size));
	ValidateVariantStruct(variant_vec, /*count=*/1, /*is_shredded_unshredded=*/false, budget,
	                      Allocator::DefaultAllocator());
}

} // namespace duckskein
} // namespace duckdb
