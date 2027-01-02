#include "duckskein/exchange/exchange.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/types/string_heap.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/parallel/pipeline.hpp"

#include <type_traits>

namespace duckdb {
namespace duckskein {

void ValidateBignumPayload(const_data_ptr_t payload, idx_t len) {
	if (len < 4) {
		throw SerializationException("BIGNUM payload is too short");
	}
	const bool is_negative = (payload[0] & 0x80U) == 0;
	uint32_t header_bytes = 0;
	if (is_negative) {
		header_bytes = (static_cast<uint32_t>(static_cast<uint8_t>(~payload[0]) & 0x7FU) << 16) |
		               (static_cast<uint32_t>(static_cast<uint8_t>(~payload[1])) << 8) |
		               static_cast<uint32_t>(static_cast<uint8_t>(~payload[2]));
	} else {
		header_bytes = (static_cast<uint32_t>(payload[0] & 0x7FU) << 16) | (static_cast<uint32_t>(payload[1]) << 8) |
		               static_cast<uint32_t>(payload[2]);
	}
	if (static_cast<idx_t>(header_bytes) != len - 3 || (is_negative && payload[3] == 0xFFU) ||
	    (!is_negative && len > 4 && payload[3] == 0x00U)) {
		throw SerializationException("BIGNUM encoding is malformed");
	}
}

void ValidateGeometryPayload(const_data_ptr_t payload, idx_t len, const char *label) {
	if (len > NumericLimits<uint32_t>::Maximum()) {
		throw SerializationException("%s exceeds maximum length", label);
	}
	const string_t raw_wkb(const_char_ptr_cast(payload), NumericCast<uint32_t>(len));
	StringHeap heap;
	string_t validated;
	try {
		Geometry::FromBinary(raw_wkb, validated, heap, /*strict=*/true);
	} catch (const std::exception &ex) {
		throw SerializationException("malformed %s: %s", label, ErrorData(ex).RawMessage());
	}
	if (validated != raw_wkb) {
		throw SerializationException("%s must be canonical little-endian WKB", label);
	}
}

const char *ExchangeKindName(ExchangeKind kind) {
	switch (kind) {
	case ExchangeKind::GATHER:
		return "GATHER";
	case ExchangeKind::BROADCAST:
		return "BROADCAST";
	case ExchangeKind::REPARTITION:
		return "REPARTITION";
	case ExchangeKind::MATERIALIZED:
		return "MATERIALIZED";
	case ExchangeKind::RANGE:
		return "RANGE";
	default:
		return "UNKNOWN";
	}
}

namespace {

void ChargeWireSchemaArrayBytes(idx_t array_elements, idx_t enclosing_arrays, idx_t elem_size, idx_t &total_chunk_bytes,
                                idx_t max_chunk_bytes) {
	const idx_t size = MaxValue<idx_t>(elem_size, 1ULL);
	// DuckDB's VectorCacheEntry for PhysicalType::ARRAY holds both a recursive child VectorCacheEntry and an eager
	// Vector(child_type, array_size * capacity) across all enclosing ARRAY layers simultaneously.
	const idx_t multiplier = enclosing_arrays + 1;
	if (array_elements > max_chunk_bytes / STANDARD_VECTOR_SIZE / size / multiplier) {
		throw SerializationException("wire schema ARRAY allocation exceeds limit");
	}
	const idx_t bytes = array_elements * STANDARD_VECTOR_SIZE * size * multiplier;
	if (bytes > max_chunk_bytes - total_chunk_bytes) {
		throw SerializationException("wire schema ARRAY allocation exceeds limit");
	}
	total_chunk_bytes += bytes;
}

// Enforces the runtime SQL type allowlist, tracks the cumulative enclosing ARRAY element product and enclosing ARRAY
// nesting count (forwarded unchanged through LIST/MAP/STRUCT/TUPLE/UNION because VectorCacheEntry and eager Vector
// construction propagate capacity unchanged across them), and bounds total worst-case single-chunk ARRAY buffer
// allocation across sibling fields and columns.
// When `allow_abstract` is true (used only for Value::TYPE metadata inside ExtensionTypeInfo such as AGGREGATE_STATE
// signatures like count(ANY)), LogicalType::ANY is accepted while all parameterized concrete types remain strictly
// validated.
void ValidateWireTypeInternal(const LogicalType &type, idx_t depth, idx_t array_elements, idx_t enclosing_arrays,
                              bool allow_abstract, idx_t &total_chunk_bytes,
                              idx_t max_chunk_bytes = MAX_WIRE_SCHEMA_ARRAY_BYTES) {
	if (depth > MAX_WIRE_TYPE_DEPTH) {
		throw SerializationException("wire type nesting depth exceeds limit");
	}
	const auto info_type = type.GetTypeInfo().type;
	if (allow_abstract && type.id() == LogicalTypeId::ANY &&
	    (info_type == LogicalTypeInfoType::INVALID_TYPE_INFO || info_type == LogicalTypeInfoType::GENERIC_TYPE_INFO)) {
		return;
	}
	const auto internal = type.InternalType();
	if (internal == PhysicalType::INVALID || internal == PhysicalType::UNKNOWN || internal == PhysicalType::BIT) {
		throw SerializationException("invalid physical type in wire message");
	}
	switch (type.id()) {
	case LogicalTypeId::SQLNULL:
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
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UUID:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::BIT:
	case LogicalTypeId::BIGNUM:
	case LogicalTypeId::GEOMETRY:
	case LogicalTypeId::TYPE:
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, GetTypeIdSize(internal), total_chunk_bytes,
		                           max_chunk_bytes);
		break;
	case LogicalTypeId::ENUM:
		if (info_type != LogicalTypeInfoType::ENUM_TYPE_INFO) {
			throw SerializationException("ENUM wire type is missing enum type info");
		}
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, GetTypeIdSize(internal), total_chunk_bytes,
		                           max_chunk_bytes);
		break;
	case LogicalTypeId::DECIMAL:
		if (info_type != LogicalTypeInfoType::DECIMAL_TYPE_INFO ||
		    !Decimal::IsValidWidthScale(DecimalType::GetWidth(type), DecimalType::GetScale(type))) {
			throw SerializationException("DECIMAL wire type has invalid width or scale");
		}
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, GetTypeIdSize(internal), total_chunk_bytes,
		                           max_chunk_bytes);
		break;
	case LogicalTypeId::LIST:
		if (info_type != LogicalTypeInfoType::LIST_TYPE_INFO) {
			throw SerializationException("LIST wire type is missing child type info");
		}
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, sizeof(list_entry_t), total_chunk_bytes,
		                           max_chunk_bytes);
		ValidateWireTypeInternal(ListType::GetChildType(type), depth + 1, array_elements, enclosing_arrays,
		                         allow_abstract, total_chunk_bytes, max_chunk_bytes);
		break;
	case LogicalTypeId::MAP: {
		if (info_type != LogicalTypeInfoType::LIST_TYPE_INFO) {
			throw SerializationException("MAP wire type is missing child type info");
		}
		const auto &child = ListType::GetChildType(type);
		if (child.id() != LogicalTypeId::STRUCT || child.GetTypeInfo().type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("MAP wire type child must be a STRUCT");
		}
		const auto &child_types = StructType::GetChildTypes(child);
		if (child_types.size() != 2 || child_types[0].first.GetIdentifierName() != "key" ||
		    child_types[1].first.GetIdentifierName() != "value") {
			throw SerializationException("MAP wire type child must have key and value fields");
		}
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, sizeof(list_entry_t), total_chunk_bytes,
		                           max_chunk_bytes);
		ValidateWireTypeInternal(child_types[0].second, depth + 1, array_elements, enclosing_arrays, allow_abstract,
		                         total_chunk_bytes, max_chunk_bytes);
		ValidateWireTypeInternal(child_types[1].second, depth + 1, array_elements, enclosing_arrays, allow_abstract,
		                         total_chunk_bytes, max_chunk_bytes);
		break;
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		if (info_type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("STRUCT wire type is missing child type info");
		}
		// Charge struct validity bitmap overhead even for empty STRUCT/TUPLE inside ARRAY.
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, 1, total_chunk_bytes, max_chunk_bytes);
		for (const auto &child : StructType::GetChildTypes(type)) {
			ValidateWireTypeInternal(child.second, depth + 1, array_elements, enclosing_arrays, allow_abstract,
			                         total_chunk_bytes, max_chunk_bytes);
		}
		break;
	case LogicalTypeId::UNION: {
		if (info_type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("UNION wire type is missing member type info");
		}
		const auto &child_types = StructType::GetChildTypes(type);
		if (child_types.size() < 2 || child_types.size() > UnionType::MAX_UNION_MEMBERS + 1 ||
		    child_types[0].second != LogicalType::UTINYINT) {
			throw SerializationException("UNION wire type has invalid member layout");
		}
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, sizeof(uint8_t), total_chunk_bytes,
		                           max_chunk_bytes);
		for (idx_t i = 1; i < child_types.size(); i++) {
			ValidateWireTypeInternal(child_types[i].second, depth + 1, array_elements, enclosing_arrays, allow_abstract,
			                         total_chunk_bytes, max_chunk_bytes);
		}
		break;
	}
	case LogicalTypeId::VARIANT:
		if (info_type != LogicalTypeInfoType::STRUCT_TYPE_INFO ||
		    StructType::GetChildTypes(type) != StructType::GetChildTypes(LogicalType::VARIANT())) {
			throw SerializationException("VARIANT wire type has invalid layout");
		}
		ChargeWireSchemaArrayBytes(array_elements, enclosing_arrays, sizeof(list_entry_t) * 3 + sizeof(string_t),
		                           total_chunk_bytes, max_chunk_bytes);
		break;
	case LogicalTypeId::ARRAY: {
		if (info_type != LogicalTypeInfoType::ARRAY_TYPE_INFO) {
			throw SerializationException("ARRAY wire type is missing array type info");
		}
		const auto size = ArrayType::GetSize(type);
		if (size == 0 || size > ArrayType::MAX_ARRAY_SIZE || size > ArrayType::MAX_ARRAY_SIZE / array_elements) {
			throw SerializationException("ARRAY wire type has invalid size");
		}
		ValidateWireTypeInternal(ArrayType::GetChildType(type), depth + 1, array_elements * size, enclosing_arrays + 1,
		                         allow_abstract, total_chunk_bytes, max_chunk_bytes);
		break;
	}
	default:
		throw SerializationException("unsupported logical type in wire message");
	}
}

// Rejects legacy deleted type modifiers (field 102) and extension_info (field 103) so untrusted wire LogicalTypes
// cannot smuggle arbitrary Value or LogicalType payloads past CheckedWireType.
struct RejectWireModifiers {
	static RejectWireModifiers Deserialize(Deserializer &) {
		throw SerializationException("unsupported legacy type modifiers in wire type");
	}
};

struct RejectExtensionInfo {
	static unique_ptr<RejectExtensionInfo> Deserialize(Deserializer &) {
		throw SerializationException("unsupported extension type info in wire type");
	}
};

template <bool ALLOW_EXTENSION_INFO>
struct CheckedWireTypeImpl {
	LogicalType type;

	static CheckedWireTypeImpl Deserialize(Deserializer &deserializer);
};

using CheckedExchangeWireType = CheckedWireTypeImpl<true>;

const DeserializationPolicy &DenyAllLogicalTypes() {
	static const DeserializationPolicy policy = []() {
		DeserializationPolicy p;
		using Storage = std::underlying_type<LogicalTypeId>::type;
		for (idx_t id = 0; id <= static_cast<idx_t>(NumericLimits<Storage>::Maximum()); id++) {
			p.Disallow(static_cast<LogicalTypeId>(id));
		}
		return p;
	}();
	return policy;
}

Value ReadValidatedScalarPayload(Deserializer &deserializer, const LogicalType &type) {
	if (type.id() == LogicalTypeId::GEOMETRY) {
		if (deserializer.ReadProperty<bool>(101, "is_null")) {
			return Value(type);
		}
		auto text = deserializer.ReadProperty<string>(102, "value");
		const auto geometry_format = deserializer.ReadPropertyWithExplicitDefault<GeometryStorageType>(
		    103, "geometry_format", GeometryStorageType::SPATIAL);
		if (geometry_format != GeometryStorageType::WKB) {
			throw SerializationException("unsupported geometry format in scalar wire value");
		}
		string blob;
		try {
			blob = Blob::ToBlob(text);
		} catch (const std::exception &ex) {
			throw SerializationException("malformed GEOMETRY wire value: %s", ErrorData(ex).RawMessage());
		}
		ValidateGeometryPayload(const_data_ptr_cast(blob.data()), blob.size());
		auto val = GeoType::HasCRS(type)
		               ? Value::GEOMETRY(const_data_ptr_cast(blob.data()), blob.size(), GeoType::GetCRS(type))
		               : Value::GEOMETRY(const_data_ptr_cast(blob.data()), blob.size());
		if (type.HasAlias() || type.GetTypeInfo().extension_info) {
			return val.WithType(type);
		}
		return val;
	}
	struct ScopedGuard {
		Deserializer &deserializer;
		optional<DeserializationPolicy> prev_policy;
		~ScopedGuard() {
			deserializer.Unset<LogicalType>();
			if (prev_policy) {
				deserializer.SetPolicy(*prev_policy);
			} else {
				deserializer.ClearPolicy();
			}
		}
	};
	const auto prev_policy = deserializer.GetPolicy();
	deserializer.Set<const LogicalType &>(type);
	deserializer.SetPolicy(DenyAllLogicalTypes());
	ScopedGuard guard {deserializer, prev_policy};
	Value value;
	try {
		value = Value::Deserialize(deserializer);
	} catch (const SerializationException &) {
		throw;
	} catch (const std::exception &ex) {
		throw SerializationException("malformed scalar wire value: %s", ErrorData(ex).RawMessage());
	}
	if (value.type().id() == LogicalTypeId::SQLNULL && !value.IsNull()) {
		throw SerializationException("non-null SQLNULL wire value");
	}
	if (!value.IsNull() && value.type().id() == LogicalTypeId::BIGNUM) {
		const auto &raw = StringValue::Get(value);
		ValidateBignumPayload(const_data_ptr_cast(raw.data()), raw.size());
	}
	return value;
}

constexpr idx_t MAX_WIRE_STRUCT_FIELDS = 65536;
constexpr idx_t MAX_WIRE_ENUM_VALUES = 262144;

struct WireValueNodeBudget : public SerializationData::CustomData {
	idx_t local_remaining = MAX_WIRE_VALUE_NODES;
	idx_t *remaining_ptr = &local_remaining;

	explicit WireValueNodeBudget(idx_t max_nodes = MAX_WIRE_VALUE_NODES)
	    : local_remaining(max_nodes), remaining_ptr(&local_remaining) {
	}
	explicit WireValueNodeBudget(idx_t *shared_remaining) : remaining_ptr(shared_remaining) {
	}

	idx_t &Remaining() {
		return *remaining_ptr;
	}

	static std::string GetType() {
		return "duckskein_wire_value_node_budget";
	}
};

struct WireValueNodeBudgetGuard {
	Deserializer &deserializer;
	WireValueNodeBudget local_budget;
	optional_ptr<WireValueNodeBudget> previous_budget;
	bool installed = false;

	explicit WireValueNodeBudgetGuard(Deserializer &deserializer_p, idx_t max_nodes = MAX_WIRE_VALUE_NODES,
	                                  bool override_outer = false)
	    : deserializer(deserializer_p), local_budget(max_nodes) {
		auto existing = deserializer.GetSerializationData().TryGetCustom<WireValueNodeBudget>();
		if (!existing) {
			deserializer.GetSerializationData().SetCustom(local_budget);
			installed = true;
		} else if (override_outer) {
			previous_budget = existing;
			deserializer.GetSerializationData().UnsetCustom<WireValueNodeBudget>();
			deserializer.GetSerializationData().SetCustom(local_budget);
			installed = true;
		}
	}

	WireValueNodeBudgetGuard(Deserializer &deserializer_p, idx_t *shared_remaining)
	    : deserializer(deserializer_p), local_budget(shared_remaining) {
		auto existing = deserializer.GetSerializationData().TryGetCustom<WireValueNodeBudget>();
		if (existing) {
			previous_budget = existing;
			deserializer.GetSerializationData().UnsetCustom<WireValueNodeBudget>();
		}
		deserializer.GetSerializationData().SetCustom(local_budget);
		installed = true;
	}

	~WireValueNodeBudgetGuard() {
		if (installed) {
			deserializer.GetSerializationData().UnsetCustom<WireValueNodeBudget>();
			if (previous_budget) {
				deserializer.GetSerializationData().SetCustom(*previous_budget);
			}
		}
	}

	WireValueNodeBudget &Budget() {
		return *deserializer.GetSerializationData().TryGetCustom<WireValueNodeBudget>();
	}
};

void ConsumeWireValueNode(idx_t &remaining_nodes) {
	if (remaining_nodes == 0) {
		throw SerializationException("wire value node count exceeds limit");
	}
	remaining_nodes--;
}

Value ReadCheckedValueInternal(Deserializer &deserializer, optional_ptr<const LogicalType> inherited,
                               idx_t &remaining_nodes, bool allow_abstract_type, bool allow_union) {
	ConsumeWireValueNode(remaining_nodes);
	auto parsed = deserializer.ReadPropertyWithExplicitDefault<CheckedExchangeWireType>(
	    100, "type", CheckedExchangeWireType {LogicalType::INVALID});
	LogicalType type = std::move(parsed.type);
	if (type.id() == LogicalTypeId::INVALID) {
		if (!inherited) {
			throw SerializationException("wire value is missing type");
		}
		type = *inherited;
	} else if (inherited && inherited->id() != LogicalTypeId::ANY && type != *inherited) {
		throw SerializationException("wire value type mismatch");
	}
	ValidateWireType(type);
	if (type.id() == LogicalTypeId::UNION && !allow_union) {
		throw SerializationException("UNION value is not supported in extension type info");
	}
	if (!type.IsNested() && type.id() != LogicalTypeId::TYPE) {
		return ReadValidatedScalarPayload(deserializer, type);
	}
	if (deserializer.ReadProperty<bool>(101, "is_null")) {
		return Value(type);
	}
	const auto preserve_type = [&](Value val) -> Value {
		if (type.HasAlias() || type.GetTypeInfo().extension_info) {
			return val.WithType(type);
		}
		return val;
	};
	if (type.id() == LogicalTypeId::TYPE) {
		auto inner = deserializer.ReadProperty<CheckedExchangeWireType>(102, "value").type;
		idx_t total_chunk_bytes = 0;
		ValidateWireTypeInternal(inner, /*depth=*/0, /*array_elements=*/1, /*enclosing_arrays=*/0, allow_abstract_type,
		                         total_chunk_bytes);
		return preserve_type(Value::TYPE(std::move(inner)));
	}
	switch (type.InternalType()) {
	case PhysicalType::LIST: {
		const auto &child_type = ListType::GetChildType(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t) {
				list.ReadObject([&](Deserializer &elem) {
					children.push_back(
					    ReadCheckedValueInternal(elem, &child_type, remaining_nodes, allow_abstract_type, allow_union));
				});
			});
		});
		if (type.id() == LogicalTypeId::MAP) {
			try {
				return preserve_type(Value::MAP(child_type, std::move(children)));
			} catch (const SerializationException &) {
				throw;
			} catch (const std::exception &ex) {
				throw SerializationException("malformed wire MAP value: %s", ErrorData(ex).RawMessage());
			}
		}
		return preserve_type(Value::LIST(child_type, std::move(children)));
	}
	case PhysicalType::STRUCT: {
		const auto &child_types = StructType::GetChildTypes(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t i) {
				if (i >= child_types.size()) {
					throw SerializationException("too many children in wire STRUCT value");
				}
				list.ReadObject([&](Deserializer &elem) {
					children.push_back(ReadCheckedValueInternal(elem, &child_types[i].second, remaining_nodes,
					                                            allow_abstract_type, allow_union));
				});
			});
		});
		if (children.size() != child_types.size()) {
			throw SerializationException("wire STRUCT value child count mismatch");
		}
		if (type.id() == LogicalTypeId::UNION) {
			const auto member_count = UnionType::GetMemberCount(type);
			if (children.empty() || children[0].IsNull() || children[0].type() != LogicalType::UTINYINT) {
				throw SerializationException("wire UNION value has invalid tag");
			}
			const auto tag = children[0].GetValueUnsafe<uint8_t>();
			if (tag >= member_count) {
				throw SerializationException("wire UNION tag out of range");
			}
			for (idx_t i = 0; i < member_count; i++) {
				if (i != tag && !children[i + 1].IsNull()) {
					throw SerializationException("wire UNION has non-null inactive member");
				}
			}
		}
		auto result = Value::STRUCT(type, std::move(children));
		if (type.id() == LogicalTypeId::VARIANT) {
			ValidateWireVariantValue(result);
		}
		return result;
	}
	case PhysicalType::ARRAY: {
		const auto &child_type = ArrayType::GetChildType(type);
		const auto expected_size = ArrayType::GetSize(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t i) {
				if (i >= expected_size) {
					throw SerializationException("too many children in wire ARRAY value");
				}
				list.ReadObject([&](Deserializer &elem) {
					children.push_back(
					    ReadCheckedValueInternal(elem, &child_type, remaining_nodes, allow_abstract_type, allow_union));
				});
			});
		});
		if (children.size() != expected_size) {
			throw SerializationException("wire ARRAY value child count mismatch");
		}
		return preserve_type(Value::ARRAY(child_type, std::move(children)));
	}
	default:
		throw SerializationException("unsupported nested type in wire value");
	}
}

struct CheckedExtensionInfo {
	unique_ptr<ExtensionTypeInfo> info;

	static unique_ptr<CheckedExtensionInfo> Deserialize(Deserializer &deserializer) {
		WireValueNodeBudgetGuard budget_guard(deserializer);
		auto &remaining_nodes = budget_guard.Budget().Remaining();
		auto result = make_uniq<ExtensionTypeInfo>();
		deserializer.ReadOptionalList(100, "modifiers", [&](Deserializer::List &list, idx_t) {
			ConsumeWireValueNode(remaining_nodes);
			list.ReadObject([&](Deserializer &mod_obj) {
				Value val;
				mod_obj.ReadObject(100, "value", [&](Deserializer &val_obj) {
					val = ReadCheckedValueInternal(val_obj, nullptr, remaining_nodes, /*allow_abstract_type=*/true,
					                               /*allow_union=*/false);
				});
				LogicalTypeModifier mod(std::move(val));
				mod_obj.ReadPropertyWithDefault<string>(101, "label", mod.label);
				if (!Value::StringIsValid(mod.label)) {
					throw SerializationException("wire type modifier label is not valid UTF-8");
				}
				result->modifiers.push_back(std::move(mod));
			});
		});
		deserializer.ReadOptionalList(101, "properties", [&](Deserializer::List &list, idx_t) {
			ConsumeWireValueNode(remaining_nodes);
			list.ReadObject([&](Deserializer &entry_obj) {
				auto key = entry_obj.ReadProperty<string>(0, "key");
				if (!Value::StringIsValid(key)) {
					throw SerializationException("wire extension type property key is not valid UTF-8");
				}
				Value val;
				entry_obj.ReadObject(1, "value", [&](Deserializer &val_obj) {
					val = ReadCheckedValueInternal(val_obj, nullptr, remaining_nodes, /*allow_abstract_type=*/true,
					                               /*allow_union=*/false);
				});
				result->properties[std::move(key)] = std::move(val);
			});
		});
		auto wrapper = make_uniq<CheckedExtensionInfo>();
		wrapper->info = std::move(result);
		return wrapper;
	}
};

template <bool ALLOW_EXTENSION_INFO>
struct CheckedTypeInfo {
	using ChildType = CheckedWireTypeImpl<ALLOW_EXTENSION_INFO>;
	unique_ptr<LogicalTypeInfo> info;

	explicit CheckedTypeInfo(unique_ptr<LogicalTypeInfo> info_p) : info(std::move(info_p)) {
	}

	static unique_ptr<CheckedTypeInfo> Deserialize(Deserializer &deserializer) {
		const auto info_type = deserializer.ReadProperty<LogicalTypeInfoType>(100, "type");
		auto alias = deserializer.ReadPropertyWithDefault<string>(101, "alias");
		if (!Value::StringIsValid(alias)) {
			throw SerializationException("wire type alias is not valid UTF-8");
		}
		deserializer.ReadDeletedProperty<RejectWireModifiers>(102, "modifiers");
		unique_ptr<ExtensionTypeInfo> extension_info;
		if constexpr (ALLOW_EXTENSION_INFO) {
			if (!alias.empty()) {
				auto ext =
				    deserializer.ReadPropertyWithDefault<unique_ptr<CheckedExtensionInfo>>(103, "extension_info");
				if (ext) {
					extension_info = std::move(ext->info);
				}
			} else {
				(void)deserializer.ReadPropertyWithDefault<unique_ptr<RejectExtensionInfo>>(103, "extension_info");
			}
		} else {
			(void)deserializer.ReadPropertyWithDefault<unique_ptr<RejectExtensionInfo>>(103, "extension_info");
		}
		unique_ptr<LogicalTypeInfo> result;
		switch (info_type) {
		case LogicalTypeInfoType::INVALID_TYPE_INFO:
			return nullptr;
		case LogicalTypeInfoType::GENERIC_TYPE_INFO:
			result = make_uniq<LogicalTypeInfo>(info_type);
			break;
		case LogicalTypeInfoType::DECIMAL_TYPE_INFO:
			result = DecimalTypeInfo::Deserialize(deserializer);
			break;
		case LogicalTypeInfoType::STRING_TYPE_INFO:
			result = StringTypeInfo::Deserialize(deserializer);
			if (!Value::StringIsValid(result->Cast<StringTypeInfo>().collation)) {
				throw SerializationException("wire type collation is not valid UTF-8");
			}
			break;
		case LogicalTypeInfoType::GEO_TYPE_INFO:
			result = GeoTypeInfo::Deserialize(deserializer);
			if (!Value::StringIsValid(result->Cast<GeoTypeInfo>().crs.GetDefinition())) {
				throw SerializationException("wire type CRS definition is not valid UTF-8");
			}
			break;
		case LogicalTypeInfoType::LIST_TYPE_INFO: {
			auto child = deserializer.ReadProperty<ChildType>(200, "child_type");
			result = make_uniq<ListTypeInfo>(std::move(child.type));
			break;
		}
		case LogicalTypeInfoType::ARRAY_TYPE_INFO: {
			auto child = deserializer.ReadProperty<ChildType>(200, "child_type");
			const auto size = deserializer.ReadPropertyWithDefault<uint32_t>(201, "size");
			result = make_uniq<ArrayTypeInfo>(std::move(child.type), size);
			break;
		}
		case LogicalTypeInfoType::STRUCT_TYPE_INFO: {
			child_list_t<LogicalType> children;
			deserializer.ReadOptionalList(200, "child_types", [&](Deserializer::List &list, idx_t i) {
				if (i >= MAX_WIRE_STRUCT_FIELDS) {
					throw SerializationException("wire STRUCT field count exceeds limit");
				}
				list.ReadObject([&](Deserializer &entry_obj) {
					auto field_name = entry_obj.ReadProperty<Identifier>(0, "first");
					if (!Value::StringIsValid(field_name.GetIdentifierName())) {
						throw SerializationException("wire STRUCT field name is not valid UTF-8");
					}
					auto child_type = entry_obj.ReadProperty<ChildType>(1, "second");
					children.emplace_back(std::move(field_name), std::move(child_type.type));
				});
			});
			result = make_uniq<StructTypeInfo>(std::move(children));
			break;
		}
		case LogicalTypeInfoType::ENUM_TYPE_INFO: {
			const auto values_count = deserializer.ReadProperty<idx_t>(200, "values_count");
			if (values_count > MAX_WIRE_ENUM_VALUES) {
				throw SerializationException("ENUM size exceeds maximum supported size");
			}
			// Each serialized enum string occupies at least 1 byte (varint length) in the binary stream.
			deserializer.CheckRemainingBytes(values_count);
			vector<string> raw_strings;
			unordered_set<string> seen_strings;
			deserializer.ReadList(201, "values", [&](Deserializer::List &list, idx_t i) {
				if (i >= values_count) {
					throw SerializationException("ENUM value count exceeds declared size");
				}
				auto str = list.ReadElement<string>();
				if (!Value::StringIsValid(str)) {
					throw SerializationException("ENUM value is not valid UTF-8");
				}
				if (!seen_strings.insert(str).second) {
					throw SerializationException("ENUM contains duplicate value");
				}
				raw_strings.push_back(std::move(str));
			});
			if (raw_strings.size() != values_count) {
				throw SerializationException("ENUM value count mismatch");
			}
			Vector values(LogicalType::VARCHAR, values_count);
			auto *entries = FlatVector::GetDataMutable<string_t>(values);
			for (idx_t i = 0; i < values_count; i++) {
				entries[i] = StringVector::AddString(values, raw_strings[i]);
			}
			result = EnumTypeInfo::CreateTypeInfo(values, values_count);
			break;
		}
		default:
			throw SerializationException("unsupported type info in wire type");
		}
		result->alias = std::move(alias);
		result->extension_info = std::move(extension_info);
		return make_uniq<CheckedTypeInfo>(std::move(result));
	}
};

template <bool ALLOW_EXTENSION_INFO>
CheckedWireTypeImpl<ALLOW_EXTENSION_INFO>
CheckedWireTypeImpl<ALLOW_EXTENSION_INFO>::Deserialize(Deserializer &deserializer) {
	auto id = deserializer.ReadProperty<LogicalTypeId>(100, "id");
	deserializer.CheckAllowed(id);
	auto wrapped =
	    deserializer.ReadPropertyWithDefault<unique_ptr<CheckedTypeInfo<ALLOW_EXTENSION_INFO>>>(101, "type_info");
	unique_ptr<LogicalTypeInfo> type_info = wrapped ? std::move(wrapped->info) : nullptr;
	if (id == LogicalTypeId::STRUCT && type_info && type_info->type == LogicalTypeInfoType::STRUCT_TYPE_INFO &&
	    StructType::AllUnnamed(type_info->Cast<StructTypeInfo>().child_types)) {
		id = LogicalTypeId::TUPLE;
	}
	const auto info_type = type_info ? type_info->type : LogicalTypeInfoType::INVALID_TYPE_INFO;
	if (info_type == LogicalTypeInfoType::DECIMAL_TYPE_INFO) {
		const auto &decimal_info = type_info->Cast<DecimalTypeInfo>();
		if (!Decimal::IsValidWidthScale(decimal_info.width, decimal_info.scale)) {
			throw SerializationException("invalid DECIMAL width or scale in wire type");
		}
	}
	LogicalType result;
	try {
		result = LogicalType(id, std::move(type_info));
	} catch (const SerializationException &) {
		throw;
	} catch (const std::exception &ex) {
		throw SerializationException("invalid logical type in wire type: %s", ErrorData(ex).RawMessage());
	}
	if (info_type != LogicalTypeInfoType::INVALID_TYPE_INFO && info_type != LogicalTypeInfoType::GENERIC_TYPE_INFO &&
	    !result.HasParameters()) {
		throw SerializationException("type info does not match logical type in wire type");
	}
	if (Geometry::IsSpatialGeometryType(result)) {
		return {LogicalType::GEOMETRY()};
	}
	return {std::move(result)};
}

} // namespace

CheckedWireType CheckedWireType::Deserialize(Deserializer &deserializer) {
	return {CheckedWireTypeImpl<false>::Deserialize(deserializer).type};
}

CheckedWireScalarValue CheckedWireScalarValue::Deserialize(Deserializer &deserializer) {
	auto type = deserializer.ReadProperty<CheckedWireType>(100, "type").type;
	ValidateWireType(type);
	if (type.IsNested() || type.id() == LogicalTypeId::ENUM || type.id() == LogicalTypeId::TYPE) {
		throw SerializationException("wire scalar value has disallowed type");
	}
	return {ReadValidatedScalarPayload(deserializer, type)};
}

Value ReadCheckedWireValue(Deserializer &deserializer) {
	WireValueNodeBudgetGuard budget_guard(deserializer);
	return ReadCheckedValueInternal(deserializer, nullptr, budget_guard.Budget().Remaining(),
	                                /*allow_abstract_type=*/false, /*allow_union=*/true);
}

LogicalType ReadCheckedWireType(Deserializer &deserializer) {
	WireValueNodeBudgetGuard budget_guard(deserializer);
	return CheckedExchangeWireType::Deserialize(deserializer).type;
}

struct WireValueNodeBudgetScope::Impl {
	Impl(Deserializer &deserializer, idx_t max_nodes, bool override_outer)
	    : guard(deserializer, max_nodes, override_outer) {
	}
	Impl(Deserializer &deserializer, idx_t *shared_remaining) : guard(deserializer, shared_remaining) {
	}
	WireValueNodeBudgetGuard guard;
};

WireValueNodeBudgetScope::WireValueNodeBudgetScope(Deserializer &deserializer, idx_t max_nodes, bool override_outer)
    : impl(make_uniq<Impl>(deserializer, max_nodes, override_outer)) {
}

WireValueNodeBudgetScope::WireValueNodeBudgetScope(Deserializer &deserializer, idx_t *shared_remaining)
    : impl(make_uniq<Impl>(deserializer, shared_remaining)) {
}

WireValueNodeBudgetScope::~WireValueNodeBudgetScope() = default;

vector<LogicalType> ReadCheckedWireTypes(Deserializer &deserializer, field_id_t field_id, const char *name,
                                         idx_t max_count) {
	WireValueNodeBudgetGuard budget_guard(deserializer);
	vector<LogicalType> result;
	deserializer.ReadList(field_id, name, [&](Deserializer::List &list, idx_t i) {
		if (i >= max_count) {
			throw SerializationException("wire type list exceeds maximum column count");
		}
		result.push_back(list.ReadElement<CheckedExchangeWireType>().type);
	});
	return result;
}

vector<Value> ReadCheckedWireScalarValues(Deserializer &deserializer, field_id_t field_id, const char *name,
                                          idx_t max_count) {
	vector<Value> result;
	deserializer.ReadList(field_id, name, [&](Deserializer::List &list, idx_t i) {
		if (i >= max_count) {
			throw SerializationException("wire scalar value list exceeds limit");
		}
		result.push_back(list.ReadElement<CheckedWireScalarValue>().value);
	});
	return result;
}

void ValidateWireType(const LogicalType &type, idx_t depth) {
	idx_t total_chunk_bytes = 0;
	ValidateWireTypeInternal(type, depth, 1, 0, /*allow_abstract=*/false, total_chunk_bytes);
}

void ValidateWireTypeWithBudget(const LogicalType &type, idx_t depth, idx_t &total_chunk_bytes, idx_t max_chunk_bytes) {
	ValidateWireTypeInternal(type, depth, 1, 0, /*allow_abstract=*/false, total_chunk_bytes, max_chunk_bytes);
}

void ValidateWireTypes(const vector<LogicalType> &types) {
	idx_t total_chunk_bytes = 0;
	for (const auto &type : types) {
		ValidateWireTypeInternal(type, 0, 1, 0, /*allow_abstract=*/false, total_chunk_bytes);
	}
}

idx_t Exchange::GetBatchIndex(idx_t producer, idx_t producer_count, idx_t batch) {
	if (producer >= producer_count) {
		throw InternalException("exchange producer %llu is out of range for %llu producers", producer, producer_count);
	}
	// Reserve a bounded stride per producer instead of dividing all of BATCH_INCREMENT evenly, so multi-pipeline
	// sinks such as PipelineBroadcastExchange over UNION ALL can sum per-pipeline batch ranges without overflow.
	// ToPipelinePartitionData adds base + 1 and requires < base + BATCH_INCREMENT - 1, so valid indices are
	// strictly less than BATCH_INCREMENT - 2.
	constexpr idx_t MAX_BATCHES_PER_PRODUCER = 100000000ULL;
	const auto stride =
	    MinValue<idx_t>(MAX_BATCHES_PER_PRODUCER, (PipelineBuildState::BATCH_INCREMENT - 2) / producer_count);
	if (batch >= stride) {
		throw InternalException("exchange batch %llu exceeds per-producer batch index range %llu", batch, stride);
	}
	return producer * stride + batch;
}

void Exchange::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "id", id);
	serializer.WriteProperty(101, "kind", static_cast<uint8_t>(kind));
	serializer.WriteProperty(102, "hash_columns", hash_columns);
	serializer.WriteProperty(103, "ordered", ordered);
	serializer.WriteProperty(104, "spooled", spooled);
	serializer.WriteProperty(105, "types", types);
	serializer.WriteProperty(106, "producers", producers);
	serializer.WriteProperty(107, "consumers", consumers);
	serializer.WriteProperty(108, "null_keys", static_cast<uint8_t>(null_keys));
	serializer.WriteProperty(109, "range_keys", range_keys);
	serializer.WriteProperty(110, "preserve_peers", preserve_peers);
	serializer.WriteProperty(111, "fixed_order", fixed_order);
	serializer.WriteProperty(112, "reader_counts", reader_counts);
	serializer.WriteObject(113, "window_patch", [&](Serializer &object) { window_patch.Serialize(object); });
	serializer.WriteObject(114, "window_halo", [&](Serializer &object) { window_halo.Serialize(object); });
	serializer.WritePropertyWithDefault(115, "replicated", replicated, false);
	serializer.WritePropertyWithDefault(116, "adaptive_partial_agg", adaptive_partial_agg, false);
	serializer.WritePropertyWithDefault<uint8_t>(117, "adaptive_role", static_cast<uint8_t>(adaptive_role), 0);
	serializer.WritePropertyWithDefault<uint32_t>(118, "adaptive_pair_id", adaptive_pair_id, 0);
}

Exchange Exchange::Deserialize(Deserializer &deserializer) {
	Exchange result;
	deserializer.ReadProperty(100, "id", result.id);
	const auto kind = deserializer.ReadProperty<uint8_t>(101, "kind");
	if (kind > static_cast<uint8_t>(ExchangeKind::RANGE)) {
		throw SerializationException("unknown kind of exchange");
	}
	result.kind = static_cast<ExchangeKind>(kind);
	constexpr idx_t MAX_EXCHANGE_LIST = 65536;
	const auto read_bounded_idx_list = [&](uint16_t field_id, const char *name, const char *err) {
		vector<idx_t> values;
		deserializer.ReadList(field_id, name, [&](Deserializer::List &list, idx_t i) {
			if (i >= MAX_EXCHANGE_LIST) {
				throw SerializationException("%s", err);
			}
			values.push_back(list.ReadElement<idx_t>());
		});
		return values;
	};
	result.hash_columns = read_bounded_idx_list(102, "hash_columns", "too many exchange hash columns");
	deserializer.ReadProperty(103, "ordered", result.ordered);
	deserializer.ReadProperty(104, "spooled", result.spooled);
	result.types = ReadCheckedWireTypes(deserializer, 105, "types");
	result.producers = read_bounded_idx_list(106, "producers", "too many exchange producers");
	result.consumers = read_bounded_idx_list(107, "consumers", "too many exchange consumers");
	const auto has_duplicates = [](const vector<idx_t> &participants) {
		unordered_set<idx_t> seen;
		seen.reserve(participants.size());
		for (const auto p : participants) {
			if (!seen.insert(p).second) {
				return true;
			}
		}
		return false;
	};
	if (has_duplicates(result.producers) || has_duplicates(result.consumers)) {
		throw SerializationException("exchange participant list contains duplicate entries");
	}
	const auto null_keys = deserializer.ReadProperty<uint8_t>(108, "null_keys");
	if (null_keys > static_cast<uint8_t>(NullKeys::NOWHERE)) {
		throw SerializationException("unknown place for rows with NULL as a key");
	}
	result.null_keys = static_cast<NullKeys>(null_keys);
	deserializer.ReadList(109, "range_keys", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_EXCHANGE_LIST) {
			throw SerializationException("too many exchange range keys");
		}
		result.range_keys.push_back(list.ReadElement<RangeOrderKey>());
	});
	deserializer.ReadProperty(110, "preserve_peers", result.preserve_peers);
	deserializer.ReadProperty(111, "fixed_order", result.fixed_order);
	result.reader_counts = read_bounded_idx_list(112, "reader_counts", "too many exchange reader counts");
	deserializer.ReadObject(113, "window_patch",
	                        [&](Deserializer &object) { result.window_patch = WindowPatchSpec::Deserialize(object); });
	deserializer.ReadObject(114, "window_halo",
	                        [&](Deserializer &object) { result.window_halo = WindowHaloSpec::Deserialize(object); });
	deserializer.ReadPropertyWithExplicitDefault(115, "replicated", result.replicated, false);
	deserializer.ReadPropertyWithExplicitDefault(116, "adaptive_partial_agg", result.adaptive_partial_agg, false);
	const auto adaptive_role_raw = deserializer.ReadPropertyWithExplicitDefault<uint8_t>(117, "adaptive_role", 0);
	if (adaptive_role_raw > static_cast<uint8_t>(AdaptiveRole::PROBE)) {
		throw SerializationException("unknown adaptive exchange role");
	}
	result.adaptive_role = static_cast<AdaptiveRole>(adaptive_role_raw);
	deserializer.ReadPropertyWithExplicitDefault<uint32_t>(118, "adaptive_pair_id", result.adaptive_pair_id, 0);
	if (!result.hash_columns.empty() && result.kind != ExchangeKind::REPARTITION) {
		throw SerializationException("hash columns require a REPARTITION exchange");
	}
	if (result.replicated && result.kind != ExchangeKind::MATERIALIZED) {
		throw SerializationException("replicated requires a MATERIALIZED exchange");
	}
	if (result.adaptive_partial_agg && (result.kind != ExchangeKind::REPARTITION || result.ordered ||
	                                    result.hash_columns.empty() || result.adaptive_role != AdaptiveRole::NONE)) {
		throw SerializationException(
		    "adaptive partial aggregate requires an unordered keyed non-adaptive REPARTITION exchange");
	}
	if (result.adaptive_role == AdaptiveRole::NONE && result.adaptive_pair_id != 0) {
		throw SerializationException("adaptive pair id requires a non-NONE adaptive exchange role");
	}
	if (result.adaptive_role != AdaptiveRole::NONE &&
	    (result.kind != ExchangeKind::REPARTITION || result.ordered || result.spooled || result.hash_columns.empty() ||
	     result.producers.size() < 2 || result.producers != result.consumers)) {
		throw SerializationException(
		    "adaptive join routing requires a multi-worker symmetric unspooled keyed REPARTITION exchange");
	}
	ValidateWireTypes(result.types);
	if (result.window_patch.enabled && result.window_halo.enabled) {
		throw SerializationException("an exchange cannot enable both window patch and window halo");
	}
	if ((result.window_patch.enabled || result.window_halo.enabled) &&
	    (result.kind != ExchangeKind::MATERIALIZED || result.replicated)) {
		throw SerializationException("window patch or halo requires a local MATERIALIZED exchange");
	}
	result.window_patch.Validate(result.types);
	result.window_halo.Validate(result.types);
	return result;
}

} // namespace duckskein
} // namespace duckdb
