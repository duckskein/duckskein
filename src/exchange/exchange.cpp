#include "duckskein/exchange/exchange.hpp"

#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/parallel/pipeline.hpp"

#include <type_traits>

namespace duckdb {
namespace duckskein {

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

// Enforces the runtime SQL type allowlist and tracks the cumulative enclosing ARRAY element product (forwarded
// unchanged through LIST/MAP/STRUCT/TUPLE/UNION because VectorCacheEntry propagates capacity unchanged across them).
// When `allow_abstract` is true (used only for Value::TYPE metadata inside ExtensionTypeInfo such as AGGREGATE_STATE
// signatures like count(ANY)), LogicalType::ANY is accepted while all parameterized concrete types remain strictly
// validated.
void ValidateWireTypeInternal(const LogicalType &type, idx_t depth, idx_t array_elements, bool allow_abstract) {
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
		break;
	case LogicalTypeId::ENUM:
		if (info_type != LogicalTypeInfoType::ENUM_TYPE_INFO) {
			throw SerializationException("ENUM wire type is missing enum type info");
		}
		break;
	case LogicalTypeId::DECIMAL:
		if (info_type != LogicalTypeInfoType::DECIMAL_TYPE_INFO ||
		    !Decimal::IsValidWidthScale(DecimalType::GetWidth(type), DecimalType::GetScale(type))) {
			throw SerializationException("DECIMAL wire type has invalid width or scale");
		}
		break;
	case LogicalTypeId::LIST:
		if (info_type != LogicalTypeInfoType::LIST_TYPE_INFO) {
			throw SerializationException("LIST wire type is missing child type info");
		}
		ValidateWireTypeInternal(ListType::GetChildType(type), depth + 1, array_elements, allow_abstract);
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
		ValidateWireTypeInternal(child_types[0].second, depth + 1, array_elements, allow_abstract);
		ValidateWireTypeInternal(child_types[1].second, depth + 1, array_elements, allow_abstract);
		break;
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		if (info_type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("STRUCT wire type is missing child type info");
		}
		for (const auto &child : StructType::GetChildTypes(type)) {
			ValidateWireTypeInternal(child.second, depth + 1, array_elements, allow_abstract);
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
		for (idx_t i = 1; i < child_types.size(); i++) {
			ValidateWireTypeInternal(child_types[i].second, depth + 1, array_elements, allow_abstract);
		}
		break;
	}
	case LogicalTypeId::VARIANT:
		if (info_type != LogicalTypeInfoType::STRUCT_TYPE_INFO ||
		    StructType::GetChildTypes(type) != StructType::GetChildTypes(LogicalType::VARIANT())) {
			throw SerializationException("VARIANT wire type has invalid layout");
		}
		break;
	case LogicalTypeId::ARRAY: {
		if (info_type != LogicalTypeInfoType::ARRAY_TYPE_INFO) {
			throw SerializationException("ARRAY wire type is missing array type info");
		}
		const auto size = ArrayType::GetSize(type);
		if (size == 0 || size > ArrayType::MAX_ARRAY_SIZE || size > ArrayType::MAX_ARRAY_SIZE / array_elements) {
			throw SerializationException("ARRAY wire type has invalid size");
		}
		ValidateWireTypeInternal(ArrayType::GetChildType(type), depth + 1, array_elements * size, allow_abstract);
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
	struct ScopedGuard {
		Deserializer &deserializer;
		~ScopedGuard() {
			deserializer.Unset<LogicalType>();
			deserializer.SetPolicy(DeserializationPolicy());
		}
	};
	deserializer.Set<const LogicalType &>(type);
	deserializer.SetPolicy(DenyAllLogicalTypes());
	ScopedGuard guard {deserializer};
	auto value = Value::Deserialize(deserializer);
	if (value.type().id() == LogicalTypeId::SQLNULL && !value.IsNull()) {
		throw SerializationException("non-null SQLNULL wire value");
	}
	return value;
}

Value ReadCheckedExtensionValue(Deserializer &deserializer, optional_ptr<const LogicalType> inherited) {
	auto parsed = deserializer.ReadPropertyWithExplicitDefault<CheckedExchangeWireType>(
	    100, "type", CheckedExchangeWireType {LogicalType::INVALID});
	LogicalType type = std::move(parsed.type);
	if (type.id() == LogicalTypeId::INVALID) {
		if (!inherited) {
			throw SerializationException("extension wire value is missing type");
		}
		type = *inherited;
	} else if (inherited && inherited->id() != LogicalTypeId::ANY && type != *inherited) {
		throw SerializationException("extension wire value type mismatch");
	}
	ValidateWireType(type);
	if (type.id() == LogicalTypeId::UNION) {
		throw SerializationException("UNION value is not supported in extension type info");
	}
	if (!type.IsNested() && type.id() != LogicalTypeId::TYPE) {
		return ReadValidatedScalarPayload(deserializer, type);
	}
	if (deserializer.ReadProperty<bool>(101, "is_null")) {
		return Value(type);
	}
	if (type.id() == LogicalTypeId::TYPE) {
		// ExtensionTypeInfo function signatures (e.g. AGGREGATE_STATE for count(ANY)) legitimately store abstract
		// signature types such as ANY inside Value::TYPE, while all parameterized concrete types must remain valid.
		auto inner = deserializer.ReadProperty<CheckedExchangeWireType>(102, "value").type;
		ValidateWireTypeInternal(inner, /*depth=*/0, /*array_elements=*/1, /*allow_abstract=*/true);
		return Value::TYPE(std::move(inner));
	}
	switch (type.InternalType()) {
	case PhysicalType::LIST: {
		const auto &child_type = ListType::GetChildType(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t) {
				list.ReadObject(
				    [&](Deserializer &elem) { children.push_back(ReadCheckedExtensionValue(elem, &child_type)); });
			});
		});
		if (type.id() == LogicalTypeId::MAP) {
			return Value::MAP(child_type, std::move(children));
		}
		return Value::LIST(child_type, std::move(children));
	}
	case PhysicalType::STRUCT: {
		const auto &child_types = StructType::GetChildTypes(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t i) {
				if (i >= child_types.size()) {
					throw SerializationException("too many children in extension STRUCT value");
				}
				list.ReadObject([&](Deserializer &elem) {
					children.push_back(ReadCheckedExtensionValue(elem, &child_types[i].second));
				});
			});
		});
		if (children.size() != child_types.size()) {
			throw SerializationException("extension STRUCT value child count mismatch");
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
					throw SerializationException("too many children in extension ARRAY value");
				}
				list.ReadObject(
				    [&](Deserializer &elem) { children.push_back(ReadCheckedExtensionValue(elem, &child_type)); });
			});
		});
		if (children.size() != expected_size) {
			throw SerializationException("extension ARRAY value child count mismatch");
		}
		return Value::ARRAY(child_type, std::move(children));
	}
	default:
		throw SerializationException("unsupported nested type in extension type info");
	}
}

struct CheckedExtensionValue {
	Value value;

	static CheckedExtensionValue Deserialize(Deserializer &deserializer) {
		return {ReadCheckedExtensionValue(deserializer, nullptr)};
	}
};

struct CheckedTypeModifier {
	LogicalTypeModifier modifier;

	static CheckedTypeModifier Deserialize(Deserializer &deserializer) {
		auto val = deserializer.ReadProperty<CheckedExtensionValue>(100, "value").value;
		LogicalTypeModifier result(std::move(val));
		deserializer.ReadPropertyWithDefault<string>(101, "label", result.label);
		if (!Value::StringIsValid(result.label)) {
			throw SerializationException("wire type modifier label is not valid UTF-8");
		}
		return {std::move(result)};
	}
};

struct CheckedExtensionInfo {
	unique_ptr<ExtensionTypeInfo> info;

	static unique_ptr<CheckedExtensionInfo> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<ExtensionTypeInfo>();
		auto raw_mods = deserializer.ReadPropertyWithDefault<vector<CheckedTypeModifier>>(100, "modifiers");
		result->modifiers.reserve(raw_mods.size());
		for (auto &mod : raw_mods) {
			result->modifiers.push_back(std::move(mod.modifier));
		}
		auto raw_props = deserializer.ReadPropertyWithExplicitDefault<unordered_map<string, CheckedExtensionValue>>(
		    101, "properties", unordered_map<string, CheckedExtensionValue>());
		for (auto &entry : raw_props) {
			if (!Value::StringIsValid(entry.first)) {
				throw SerializationException("wire extension type property key is not valid UTF-8");
			}
			result->properties.emplace(entry.first, std::move(entry.second.value));
		}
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
			auto ext = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedExtensionInfo>>(103, "extension_info");
			if (ext) {
				extension_info = std::move(ext->info);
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
			auto raw_children =
			    deserializer.ReadPropertyWithDefault<vector<std::pair<Identifier, ChildType>>>(200, "child_types");
			child_list_t<LogicalType> children;
			children.reserve(raw_children.size());
			for (auto &entry : raw_children) {
				if (!Value::StringIsValid(entry.first.GetIdentifierName())) {
					throw SerializationException("wire STRUCT field name is not valid UTF-8");
				}
				children.emplace_back(std::move(entry.first), std::move(entry.second.type));
			}
			result = make_uniq<StructTypeInfo>(std::move(children));
			break;
		}
		case LogicalTypeInfoType::ENUM_TYPE_INFO: {
			const auto values_count = deserializer.ReadProperty<idx_t>(200, "values_count");
			if (values_count > NumericLimits<uint32_t>::Maximum()) {
				throw SerializationException("ENUM size exceeds maximum supported size");
			}
			// Each serialized enum string occupies at least 1 byte (varint length) in the binary stream.
			deserializer.CheckRemainingBytes(values_count);
			Vector values(LogicalType::VARCHAR, values_count);
			auto *entries = FlatVector::GetDataMutable<string_t>(values);
			idx_t read_count = 0;
			deserializer.ReadList(201, "values", [&](Deserializer::List &list, idx_t i) {
				if (i >= values_count) {
					throw SerializationException("ENUM value count exceeds declared size");
				}
				auto str = list.ReadElement<string>();
				if (!Value::StringIsValid(str)) {
					throw SerializationException("ENUM value is not valid UTF-8");
				}
				entries[i] = StringVector::AddString(values, str);
				read_count++;
			});
			if (read_count != values_count) {
				throw SerializationException("ENUM value count mismatch");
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
	LogicalType result(id, std::move(type_info));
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

vector<LogicalType> ReadCheckedWireTypes(Deserializer &deserializer, field_id_t field_id, const char *name) {
	vector<LogicalType> result;
	deserializer.ReadList(field_id, name, [&](Deserializer::List &list, idx_t) {
		result.push_back(list.ReadElement<CheckedExchangeWireType>().type);
	});
	return result;
}

vector<Value> ReadCheckedWireScalarValues(Deserializer &deserializer, field_id_t field_id, const char *name) {
	vector<Value> result;
	deserializer.ReadList(field_id, name, [&](Deserializer::List &list, idx_t) {
		result.push_back(list.ReadElement<CheckedWireScalarValue>().value);
	});
	return result;
}

void ValidateWireType(const LogicalType &type, idx_t depth) {
	ValidateWireTypeInternal(type, depth, 1, /*allow_abstract=*/false);
}

void ValidateWireTypes(const vector<LogicalType> &types) {
	for (const auto &type : types) {
		ValidateWireType(type, 0);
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
	deserializer.ReadProperty(102, "hash_columns", result.hash_columns);
	deserializer.ReadProperty(103, "ordered", result.ordered);
	deserializer.ReadProperty(104, "spooled", result.spooled);
	result.types = ReadCheckedWireTypes(deserializer, 105, "types");
	deserializer.ReadProperty(106, "producers", result.producers);
	deserializer.ReadProperty(107, "consumers", result.consumers);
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
	deserializer.ReadProperty(109, "range_keys", result.range_keys);
	deserializer.ReadProperty(110, "preserve_peers", result.preserve_peers);
	deserializer.ReadProperty(111, "fixed_order", result.fixed_order);
	deserializer.ReadProperty(112, "reader_counts", result.reader_counts);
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
