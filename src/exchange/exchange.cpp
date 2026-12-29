#include "duckskein/exchange/exchange.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/parallel/pipeline.hpp"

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
void ValidateWireTypeInternal(const LogicalType &type, idx_t depth, idx_t array_elements) {
	if (depth > MAX_WIRE_TYPE_DEPTH) {
		throw SerializationException("wire type nesting depth exceeds limit");
	}
	const auto internal = type.InternalType();
	if (internal == PhysicalType::INVALID || internal == PhysicalType::UNKNOWN || internal == PhysicalType::BIT) {
		throw SerializationException("invalid physical type in wire message");
	}
	const auto info_type = type.GetTypeInfo().type;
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
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::ENUM:
		break;
	case LogicalTypeId::LIST:
		if (info_type != LogicalTypeInfoType::LIST_TYPE_INFO) {
			throw SerializationException("LIST wire type is missing child type info");
		}
		ValidateWireTypeInternal(ListType::GetChildType(type), depth + 1, array_elements);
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
		ValidateWireTypeInternal(child_types[0].second, depth + 1, array_elements);
		ValidateWireTypeInternal(child_types[1].second, depth + 1, array_elements);
		break;
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		if (info_type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("STRUCT wire type is missing child type info");
		}
		for (const auto &child : StructType::GetChildTypes(type)) {
			ValidateWireTypeInternal(child.second, depth + 1, array_elements);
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
			ValidateWireTypeInternal(child_types[i].second, depth + 1, array_elements);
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
		ValidateWireTypeInternal(ArrayType::GetChildType(type), depth + 1, array_elements * size);
		break;
	}
	default:
		throw SerializationException("unsupported logical type in wire message");
	}
}

} // namespace

void ValidateWireType(const LogicalType &type, idx_t depth) {
	ValidateWireTypeInternal(type, depth, 1);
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
	deserializer.ReadProperty(105, "types", result.types);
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
