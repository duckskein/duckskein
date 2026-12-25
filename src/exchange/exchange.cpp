#include "duckskein/exchange/exchange.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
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

idx_t Exchange::GetBatchIndex(idx_t producer, idx_t producer_count, idx_t batch) {
	// A pipeline has this many numbers.
	return producer * (PipelineBuildState::BATCH_INCREMENT / (producer_count + 1)) + batch;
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
	if (!result.hash_columns.empty() && result.kind != ExchangeKind::REPARTITION) {
		throw SerializationException("hash columns require a REPARTITION exchange");
	}
	for (const auto &type : result.types) {
		if (type.InternalType() == PhysicalType::INVALID) {
			throw SerializationException("invalid physical type in exchange");
		}
	}
	if (result.window_patch.enabled && result.window_halo.enabled) {
		throw SerializationException("an exchange cannot enable both window patch and window halo");
	}
	if ((result.window_patch.enabled || result.window_halo.enabled) && result.kind != ExchangeKind::MATERIALIZED) {
		throw SerializationException("window patch or halo requires a MATERIALIZED exchange");
	}
	result.window_patch.Validate(result.types);
	result.window_halo.Validate(result.types);
	return result;
}

} // namespace duckskein
} // namespace duckdb
