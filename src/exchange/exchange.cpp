#include "duckskein/exchange/exchange.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/parallel/pipeline.hpp"

namespace duckdb {
namespace duckskein {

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
}

Exchange Exchange::Deserialize(Deserializer &deserializer) {
	Exchange result;
	deserializer.ReadProperty(100, "id", result.id);
	const auto kind = deserializer.ReadProperty<uint8_t>(101, "kind");
	if (kind > static_cast<uint8_t>(ExchangeKind::REPARTITION)) {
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
	return result;
}

} // namespace duckskein
} // namespace duckdb
