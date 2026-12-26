#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class Deserializer;
class Serializer;

namespace duckskein {

enum class ExchangeKind : uint8_t {
	// All rows go to the only consumer.
	GATHER = 0,
	// Every consumer gets all rows.
	BROADCAST = 1,
	// Rows with equal keys go to the same consumer. Without keys, any consumer gets a row.
	REPARTITION = 2
};

// Where a REPARTITION sends the rows that have NULL as a key. If all went to the consumer that their hash selects, it
// could have most of the work.
enum class NullKeys : uint8_t {
	// To the same consumer, like rows with any other equal keys
	TOGETHER = 0,
	// To any consumer
	ANYWHERE = 1,
	// Nobody needs them.
	NOWHERE = 2
};

// How rows go from one set of the participants of a query to another. The participants are numbered: first the Workers,
// then the Coordinator.
struct Exchange {
	uint32_t id = 0;
	ExchangeKind kind = ExchangeKind::GATHER;
	// The keys of a REPARTITION, as columns of the stage that produces the rows. It can have columns behind `types`
	// that are only there for this, and are not sent.
	vector<idx_t> hash_columns;
	NullKeys null_keys = NullKeys::TOGETHER;
	// The only consumer gets the rows in the order of the producers, and those of each producer in their order.
	bool ordered = false;
	// Goes through files on shared storage.
	bool spooled = false;
	vector<LogicalType> types;
	vector<idx_t> producers;
	vector<idx_t> consumers;

	// DuckDB sorts rows by such numbers where it needs their order. The batches of a producer come before those of the
	// next one.
	static idx_t GetBatchIndex(idx_t producer, idx_t producer_count, idx_t batch);

	void Serialize(Serializer &serializer) const;
	static Exchange Deserialize(Deserializer &deserializer);
};

} // namespace duckskein
} // namespace duckdb
