#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/execution/window_exchange.hpp"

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
	REPARTITION = 2,
	// Stored locally on each producer for independent multi-consumer scans.
	MATERIALIZED = 3,
	// Sampled by sort keys and routed to ordered Worker ranges.
	RANGE = 4
};

const char *ExchangeKindName(ExchangeKind kind);

// Maximum recursion depth for nested wire LogicalTypes (LIST/MAP/STRUCT/TUPLE/UNION/VARIANT/ARRAY).
constexpr idx_t MAX_WIRE_TYPE_DEPTH = 64;

// Maximum nesting depth for wire VARIANT value graphs (matches DuckDB's JSONDeserializer::MAX_NESTING_DEPTH while
// staying safely below thread-stack exhaustion in DuckDB's recursive VariantVisitor).
constexpr idx_t MAX_WIRE_VARIANT_DEPTH = 256;

// Validates that a wire LogicalType is a supported runtime SQL type, structurally complete, and depth/array-size
// bounded.
void ValidateWireType(const LogicalType &type, idx_t depth = 0);
void ValidateWireTypes(const vector<LogicalType> &types);
// Validates a decoded VARIANT Value's internal keys/children/values/data tables, offsets, and cycle/depth bounds.
void ValidateWireVariantValue(const Value &value);

// Stream-bounded LogicalType deserializer matching LogicalType::Deserialize wire-for-wire while rejecting legacy
// modifiers/extension_info, checking ENUM values_count against remaining bytes, and validating DECIMAL width/scale.
struct CheckedWireType {
	LogicalType type;

	static CheckedWireType Deserialize(Deserializer &deserializer);
};

// Strictly scalar wire Value deserializer that validates tag 100 via CheckedWireType and blocks duplicate type tags
// before delegating scalar payload decoding to Value::Deserialize.
struct CheckedWireScalarValue {
	Value value;

	static CheckedWireScalarValue Deserialize(Deserializer &deserializer);
};

vector<LogicalType> ReadCheckedWireTypes(Deserializer &deserializer, uint16_t field_id, const char *name);
vector<Value> ReadCheckedWireScalarValues(Deserializer &deserializer, uint16_t field_id, const char *name);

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

// Role of a REPARTITION exchange in a stage-boundary adaptive join pair (dynamic shuffle-to-broadcast / skew join).
enum class AdaptiveRole : uint8_t { NONE = 0, BUILD = 1, PROBE = 2 };

// How rows go from one set of the participants of a query to another. The participants are numbered: first the Workers,
// then the Coordinator.
struct Exchange {
	uint32_t id = 0;
	ExchangeKind kind = ExchangeKind::GATHER;
	// The keys of a REPARTITION, as columns of the stage that produces the rows. It can have columns behind `types`
	// that are only there for this, and are not sent.
	vector<idx_t> hash_columns;
	NullKeys null_keys = NullKeys::TOGETHER;
	// The sort keys of a RANGE exchange
	vector<RangeOrderKey> range_keys;
	// If RANGE: equal sort keys never split across two consumers (required for ordered windows).
	bool preserve_peers = false;
	// The only consumer gets the rows in the order of the producers, and those of each producer in their order.
	bool ordered = false;
	// Rows are globally sorted (ORDER BY or ordered window); preserves order even when preserve_insertion_order is off.
	bool fixed_order = false;
	// Goes through files on shared storage.
	bool spooled = false;
	// For MATERIALIZED: broadcasts producers' rows once so every consumer Worker materializes a full replicated copy
	// locally for zero-network multi-consumer reads.
	bool replicated = false;
	// For REPARTITION over a 2-stage partial grouped aggregate: adaptively bypass the local hash table when distinct
	// group cardinality stays high.
	bool adaptive_partial_agg = false;
	// For REPARTITION pairs feeding a replicable hash join: coordinate dynamic broadcast switch or hybrid skew routing.
	AdaptiveRole adaptive_role = AdaptiveRole::NONE;
	uint32_t adaptive_pair_id = 0;
	// For MATERIALIZED: number of independent local ExchangeSource readers expected per consumer (parallel to
	// consumers).
	vector<idx_t> reader_counts;
	// Optional stage-level Class B window prefix patch (for MATERIALIZED window stages).
	WindowPatchSpec window_patch;
	// Optional stage-level Class C window boundary halo (for MATERIALIZED window halo stages).
	WindowHaloSpec window_halo;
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
