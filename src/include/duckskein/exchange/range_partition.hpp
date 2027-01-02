#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckskein/exchange/row_batch.hpp"

#include <functional>

namespace duckdb {
class Deserializer;
class Serializer;

namespace duckskein {

class ExchangeOutput;

struct RangeOrderKey {
	idx_t column = 0;
	OrderType order_type = OrderType::ASCENDING;
	OrderByNullType null_order = OrderByNullType::NULLS_LAST;

	void Serialize(Serializer &serializer) const;
	static RangeOrderKey Deserialize(Deserializer &deserializer);
};

struct WeightedRangeSample {
	string key;
	double weight = 0.0;
};

// Unsigned lexicographical byte comparison matching DuckDB's CreateSortKey encoding.
bool UnsignedByteLess(const char *lhs_data, idx_t lhs_size, const char *rhs_data, idx_t rhs_size);
bool UnsignedByteLess(string_t lhs, string_t rhs);
bool UnsignedByteLess(const string &lhs, const string &rhs);

// Validates that `splitters` are sorted (strictly increasing when `preserve_peers` is true).
bool AreValidRangeSplitters(const vector<string> &splitters, idx_t consumer_count, bool preserve_peers);

// Deterministically samples byte-comparable sort keys from `collection`, respecting a per-producer byte budget.
vector<string> SampleRangeKeys(const ColumnDataCollection &collection, const vector<RangeOrderKey> &keys,
                               idx_t consumer_count, uint64_t seed, Allocator &allocator);

// Computes weighted quantile splitters for `consumer_count` range partitions.
// When `preserve_peers` is true, splitters are strictly deduplicated so equal keys never split across Workers.
vector<string> ComputeRangeSplitters(vector<WeightedRangeSample> &samples, idx_t consumer_count, bool preserve_peers);

// Selects the target consumer in [0, consumer_count) for a byte-comparable sort key.
idx_t SelectRangeConsumer(string_t key, const vector<string> &splitters, idx_t consumer_count, bool preserve_peers,
                          idx_t &tie_breaker);

// Non-blocking range partition router usable from TaskScheduler tasks without blocking worker threads.
class RangeRouter {
public:
	RangeRouter(const ColumnDataCollection &collection, vector<RangeOrderKey> keys, vector<string> splitters,
	            bool preserve_peers, ExchangeOutput &output, Allocator &allocator);

	// Advances routing until all rows are flushed and output.Finish() is called (returns true), or returns false when
	// output lacks credit (registering `interrupt_state` for asynchronous wakeup). Throws InterruptException if
	// `is_cancelled()` returns true.
	bool Step(const InterruptState &interrupt_state, const std::function<bool()> &is_cancelled = {});

private:
	const ColumnDataCollection &collection;
	const vector<RangeOrderKey> keys;
	const vector<string> splitters;
	const bool preserve_peers;
	ExchangeOutput &output;
	const idx_t consumer_count;
	vector<OrderModifiers> modifiers;
	vector<RowBatch> batches;
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	DataChunk scan_chunk;
	DataChunk key_chunk;
	ColumnDataScanState scan_state;
	VectorCache sort_keys_cache;
	Vector sort_keys;
	idx_t tie_breaker = 0;
	idx_t pending_row_offset = 0;
	bool has_pending_chunk = false;
	bool scan_done = false;
	idx_t flush_consumer = 0;
	bool finished = false;
};

// Routes all rows of `collection` through `output` according to `splitters`, honoring credit control and cancellation.
void RouteRangeCollection(const ColumnDataCollection &collection, const vector<RangeOrderKey> &keys,
                          const vector<string> &splitters, bool preserve_peers, ExchangeOutput &output,
                          Allocator &allocator, const std::function<bool()> &is_cancelled = {});

} // namespace duckskein
} // namespace duckdb
