#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/function/create_sort_key.hpp"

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

// Routes all rows of `collection` through `output` according to `splitters`, honoring credit control and cancellation.
void RouteRangeCollection(const ColumnDataCollection &collection, const vector<RangeOrderKey> &keys,
                          const vector<string> &splitters, bool preserve_peers, ExchangeOutput &output,
                          Allocator &allocator, const std::function<bool()> &is_cancelled = {});

} // namespace duckskein
} // namespace duckdb
