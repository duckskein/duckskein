#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/filter_propagate_result.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

#include <atomic>
#include <mutex>

namespace duckdb {
class BaseStatistics;
class PhysicalOperator;
class PhysicalPlan;
class PhysicalTableScan;
struct SelectionVector;

namespace duckskein {

class LateJoinKeyFilter;

// The keys on the build side of a join, in a form that drops most rows without a match before they are sent to the
// join: the smallest and the largest key, and a Bloom filter. A NULL never matches.
class JoinKeyFilter {
public:
	// `estimated_keys` only decides about the first size. Shrink() chooses the final one.
	JoinKeyFilter(Allocator &allocator, LogicalType key_type, idx_t estimated_keys);

	// Can be called by several threads at once.
	void AddToBloomFilter(const Vector &keys, Vector &hashes, idx_t count);
	void AddBounds(const Value &smallest, const Value &largest);
	// Makes the Bloom filter as small as its keys allow, or drops it if they are too many for any useful one. Leaves
	// space for the keys of `contributors` filters like this one that are to be merged.
	void Shrink(idx_t contributors);
	// Adds the keys of another filter of the same type. Their sizes can differ.
	void Merge(const JoinKeyFilter &other);

	const LogicalType &KeyType() const {
		return key_type;
	}
	bool HasBloomFilter() const {
		return word_count > 0;
	}
	idx_t BloomFilterBytes() const {
		return word_count * sizeof(uint64_t);
	}
	// The likely number of different keys in the Bloom filter
	idx_t EstimateKeyCount() const;
	bool IsEmpty() const {
		return min.IsNull();
	}
	// For EXPLAIN ANALYZE. Does not show any key.
	string Describe() const;
	// Selects the keys that may be in the filter, which must have a Bloom filter. The answer for NULL means nothing.
	idx_t Select(const Vector &keys, Vector &hashes, idx_t count, SelectionVector &result) const;
	// Returns false if `val` is provably absent from this filter's [min, max] bounds or Bloom filter (used for
	// dynamic partition pruning of Hive-partitioned files). Returns true conservatively on incompatible types.
	bool MayMatchValue(const Value &val) const;

	// Returns the type of `filter_column` in `scan.column_ids`, or throws SerializationException if not filterable.
	static const LogicalType &FilterColumnType(const PhysicalTableScan &scan, idx_t filter_column);
	// Makes a scan drop rows. `filter_column` is a position in the column ids of the scan.
	static void PushInto(const shared_ptr<const JoinKeyFilter> &filter, PhysicalTableScan &scan, idx_t filter_column);
	// Puts an operator above `op` that drops rows by one of their columns.
	static PhysicalOperator &PutAbove(const shared_ptr<const JoinKeyFilter> &filter, PhysicalPlan &plan,
	                                  PhysicalOperator &op, idx_t column);
	// Makes a scan drop rows once `slot` is activated. `filter_column` is a position in the column ids of the scan.
	static void PushLateInto(const shared_ptr<LateJoinKeyFilter> &slot, PhysicalTableScan &scan, idx_t filter_column);
	// Puts an operator above `op` that drops rows by one of their columns once `slot` is activated.
	static PhysicalOperator &PutLateAbove(const shared_ptr<LateJoinKeyFilter> &slot, PhysicalPlan &plan,
	                                      PhysicalOperator &op, idx_t column);

	void Serialize(Serializer &serializer) const;
	// The deserializer has to know the database, which accounts for the memory.
	static unique_ptr<JoinKeyFilter> Deserialize(Deserializer &deserializer);

private:
	friend class LateJoinKeyFilter;

	explicit JoinKeyFilter(LogicalType key_type);
	void AllocateWords(Allocator &allocator, idx_t count);
	// Returns the conditions that a column has to meet.
	static vector<unique_ptr<Expression>> CreateConditions(const shared_ptr<const JoinKeyFilter> &filter,
	                                                       const LogicalType &type, idx_t column);

	LogicalType key_type;
	// NULL as long as there is no key
	Value min;
	Value max;
	// The Bloom filter. The number of words is a power of two, or 0 if any key between the bounds may be there.
	AllocatedData memory;
	optional_ptr<std::atomic<uint64_t>> words;
	idx_t word_count = 0;
};

// A runtime filter slot attached to a scan or filter operator before the join keys arrive. Passes all rows until
// Activate() publishes the keys, after which it prunes statistics and filters remaining chunks.
class LateJoinKeyFilter {
public:
	explicit LateJoinKeyFilter(LogicalType column_type);

	// Publishes the arrived join keys. Thread-safe; subsequent calls are ignored.
	void Activate(shared_ptr<const JoinKeyFilter> keys);

	bool IsActive() const {
		return active.load(std::memory_order_acquire);
	}
	const LogicalType &ColumnType() const {
		return column_type;
	}
	// Valid only after IsActive() returns true.
	const Expression &Condition() const {
		return *condition;
	}

	// Evaluates statistics against the activated condition, or returns NO_PRUNING_POSSIBLE before activation.
	FilterPropagateResult CheckStatistics(optional_ptr<const BaseStatistics> stats) const;

	// Builds a filter expression referencing `column` that shares `slot`.
	static unique_ptr<Expression> CreateExpression(const shared_ptr<LateJoinKeyFilter> &slot, idx_t column);

private:
	const LogicalType column_type;
	std::atomic<bool> active {false};
	std::mutex activate_lock;
	// Written once under activate_lock before active is stored with release ordering.
	shared_ptr<const JoinKeyFilter> filter;
	unique_ptr<Expression> condition;
};

} // namespace duckskein
} // namespace duckdb
