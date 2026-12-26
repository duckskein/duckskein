#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

#include <atomic>

namespace duckdb {
class PhysicalOperator;
class PhysicalPlan;
class PhysicalTableScan;
struct SelectionVector;

namespace duckskein {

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

	// Makes a scan drop rows. `filter_column` is a position in the column ids of the scan.
	static void PushInto(const shared_ptr<const JoinKeyFilter> &filter, PhysicalTableScan &scan, idx_t filter_column);
	// Puts an operator above `op` that drops rows by one of their columns.
	static PhysicalOperator &PutAbove(const shared_ptr<const JoinKeyFilter> &filter, PhysicalPlan &plan,
	                                  PhysicalOperator &op, idx_t column);

	void Serialize(Serializer &serializer) const;
	// The deserializer has to know the database, which accounts for the memory.
	static unique_ptr<JoinKeyFilter> Deserialize(Deserializer &deserializer);

private:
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

} // namespace duckskein
} // namespace duckdb
