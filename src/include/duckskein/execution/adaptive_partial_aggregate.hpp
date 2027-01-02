#pragma once

#include "duckdb/common/types/row/tuple_data_layout.hpp"
#include "duckdb/execution/operator/aggregate/grouped_aggregate_data.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/physical_operator.hpp"

namespace duckdb {
namespace duckskein {

// Streaming replacement for a 2-stage partial grouped PhysicalHashAggregate on Workers.
// Samples the first SAMPLE_ROWS rows per thread in a thread-local GroupedAggregateHashTable; when distinct group
// cardinality remains above MAX_DISTINCT_PERCENT (less than 20% reduction), flushes accumulated partial states once,
// frees the hash table, and streams subsequent chunks as single-row exported states with zero hashing overhead.
class AdaptivePartialAggregate : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;
	// Per-thread sampling window before evaluating distinct reduction ratio.
	static constexpr idx_t SAMPLE_ROWS = 16384;
	// Recheck cadence when the first window passed reduction checks.
	static constexpr idx_t RECHECK_INTERVAL = 65536;
	// Bypass partial hash table when distinct groups exceed 80% of input rows (< 20% network reduction).
	static constexpr idx_t MAX_DISTINCT_PERCENT = 80;
	// Hard per-thread memory cap for the partial hash table (clamped to memory_limit / 32) so partial pre-aggregation
	// never triggers OOM when wide aggregate states (e.g. long strings) exceed Worker RAM.
	static constexpr idx_t MAX_LOCAL_HT_BYTES = 4ULL * 1024ULL * 1024ULL;
	static constexpr idx_t MIN_LOCAL_HT_BYTES = 256ULL * 1024ULL;
	// Cap total groups merged across worker threads before sending to avoid single-threaded merge bottlenecks.
	static constexpr idx_t MAX_PENDING_MERGE_GROUPS = 65536;

	AdaptivePartialAggregate(PhysicalPlan &physical_plan, ClientContext &context, const PhysicalHashAggregate &source);

	// Returns true iff `op` is a single-grouping-set, non-DISTINCT grouped PhysicalHashAggregate eligible for
	// streaming adaptive partial aggregation.
	static bool CanWrap(const PhysicalOperator &op);

	string GetName() const override {
		return "DUCKSKEIN_ADAPTIVE_PARTIAL_AGG";
	}
	bool ParallelOperator() const override {
		return true;
	}
	bool RequiresFinalExecute() const override {
		return true;
	}
	OrderPreservationType OperatorOrder() const override {
		return OrderPreservationType::NO_ORDER;
	}

	unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	OperatorFinalizeResultType FinalExecute(ExecutionContext &context, DataChunk &chunk, GlobalOperatorState &gstate,
	                                        OperatorState &state) const override;

private:
	void BuildInputChunks(DataChunk &input, DataChunk &group_chunk, DataChunk &payload_chunk) const;
	void EmitPassthrough(ExecutionContext &context, DataChunk &input, DataChunk &output, OperatorState &state) const;

	vector<idx_t> group_indices;
	vector<LogicalType> group_types;
	vector<idx_t> payload_arg_indices;
	vector<idx_t> filter_input_indices;
	vector<LogicalType> payload_types;
	vector<unique_ptr<Expression>> aggregates;
	vector<BoundAggregateExpression *> aggregate_bindings;
	vector<AggregateObject> aggregate_objects;
	TupleDataLayout state_layout;
	TupleDataValidityType group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
};

} // namespace duckskein
} // namespace duckdb
