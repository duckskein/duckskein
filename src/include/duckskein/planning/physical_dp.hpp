#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/zonemap_stats.hpp"

namespace duckdb {
class ClientContext;
class PhysicalOperator;

namespace duckskein {

// Canonical physical distribution property tracked by the bottom-up multi-candidate DP physical optimizer.
enum class PhysicalDistKind : uint8_t {
	// Must execute on the Coordinator (non-Worker operator or local table).
	SINGLE_COORD = 0,
	// Single-Worker partition (e.g. unsplittable scan or ungrouped aggregate).
	SINGLE_WORKER = 1,
	// Every Worker holds the complete dataset.
	REPLICATED = 2,
	// Partitioned across all Workers; `hash_columns` is empty when partitioning keys are unknown (PARTITIONED_ANY).
	PARTITIONED = 3
};

struct DistributionProperty {
	PhysicalDistKind kind = PhysicalDistKind::SINGLE_WORKER;
	vector<idx_t> hash_columns;

	bool operator==(const DistributionProperty &other) const {
		return kind == other.kind && hash_columns == other.hash_columns;
	}
	bool operator!=(const DistributionProperty &other) const {
		return !(*this == other);
	}

	bool IsPartitioned() const {
		return kind == PhysicalDistKind::PARTITIONED;
	}
	bool IsReplicated() const {
		return kind == PhysicalDistKind::REPLICATED;
	}
	bool IsSingle() const {
		return kind == PhysicalDistKind::SINGLE_COORD || kind == PhysicalDistKind::SINGLE_WORKER;
	}
	// Returns true when rows agreeing on all columns in `required` are guaranteed to reside on the same Worker.
	bool SatisfiesSubset(const vector<idx_t> &required) const;
};

// Global physical placement decision chosen for a PhysicalCTE by the DP optimizer.
struct CTEDecision {
	// True when broadcasting once into a replicated MATERIALIZED exchange beats local partitioning + repeated consumer
	// broadcasts.
	bool replicate = false;
	// Preferred hash partitioning columns for the CTE body (non-empty when consumer joins/aggregates/windows benefit
	// from co-located partitioning).
	vector<idx_t> target_hash_columns;
	// True when the CTE body should be explicitly repartitioned to `target_hash_columns` before materializing even if
	// the body itself did not naturally produce that partitioning.
	bool enforce_repartition = false;
	// True when at least one CTE_SCAN consumer path depends on the CTE body's insertion order.
	bool consumers_need_order = false;
};

// Per-operator placement hints emitted by top-down extraction of the globally optimal DP plan.
struct OperatorDPDecision {
	// Target hash partitioning preferred by ancestors for this operator's output.
	vector<idx_t> preferred_hash_columns;
	// For UNION: common hash partitioning to align all branches on (empty if unpartitioned).
	vector<idx_t> union_target_hash;
};

// Output of PhysicalDPPlanner::Analyze(), consumed read-only by Fragmenter during stage materialization.
struct PhysicalDPPlan {
	unordered_map<const PhysicalOperator *, CTEDecision> cte_decisions;
	unordered_map<const PhysicalOperator *, OperatorDPDecision> op_decisions;
	// Deterministic structural signatures for small broadcast-eligible scan subtrees occurring >= 2 times.
	unordered_map<const PhysicalOperator *, string> shared_broadcast_keys;
	unordered_map<string, idx_t> shared_broadcast_counts;
	// Bottom-up Parquet-aware per-column byte widths and verified low-cardinality flags per original physical op.
	unordered_map<const PhysicalOperator *, vector<double>> op_column_bytes;
	unordered_map<const PhysicalOperator *, vector<bool>> op_low_card_cols;

	const CTEDecision *FindCTEDecision(const PhysicalOperator &op) const;
	const OperatorDPDecision *FindOpDecision(const PhysicalOperator &op) const;
	const string *FindSharedBroadcastKey(const PhysicalOperator &op) const;
	double EstimateRowBytes(const PhysicalOperator &op) const;
	double EstimateOpBytes(const PhysicalOperator &op) const;
	bool AreAllLowCardinality(const PhysicalOperator &op, const vector<idx_t> &cols) const;
};

// Read-only property-driven multi-candidate DP physical optimizer. Runs over DuckDB's physical plan before Fragmenter
// mutates operators or emits stages, solving global CTE distribution, narrow-key aggregate/rollup alignment, union hash
// preservation, multi-candidate join distribution choice, and common sub-exchange broadcast sharing.
class PhysicalDPPlanner {
public:
	static PhysicalDPPlan Analyze(ClientContext &context, PhysicalOperator &root,
	                              const DistributedCostModel &cost_model, ParquetWidthCache *width_cache = nullptr);
};

} // namespace duckskein
} // namespace duckdb
