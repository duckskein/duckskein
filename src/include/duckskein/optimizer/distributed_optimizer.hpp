#pragma once

#include "duckskein/config.hpp"
#include "duckskein/error.hpp"

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/physical_selection_constraint.hpp"
#include "duckdb/optimizer/join_order_replacement.hpp"
#include "duckdb/optimizer/optimizer_pass_disposition.hpp"

namespace duckdb {
struct DBConfig;
class LogicalOperator;

namespace duckskein {

// High-level statement placement chosen by the distributed optimizer (design doc 12 section 8.3).
enum class PlacementDecision : uint8_t { LOCAL = 0, REMOTE = 1, HYBRID = 2, REJECTED = 3 };

// Aggregate execution strategy compared by the optimizer cost model (design doc 03 section 6.2).
enum class AggregateStrategy : uint8_t { VALUE_PARTIAL_FINAL = 0, STATE_PARTIAL_FINAL = 1, SINGLE_STAGE = 2 };

// Logical data-movement distribution kinds across distributed Exchange edges (design doc 03 section 5).
enum class ExchangeDistribution : uint8_t { HASH = 0, BROADCAST = 1, GATHER = 2, MERGE_GATHER = 3, RANGE = 4 };

// Concrete transport/materialization form selected for an Exchange edge (design doc 03 section 5 & 5.1).
enum class ResolvedExchangeMode : uint8_t { DIRECT_STREAM = 0, LOCAL_WORKER = 1, SHARED_SPOOL = 2 };

// Expected critical-path cost paired with non-negative uncertainty/skew risk penalty (design doc 03 section 9.1).
struct CostEstimate {
	double expected_cost = 0.0;
	double risk_penalty = 0.0;

	double Total() const;
};

// Bounded candidate summary recorded for EXPLAIN diagnostics (design doc 03 section 13).
struct CandidatePlanSummary {
	string placement;
	CostEstimate cost;
	string rejection_reason;
};

// Frozen statistics skew signal consumed during partition load estimation (design doc 03 section 9.1).
struct SkewHint {
	double f_max = 0.0;
	bool uncertain = true;
	bool enable_heavy_hitter_broadcast = false;
};

// Immutable planning inputs frozen at QueryBegin for distributed placement and cost selection.
struct DistributedPlanRequest {
	FrozenQuerySettings settings;
	uint64_t available_workers = 0;
	uint64_t threads_per_worker = 4;
	uint64_t estimated_input_rows = 0;
	uint64_t estimated_input_bytes = 0;
	bool is_read_only = true;
	bool has_coordinator_only_operator = false;
	string coordinator_only_reason;
	bool optimizer_disabled_by_session = false;
	bool core_remote_routing_active = false;
	bool has_recursive_cte = false;
	bool recursive_rounds_legal = true;
	bool has_exchange_wait_cycle = false;
	bool cross_az_topology = false;
	bool has_clustered_aligned_sources = false;
	SkewHint skew;
	// False when the entire statement is coordinator-only with no distributable remote subtree.
	bool has_distributable_subtree = true;
	// When true, FORCE rejections return PlacementDecision::REJECTED for EXPLAIN instead of throwing.
	bool allow_explain_rejection = false;
};

// Immutable placement, cohort sizing, exchange transport, and candidate cost decision.
struct DistributedPlanDecision {
	PlacementDecision decision = PlacementDecision::LOCAL;
	string decision_reason;
	uint64_t cohort_width = 0;
	uint64_t partition_count = 0;
	ResolvedExchangeMode exchange_mode = ResolvedExchangeMode::DIRECT_STREAM;
	string materialization_reason;
	bool eligible_for_speculative_race = false;
	bool skew_mitigation_active = false;
	bool source_partition_aligned = false;
	vector<CandidatePlanSummary> candidates;
};

// Distributed placement optimizer, cost model, and Core Seam #8/#9/#10 integration facade.
class DistributedOptimizer {
public:
	// Default shuffle volume threshold above which 'auto' exchange mode prefers SHARED_SPOOL when a spool URI exists.
	static constexpr uint64_t AUTO_SPOOL_SHUFFLE_THRESHOLD_BYTES = 256ULL * 1024ULL * 1024ULL;

	// Selects cohort width strictly from {1, ceil(W/4), ceil(W/2), W} (or 0 when W == 0).
	static uint64_t SelectCohortWidth(uint64_t available_workers, uint64_t estimated_rows);

	// Compares VALUE_PARTIAL_FINAL, STATE_PARTIAL_FINAL, and SINGLE_STAGE using calibrated CPU, network, and
	// state-width serialization costs (design doc 03 section 6.2 & 9.1).
	static AggregateStrategy ChooseAggregateStrategy(bool has_value_decomposition, bool has_state_combine,
	                                                 uint64_t input_rows, uint64_t estimated_groups,
	                                                 uint64_t avg_state_bytes, uint64_t worker_count);

	// Resolves edge transport mode across direct/object_store/auto and wait-cycle materialization.
	static ResolvedExchangeMode SelectExchangeMode(const FrozenQuerySettings &settings,
	                                               uint64_t estimated_shuffle_bytes, bool has_wait_cycle,
	                                               bool cross_az_topology, string &out_materialization_reason);

	// Evaluates placement legality, exchange transport, skew mitigation, and local-vs-distributed cost.
	static DistributedPlanDecision Plan(const DistributedPlanRequest &request);

	// Verifies Core Seam #9 exhaustive optimizer pass inventory and returns an active boundary isolation policy.
	static OptimizerPassDispositionPolicy BuildDefaultPassDispositionPolicy(boundary_predicate_t is_boundary);

	// Installs a whole-tree join-order replacement hook on DBConfig via Core Seam #8.
	static void InstallJoinOrderHook(DBConfig &config, join_order_replacement_hook_t hook);

	// Derives deterministic physical operator selection constraints via Core Seam #10 for distributed plans.
	static PhysicalSelectionConstraintSet BuildSelectionConstraints(const LogicalOperator &root,
	                                                                const DistributedPlanDecision &decision);
};

} // namespace duckskein
} // namespace duckdb
