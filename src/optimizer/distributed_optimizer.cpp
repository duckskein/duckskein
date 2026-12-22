#include "duckskein/optimizer/distributed_optimizer.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

namespace duckdb {
namespace duckskein {

namespace {

// Calibrated cost model constants aligned with design doc 03 section 9.1.
constexpr uint64_t ROWS_PER_WORKER_LADDER_UNIT = 250000ULL;
constexpr double NET_BYTES_PER_SECOND = 1.0e9;
constexpr double SER_SECONDS_PER_BYTE = 0.5e-9;
constexpr double LOCAL_COMPUTE_SECONDS_PER_ROW = 120.0e-9;
constexpr double LOCAL_SCAN_SECONDS_PER_BYTE = 2.0e-9;
constexpr double AGG_SECONDS_PER_ROW = 15.0e-9;
constexpr double STATE_CODEC_SECONDS_PER_BYTE = 2.0e-9;
constexpr double RAW_AGG_ROW_BYTES = 24.0;
constexpr double VALUE_PARTIAL_ROW_BYTES = 24.0;
constexpr double UNKNOWN_STATE_BYTES_PRIOR = 256.0;
constexpr double START_BASE_OVERHEAD_SECONDS = 0.004;
constexpr double START_PER_WORKER_OVERHEAD_SECONDS = 0.0005;

bool IsNonHybridizableCoordinatorReason(const string &reason) {
	return reason == "NON_PINNABLE_SOURCE" || reason == "STRICT_WRITER_CAPABILITY_ABSENT" ||
	       reason == "CAPTURE_HARD_LIMIT_REQUIRED" || reason == "UNSUPPORTED_OPERATOR";
}

uint64_t SaturatingMulU64(uint64_t a, uint64_t b) {
	if (a == 0ULL || b == 0ULL) {
		return 0ULL;
	}
	if (a > std::numeric_limits<uint64_t>::max() / b) {
		return std::numeric_limits<uint64_t>::max();
	}
	return a * b;
}

CostEstimate EstimateLocalCost(uint64_t estimated_rows, uint64_t effective_bytes, uint64_t threads_per_worker) {
	const double effective_threads =
	    static_cast<double>(std::max<uint64_t>(1, std::min<uint64_t>(threads_per_worker, 8)));
	const double work = static_cast<double>(estimated_rows) * LOCAL_COMPUTE_SECONDS_PER_ROW +
	                    static_cast<double>(effective_bytes) * LOCAL_SCAN_SECONDS_PER_BYTE;
	CostEstimate estimate;
	estimate.expected_cost = work / effective_threads;
	estimate.risk_penalty = 0.0;
	return estimate;
}

DistributedPlanDecision HandleForceOrAutoRejection(const DistributedPlanRequest &request,
                                                   const CostEstimate &local_cost, DuckSkeinErrorClass error_class,
                                                   const string &decision_reason, const string &sub_code,
                                                   const string &detail) {
	DistributedPlanDecision result;
	result.decision_reason = decision_reason;
	result.candidates.push_back({"LOCAL", local_cost, ""});
	result.candidates.push_back({"REMOTE", CostEstimate {}, decision_reason});

	if (request.settings.execution == ExecutionMode::FORCE) {
		if (request.allow_explain_rejection) {
			result.decision = PlacementDecision::REJECTED;
			return result;
		}
		ThrowDuckSkeinError(error_class, sub_code, detail);
	}

	result.decision = PlacementDecision::LOCAL;
	return result;
}

void CollectSelectionConstraints(const LogicalOperator &op, PhysicalSelectionConstraintSet &constraints) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		const auto &join = op.Cast<LogicalComparisonJoin>();
		idx_t range_count = 0;
		const bool has_equality = join.HasEquality(range_count);
		const bool mark_with_arbitrary = join.join_type == JoinType::MARK && join.HasArbitraryConditions();
		if (has_equality && !mark_with_arbitrary) {
			auto build_side = SelectedBuildSide::RIGHT;
			if (join.join_type == JoinType::INNER && join.children.size() == 2 &&
			    join.children[0]->has_estimated_cardinality && join.children[1]->has_estimated_cardinality &&
			    join.children[0]->estimated_cardinality < join.children[1]->estimated_cardinality) {
				build_side = SelectedBuildSide::LEFT;
			}
			constraints.SetJoinConstraint(op, {SelectedJoinAlgorithm::HASH_JOIN, build_side});
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		const auto &agg = op.Cast<LogicalAggregate>();
		if (agg.groups.empty() && agg.grouping_sets.size() <= 1) {
			constraints.SetAggregateConstraint(op, {SelectedAggregateAlgorithm::UNGROUPED_AGGREGATE, optional_idx()});
		} else {
			constraints.SetAggregateConstraint(op, {SelectedAggregateAlgorithm::HASH_AGGREGATE, optional_idx()});
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		const auto &order = op.Cast<LogicalOrder>();
		if (!order.orders.empty()) {
			constraints.SetOrderConstraint(op, {SelectedOrderAlgorithm::ORDER});
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
		const auto &top_n = op.Cast<LogicalTopN>();
		if (!top_n.orders.empty()) {
			constraints.SetOrderConstraint(op, {SelectedOrderAlgorithm::TOP_N});
		}
	}

	for (const auto &child : op.children) {
		if (child) {
			CollectSelectionConstraints(*child, constraints);
		}
	}
}

} // namespace

double CostEstimate::Total() const {
	return expected_cost + risk_penalty;
}

uint64_t DistributedOptimizer::SelectCohortWidth(uint64_t available_workers, uint64_t estimated_rows) {
	if (available_workers == 0) {
		return 0;
	}
	if (available_workers == 1) {
		return 1;
	}

	const uint64_t w_quarter = available_workers / 4ULL + (available_workers % 4ULL != 0ULL ? 1ULL : 0ULL);
	const uint64_t w_half = available_workers / 2ULL + (available_workers % 2ULL != 0ULL ? 1ULL : 0ULL);
	const uint64_t needed_workers =
	    estimated_rows == 0 ? 1ULL : (1ULL + (estimated_rows - 1ULL) / ROWS_PER_WORKER_LADDER_UNIT);

	if (needed_workers <= 1ULL) {
		return 1ULL;
	}
	if (needed_workers <= w_quarter) {
		return w_quarter;
	}
	if (needed_workers <= w_half) {
		return w_half;
	}
	return available_workers;
}

AggregateStrategy DistributedOptimizer::ChooseAggregateStrategy(bool has_value_decomposition, bool has_state_combine,
                                                                uint64_t input_rows, uint64_t estimated_groups,
                                                                uint64_t avg_state_bytes, uint64_t worker_count) {
	if (worker_count <= 1 || input_rows == 0 || (!has_value_decomposition && !has_state_combine)) {
		return AggregateStrategy::SINGLE_STAGE;
	}

	const double w = static_cast<double>(worker_count);
	const double n = static_cast<double>(input_rows);
	const uint64_t clamped_groups = std::max<uint64_t>(1ULL, std::min<uint64_t>(estimated_groups, input_rows));
	const double g = static_cast<double>(clamped_groups);
	const double n_per_worker = n / w;

	// Expected distinct groups observed per worker before shuffle via balls-into-bins occupancy.
	const double max_local_groups = std::min(g, n_per_worker);
	double g_local = max_local_groups;
	if (g > 1.0 && max_local_groups > 1.0) {
		const double ratio = n_per_worker / g;
		g_local = std::clamp(g * (1.0 - std::exp(-ratio)), 1.0, max_local_groups);
	}
	const double total_partial_rows = w * g_local;
	const double net_factor = (w - 1.0) / (w * w);

	// Single-stage baseline: shuffle raw argument rows once to group owners and aggregate once.
	const double raw_bytes = n * RAW_AGG_ROW_BYTES;
	const double single_net = (raw_bytes * net_factor) / NET_BYTES_PER_SECOND;
	const double single_ser = 2.0 * (raw_bytes / w) * SER_SECONDS_PER_BYTE;
	const double single_cpu = (n_per_worker + g / w) * AGG_SECONDS_PER_ROW;
	double best_cost = single_net + single_ser + single_cpu;
	AggregateStrategy best_strategy = AggregateStrategy::SINGLE_STAGE;

	if (has_value_decomposition) {
		const double partial_bytes = total_partial_rows * VALUE_PARTIAL_ROW_BYTES;
		const double val_net = (partial_bytes * net_factor) / NET_BYTES_PER_SECOND;
		const double val_ser = 2.0 * (partial_bytes / w) * SER_SECONDS_PER_BYTE;
		const double val_cpu = (n_per_worker + g_local + g / w) * AGG_SECONDS_PER_ROW;
		const double val_cost = val_net + val_ser + val_cpu;
		if (val_cost < best_cost) {
			best_cost = val_cost;
			best_strategy = AggregateStrategy::VALUE_PARTIAL_FINAL;
		}
	}

	if (has_state_combine) {
		const bool unknown_width = (avg_state_bytes == 0);
		const double state_width = unknown_width ? UNKNOWN_STATE_BYTES_PRIOR : static_cast<double>(avg_state_bytes);
		const double partial_state_bytes = total_partial_rows * state_width;
		const double state_net = (partial_state_bytes * net_factor) / NET_BYTES_PER_SECOND;
		const double state_ser = 2.0 * (partial_state_bytes / w) * SER_SECONDS_PER_BYTE;
		const double state_codec_cpu = (partial_state_bytes / w) * STATE_CODEC_SECONDS_PER_BYTE;
		const double state_cpu = (n_per_worker + 1.5 * g_local + g / w) * AGG_SECONDS_PER_ROW;
		// Unknown state widths carry a conservative uncertainty penalty per design doc 03 section 9.1.
		const double uncertainty_penalty = unknown_width ? 0.25 * (state_net + state_ser + state_codec_cpu) : 0.0;
		const double state_cost = state_net + state_ser + state_codec_cpu + state_cpu + uncertainty_penalty;
		if (state_cost < best_cost) {
			best_cost = state_cost;
			best_strategy = AggregateStrategy::STATE_PARTIAL_FINAL;
		}
	}

	return best_strategy;
}

ResolvedExchangeMode DistributedOptimizer::SelectExchangeMode(const FrozenQuerySettings &settings,
                                                              uint64_t estimated_shuffle_bytes, bool has_wait_cycle,
                                                              bool cross_az_topology,
                                                              string &out_materialization_reason) {
	out_materialization_reason.clear();

	if (settings.exchange_mode == ExchangeTransportMode::OBJECT_STORE && settings.exchange_spool_uri.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
		                    "duckskein_exchange_spool_uri must be set when duckskein_exchange_mode = 'object_store'");
	}

	if (has_wait_cycle) {
		out_materialization_reason = "break a wait cycle";
		return ResolvedExchangeMode::LOCAL_WORKER;
	}

	if (settings.exchange_mode == ExchangeTransportMode::OBJECT_STORE) {
		out_materialization_reason = "explicit";
		return ResolvedExchangeMode::SHARED_SPOOL;
	}

	if (settings.exchange_mode == ExchangeTransportMode::AUTO && !settings.exchange_spool_uri.empty()) {
		if (cross_az_topology) {
			out_materialization_reason = "auto_cross_az";
			return ResolvedExchangeMode::SHARED_SPOOL;
		}
		if (estimated_shuffle_bytes >= AUTO_SPOOL_SHUFFLE_THRESHOLD_BYTES) {
			out_materialization_reason = "auto_large_shuffle";
			return ResolvedExchangeMode::SHARED_SPOOL;
		}
	}

	return ResolvedExchangeMode::DIRECT_STREAM;
}

DistributedPlanDecision DistributedOptimizer::Plan(const DistributedPlanRequest &request) {
	const uint64_t effective_bytes = request.estimated_input_bytes > 0
	                                     ? request.estimated_input_bytes
	                                     : SaturatingMulU64(request.estimated_input_rows, 32ULL);
	const CostEstimate local_cost =
	    EstimateLocalCost(request.estimated_input_rows, effective_bytes, request.threads_per_worker);

	if (request.settings.execution == ExecutionMode::OFF) {
		DistributedPlanDecision off_decision;
		off_decision.decision = PlacementDecision::LOCAL;
		off_decision.decision_reason = "EXECUTION_OFF";
		off_decision.candidates.push_back({"LOCAL", local_cost, ""});
		return off_decision;
	}

	request.settings.Validate();

	if (request.core_remote_routing_active) {
		return HandleForceOrAutoRejection(
		    request, local_cost, DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "CORE_REMOTE_ROUTING_ACTIVE",
		    "CORE_REMOTE_ROUTING_ACTIVE",
		    "active Core CONNECT remote routing takes precedence over distributed planning");
	}

	if (request.optimizer_disabled_by_session) {
		return HandleForceOrAutoRejection(
		    request, local_cost, DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "OPTIMIZER_DISABLED_BY_SESSION",
		    "OPTIMIZER_DISABLED_BY_SESSION",
		    "session disabled the optimizer or join_order/extension passes required for distributed planning");
	}

	if (request.has_recursive_cte && request.settings.recursive_cte_mode == RecursiveCTEMode::ROUNDS &&
	    !request.recursive_rounds_legal) {
		return HandleForceOrAutoRejection(
		    request, local_cost, DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "RECURSIVE_ROUNDS_ILLEGAL",
		    "RECURSIVE_ROUNDS_ILLEGAL",
		    "duckskein_recursive_cte_mode = 'rounds' is illegal for this recursive CTE statement");
	}

	if (request.available_workers == 0) {
		return HandleForceOrAutoRejection(request, local_cost, DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "NO_CLUSTER",
		                                  "NO_CLUSTER", "no available workers in the selected compute cluster");
	}

	const bool can_form_hybrid =
	    !request.has_coordinator_only_operator ||
	    (request.has_distributable_subtree && !IsNonHybridizableCoordinatorReason(request.coordinator_only_reason));
	if (request.has_coordinator_only_operator && !can_form_hybrid) {
		const string sub_code = request.coordinator_only_reason.empty() ? string("COORDINATOR_ONLY_OPERATOR")
		                                                                : request.coordinator_only_reason;
		const string detail = "statement contains a non-hybridizable coordinator-only operator (" + sub_code + ")";
		return HandleForceOrAutoRejection(request, local_cost, DuckSkeinErrorClass::UNSUPPORTED_STATEMENT,
		                                  "COORDINATOR_ONLY_OPERATOR", sub_code, detail);
	}

	const uint64_t cohort_width = SelectCohortWidth(request.available_workers, request.estimated_input_rows);
	const uint64_t effective_ppw = request.settings.partitions_per_worker > 0
	                                   ? request.settings.partitions_per_worker
	                                   : std::max<uint64_t>(1ULL, request.threads_per_worker);
	const uint64_t partition_count = SaturatingMulU64(cohort_width, effective_ppw);

	string mat_reason;
	const ResolvedExchangeMode exchange_mode = SelectExchangeMode(
	    request.settings, effective_bytes, request.has_exchange_wait_cycle, request.cross_az_topology, mat_reason);

	const double inv_w = 1.0 / static_cast<double>(cohort_width);
	const double f_max = request.skew.f_max > 0.0 ? std::min(1.0, request.skew.f_max) : inv_w;
	const bool skew_mitigation_active =
	    cohort_width > 1 && request.skew.enable_heavy_hitter_broadcast && f_max > std::max(0.25, 2.0 * inv_w);
	const double busiest_share = skew_mitigation_active ? std::max(inv_w, f_max * 0.35) : std::max(inv_w, f_max);

	const double effective_threads =
	    static_cast<double>(std::max<uint64_t>(1, std::min<uint64_t>(request.threads_per_worker, 8)));
	const double total_work = static_cast<double>(request.estimated_input_rows) * LOCAL_COMPUTE_SECONDS_PER_ROW +
	                          static_cast<double>(effective_bytes) * LOCAL_SCAN_SECONDS_PER_BYTE;
	const double worker_compute = (total_work * busiest_share) / effective_threads;

	double exchange_cost = 0.0;
	if (!request.has_clustered_aligned_sources && cohort_width > 1) {
		const double w = static_cast<double>(cohort_width);
		const double net_factor = (w - 1.0) / (w * w);
		const double net_time = (static_cast<double>(effective_bytes) * net_factor) / NET_BYTES_PER_SECOND;
		const double ser_time = 2.0 * (static_cast<double>(effective_bytes) / w) * SER_SECONDS_PER_BYTE;
		exchange_cost = net_time + ser_time;
		if (exchange_mode == ResolvedExchangeMode::SHARED_SPOOL) {
			exchange_cost += 0.015 + static_cast<double>(effective_bytes) / (w * 2.0e9);
		} else if (exchange_mode == ResolvedExchangeMode::LOCAL_WORKER) {
			exchange_cost += 0.005 + static_cast<double>(effective_bytes) / (w * 4.0e9);
		}
	}

	// Heavy-hitter broadcast adds small replication overhead for hot keys in exchange for balanced probe work.
	const double heavy_hitter_broadcast_overhead =
	    skew_mitigation_active ? (0.002 + static_cast<double>(effective_bytes) * 0.02 / NET_BYTES_PER_SECOND) : 0.0;
	const double start_overhead =
	    START_BASE_OVERHEAD_SECONDS + START_PER_WORKER_OVERHEAD_SECONDS * static_cast<double>(cohort_width);
	const double hybrid_boundary_cost =
	    request.has_coordinator_only_operator
	        ? (0.002 + static_cast<double>(effective_bytes) * 0.05 / NET_BYTES_PER_SECOND)
	        : 0.0;

	CostEstimate distributed_cost;
	distributed_cost.expected_cost =
	    worker_compute + exchange_cost + heavy_hitter_broadcast_overhead + start_overhead + hybrid_boundary_cost;
	double risk = 0.0;
	if (request.skew.uncertain && cohort_width > 1) {
		risk += 0.05 * (worker_compute + exchange_cost);
	}
	if (f_max > inv_w && !skew_mitigation_active) {
		risk += 0.25 * worker_compute * (f_max - inv_w);
	}
	distributed_cost.risk_penalty = risk;

	const PlacementDecision distributed_placement =
	    request.has_coordinator_only_operator ? PlacementDecision::HYBRID : PlacementDecision::REMOTE;
	const string distributed_label =
	    distributed_placement == PlacementDecision::HYBRID ? string("HYBRID") : string("REMOTE");

	DistributedPlanDecision decision;
	decision.exchange_mode = exchange_mode;
	decision.materialization_reason = mat_reason;
	decision.skew_mitigation_active = skew_mitigation_active;
	decision.source_partition_aligned = request.has_clustered_aligned_sources;
	decision.candidates.push_back({"LOCAL", local_cost, ""});
	decision.candidates.push_back({distributed_label, distributed_cost, ""});

	// Speculative racing applies strictly in AUTO mode for pure read-only queries within [race_min_rows,
	// race_max_rows].
	decision.eligible_for_speculative_race =
	    request.settings.execution == ExecutionMode::AUTO && request.is_read_only &&
	    request.settings.race_delay_ms > 0 && request.estimated_input_rows >= request.settings.race_min_rows &&
	    request.estimated_input_rows <= request.settings.race_max_rows && request.available_workers > 1;

	const bool distributed_wins_by_cost = distributed_cost.Total() < local_cost.Total();
	const bool pick_distributed = (request.settings.execution == ExecutionMode::FORCE) || distributed_wins_by_cost;

	if (!pick_distributed) {
		decision.decision = PlacementDecision::LOCAL;
		decision.decision_reason = "COST_WINNER";
		decision.cohort_width = 0;
		decision.partition_count = 0;
		return decision;
	}

	decision.decision = distributed_placement;
	decision.cohort_width = cohort_width;
	decision.partition_count = partition_count;
	if (distributed_placement == PlacementDecision::HYBRID) {
		decision.decision_reason = "HYBRID_COORDINATOR_BOUNDARY";
	} else if (request.has_clustered_aligned_sources) {
		decision.decision_reason = "SOURCE_PARTITION_ALIGNED";
	} else if (request.settings.execution == ExecutionMode::FORCE && !distributed_wins_by_cost) {
		decision.decision_reason = "FORCE_DISTRIBUTED";
	} else {
		decision.decision_reason = "COST_WINNER";
	}
	return decision;
}

OptimizerPassDispositionPolicy
DistributedOptimizer::BuildDefaultPassDispositionPolicy(boundary_predicate_t is_boundary) {
	OptimizerPassInventory::VerifyExhaustiveInventory();
	OptimizerPassDispositionPolicy policy;
	policy.active = true;
	policy.is_boundary_operator = std::move(is_boundary);
	return policy;
}

void DistributedOptimizer::InstallJoinOrderHook(DBConfig &config, join_order_replacement_hook_t hook) {
	if (!hook) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_JOIN_ORDER_HOOK",
		                    "join_order_replacement_hook must be non-empty");
	}
	OptimizerExtension ext;
	ext.join_order_replacement_hook = std::move(hook);
	OptimizerExtension::Register(config, std::move(ext));
}

PhysicalSelectionConstraintSet
DistributedOptimizer::BuildSelectionConstraints(const LogicalOperator &root, const DistributedPlanDecision &decision) {
	PhysicalSelectionConstraintSet constraints;
	if (decision.decision == PlacementDecision::LOCAL || decision.decision == PlacementDecision::REJECTED) {
		return constraints;
	}
	CollectSelectionConstraints(root, constraints);
	return constraints;
}

} // namespace duckskein
} // namespace duckdb
