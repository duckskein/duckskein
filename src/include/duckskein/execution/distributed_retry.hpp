#pragma once

#include "duckdb/common/enums/order_preservation_type.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/plan_changes.hpp"
#include "duckskein/planning/statement_placement.hpp"

#include <functional>

namespace duckdb {
class ClientContext;
class PhysicalOperator;
class PhysicalPlan;
class PreparedStatementData;

namespace duckskein {

// One built attempt of a retryable read-only distributed query. Dropping `changes` rolls all Fragmenter,
// JoinKeyTap, and CoordinatorStage mutations back so `native` can be re-cut onto fewer Workers or run locally.
struct DistributedAttemptPlan {
	shared_ptr<const DistributedPlan> plan;
	unique_ptr<PlanChanges> changes;
	optional_ptr<PhysicalOperator> root;
	PlacementRecord placement_record;
	string refusal;
	bool is_local_fallback = false;
};

using DistributedReplanCallback = std::function<DistributedAttemptPlan(
    ClientContext &context, PhysicalPlan &physical_plan, PhysicalOperator &native, const vector<string> &workers)>;

// Execution-time specification installed by LogicalDistributedStatement::CreatePlan so the PhysicalPlan itself keeps
// its exact native distributed root while execution wraps it in a retry-capable result collector.
struct RetryExecutionSpec {
	PhysicalPlan *physical_plan = nullptr;
	PhysicalOperator *native = nullptr;
	string cluster_name;
	ExecutionMode execution_mode = ExecutionMode::ON;
	uint32_t max_retries = 0;
	DistributedAttemptPlan initial_attempt;
	DistributedReplanCallback replan;

	void KeepChanges() {
		if (initial_attempt.changes) {
			initial_attempt.changes->Keep();
			initial_attempt.changes.reset();
		}
	}

	~RetryExecutionSpec() {
		KeepChanges();
	}

	RetryExecutionSpec() = default;
	RetryExecutionSpec(RetryExecutionSpec &&) noexcept = default;
	RetryExecutionSpec &operator=(RetryExecutionSpec &&) noexcept = default;
	RetryExecutionSpec(const RetryExecutionSpec &) = delete;
	RetryExecutionSpec &operator=(const RetryExecutionSpec &) = delete;
};

// Creates a PhysicalResultSink that executes a read-only, side-effect-free distributed query with transparent
// pre-first-row failover retry on transient Worker/network failures.
unique_ptr<PhysicalOperator> CreateRetryResultCollector(ClientContext &context, PreparedStatementData &data,
                                                        RetryExecutionSpec spec);

} // namespace duckskein
} // namespace duckdb
