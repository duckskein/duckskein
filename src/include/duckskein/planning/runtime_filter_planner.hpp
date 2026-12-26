#pragma once

#include "duckskein/planning/distributed_plan.hpp"

namespace duckdb {
class PhysicalOperator;

namespace duckskein {

// Finds the scans that can drop rows early, because a join in a later stage or on the Coordinator has no match for
// them. `stage_roots` holds the root operators of the stages. Within a stage, DuckDB filters its scans itself.
//
// A scan waits for the filter, and this cannot lead to a deadlock: DuckDB reads the build side of a join to its end
// before it reads the probe side, so that everything the filter waits for comes before the rows of the scan anyway.
//
// The Coordinator takes no part in filters: it neither collects keys nor filters its own scans.
vector<RuntimeFilter> PlanRuntimeFilters(const DistributedPlan &plan,
                                         const vector<reference<PhysicalOperator>> &stage_roots,
                                         PhysicalOperator &coordinator_root);

} // namespace duckskein
} // namespace duckdb
