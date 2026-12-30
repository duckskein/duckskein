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
// When `allow_eager_only` is false (e.g. `duckskein_runtime_filter_max_wait_ms = 0`), targets with `allow_late ==
// false` are pruned after full DAG deduplication so inactive filters are neither tapped nor broadcast.
//
// The Coordinator takes no part in filters: it neither collects keys nor filters its own scans.
vector<RuntimeFilter> PlanRuntimeFilters(const DistributedPlan &plan,
                                         const vector<reference<PhysicalOperator>> &stage_roots,
                                         PhysicalOperator &coordinator_root, bool allow_eager_only = true,
                                         const string &default_collation = "");

} // namespace duckskein
} // namespace duckdb
