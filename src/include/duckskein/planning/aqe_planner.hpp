#pragma once

#include "duckdb/common/vector.hpp"
#include "duckskein/planning/distributed_plan.hpp"

namespace duckdb {
class PhysicalOperator;

namespace duckskein {

// Populates Coordinator-side Empty-Build Short-Circuit rules and tags paired adaptive REPARTITION joins on `plan`.
// Must run after Fragmenter::Cut() and PlanRuntimeFilters() so stage DAG dependencies and runtime filter wait edges
// are completely known (guaranteeing zero deadlocks and strict SQL error/side-effect preservation).
void PlanAQE(DistributedPlan &plan, const vector<reference<PhysicalOperator>> &stage_roots,
             PhysicalOperator &coordinator_root);

} // namespace duckskein
} // namespace duckdb
