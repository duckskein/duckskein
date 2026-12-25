#pragma once

#include "duckdb/execution/physical_operator.hpp"

namespace duckdb {
namespace duckskein {

struct DistributedPlan;

// A Coordinator-only stage paired with its stage ID for execution by CoordinatorStage.
struct CoordinatorStageInput {
	reference<PhysicalOperator> root;
	uint32_t stage = 0;
};

// Stands in the Coordinator's part of a plan, above an operator `rest` whose downstream Workers need the rows of one or
// more stages that only the Coordinator can run. Runs all ready stages at this LCA concurrently in independent child
// MetaPipelines before any consumer pipeline under `rest` starts. For the operator above it, it is nothing but `rest`.
class CoordinatorStage : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	CoordinatorStage(PhysicalPlan &physical_plan, PhysicalOperator &rest, vector<CoordinatorStageInput> stages,
	                 shared_ptr<const DistributedPlan> plan);

	string GetName() const override {
		return "DUCKSKEIN_COORDINATOR_STAGE";
	}
	InsertionOrderPreservingMap<string> ParamsToString() const override;

	// `children` is only `rest`, since DuckDB derives from it in which order the rows come.
	vector<const_reference<PhysicalOperator>> GetChildren() const override;
	vector<const_reference<PhysicalOperator>> GetSources() const override {
		return children[0].get().GetSources();
	}
	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override;

private:
	vector<reference<PhysicalOperator>> stage_sinks;
	vector<uint32_t> stage_ids;
};

} // namespace duckskein
} // namespace duckdb
