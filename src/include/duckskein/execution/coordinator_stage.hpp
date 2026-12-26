#pragma once

#include "duckdb/execution/physical_operator.hpp"

namespace duckdb {
namespace duckskein {

struct DistributedPlan;

// Stands in the Coordinator's part of a plan, in place of an exchange source `rest` that gets rows from Workers. These
// Workers first need the rows of a stage that only the Coordinator can run. The operator runs this stage and sends its
// rows, before `rest` is read. For the operator above it, it is nothing but `rest`.
class CoordinatorStage : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	CoordinatorStage(PhysicalPlan &physical_plan, PhysicalOperator &rest, PhysicalOperator &stage_root,
	                 shared_ptr<const DistributedPlan> plan, uint32_t stage);

	string GetName() const override {
		return "DUCKSKEIN_COORDINATOR_STAGE";
	}
	InsertionOrderPreservingMap<string> ParamsToString() const override;

	// `children` is only `rest`, since DuckDB derives from it in which order the rows come.
	vector<const_reference<PhysicalOperator>> GetChildren() const override {
		return {children[0].get(), stage_root};
	}
	vector<const_reference<PhysicalOperator>> GetSources() const override {
		return children[0].get().GetSources();
	}
	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override;

	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;

private:
	PhysicalOperator &stage_root;
	const shared_ptr<const DistributedPlan> plan;
	const uint32_t stage;
};

} // namespace duckskein
} // namespace duckdb
