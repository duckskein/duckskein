#include "duckskein/execution/coordinator_stage.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/execution/coordinator_query.hpp"

namespace duckdb {
namespace duckskein {

namespace {

class CoordinatorStageGlobalState : public GlobalSinkState {
public:
	explicit CoordinatorStageGlobalState(shared_ptr<CoordinatorQuery> query_p, uint32_t stage)
	    : query(std::move(query_p)), output(*query->GetOutput(stage)) {
	}

	const shared_ptr<CoordinatorQuery> query;
	ExchangeOutput &output;
};

class CoordinatorStageLocalState : public LocalSinkState {
public:
	CoordinatorStageLocalState(ClientContext &context, const vector<LogicalType> &types)
	    : batch(BufferAllocator::Get(context), types) {
	}

	RowBatch batch;
};

} // namespace

CoordinatorStage::CoordinatorStage(PhysicalPlan &physical_plan, PhysicalOperator &rest, PhysicalOperator &stage_root_p,
                                   shared_ptr<const DistributedPlan> plan_p, uint32_t stage_p)
    : PhysicalOperator(physical_plan, TYPE, rest.types, rest.estimated_cardinality), stage_root(stage_root_p),
      plan(std::move(plan_p)), stage(stage_p) {
	children.push_back(rest);
}

InsertionOrderPreservingMap<string> CoordinatorStage::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Sends to Exchange"] = to_string(stage);
	return result;
}

void CoordinatorStage::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	op_state.reset();
	sink_state.reset();
	// The stage ends without anybody reading `rest`. The Workers read its rows for the right side of a join, before
	// they send any rows themselves.
	meta_pipeline.CreateChildMetaPipeline(current, *this).Build(stage_root);
	children[0].get().BuildPipelines(current, meta_pipeline);
}

unique_ptr<GlobalSinkState> CoordinatorStage::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<CoordinatorStageGlobalState>(CoordinatorState::Get(context)->GetQuery(context, plan), stage);
}

unique_ptr<LocalSinkState> CoordinatorStage::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<CoordinatorStageLocalState>(context.client, stage_root.types);
}

SinkResultType CoordinatorStage::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &output = input.global_state.Cast<CoordinatorStageGlobalState>().output;
	if (!output.CanSend(input.interrupt_state)) {
		return SinkResultType::BLOCKED;
	}
	if (output.IsClosed()) {
		return SinkResultType::FINISHED;
	}
	input.local_state.Cast<CoordinatorStageLocalState>().batch.Append(
	    chunk, *FlatVector::IncrementalSelectionVector(), chunk.size(),
	    [&](unique_ptr<DataChunk> &rows) { output.SendToAll(rows); });
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType CoordinatorStage::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &output = input.global_state.Cast<CoordinatorStageGlobalState>().output;
	input.local_state.Cast<CoordinatorStageLocalState>().batch.Flush(
	    [&](unique_ptr<DataChunk> &rows) { output.SendToAll(rows); });
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType CoordinatorStage::Finalize(Pipeline &, Event &, ClientContext &,
                                            OperatorSinkFinalizeInput &input) const {
	input.global_state.Cast<CoordinatorStageGlobalState>().query->FinishStage(stage);
	return SinkFinalizeType::READY;
}

} // namespace duckskein
} // namespace duckdb
