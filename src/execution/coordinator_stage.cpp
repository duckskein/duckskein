#include "duckskein/execution/coordinator_stage.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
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
	idx_t pending_chunk_offset = 0;
};

class CoordinatorStageSink : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	CoordinatorStageSink(PhysicalPlan &physical_plan, PhysicalOperator &stage_root_p,
	                     shared_ptr<const DistributedPlan> plan_p, uint32_t stage_p)
	    : PhysicalOperator(physical_plan, TYPE, stage_root_p.types, stage_root_p.estimated_cardinality),
	      plan(std::move(plan_p)), stage(stage_p) {
		children.push_back(stage_root_p);
	}

	string GetName() const override {
		return "DUCKSKEIN_COORDINATOR_STAGE_SINK";
	}
	InsertionOrderPreservingMap<string> ParamsToString() const override {
		InsertionOrderPreservingMap<string> result;
		result["Sends to Exchange"] = to_string(stage);
		return result;
	}
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<CoordinatorStageGlobalState>(CoordinatorState::Get(context)->GetQuery(context, plan), stage);
	}
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override {
		return make_uniq<CoordinatorStageLocalState>(context.client, children[0].get().types);
	}
	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &state = input.global_state.Cast<CoordinatorStageGlobalState>();
		const auto ready = state.query->WaitUntilReady(input.interrupt_state);
		if (ready == CoordinatorQuery::ReadyState::BLOCKED) {
			return SinkResultType::BLOCKED;
		}
		if (ready == CoordinatorQuery::ReadyState::FAILED) {
			return SinkResultType::FINISHED;
		}
		auto &output = state.output;
		auto &lstate = input.local_state.Cast<CoordinatorStageLocalState>();
		while (lstate.pending_chunk_offset < chunk.size()) {
			if (output.IsClosed()) {
				lstate.pending_chunk_offset = 0;
				return SinkResultType::FINISHED;
			}
			const idx_t step = RowBatch::ChooseCreditStepRows(chunk, lstate.pending_chunk_offset, RowBatch::MAX_BYTES);
			auto permit = output.TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
			if (!permit) {
				return SinkResultType::BLOCKED;
			}
			idx_t consumed = 0;
			if (lstate.pending_chunk_offset == 0 && step == chunk.size()) {
				consumed = lstate.batch.Append(
				    chunk, *FlatVector::IncrementalSelectionVector(), chunk.size(),
				    [&](unique_ptr<DataChunk> &rows) { output.SendToAll(rows); },
				    /*stop_after_flush=*/true);
			} else {
				DataChunk slice;
				slice.InitializeEmpty(chunk.GetTypes());
				SelectionVector sel(step);
				for (idx_t i = 0; i < step; i++) {
					sel.set_index(i, lstate.pending_chunk_offset + i);
				}
				slice.Slice(chunk, sel, step);
				consumed = lstate.batch.Append(
				    slice, *FlatVector::IncrementalSelectionVector(), step,
				    [&](unique_ptr<DataChunk> &rows) { output.SendToAll(rows); },
				    /*stop_after_flush=*/true);
			}
			lstate.pending_chunk_offset += consumed;
		}
		lstate.pending_chunk_offset = 0;
		return SinkResultType::NEED_MORE_INPUT;
	}
	SinkCombineResultType Combine(ExecutionContext &, OperatorSinkCombineInput &input) const override {
		auto &state = input.global_state.Cast<CoordinatorStageGlobalState>();
		const auto ready = state.query->WaitUntilReady(input.interrupt_state);
		if (ready == CoordinatorQuery::ReadyState::BLOCKED) {
			return SinkCombineResultType::BLOCKED;
		}
		if (ready == CoordinatorQuery::ReadyState::FAILED) {
			return SinkCombineResultType::FINISHED;
		}
		auto &output = state.output;
		if (output.IsClosed()) {
			return SinkCombineResultType::FINISHED;
		}
		auto &lstate = input.local_state.Cast<CoordinatorStageLocalState>();
		if (lstate.batch.HasPending()) {
			auto permit = output.TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
			if (!permit) {
				return SinkCombineResultType::BLOCKED;
			}
			lstate.batch.Flush([&](unique_ptr<DataChunk> &rows) { output.SendToAll(rows); });
		}
		return SinkCombineResultType::FINISHED;
	}
	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &, OperatorSinkFinalizeInput &input) const override {
		input.global_state.Cast<CoordinatorStageGlobalState>().query->FinishStage(stage);
		return SinkFinalizeType::READY;
	}

private:
	const shared_ptr<const DistributedPlan> plan;
	const uint32_t stage;
};

} // namespace

CoordinatorStage::CoordinatorStage(PhysicalPlan &physical_plan, PhysicalOperator &rest,
                                   vector<CoordinatorStageInput> stages, shared_ptr<const DistributedPlan> plan)
    : PhysicalOperator(physical_plan, TYPE, rest.types, rest.estimated_cardinality) {
	children.push_back(rest);
	stage_sinks.reserve(stages.size());
	stage_ids.reserve(stages.size());
	for (const auto &entry : stages) {
		auto &sink = physical_plan.Make<CoordinatorStageSink>(entry.root.get(), plan, entry.stage);
		stage_sinks.push_back(sink);
		stage_ids.push_back(entry.stage);
	}
}

InsertionOrderPreservingMap<string> CoordinatorStage::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	string list;
	for (idx_t i = 0; i < stage_ids.size(); i++) {
		if (i > 0) {
			list += ", ";
		}
		list += to_string(stage_ids[i]);
	}
	result["Sends to Exchange"] = std::move(list);
	return result;
}

vector<const_reference<PhysicalOperator>> CoordinatorStage::GetChildren() const {
	vector<const_reference<PhysicalOperator>> result;
	result.reserve(1 + stage_sinks.size());
	result.push_back(children[0].get());
	for (const auto &sink : stage_sinks) {
		result.push_back(sink.get());
	}
	return result;
}

void CoordinatorStage::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	op_state.reset();
	sink_state.reset();
	// Launch every Coordinator stage ready at this LCA concurrently in its own child MetaPipeline so Workers can
	// consume multiple Coordinator stages in any order without AB-BA deadlocks, while every consumer pipeline under
	// `children[0]` (including child MetaPipelines such as join build sides on multi-consumer MATERIALIZED CTEs) waits
	// for all of them to finish.
	vector<shared_ptr<Pipeline>> stage_pipelines;
	for (auto &sink_ref : stage_sinks) {
		auto &sink = sink_ref.get();
		sink.op_state.reset();
		sink.sink_state.reset();
		auto &child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(current, sink);
		child_meta_pipeline.Build(sink.children[0].get());
		child_meta_pipeline.GetPipelines(stage_pipelines, false);
	}
	auto &last_child = meta_pipeline.GetLastChild();
	children[0].get().BuildPipelines(current, meta_pipeline);
	meta_pipeline.AddRecursiveDependencies(stage_pipelines, last_child, RecursiveDependencyMode::FORCE);
}

} // namespace duckskein
} // namespace duckdb
