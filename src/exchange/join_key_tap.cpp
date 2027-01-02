#include "duckskein/exchange/join_key_tap.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/aggregate/ungrouped_aggregate_state.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/planning/plan_changes.hpp"
#include "duckskein/planning/plan_operators.hpp"

namespace duckdb {
namespace duckskein {

namespace {

vector<unique_ptr<Expression>> CreateMinMax(ClientContext &context, const LogicalType &type) {
	vector<unique_ptr<Expression>> result;
	for (const auto &name : {MinFun::Name, MaxFun::Name}) {
		vector<unique_ptr<Expression>> children;
		children.push_back(make_uniq<BoundReferenceExpression>(type, 0ULL));
		auto bound = FunctionBinder(context).BindAggregateFunction(GetBuiltinAggregateFunction(context, name, {type}),
		                                                           std::move(children));
		// Collated VARCHAR min/max rewrites to 2-argument arg_min/arg_max, which would read past the 1-column chunk.
		if (bound->GetChildren().size() != 1) {
			throw SerializationException("runtime filter key type requires single-argument min/max");
		}
		result.push_back(std::move(bound));
	}
	return result;
}

class JoinKeyTapGlobalState : public GlobalOperatorState {
public:
	JoinKeyTapGlobalState(ClientContext &context, const LogicalType &key_type, idx_t estimated_keys)
	    : allocator(BufferAllocator::Get(context)),
	      filter(make_shared_ptr<JoinKeyFilter>(allocator, key_type, estimated_keys)),
	      min_max(CreateMinMax(context, key_type)), bounds(allocator, min_max) {
	}

	Allocator &allocator;
	shared_ptr<JoinKeyFilter> filter;
	vector<unique_ptr<Expression>> min_max;
	GlobalUngroupedAggregateState bounds;
};

class JoinKeyTapState : public OperatorState {
public:
	JoinKeyTapState(ClientContext &context, const Expression &key, JoinKeyTapGlobalState &global_p)
	    : global(global_p), executor(context, key), hashes(LogicalType::HASH), bounds(global.bounds) {
		keys.Initialize(global.allocator, {key.GetReturnType()});
	}

	void Finalize(const PhysicalOperator &, ExecutionContext &) override {
		global.bounds.Combine(bounds);
	}

	JoinKeyTapGlobalState &global;
	ExpressionExecutor executor;
	DataChunk keys;
	Vector hashes;
	LocalUngroupedAggregateState bounds;
};

vector<unique_ptr<Expression>> ReferenceAll(const vector<LogicalType> &types) {
	vector<unique_ptr<Expression>> columns;
	for (const auto &type : types) {
		columns.push_back(make_uniq<BoundReferenceExpression>(type, columns.size()));
	}
	return columns;
}

} // namespace

JoinKeyTap::JoinKeyTap(PhysicalPlan &plan, PhysicalOperator &child, unique_ptr<Expression> key_p,
                       idx_t estimated_keys_p, finish_t on_finish_p)
    : PhysicalProjection(plan, child.types, ReferenceAll(child.types), child.estimated_cardinality),
      key(std::move(key_p)), estimated_keys(estimated_keys_p), on_finish(std::move(on_finish_p)) {
	children.push_back(child);
}

void JoinKeyTap::Insert(PhysicalPlan &plan, PhysicalOperator &root, const RuntimeFilter &filter, finish_t on_finish,
                        optional_ptr<PlanChanges> changes) {
	vector<reference<PhysicalHashJoin>> joins;
	CollectHashJoins(root, joins);
	if (filter.join >= joins.size() || filter.condition >= joins[filter.join].get().conditions.size()) {
		throw SerializationException("a runtime filter is for a join that the stage does not have");
	}
	auto &join = joins[filter.join].get();
	auto &build = join.children[1];
	auto &tap = plan.Make<JoinKeyTap>(build.get(), join.conditions[filter.condition].GetRHS().Copy(),
	                                  filter.estimated_keys, std::move(on_finish));
	if (changes) {
		changes->Set(build, reference<PhysicalOperator>(tap));
	} else {
		build = tap;
	}
}

InsertionOrderPreservingMap<string> JoinKeyTap::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Key"] = key->GetName().GetIdentifierName();
	return result;
}

unique_ptr<GlobalOperatorState> JoinKeyTap::GetGlobalOperatorState(ClientContext &context) const {
	return make_uniq<JoinKeyTapGlobalState>(context, key->GetReturnType(), estimated_keys);
}

unique_ptr<OperatorState> JoinKeyTap::GetOperatorState(ExecutionContext &context) const {
	return make_uniq<JoinKeyTapState>(context.client, *key, op_state->Cast<JoinKeyTapGlobalState>());
}

OperatorResultType JoinKeyTap::Execute(ExecutionContext &, DataChunk &input, DataChunk &chunk, GlobalOperatorState &,
                                       OperatorState &state_p) const {
	auto &state = state_p.Cast<JoinKeyTapState>();
	auto &global = state.global;
	state.keys.Reset();
	state.executor.Execute(input, state.keys);
	for (idx_t aggregate = 0; aggregate < global.min_max.size(); aggregate++) {
		state.bounds.Sink(state.keys, 0, aggregate, input.size());
	}
	global.filter->AddToBloomFilter(state.keys.data[0], state.hashes, input.size());
	chunk.Reference(input);
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalResultType JoinKeyTap::OperatorFinalize(Pipeline &, Event &, ClientContext &context,
                                                     OperatorFinalizeInput &input) const {
	auto &state = input.global_state.Cast<JoinKeyTapGlobalState>();
	DataChunk bounds;
	bounds.Initialize(state.allocator, {key->GetReturnType(), key->GetReturnType()});
	state.bounds.Finalize(bounds);
	state.filter->AddBounds(bounds.GetValue(0, 0), bounds.GetValue(1, 0));
	on_finish(context, std::move(state.filter));
	return OperatorFinalResultType::FINISHED;
}

} // namespace duckskein
} // namespace duckdb
