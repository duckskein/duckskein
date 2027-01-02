#pragma once

#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/planning/distributed_plan.hpp"

namespace duckdb {
class PhysicalHashJoin;

namespace duckskein {

class PlanChanges;

// Collects the join keys on the way to the build side of a hash join. It is a projection that changes nothing, so that
// DuckDB knows what the join can expect of its columns.
class JoinKeyTap : public PhysicalProjection {
public:
	// Gets all keys that have passed, once there are no more.
	using finish_t = std::function<void(ClientContext &context, shared_ptr<JoinKeyFilter> keys)>;

	JoinKeyTap(PhysicalPlan &plan, PhysicalOperator &child, unique_ptr<Expression> key, idx_t estimated_keys,
	           finish_t on_finish);

	// Puts a tap below the join of a runtime filter. `root` is the root of the stage that has the join.
	// When `changes` is provided, records the child replacement so it can be rolled back on retry.
	static void Insert(PhysicalPlan &plan, PhysicalOperator &root, const RuntimeFilter &filter, finish_t on_finish,
	                   optional_ptr<PlanChanges> changes = nullptr);

	string GetName() const override {
		return "DUCKSKEIN_JOIN_KEYS";
	}
	InsertionOrderPreservingMap<string> ParamsToString() const override;

	unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	bool RequiresOperatorFinalize() const override {
		return true;
	}
	OperatorFinalResultType OperatorFinalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                                         OperatorFinalizeInput &input) const override;

private:
	const unique_ptr<Expression> key;
	const idx_t estimated_keys;
	const finish_t on_finish;
};

} // namespace duckskein
} // namespace duckdb
