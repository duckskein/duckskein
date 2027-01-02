#include "duckskein/planning/aqe_planner.hpp"

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/physical_blockwise_nl_join.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/join/physical_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

namespace {

// Conservative expression throwability check: returns true if evaluating `expr` can raise a runtime SQL error
// (e.g. division/modulo by zero, string-to-number cast, error(), unknown scalar function). Used to ensure
// empty-build short-circuiting never suppresses user-visible SQL errors.
bool ExpressionCanThrow(const Expression &expr) {
	if (expr.IsVolatile()) {
		return true;
	}
	bool can_throw = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!can_throw && ExpressionCanThrow(child)) {
			can_throw = true;
		}
	});
	if (can_throw) {
		return true;
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_COLUMN_REF:
	case ExpressionClass::BOUND_CONSTANT:
	case ExpressionClass::BOUND_CONJUNCTION:
		return false;
	case ExpressionClass::BOUND_OPERATOR:
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
		case ExpressionType::OPERATOR_NOT:
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			return false;
		default:
			return true;
		}
	case ExpressionClass::BOUND_FUNCTION: {
		if (BoundComparisonExpression::IsComparison(expr) ||
		    expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			return false;
		}
		const auto &func = expr.Cast<BoundFunctionExpression>();
		const auto &name = func.Function().GetName().GetIdentifierName();
		if (name == "duckskein_may_contain_key" || name == "duckskein_late_join_key_filter" || name == "and" ||
		    name == "or" || name == "not" || name == "is_not_null" || name == "is_null") {
			return false;
		}
		return true;
	}
	case ExpressionClass::BOUND_AGGREGATE: {
		const auto &aggr = expr.Cast<BoundAggregateExpression>();
		const auto &name = aggr.Function().GetName().GetIdentifierName();
		if (name == "count" || name == "count_star" || name == "sum_no_overflow") {
			return false;
		}
		// 2-argument min(x, n) / max(x, n) throws InvalidInputException when n IS NULL, n <= 0, or n >= 1,000,000.
		if ((name == "min" || name == "max") && aggr.GetChildren().size() == 1) {
			return false;
		}
		// SUM(HUGEINT) and SUM(DECIMAL) can throw OutOfRangeException on overflow; other numeric inputs cannot.
		if (name == "sum" && !aggr.GetChildren().empty()) {
			const auto &arg_type = aggr.GetChildren()[0]->GetReturnType();
			return arg_type.id() == LogicalTypeId::HUGEINT || arg_type.id() == LogicalTypeId::UHUGEINT ||
			       arg_type.id() == LogicalTypeId::DECIMAL;
		}
		return true;
	}
	default:
		return true;
	}
}

bool TableFilterCanThrow(const TableFilter &filter) {
	if (filter.filter_type == TableFilterType::EXPRESSION_FILTER) {
		return ExpressionCanThrow(*filter.Cast<ExpressionFilter>().expr);
	}
	return true;
}

bool TableFilterSetCanThrow(const TableFilterSet &filters) {
	for (const auto &entry : filters) {
		if (TableFilterCanThrow(entry.Filter())) {
			return true;
		}
	}
	for (const auto &filter : filters.GetMultiColumnFilters()) {
		if (TableFilterCanThrow(*filter)) {
			return true;
		}
	}
	return false;
}

bool OperatorTreeCanThrowOrSideEffect(const PhysicalOperator &op,
                                      const vector<reference<PhysicalOperator>> &stage_roots,
                                      vector<int8_t> &stage_memo);

bool StageCanThrowOrSideEffect(uint32_t stage, const vector<reference<PhysicalOperator>> &stage_roots,
                               vector<int8_t> &stage_memo) {
	if (stage_memo[stage] != -1) {
		return stage_memo[stage] != 0;
	}
	stage_memo[stage] = 1;
	const bool unsafe = OperatorTreeCanThrowOrSideEffect(stage_roots[stage].get(), stage_roots, stage_memo);
	stage_memo[stage] = unsafe ? 1 : 0;
	return unsafe;
}

bool OperatorTreeCanThrowOrSideEffect(const PhysicalOperator &op,
                                      const vector<reference<PhysicalOperator>> &stage_roots,
                                      vector<int8_t> &stage_memo) {
	if (IsVolatile(op)) {
		return true;
	}
	switch (op.type) {
	case PhysicalOperatorType::COPY_TO_FILE:
	case PhysicalOperatorType::INSERT:
	case PhysicalOperatorType::UPDATE:
	case PhysicalOperatorType::DELETE_OPERATOR:
	case PhysicalOperatorType::CREATE_TABLE_AS:
	case PhysicalOperatorType::WINDOW:
	case PhysicalOperatorType::STREAMING_WINDOW:
	case PhysicalOperatorType::UNNEST:
		return true;
	case PhysicalOperatorType::TABLE_SCAN: {
		const auto &scan = op.Cast<PhysicalTableScan>();
		if (scan.table_filters && TableFilterSetCanThrow(*scan.table_filters)) {
			return true;
		}
		if (const auto source = TryGetExchangeSource(scan)) {
			return StageCanThrowOrSideEffect(source->exchange, stage_roots, stage_memo);
		}
		return false;
	}
	case PhysicalOperatorType::EXPRESSION_SCAN: {
		for (const auto &row : op.Cast<PhysicalExpressionScan>().expressions) {
			for (const auto &expr : row) {
				if (ExpressionCanThrow(*expr)) {
					return true;
				}
			}
		}
		break;
	}
	case PhysicalOperatorType::PROJECTION:
		for (const auto &expr : op.Cast<PhysicalProjection>().select_list) {
			if (ExpressionCanThrow(*expr)) {
				return true;
			}
		}
		break;
	case PhysicalOperatorType::FILTER:
		if (ExpressionCanThrow(*op.Cast<PhysicalFilter>().expression)) {
			return true;
		}
		break;
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN: {
		const auto &join = static_cast<const PhysicalComparisonJoin &>(op);
		// SINGLE join throws "More than one row returned by a subquery" on > 1 matching RHS rows.
		if (join.join_type == JoinType::SINGLE) {
			return true;
		}
		if (join.predicate && ExpressionCanThrow(*join.predicate)) {
			return true;
		}
		for (const auto &cond : join.conditions) {
			if (cond.IsComparison()) {
				if (ExpressionCanThrow(cond.GetLHS()) || ExpressionCanThrow(cond.GetRHS())) {
					return true;
				}
			} else if (ExpressionCanThrow(cond.GetJoinExpression())) {
				return true;
			}
		}
		break;
	}
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN: {
		const auto &join = op.Cast<PhysicalBlockwiseNLJoin>();
		if (join.join_type == JoinType::SINGLE || (join.condition && ExpressionCanThrow(*join.condition))) {
			return true;
		}
		break;
	}
	case PhysicalOperatorType::HASH_GROUP_BY: {
		const auto &agg = op.Cast<PhysicalHashAggregate>();
		for (const auto &g : agg.grouped_aggregate_data.groups) {
			if (ExpressionCanThrow(*g)) {
				return true;
			}
		}
		for (const auto &a : agg.grouped_aggregate_data.aggregates) {
			if (ExpressionCanThrow(*a)) {
				return true;
			}
		}
		break;
	}
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &agg = op.Cast<PhysicalPerfectHashAggregate>();
		for (const auto &g : agg.groups) {
			if (ExpressionCanThrow(*g)) {
				return true;
			}
		}
		for (const auto &a : agg.aggregates) {
			if (ExpressionCanThrow(*a)) {
				return true;
			}
		}
		break;
	}
	case PhysicalOperatorType::UNGROUPED_AGGREGATE: {
		const auto &agg = op.Cast<PhysicalUngroupedAggregate>();
		for (const auto &a : agg.aggregates) {
			if (ExpressionCanThrow(*a)) {
				return true;
			}
		}
		break;
	}
	case PhysicalOperatorType::ORDER_BY: {
		for (const auto &order : op.Cast<PhysicalOrder>().orders) {
			if (ExpressionCanThrow(*order.expression)) {
				return true;
			}
		}
		break;
	}
	case PhysicalOperatorType::TOP_N: {
		for (const auto &order : op.Cast<PhysicalTopN>().orders) {
			if (ExpressionCanThrow(*order.expression)) {
				return true;
			}
		}
		break;
	}
	case PhysicalOperatorType::LIMIT: {
		const auto &limit = op.Cast<PhysicalLimit>();
		if (limit.limit_val.Type() == LimitNodeType::EXPRESSION_VALUE ||
		    limit.limit_val.Type() == LimitNodeType::EXPRESSION_PERCENTAGE ||
		    limit.offset_val.Type() == LimitNodeType::EXPRESSION_VALUE ||
		    limit.offset_val.Type() == LimitNodeType::EXPRESSION_PERCENTAGE) {
			return true;
		}
		break;
	}
	case PhysicalOperatorType::STREAMING_LIMIT: {
		const auto &limit = op.Cast<PhysicalStreamingLimit>();
		if (limit.limit_val.Type() == LimitNodeType::EXPRESSION_VALUE ||
		    limit.limit_val.Type() == LimitNodeType::EXPRESSION_PERCENTAGE ||
		    limit.offset_val.Type() == LimitNodeType::EXPRESSION_VALUE ||
		    limit.offset_val.Type() == LimitNodeType::EXPRESSION_PERCENTAGE) {
			return true;
		}
		break;
	}
	case PhysicalOperatorType::EMPTY_RESULT:
	case PhysicalOperatorType::DUMMY_SCAN:
	case PhysicalOperatorType::COLUMN_DATA_SCAN:
	case PhysicalOperatorType::UNION:
	case PhysicalOperatorType::LIMITED_DISTINCT:
	case PhysicalOperatorType::SECURE_VIEW:
	case PhysicalOperatorType::CROSS_PRODUCT:
		break;
	default:
		return true;
	}
	for (const auto &child : op.children) {
		if (OperatorTreeCanThrowOrSideEffect(child.get(), stage_roots, stage_memo)) {
			return true;
		}
	}
	return false;
}

// Walks through trivial non-throwing row-wise wrappers to find a direct ExchangeSource child.
optional_idx DirectExchangeInput(const PhysicalOperator &op) {
	const PhysicalOperator *cur = &op;
	while ((cur->type == PhysicalOperatorType::PROJECTION || cur->type == PhysicalOperatorType::FILTER ||
	        cur->type == PhysicalOperatorType::SECURE_VIEW) &&
	       cur->children.size() == 1) {
		if (cur->type == PhysicalOperatorType::PROJECTION) {
			for (const auto &expr : cur->Cast<PhysicalProjection>().select_list) {
				if (ExpressionCanThrow(*expr)) {
					return optional_idx();
				}
			}
		} else if (cur->type == PhysicalOperatorType::FILTER) {
			if (ExpressionCanThrow(*cur->Cast<PhysicalFilter>().expression)) {
				return optional_idx();
			}
		}
		cur = &cur->children[0].get();
	}
	if (cur->type == PhysicalOperatorType::TABLE_SCAN) {
		if (const auto source = TryGetExchangeSource(cur->Cast<PhysicalTableScan>())) {
			return source->exchange;
		}
	}
	return optional_idx();
}

// Returns true if `op` is a 2-stage split partial aggregate exporting aggregate states (insensitive to input
// partitioning). Caller must verify `plan.stages[s].is_partial_aggregate` so 1-stage co-located SQL EXPORT_STATE
// aggregates are never misclassified as 2-stage partial aggregates.
bool IsPartialExportAggregate(const PhysicalOperator &op, bool stage_is_partial_aggregate) {
	if (!stage_is_partial_aggregate) {
		return false;
	}
	if (op.type == PhysicalOperatorType::UNGROUPED_AGGREGATE) {
		const auto &agg = op.Cast<PhysicalUngroupedAggregate>();
		return !agg.aggregates.empty() &&
		       std::all_of(agg.aggregates.begin(), agg.aggregates.end(), [](const unique_ptr<Expression> &e) {
			       return e->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
			              e->Cast<BoundAggregateExpression>().StateExportMode() ==
			                  AggregateStateExportMode::STATE_EXPORT;
		       });
	}
	if (op.type == PhysicalOperatorType::HASH_GROUP_BY) {
		const auto &agg = op.Cast<PhysicalHashAggregate>();
		const auto &aggrs = agg.grouped_aggregate_data.aggregates;
		return !aggrs.empty() && std::all_of(aggrs.begin(), aggrs.end(), [](const unique_ptr<Expression> &e) {
			return e->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
			       e->Cast<BoundAggregateExpression>().StateExportMode() == AggregateStateExportMode::STATE_EXPORT;
		});
	}
	return false;
}

// Computes stage reachability matrix: `reaches[a][b]` is true iff stage `b` is an ancestor of stage `a` in the DAG.
vector<vector<bool>> ComputeStageReachability(const DistributedPlan &plan) {
	const idx_t n = plan.stages.size();
	vector<vector<bool>> reaches(n, vector<bool>(n, false));
	// Stages are topologically sorted (input < stage.id).
	for (idx_t s = 0; s < n; s++) {
		reaches[s][s] = true;
		for (const auto input : plan.stages[s].input_exchanges) {
			if (input < n) {
				reaches[s][input] = true;
				for (idx_t anc = 0; anc < n; anc++) {
					if (reaches[input][anc]) {
						reaches[s][anc] = true;
					}
				}
			}
		}
	}
	return reaches;
}

void CountExchangeReferences(const PhysicalOperator &op, vector<idx_t> &ref_counts) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		if (const auto source = TryGetExchangeSource(op.Cast<PhysicalTableScan>())) {
			if (source->exchange < ref_counts.size()) {
				ref_counts[source->exchange]++;
			}
		}
	}
	for (const auto &child : op.children) {
		CountExchangeReferences(child.get(), ref_counts);
	}
}

void CheckEmptyJoinRules(const PhysicalOperator &op, const DistributedPlan &plan,
                         const vector<reference<PhysicalOperator>> &stage_roots, const vector<idx_t> &ref_counts,
                         const vector<vector<uint32_t>> &consumers, const vector<bool> &read_by_coord_root,
                         const vector<vector<bool>> &reaches, const unordered_set<uint32_t> &rf_producer_stages,
                         vector<int8_t> &unsafe_memo, vector<EmptyShortCircuitRule> &rules) {
	const auto push_unique_rule = [&](uint32_t trigger, uint32_t target) {
		for (const auto &existing : rules) {
			if (existing.trigger_stage == trigger && existing.target_stage == target) {
				return;
			}
		}
		rules.push_back({trigger, target});
	};
	const auto try_add_rule = [&](uint32_t trigger, uint32_t target) {
		if (trigger == target || trigger >= plan.stages.size() || target >= plan.stages.size()) {
			return;
		}
		if (plan.IsRunByCoordinator(target) || plan.exchanges[target].kind == ExchangeKind::MATERIALIZED ||
		    ref_counts[target] != 1) {
			return;
		}
		// Never cancel a stage or any transitive ancestor that produces a runtime filter (could stall another stage
		// waiting on that filter), or that reads from a CoordinatorStage (CoordinatorStageSink blocks the
		// Coordinator's main pipeline until every consumer opens and drains/closes it).
		for (uint32_t u = 0; u < plan.stages.size(); u++) {
			if (!reaches[target][u]) {
				continue;
			}
			if (rf_producer_stages.count(u) > 0 || plan.IsRunByCoordinator(u)) {
				return;
			}
		}
		// Stages must be DAG-independent.
		if (reaches[trigger][target] || reaches[target][trigger]) {
			return;
		}
		if (StageCanThrowOrSideEffect(target, stage_roots, unsafe_memo)) {
			return;
		}
		// Compute the exclusive safe ancestor closure of `target` in reverse topological order so transitive upstream
		// stages feeding only the cancelled subtree are also cancelled instead of stalling on credit or EXPLAIN
		// ANALYZE.
		unordered_set<uint32_t> cancelled;
		cancelled.insert(target);
		vector<uint32_t> to_cancel = {target};
		for (idx_t idx = target; idx > 0; idx--) {
			const auto u = NumericCast<uint32_t>(idx - 1);
			if (!reaches[target][u] || plan.IsRunByCoordinator(u) ||
			    plan.exchanges[u].kind == ExchangeKind::MATERIALIZED || read_by_coord_root[u] ||
			    rf_producer_stages.count(u) > 0 || reaches[trigger][u] || reaches[u][trigger]) {
				continue;
			}
			if (consumers[u].empty()) {
				continue;
			}
			const bool exclusive_to_cancelled = std::all_of(consumers[u].begin(), consumers[u].end(),
			                                                [&](uint32_t c) { return cancelled.count(c) > 0; });
			if (exclusive_to_cancelled) {
				cancelled.insert(u);
				to_cancel.push_back(u);
			}
		}
		for (const auto stage_id : to_cancel) {
			push_unique_rule(trigger, stage_id);
		}
	};

	if ((op.type == PhysicalOperatorType::HASH_JOIN || op.type == PhysicalOperatorType::NESTED_LOOP_JOIN ||
	     op.type == PhysicalOperatorType::PIECEWISE_MERGE_JOIN || op.type == PhysicalOperatorType::IE_JOIN ||
	     op.type == PhysicalOperatorType::BLOCKWISE_NL_JOIN) &&
	    op.children.size() == 2 && static_cast<const PhysicalJoin &>(op).EmptyResultIfRHSIsEmpty()) {
		const auto left_ex = DirectExchangeInput(op.children[0].get());
		const auto right_ex = DirectExchangeInput(op.children[1].get());
		if (left_ex.IsValid() && right_ex.IsValid()) {
			const auto left_id = NumericCast<uint32_t>(left_ex.GetIndex());
			const auto right_id = NumericCast<uint32_t>(right_ex.GetIndex());
			// Match single-node DuckDB's SinkFinalizeType::NO_OUTPUT_POSSIBLE: only the probe side (LHS) may be
			// short-circuited when the build side (RHS) finishes empty; RHS (and CROSS_PRODUCT) are always evaluated.
			try_add_rule(right_id, left_id);
		}
	}
	for (const auto &child : op.children) {
		CheckEmptyJoinRules(child.get(), plan, stage_roots, ref_counts, consumers, read_by_coord_root, reaches,
		                    rf_producer_stages, unsafe_memo, rules);
	}
}

// Walks from a Worker stage root down a single-child chain of partition-insensitive operators looking for an eligible
// adaptive PhysicalHashJoin directly over two symmetric REPARTITION ExchangeSources.
optional_ptr<const PhysicalHashJoin> FindUnconstrainedAdaptiveJoin(const PhysicalOperator &root,
                                                                   bool stage_is_partial_aggregate) {
	const PhysicalOperator *cur = &root;
	while (true) {
		if (cur->type == PhysicalOperatorType::HASH_JOIN) {
			return &cur->Cast<PhysicalHashJoin>();
		}
		if (cur->children.size() != 1) {
			return nullptr;
		}
		switch (cur->type) {
		case PhysicalOperatorType::PROJECTION:
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::SECURE_VIEW:
		case PhysicalOperatorType::TOP_N:
		case PhysicalOperatorType::LIMIT:
		case PhysicalOperatorType::STREAMING_LIMIT:
			cur = &cur->children[0].get();
			break;
		case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		case PhysicalOperatorType::HASH_GROUP_BY:
			// Only the stage root itself can be the partial half of a Fragmenter 2-stage split; a nested SQL
			// EXPORT_STATE aggregate below the root is 1-stage co-located and requires hash partitioning.
			if (cur != &root || !IsPartialExportAggregate(*cur, stage_is_partial_aggregate)) {
				return nullptr;
			}
			cur = &cur->children[0].get();
			break;
		default:
			return nullptr;
		}
	}
}

} // namespace

void PlanAQE(DistributedPlan &plan, const vector<reference<PhysicalOperator>> &stage_roots,
             PhysicalOperator &coordinator_root) {
	const idx_t stage_count = plan.stages.size();
	if (stage_count == 0) {
		return;
	}

	vector<idx_t> ref_counts(stage_count, 0);
	vector<vector<uint32_t>> consumers(stage_count);
	for (idx_t s = 0; s < stage_count; s++) {
		CountExchangeReferences(stage_roots[s].get(), ref_counts);
		for (const auto input : plan.stages[s].input_exchanges) {
			if (input < stage_count) {
				consumers[input].push_back(NumericCast<uint32_t>(s));
			}
		}
	}
	vector<idx_t> coord_root_refs(stage_count, 0);
	CountExchangeReferences(coordinator_root, coord_root_refs);
	vector<bool> read_by_coord_root(stage_count, false);
	for (idx_t s = 0; s < stage_count; s++) {
		ref_counts[s] += coord_root_refs[s];
		read_by_coord_root[s] = coord_root_refs[s] > 0;
	}

	const auto reaches = ComputeStageReachability(plan);

	unordered_set<uint32_t> rf_producer_stages;
	for (const auto &filter : plan.filters) {
		if (filter.stage.IsValid()) {
			rf_producer_stages.insert(NumericCast<uint32_t>(filter.stage.GetIndex()));
		}
	}

	// 1. Plan Empty-Build Short-Circuit rules across all Worker stages and the Coordinator root.
	vector<int8_t> unsafe_memo(stage_count, -1);
	for (idx_t s = 0; s < stage_count; s++) {
		CheckEmptyJoinRules(stage_roots[s].get(), plan, stage_roots, ref_counts, consumers, read_by_coord_root, reaches,
		                    rf_producer_stages, unsafe_memo, plan.short_circuit_rules);
	}
	CheckEmptyJoinRules(coordinator_root, plan, stage_roots, ref_counts, consumers, read_by_coord_root, reaches,
	                    rf_producer_stages, unsafe_memo, plan.short_circuit_rules);

	// 2. Plan Adaptive REPARTITION join pairs (Dynamic Shuffle->Broadcast + Hybrid Skew Join).
	if (plan.workers.size() < 2) {
		return;
	}
	unordered_set<uint32_t> paired_stages;
	for (idx_t s = 0; s < stage_count; s++) {
		if (plan.IsRunByCoordinator(NumericCast<uint32_t>(s)) || plan.stages[s].participants.size() < 2) {
			continue;
		}
		// Never break downstream MATERIALIZED hash-key assumptions on the consumer stage itself.
		if (plan.exchanges[s].kind == ExchangeKind::MATERIALIZED) {
			continue;
		}
		const auto join = FindUnconstrainedAdaptiveJoin(stage_roots[s].get(), plan.stages[s].is_partial_aggregate);
		if (!join || join->children.size() != 2) {
			continue;
		}
		const bool replicate_right = CanReplicate(join->join_type, JoinSide::RIGHT);
		const bool replicate_left = !replicate_right && CanReplicate(join->join_type, JoinSide::LEFT);
		if (!replicate_right && !replicate_left) {
			continue;
		}
		const auto left_ex = DirectExchangeInput(join->children[0].get());
		const auto right_ex = DirectExchangeInput(join->children[1].get());
		if (!left_ex.IsValid() || !right_ex.IsValid()) {
			continue;
		}
		// `build_id` is the replicable side (broadcast in BROADCAST_ALL / hot-replicated in HYBRID_SKEW);
		// `probe_id` is the preserved/local side (kept local in BROADCAST_ALL / hot-local in HYBRID_SKEW).
		const uint32_t build_id = NumericCast<uint32_t>(replicate_right ? right_ex.GetIndex() : left_ex.GetIndex());
		const uint32_t probe_id = NumericCast<uint32_t>(replicate_right ? left_ex.GetIndex() : right_ex.GetIndex());
		if (probe_id == build_id || paired_stages.count(probe_id) || paired_stages.count(build_id)) {
			continue;
		}
		if (ref_counts[probe_id] != 1 || ref_counts[build_id] != 1) {
			continue;
		}
		if (reaches[probe_id][build_id] || reaches[build_id][probe_id]) {
			continue;
		}
		auto &probe_ex = plan.exchanges[probe_id];
		auto &build_ex = plan.exchanges[build_id];
		const auto eligible_repart = [](const Exchange &ex) {
			return ex.kind == ExchangeKind::REPARTITION && !ex.ordered && !ex.spooled && !ex.adaptive_partial_agg &&
			       !ex.hash_columns.empty() && ex.producers.size() > 1 && ex.producers == ex.consumers;
		};
		if (!eligible_repart(probe_ex) || !eligible_repart(build_ex) || probe_ex.consumers != build_ex.consumers) {
			continue;
		}
		// Check runtime-filter wait dependencies in both directions:
		// - If the replicable (`build_id`) side waits for a RF from `s` or downstream of `probe_id`, skip pairing
		//   completely so `probe_id` buffering on AdaptiveRouteGate can never deadlock waiting for `build_id`.
		// - If `probe_id` waits for a RF from `s` or downstream of `build_id`, mark `probe_waits_for_build = true`
		//   so the Coordinator decides from build stats alone without waiting for probe stats.
		bool build_waits_for_probe = false;
		bool probe_waits_for_build = false;
		for (const auto &filter : plan.filters) {
			const bool from_s_or_build =
			    !filter.stage.IsValid() || filter.stage.GetIndex() == s || reaches[filter.stage.GetIndex()][build_id];
			const bool from_s_or_probe =
			    !filter.stage.IsValid() || filter.stage.GetIndex() == s || reaches[filter.stage.GetIndex()][probe_id];
			for (const auto &target : filter.targets) {
				if (target.stage >= stage_count) {
					continue;
				}
				if (from_s_or_probe && reaches[build_id][target.stage]) {
					build_waits_for_probe = true;
				}
				if (from_s_or_build && reaches[probe_id][target.stage]) {
					probe_waits_for_build = true;
				}
			}
		}
		if (build_waits_for_probe) {
			continue;
		}

		const auto pair_id = NumericCast<uint32_t>(plan.adaptive_join_pairs.size());
		build_ex.adaptive_role = AdaptiveRole::BUILD;
		build_ex.adaptive_pair_id = pair_id;
		probe_ex.adaptive_role = AdaptiveRole::PROBE;
		probe_ex.adaptive_pair_id = pair_id;
		paired_stages.insert(build_id);
		paired_stages.insert(probe_id);
		const double build_est_rows = static_cast<double>(stage_roots[build_id].get().estimated_cardinality);
		const double probe_est_rows = static_cast<double>(stage_roots[probe_id].get().estimated_cardinality);
		const double probe_est_bytes = EstimateBytes(stage_roots[probe_id].get());
		plan.adaptive_join_pairs.push_back(
		    {pair_id, build_id, probe_id, probe_waits_for_build, build_est_rows, probe_est_rows, probe_est_bytes});
	}
}

} // namespace duckskein
} // namespace duckdb
