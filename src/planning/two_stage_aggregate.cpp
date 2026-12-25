#include "duckskein/planning/two_stage_aggregate.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/generic_common.hpp"
#include "duckdb/function/scalar/system_functions.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {
namespace duckskein {

namespace {

bool CanExportState(const BoundAggregateExpression &aggregate) {
	const auto &function = aggregate.Function();
	return !aggregate.IsDistinct() && !aggregate.GetOrderBys() && !FunctionBinder::IsSortedAggregate(function) &&
	       function.HasStateCombineCallback() && function.HasGetStateTypeCallback();
}

// Whether the states of a function are worth sending in place of its input rows
bool IsSmallState(const BoundAggregateFunction &function, const LogicalType &state_type, bool has_groups) {
	static const case_insensitive_set_t CONCATENATIONS = {"string_agg", "group_concat", "listagg"};
	static const case_insensitive_set_t SKETCHES = {"approx_count_distinct", "approx_quantile", "approx_top_k"};
	const auto &name = function.GetName().GetIdentifierName();
	if (CONCATENATIONS.count(name)) {
		return false;
	}
	if (SKETCHES.count(name)) {
		// Its size is limited, but it is some KiB for every group.
		return !has_groups;
	}
	// The other states with lists, such as those of list and median, hold all input values.
	return !TypeVisitor::Contains(state_type, [&](const LogicalType &type) {
		return type.IsNested() && type.InternalType() != PhysicalType::STRUCT;
	});
}

} // namespace

bool TrySplitAggregate(ClientContext &context, const vector<unique_ptr<Expression>> &groups,
                       const vector<unique_ptr<Expression>> &aggregates,
                       const reference_map_t<const Expression, size_t> &filter_columns, TwoStageAggregate &result) {
	const auto next_column = [&](const LogicalType &type) {
		vector<unique_ptr<Expression>> column;
		column.push_back(make_uniq<BoundReferenceExpression>(type, result.types.size()));
		return column;
	};
	for (const auto &group : groups) {
		const auto &type = group->GetReturnType();
		result.groups.push_back(std::move(next_column(type)[0]));
		result.results.push_back(std::move(next_column(type)[0]));
		result.types.push_back(type);
	}
	for (const auto &expression : aggregates) {
		const auto &aggregate = expression->Cast<BoundAggregateExpression>();
		if (!CanExportState(aggregate)) {
			return false;
		}
		auto copy = unique_ptr_cast<Expression, BoundAggregateExpression>(aggregate.Copy());
		if (aggregate.GetFilter()) {
			const auto filter_column = filter_columns.find(*aggregate.GetFilter());
			if (filter_column != filter_columns.end()) {
				copy->GetFilterMutable()->Cast<BoundReferenceExpression>().IndexMutable() = filter_column->second;
			}
		}
		// DuckDB aggregates twice itself in some plans, such as those with grouping sets. The first time, the result is
		// the state.
		const bool returns_state = aggregate.StateExportMode() == AggregateStateExportMode::STATE_EXPORT;
		auto export_state = returns_state ? std::move(copy) : ExportAggregateFunction::Bind(std::move(copy));
		const auto state_type = export_state->GetReturnType();
		if (!IsSmallState(aggregate.Function(), state_type, !groups.empty())) {
			return false;
		}
		result.export_states.push_back(std::move(export_state));
		result.combine_states.push_back(FunctionBinder(context).BindAggregateFunction(
		    GetBuiltinAggregateFunction(context, CombineAggrFun::Name, {state_type}), next_column(state_type)));
		result.results.push_back(
		    returns_state ? std::move(next_column(state_type)[0])
		                  : BindBuiltinScalarExpression(context, FinalizeFun::Name, next_column(state_type)));
		if (result.results.back()->GetReturnType() != aggregate.GetReturnType()) {
			return false;
		}
		result.types.push_back(state_type);
	}
	return true;
}

} // namespace duckskein
} // namespace duckdb
