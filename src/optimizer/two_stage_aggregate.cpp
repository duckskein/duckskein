#include "duckskein/optimizer/two_stage_aggregate.hpp"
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
	       aggregate.StateExportMode() == AggregateStateExportMode::NONE && function.HasStateCombineCallback() &&
	       function.HasGetStateTypeCallback();
}

// The states of list and median hold all input values. So does the one string of string_agg, which depends on the order
// of the rows, unlike the string of min and max.
bool IsSmallState(const BoundAggregateFunction &function, const LogicalType &state_type) {
	const bool one_string_at_most = function.GetOrderDependent() == AggregateOrderDependent::NOT_ORDER_DEPENDENT;
	return !TypeVisitor::Contains(state_type, [&](const LogicalType &type) {
		if (type.InternalType() == PhysicalType::STRUCT) {
			return false; // its fields are visited too
		}
		return type.IsNested() || (!one_string_at_most && !TypeIsConstantSize(type.InternalType()));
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
		auto export_state = ExportAggregateFunction::Bind(std::move(copy));
		const auto state_type = export_state->GetReturnType();
		if (!IsSmallState(aggregate.Function(), state_type)) {
			return false;
		}
		result.export_states.push_back(std::move(export_state));
		result.combine_states.push_back(FunctionBinder(context).BindAggregateFunction(
		    GetBuiltinAggregateFunction(context, CombineAggrFun::Name, {state_type}), next_column(state_type)));
		result.results.push_back(BindBuiltinScalarExpression(context, FinalizeFun::Name, next_column(state_type)));
		if (result.results.back()->GetReturnType() != aggregate.GetReturnType()) {
			return false;
		}
		result.types.push_back(state_type);
	}
	return true;
}

} // namespace duckskein
} // namespace duckdb
