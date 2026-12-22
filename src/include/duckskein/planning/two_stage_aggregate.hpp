#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {
class ClientContext;

namespace duckskein {

// An aggregation in two stages: every Worker exports the aggregate states of the groups in its rows, and the owner of
// a group combines the states and finalizes them.
struct TwoStageAggregate {
	// The columns of both stages: the groups, then one state per aggregate.
	vector<LogicalType> types;
	// The aggregates of the first stage, over the input of the original aggregate.
	vector<unique_ptr<Expression>> export_states;
	// The groups and the aggregates of the second stage, over the columns of the first one.
	vector<unique_ptr<Expression>> groups;
	vector<unique_ptr<Expression>> combine_states;
	// The columns of the original aggregate, over the columns of the second stage.
	vector<unique_ptr<Expression>> results;
};

// Returns false if an aggregate needs all rows of a group at once, or if its states would be no smaller than the rows.
// `filter_columns` are the input columns of FILTER clauses, which a hash aggregate replaces in its expressions.
bool TrySplitAggregate(ClientContext &context, const vector<unique_ptr<Expression>> &groups,
                       const vector<unique_ptr<Expression>> &aggregates,
                       const reference_map_t<const Expression, size_t> &filter_columns, TwoStageAggregate &result);

} // namespace duckskein
} // namespace duckdb
