#pragma once

#include "duckdb/optimizer/join_order/join_order_search.hpp"
#include "duckskein/planning/cost_model.hpp"

namespace duckdb {
class ClientContext;
class LogicalOperator;

namespace duckskein {

// Orders the joins of a statement for a cluster. It enumerates the same join trees as DuckDB, but their cost also
// counts the bytes that nodes send to each other using the unified DistributedCostModel.
unique_ptr<JoinOrderSearch> MakeJoinOrderSearch(ClientContext &context, const LogicalOperator &statement,
                                                const DistributedCostModel &cost_model);

} // namespace duckskein
} // namespace duckdb
