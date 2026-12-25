#pragma once

#include "duckdb/optimizer/join_order/join_order_search.hpp"

namespace duckdb {
class ClientContext;
class LogicalOperator;

namespace duckskein {

// Orders the joins of a statement for a cluster. It enumerates the same join trees as DuckDB, but their cost also
// counts the bytes that nodes send to each other. How the rows of a join get together is chosen as the Fragmenter does
// it later.
unique_ptr<JoinOrderSearch> MakeJoinOrderSearch(ClientContext &context, const LogicalOperator &statement,
                                                idx_t worker_count, double max_broadcast_bytes);

} // namespace duckskein
} // namespace duckdb
