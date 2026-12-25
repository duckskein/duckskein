#pragma once

#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/function/function.hpp"

#include <functional>

namespace duckdb {
class ClientContext;
class Expression;
class LogicalOperator;
class PhysicalHashJoin;
class PhysicalOperator;
class PhysicalTableScan;
class Serializer;

namespace duckskein {

// What cutting a plan into stages needs to know about the operators of DuckDB.

// The table scans and the hash joins of a plan in depth-first order. Runtime filters refer to them by their numbers in
// this order.
void CollectTableScans(PhysicalOperator &op, vector<reference<PhysicalTableScan>> &scans);
void CollectHashJoins(PhysicalOperator &op, vector<reference<PhysicalHashJoin>> &joins);

// Returns why a Worker cannot run `op`, or an empty string if it can. Does not look at its children.
string FindWorkerObstacle(ClientContext &context, const PhysicalOperator &op);

// Returns why a Worker cannot evaluate the expressions attached directly to `op`, or an empty string if it can.
string FindExpressionObstacle(ClientContext &context, const PhysicalOperator &op);

// Returns why a Worker cannot evaluate `expression`, or an empty string if it can.
string FindExpressionObstacle(ClientContext &context, const Expression &expression);

// Whether a function name depends on Coordinator-local session state and must not execute on Workers.
bool IsSessionFunction(const string &name);

// Returns true if the given serialization callback emits a non-null `encryption_config` property.
bool HasSerializedEncryptionConfig(const std::function<void(Serializer &)> &serialize_fn);

// Summary of Parquet reader options extracted from a serialized `ReadSingleParquetFileData` payload.
struct SerializedParquetOptions {
	bool has_encryption = false;
	bool has_projection_expressions = false;
	bool variant_legacy_encoding = false;
	named_argument_map_t named_parameters;
};

// Inspects serialized `ReadSingleParquetFileData` properties without allocating output buffers.
SerializedParquetOptions InspectSerializedParquetOptions(const std::function<void(Serializer &)> &serialize_fn);

// Whether `op` can give another result when it runs again on the same rows.
bool IsVolatile(const PhysicalOperator &op);

// Whether the result depends on the order in which `op` gets the rows of a child. `order_matters` tells whether it
// depends on the order of the rows of `op` itself.
bool NeedsOrderedInput(const PhysicalOperator &op, idx_t child, bool order_matters);

// Whether `op` scans files, which every Worker can read
bool ReadsFiles(const LogicalOperator &op);

// Returns the input column that has the same values as the expression, or an invalid index if there is none. It can
// have a smaller type of integers.
optional_idx GetSourceColumn(const Expression &expression);

// Whether two columns with equal values go to the same consumer when their rows are repartitioned. See ExchangeSink.
bool HashAlike(const LogicalType &left, const LogicalType &right);
// Whether a column of `type` is cast to BIGINT before hashing so integer types of different widths hash alike.
bool NeedsWidenedHash(const LogicalType &type);
// Maps a DuckDB row hash to one of `consumer_count` consumers. Shared between ExchangeSink and partition-aligned scans.
idx_t SelectPartitionConsumer(hash_t hash, idx_t consumer_count);
// Whether every value of the integer type `from` exists in the integer type `to`
bool IsNarrowerInteger(const LogicalType &from, const LogicalType &to);

// The likely size of a value, and of the output of `op`
double EstimateValueBytes(const LogicalType &type);
double EstimateBytes(const PhysicalOperator &op);

// What it costs to bring the rows of a join together. Both the search for the join order and the Fragmenter decide by
// these costs. The unit is the time that a Worker needs for its share of joining one row.
double CostOfMoving(double bytes);
// Every Worker gets all rows, and has to build a hash table of all of them instead of its share.
double CostOfCopying(double rows, double bytes, idx_t worker_count);
// Above this size, every Worker gets its share of both sides of a join instead of a copy of one side. Without equal
// keys, there are no shares: then the copies still are better than a join of all rows by the Coordinator alone.
double MaxBroadcastBytes(ClientContext &context);

enum class JoinSide : uint8_t { LEFT, RIGHT };

// Whether a join gives each row of its result once if every participant has all rows of `side`, and the rows of the
// other side are divided between them. The columns of the other side are then never padded with NULL.
bool CanReplicate(JoinType type, JoinSide side);

// Whether the result of a join has the rows of `side` that match nothing.
bool KeepsUnmatchedRows(JoinType type, JoinSide side);

// Where an output column of a hash join comes from, or an invalid index if it is not a copy of an input column.
struct JoinColumn {
	JoinSide side = JoinSide::LEFT;
	optional_idx column;
};
JoinColumn GetJoinColumn(const PhysicalHashJoin &join, idx_t output_column);

} // namespace duckskein
} // namespace duckdb
