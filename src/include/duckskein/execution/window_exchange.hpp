#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class BufferManager;
class ClientContext;
class Deserializer;
class Expression;
class Serializer;

namespace duckskein {

//===--------------------------------------------------------------------===//
// Class B: Unpartitioned Prefix / Ranking / Running-Aggregate Window Patch
//===--------------------------------------------------------------------===//

enum class WindowPatchKind : uint8_t {
	PASSTHROUGH = 0,
	ADD_PREFIX_ROWS = 1,
	ADD_PREFIX_GROUPS = 2,
	NTILE = 3,
	PERCENT_RANK = 4,
	CUME_DIST = 5,
	RUNNING_COUNT = 6,
	RUNNING_SUM = 7,
	RUNNING_MIN = 8,
	RUNNING_MAX = 9,
	RUNNING_AVG = 10
};

struct WindowPatchOp {
	WindowPatchKind kind = WindowPatchKind::PASSTHROUGH;
	idx_t stage_col = 0;
	idx_t stage_col_aux = 0;
	int64_t ntile_buckets = 0;

	void Serialize(Serializer &serializer) const;
	static WindowPatchOp Deserialize(Deserializer &deserializer);
};

struct WindowPatchSpec {
	bool enabled = false;
	vector<LogicalType> stage_types;
	idx_t input_column_count = 0;
	vector<WindowPatchOp> ops;

	void Validate(const vector<LogicalType> &exchange_types) const;
	void Serialize(Serializer &serializer) const;
	static WindowPatchSpec Deserialize(Deserializer &deserializer);
};

struct WindowSummaryData {
	idx_t row_count = 0;
	idx_t distinct_groups = 0;
	vector<Value> agg_totals;

	void Serialize(Serializer &serializer) const;
	static WindowSummaryData Deserialize(Deserializer &deserializer);
};

struct WindowPatchData {
	idx_t total_rows = 0;
	idx_t prefix_rows = 0;
	idx_t prefix_groups = 0;
	vector<Value> prefix_agg_values;

	void Validate(const WindowPatchSpec &spec, idx_t local_rows = 0) const;
	void Serialize(Serializer &serializer) const;
	static WindowPatchData Deserialize(Deserializer &deserializer);
};

// Returns whether `type` is supported for Class B running SUM patching.
bool IsSupportedWindowSumType(const LogicalType &type);
// Returns whether `type` is supported for Class B running MIN/MAX patching.
bool IsSupportedWindowMinMaxType(const LogicalType &type);

WindowSummaryData ExtractWindowSummary(const ColumnDataCollection &collection, const WindowPatchSpec &spec);
vector<WindowPatchData> ComputeWindowPatches(const WindowPatchSpec &spec, const vector<WindowSummaryData> &summaries);
unique_ptr<ColumnDataCollection> ApplyWindowPatch(const ColumnDataCollection &input,
                                                  const vector<LogicalType> &output_types, const WindowPatchSpec &spec,
                                                  const WindowPatchData &patch, BufferManager &buffer_manager);

//===--------------------------------------------------------------------===//
// Class C: Unpartitioned Sliding & Neighbor Window Boundary Halo
//===--------------------------------------------------------------------===//

constexpr idx_t MAX_HALO_FRAME_CHUNKS = 16384;
constexpr idx_t MAX_HALO_FRAME_BYTES = 64ULL * 1024ULL * 1024ULL;
constexpr idx_t MAX_HALO_TOTAL_CHUNKS = 65536;
constexpr idx_t MAX_HALO_TOTAL_BYTES = 2ULL * 1024ULL * 1024ULL * 1024ULL;

// Flushes a multi-frame halo batch before appending the next chunk whenever either the per-frame chunk cap or byte
// cap would be exceeded (guaranteeing every has_more=true frame is non-empty and wide single chunks travel alone).
inline bool ShouldFlushHaloBatch(idx_t batch_chunks, idx_t batch_bytes, idx_t next_chunk_bytes, idx_t max_batch_bytes) {
	return batch_chunks >= MAX_HALO_FRAME_CHUNKS ||
	       (batch_bytes > 0 &&
	        (next_chunk_bytes > max_batch_bytes || batch_bytes > max_batch_bytes - next_chunk_bytes));
}

// Checks cumulative halo chunk and byte quotas without unsigned subtraction underflow.
inline bool ExceedsHaloQuota(idx_t current_chunks, idx_t add_chunks, idx_t current_bytes, idx_t add_bytes,
                             idx_t max_bytes) {
	return current_chunks > MAX_HALO_TOTAL_CHUNKS || add_chunks > MAX_HALO_TOTAL_CHUNKS - current_chunks ||
	       current_bytes > max_bytes || add_bytes > max_bytes - current_bytes;
}

// Validates per-frame halo chunk counts, non-emptiness, and byte limits (a single unsplittable wide-row chunk may be
// up to `max_single_chunk_bytes`; multi-chunk batches remain bounded by `max_multi_chunk_bytes`).
void ValidateHaloFrameChunks(const vector<string> &first, const vector<string> &second, const char *label,
                             idx_t max_multi_chunk_bytes = MAX_HALO_FRAME_BYTES,
                             idx_t max_single_chunk_bytes = MAX_HALO_TOTAL_BYTES);

struct WindowHaloSpec {
	bool enabled = false;
	vector<LogicalType> input_types;
	idx_t rows_preceding = 0;
	idx_t rows_following = 0;
	idx_t global_first_rows = 0;
	idx_t global_last_rows = 0;
	bool global_first_needs_trailing = false;
	bool has_range_halo = false;
	OrderType range_order_type = OrderType::ASCENDING;
	OrderByNullType range_null_order = OrderByNullType::NULLS_LAST;
	string range_order_expr;
	vector<string> range_leading_exprs;
	vector<string> range_trailing_exprs;

	void Validate(const vector<LogicalType> &exchange_types) const;
	void Serialize(Serializer &serializer) const;
	static WindowHaloSpec Deserialize(Deserializer &deserializer);
};

struct WindowHaloInfoData {
	idx_t row_count = 0;
	vector<string> head_chunks;
	vector<string> tail_chunks;
	bool has_non_null = false;
	string first_sort_key;
	string last_sort_key;
	bool has_need_leading = false;
	string need_leading_sort_key;
	bool has_need_trailing = false;
	string need_trailing_sort_key;

	void Serialize(Serializer &serializer) const;
	static WindowHaloInfoData Deserialize(Deserializer &deserializer);
};

struct WindowHaloRangeSliceRequest {
	idx_t target_producer_idx = 0;
	bool is_leading = false;
	bool has_min_key = false;
	string min_sort_key;
	bool has_max_key = false;
	string max_sort_key;

	void Serialize(Serializer &serializer) const;
	static WindowHaloRangeSliceRequest Deserialize(Deserializer &deserializer);
};

struct WindowHaloDelivery {
	vector<string> leading_chunks;
	vector<string> trailing_chunks;

	void Serialize(Serializer &serializer) const;
	static WindowHaloDelivery Deserialize(Deserializer &deserializer);
};

// Serializes/deserializes a bound expression using DuckDB's strict function serialization and validates all
// BoundReferenceExpression indices/types against `input_types`.
bool IsAllowedWindowRangeExpression(const Expression &expression, const vector<LogicalType> &input_types);
string EncodeWindowExpression(ClientContext &context, const Expression &expression);
unique_ptr<Expression> DecodeWindowExpression(ClientContext &context, const string &bytes,
                                              const vector<LogicalType> &input_types);

WindowHaloInfoData ExtractWindowHaloInfo(ClientContext &context, const ColumnDataCollection &collection,
                                         const WindowHaloSpec &spec, Allocator &allocator, bool compressed = true);

// Resolves multi-hop row-count / global-first / global-last halos for a single target producer from decoded
// BufferManager-backed head/tail collections, or for all producers [0..P-1].
WindowHaloDelivery ComputeRowHaloDelivery(const WindowHaloSpec &spec, idx_t target, const vector<idx_t> &row_counts,
                                          const vector<unique_ptr<ColumnDataCollection>> &heads,
                                          const vector<unique_ptr<ColumnDataCollection>> &tails, Allocator &allocator,
                                          bool compressed = true);
vector<WindowHaloDelivery> ComputeRowHaloDeliveries(const WindowHaloSpec &spec, const vector<WindowHaloInfoData> &infos,
                                                    Allocator &allocator, bool compressed = true);

// Computes per-source range slice requests across all producers [0..P-1].
vector<vector<WindowHaloRangeSliceRequest>> ComputeRangeHaloRequests(const WindowHaloSpec &spec,
                                                                     const vector<WindowHaloInfoData> &infos);

// Extracts sorted chunks matching one or more range slice requests from `collection`, sharing decoded expressions
// and valid-range bounds across all requests.
vector<vector<string>> ExtractRangeHaloSlices(ClientContext &context, const ColumnDataCollection &collection,
                                              const WindowHaloSpec &spec,
                                              const vector<WindowHaloRangeSliceRequest> &requests, Allocator &allocator,
                                              bool compressed = true);
vector<string> ExtractRangeHaloSlice(ClientContext &context, const ColumnDataCollection &collection,
                                     const WindowHaloSpec &spec, const WindowHaloRangeSliceRequest &request,
                                     Allocator &allocator, bool compressed = true);

// Concatenates [leading (is_local=false), local_rows (is_local=true), trailing (is_local=false)] with a monotonic
// BIGINT `row_seq` tie-breaker column preserving exact Stage S2 order across halos.
unique_ptr<ColumnDataCollection> AssembleWindowHaloCollection(const ColumnDataCollection &local_rows,
                                                              const ColumnDataCollection &leading_rows,
                                                              const ColumnDataCollection &trailing_rows,
                                                              const vector<LogicalType> &output_types,
                                                              BufferManager &buffer_manager);
unique_ptr<ColumnDataCollection> AssembleWindowHaloCollection(const ColumnDataCollection &local_rows,
                                                              const WindowHaloDelivery &delivery,
                                                              const vector<LogicalType> &output_types,
                                                              BufferManager &buffer_manager);

} // namespace duckskein
} // namespace duckdb
