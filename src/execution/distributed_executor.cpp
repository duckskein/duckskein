#include "duckskein/execution/distributed_executor.hpp"

#include "duckskein/common/wire_utils.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/enums/physical_operator_type.hpp"
#include "duckdb/common/enums/pipeline_dependency_mode.hpp"
#include "duckdb/common/enums/set_scope.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/sealed_file_list.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/join/physical_delim_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/join/physical_left_delim_join.hpp"
#include "duckdb/execution/operator/join/physical_right_delim_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/projection/physical_unnest.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/execution/operator/set/physical_recursive_cte.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parallel/pipeline_graph_view.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/core_seam_manifest.hpp"
#include "duckskein/error.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"
#include "duckskein/execution/exchange_hub.hpp"
#include "duckskein/filter/runtime_filter.hpp"
#include "duckskein/interface/explain_snapshot.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/network/worker_rpc.hpp"
#include "duckskein/optimizer/distributed_optimizer.hpp"
#include "duckskein/optimizer/hypergraph_join_order.hpp"
#include "duckskein/plan_ir/plan_envelope.hpp"
#include "duckskein/provider/parallel_writer.hpp"
#include "duckskein/provider/scan_files.hpp"
#include "duckskein/provider/write_coordinator.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <set>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {
namespace duckskein {

namespace {

static constexpr const char *COORDINATOR_ENDPOINT_PLACEHOLDER = "COORDINATOR";
static constexpr uint32_t SPOOL_PARTITION_STRIDE = 100000U;
static constexpr idx_t REPLICATED_SCAN_ROW_THRESHOLD = 1000ULL;
static constexpr idx_t BROADCAST_BUILD_ROW_THRESHOLD = 10000ULL;
static constexpr uint64_t RUNTIME_FILTER_MAX_BLOOM_NDV = 500000ULL;
static constexpr uint32_t RUNTIME_FILTER_IN_SET_LIMIT = 1024U;
static constexpr uint32_t RUNTIME_FILTER_WAIT_TIMEOUT_MS = 5000U;
static constexpr uint64_t ADAPTIVE_BYPASS_MIN_ROWS = 16384ULL;
static constexpr const char *WORKER_OPT_COUNTER_KEY = "duckskein_worker_optimizer_counter";
static constexpr const char *STAGE_CHECKPOINT_KEY = "duckskein_stage_worker_checkpoint";

uint32_t MakeSpoolSegmentPartitionKey(uint32_t target_partition_id, uint32_t producer_partition) {
	return target_partition_id * SPOOL_PARTITION_STRIDE + producer_partition;
}

string GenerateDistributedQueryId() {
	static std::atomic<uint64_t> query_seq {0};
	const uint64_t seq = query_seq.fetch_add(1, std::memory_order_relaxed) + 1;
	const int64_t ts = Timestamp::GetCurrentTimestamp().value;
	return StringUtil::Format("dskq_%lld_%llu", static_cast<long long>(ts), static_cast<unsigned long long>(seq));
}

// Per-ClientContext counter attached on Workers to prove zero optimizer invocations during direct plan starts.
class WorkerOptimizerCountState : public ClientContextState {
public:
	std::atomic<uint64_t> invocations {0};
};

// Core Seam #2 checkpoint enforcing expected_pipeline_graph_digest before any Worker task executes.
class StageWorkerCheckpointState : public ClientContextState {
public:
	explicit StageWorkerCheckpointState(string expected_digest_p) : expected_digest(std::move(expected_digest_p)) {
	}

	PipelineBuildCheckpointAction OnPipelinesBuilt(ClientContext &, const PipelineGraphView &view) override {
		pipelines_built.fetch_add(1, std::memory_order_relaxed);
		actual_digest = view.ComputeDigest();
		if (!expected_digest.empty() && actual_digest != expected_digest) {
			digest_mismatched.store(true, std::memory_order_release);
			return PipelineBuildCheckpointAction::STOP;
		}
		return PipelineBuildCheckpointAction::CONTINUE;
	}

	string expected_digest;
	string actual_digest;
	std::atomic<uint64_t> pipelines_built {0};
	std::atomic<bool> digest_mismatched {false};
};

// Per-DatabaseInstance holder for the live WorkerRpcServer started by LocalClusterManager hooks.
class WorkerRpcRuntimeState : public ObjectCacheEntry {
public:
	static constexpr const char *CACHE_KEY = "duckskein_worker_rpc_runtime";

	static string ObjectType() {
		return "duckskein_worker_rpc_runtime";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

	static shared_ptr<WorkerRpcRuntimeState> Get(DatabaseInstance &db) {
		return db.GetObjectCache().GetOrCreate<WorkerRpcRuntimeState>(CACHE_KEY);
	}

	~WorkerRpcRuntimeState() override {
		StopServer();
		JoinRetiredStoppers();
	}

	void JoinRetiredStoppers() {
		vector<std::thread> stoppers_to_join;
		{
			std::lock_guard<std::mutex> guard(server_mutex);
			stoppers_to_join.swap(retired_stoppers);
		}
		for (auto &t : stoppers_to_join) {
			if (t.joinable()) {
				t.join();
			}
		}
	}

	void StartServer(unique_ptr<WorkerRpcServer> new_server) {
		JoinRetiredStoppers();
		unique_ptr<WorkerRpcServer> old_server;
		{
			std::lock_guard<std::mutex> guard(server_mutex);
			old_server = std::move(server);
			server = std::move(new_server);
			if (server) {
				bound_endpoint = server->BoundEndpoint().canonical;
				server->Start();
			} else {
				bound_endpoint.clear();
			}
		}
		if (old_server) {
			old_server->Stop();
		}
	}

	void StopServer() {
		unique_ptr<WorkerRpcServer> local_server;
		{
			std::lock_guard<std::mutex> guard(server_mutex);
			local_server = std::move(server);
			bound_endpoint.clear();
			if (local_server && local_server->IsCurrentThreadConnectionWorker()) {
				// Offload Stop() when triggered from a HandleConnection worker thread (e.g. deferred drain release)
				// so the server joins this connection thread cleanly instead of self-joining (std::terminate).
				auto srv = std::shared_ptr<WorkerRpcServer>(local_server.release());
				retired_stoppers.emplace_back([srv]() { srv->Stop(); });
				return;
			}
		}
		JoinRetiredStoppers();
		if (local_server) {
			local_server->Stop();
		}
	}

	bool TryGetBoundEndpoint(string &out_endpoint) const {
		std::lock_guard<std::mutex> guard(server_mutex);
		if (!server || bound_endpoint.empty()) {
			return false;
		}
		out_endpoint = bound_endpoint;
		return true;
	}

	bool MarkExecutionRegistered() {
		return !execution_registered.exchange(true);
	}

	void RecordExecutionSummary(DistributedQueryExecutionSummary summary) {
		std::lock_guard<std::mutex> guard(summary_mutex);
		last_summary = std::move(summary);
		has_last_summary = true;
	}

	bool TryGetLastExecutionSummary(DistributedQueryExecutionSummary &out_summary) const {
		std::lock_guard<std::mutex> guard(summary_mutex);
		if (!has_last_summary) {
			return false;
		}
		out_summary = last_summary;
		return true;
	}

private:
	std::atomic<bool> execution_registered {false};
	mutable std::mutex server_mutex;
	unique_ptr<WorkerRpcServer> server;
	vector<std::thread> retired_stoppers;
	string bound_endpoint;
	mutable std::mutex summary_mutex;
	bool has_last_summary = false;
	DistributedQueryExecutionSummary last_summary;
};

//===--------------------------------------------------------------------===//
// PhysicalPlanFragmenter Helpers
//===--------------------------------------------------------------------===//

enum class SubtreeDist : uint8_t { LOCAL_ONLY = 0, PARTITIONED = 1, REPLICATED = 2, HASH_PARTITIONED = 3 };

bool IsPartitioned(SubtreeDist dist) {
	return dist == SubtreeDist::PARTITIONED || dist == SubtreeDist::HASH_PARTITIONED;
}

struct ScanSplitPlan {
	bool is_replicated = false;
	vector<shared_ptr<SealedFileList>> per_worker_lists;
};

// Deferred in-stage scan Runtime Filter created by a BROADCAST or co-partitioned join whose probe column traces to an
// in-stage PhysicalTableScan; resolved against deterministic DFS scan ordinals when the enclosing stage is emitted.
struct PendingScanRuntimeFilter {
	uint32_t build_stage_id = 0;
	uint32_t build_key_col = 0;
	const PhysicalTableScan *target_scan = nullptr;
	uint32_t scan_output_col_idx = 0;
	uint32_t bloom_num_blocks = 1024U;
	uint32_t in_set_limit = RUNTIME_FILTER_IN_SET_LIMIT;
	bool supports_min_max = true;
};

struct FragmentWalkResult {
	SubtreeDist dist = SubtreeDist::LOCAL_ONLY;
	vector<uint32_t> pending_input_exchanges;
	// Valid only when dist == SubtreeDist::HASH_PARTITIONED: output column indices hash-partitioned across W workers.
	vector<uint32_t> hash_key_cols;
	// Optional replacement operator allocated in PhysicalPlan arena when a rewrite wraps or replaces the visited node.
	optional_ptr<PhysicalOperator> replacement_op = nullptr;
	// Pending BROADCAST/co-partitioned scan Runtime Filters awaiting resolution in the enclosing EmitStage call.
	vector<PendingScanRuntimeFilter> pending_scan_filters;
};

enum class TracedColumnSourceKind : uint8_t { NONE = 0, EXCHANGE_SOURCE = 1, TABLE_SCAN = 2 };

struct TracedColumnSource {
	TracedColumnSourceKind kind = TracedColumnSourceKind::NONE;
	uint32_t exchange_id = 0;
	uint32_t exchange_col_idx = 0;
	const PhysicalTableScan *scan = nullptr;
	uint32_t scan_output_col_idx = 0;
};

// Returns true when build-side keys (RHS) can safely filter probe-side rows (LHS) without altering outer/anti/mark
// semantics.
bool IsRuntimeFilterAllowedBuildToProbe(JoinType jt) {
	return jt == JoinType::INNER || jt == JoinType::SEMI || jt == JoinType::RIGHT_SEMI || jt == JoinType::RIGHT;
}

// Traces output column `col_idx` of `root_op` down through row/key-preserving operators until reaching either an
// upstream ExchangeSourceScan or a multi-file PhysicalTableScan, never crossing NULL-padded outer-join sides or
// multi-grouping-set aggregates.
TracedColumnSource TraceColumnDownToSource(const PhysicalOperator &root_op, idx_t col_idx) {
	const PhysicalOperator *cur = &root_op;
	for (idx_t depth = 0; depth < 64 && cur != nullptr; depth++) {
		if (col_idx >= cur->types.size()) {
			return {};
		}
		switch (cur->type) {
		case PhysicalOperatorType::TABLE_SCAN: {
			const auto &scan = cur->Cast<PhysicalTableScan>();
			if (const auto *ex_bd = dynamic_cast<const ExchangeSourceBindData *>(scan.bind_data.get())) {
				TracedColumnSource res;
				res.kind = TracedColumnSourceKind::EXCHANGE_SOURCE;
				res.exchange_id = ex_bd->exchange_id;
				res.exchange_col_idx = static_cast<uint32_t>(col_idx);
				return res;
			}
			if (const auto *mbd = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get())) {
				if (mbd->file_list && mbd->file_list->GetTotalFileCount() >= 1 && scan.function.filter_pushdown) {
					TracedColumnSource res;
					res.kind = TracedColumnSourceKind::TABLE_SCAN;
					res.scan = &scan;
					res.scan_output_col_idx = static_cast<uint32_t>(col_idx);
					return res;
				}
			}
			return {};
		}
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::VERIFY_VECTOR: {
			if (cur->children.empty()) {
				return {};
			}
			cur = &cur->children[0].get();
			break;
		}
		case PhysicalOperatorType::PROJECTION: {
			const auto &proj = cur->Cast<PhysicalProjection>();
			if (proj.children.empty() || col_idx >= proj.select_list.size()) {
				return {};
			}
			const auto &expr = proj.select_list[col_idx];
			if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				return {};
			}
			col_idx = expr->Cast<BoundReferenceExpression>().Index();
			cur = &proj.children[0].get();
			break;
		}
		case PhysicalOperatorType::HASH_GROUP_BY: {
			const auto &agg = cur->Cast<PhysicalHashAggregate>();
			const auto &groups = agg.grouped_aggregate_data.groups;
			const bool single_full_grouping_set =
			    agg.grouping_sets.size() <= 1 &&
			    (agg.grouping_sets.empty() || agg.grouping_sets[0].size() == groups.size()) &&
			    agg.grouped_aggregate_data.grouping_functions.empty();
			if (!single_full_grouping_set || agg.children.empty() || col_idx >= groups.size()) {
				return {};
			}
			const auto &expr = groups[col_idx];
			if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				return {};
			}
			col_idx = expr->Cast<BoundReferenceExpression>().Index();
			cur = &agg.children[0].get();
			break;
		}
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
			const auto &agg = cur->Cast<PhysicalPerfectHashAggregate>();
			if (agg.children.empty() || col_idx >= agg.groups.size()) {
				return {};
			}
			const auto &expr = agg.groups[col_idx];
			if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				return {};
			}
			col_idx = expr->Cast<BoundReferenceExpression>().Index();
			cur = &agg.children[0].get();
			break;
		}
		case PhysicalOperatorType::HASH_JOIN: {
			const auto &join = cur->Cast<PhysicalHashJoin>();
			if (join.children.size() < 2) {
				return {};
			}
			const auto jt = join.join_type;
			const bool is_right_semi_anti = (jt == JoinType::RIGHT_SEMI || jt == JoinType::RIGHT_ANTI);
			const idx_t lhs_out_cnt = is_right_semi_anti ? 0 : join.lhs_output_columns.col_idxs.size();
			if (!is_right_semi_anti && col_idx < lhs_out_cnt) {
				// Never trace into LHS when LHS can be NULL-padded (RIGHT / FULL OUTER).
				if (jt != JoinType::INNER && jt != JoinType::LEFT && jt != JoinType::SEMI && jt != JoinType::ANTI &&
				    jt != JoinType::MARK && jt != JoinType::SINGLE) {
					return {};
				}
				const idx_t lhs_in_col = join.lhs_output_columns.col_idxs[col_idx];
				if (lhs_in_col >= join.children[0].get().types.size() ||
				    join.children[0].get().types[lhs_in_col] != join.types[col_idx]) {
					return {};
				}
				col_idx = lhs_in_col;
				cur = &join.children[0].get();
				break;
			}
			// Never trace into RHS unless RHS is un-padded and filtering RHS cannot manufacture unmatched LHS rows.
			if (jt != JoinType::INNER && jt != JoinType::RIGHT && jt != JoinType::RIGHT_SEMI &&
			    jt != JoinType::RIGHT_ANTI) {
				return {};
			}
			const idx_t rhs_pos = col_idx - lhs_out_cnt;
			if (rhs_pos >= join.rhs_output_columns.col_idxs.size()) {
				return {};
			}
			const idx_t layout_idx = join.rhs_output_columns.col_idxs[rhs_pos];
			idx_t rhs_in_col = DConstants::INVALID_INDEX;
			if (layout_idx < join.conditions.size()) {
				const auto &cond = join.conditions[layout_idx];
				if (cond.IsComparison() && cond.GetRHS().GetExpressionClass() == ExpressionClass::BOUND_REF) {
					rhs_in_col = cond.GetRHS().Cast<BoundReferenceExpression>().Index();
				}
			} else if (layout_idx >= join.condition_types.size()) {
				const idx_t payload_pos = layout_idx - join.condition_types.size();
				if (payload_pos < join.payload_columns.col_idxs.size()) {
					rhs_in_col = join.payload_columns.col_idxs[payload_pos];
				}
			}
			if (rhs_in_col == DConstants::INVALID_INDEX || rhs_in_col >= join.children[1].get().types.size() ||
			    join.children[1].get().types[rhs_in_col] != join.types[col_idx]) {
				return {};
			}
			col_idx = rhs_in_col;
			cur = &join.children[1].get();
			break;
		}
		default:
			return {};
		}
	}
	return {};
}

// Returns true if `scan` reads MultiFileReader's local-index virtual column `file_index`.
bool ScanUsesFileIndexVirtualColumn(const PhysicalTableScan &scan) {
	for (const auto &col : scan.column_ids) {
		if (col.HasPrimaryIndex() && col.GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) {
			return true;
		}
	}
	return false;
}

// Walks a unary chain of FILTER / PROJECTION / VERIFY_VECTOR to find the sole leaf PhysicalTableScan.
PhysicalTableScan *FindSingleLeafTableScan(PhysicalOperator &root, bool allow_filter) {
	PhysicalOperator *cur = &root;
	for (idx_t depth = 0; depth < 16 && cur != nullptr; depth++) {
		if (cur->type == PhysicalOperatorType::TABLE_SCAN) {
			return &cur->Cast<PhysicalTableScan>();
		}
		const bool unary_passthrough =
		    (cur->type == PhysicalOperatorType::PROJECTION || cur->type == PhysicalOperatorType::VERIFY_VECTOR ||
		     (allow_filter && cur->type == PhysicalOperatorType::FILTER));
		if (unary_passthrough && cur->children.size() == 1) {
			cur = &cur->children[0].get();
			continue;
		}
		return nullptr;
	}
	return nullptr;
}

// Rewrites `expr` (evaluated on `root`'s output) into a canonical expression referencing `expected_scan`'s
// ColumnIndex primary indices, inlining projections and SEMI-join LHS mappings down to `expected_scan`.
unique_ptr<Expression> InlineExpressionToScan(const Expression &expr, const PhysicalOperator &root,
                                              const PhysicalTableScan *expected_scan, idx_t depth = 0) {
	if (depth > 32) {
		return nullptr;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		const idx_t col_idx = expr.Cast<BoundReferenceExpression>().Index();
		if (col_idx >= root.types.size()) {
			return nullptr;
		}
		if (root.type == PhysicalOperatorType::TABLE_SCAN) {
			const auto &scan = root.Cast<PhysicalTableScan>();
			const idx_t col_id_pos =
			    scan.projection_ids.empty()
			        ? col_idx
			        : (col_idx < scan.projection_ids.size() ? scan.projection_ids[col_idx] : DConstants::INVALID_INDEX);
			if (&scan != expected_scan || col_id_pos >= scan.column_ids.size() ||
			    !scan.column_ids[col_id_pos].HasPrimaryIndex() || scan.column_ids[col_id_pos].HasChildren()) {
				return nullptr;
			}
			return make_uniq<BoundReferenceExpression>(
			    expr.GetReturnType(), static_cast<storage_t>(scan.column_ids[col_id_pos].GetPrimaryIndex()));
		}
		if ((root.type == PhysicalOperatorType::FILTER || root.type == PhysicalOperatorType::VERIFY_VECTOR) &&
		    root.children.size() == 1) {
			return InlineExpressionToScan(expr, root.children[0].get(), expected_scan, depth + 1);
		}
		if (root.type == PhysicalOperatorType::PROJECTION) {
			const auto &proj = root.Cast<PhysicalProjection>();
			if (proj.children.size() == 1 && col_idx < proj.select_list.size() && proj.select_list[col_idx]) {
				return InlineExpressionToScan(*proj.select_list[col_idx], proj.children[0].get(), expected_scan,
				                              depth + 1);
			}
		} else if (root.type == PhysicalOperatorType::HASH_JOIN) {
			const auto &join = root.Cast<PhysicalHashJoin>();
			if (join.join_type == JoinType::SEMI && join.children.size() == 2 &&
			    col_idx < join.lhs_output_columns.col_idxs.size()) {
				BoundReferenceExpression lhs_ref(expr.GetReturnType(),
				                                 static_cast<storage_t>(join.lhs_output_columns.col_idxs[col_idx]));
				return InlineExpressionToScan(lhs_ref, join.children[0].get(), expected_scan, depth + 1);
			}
		}
		return nullptr;
	}

	auto copy = expr.Copy();
	bool all_ok = (copy != nullptr);
	if (all_ok) {
		ExpressionIterator::EnumerateChildren(*copy, [&](unique_ptr<Expression> &child) {
			auto inlined = (all_ok && child) ? InlineExpressionToScan(*child, root, expected_scan, depth + 1) : nullptr;
			if (!inlined) {
				all_ok = false;
				return;
			}
			child = std::move(inlined);
		});
	}
	return all_ok ? std::move(copy) : nullptr;
}

bool IsFileIndexColumnPos(const PhysicalTableScan &scan, idx_t col_id_pos) {
	return col_id_pos >= scan.column_ids.size() ||
	       (scan.column_ids[col_id_pos].HasPrimaryIndex() &&
	        scan.column_ids[col_id_pos].GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX);
}

// Returns true if `expr` (evaluated on `root`'s output) references `MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX`
// on `expected_scan`, failing closed on unrecognized operators or excessive depth so per-worker SealedFileList
// re-indexing can never corrupt exposed or ordered `file_index` values.
bool ExpressionReferencesFileIndexOnScan(const Expression &expr, const PhysicalOperator &root,
                                         const PhysicalTableScan *expected_scan, idx_t depth = 0) {
	if (depth > 32) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		const idx_t col_idx = expr.Cast<BoundReferenceExpression>().Index();
		if (col_idx >= root.types.size()) {
			return true;
		}
		if (root.type == PhysicalOperatorType::TABLE_SCAN) {
			const auto &scan = root.Cast<PhysicalTableScan>();
			if (&scan != expected_scan) {
				return true;
			}
			const idx_t col_id_pos =
			    scan.projection_ids.empty()
			        ? col_idx
			        : (col_idx < scan.projection_ids.size() ? scan.projection_ids[col_idx] : DConstants::INVALID_INDEX);
			return IsFileIndexColumnPos(scan, col_id_pos);
		}
		if ((root.type == PhysicalOperatorType::FILTER || root.type == PhysicalOperatorType::VERIFY_VECTOR) &&
		    root.children.size() == 1) {
			return ExpressionReferencesFileIndexOnScan(expr, root.children[0].get(), expected_scan, depth + 1);
		}
		if (root.type == PhysicalOperatorType::PROJECTION) {
			const auto &proj = root.Cast<PhysicalProjection>();
			if (proj.children.size() == 1 && col_idx < proj.select_list.size() && proj.select_list[col_idx]) {
				return ExpressionReferencesFileIndexOnScan(*proj.select_list[col_idx], proj.children[0].get(),
				                                           expected_scan, depth + 1);
			}
			return true;
		}
		if (root.type == PhysicalOperatorType::HASH_JOIN) {
			const auto &join = root.Cast<PhysicalHashJoin>();
			if (join.join_type == JoinType::SEMI && join.children.size() == 2 &&
			    col_idx < join.lhs_output_columns.col_idxs.size()) {
				BoundReferenceExpression lhs_ref(expr.GetReturnType(),
				                                 static_cast<storage_t>(join.lhs_output_columns.col_idxs[col_idx]));
				return ExpressionReferencesFileIndexOnScan(lhs_ref, join.children[0].get(), expected_scan, depth + 1);
			}
			return true;
		}
		return true;
	}

	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!found && ExpressionReferencesFileIndexOnScan(child, root, expected_scan, depth + 1)) {
			found = true;
		}
	});
	return found;
}

bool TableFilterSetReferencesFileIndex(const TableFilterSet &filters, const PhysicalTableScan &scan) {
	for (const auto &entry : filters) {
		if (IsFileIndexColumnPos(scan, entry.GetIndex().GetIndex())) {
			return true;
		}
	}
	for (const auto &mc_filter : filters.GetMultiColumnFilters()) {
		if (!mc_filter || mc_filter->filter_type != TableFilterType::EXPRESSION_FILTER) {
			return true;
		}
		for (const auto &proj_idx : mc_filter->Cast<ExpressionFilter>().column_indexes) {
			if (IsFileIndexColumnPos(scan, proj_idx.GetIndex())) {
				return true;
			}
		}
	}
	return false;
}

// LateMaterializationHelper::CreateLHSGet mirrors key_scan's non-dynamic table_filters onto payload_scan wrapped in
// internal OptionalFilter (never user-callable). Reject any mandatory payload_scan filter, multi-column filter, or
// file_index filter so per-worker TopN on key_scan cannot drop rows before payload_scan filtering.
bool PayloadScanHasMandatoryFilter(const PhysicalTableScan &payload_scan) {
	if (!payload_scan.table_filters || !payload_scan.table_filters->HasFilters()) {
		return false;
	}
	if (payload_scan.table_filters->HasMultiColumnFilters() ||
	    TableFilterSetReferencesFileIndex(*payload_scan.table_filters, payload_scan)) {
		return true;
	}
	for (const auto &entry : *payload_scan.table_filters) {
		const auto &flt = entry.Filter();
		if (flt.filter_type != TableFilterType::EXPRESSION_FILTER || !ExpressionFilter::IsOptionalFilter(flt)) {
			return true;
		}
	}
	return false;
}

template <class PRED>
bool TableFilterSetMatchesExpr(const TableFilterSet &filters, PRED &&pred) {
	auto matches_filter = [&](const TableFilter &filter) {
		if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
			return false;
		}
		const auto &ef = filter.Cast<ExpressionFilter>();
		return ef.expr && pred(*ef.expr);
	};
	for (const auto &entry : filters) {
		if (matches_filter(entry.Filter())) {
			return true;
		}
	}
	for (const auto &mc_filter : filters.GetMultiColumnFilters()) {
		if (mc_filter && matches_filter(*mc_filter)) {
			return true;
		}
	}
	return false;
}

bool ExprListHasVolatile(const vector<unique_ptr<Expression>> &exprs) {
	for (const auto &expr : exprs) {
		if (expr && expr->IsVolatile()) {
			return true;
		}
	}
	return false;
}

bool PhysicalOperatorHasVolatileExpression(const PhysicalOperator &op) {
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN: {
		const auto &scan = op.Cast<PhysicalTableScan>();
		return scan.table_filters &&
		       TableFilterSetMatchesExpr(*scan.table_filters, [](const Expression &e) { return e.IsVolatile(); });
	}
	case PhysicalOperatorType::EXPRESSION_SCAN: {
		for (const auto &expr_list : op.Cast<PhysicalExpressionScan>().expressions) {
			if (ExprListHasVolatile(expr_list)) {
				return true;
			}
		}
		return false;
	}
	case PhysicalOperatorType::FILTER: {
		const auto &filter = op.Cast<PhysicalFilter>();
		return filter.expression && filter.expression->IsVolatile();
	}
	case PhysicalOperatorType::PROJECTION:
		return ExprListHasVolatile(op.Cast<PhysicalProjection>().select_list);
	case PhysicalOperatorType::UNNEST:
		return ExprListHasVolatile(op.Cast<PhysicalUnnest>().select_list);
	case PhysicalOperatorType::HASH_JOIN: {
		const auto &join = op.Cast<PhysicalHashJoin>();
		if (join.predicate && join.predicate->IsVolatile()) {
			return true;
		}
		for (const auto &cond : join.conditions) {
			const bool cond_vol = cond.IsComparison() ? (cond.GetLHS().IsVolatile() || cond.GetRHS().IsVolatile())
			                                          : cond.GetJoinExpression().IsVolatile();
			if (cond_vol) {
				return true;
			}
		}
		return false;
	}
	case PhysicalOperatorType::HASH_GROUP_BY: {
		const auto &data = op.Cast<PhysicalHashAggregate>().grouped_aggregate_data;
		return ExprListHasVolatile(data.groups) || ExprListHasVolatile(data.aggregates);
	}
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &agg = op.Cast<PhysicalPerfectHashAggregate>();
		return ExprListHasVolatile(agg.groups) || ExprListHasVolatile(agg.aggregates);
	}
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		return ExprListHasVolatile(op.Cast<PhysicalUngroupedAggregate>().aggregates);
	case PhysicalOperatorType::TOP_N: {
		for (const auto &ord : op.Cast<PhysicalTopN>().orders) {
			if (ord.expression && ord.expression->IsVolatile()) {
				return true;
			}
		}
		return false;
	}
	case PhysicalOperatorType::WINDOW:
		return ExprListHasVolatile(op.Cast<PhysicalWindow>().select_list);
	default:
		return false;
	}
}

bool IsStateMutatingOrSequenceFunctionName(const string &fn_name) {
	const string lower = StringUtil::Lower(fn_name);
	return lower == "nextval" || lower == "currval" || lower == "setval" || lower == "setseed" ||
	       lower == "current_query_id" || lower == "current_connection_id" || lower == "current_transaction_id" ||
	       lower == "txid_current";
}

bool ExpressionHasStateMutatingFunction(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    IsStateMutatingOrSequenceFunctionName(
	        expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName())) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!found && ExpressionHasStateMutatingFunction(child)) {
			found = true;
		}
	});
	return found;
}

bool IsNumericTypeForAvg(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
		return true;
	default:
		return false;
	}
}

unique_ptr<BoundAggregateExpression> TryBindSystemAggregate(ClientContext &context, const string &name,
                                                            vector<unique_ptr<Expression>> args,
                                                            unique_ptr<Expression> filter = nullptr) {
	try {
		auto &sys_catalog = Catalog::GetSystemCatalog(context);
		const QualifiedName qname(sys_catalog.GetName(), Identifier::DefaultSchema(), Identifier(name));
		auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(context, qname, OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			return nullptr;
		}
		vector<pair<Identifier, unique_ptr<Expression>>> bound_args;
		bound_args.reserve(args.size());
		for (auto &arg : args) {
			bound_args.emplace_back(Identifier(), std::move(arg));
		}
		ErrorData error;
		FunctionBinder binder(context);
		auto expr = binder.BindAggregateFunction(*entry, std::move(bound_args), error, std::move(filter),
		                                         AggregateType::NON_DISTINCT);
		if (!expr || error.HasError()) {
			return nullptr;
		}
		return expr;
	} catch (...) {
		return nullptr;
	}
}

unique_ptr<Expression> TryBindSystemScalar(ClientContext &context, const string &name,
                                           vector<unique_ptr<Expression>> args) {
	try {
		auto &sys_catalog = Catalog::GetSystemCatalog(context);
		const QualifiedName qname(sys_catalog.GetName(), Identifier::DefaultSchema(), Identifier(name));
		auto entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(context, qname, OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			return nullptr;
		}
		vector<pair<Identifier, unique_ptr<Expression>>> bound_args;
		bound_args.reserve(args.size());
		for (auto &arg : args) {
			bound_args.emplace_back(Identifier(), std::move(arg));
		}
		ErrorData error;
		FunctionBinder binder(context);
		auto expr = binder.BindScalarFunction(*entry, std::move(bound_args), error);
		if (!expr || error.HasError()) {
			return nullptr;
		}
		return expr;
	} catch (...) {
		return nullptr;
	}
}

bool HasOnlyBoundRefChildren(const BoundAggregateExpression &aggr) {
	for (const auto &child : aggr.GetChildren()) {
		if (!child || child->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return false;
		}
	}
	return true;
}

unique_ptr<Expression> BuildCoalesceZeroCountExpr(ClientContext &context, idx_t final_col_idx,
                                                  const LogicalType &final_col_type, const LogicalType &target_type) {
	auto col_ref = make_uniq<BoundReferenceExpression>(final_col_type, static_cast<storage_t>(final_col_idx));
	auto cast_col = BoundCastExpression::AddCastToType(context, std::move(col_ref), target_type);
	auto zero_val =
	    BoundCastExpression::AddCastToType(context, make_uniq<BoundConstantExpression>(Value::BIGINT(0)), target_type);
	if (!cast_col || cast_col->GetReturnType() != target_type || !zero_val ||
	    zero_val->GetReturnType() != target_type) {
		return nullptr;
	}
	auto coal = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, target_type);
	coal->GetChildrenMutable().push_back(std::move(cast_col));
	coal->GetChildrenMutable().push_back(std::move(zero_val));
	return std::move(coal);
}

unique_ptr<Expression> BuildAvgProjectionExpr(ClientContext &context, idx_t final_sum_col,
                                              const LogicalType &final_sum_type, idx_t final_cnt_col,
                                              const LogicalType &final_cnt_type) {
	auto cnt_non_null = BuildCoalesceZeroCountExpr(context, final_cnt_col, final_cnt_type, LogicalType::BIGINT);
	if (!cnt_non_null) {
		return nullptr;
	}

	vector<unique_ptr<Expression>> eq_args;
	eq_args.push_back(cnt_non_null->Copy());
	eq_args.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	auto when_zero = TryBindSystemScalar(context, "=", std::move(eq_args));
	if (!when_zero || when_zero->GetReturnType() != LogicalType::BOOLEAN) {
		return nullptr;
	}

	auto then_null = make_uniq<BoundConstantExpression>(Value(LogicalType::DOUBLE));

	auto sum_ref = make_uniq<BoundReferenceExpression>(final_sum_type, static_cast<storage_t>(final_sum_col));
	auto sum_dbl = BoundCastExpression::AddCastToType(context, std::move(sum_ref), LogicalType::DOUBLE);
	auto cnt_dbl = BoundCastExpression::AddCastToType(context, std::move(cnt_non_null), LogicalType::DOUBLE);
	if (!sum_dbl || sum_dbl->GetReturnType() != LogicalType::DOUBLE || !cnt_dbl ||
	    cnt_dbl->GetReturnType() != LogicalType::DOUBLE) {
		return nullptr;
	}

	vector<unique_ptr<Expression>> div_args;
	div_args.push_back(std::move(sum_dbl));
	div_args.push_back(std::move(cnt_dbl));
	auto else_div = TryBindSystemScalar(context, "/", std::move(div_args));
	if (!else_div || else_div->GetReturnType() != LogicalType::DOUBLE) {
		return nullptr;
	}

	auto case_expr = make_uniq<BoundCaseExpression>(std::move(when_zero), std::move(then_null), std::move(else_div));
	if (case_expr->GetReturnType() != LogicalType::DOUBLE) {
		return nullptr;
	}
	return std::move(case_expr);
}

// Remaps LHS input columns `left_keys` into PhysicalHashJoin output indices when LHS is never NULL-padded.
bool TryRemapJoinLeftKeys(const PhysicalHashJoin &join, const vector<uint32_t> &left_keys, vector<uint32_t> &out_keys) {
	out_keys.clear();
	if (left_keys.empty()) {
		return false;
	}
	switch (join.join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		break;
	default:
		return false;
	}

	out_keys.reserve(left_keys.size());
	for (uint32_t lk : left_keys) {
		bool found = false;
		for (idx_t j = 0; j < join.lhs_output_columns.col_idxs.size(); j++) {
			if (join.lhs_output_columns.col_idxs[j] == static_cast<idx_t>(lk) && j < join.types.size()) {
				out_keys.push_back(static_cast<uint32_t>(j));
				found = true;
				break;
			}
		}
		if (!found) {
			out_keys.clear();
			return false;
		}
	}
	return !out_keys.empty();
}

// Remaps RHS input columns `right_keys` into PhysicalHashJoin output indices when RHS is never NULL-padded.
bool TryRemapJoinRightKeys(const PhysicalHashJoin &join, const vector<uint32_t> &right_keys,
                           vector<uint32_t> &out_keys) {
	out_keys.clear();
	if (right_keys.empty()) {
		return false;
	}
	switch (join.join_type) {
	case JoinType::INNER:
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		break;
	default:
		return false;
	}

	const idx_t rhs_out_offset = (join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI)
	                                 ? 0
	                                 : join.lhs_output_columns.col_idxs.size();
	out_keys.reserve(right_keys.size());
	for (uint32_t rk : right_keys) {
		bool found = false;
		for (idx_t j = 0; j < join.rhs_output_columns.col_idxs.size(); j++) {
			const idx_t layout_idx = join.rhs_output_columns.col_idxs[j];
			idx_t rhs_input_col = DConstants::INVALID_INDEX;
			if (layout_idx < join.conditions.size()) {
				const auto &cond = join.conditions[layout_idx];
				if (cond.IsComparison() && cond.GetRHS().GetExpressionClass() == ExpressionClass::BOUND_REF) {
					rhs_input_col = cond.GetRHS().Cast<BoundReferenceExpression>().Index();
				}
			} else if (layout_idx >= join.condition_types.size()) {
				const idx_t payload_pos = layout_idx - join.condition_types.size();
				if (payload_pos < join.payload_columns.col_idxs.size()) {
					rhs_input_col = join.payload_columns.col_idxs[payload_pos];
				}
			}
			if (rhs_input_col == static_cast<idx_t>(rk) && rhs_out_offset + j < join.types.size()) {
				out_keys.push_back(static_cast<uint32_t>(rhs_out_offset + j));
				found = true;
				break;
			}
		}
		if (!found) {
			out_keys.clear();
			return false;
		}
	}
	return !out_keys.empty();
}

// Computes surviving output hash-partition key columns for a co-partitioned hash join.
vector<uint32_t> RemapHashJoinOutputKeys(const PhysicalHashJoin &join, const vector<uint32_t> &left_keys,
                                         const vector<uint32_t> &right_keys) {
	vector<uint32_t> out_keys;
	if (TryRemapJoinLeftKeys(join, left_keys, out_keys)) {
		return out_keys;
	}
	if (TryRemapJoinRightKeys(join, right_keys, out_keys)) {
		return out_keys;
	}
	return {};
}

// Returns true iff `child_res` is already HASH_PARTITIONED on a non-empty subset K of `group_keys`, remapping K
// into output group column indices 0..group_keys.size()-1.
bool TryRemapCoPartitionedGroupKeys(const FragmentWalkResult &child_res, const vector<uint32_t> &group_keys,
                                    vector<uint32_t> &out_hash_keys) {
	out_hash_keys.clear();
	if (child_res.dist != SubtreeDist::HASH_PARTITIONED || child_res.hash_key_cols.empty() || group_keys.empty()) {
		return false;
	}
	out_hash_keys.reserve(child_res.hash_key_cols.size());
	for (uint32_t k : child_res.hash_key_cols) {
		bool found = false;
		for (idx_t g = 0; g < group_keys.size(); g++) {
			if (group_keys[g] == k) {
				out_hash_keys.push_back(static_cast<uint32_t>(g));
				found = true;
				break;
			}
		}
		if (!found) {
			out_hash_keys.clear();
			return false;
		}
	}
	return !out_hash_keys.empty();
}

bool HasNonBinaryCollation(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return !StringType::GetCollation(type).empty();
	case LogicalTypeId::LIST:
		return HasNonBinaryCollation(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return HasNonBinaryCollation(ArrayType::GetChildType(type));
	case LogicalTypeId::STRUCT: {
		for (const auto &child : StructType::GetChildTypes(type)) {
			if (HasNonBinaryCollation(child.second)) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

// Describes the first operator that cannot be sent to a Worker, or returns an empty string if all of them can.
string FindOperatorWithoutCodec(const PhysicalOperator &op) {
	if (!PhysicalPlanCodec::HasCodec(op.type)) {
		return StringUtil::Format("operator %s cannot be sent to a Worker", PhysicalOperatorToString(op.type));
	}
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		const auto &function = op.Cast<PhysicalTableScan>().function;
		if (!function.HasSerializationCallbacks()) {
			return StringUtil::Format("table function %s cannot be sent to a Worker", function.GetName());
		}
	}
	string found;
	if (op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) {
		const auto &delim = op.Cast<PhysicalDelimJoin>();
		found = FindOperatorWithoutCodec(delim.join);
		if (found.empty()) {
			found = FindOperatorWithoutCodec(delim.distinct);
		}
	}
	for (idx_t i = 0; found.empty() && i < op.children.size(); i++) {
		found = FindOperatorWithoutCodec(op.children[i].get());
	}
	return found;
}

bool IsCodecSupportedSubtree(const PhysicalOperator &op) {
	return FindOperatorWithoutCodec(op).empty();
}

bool ContainsDistributableMultiFileScan(const PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		const auto &scan = op.Cast<PhysicalTableScan>();
		const auto *mbd = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
		if (mbd && mbd->file_list && mbd->file_list->GetTotalFileCount() >= 1 &&
		    scan.function.HasSerializationCallbacks()) {
			return true;
		}
	}
	if (op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) {
		const auto &delim = op.Cast<PhysicalDelimJoin>();
		if (ContainsDistributableMultiFileScan(delim.join)) {
			return true;
		}
	}
	for (const auto &child : op.children) {
		if (ContainsDistributableMultiFileScan(child.get())) {
			return true;
		}
	}
	return false;
}

void VisitFragmentOperators(PhysicalOperator &op, const std::function<void(PhysicalOperator &)> &visitor) {
	visitor(op);
	if (op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) {
		auto &delim = op.Cast<PhysicalDelimJoin>();
		VisitFragmentOperators(delim.join, visitor);
		VisitFragmentOperators(delim.distinct, visitor);
	}
	for (auto &child : op.children) {
		VisitFragmentOperators(child.get(), visitor);
	}
}

void VisitFragmentOperatorsConst(const PhysicalOperator &op,
                                 const std::function<void(const PhysicalOperator &)> &visitor) {
	visitor(op);
	if (op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) {
		const auto &delim = op.Cast<PhysicalDelimJoin>();
		VisitFragmentOperatorsConst(delim.join, visitor);
		VisitFragmentOperatorsConst(delim.distinct, visitor);
	}
	for (const auto &child : op.children) {
		VisitFragmentOperatorsConst(child.get(), visitor);
	}
}

// Collects all PhysicalTableScan nodes in deterministic pre-order DFS order (identical across Coordinator EmitStage and
// Worker plan restoration so `target_scan_ordinal` resolves 1-to-1 across processes).
void CollectStageTableScans(PhysicalOperator &root, vector<PhysicalTableScan *> &out_scans) {
	VisitFragmentOperators(root, [&](PhysicalOperator &node) {
		if (node.type == PhysicalOperatorType::TABLE_SCAN) {
			out_scans.push_back(&node.Cast<PhysicalTableScan>());
		}
	});
}

// Collects the (exchange_id, partition_id) pairs of the streamed exchanges that `root` reads.
void CollectInputChannels(PhysicalOperator &root, vector<std::pair<uint32_t, uint32_t>> &out_channels) {
	VisitFragmentOperators(root, [&](PhysicalOperator &node) {
		if (node.type != PhysicalOperatorType::TABLE_SCAN) {
			return;
		}
		auto *source = dynamic_cast<ExchangeSourceBindData *>(node.Cast<PhysicalTableScan>().bind_data.get());
		if (source && !source->use_shared_spool) {
			out_channels.emplace_back(source->exchange_id, source->partition_id);
		}
	});
}

void CollectStageTableScansConst(const PhysicalOperator &root, vector<const PhysicalTableScan *> &out_scans) {
	VisitFragmentOperatorsConst(root, [&](const PhysicalOperator &node) {
		if (node.type == PhysicalOperatorType::TABLE_SCAN) {
			out_scans.push_back(&node.Cast<PhysicalTableScan>());
		}
	});
}

// Removes cross-fragment dynamic filter links whose producer join or consumer scan lives outside `root`.
void SanitizeDynamicFiltersForFragment(PhysicalOperator &root) {
	std::unordered_set<const DynamicTableFilterSet *> fragment_scan_filters;
	std::unordered_set<const DynamicTableFilterSet *> fragment_join_filters;

	VisitFragmentOperators(root, [&](PhysicalOperator &op) {
		if (op.type == PhysicalOperatorType::TABLE_SCAN) {
			auto &scan = op.Cast<PhysicalTableScan>();
			if (scan.dynamic_filters) {
				fragment_scan_filters.insert(scan.dynamic_filters.get());
			}
		}
		if (auto *cmp_join = dynamic_cast<PhysicalComparisonJoin *>(&op)) {
			if (cmp_join->filter_pushdown) {
				for (const auto &probe : cmp_join->filter_pushdown->probe_info) {
					if (probe.dynamic_filters) {
						fragment_join_filters.insert(probe.dynamic_filters.get());
					}
				}
			}
		}
	});

	VisitFragmentOperators(root, [&](PhysicalOperator &op) {
		if (op.type == PhysicalOperatorType::TABLE_SCAN) {
			auto &scan = op.Cast<PhysicalTableScan>();
			if (scan.dynamic_filters &&
			    fragment_join_filters.find(scan.dynamic_filters.get()) == fragment_join_filters.end()) {
				scan.dynamic_filters.reset();
			}
		}
		if (auto *cmp_join = dynamic_cast<PhysicalComparisonJoin *>(&op)) {
			if (cmp_join->filter_pushdown) {
				auto &probes = cmp_join->filter_pushdown->probe_info;
				probes.erase(std::remove_if(probes.begin(), probes.end(),
				                            [&](const JoinFilterPushdownFilter &p) {
					                            return !p.dynamic_filters ||
					                                   fragment_scan_filters.find(p.dynamic_filters.get()) ==
					                                       fragment_scan_filters.end();
				                            }),
				             probes.end());
				if (probes.empty()) {
					cmp_join->filter_pushdown.reset();
				}
			}
		}
	});
}

string BuildPhysicalOutline(const PhysicalOperator &op, idx_t depth = 0) {
	if (depth >= 12) {
		return "...";
	}
	string name = PhysicalOperatorToString(op.type);
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		const auto &scan = op.Cast<PhysicalTableScan>();
		name += "[" + scan.function.GetName().GetIdentifierName() + "]";
	}
	if (op.children.empty()) {
		return name;
	}
	string out = name + "(";
	idx_t i = 0;
	for (const auto &child : op.children) {
		if (i > 0) {
			out += ", ";
		}
		out += BuildPhysicalOutline(child.get(), depth + 1);
		i++;
	}
	out += ")";
	return out;
}

vector<string> MakeSyntheticColumnNames(idx_t count) {
	vector<string> names;
	names.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		names.push_back(StringUtil::Format("col_%llu", static_cast<unsigned long long>(i)));
	}
	return names;
}

PhysicalPlanStartMetadata BuildStageMetadata(const string &label, const vector<LogicalType> &types,
                                             const vector<string> &names) {
	PhysicalPlanStartMetadata meta;
	meta.query_label = label;
	meta.statement_type = StatementType::SELECT_STATEMENT;
	meta.types = types;
	meta.names = (names.size() == types.size()) ? names : MakeSyntheticColumnNames(types.size());
	meta.collector_mode = PhysicalPlanCollectorMode::DEFAULT_UNORDERED;
	return meta;
}

PhysicalTableScan &CreateExchangeSourceScan(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
                                            idx_t estimated_cardinality, const string &query_id, uint32_t exchange_id,
                                            uint32_t partition_id, uint32_t producer_count, bool use_shared_spool,
                                            const string &spool_uri, bool ordered = false) {
	auto bind_data = make_uniq<ExchangeSourceBindData>();
	bind_data->query_id = query_id;
	bind_data->exchange_id = exchange_id;
	bind_data->partition_id = partition_id;
	bind_data->column_names = MakeSyntheticColumnNames(types.size());
	bind_data->column_types = types;
	bind_data->use_shared_spool = use_shared_spool;
	bind_data->spool_uri = spool_uri;
	bind_data->producer_count = producer_count;
	bind_data->ordered = ordered;

	vector<ColumnIndex> column_ids;
	column_ids.reserve(types.size());
	for (idx_t i = 0; i < types.size(); i++) {
		column_ids.emplace_back(i);
	}

	auto fn = CreateExchangeSourceTableFunction();
	BoundTableFunction bound_fn(fn);
	bound_fn.order_preservation_type = bind_data->OrderPreservation();
	auto names_copy = bind_data->column_names;
	auto types_copy = types;
	auto returned_types_copy = types;
	auto &scan = physical_plan
	                 .Make<PhysicalTableScan>(std::move(types_copy), std::move(bound_fn), std::move(bind_data),
	                                          std::move(returned_types_copy), std::move(column_ids), vector<idx_t> {},
	                                          std::move(names_copy), nullptr, estimated_cardinality,
	                                          ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {})
	                 .Cast<PhysicalTableScan>();
	return scan;
}

bool ExtractHashJoinEqualityKeys(const PhysicalHashJoin &join, const PhysicalOperator &left_op,
                                 const PhysicalOperator &right_op, vector<uint32_t> &out_left_keys,
                                 vector<uint32_t> &out_right_keys) {
	out_left_keys.clear();
	out_right_keys.clear();
	for (const auto &cond : join.conditions) {
		if (!cond.IsComparison()) {
			continue;
		}
		const auto cmp = cond.GetComparisonType();
		if (cmp != ExpressionType::COMPARE_EQUAL && cmp != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			continue;
		}
		const auto &lhs = cond.GetLHS();
		const auto &rhs = cond.GetRHS();
		if (lhs.GetExpressionClass() != ExpressionClass::BOUND_REF ||
		    rhs.GetExpressionClass() != ExpressionClass::BOUND_REF) {
			continue;
		}
		const idx_t l_idx = lhs.Cast<BoundReferenceExpression>().Index();
		const idx_t r_idx = rhs.Cast<BoundReferenceExpression>().Index();
		if (l_idx >= left_op.types.size() || r_idx >= right_op.types.size()) {
			continue;
		}
		if (left_op.types[l_idx] != right_op.types[r_idx]) {
			continue;
		}
		if (HasNonBinaryCollation(left_op.types[l_idx])) {
			continue;
		}
		out_left_keys.push_back(static_cast<uint32_t>(l_idx));
		out_right_keys.push_back(static_cast<uint32_t>(r_idx));
	}
	return !out_left_keys.empty();
}

bool ExtractGroupByKeyColumns(const vector<unique_ptr<Expression>> &groups, const PhysicalOperator &child_op,
                              vector<uint32_t> &out_keys) {
	out_keys.clear();
	if (groups.empty()) {
		return false;
	}
	for (const auto &expr : groups) {
		if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			out_keys.clear();
			return false;
		}
		const idx_t col_idx = expr->Cast<BoundReferenceExpression>().Index();
		if (col_idx >= child_op.types.size() || HasNonBinaryCollation(child_op.types[col_idx])) {
			out_keys.clear();
			return false;
		}
		out_keys.push_back(static_cast<uint32_t>(col_idx));
	}
	return !out_keys.empty();
}

class FragmenterContext {
public:
	FragmenterContext(ClientContext &context_p, PhysicalPlan &physical_plan_p, const string &query_id_p,
	                  const string &cluster_name_p, const vector<WorkerCandidate> &workers_p,
	                  const FrozenQuerySettings &frozen_settings_p, const GlobalWorkerSettings &worker_settings_p,
	                  bool use_shared_spool_p, const string &spool_uri_p)
	    : context(context_p), physical_plan(physical_plan_p), query_id(query_id_p), cluster_name(cluster_name_p),
	      workers(workers_p), frozen_settings(frozen_settings_p), worker_settings(worker_settings_p),
	      use_shared_spool(use_shared_spool_p), spool_uri(spool_uri_p),
	      worker_count(static_cast<uint32_t>(workers_p.size())) {
	}

	FragmentWalkResult WalkChild(PhysicalOperator &parent, idx_t child_idx) {
		auto res = Walk(parent.children[child_idx].get());
		if (res.replacement_op) {
			parent.children[child_idx] = *res.replacement_op;
			res.replacement_op = nullptr;
		}
		return res;
	}

	FragmentWalkResult Walk(PhysicalOperator &op) {
		const bool reads_files = ContainsDistributableMultiFileScan(op);
		auto result = WalkOperator(op);
		if (reads_files && result.dist == SubtreeDist::LOCAL_ONLY && stages.empty()) {
			KeepLocal(
			    StringUtil::Format("operator %s has no distributed algorithm", PhysicalOperatorToString(op.type)));
		}
		return result;
	}

	FragmentWalkResult WalkOperator(PhysicalOperator &op) {
		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN:
			return HandleTableScan(op.Cast<PhysicalTableScan>());
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::VERIFY_VECTOR:
			return HandleUnaryRowLocal(op, /*preserve_hash_keys=*/true);
		case PhysicalOperatorType::PROJECTION:
			return HandleProjection(op.Cast<PhysicalProjection>());
		case PhysicalOperatorType::UNNEST:
			return HandleUnaryRowLocal(op, /*preserve_hash_keys=*/false);
		case PhysicalOperatorType::HASH_JOIN:
			return HandleHashJoin(op.Cast<PhysicalHashJoin>());
		case PhysicalOperatorType::HASH_GROUP_BY:
			return HandleHashAggregate(op.Cast<PhysicalHashAggregate>());
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
			return HandlePerfectHashAggregate(op.Cast<PhysicalPerfectHashAggregate>());
		case PhysicalOperatorType::UNGROUPED_AGGREGATE:
			return HandleUngroupedAggregate(op.Cast<PhysicalUngroupedAggregate>());
		case PhysicalOperatorType::TOP_N:
			return HandleTopN(op.Cast<PhysicalTopN>());
		case PhysicalOperatorType::ORDER_BY:
			return HandleOrder(op.Cast<PhysicalOrder>());
		case PhysicalOperatorType::UNION:
			return HandleUnion(op);
		case PhysicalOperatorType::WINDOW:
			return HandleWindow(op.Cast<PhysicalWindow>());
		case PhysicalOperatorType::PARTITIONED_AGGREGATE:
			// PhysicalPartitionedAggregate requires source-provided hive partition_data on every batch;
			// never cut its child to __duckskein_exchange_source (leave subtree Coordinator-local intact).
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		case PhysicalOperatorType::LEFT_DELIM_JOIN:
			return HandleLeftDelimJoin(op.Cast<PhysicalLeftDelimJoin>());
		case PhysicalOperatorType::RIGHT_DELIM_JOIN:
			return HandleRightDelimJoin(op.Cast<PhysicalRightDelimJoin>());
		case PhysicalOperatorType::CTE:
			return HandleCTE(op.Cast<PhysicalCTE>());
		case PhysicalOperatorType::RECURSIVE_CTE:
		case PhysicalOperatorType::RECURSIVE_KEY_CTE:
			return HandleRecursiveCTE(op);
		case PhysicalOperatorType::COLUMN_DATA_SCAN: {
			const auto &col_scan = op.Cast<PhysicalColumnDataScan>();
			// Static in-memory collections (e.g. DuckDB IN-list semi-joins / VALUES) are immutable and replicate
			// cleanly onto Workers without Coordinator gathers; CTE/Delim/huge collections stay Coordinator-local.
			if (col_scan.collection && !col_scan.delim_index.IsValid() && !col_scan.cte_source &&
			    col_scan.collection->Count() <= BROADCAST_BUILD_ROW_THRESHOLD && CanCutOperator(op)) {
				return {SubtreeDist::REPLICATED, {}, {}};
			}
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		case PhysicalOperatorType::DUMMY_SCAN:
		case PhysicalOperatorType::EXPRESSION_SCAN:
		case PhysicalOperatorType::EMPTY_RESULT:
			if (CanCutOperator(op) && !PhysicalOperatorHasVolatileExpression(op)) {
				return {SubtreeDist::REPLICATED, {}, {}};
			}
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		case PhysicalOperatorType::DELIM_SCAN:
		case PhysicalOperatorType::CTE_SCAN:
		case PhysicalOperatorType::CHUNK_SCAN:
		case PhysicalOperatorType::RECURSIVE_CTE_SCAN:
		case PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN:
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		default:
			return HandleCoordinatorBoundary(op);
		}
	}

	uint32_t EmitStage(PhysicalOperator &stage_root, SubtreeDist stage_dist, StageOutputRoutingKind routing_kind,
	                   const vector<uint32_t> &hash_key_columns, const vector<uint32_t> &input_exchange_ids,
	                   const vector<string> &explicit_names = {},
	                   const vector<PendingScanRuntimeFilter> &pending_scan_filters = {}, bool ordered = false) {
		const uint32_t stage_id = static_cast<uint32_t>(stages.size());
		const uint32_t exchange_id = static_cast<uint32_t>(exchanges.size());
		// REPLICATED subtrees emit from Worker 0 only so rows are never multiplied by W.
		const uint32_t effective_workers = (stage_dist == SubtreeDist::REPLICATED) ? 1U : worker_count;

		SanitizeDynamicFiltersForFragment(stage_root);

		// Record stage root and deterministic pre-order DFS table scan ordinals for Runtime Filter pushdown.
		vector<const PhysicalTableScan *> stage_scans;
		CollectStageTableScansConst(stage_root, stage_scans);
		stage_scan_lists[stage_id] = stage_scans;
		stage_root_ops[stage_id] = &stage_root;

		// Save original MultiFileBindData state before per-worker SealedFileList swaps.
		struct SavedMultiFile {
			MultiFileBindData *mbd = nullptr;
			const ScanSplitPlan *plan = nullptr;
			shared_ptr<MultiFileList> orig_file_list;
			shared_ptr<BaseFileReader> orig_initial_reader;
			vector<shared_ptr<BaseUnionData>> orig_union_readers;
		};
		vector<SavedMultiFile> saved_scans;
		vector<ExchangeSourceBindData *> exchange_sources;

		VisitFragmentOperators(stage_root, [&](PhysicalOperator &node) {
			if (node.type != PhysicalOperatorType::TABLE_SCAN) {
				return;
			}
			auto &scan = node.Cast<PhysicalTableScan>();
			if (auto *mbd = dynamic_cast<MultiFileBindData *>(scan.bind_data.get())) {
				auto it = scan_plans.find(&scan);
				if (it != scan_plans.end()) {
					SavedMultiFile saved;
					saved.mbd = mbd;
					saved.plan = &it->second;
					saved.orig_file_list = mbd->file_list;
					saved.orig_initial_reader = mbd->initial_reader;
					saved.orig_union_readers = mbd->union_readers;
					saved_scans.push_back(std::move(saved));
				}
			} else if (auto *ex_bd = dynamic_cast<ExchangeSourceBindData *>(scan.bind_data.get())) {
				exchange_sources.push_back(ex_bd);
			}
		});

		ScopeExit restore_scans([&]() {
			for (auto &saved : saved_scans) {
				saved.mbd->file_list = std::move(saved.orig_file_list);
				saved.mbd->initial_reader = std::move(saved.orig_initial_reader);
				saved.mbd->union_readers = std::move(saved.orig_union_readers);
			}
		});

		DistributedStageDescriptor stage;
		stage.stage_id = stage_id;
		stage.is_coordinator_root = false;
		stage.worker_count = effective_workers;
		stage.input_exchange_ids = input_exchange_ids;
		stage.metadata =
		    BuildStageMetadata(StringUtil::Format("duckskein_stage_%u", stage_id), stage_root.types, explicit_names);
		stage.metadata.collector_mode = ordered && stage_root.AllSourcesSupportBatchIndex()
		                                    ? PhysicalPlanCollectorMode::DEFAULT_BATCH_ORDERED
		                                    : PhysicalPlanCollectorMode::DEFAULT_UNORDERED;
		stage.physical_outline = BuildPhysicalOutline(stage_root);
		stage.estimated_rows = stage_root.estimated_cardinality;

		stage.output_routing.kind = routing_kind;
		stage.output_routing.exchange_id = exchange_id;
		stage.output_routing.hash_key_columns = hash_key_columns;
		stage.output_routing.spool_uri = use_shared_spool ? spool_uri : string();
		stage.output_routing.compress_chunks = false;
		if (routing_kind == StageOutputRoutingKind::GATHER) {
			stage.output_routing.target_endpoints.push_back(COORDINATOR_ENDPOINT_PLACEHOLDER);
		} else {
			for (uint32_t p = 0; p < worker_count; p++) {
				stage.output_routing.target_endpoints.push_back(workers[p].endpoint);
			}
		}

		stage.per_worker_plan_bytes.reserve(effective_workers);
		stage.per_worker_plan_digests.reserve(effective_workers);
		stage.per_worker_pipeline_digests.reserve(effective_workers);
		stage.per_worker_envelope_wire_bytes.reserve(effective_workers);
		stage.per_worker_sealed_pipeline_digests.reserve(effective_workers);

		if (!seal_ctx) {
			seal_ctx = make_uniq<PlanSealContext>(context, frozen_settings);
		}
		for (uint32_t p = 0; p < effective_workers; p++) {
			for (auto &saved : saved_scans) {
				saved.mbd->file_list = saved.plan->per_worker_lists[p];
				saved.mbd->initial_reader.reset();
				saved.mbd->union_readers.clear();
			}
			for (auto *ex_bd : exchange_sources) {
				ex_bd->partition_id = p;
			}

			const string session_id = workers[p].worker_session_id.empty() ? StringUtil::Format("worker-session-%u", p)
			                                                               : workers[p].worker_session_id;
			vector<data_t> wire_bytes;
			auto envelope = PlanEnvelopeCodec::SealFromPhysicalPlan(*seal_ctx, context, query_id, session_id, p,
			                                                        stage_root, stage.metadata,
			                                                        frozen_settings.max_query_duration_ms, &wire_bytes);
			stage.per_worker_plan_bytes.push_back(std::move(envelope.physical_plan_bytes));
			stage.per_worker_plan_digests.push_back(std::move(envelope.physical_plan_digest));
			stage.per_worker_sealed_pipeline_digests.push_back(envelope.expected_pipeline_graph_digest);
			stage.per_worker_pipeline_digests.push_back(std::move(envelope.expected_pipeline_graph_digest));
			stage.per_worker_envelope_wire_bytes.push_back(std::move(wire_bytes));
		}

		for (uint32_t in_ex_id : input_exchange_ids) {
			exchanges[in_ex_id].consumer_stage_id = stage_id;
		}

		DistributedExchangeDescriptor ex_desc;
		ex_desc.exchange_id = exchange_id;
		ex_desc.producer_stage_id = stage_id;
		// Updated when the consuming stage (or Coordinator root) is finalized.
		ex_desc.consumer_stage_id = stage_id + 1;
		ex_desc.kind = routing_kind;
		ex_desc.producer_count = effective_workers;
		ex_desc.consumer_count = (routing_kind == StageOutputRoutingKind::GATHER) ? 1U : worker_count;
		ex_desc.types = stage_root.types;
		ex_desc.names = stage.metadata.names;
		ex_desc.hash_key_columns = hash_key_columns;
		ex_desc.use_shared_spool = use_shared_spool;
		ex_desc.ordered = ordered;

		stages.push_back(std::move(stage));
		exchanges.push_back(std::move(ex_desc));

		// Resolve deferred in-stage scan Runtime Filters (e.g. BROADCAST-to-scan) against this stage's DFS scans.
		for (const auto &psf : pending_scan_filters) {
			if (!psf.target_scan || psf.build_stage_id >= stages.size() || psf.build_stage_id == stage_id) {
				continue;
			}
			int32_t scan_ordinal = -1;
			for (idx_t ord = 0; ord < stage_scans.size(); ord++) {
				if (stage_scans[ord] == psf.target_scan) {
					scan_ordinal = static_cast<int32_t>(ord);
					break;
				}
			}
			// Broadcast-to-scan RFs stay enabled in DIRECT_STREAM mode because QueryExchangeHub breaks any
			// credit-backpressure cycle fail-open in < 1 ms via NotifyExchangeBackpressure.
			if (scan_ordinal < 0 || IsStageReachable(stage_id, psf.build_stage_id)) {
				continue;
			}
			const auto dedup_key = std::make_tuple(psf.build_stage_id, psf.build_key_col, stage_id,
			                                       static_cast<uint32_t>(scan_ordinal), psf.scan_output_col_idx);
			if (!attached_scan_only_rfs.insert(dedup_key).second) {
				continue;
			}

			const uint32_t filter_id = next_filter_id++;
			DistributedRuntimeFilterDescriptor desc;
			desc.filter_id = filter_id;
			desc.producer_stage_id = psf.build_stage_id;
			desc.consumer_stage_id = stage_id;
			desc.build_key_col = psf.build_key_col;
			desc.probe_key_col = NumericLimits<uint32_t>::Maximum();
			desc.filter_kind = uint8_t(1);
			desc.max_bloom_entries = RUNTIME_FILTER_MAX_BLOOM_NDV;
			desc.bloom_num_blocks = psf.bloom_num_blocks;
			desc.in_set_limit = psf.in_set_limit;
			desc.supports_min_max = psf.supports_min_max;
			desc.is_scan_only_pushdown = true;
			desc.wait_policy = "WAIT_UP_TO";
			runtime_filters.push_back(std::move(desc));

			BuildRuntimeFilterSpec build_spec;
			build_spec.filter_id = filter_id;
			build_spec.key_column_idx = psf.build_key_col;
			build_spec.filter_kind = uint8_t(1);
			build_spec.max_bloom_entries = RUNTIME_FILTER_MAX_BLOOM_NDV;
			build_spec.bloom_num_blocks = psf.bloom_num_blocks;
			build_spec.in_set_limit = psf.in_set_limit;
			stages[psf.build_stage_id].build_filters.push_back(std::move(build_spec));

			ProbeRuntimeFilterSpec probe_spec;
			probe_spec.filter_id = filter_id;
			probe_spec.key_column_idx = NumericLimits<uint32_t>::Maximum();
			probe_spec.wait_timeout_ms = RUNTIME_FILTER_WAIT_TIMEOUT_MS;
			probe_spec.allow_scan_pushdown = true;
			probe_spec.target_scan_ordinal = scan_ordinal;
			probe_spec.target_scan_col_idx = psf.scan_output_col_idx;
			probe_spec.enable_adaptive_bypass = true;
			stages[stage_id].probe_filters.push_back(std::move(probe_spec));
		}

		return exchange_id;
	}

	// One thread reads such a stage from start to end, so its rows keep their order without batch indexes.
	static bool HasSequentialSource(const PhysicalOperator &stage_root) {
		const auto sources = stage_root.GetSources();
		return sources.size() == 1 && !sources[0].get().ParallelSource();
	}

	// Returns whether `consumer`, or the result of the query if it is null, must read the rows of `stage_root` in the
	// order of a local run. DuckDB's own rules decide it: a source of the plan has an order, and nothing on the way to
	// the consumer drops it. Scans are split into contiguous ranges, so the producers hold that order one after the
	// other. Sets `order_unavailable` if the stage cannot deliver the order; the query then runs locally.
	bool MustGatherInOrder(optional_ptr<const PhysicalOperator> consumer, PhysicalOperator &stage_root,
	                       SubtreeDist stage_dist) {
		// A parallel sink that emits rows of its own does not care about the order of its input unless it says so.
		if (consumer && consumer->IsSource() && consumer->ParallelSink() && !consumer->SinkOrderDependent()) {
			return false;
		}
		if (!PhysicalPlanGenerator::PreserveInsertionOrder(context, stage_root)) {
			return false;
		}
		// Every worker reads its ranges of all inputs of a UNION, so no worker holds a contiguous part of the result.
		bool has_union = false;
		VisitFragmentOperators(stage_root,
		                       [&](PhysicalOperator &op) { has_union |= op.type == PhysicalOperatorType::UNION; });
		if ((has_union && IsPartitioned(stage_dist)) ||
		    (!stage_root.AllSourcesSupportBatchIndex() && !HasSequentialSource(stage_root))) {
			order_unavailable = true;
		}
		return true;
	}

	vector<DistributedStageDescriptor> stages;
	vector<DistributedExchangeDescriptor> exchanges;
	vector<DistributedRuntimeFilterDescriptor> runtime_filters;
	// Set if a consumer needs an order that the workers cannot deliver.
	bool order_unavailable = false;

	string DescribeRefusal(const PhysicalOperator &root) const {
		if (order_unavailable) {
			return "the Workers cannot deliver the rows in the order of a local run";
		}
		const auto without_codec = FindOperatorWithoutCodec(root);
		return without_codec.empty() ? local_reason : without_codec;
	}

private:
	// Why the scans stay on the Coordinator, if no stage was cut. The walk goes from the scans to the root, so the
	// first reason is the one that matters.
	string local_reason;

	FragmentWalkResult KeepLocal(const string &reason) {
		if (local_reason.empty()) {
			local_reason = reason;
		}
		return {SubtreeDist::LOCAL_ONLY, {}, {}};
	}

	static void AppendExchanges(vector<uint32_t> &dst, const vector<uint32_t> &src) {
		dst.insert(dst.end(), src.begin(), src.end());
	}

	static void AppendPendingScanFilters(vector<PendingScanRuntimeFilter> &dst,
	                                     const vector<PendingScanRuntimeFilter> &src) {
		dst.insert(dst.end(), src.begin(), src.end());
	}

	bool CanCutOperator(const PhysicalOperator &op) const {
		return !op.types.empty() && IsCodecSupportedSubtree(op);
	}

	// Estimates post-filter cardinality for BROADCAST and RF direction decisions; Parquet PhysicalTableScan
	// estimated_cardinality reflects raw pre-filter row counts even when selective table_filters are attached
	// (e.g., TPC-DS date_dim filtered to d_year = 2000).
	static idx_t EstimatePostFilterCardinality(const PhysicalOperator &op, idx_t depth = 0) {
		if (depth > 8) {
			return op.estimated_cardinality;
		}
		if (op.type == PhysicalOperatorType::TABLE_SCAN) {
			const auto &scan = op.Cast<PhysicalTableScan>();
			idx_t est = scan.estimated_cardinality;
			if (est > 0 && scan.table_filters && scan.table_filters->HasFilters()) {
				const idx_t num_filters = MinValue<idx_t>(scan.table_filters->FilterCount(), 4);
				double scaled = static_cast<double>(est);
				for (idx_t i = 0; i < num_filters; i++) {
					scaled *= 0.12;
				}
				est = MaxValue<idx_t>(1, static_cast<idx_t>(scaled));
			}
			return est;
		}
		if (op.type == PhysicalOperatorType::FILTER && !op.children.empty()) {
			const idx_t child_est = EstimatePostFilterCardinality(op.children[0].get(), depth + 1);
			if (child_est == 0) {
				return 0;
			}
			const idx_t discounted = MaxValue<idx_t>(1, child_est / 4);
			return (op.estimated_cardinality > 0) ? MinValue<idx_t>(op.estimated_cardinality, discounted) : discounted;
		}
		if (op.type == PhysicalOperatorType::PROJECTION && !op.children.empty()) {
			const idx_t child_est = EstimatePostFilterCardinality(op.children[0].get(), depth + 1);
			return (op.estimated_cardinality > 0) ? MinValue<idx_t>(op.estimated_cardinality, child_est) : child_est;
		}
		return op.estimated_cardinality;
	}

	// Returns true iff `target_stage` is reachable from `start_stage` via already-emitted exchange and filter edges.
	bool IsStageReachable(uint32_t start_stage, uint32_t target_stage) const {
		const idx_t num_stages = stages.size();
		if (start_stage >= num_stages || target_stage >= num_stages) {
			return true;
		}
		if (start_stage == target_stage) {
			return true;
		}
		vector<vector<uint32_t>> adj(num_stages);
		// Use each stage's finalized input_exchange_ids rather than provisional exchange consumer placeholders.
		for (const auto &st : stages) {
			for (uint32_t in_ex : st.input_exchange_ids) {
				if (in_ex < exchanges.size()) {
					const uint32_t prod = exchanges[in_ex].producer_stage_id;
					if (prod < num_stages) {
						adj[prod].push_back(st.stage_id);
					}
				}
			}
		}
		for (const auto &rf : runtime_filters) {
			if (rf.producer_stage_id < num_stages && rf.consumer_stage_id < num_stages) {
				adj[rf.producer_stage_id].push_back(rf.consumer_stage_id);
			}
		}

		vector<bool> visited(num_stages, false);
		std::queue<uint32_t> q;
		visited[start_stage] = true;
		q.push(start_stage);
		while (!q.empty()) {
			const uint32_t cur = q.front();
			q.pop();
			for (uint32_t nxt : adj[cur]) {
				if (nxt == target_stage) {
					return true;
				}
				if (!visited[nxt]) {
					visited[nxt] = true;
					q.push(nxt);
				}
			}
		}
		return false;
	}

	// Maps a stage output column down to a deterministic DFS ordinal of a PhysicalTableScan inside `probe_stage_id`.
	bool ResolveScanPushdownTarget(uint32_t probe_stage_id, uint32_t probe_col, int32_t &out_scan_ordinal,
	                               uint32_t &out_scan_col_idx) const {
		out_scan_ordinal = -1;
		out_scan_col_idx = 0;
		auto root_it = stage_root_ops.find(probe_stage_id);
		auto scans_it = stage_scan_lists.find(probe_stage_id);
		if (root_it == stage_root_ops.end() || scans_it == stage_scan_lists.end() || !root_it->second) {
			return false;
		}
		const auto traced = TraceColumnDownToSource(*root_it->second, static_cast<idx_t>(probe_col));
		if (traced.kind != TracedColumnSourceKind::TABLE_SCAN || !traced.scan) {
			return false;
		}
		const auto &stage_scans = scans_it->second;
		for (idx_t ord = 0; ord < stage_scans.size(); ord++) {
			if (stage_scans[ord] == traced.scan) {
				out_scan_ordinal = static_cast<int32_t>(ord);
				out_scan_col_idx = traced.scan_output_col_idx;
				return true;
			}
		}
		return false;
	}

	// Attaches one cross-stage Runtime Filter, hopping upstream across ExchangeSourceScans toward the earliest safe
	// scan stage while preserving DAG acyclicity and resolving Layer-1 PhysicalTableScan pushdown ordinals.
	void AttachCrossStageRuntimeFilter(uint32_t build_stage_id, uint32_t build_col, uint32_t initial_probe_stage_id,
	                                   uint32_t initial_probe_col, const LogicalType &key_type, uint32_t bloom_blocks) {
		if (build_stage_id >= stages.size() || initial_probe_stage_id >= stages.size() ||
		    build_stage_id == initial_probe_stage_id) {
			return;
		}
		if (IsStageReachable(initial_probe_stage_id, build_stage_id)) {
			return;
		}

		// Follow column provenance upstream across Exchange edges to push pruning as close to storage as possible.
		uint32_t target_stage_id = initial_probe_stage_id;
		uint32_t target_probe_col = initial_probe_col;
		for (idx_t hop = 0; hop < 16; hop++) {
			auto root_it = stage_root_ops.find(target_stage_id);
			if (root_it == stage_root_ops.end() || !root_it->second) {
				break;
			}
			const auto traced = TraceColumnDownToSource(*root_it->second, static_cast<idx_t>(target_probe_col));
			if (traced.kind != TracedColumnSourceKind::EXCHANGE_SOURCE || traced.exchange_id >= exchanges.size()) {
				break;
			}
			const auto &up_ex = exchanges[traced.exchange_id];
			const uint32_t up_stage_id = up_ex.producer_stage_id;
			if (up_stage_id >= stages.size() || up_stage_id == build_stage_id ||
			    traced.exchange_col_idx >= up_ex.types.size() || up_ex.types[traced.exchange_col_idx] != key_type ||
			    IsStageReachable(up_stage_id, build_stage_id)) {
				break;
			}
			target_stage_id = up_stage_id;
			target_probe_col = traced.exchange_col_idx;
		}

		if (target_stage_id == build_stage_id || IsStageReachable(target_stage_id, build_stage_id)) {
			return;
		}
		if (!attached_cross_stage_rfs
		         .insert(std::make_tuple(build_stage_id, build_col, target_stage_id, target_probe_col))
		         .second) {
			return;
		}

		int32_t scan_ordinal = -1;
		uint32_t scan_col_idx = 0;
		const bool has_scan_target =
		    ResolveScanPushdownTarget(target_stage_id, target_probe_col, scan_ordinal, scan_col_idx);
		const bool supports_min_max = RuntimeFilterTypeSupportsMinMax(key_type);

		const uint32_t filter_id = next_filter_id++;
		DistributedRuntimeFilterDescriptor desc;
		desc.filter_id = filter_id;
		desc.producer_stage_id = build_stage_id;
		desc.consumer_stage_id = target_stage_id;
		desc.build_key_col = build_col;
		desc.probe_key_col = target_probe_col;
		desc.filter_kind = uint8_t(1);
		desc.max_bloom_entries = RUNTIME_FILTER_MAX_BLOOM_NDV;
		desc.bloom_num_blocks = bloom_blocks;
		desc.in_set_limit = RUNTIME_FILTER_IN_SET_LIMIT;
		desc.supports_min_max = supports_min_max;
		desc.is_scan_only_pushdown = false;
		desc.wait_policy = "WAIT_UP_TO";
		runtime_filters.push_back(std::move(desc));

		BuildRuntimeFilterSpec build_spec;
		build_spec.filter_id = filter_id;
		build_spec.key_column_idx = build_col;
		build_spec.filter_kind = uint8_t(1);
		build_spec.max_bloom_entries = RUNTIME_FILTER_MAX_BLOOM_NDV;
		build_spec.bloom_num_blocks = bloom_blocks;
		build_spec.in_set_limit = RUNTIME_FILTER_IN_SET_LIMIT;
		stages[build_stage_id].build_filters.push_back(std::move(build_spec));

		ProbeRuntimeFilterSpec probe_spec;
		probe_spec.filter_id = filter_id;
		probe_spec.key_column_idx = target_probe_col;
		probe_spec.wait_timeout_ms = RUNTIME_FILTER_WAIT_TIMEOUT_MS;
		probe_spec.allow_scan_pushdown = has_scan_target;
		probe_spec.target_scan_ordinal = scan_ordinal;
		probe_spec.target_scan_col_idx = scan_col_idx;
		probe_spec.enable_adaptive_bypass = true;
		stages[target_stage_id].probe_filters.push_back(std::move(probe_spec));
	}

	// Attaches cross-stage Distributed Runtime Filters for two-cut HASH_REPARTITION joins, supporting symmetric INNER
	// join selectivity reversal so the smaller side filters the larger side when acyclic.
	void TryAttachCrossStageJoinRuntimeFilters(const PhysicalHashJoin &join, const PhysicalOperator &left_op,
	                                           const PhysicalOperator &right_op, uint32_t left_stage_id,
	                                           uint32_t right_stage_id) {
		if (!IsRuntimeFilterAllowedBuildToProbe(join.join_type)) {
			return;
		}
		if (left_stage_id == right_stage_id || left_stage_id >= stages.size() || right_stage_id >= stages.size()) {
			return;
		}

		// Symmetric INNER selectivity reversal (left -> right) is only safe in wave-ordered SHARED_SPOOL mode:
		// in DIRECT_STREAM mode PhysicalHashJoin strictly drains RHS build (E1) before popping LHS probe (E0),
		// so making RHS wait pre-start on LHS can deadlock under exchange credit backpressure.
		bool reverse_direction = false;
		if (use_shared_spool && join.join_type == JoinType::INNER &&
		    left_op.estimated_cardinality <= (NumericLimits<idx_t>::Maximum() / 2) &&
		    left_op.estimated_cardinality * 2 < right_op.estimated_cardinality &&
		    !IsStageReachable(right_stage_id, left_stage_id)) {
			reverse_direction = true;
		}

		const uint32_t build_stage_id = reverse_direction ? left_stage_id : right_stage_id;
		const uint32_t probe_stage_id = reverse_direction ? right_stage_id : left_stage_id;
		const PhysicalOperator &build_op = reverse_direction ? left_op : right_op;
		if (IsStageReachable(probe_stage_id, build_stage_id)) {
			return;
		}

		const uint32_t bloom_blocks =
		    SplitBlockBloomFilter::ChooseBlockCount(static_cast<uint64_t>(build_op.estimated_cardinality));
		for (const auto &cond : join.conditions) {
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			const auto &lhs = cond.GetLHS();
			const auto &rhs = cond.GetRHS();
			if (lhs.GetExpressionClass() != ExpressionClass::BOUND_REF ||
			    rhs.GetExpressionClass() != ExpressionClass::BOUND_REF) {
				continue;
			}
			const idx_t l_idx = lhs.Cast<BoundReferenceExpression>().Index();
			const idx_t r_idx = rhs.Cast<BoundReferenceExpression>().Index();
			if (l_idx >= left_op.types.size() || r_idx >= right_op.types.size()) {
				continue;
			}
			const LogicalType &key_type = left_op.types[l_idx];
			if (key_type != right_op.types[r_idx] || !IsRuntimeFilterTypeSupported(key_type)) {
				continue;
			}
			const uint32_t build_col = static_cast<uint32_t>(reverse_direction ? l_idx : r_idx);
			const uint32_t probe_col = static_cast<uint32_t>(reverse_direction ? r_idx : l_idx);
			AttachCrossStageRuntimeFilter(build_stage_id, build_col, probe_stage_id, probe_col, key_type, bloom_blocks);
		}
	}

	// Attaches adaptive BROADCAST or co-partitioned Runtime Filters by tracing each equality probe key down
	// `probe_op` to either an upstream ExchangeSourceScan (cross-stage RF) or an in-stage PhysicalTableScan (deferred
	// PendingScanRuntimeFilter resolved when the enclosing stage is emitted).
	void TryAttachInStageProbeRuntimeFilters(const PhysicalHashJoin &join, const PhysicalOperator &probe_op,
	                                         const PhysicalOperator &build_op, uint32_t build_stage_id,
	                                         bool build_is_lhs,
	                                         vector<PendingScanRuntimeFilter> &out_pending_scan_filters) {
		if (!build_is_lhs && !IsRuntimeFilterAllowedBuildToProbe(join.join_type)) {
			return;
		}
		if (build_is_lhs && join.join_type != JoinType::INNER) {
			return;
		}
		if (build_stage_id >= stages.size()) {
			return;
		}

		const uint32_t bloom_blocks =
		    SplitBlockBloomFilter::ChooseBlockCount(static_cast<uint64_t>(build_op.estimated_cardinality));
		for (const auto &cond : join.conditions) {
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			const auto &lhs = cond.GetLHS();
			const auto &rhs = cond.GetRHS();
			if (lhs.GetExpressionClass() != ExpressionClass::BOUND_REF ||
			    rhs.GetExpressionClass() != ExpressionClass::BOUND_REF) {
				continue;
			}
			const idx_t l_idx = lhs.Cast<BoundReferenceExpression>().Index();
			const idx_t r_idx = rhs.Cast<BoundReferenceExpression>().Index();
			const idx_t build_idx = build_is_lhs ? l_idx : r_idx;
			const idx_t probe_idx = build_is_lhs ? r_idx : l_idx;
			if (build_idx >= build_op.types.size() || probe_idx >= probe_op.types.size()) {
				continue;
			}
			const LogicalType &key_type = probe_op.types[probe_idx];
			if (key_type != build_op.types[build_idx] || !IsRuntimeFilterTypeSupported(key_type)) {
				continue;
			}

			const auto traced = TraceColumnDownToSource(probe_op, probe_idx);
			if (traced.kind == TracedColumnSourceKind::EXCHANGE_SOURCE) {
				if (traced.exchange_id < exchanges.size()) {
					const uint32_t probe_stage_id = exchanges[traced.exchange_id].producer_stage_id;
					AttachCrossStageRuntimeFilter(build_stage_id, static_cast<uint32_t>(build_idx), probe_stage_id,
					                              traced.exchange_col_idx, key_type, bloom_blocks);
				}
			} else if (traced.kind == TracedColumnSourceKind::TABLE_SCAN && traced.scan != nullptr) {
				PendingScanRuntimeFilter psf;
				psf.build_stage_id = build_stage_id;
				psf.build_key_col = static_cast<uint32_t>(build_idx);
				psf.target_scan = traced.scan;
				psf.scan_output_col_idx = traced.scan_output_col_idx;
				psf.bloom_num_blocks = bloom_blocks;
				psf.in_set_limit = RUNTIME_FILTER_IN_SET_LIMIT;
				psf.supports_min_max = RuntimeFilterTypeSupportsMinMax(key_type);
				out_pending_scan_filters.push_back(std::move(psf));
			}
		}
	}

	uint32_t CutChildAndReplace(PhysicalOperator &parent, idx_t child_idx, SubtreeDist child_dist,
	                            StageOutputRoutingKind routing_kind, const vector<uint32_t> &hash_keys,
	                            const vector<uint32_t> &child_pending_exchanges,
	                            const vector<PendingScanRuntimeFilter> &child_pending_scan_filters = {}) {
		auto &child_op = parent.children[child_idx].get();
		const bool ordered =
		    routing_kind == StageOutputRoutingKind::GATHER && MustGatherInOrder(parent, child_op, child_dist);
		const uint32_t ex_id = EmitStage(child_op, child_dist, routing_kind, hash_keys, child_pending_exchanges, {},
		                                 child_pending_scan_filters, ordered);
		const uint32_t producer_cnt = exchanges[ex_id].producer_count;
		auto &ex_scan =
		    CreateExchangeSourceScan(physical_plan, child_op.types, child_op.estimated_cardinality, query_id, ex_id, 0,
		                             producer_cnt, use_shared_spool, spool_uri, ordered);
		parent.children[child_idx] = ex_scan;
		if (parent.type == PhysicalOperatorType::WINDOW) {
			parent.Cast<PhysicalWindow>().partition_info.partition_columns.clear();
		} else if (parent.type == PhysicalOperatorType::ASOF_JOIN) {
			parent.Cast<PhysicalAsOfJoin>().partition_infos.clear();
		}
		return ex_id;
	}

	FragmentWalkResult HandleTableScan(PhysicalTableScan &scan) {
		auto *mbd = dynamic_cast<MultiFileBindData *>(scan.bind_data.get());
		if (!mbd || !mbd->file_list || mbd->file_list->GetTotalFileCount() == 0 ||
		    !scan.function.HasSerializationCallbacks() || scan.types.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}

		vector<ScanFile> files;
		if (!ResolveScanFiles(context, scan, *mbd, files) || files.empty()) {
			return KeepLocal("Workers cannot open the files of a scan under the names that the statement uses");
		}

		// Multi-file scans reading `file_index` cannot be independently split across Workers because each Worker's
		// SealedFileList re-indexes local files from 0 (co-located LateMaterialization TopN is handled in HandleOrder).
		if (files.size() > 1 && ScanUsesFileIndexVirtualColumn(scan)) {
			return KeepLocal("a scan reads file_index, the position of a file in the list of all files");
		}

		// A sealed file list cannot hold the same file twice.
		std::unordered_set<string> seen_paths;
		seen_paths.reserve(files.size());
		for (const auto &f : files) {
			if (!seen_paths.insert(f.file.path).second) {
				return KeepLocal("a scan reads the same file more than once");
			}
		}

		if (files.size() == 1 && scan.estimated_cardinality <= REPLICATED_SCAN_ROW_THRESHOLD) {
			if (PhysicalOperatorHasVolatileExpression(scan)) {
				return KeepLocal("a scan of one small file evaluates a volatile expression");
			}
			ScanSplitPlan plan;
			plan.is_replicated = true;
			plan.per_worker_lists.assign(worker_count, SealedFileList::FromFiles({files[0].file}));
			scan_plans.emplace(&scan, std::move(plan));
			return {SubtreeDist::REPLICATED, {}, {}};
		}

		scan_plans[&scan].per_worker_lists = SplitScanFiles(files, worker_count);
		return {SubtreeDist::PARTITIONED, {}, {}};
	}

	FragmentWalkResult HandleUnaryRowLocal(PhysicalOperator &op, bool preserve_hash_keys) {
		if (op.children.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		auto child_res = WalkChild(op, 0);
		if (child_res.dist == SubtreeDist::REPLICATED && PhysicalOperatorHasVolatileExpression(op)) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		if (child_res.dist != SubtreeDist::LOCAL_ONLY && !CanCutOperator(op)) {
			// If this operator itself cannot be serialized, gather the distributed child to Coordinator.
			if (CanCutOperator(op.children[0].get())) {
				const uint32_t ex_id =
				    CutChildAndReplace(op, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
				                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
				return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
			}
			return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
		}
		if (!preserve_hash_keys && child_res.dist == SubtreeDist::HASH_PARTITIONED) {
			child_res.dist = SubtreeDist::PARTITIONED;
			child_res.hash_key_cols.clear();
		}
		return child_res;
	}

	FragmentWalkResult HandleProjection(PhysicalProjection &proj) {
		if (proj.children.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		auto child_res = WalkChild(proj, 0);
		if (child_res.dist == SubtreeDist::REPLICATED && PhysicalOperatorHasVolatileExpression(proj)) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		if (child_res.dist != SubtreeDist::LOCAL_ONLY && !CanCutOperator(proj)) {
			if (CanCutOperator(proj.children[0].get())) {
				const uint32_t ex_id =
				    CutChildAndReplace(proj, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
				                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
				return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
			}
			return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
		}
		if (child_res.dist == SubtreeDist::HASH_PARTITIONED && !child_res.hash_key_cols.empty()) {
			vector<uint32_t> remapped;
			remapped.reserve(child_res.hash_key_cols.size());
			bool all_preserved = true;
			for (uint32_t old_col : child_res.hash_key_cols) {
				bool found = false;
				for (idx_t out_idx = 0; out_idx < proj.select_list.size(); out_idx++) {
					const auto &expr = proj.select_list[out_idx];
					if (expr && expr->GetExpressionClass() == ExpressionClass::BOUND_REF &&
					    expr->Cast<BoundReferenceExpression>().Index() == static_cast<idx_t>(old_col)) {
						remapped.push_back(static_cast<uint32_t>(out_idx));
						found = true;
						break;
					}
				}
				if (!found) {
					all_preserved = false;
					break;
				}
			}
			if (all_preserved) {
				child_res.hash_key_cols = std::move(remapped);
			} else {
				child_res.dist = SubtreeDist::PARTITIONED;
				child_res.hash_key_cols.clear();
			}
		}
		return child_res;
	}

	FragmentWalkResult HandleHashJoin(PhysicalHashJoin &join) {
		auto left_res = WalkChild(join, 0);
		auto right_res = WalkChild(join, 1);

		const bool left_dist = left_res.dist != SubtreeDist::LOCAL_ONLY;
		const bool right_dist = right_res.dist != SubtreeDist::LOCAL_ONLY;

		if (!left_dist && !right_dist) {
			vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
			AppendExchanges(merged, right_res.pending_input_exchanges);
			return {SubtreeDist::LOCAL_ONLY, std::move(merged), {}};
		}

		// Both replicated: keep in-place on workers with zero shuffle unless volatile expressions require single
		// Coordinator evaluation.
		if (left_res.dist == SubtreeDist::REPLICATED && right_res.dist == SubtreeDist::REPLICATED) {
			if (CanCutOperator(join) && !PhysicalOperatorHasVolatileExpression(join)) {
				vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
				AppendExchanges(merged, right_res.pending_input_exchanges);
				vector<PendingScanRuntimeFilter> merged_scans = std::move(left_res.pending_scan_filters);
				AppendPendingScanFilters(merged_scans, right_res.pending_scan_filters);
				return {SubtreeDist::REPLICATED, std::move(merged), {}, nullptr, std::move(merged_scans)};
			}
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}

		const auto jt = join.join_type;
		const bool right_broadcast_safe = (jt == JoinType::INNER || jt == JoinType::LEFT || jt == JoinType::SEMI ||
		                                   jt == JoinType::ANTI || jt == JoinType::MARK || jt == JoinType::SINGLE);
		const bool left_replicated_safe = (jt == JoinType::INNER || jt == JoinType::RIGHT ||
		                                   jt == JoinType::RIGHT_SEMI || jt == JoinType::RIGHT_ANTI);

		// One side replicated, one side partitioned, and replicated side cannot produce unmatched rows.
		if (CanCutOperator(join)) {
			if (IsPartitioned(left_res.dist) && right_res.dist == SubtreeDist::REPLICATED && right_broadcast_safe) {
				vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
				AppendExchanges(merged, right_res.pending_input_exchanges);
				vector<PendingScanRuntimeFilter> merged_scans = std::move(left_res.pending_scan_filters);
				AppendPendingScanFilters(merged_scans, right_res.pending_scan_filters);
				vector<uint32_t> out_keys;
				if (left_res.dist == SubtreeDist::HASH_PARTITIONED &&
				    TryRemapJoinLeftKeys(join, left_res.hash_key_cols, out_keys)) {
					return {SubtreeDist::HASH_PARTITIONED, std::move(merged), std::move(out_keys), nullptr,
					        std::move(merged_scans)};
				}
				return {SubtreeDist::PARTITIONED, std::move(merged), {}, nullptr, std::move(merged_scans)};
			}
			if (left_res.dist == SubtreeDist::REPLICATED && IsPartitioned(right_res.dist) && left_replicated_safe) {
				vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
				AppendExchanges(merged, right_res.pending_input_exchanges);
				vector<PendingScanRuntimeFilter> merged_scans = std::move(left_res.pending_scan_filters);
				AppendPendingScanFilters(merged_scans, right_res.pending_scan_filters);
				vector<uint32_t> out_keys;
				if (right_res.dist == SubtreeDist::HASH_PARTITIONED &&
				    TryRemapJoinRightKeys(join, right_res.hash_key_cols, out_keys)) {
					return {SubtreeDist::HASH_PARTITIONED, std::move(merged), std::move(out_keys), nullptr,
					        std::move(merged_scans)};
				}
				return {SubtreeDist::PARTITIONED, std::move(merged), {}, nullptr, std::move(merged_scans)};
			}
		}

		// One side LOCAL_ONLY: gather the distributed side to Coordinator.
		if (!left_dist || !right_dist || !CanCutOperator(join)) {
			return GatherDistributedChildren(join, left_res, right_res);
		}

		// Both sides are distributed (PARTITIONED, HASH_PARTITIONED, or REPLICATED).
		// MARK join must never hash-repartition because a single NULL on RHS affects every unmatched LHS row.
		if (jt == JoinType::MARK) {
			if (IsPartitioned(left_res.dist) && CanCutOperator(join.children[1].get())) {
				const uint32_t r_ex =
				    CutChildAndReplace(join, 1, right_res.dist, StageOutputRoutingKind::BROADCAST, {},
				                       right_res.pending_input_exchanges, right_res.pending_scan_filters);
				vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
				merged.push_back(r_ex);
				vector<uint32_t> out_keys;
				if (left_res.dist == SubtreeDist::HASH_PARTITIONED &&
				    TryRemapJoinLeftKeys(join, left_res.hash_key_cols, out_keys)) {
					return {SubtreeDist::HASH_PARTITIONED, std::move(merged), std::move(out_keys), nullptr,
					        std::move(left_res.pending_scan_filters)};
				}
				return {
				    SubtreeDist::PARTITIONED, std::move(merged), {}, nullptr, std::move(left_res.pending_scan_filters)};
			}
			return GatherDistributedChildren(join, left_res, right_res);
		}

		vector<uint32_t> left_keys;
		vector<uint32_t> right_keys;
		const bool has_eq_keys =
		    ExtractHashJoinEqualityKeys(join, join.children[0].get(), join.children[1].get(), left_keys, right_keys);
		const bool left_co_part =
		    has_eq_keys && left_res.dist == SubtreeDist::HASH_PARTITIONED && left_res.hash_key_cols == left_keys;
		const bool right_co_part =
		    has_eq_keys && right_res.dist == SubtreeDist::HASH_PARTITIONED && right_res.hash_key_cols == right_keys;

		// Both sides already co-partitioned on the join equality keys: zero exchanges needed.
		if (left_co_part && right_co_part) {
			vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
			AppendExchanges(merged, right_res.pending_input_exchanges);
			vector<PendingScanRuntimeFilter> merged_scans = std::move(left_res.pending_scan_filters);
			AppendPendingScanFilters(merged_scans, right_res.pending_scan_filters);
			auto out_keys = RemapHashJoinOutputKeys(join, left_keys, right_keys);
			const SubtreeDist out_dist = out_keys.empty() ? SubtreeDist::PARTITIONED : SubtreeDist::HASH_PARTITIONED;
			return {out_dist, std::move(merged), std::move(out_keys), nullptr, std::move(merged_scans)};
		}

		// Small build-side BROADCAST avoids shuffling a large partitioned probe side and pushes Runtime Filters
		// directly to upstream Exchanges or in-stage PhysicalTableScans (broadcast-to-scan pushdown).
		const idx_t left_eff_est = EstimatePostFilterCardinality(join.children[0].get());
		const idx_t right_eff_est = EstimatePostFilterCardinality(join.children[1].get());
		if (IsPartitioned(left_res.dist) && right_broadcast_safe && right_eff_est <= BROADCAST_BUILD_ROW_THRESHOLD &&
		    CanCutOperator(join.children[1].get())) {
			const auto &orig_left = join.children[0].get();
			const auto &orig_right = join.children[1].get();
			const uint32_t r_ex = CutChildAndReplace(join, 1, right_res.dist, StageOutputRoutingKind::BROADCAST, {},
			                                         right_res.pending_input_exchanges, right_res.pending_scan_filters);
			const uint32_t build_stage_id = exchanges[r_ex].producer_stage_id;
			vector<PendingScanRuntimeFilter> merged_scans = std::move(left_res.pending_scan_filters);
			TryAttachInStageProbeRuntimeFilters(join, orig_left, orig_right, build_stage_id, /*build_is_lhs=*/false,
			                                    merged_scans);

			vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
			merged.push_back(r_ex);
			vector<uint32_t> out_keys;
			if (left_res.dist == SubtreeDist::HASH_PARTITIONED &&
			    TryRemapJoinLeftKeys(join, left_res.hash_key_cols, out_keys)) {
				return {SubtreeDist::HASH_PARTITIONED, std::move(merged), std::move(out_keys), nullptr,
				        std::move(merged_scans)};
			}
			return {SubtreeDist::PARTITIONED, std::move(merged), {}, nullptr, std::move(merged_scans)};
		}

		// Small probe-side BROADCAST (LEFT_BROADCAST) for INNER / RIGHT / RIGHT_SEMI / RIGHT_ANTI joins when LHS is
		// much smaller than a partitioned RHS: broadcasting LHS onto RHS partitions avoids shuffling large RHS.
		if (IsPartitioned(right_res.dist) && left_replicated_safe && left_eff_est <= BROADCAST_BUILD_ROW_THRESHOLD &&
		    left_eff_est <= (NumericLimits<idx_t>::Maximum() / 2) && left_eff_est * 2 < right_eff_est &&
		    CanCutOperator(join.children[0].get())) {
			const auto &orig_left = join.children[0].get();
			const auto &orig_right = join.children[1].get();
			const uint32_t l_ex = CutChildAndReplace(join, 0, left_res.dist, StageOutputRoutingKind::BROADCAST, {},
			                                         left_res.pending_input_exchanges, left_res.pending_scan_filters);
			const uint32_t left_stage_id = exchanges[l_ex].producer_stage_id;
			vector<PendingScanRuntimeFilter> merged_scans = std::move(right_res.pending_scan_filters);
			if (join.join_type == JoinType::INNER) {
				TryAttachInStageProbeRuntimeFilters(join, orig_right, orig_left, left_stage_id, /*build_is_lhs=*/true,
				                                    merged_scans);
			}

			vector<uint32_t> merged;
			merged.push_back(l_ex);
			AppendExchanges(merged, right_res.pending_input_exchanges);
			vector<uint32_t> out_keys;
			if (right_res.dist == SubtreeDist::HASH_PARTITIONED &&
			    TryRemapJoinRightKeys(join, right_res.hash_key_cols, out_keys)) {
				return {SubtreeDist::HASH_PARTITIONED, std::move(merged), std::move(out_keys), nullptr,
				        std::move(merged_scans)};
			}
			return {SubtreeDist::PARTITIONED, std::move(merged), {}, nullptr, std::move(merged_scans)};
		}

		// General parallel equality HASH_JOIN: skip HASH_REPARTITION on any side already co-partitioned on the keys.
		if (has_eq_keys) {
			if (left_co_part && CanCutOperator(join.children[1].get())) {
				const auto &orig_left = join.children[0].get();
				const auto &orig_right = join.children[1].get();
				const uint32_t r_ex =
				    CutChildAndReplace(join, 1, right_res.dist, StageOutputRoutingKind::HASH_REPARTITION, right_keys,
				                       right_res.pending_input_exchanges, right_res.pending_scan_filters);
				const uint32_t build_stage_id = exchanges[r_ex].producer_stage_id;
				vector<PendingScanRuntimeFilter> merged_scans = std::move(left_res.pending_scan_filters);
				TryAttachInStageProbeRuntimeFilters(join, orig_left, orig_right, build_stage_id, /*build_is_lhs=*/false,
				                                    merged_scans);

				vector<uint32_t> merged = std::move(left_res.pending_input_exchanges);
				merged.push_back(r_ex);
				auto out_keys = RemapHashJoinOutputKeys(join, left_keys, right_keys);
				const SubtreeDist out_dist =
				    out_keys.empty() ? SubtreeDist::PARTITIONED : SubtreeDist::HASH_PARTITIONED;
				return {out_dist, std::move(merged), std::move(out_keys), nullptr, std::move(merged_scans)};
			}
			if (right_co_part && CanCutOperator(join.children[0].get())) {
				const auto &orig_left = join.children[0].get();
				const auto &orig_right = join.children[1].get();
				const uint32_t l_ex =
				    CutChildAndReplace(join, 0, left_res.dist, StageOutputRoutingKind::HASH_REPARTITION, left_keys,
				                       left_res.pending_input_exchanges, left_res.pending_scan_filters);
				const uint32_t left_stage_id = exchanges[l_ex].producer_stage_id;
				vector<PendingScanRuntimeFilter> merged_scans = std::move(right_res.pending_scan_filters);
				if (use_shared_spool && join.join_type == JoinType::INNER &&
				    orig_left.estimated_cardinality <= (NumericLimits<idx_t>::Maximum() / 2) &&
				    orig_left.estimated_cardinality * 2 < orig_right.estimated_cardinality) {
					TryAttachInStageProbeRuntimeFilters(join, orig_right, orig_left, left_stage_id,
					                                    /*build_is_lhs=*/true, merged_scans);
				} else if (orig_right.type == PhysicalOperatorType::TABLE_SCAN) {
					const auto &right_scan = orig_right.Cast<PhysicalTableScan>();
					if (const auto *ex_bd = dynamic_cast<const ExchangeSourceBindData *>(right_scan.bind_data.get())) {
						if (ex_bd->exchange_id < exchanges.size()) {
							const uint32_t right_stage_id = exchanges[ex_bd->exchange_id].producer_stage_id;
							TryAttachCrossStageJoinRuntimeFilters(join, orig_left, orig_right, left_stage_id,
							                                      right_stage_id);
						}
					}
				}

				vector<uint32_t> merged;
				merged.push_back(l_ex);
				AppendExchanges(merged, right_res.pending_input_exchanges);
				auto out_keys = RemapHashJoinOutputKeys(join, left_keys, right_keys);
				const SubtreeDist out_dist =
				    out_keys.empty() ? SubtreeDist::PARTITIONED : SubtreeDist::HASH_PARTITIONED;
				return {out_dist, std::move(merged), std::move(out_keys), nullptr, std::move(merged_scans)};
			}
			if (CanCutOperator(join.children[0].get()) && CanCutOperator(join.children[1].get())) {
				// Save original child operator references before CutChildAndReplace swaps them with ExchangeSourceScan.
				const auto &orig_left = join.children[0].get();
				const auto &orig_right = join.children[1].get();
				const uint32_t l_ex =
				    CutChildAndReplace(join, 0, left_res.dist, StageOutputRoutingKind::HASH_REPARTITION, left_keys,
				                       left_res.pending_input_exchanges, left_res.pending_scan_filters);
				const uint32_t r_ex =
				    CutChildAndReplace(join, 1, right_res.dist, StageOutputRoutingKind::HASH_REPARTITION, right_keys,
				                       right_res.pending_input_exchanges, right_res.pending_scan_filters);
				const uint32_t left_stage_id = exchanges[l_ex].producer_stage_id;
				const uint32_t right_stage_id = exchanges[r_ex].producer_stage_id;
				TryAttachCrossStageJoinRuntimeFilters(join, orig_left, orig_right, left_stage_id, right_stage_id);

				auto out_keys = RemapHashJoinOutputKeys(join, left_keys, right_keys);
				const SubtreeDist out_dist =
				    out_keys.empty() ? SubtreeDist::PARTITIONED : SubtreeDist::HASH_PARTITIONED;
				return {out_dist, {l_ex, r_ex}, std::move(out_keys)};
			}
		}

		return GatherDistributedChildren(join, left_res, right_res);
	}

	FragmentWalkResult GatherDistributedChildren(PhysicalOperator &op, FragmentWalkResult &left_res,
	                                             FragmentWalkResult &right_res) {
		vector<uint32_t> pending;
		if (left_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(op.children[0].get())) {
			pending.push_back(CutChildAndReplace(op, 0, left_res.dist, StageOutputRoutingKind::GATHER, {},
			                                     left_res.pending_input_exchanges, left_res.pending_scan_filters));
		} else {
			AppendExchanges(pending, left_res.pending_input_exchanges);
		}
		if (right_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(op.children[1].get())) {
			pending.push_back(CutChildAndReplace(op, 1, right_res.dist, StageOutputRoutingKind::GATHER, {},
			                                     right_res.pending_input_exchanges, right_res.pending_scan_filters));
		} else {
			AppendExchanges(pending, right_res.pending_input_exchanges);
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	// Splits an eligible ungrouped aggregate into Worker-local Partial -> GATHER -> Coordinator Final (+ Projection).
	bool TrySplitPartialFinalUngroupedAggregate(PhysicalUngroupedAggregate &agg, FragmentWalkResult &child_res,
	                                            FragmentWalkResult &out_res) {
		if (agg.children.empty() || agg.aggregates.empty() || agg.types.size() != agg.aggregates.size() ||
		    !CanCutOperator(agg.children[0].get())) {
			return false;
		}

		vector<LogicalType> partial_types;
		vector<unique_ptr<Expression>> partial_exprs;
		vector<LogicalType> final_types;
		vector<unique_ptr<Expression>> final_exprs;
		vector<unique_ptr<Expression>> proj_exprs;
		bool needs_projection = false;

		for (idx_t i = 0; i < agg.aggregates.size(); i++) {
			const auto &aggr = agg.aggregates[i]->Cast<BoundAggregateExpression>();
			if (aggr.IsDistinct() || aggr.GetOrderBys() != nullptr ||
			    FunctionBinder::IsSortedAggregate(aggr.Function()) ||
			    aggr.StateExportMode() != AggregateStateExportMode::NONE) {
				return false;
			}
			const string fn_name = StringUtil::Lower(aggr.Function().GetName().GetIdentifierName());
			const LogicalType &orig_type = agg.types[i];

			if (fn_name == "sum" || fn_name == "sum_no_overflow") {
				if (aggr.GetChildren().size() != 1) {
					return false;
				}
				auto p_expr = aggr.Copy();
				const idx_t p_col = partial_exprs.size();
				const LogicalType p_type = p_expr->GetReturnType();
				partial_types.push_back(p_type);
				partial_exprs.push_back(std::move(p_expr));

				vector<unique_ptr<Expression>> f_args;
				f_args.push_back(make_uniq<BoundReferenceExpression>(p_type, static_cast<storage_t>(p_col)));
				auto f_expr = TryBindSystemAggregate(context, "sum", std::move(f_args));
				if (!f_expr) {
					return false;
				}
				const idx_t f_col = final_exprs.size();
				const LogicalType f_type = f_expr->GetReturnType();
				final_types.push_back(f_type);
				final_exprs.push_back(std::move(f_expr));

				unique_ptr<Expression> out_expr =
				    make_uniq<BoundReferenceExpression>(f_type, static_cast<storage_t>(f_col));
				if (f_type != orig_type) {
					out_expr = BoundCastExpression::AddCastToType(context, std::move(out_expr), orig_type);
					if (!out_expr || out_expr->GetReturnType() != orig_type) {
						return false;
					}
					needs_projection = true;
				}
				proj_exprs.push_back(std::move(out_expr));
			} else if (fn_name == "count_star" || fn_name == "count") {
				auto p_expr = aggr.Copy();
				const idx_t p_col = partial_exprs.size();
				const LogicalType p_type = p_expr->GetReturnType();
				partial_types.push_back(p_type);
				partial_exprs.push_back(std::move(p_expr));

				vector<unique_ptr<Expression>> f_args;
				f_args.push_back(make_uniq<BoundReferenceExpression>(p_type, static_cast<storage_t>(p_col)));
				auto f_expr = TryBindSystemAggregate(context, "sum", std::move(f_args));
				if (!f_expr) {
					return false;
				}
				const idx_t f_col = final_exprs.size();
				const LogicalType f_type = f_expr->GetReturnType();
				final_types.push_back(f_type);
				final_exprs.push_back(std::move(f_expr));

				// COALESCE(CAST(sum AS BIGINT), 0) preserves count(*) == 0 semantics even on zero upstream chunks.
				auto out_expr = BuildCoalesceZeroCountExpr(context, f_col, f_type, orig_type);
				if (!out_expr) {
					return false;
				}
				needs_projection = true;
				proj_exprs.push_back(std::move(out_expr));
			} else if (fn_name == "min" || fn_name == "max") {
				if (aggr.GetChildren().size() != 1) {
					return false;
				}
				auto p_expr = aggr.Copy();
				const idx_t p_col = partial_exprs.size();
				const LogicalType p_type = p_expr->GetReturnType();
				partial_types.push_back(p_type);
				partial_exprs.push_back(std::move(p_expr));

				vector<unique_ptr<Expression>> f_args;
				f_args.push_back(make_uniq<BoundReferenceExpression>(p_type, static_cast<storage_t>(p_col)));
				auto f_expr = TryBindSystemAggregate(context, fn_name, std::move(f_args));
				if (!f_expr) {
					return false;
				}
				const idx_t f_col = final_exprs.size();
				const LogicalType f_type = f_expr->GetReturnType();
				final_types.push_back(f_type);
				final_exprs.push_back(std::move(f_expr));

				unique_ptr<Expression> out_expr =
				    make_uniq<BoundReferenceExpression>(f_type, static_cast<storage_t>(f_col));
				if (f_type != orig_type) {
					out_expr = BoundCastExpression::AddCastToType(context, std::move(out_expr), orig_type);
					if (!out_expr || out_expr->GetReturnType() != orig_type) {
						return false;
					}
					needs_projection = true;
				}
				proj_exprs.push_back(std::move(out_expr));
			} else if (fn_name == "avg") {
				if (aggr.GetChildren().size() != 1 || orig_type.id() != LogicalTypeId::DOUBLE ||
				    !IsNumericTypeForAvg(aggr.GetChildren()[0]->GetReturnType())) {
					return false;
				}
				vector<unique_ptr<Expression>> p_sum_args;
				p_sum_args.push_back(aggr.GetChildren()[0]->Copy());
				auto p_sum = TryBindSystemAggregate(context, "sum", std::move(p_sum_args),
				                                    aggr.GetFilter() ? aggr.GetFilter()->Copy() : nullptr);

				vector<unique_ptr<Expression>> p_cnt_args;
				p_cnt_args.push_back(aggr.GetChildren()[0]->Copy());
				auto p_cnt = TryBindSystemAggregate(context, "count", std::move(p_cnt_args),
				                                    aggr.GetFilter() ? aggr.GetFilter()->Copy() : nullptr);
				if (!p_sum || !p_cnt) {
					return false;
				}

				const idx_t p_sum_col = partial_exprs.size();
				const LogicalType p_sum_type = p_sum->GetReturnType();
				partial_types.push_back(p_sum_type);
				partial_exprs.push_back(std::move(p_sum));

				const idx_t p_cnt_col = partial_exprs.size();
				const LogicalType p_cnt_type = p_cnt->GetReturnType();
				partial_types.push_back(p_cnt_type);
				partial_exprs.push_back(std::move(p_cnt));

				vector<unique_ptr<Expression>> f_sum_args;
				f_sum_args.push_back(
				    make_uniq<BoundReferenceExpression>(p_sum_type, static_cast<storage_t>(p_sum_col)));
				auto f_sum = TryBindSystemAggregate(context, "sum", std::move(f_sum_args));

				vector<unique_ptr<Expression>> f_cnt_args;
				f_cnt_args.push_back(
				    make_uniq<BoundReferenceExpression>(p_cnt_type, static_cast<storage_t>(p_cnt_col)));
				auto f_cnt = TryBindSystemAggregate(context, "sum", std::move(f_cnt_args));
				if (!f_sum || !f_cnt) {
					return false;
				}

				const idx_t f_sum_col = final_exprs.size();
				const LogicalType f_sum_type = f_sum->GetReturnType();
				final_types.push_back(f_sum_type);
				final_exprs.push_back(std::move(f_sum));

				const idx_t f_cnt_col = final_exprs.size();
				const LogicalType f_cnt_type = f_cnt->GetReturnType();
				final_types.push_back(f_cnt_type);
				final_exprs.push_back(std::move(f_cnt));

				auto avg_expr = BuildAvgProjectionExpr(context, f_sum_col, f_sum_type, f_cnt_col, f_cnt_type);
				if (!avg_expr || avg_expr->GetReturnType() != orig_type) {
					return false;
				}
				needs_projection = true;
				proj_exprs.push_back(std::move(avg_expr));
			} else {
				return false;
			}
		}

		if (!needs_projection && final_types != agg.types) {
			return false;
		}

		auto &partial_agg = physical_plan.Make<PhysicalUngroupedAggregate>(partial_types, std::move(partial_exprs),
		                                                                   /*estimated_cardinality=*/1,
		                                                                   TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		partial_agg.children.push_back(agg.children[0]);
		if (!CanCutOperator(partial_agg)) {
			return false;
		}

		const uint32_t ex_id = EmitStage(partial_agg, child_res.dist, StageOutputRoutingKind::GATHER, {},
		                                 child_res.pending_input_exchanges, {}, child_res.pending_scan_filters);
		const uint32_t producer_cnt = exchanges[ex_id].producer_count;
		auto &ex_scan = CreateExchangeSourceScan(physical_plan, partial_types, producer_cnt, query_id, ex_id, 0,
		                                         producer_cnt, use_shared_spool, spool_uri);

		auto &final_agg = physical_plan.Make<PhysicalUngroupedAggregate>(final_types, std::move(final_exprs),
		                                                                 /*estimated_cardinality=*/1,
		                                                                 TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		final_agg.children.push_back(ex_scan);

		if (needs_projection) {
			auto &final_proj = physical_plan.Make<PhysicalProjection>(agg.types, std::move(proj_exprs), 1);
			final_proj.children.push_back(final_agg);
			out_res = {SubtreeDist::LOCAL_ONLY, {ex_id}, {}, &final_proj};
		} else {
			out_res = {SubtreeDist::LOCAL_ONLY, {ex_id}, {}, &final_agg};
		}
		return true;
	}

	bool TryPreserveOrDowngradeReplicated(PhysicalOperator &op, FragmentWalkResult &child_res,
	                                      FragmentWalkResult &out_res) {
		if (child_res.dist != SubtreeDist::REPLICATED) {
			return false;
		}
		if (PhysicalOperatorHasVolatileExpression(op)) {
			out_res = {SubtreeDist::LOCAL_ONLY, {}, {}};
			return true;
		}
		if (CanCutOperator(op)) {
			out_res = std::move(child_res);
			return true;
		}
		return false;
	}

	FragmentWalkResult HandleUngroupedAggregate(PhysicalUngroupedAggregate &agg) {
		if (agg.children.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		auto child_res = WalkChild(agg, 0);
		if (child_res.dist == SubtreeDist::LOCAL_ONLY) {
			return child_res;
		}
		FragmentWalkResult rep_res;
		if (TryPreserveOrDowngradeReplicated(agg, child_res, rep_res)) {
			return rep_res;
		}

		if (IsPartitioned(child_res.dist)) {
			FragmentWalkResult split_res;
			if (TrySplitPartialFinalUngroupedAggregate(agg, child_res, split_res)) {
				return split_res;
			}
		}

		if (CanCutOperator(agg.children[0].get())) {
			const uint32_t ex_id =
			    CutChildAndReplace(agg, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
	}

	// Splits an eligible grouped aggregate into Worker-local Partial -> HASH_REPARTITION -> Worker Final (+ Proj).
	bool TrySplitPartialFinalGroupedAggregate(PhysicalOperator &orig_op,
	                                          const vector<unique_ptr<Expression>> &orig_groups,
	                                          const vector<unique_ptr<Expression>> &orig_aggregates,
	                                          const reference_map_t<const Expression, size_t> &orig_filter_indexes,
	                                          TupleDataValidityType group_validity, const vector<uint32_t> &group_keys,
	                                          FragmentWalkResult &child_res, FragmentWalkResult &out_res) {
		const idx_t group_count = orig_groups.size();
		if (orig_op.children.empty() || group_count == 0 || group_keys.size() != group_count ||
		    orig_op.types.size() != group_count + orig_aggregates.size() ||
		    !CanCutOperator(orig_op.children[0].get())) {
			return false;
		}

		const uint64_t input_rows =
		    MaxValue<uint64_t>(1ULL, static_cast<uint64_t>(orig_op.children[0].get().estimated_cardinality));
		const uint64_t raw_est_groups = MaxValue<uint64_t>(1ULL, static_cast<uint64_t>(orig_op.estimated_cardinality));
		// Parquet scans lack HLL distinct-count stats so DuckDB often propagates child cardinality unchanged;
		// apply a 10x analytical reduction prior when the estimate was not narrowed below input_rows.
		const uint64_t effective_est_groups =
		    (raw_est_groups >= input_rows) ? MaxValue<uint64_t>(1ULL, input_rows / 10ULL) : raw_est_groups;
		const auto strategy = DistributedOptimizer::ChooseAggregateStrategy(
		    /*has_value_decomposition=*/true, /*has_state_combine=*/false, input_rows, effective_est_groups, 0,
		    worker_count);
		const bool prefer_partial_final = (strategy == AggregateStrategy::VALUE_PARTIAL_FINAL) ||
		                                  (raw_est_groups <= 100000ULL) || (raw_est_groups <= input_rows / 2ULL);
		if (!prefer_partial_final) {
			return false;
		}

		// Restores the original child column index on a cloned aggregate filter before PhysicalHashAggregate rewrites
		// it.
		auto clone_restored_filter = [&](const BoundAggregateExpression &aggr, bool &ok) -> unique_ptr<Expression> {
			ok = true;
			if (!aggr.GetFilter()) {
				return nullptr;
			}
			auto it = orig_filter_indexes.find(*aggr.GetFilter());
			if (it == orig_filter_indexes.end()) {
				ok = false;
				return nullptr;
			}
			auto fcopy = aggr.GetFilter()->Copy();
			if (!fcopy || fcopy->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				ok = false;
				return nullptr;
			}
			fcopy->Cast<BoundReferenceExpression>().IndexMutable() = it->second;
			return fcopy;
		};

		vector<LogicalType> partial_types;
		vector<unique_ptr<Expression>> partial_groups;
		vector<unique_ptr<Expression>> partial_aggregates;
		vector<LogicalType> final_types;
		vector<unique_ptr<Expression>> final_groups;
		vector<unique_ptr<Expression>> final_aggregates;
		vector<unique_ptr<Expression>> proj_exprs;
		bool needs_projection = false;

		partial_types.reserve(group_count + orig_aggregates.size() * 2);
		partial_groups.reserve(group_count);
		final_types.reserve(group_count + orig_aggregates.size() * 2);
		final_groups.reserve(group_count);
		proj_exprs.reserve(orig_op.types.size());

		for (idx_t g = 0; g < group_count; g++) {
			const LogicalType &gtype = orig_groups[g]->GetReturnType();
			if (gtype != orig_op.types[g]) {
				return false;
			}
			partial_types.push_back(gtype);
			partial_groups.push_back(orig_groups[g]->Copy());
			final_types.push_back(gtype);
			final_groups.push_back(make_uniq<BoundReferenceExpression>(gtype, static_cast<storage_t>(g)));
			proj_exprs.push_back(make_uniq<BoundReferenceExpression>(gtype, static_cast<storage_t>(g)));
		}

		for (idx_t i = 0; i < orig_aggregates.size(); i++) {
			const auto &aggr = orig_aggregates[i]->Cast<BoundAggregateExpression>();
			if (aggr.IsDistinct() || aggr.GetOrderBys() != nullptr ||
			    FunctionBinder::IsSortedAggregate(aggr.Function()) ||
			    aggr.StateExportMode() != AggregateStateExportMode::NONE || !HasOnlyBoundRefChildren(aggr)) {
				return false;
			}
			const string fn_name = StringUtil::Lower(aggr.Function().GetName().GetIdentifierName());
			const LogicalType &orig_type = orig_op.types[group_count + i];

			if (fn_name == "sum" || fn_name == "sum_no_overflow") {
				if (aggr.GetChildren().size() != 1) {
					return false;
				}
				bool filter_ok = false;
				auto restored_filter = clone_restored_filter(aggr, filter_ok);
				if (!filter_ok) {
					return false;
				}
				auto p_expr = aggr.Copy();
				p_expr->Cast<BoundAggregateExpression>().GetFilterMutable() = std::move(restored_filter);
				const idx_t p_col = partial_types.size();
				const LogicalType p_type = p_expr->GetReturnType();
				partial_types.push_back(p_type);
				partial_aggregates.push_back(std::move(p_expr));

				vector<unique_ptr<Expression>> f_args;
				f_args.push_back(make_uniq<BoundReferenceExpression>(p_type, static_cast<storage_t>(p_col)));
				auto f_expr = TryBindSystemAggregate(context, "sum", std::move(f_args));
				if (!f_expr || !HasOnlyBoundRefChildren(*f_expr)) {
					return false;
				}
				const idx_t f_col = final_types.size();
				const LogicalType f_type = f_expr->GetReturnType();
				final_types.push_back(f_type);
				final_aggregates.push_back(std::move(f_expr));

				unique_ptr<Expression> out_expr =
				    make_uniq<BoundReferenceExpression>(f_type, static_cast<storage_t>(f_col));
				if (f_type != orig_type) {
					out_expr = BoundCastExpression::AddCastToType(context, std::move(out_expr), orig_type);
					if (!out_expr || out_expr->GetReturnType() != orig_type) {
						return false;
					}
					needs_projection = true;
				}
				proj_exprs.push_back(std::move(out_expr));
			} else if (fn_name == "count_star" || fn_name == "count") {
				bool filter_ok = false;
				auto restored_filter = clone_restored_filter(aggr, filter_ok);
				if (!filter_ok) {
					return false;
				}
				auto p_expr = aggr.Copy();
				p_expr->Cast<BoundAggregateExpression>().GetFilterMutable() = std::move(restored_filter);
				const idx_t p_col = partial_types.size();
				const LogicalType p_type = p_expr->GetReturnType();
				partial_types.push_back(p_type);
				partial_aggregates.push_back(std::move(p_expr));

				vector<unique_ptr<Expression>> f_args;
				f_args.push_back(make_uniq<BoundReferenceExpression>(p_type, static_cast<storage_t>(p_col)));
				auto f_expr = TryBindSystemAggregate(context, "sum", std::move(f_args));
				if (!f_expr || !HasOnlyBoundRefChildren(*f_expr)) {
					return false;
				}
				const idx_t f_col = final_types.size();
				const LogicalType f_type = f_expr->GetReturnType();
				final_types.push_back(f_type);
				final_aggregates.push_back(std::move(f_expr));

				auto out_expr = BuildCoalesceZeroCountExpr(context, f_col, f_type, orig_type);
				if (!out_expr) {
					return false;
				}
				needs_projection = true;
				proj_exprs.push_back(std::move(out_expr));
			} else if (fn_name == "min" || fn_name == "max") {
				if (aggr.GetChildren().size() != 1) {
					return false;
				}
				bool filter_ok = false;
				auto restored_filter = clone_restored_filter(aggr, filter_ok);
				if (!filter_ok) {
					return false;
				}
				auto p_expr = aggr.Copy();
				p_expr->Cast<BoundAggregateExpression>().GetFilterMutable() = std::move(restored_filter);
				const idx_t p_col = partial_types.size();
				const LogicalType p_type = p_expr->GetReturnType();
				partial_types.push_back(p_type);
				partial_aggregates.push_back(std::move(p_expr));

				vector<unique_ptr<Expression>> f_args;
				f_args.push_back(make_uniq<BoundReferenceExpression>(p_type, static_cast<storage_t>(p_col)));
				auto f_expr = TryBindSystemAggregate(context, fn_name, std::move(f_args));
				if (!f_expr || !HasOnlyBoundRefChildren(*f_expr)) {
					return false;
				}
				const idx_t f_col = final_types.size();
				const LogicalType f_type = f_expr->GetReturnType();
				final_types.push_back(f_type);
				final_aggregates.push_back(std::move(f_expr));

				unique_ptr<Expression> out_expr =
				    make_uniq<BoundReferenceExpression>(f_type, static_cast<storage_t>(f_col));
				if (f_type != orig_type) {
					out_expr = BoundCastExpression::AddCastToType(context, std::move(out_expr), orig_type);
					if (!out_expr || out_expr->GetReturnType() != orig_type) {
						return false;
					}
					needs_projection = true;
				}
				proj_exprs.push_back(std::move(out_expr));
			} else if (fn_name == "avg") {
				if (aggr.GetChildren().size() != 1 || orig_type.id() != LogicalTypeId::DOUBLE ||
				    !IsNumericTypeForAvg(aggr.GetChildren()[0]->GetReturnType())) {
					return false;
				}
				bool sum_filter_ok = false;
				auto sum_filter = clone_restored_filter(aggr, sum_filter_ok);
				bool cnt_filter_ok = false;
				auto cnt_filter = clone_restored_filter(aggr, cnt_filter_ok);
				if (!sum_filter_ok || !cnt_filter_ok) {
					return false;
				}

				vector<unique_ptr<Expression>> p_sum_args;
				p_sum_args.push_back(aggr.GetChildren()[0]->Copy());
				auto p_sum = TryBindSystemAggregate(context, "sum", std::move(p_sum_args), std::move(sum_filter));

				vector<unique_ptr<Expression>> p_cnt_args;
				p_cnt_args.push_back(aggr.GetChildren()[0]->Copy());
				auto p_cnt = TryBindSystemAggregate(context, "count", std::move(p_cnt_args), std::move(cnt_filter));
				if (!p_sum || !p_cnt || !HasOnlyBoundRefChildren(*p_sum) || !HasOnlyBoundRefChildren(*p_cnt)) {
					return false;
				}

				const idx_t p_sum_col = partial_types.size();
				const LogicalType p_sum_type = p_sum->GetReturnType();
				partial_types.push_back(p_sum_type);
				partial_aggregates.push_back(std::move(p_sum));

				const idx_t p_cnt_col = partial_types.size();
				const LogicalType p_cnt_type = p_cnt->GetReturnType();
				partial_types.push_back(p_cnt_type);
				partial_aggregates.push_back(std::move(p_cnt));

				vector<unique_ptr<Expression>> f_sum_args;
				f_sum_args.push_back(
				    make_uniq<BoundReferenceExpression>(p_sum_type, static_cast<storage_t>(p_sum_col)));
				auto f_sum = TryBindSystemAggregate(context, "sum", std::move(f_sum_args));

				vector<unique_ptr<Expression>> f_cnt_args;
				f_cnt_args.push_back(
				    make_uniq<BoundReferenceExpression>(p_cnt_type, static_cast<storage_t>(p_cnt_col)));
				auto f_cnt = TryBindSystemAggregate(context, "sum", std::move(f_cnt_args));
				if (!f_sum || !f_cnt || !HasOnlyBoundRefChildren(*f_sum) || !HasOnlyBoundRefChildren(*f_cnt)) {
					return false;
				}

				const idx_t f_sum_col = final_types.size();
				const LogicalType f_sum_type = f_sum->GetReturnType();
				final_types.push_back(f_sum_type);
				final_aggregates.push_back(std::move(f_sum));

				const idx_t f_cnt_col = final_types.size();
				const LogicalType f_cnt_type = f_cnt->GetReturnType();
				final_types.push_back(f_cnt_type);
				final_aggregates.push_back(std::move(f_cnt));

				auto avg_expr = BuildAvgProjectionExpr(context, f_sum_col, f_sum_type, f_cnt_col, f_cnt_type);
				if (!avg_expr || avg_expr->GetReturnType() != orig_type) {
					return false;
				}
				needs_projection = true;
				proj_exprs.push_back(std::move(avg_expr));
			} else {
				return false;
			}
		}

		if (!needs_projection && final_types != orig_op.types) {
			return false;
		}

		const idx_t partial_est = MinValue<idx_t>(orig_op.children[0].get().estimated_cardinality,
		                                          MaxValue<idx_t>(1, orig_op.estimated_cardinality));
		auto &partial_agg = physical_plan.Make<PhysicalHashAggregate>(
		    context, partial_types, std::move(partial_aggregates), std::move(partial_groups), vector<GroupingSet> {},
		    vector<unsafe_vector<ProjectionIndex>> {}, partial_est, group_validity,
		    TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		partial_agg.children.push_back(orig_op.children[0]);
		if (!CanCutOperator(partial_agg)) {
			return false;
		}

		vector<uint32_t> partial_group_out_cols;
		partial_group_out_cols.reserve(group_count);
		for (uint32_t g = 0; g < static_cast<uint32_t>(group_count); g++) {
			partial_group_out_cols.push_back(g);
		}

		const uint32_t ex_id =
		    EmitStage(partial_agg, child_res.dist, StageOutputRoutingKind::HASH_REPARTITION, partial_group_out_cols,
		              child_res.pending_input_exchanges, {}, child_res.pending_scan_filters);
		const uint32_t producer_cnt = exchanges[ex_id].producer_count;
		auto &ex_scan =
		    CreateExchangeSourceScan(physical_plan, partial_types, partial_est * static_cast<idx_t>(producer_cnt),
		                             query_id, ex_id, 0, producer_cnt, use_shared_spool, spool_uri);

		auto &final_agg = physical_plan.Make<PhysicalHashAggregate>(
		    context, final_types, std::move(final_aggregates), std::move(final_groups), vector<GroupingSet> {},
		    vector<unsafe_vector<ProjectionIndex>> {}, orig_op.estimated_cardinality, group_validity,
		    TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		final_agg.children.push_back(ex_scan);

		if (needs_projection) {
			auto &final_proj = physical_plan.Make<PhysicalProjection>(orig_op.types, std::move(proj_exprs),
			                                                          orig_op.estimated_cardinality);
			final_proj.children.push_back(final_agg);
			out_res = {SubtreeDist::HASH_PARTITIONED, {ex_id}, std::move(partial_group_out_cols), &final_proj};
		} else {
			out_res = {SubtreeDist::HASH_PARTITIONED, {ex_id}, std::move(partial_group_out_cols), &final_agg};
		}
		return true;
	}

	FragmentWalkResult HandleHashAggregate(PhysicalHashAggregate &agg) {
		auto child_res = WalkChild(agg, 0);
		if (child_res.dist == SubtreeDist::LOCAL_ONLY) {
			return child_res;
		}
		FragmentWalkResult rep_res;
		if (TryPreserveOrDowngradeReplicated(agg, child_res, rep_res)) {
			return rep_res;
		}

		const auto &groups = agg.grouped_aggregate_data.groups;
		const bool single_full_grouping_set =
		    agg.grouping_sets.size() <= 1 &&
		    (agg.grouping_sets.empty() || agg.grouping_sets[0].size() == groups.size()) &&
		    agg.grouped_aggregate_data.grouping_functions.empty();
		vector<uint32_t> group_keys;
		if (single_full_grouping_set && CanCutOperator(agg) && CanCutOperator(agg.children[0].get()) &&
		    ExtractGroupByKeyColumns(groups, agg.children[0].get(), group_keys)) {
			// Co-partitioned shuffle elimination: child hash keys are already a subset of group_keys.
			vector<uint32_t> out_hash_keys;
			if (TryRemapCoPartitionedGroupKeys(child_res, group_keys, out_hash_keys)) {
				return {SubtreeDist::HASH_PARTITIONED, std::move(child_res.pending_input_exchanges),
				        std::move(out_hash_keys), nullptr, std::move(child_res.pending_scan_filters)};
			}

			// Two-stage VALUE_PARTIAL_FINAL reduces shuffle volume drastically on low/moderate cardinality groups.
			FragmentWalkResult split_res;
			if (TrySplitPartialFinalGroupedAggregate(agg, groups, agg.grouped_aggregate_data.aggregates,
			                                         agg.filter_indexes, agg.group_validity, group_keys, child_res,
			                                         split_res)) {
				return split_res;
			}

			const uint32_t ex_id =
			    CutChildAndReplace(agg, 0, child_res.dist, StageOutputRoutingKind::HASH_REPARTITION, group_keys,
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			vector<uint32_t> full_group_out_cols;
			full_group_out_cols.reserve(group_keys.size());
			for (uint32_t g = 0; g < static_cast<uint32_t>(group_keys.size()); g++) {
				full_group_out_cols.push_back(g);
			}
			return {SubtreeDist::HASH_PARTITIONED, {ex_id}, std::move(full_group_out_cols)};
		}

		if (CanCutOperator(agg.children[0].get())) {
			const uint32_t ex_id =
			    CutChildAndReplace(agg, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
	}

	FragmentWalkResult HandlePerfectHashAggregate(PhysicalPerfectHashAggregate &agg) {
		auto child_res = WalkChild(agg, 0);
		if (child_res.dist == SubtreeDist::LOCAL_ONLY) {
			return child_res;
		}
		FragmentWalkResult rep_res;
		if (TryPreserveOrDowngradeReplicated(agg, child_res, rep_res)) {
			return rep_res;
		}

		vector<uint32_t> group_keys;
		if (CanCutOperator(agg) && CanCutOperator(agg.children[0].get()) &&
		    ExtractGroupByKeyColumns(agg.groups, agg.children[0].get(), group_keys)) {
			vector<uint32_t> out_hash_keys;
			if (TryRemapCoPartitionedGroupKeys(child_res, group_keys, out_hash_keys)) {
				return {SubtreeDist::HASH_PARTITIONED, std::move(child_res.pending_input_exchanges),
				        std::move(out_hash_keys), nullptr, std::move(child_res.pending_scan_filters)};
			}

			FragmentWalkResult split_res;
			if (TrySplitPartialFinalGroupedAggregate(agg, agg.groups, agg.aggregates, agg.filter_indexes,
			                                         TupleDataValidityType::CAN_HAVE_NULL_VALUES, group_keys, child_res,
			                                         split_res)) {
				return split_res;
			}

			const uint32_t ex_id =
			    CutChildAndReplace(agg, 0, child_res.dist, StageOutputRoutingKind::HASH_REPARTITION, group_keys,
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			vector<uint32_t> full_group_out_cols;
			full_group_out_cols.reserve(group_keys.size());
			for (uint32_t g = 0; g < static_cast<uint32_t>(group_keys.size()); g++) {
				full_group_out_cols.push_back(g);
			}
			return {SubtreeDist::HASH_PARTITIONED, {ex_id}, std::move(full_group_out_cols)};
		}

		if (CanCutOperator(agg.children[0].get())) {
			const uint32_t ex_id =
			    CutChildAndReplace(agg, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
	}

	FragmentWalkResult HandleTopN(PhysicalTopN &top_n) {
		if (top_n.children.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		auto child_res = WalkChild(top_n, 0);
		if (child_res.dist == SubtreeDist::LOCAL_ONLY) {
			return child_res;
		}
		FragmentWalkResult rep_res;
		if (TryPreserveOrDowngradeReplicated(top_n, child_res, rep_res)) {
			return rep_res;
		}

		if (IsPartitioned(child_res.dist) && !top_n.orders.empty() && top_n.limit != NumericLimits<idx_t>::Maximum() &&
		    top_n.offset <= NumericLimits<idx_t>::Maximum() - top_n.limit && CanCutOperator(top_n.children[0].get())) {
			const idx_t local_limit = top_n.limit + top_n.offset;
			vector<BoundOrderByNode> local_orders;
			local_orders.reserve(top_n.orders.size());
			for (const auto &ord : top_n.orders) {
				local_orders.push_back(ord.Copy());
			}
			const idx_t local_est = MinValue<idx_t>(top_n.children[0].get().estimated_cardinality, local_limit);
			auto &local_top_n =
			    physical_plan.Make<PhysicalTopN>(top_n.types, std::move(local_orders), local_limit,
			                                     /*offset=*/0, shared_ptr<DynamicFilterData>(), local_est);
			local_top_n.children.push_back(top_n.children[0]);
			if (CanCutOperator(local_top_n)) {
				// Detach cross-fragment dynamic filter from Coordinator TopN once child is cut to Workers.
				top_n.dynamic_filter.reset();
				const uint32_t ex_id = EmitStage(local_top_n, child_res.dist, StageOutputRoutingKind::GATHER, {},
				                                 child_res.pending_input_exchanges, {}, child_res.pending_scan_filters);
				const uint32_t producer_cnt = exchanges[ex_id].producer_count;
				auto &ex_scan = CreateExchangeSourceScan(physical_plan, local_top_n.types,
				                                         local_est * static_cast<idx_t>(producer_cnt), query_id, ex_id,
				                                         0, producer_cnt, use_shared_spool, spool_uri);
				top_n.children[0] = ex_scan;
				return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
			}
		}

		if (CanCutOperator(top_n.children[0].get())) {
			top_n.dynamic_filter.reset();
			const uint32_t ex_id =
			    CutChildAndReplace(top_n, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
	}

	// Recognizes DuckDB v2.0 LateMaterialization TopN (`ORDER_BY -> [PROJECTION ->] SEMI HASH_JOIN(payload_scan,
	// TOP_N(key_scan))`) and co-locates BOTH scans under the exact same per-worker SealedFileList so Worker-local
	// `file_index` values match 1-to-1 inside every Worker while pushing TopN down before GATHER.
	FragmentWalkResult HandleOrder(PhysicalOrder &order) {
		if (order.children.empty() || order.orders.empty()) {
			return HandleCoordinatorBoundary(order);
		}

		PhysicalOperator &worker_stage_root = order.children[0].get();
		PhysicalOperator *join_candidate = &worker_stage_root;
		for (idx_t depth = 0; depth < 4 && join_candidate->type == PhysicalOperatorType::PROJECTION &&
		                      join_candidate->children.size() == 1;
		     depth++) {
			join_candidate = &join_candidate->children[0].get();
		}

		if (join_candidate->type != PhysicalOperatorType::HASH_JOIN) {
			return HandleCoordinatorBoundary(order);
		}
		auto &join = join_candidate->Cast<PhysicalHashJoin>();
		if (join.join_type != JoinType::SEMI || join.predicate != nullptr || join.children.size() != 2 ||
		    join.children[1].get().type != PhysicalOperatorType::TOP_N) {
			return HandleCoordinatorBoundary(order);
		}

		auto *payload_scan = FindSingleLeafTableScan(join.children[0].get(), /*allow_filter=*/false);
		auto &inner_top_n = join.children[1].get().Cast<PhysicalTopN>();
		if (!payload_scan || inner_top_n.children.empty() || inner_top_n.orders.empty() ||
		    inner_top_n.orders.size() != order.orders.size() || inner_top_n.limit == NumericLimits<idx_t>::Maximum() ||
		    inner_top_n.offset > NumericLimits<idx_t>::Maximum() - inner_top_n.limit) {
			return HandleCoordinatorBoundary(order);
		}
		for (idx_t i = 0; i < order.orders.size(); i++) {
			if (inner_top_n.orders[i].type != order.orders[i].type ||
			    inner_top_n.orders[i].null_order != order.orders[i].null_order) {
				return HandleCoordinatorBoundary(order);
			}
		}

		auto *key_scan = FindSingleLeafTableScan(inner_top_n.children[0].get(), /*allow_filter=*/true);
		if (!key_scan || PayloadScanHasMandatoryFilter(*payload_scan)) {
			return HandleCoordinatorBoundary(order);
		}
		if (key_scan->table_filters && TableFilterSetReferencesFileIndex(*key_scan->table_filters, *key_scan)) {
			return HandleCoordinatorBoundary(order);
		}
		// Reject if any FILTER between inner_top_n and key_scan filters on local virtual `file_index`.
		for (PhysicalOperator *cur = &inner_top_n.children[0].get(); cur != nullptr && cur != key_scan;) {
			if (cur->type == PhysicalOperatorType::FILTER) {
				const auto &flt = cur->Cast<PhysicalFilter>();
				if (flt.expression && !flt.children.empty() &&
				    ExpressionReferencesFileIndexOnScan(*flt.expression, flt.children[0].get(), key_scan)) {
					return HandleCoordinatorBoundary(order);
				}
			}
			cur = (cur->children.size() == 1) ? &cur->children[0].get() : nullptr;
		}

		auto *payload_mbd = dynamic_cast<MultiFileBindData *>(payload_scan->bind_data.get());
		auto *key_mbd = dynamic_cast<MultiFileBindData *>(key_scan->bind_data.get());
		if (!payload_mbd || !key_mbd || !payload_mbd->file_list || !key_mbd->file_list ||
		    !payload_scan->function.HasSerializationCallbacks() || !key_scan->function.HasSerializationCallbacks() ||
		    !payload_scan->function.late_materialization || !payload_scan->function.get_row_id_columns ||
		    payload_scan->types.empty() || key_scan->types.empty() || !ScanUsesFileIndexVirtualColumn(*payload_scan) ||
		    !ScanUsesFileIndexVirtualColumn(*key_scan)) {
			return HandleCoordinatorBoundary(order);
		}

		// Verify join.conditions match DuckDB LateMaterialization's exact multi-column row-id keys
		// (e.g. file_index + file_row_number/rowid), rejecting arbitrary user SEMI JOINs on file_index alone.
		const auto expected_row_id_cols =
		    payload_scan->function.get_row_id_columns(context, payload_scan->bind_data.get());
		std::unordered_set<column_t> expected_row_id_set(expected_row_id_cols.begin(), expected_row_id_cols.end());
		const bool valid_row_id_schema =
		    expected_row_id_cols.size() >= 2 && join.conditions.size() == expected_row_id_cols.size() &&
		    expected_row_id_set.size() == expected_row_id_cols.size() &&
		    expected_row_id_set.count(MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) == 1 &&
		    (expected_row_id_set.count(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) == 1 ||
		     expected_row_id_set.count(COLUMN_IDENTIFIER_ROW_ID) == 1);
		if (!valid_row_id_schema) {
			return HandleCoordinatorBoundary(order);
		}
		std::unordered_set<column_t> matched_join_row_ids;
		matched_join_row_ids.reserve(join.conditions.size());
		bool join_keys_match = true;
		for (const auto &cond : join.conditions) {
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
			    cond.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_REF ||
			    cond.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_REF) {
				join_keys_match = false;
				break;
			}
			auto lhs_inlined = InlineExpressionToScan(cond.GetLHS(), join.children[0].get(), payload_scan);
			auto rhs_inlined = InlineExpressionToScan(cond.GetRHS(), inner_top_n.children[0].get(), key_scan);
			if (!lhs_inlined || !rhs_inlined || lhs_inlined->GetExpressionClass() != ExpressionClass::BOUND_REF ||
			    rhs_inlined->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				join_keys_match = false;
				break;
			}
			const auto lhs_id = static_cast<column_t>(lhs_inlined->Cast<BoundReferenceExpression>().Index());
			const auto rhs_id = static_cast<column_t>(rhs_inlined->Cast<BoundReferenceExpression>().Index());
			if (lhs_id != rhs_id || !matched_join_row_ids.insert(lhs_id).second) {
				join_keys_match = false;
				break;
			}
		}
		if (!join_keys_match || matched_join_row_ids != expected_row_id_set) {
			return HandleCoordinatorBoundary(order);
		}

		// Verify outer ORDER BY keys compare the exact same underlying scan expressions as inner TopN and never
		// order by virtual `file_index` (whose value is re-indexed per worker SealedFileList).
		for (idx_t i = 0; i < order.orders.size(); i++) {
			auto outer_inlined = order.orders[i].expression ? InlineExpressionToScan(*order.orders[i].expression,
			                                                                         worker_stage_root, payload_scan)
			                                                : nullptr;
			auto inner_inlined =
			    inner_top_n.orders[i].expression
			        ? InlineExpressionToScan(*inner_top_n.orders[i].expression, inner_top_n.children[0].get(), key_scan)
			        : nullptr;
			if (!outer_inlined || !inner_inlined || !outer_inlined->Equals(*inner_inlined) ||
			    ExpressionReferencesFileIndexOnScan(*order.orders[i].expression, worker_stage_root, payload_scan)) {
				return HandleCoordinatorBoundary(order);
			}
		}

		vector<ScanFile> files_a;
		vector<ScanFile> files_b;
		if (!ResolveScanFiles(context, *payload_scan, *payload_mbd, files_a) ||
		    !ResolveScanFiles(context, *key_scan, *key_mbd, files_b) || files_a.size() <= 1 ||
		    files_a.size() != files_b.size()) {
			return HandleCoordinatorBoundary(order);
		}
		std::unordered_set<string> seen_paths;
		seen_paths.reserve(files_a.size());
		for (idx_t i = 0; i < files_a.size(); i++) {
			if (files_a[i].file.path != files_b[i].file.path || !seen_paths.insert(files_a[i].file.path).second) {
				return HandleCoordinatorBoundary(order);
			}
		}

		// Validate order.projections against worker_stage_root.types before mutating the physical plan.
		bool is_identity_projection = false;
		if (order.projections.empty()) {
			if (order.types != worker_stage_root.types) {
				return HandleCoordinatorBoundary(order);
			}
			is_identity_projection = true;
		} else {
			if (order.projections.size() != order.types.size()) {
				return HandleCoordinatorBoundary(order);
			}
			is_identity_projection = (order.projections.size() == worker_stage_root.types.size());
			for (idx_t i = 0; i < order.projections.size(); i++) {
				const idx_t src_col = order.projections[i];
				if (src_col >= worker_stage_root.types.size() || worker_stage_root.types[src_col] != order.types[i]) {
					return HandleCoordinatorBoundary(order);
				}
				if (src_col != i) {
					is_identity_projection = false;
				}
			}
		}

		// Reject if virtual `file_index` is exposed in ORDER's final output (direct or derived through PROJECTION /
		// SEMI JOIN) so per-worker SealedFileList re-indexing can never corrupt projected `file_index` values.
		const idx_t out_col_count =
		    order.projections.empty() ? worker_stage_root.types.size() : order.projections.size();
		for (idx_t i = 0; i < out_col_count; i++) {
			const idx_t src_col = order.projections.empty() ? i : order.projections[i];
			BoundReferenceExpression out_ref(worker_stage_root.types[src_col], static_cast<storage_t>(src_col));
			if (ExpressionReferencesFileIndexOnScan(out_ref, worker_stage_root, payload_scan)) {
				return HandleCoordinatorBoundary(order);
			}
		}

		if (!CanCutOperator(worker_stage_root)) {
			return HandleCoordinatorBoundary(order);
		}

		const idx_t orig_limit = inner_top_n.limit;
		const idx_t orig_offset = inner_top_n.offset;
		const idx_t local_limit = orig_limit + orig_offset;
		vector<BoundOrderByNode> local_orders;
		local_orders.reserve(inner_top_n.orders.size());
		for (const auto &ord : inner_top_n.orders) {
			local_orders.push_back(ord.Copy());
		}
		const idx_t local_est = MinValue<idx_t>(inner_top_n.children[0].get().estimated_cardinality, local_limit);
		auto &local_top_n = physical_plan.Make<PhysicalTopN>(inner_top_n.types, std::move(local_orders), local_limit,
		                                                     /*offset=*/0, shared_ptr<DynamicFilterData>(), local_est);
		local_top_n.children.push_back(inner_top_n.children[0]);
		if (!CanCutOperator(local_top_n)) {
			return HandleCoordinatorBoundary(order);
		}

		// Assign the exact same per-worker SealedFileList to both scans so local `file_index` 0..k-1 aligns 1-to-1.
		ScanSplitPlan shared_split_plan;
		shared_split_plan.per_worker_lists = SplitScanFiles(files_a, worker_count);
		scan_plans[payload_scan] = shared_split_plan;
		scan_plans[key_scan] = shared_split_plan;
		join.children[1] = local_top_n;

		const uint32_t ex_id =
		    EmitStage(worker_stage_root, SubtreeDist::PARTITIONED, StageOutputRoutingKind::GATHER, {}, {});
		const uint32_t producer_cnt = exchanges[ex_id].producer_count;
		auto &ex_scan = CreateExchangeSourceScan(physical_plan, worker_stage_root.types,
		                                         local_est * static_cast<idx_t>(producer_cnt), query_id, ex_id, 0,
		                                         producer_cnt, use_shared_spool, spool_uri);

		vector<BoundOrderByNode> coord_orders;
		coord_orders.reserve(order.orders.size());
		for (const auto &ord : order.orders) {
			coord_orders.push_back(ord.Copy());
		}
		auto &coord_top_n =
		    physical_plan.Make<PhysicalTopN>(worker_stage_root.types, std::move(coord_orders), orig_limit, orig_offset,
		                                     shared_ptr<DynamicFilterData>(), orig_limit);
		coord_top_n.children.push_back(ex_scan);

		PhysicalOperator *coord_root = &coord_top_n;
		if (!is_identity_projection) {
			vector<unique_ptr<Expression>> proj_exprs;
			proj_exprs.reserve(order.projections.size());
			for (idx_t i = 0; i < order.projections.size(); i++) {
				const idx_t src_col = order.projections[i];
				proj_exprs.push_back(make_uniq<BoundReferenceExpression>(worker_stage_root.types[src_col],
				                                                         static_cast<storage_t>(src_col)));
			}
			auto &coord_proj = physical_plan.Make<PhysicalProjection>(order.types, std::move(proj_exprs), orig_limit);
			coord_proj.children.push_back(coord_top_n);
			coord_root = &coord_proj;
		}
		return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}, coord_root, {}};
	}

	FragmentWalkResult HandleLeftDelimJoin(PhysicalLeftDelimJoin &delim) {
		vector<uint32_t> pending;
		if (!delim.children.empty()) {
			auto lhs_res = WalkChild(delim, 0);
			if (lhs_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(delim.children[0].get())) {
				pending.push_back(CutChildAndReplace(delim, 0, lhs_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     lhs_res.pending_input_exchanges, lhs_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, lhs_res.pending_input_exchanges);
			}
		}
		// Only walk delim.join.children[1] (RHS correlated subquery); children[0] is the synthetic cached LHS scan.
		if (delim.join.children.size() >= 2) {
			auto rhs_res = WalkChild(delim.join, 1);
			if (rhs_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(delim.join.children[1].get())) {
				pending.push_back(CutChildAndReplace(delim.join, 1, rhs_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     rhs_res.pending_input_exchanges, rhs_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, rhs_res.pending_input_exchanges);
			}
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	FragmentWalkResult HandleRightDelimJoin(PhysicalRightDelimJoin &delim) {
		vector<uint32_t> pending;
		if (!delim.children.empty()) {
			auto rhs_res = WalkChild(delim, 0);
			if (rhs_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(delim.children[0].get())) {
				pending.push_back(CutChildAndReplace(delim, 0, rhs_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     rhs_res.pending_input_exchanges, rhs_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, rhs_res.pending_input_exchanges);
			}
		}
		// Only walk delim.join.children[0] (LHS correlated subquery); children[1] is the synthetic DUMMY_SCAN.
		if (!delim.join.children.empty()) {
			auto lhs_res = WalkChild(delim.join, 0);
			if (lhs_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(delim.join.children[0].get())) {
				pending.push_back(CutChildAndReplace(delim.join, 0, lhs_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     lhs_res.pending_input_exchanges, lhs_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, lhs_res.pending_input_exchanges);
			}
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	// Distributes PhysicalUnion (UNION ALL) across Workers when all branches are partitioned (or all replicated),
	// eliminating Coordinator gather bottlenecks on multi-channel TPC-DS union queries (Q02, Q05, Q14, Q33, Q56, etc.).
	FragmentWalkResult HandleUnion(PhysicalOperator &union_op) {
		if (union_op.children.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		vector<FragmentWalkResult> child_results;
		child_results.reserve(union_op.children.size());
		bool all_partitioned = true;
		bool all_replicated = true;
		for (idx_t i = 0; i < union_op.children.size(); i++) {
			auto res = WalkChild(union_op, i);
			if (!IsPartitioned(res.dist)) {
				all_partitioned = false;
			}
			if (res.dist != SubtreeDist::REPLICATED) {
				all_replicated = false;
			}
			child_results.push_back(std::move(res));
		}

		if ((all_partitioned || all_replicated) && CanCutOperator(union_op)) {
			vector<uint32_t> merged_ex;
			vector<PendingScanRuntimeFilter> merged_scans;
			for (auto &res : child_results) {
				AppendExchanges(merged_ex, res.pending_input_exchanges);
				AppendPendingScanFilters(merged_scans, res.pending_scan_filters);
			}
			const SubtreeDist out_dist = all_replicated ? SubtreeDist::REPLICATED : SubtreeDist::PARTITIONED;
			return {out_dist, std::move(merged_ex), {}, nullptr, std::move(merged_scans)};
		}

		// Mixed or non-serializable union: gather distributed children safely to Coordinator.
		vector<uint32_t> pending;
		for (idx_t i = 0; i < union_op.children.size(); i++) {
			auto &res = child_results[i];
			if (res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(union_op.children[i].get())) {
				pending.push_back(CutChildAndReplace(union_op, i, res.dist, StageOutputRoutingKind::GATHER, {},
				                                     res.pending_input_exchanges, res.pending_scan_filters));
			} else {
				AppendExchanges(pending, res.pending_input_exchanges);
			}
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	// Distributes PhysicalWindow across Workers by hash-partitioning on the common non-empty PARTITION BY keys
	// (0-shuffle when the child is already co-partitioned on a subset of the window partition keys).
	FragmentWalkResult HandleWindow(PhysicalWindow &window) {
		if (window.children.empty()) {
			return {SubtreeDist::LOCAL_ONLY, {}, {}};
		}
		auto child_res = WalkChild(window, 0);
		if (!child_res.pending_input_exchanges.empty()) {
			window.partition_info.partition_columns.clear();
		}
		if (child_res.dist == SubtreeDist::LOCAL_ONLY) {
			return child_res;
		}
		FragmentWalkResult rep_res;
		if (TryPreserveOrDowngradeReplicated(window, child_res, rep_res)) {
			return rep_res;
		}

		vector<uint32_t> common_part_keys;
		bool can_hash_partition_window = !window.is_order_dependent && !window.select_list.empty();
		const auto &child_op = window.children[0].get();
		for (idx_t i = 0; can_hash_partition_window && i < window.select_list.size(); i++) {
			const auto &expr = window.select_list[i];
			if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
				can_hash_partition_window = false;
				break;
			}
			const auto &wexpr = expr->Cast<BoundWindowExpression>();
			const auto &parts = wexpr.Partitions();
			if (parts.empty()) {
				can_hash_partition_window = false;
				break;
			}
			vector<uint32_t> keys;
			keys.reserve(parts.size());
			for (const auto &p : parts) {
				if (!p || p->GetExpressionClass() != ExpressionClass::BOUND_REF) {
					can_hash_partition_window = false;
					break;
				}
				const idx_t col_idx = p->Cast<BoundReferenceExpression>().Index();
				if (col_idx >= child_op.types.size() || HasNonBinaryCollation(child_op.types[col_idx])) {
					can_hash_partition_window = false;
					break;
				}
				keys.push_back(static_cast<uint32_t>(col_idx));
			}
			if (!can_hash_partition_window) {
				break;
			}
			if (i == 0) {
				common_part_keys = std::move(keys);
			} else if (keys != common_part_keys) {
				can_hash_partition_window = false;
				break;
			}
		}

		if (can_hash_partition_window && IsPartitioned(child_res.dist) && CanCutOperator(window)) {
			// Check whether child is already hash-partitioned on a subset of window PARTITION BY keys (0-shuffle!).
			bool co_partitioned = false;
			if (child_res.dist == SubtreeDist::HASH_PARTITIONED && !child_res.hash_key_cols.empty()) {
				co_partitioned = true;
				for (uint32_t k : child_res.hash_key_cols) {
					if (std::find(common_part_keys.begin(), common_part_keys.end(), k) == common_part_keys.end()) {
						co_partitioned = false;
						break;
					}
				}
			}
			if (co_partitioned) {
				return child_res;
			}
			if (CanCutOperator(window.children[0].get())) {
				const uint32_t ex_id = CutChildAndReplace(
				    window, 0, child_res.dist, StageOutputRoutingKind::HASH_REPARTITION, common_part_keys,
				    child_res.pending_input_exchanges, child_res.pending_scan_filters);
				return {SubtreeDist::HASH_PARTITIONED, {ex_id}, std::move(common_part_keys)};
			}
		}

		if (CanCutOperator(window.children[0].get())) {
			const uint32_t ex_id =
			    CutChildAndReplace(window, 0, child_res.dist, StageOutputRoutingKind::GATHER, {},
			                       child_res.pending_input_exchanges, child_res.pending_scan_filters);
			return {SubtreeDist::LOCAL_ONLY, {ex_id}, {}};
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(child_res.pending_input_exchanges), {}};
	}

	FragmentWalkResult HandleCTE(PhysicalCTE &cte) {
		vector<uint32_t> pending;
		for (idx_t i = 0; i < cte.children.size(); i++) {
			auto child_res = WalkChild(cte, i);
			if (child_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(cte.children[i].get())) {
				pending.push_back(CutChildAndReplace(cte, i, child_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     child_res.pending_input_exchanges,
				                                     child_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, child_res.pending_input_exchanges);
			}
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	FragmentWalkResult HandleRecursiveCTE(PhysicalOperator &rcte) {
		// Only distribute the anchor branch (children[0]); children[1] executes repeatedly per iteration.
		vector<uint32_t> pending;
		if (!rcte.children.empty()) {
			auto base_res = WalkChild(rcte, 0);
			if (base_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(rcte.children[0].get())) {
				pending.push_back(CutChildAndReplace(rcte, 0, base_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     base_res.pending_input_exchanges, base_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, base_res.pending_input_exchanges);
			}
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	FragmentWalkResult HandleCoordinatorBoundary(PhysicalOperator &op) {
		vector<uint32_t> pending;
		for (idx_t i = 0; i < op.children.size(); i++) {
			auto child_res = WalkChild(op, i);
			if (child_res.dist != SubtreeDist::LOCAL_ONLY && CanCutOperator(op.children[i].get())) {
				pending.push_back(CutChildAndReplace(op, i, child_res.dist, StageOutputRoutingKind::GATHER, {},
				                                     child_res.pending_input_exchanges,
				                                     child_res.pending_scan_filters));
			} else {
				AppendExchanges(pending, child_res.pending_input_exchanges);
			}
		}
		if (op.type == PhysicalOperatorType::ASOF_JOIN && !pending.empty()) {
			op.Cast<PhysicalAsOfJoin>().partition_infos.clear();
		}
		return {SubtreeDist::LOCAL_ONLY, std::move(pending), {}};
	}

	ClientContext &context;
	PhysicalPlan &physical_plan;
	const string &query_id;
	const string &cluster_name;
	const vector<WorkerCandidate> &workers;
	const FrozenQuerySettings &frozen_settings;
	const GlobalWorkerSettings &worker_settings;
	bool use_shared_spool = false;
	const string &spool_uri;
	uint32_t worker_count = 1;
	uint32_t next_filter_id = 0;
	std::unordered_map<const PhysicalTableScan *, ScanSplitPlan> scan_plans;
	std::unordered_map<uint32_t, const PhysicalOperator *> stage_root_ops;
	std::unordered_map<uint32_t, vector<const PhysicalTableScan *>> stage_scan_lists;
	std::set<std::tuple<uint32_t, uint32_t, uint32_t, uint32_t>> attached_cross_stage_rfs;
	std::set<std::tuple<uint32_t, uint32_t, uint32_t, uint32_t, uint32_t>> attached_scan_only_rfs;
	unique_ptr<PlanSealContext> seal_ctx;
};

//===--------------------------------------------------------------------===//
// Internal Distributed Plan TableFunction & OptimizerExtension Helpers
//===--------------------------------------------------------------------===//

struct DistributedPlanBindData : public TableFunctionData {
	shared_ptr<DistributedQueryPlan> plan;

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<DistributedPlanBindData>();
		copy->plan = plan;
		return std::move(copy);
	}

	bool Equals(const FunctionData &other_p) const override {
		const auto *other = dynamic_cast<const DistributedPlanBindData *>(&other_p);
		return other && other->plan.get() == plan.get();
	}

	bool SupportStatementCache() const override {
		return false;
	}
};

unique_ptr<GlobalTableFunctionState> DistributedPlanInitGlobal(ClientContext &context, TableFunctionInitInput &input);
void DistributedPlanScan(ClientContext &context, TableFunctionInput &data, DataChunk &output);

unique_ptr<FunctionData> DistributedPlanBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                             vector<Identifier> &) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INTERNAL_DISTRIBUTED_PLAN",
	                    "duckskein_distributed_plan is an internal operator and cannot be invoked directly from SQL");
}

QueryRegistryEntry BuildDistributedQueryRegistryEntry(ClientContext &context, const DistributedQueryPlan &plan) {
	QueryRegistryEntry reg;
	reg.query_id = plan.query_id;
	reg.role = "COORDINATOR";
	reg.has_connection_id = true;
	reg.connection_id = static_cast<uint64_t>(context.GetConnectionId());
	reg.decision = plan.has_coordinator_root_plan ? "HYBRID" : "REMOTE";
	reg.cluster_name = plan.cluster_name;
	for (idx_t i = 0; i < plan.workers.size(); i++) {
		if (i > 0) {
			reg.worker_positions += ",";
		}
		reg.worker_positions += std::to_string(i);
	}
	reg.state = "RUNNING";
	reg.started_at = Timestamp::GetCurrentTimestamp();
	reg.deadline = Timestamp::FromEpochMs(reg.started_at.value / 1000 +
	                                      static_cast<int64_t>(plan.frozen_settings.max_query_duration_ms));
	reg.tasks_live = plan.workers.size();
	weak_ptr<ClientContext> weak_ctx = context.shared_from_this();
	weak_ptr<QueryExchangeHub> weak_hub = QueryExchangeHub::Get(*context.db);
	reg.cancel_callback = [weak_ctx = std::move(weak_ctx), query_id = plan.query_id, weak_hub = std::move(weak_hub)]() {
		if (auto ctx = weak_ctx.lock()) {
			ctx->Interrupt();
		}
		if (auto hub = weak_hub.lock()) {
			hub->CancelQuery(query_id, "Cancelled by user via duckskein_cancel_query");
		}
	};
	return reg;
}

TableFunction CreateDistributedPlanTableFunction() {
	TableFunction fn(Identifier("__duckskein_distributed_plan"), {}, DistributedPlanScan, DistributedPlanBind,
	                 DistributedPlanInitGlobal);
	fn.verify_serialization = false;
	fn.projection_pushdown = false;
	fn.filter_pushdown = false;
	fn.filter_prune = false;
	fn.sampling_pushdown = false;
	fn.late_materialization = false;
	// The rows come in the order that the distributed plan defines.
	fn.order_preservation_type = OrderPreservationType::FIXED_ORDER;
	fn.global_initialization = TableFunctionInitialization::INITIALIZE_ON_EXECUTE;
	return fn;
}

struct ParallelWriteGlobalState : public GlobalTableFunctionState {
	int64_t affected_rows = 0;
	bool emitted = false;

	idx_t MaxThreads() const override {
		return 1;
	}
};

unique_ptr<FunctionData> ParallelWriteBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                           vector<Identifier> &) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INTERNAL_PARALLEL_WRITE",
	                    "__duckskein_parallel_write is an internal operator and cannot be invoked directly from SQL");
}

unique_ptr<GlobalTableFunctionState> ParallelWriteInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	if (!input.bind_data || !input.bind_data->Cast<DistributedPlanBindData>().plan) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MISSING_PARALLEL_WRITE_PLAN",
		                    "__duckskein_parallel_write initialized without DistributedQueryPlan");
	}
	const auto &plan = *input.bind_data->Cast<DistributedPlanBindData>().plan;
	auto db_state = GetDatabaseState(*context.db);

	db_state->RegisterQuery(BuildDistributedQueryRegistryEntry(context, plan));
	ScopeExit unregister_guard([&]() { db_state->UnregisterQuery(plan.query_id); });

	uint64_t bytes_exchanged = 0;
	uint64_t worker_opt_invocations = 0;
	const auto commit_res = DistributedQueryCoordinator::ExecuteParallelWritePlan(
	    context, plan, /*commit_adapter=*/nullptr, &bytes_exchanged, &worker_opt_invocations);
	db_state->UpdateQuery(plan.query_id, bytes_exchanged, 0, "FINISHED");

	auto state = make_uniq<ParallelWriteGlobalState>();
	state->affected_rows = static_cast<int64_t>(commit_res.affected_rows);
	return std::move(state);
}

void ParallelWriteScan(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<ParallelWriteGlobalState>();
	if (!state.emitted) {
		state.emitted = true;
		output.data[0].Append(Value::BIGINT(state.affected_rows));
		data.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
		return;
	}
	output.Reset();
	data.async_result = AsyncResultType::FINISHED;
}

TableFunction CreateParallelWriteTableFunction() {
	TableFunction fn(Identifier("__duckskein_parallel_write"), {}, ParallelWriteScan, ParallelWriteBind,
	                 ParallelWriteInitGlobal);
	fn.verify_serialization = false;
	fn.projection_pushdown = false;
	fn.filter_pushdown = false;
	fn.filter_prune = false;
	fn.sampling_pushdown = false;
	fn.late_materialization = false;
	fn.order_preservation_type = OrderPreservationType::NO_ORDER;
	fn.global_initialization = TableFunctionInitialization::INITIALIZE_ON_EXECUTE;
	return fn;
}

bool IsReadOnlyLogicalNode(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
	case LogicalOperatorType::LOGICAL_TRIGGER:
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
	case LogicalOperatorType::LOGICAL_COPY_DATABASE:
	case LogicalOperatorType::LOGICAL_ALTER:
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
	case LogicalOperatorType::LOGICAL_CREATE_INDEX:
	case LogicalOperatorType::LOGICAL_CREATE_SEQUENCE:
	case LogicalOperatorType::LOGICAL_CREATE_VIEW:
	case LogicalOperatorType::LOGICAL_CREATE_SCHEMA:
	case LogicalOperatorType::LOGICAL_CREATE_MACRO:
	case LogicalOperatorType::LOGICAL_CREATE_TYPE:
	case LogicalOperatorType::LOGICAL_CREATE_TRIGGER:
	case LogicalOperatorType::LOGICAL_CREATE_SECRET:
	case LogicalOperatorType::LOGICAL_DROP:
	case LogicalOperatorType::LOGICAL_PRAGMA:
	case LogicalOperatorType::LOGICAL_TRANSACTION:
	case LogicalOperatorType::LOGICAL_ATTACH:
	case LogicalOperatorType::LOGICAL_DETACH:
	case LogicalOperatorType::LOGICAL_EXPLAIN:
	case LogicalOperatorType::LOGICAL_PREPARE:
	case LogicalOperatorType::LOGICAL_EXECUTE:
	case LogicalOperatorType::LOGICAL_EXPORT:
	case LogicalOperatorType::LOGICAL_VACUUM:
	case LogicalOperatorType::LOGICAL_SET:
	case LogicalOperatorType::LOGICAL_LOAD:
	case LogicalOperatorType::LOGICAL_RESET:
	case LogicalOperatorType::LOGICAL_UPDATE_EXTENSIONS:
	case LogicalOperatorType::LOGICAL_CONNECT:
	case LogicalOperatorType::LOGICAL_DISCONNECT:
	case LogicalOperatorType::LOGICAL_EXTERNAL_RESOURCE:
	case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR:
	case LogicalOperatorType::LOGICAL_MULTI_SINK_ROOT:
		return false;
	default:
		break;
	}
	bool has_state_mutating_expr = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr_ptr) {
		if (!has_state_mutating_expr && expr_ptr && *expr_ptr && ExpressionHasStateMutatingFunction(**expr_ptr)) {
			has_state_mutating_expr = true;
		}
	});
	if (has_state_mutating_expr) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		const auto &get = op.Cast<LogicalGet>();
		if (get.table_filters.HasFilters() &&
		    TableFilterSetMatchesExpr(get.table_filters, ExpressionHasStateMutatingFunction)) {
			return false;
		}
	}
	for (const auto &child : op.children) {
		if (child && !IsReadOnlyLogicalNode(*child)) {
			return false;
		}
	}
	return true;
}

bool LogicalPlanHasTempTableScan(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		if (auto table = op.Cast<LogicalGet>().GetTable()) {
			if (table->catalog.IsTemporaryCatalog()) {
				return true;
			}
		}
	}
	for (const auto &child : op.children) {
		if (child && LogicalPlanHasTempTableScan(*child)) {
			return true;
		}
	}
	return false;
}

const MultiFileBindData *GetScannedFiles(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	return dynamic_cast<const MultiFileBindData *>(op.Cast<LogicalGet>().bind_data.get());
}

// Whether `op` is a scan that stores the rows it rejects in temporary tables. On a Worker, the client could not see
// them.
bool StoresRejects(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	const auto &options = op.Cast<LogicalGet>().named_parameters;
	const auto store_rejects = options.find("store_rejects");
	// naming one of the tables turns the option on
	return options.contains("rejects_table") || options.contains("rejects_scan") ||
	       (store_rejects != options.end() && BooleanValue::Get(store_rejects->second));
}

template <class PRED>
bool AnyLogicalOperator(const LogicalOperator &op, PRED &&matches) {
	if (matches(op)) {
		return true;
	}
	return std::any_of(op.children.begin(), op.children.end(), [&](const unique_ptr<LogicalOperator> &child) {
		return child && AnyLogicalOperator(*child, matches);
	});
}

// Whether a statement reads files or tables, that is, whether there is any work for a cluster. System functions and
// constants always belong to the Coordinator.
bool ReadsData(const LogicalOperator &plan) {
	return AnyLogicalOperator(plan, [](const LogicalOperator &op) {
		return op.type == LogicalOperatorType::LOGICAL_GET && (op.Cast<LogicalGet>().GetTable() || GetScannedFiles(op));
	});
}

// Returns why the Workers cannot take part in `query`, or an empty string if nothing in the logical plan prevents it.
string FindRefusal(ClientContext &context, const LogicalOperator &query) {
	if (!context.transaction.IsAutoCommit()) {
		return "the statement is part of an explicit transaction";
	}
	if (!IsReadOnlyLogicalNode(query)) {
		return "the statement changes data, metadata or the state of the session";
	}
	if (LogicalPlanHasTempTableScan(query)) {
		return "the statement reads a temporary table";
	}
	if (AnyLogicalOperator(query, StoresRejects)) {
		return "read_csv stores rejected rows in temporary tables";
	}
	if (!AnyLogicalOperator(query, [](const LogicalOperator &op) {
		    const auto *files = GetScannedFiles(op);
		    return files && files->file_list && files->file_list->GetTotalFileCount() > 0 &&
		           op.Cast<LogicalGet>().function.HasSerializationCallbacks();
	    })) {
		return "the statement reads no files that Workers can read";
	}
	return string();
}

// Runs PhysicalPlanGenerator on a cloned logical plan without disturbing DuckSkeinExplainState.
unique_ptr<PhysicalPlan> BuildTemporaryPhysicalPlan(ClientContext &context, unique_ptr<LogicalOperator> logical_copy) {
	auto saved_explain = context.registered_state->Get<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
	context.registered_state->Remove(DuckSkeinExplainState::STATE_KEY);
	ScopeExit restore_explain([&]() {
		context.registered_state->Remove(DuckSkeinExplainState::STATE_KEY);
		if (saved_explain) {
			context.registered_state->Insert(DuckSkeinExplainState::STATE_KEY, saved_explain);
		}
	});
	PhysicalPlanGenerator generator(context);
	return generator.Plan(std::move(logical_copy));
}

unique_ptr<LogicalGet> MakeDistributedPlanLogicalGet(Binder &binder, shared_ptr<DistributedQueryPlan> dist_plan,
                                                     const vector<LogicalType> &output_types) {
	auto bind_data = make_uniq<DistributedPlanBindData>();
	bind_data->plan = std::move(dist_plan);

	vector<Identifier> returned_names;
	vector<ColumnIndex> col_ids;
	returned_names.reserve(output_types.size());
	col_ids.reserve(output_types.size());
	for (idx_t i = 0; i < output_types.size(); i++) {
		returned_names.emplace_back(StringUtil::Format("col_%llu", static_cast<unsigned long long>(i)));
		col_ids.emplace_back(i);
	}

	auto new_get =
	    make_uniq<LogicalGet>(binder.GenerateTableIndex(), BoundTableFunction(CreateDistributedPlanTableFunction()),
	                          std::move(bind_data), output_types, std::move(returned_names));
	new_get->SetColumnIds(std::move(col_ids));
	new_get->ResolveOperatorTypes();
	return new_get;
}

unique_ptr<LogicalGet> MakeParallelWriteLogicalGet(shared_ptr<DistributedQueryPlan> dist_plan, TableIndex table_index) {
	auto bind_data = make_uniq<DistributedPlanBindData>();
	bind_data->plan = std::move(dist_plan);

	vector<LogicalType> output_types = {LogicalType::BIGINT};
	vector<Identifier> returned_names = {Identifier("Count")};
	vector<ColumnIndex> col_ids = {ColumnIndex(0)};

	auto new_get = make_uniq<LogicalGet>(table_index, BoundTableFunction(CreateParallelWriteTableFunction()),
	                                     std::move(bind_data), std::move(output_types), std::move(returned_names));
	new_get->SetColumnIds(std::move(col_ids));
	new_get->ResolveOperatorTypes();
	return new_get;
}

bool IsDefaultFilenamePattern(const FilenamePattern &pattern) {
	// DuckDB's default FilenamePattern is legacy literal "data_" followed by an offset at index 5 with no UUIDs.
	return !pattern.HasUUID() && pattern.SerializeSegments().empty() && pattern.SerializeBase() == "data_" &&
	       pattern.SerializePos() == 5;
}

void CleanupQueryOnRemoteWorkers(const DistributedQueryPlan &plan, const string &local_endpoint) {
	std::unordered_set<string> remote_endpoints;
	remote_endpoints.reserve(plan.workers.size());
	for (const auto &w : plan.workers) {
		if (!w.endpoint.empty() && w.endpoint != local_endpoint) {
			remote_endpoints.insert(w.endpoint);
		}
	}
	CleanupQueryRequest cleanup_req;
	cleanup_req.query_id = plan.query_id;
	for (const auto &ep_str : remote_endpoints) {
		try {
			const auto ep = ParseAndNormalizeEndpoint(ep_str);
			(void)WorkerRpcClient::CleanupQuery(ep, plan.worker_settings, cleanup_req, 2000);
		} catch (...) {
			// Best-effort remote hub cleanup must never mask query results or errors.
		}
	}
}

using fragment_function_t = std::function<unique_ptr<DistributedQueryPlan>(PhysicalPlan &, string &refusal)>;

// Plans `query` for the Workers and leaves the logical plan as it is. Returns nullptr and sets `refusal` if it has to
// run locally. Some reasons are found only while the physical plan is encoded, such as a function that cannot be sent.
unique_ptr<DistributedQueryPlan> TryPlanForWorkers(ClientContext &context, LogicalOperator &query,
                                                   const fragment_function_t &fragment, string &refusal) {
	try {
		auto physical_plan = BuildTemporaryPhysicalPlan(context, query.Copy(context));
		return fragment(*physical_plan, refusal);
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		if (error.Type() == ExceptionType::INTERRUPT || error.Type() == ExceptionType::INTERNAL ||
		    error.Type() == ExceptionType::FATAL) {
			throw;
		}
		refusal = error.RawMessage();
		return nullptr;
	}
}

// Leaves a statement to DuckDB. The user asked for the cluster in `force` mode, so there it is an error.
void RunLocally(ClientContext &context, const FrozenQuerySettings &settings, const string &refusal) {
	if (settings.execution == ExecutionMode::FORCE) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "NO_DISTRIBUTED_PLAN", refusal);
	}
	DUCKDB_LOG_INFO(context, "DuckSkein runs the statement locally: %s", refusal);
}

// Replaces a statement, or the part of it that Workers can run, with a scan of the distributed plan.
void PlaceStatement(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;

	if (!ReadsData(*plan)) {
		return;
	}

	const auto frozen = ReadFrozenQuerySettings(context);
	if (frozen.execution == ExecutionMode::OFF) {
		return;
	}
	const auto worker_settings = ReadGlobalWorkerSettings(context);
	auto db_state = GetDatabaseState(*context.db);
	auto &cluster_mgr = db_state->GetClusterManager();

	// Handle EXPLAIN / EXPLAIN ANALYZE (FORMAT duckskein | duckskein_json).
	if (plan->type == LogicalOperatorType::LOGICAL_EXPLAIN) {
		auto &explain = plan->Cast<LogicalExplain>();
		const string fmt = explain.format.ToString();
		if (fmt != "duckskein" && fmt != "duckskein_json") {
			return;
		}
		if (explain.children.empty() || !explain.children[0] || !FindRefusal(context, *explain.children[0]).empty()) {
			return;
		}
		auto selection =
		    cluster_mgr.SelectCluster(frozen.execution, frozen.cluster, worker_settings, /*refresh_probes=*/false);
		if (frozen.execution == ExecutionMode::AUTO &&
		    (selection.selection_source == ClusterSelectionSource::NATIVE_LOCAL ||
		     selection.available_workers.size() < 2)) {
			return;
		}
		if (selection.available_workers.empty()) {
			return;
		}

		explain.children[0]->ResolveOperatorTypes();
		const auto child_output_types = explain.children[0]->types;
		if (child_output_types.empty()) {
			return;
		}

		// Static EXPLAIN uses a deterministic query_id so repeated EXPLAIN calls yield identical snapshot_digest.
		const string query_id = (explain.explain_type == ExplainType::EXPLAIN_ANALYZE)
		                            ? GenerateDistributedQueryId()
		                            : string("duckskein_static_explain");
		auto output_names = MakeSyntheticColumnNames(child_output_types.size());
		string refusal;
		auto dist_plan = TryPlanForWorkers(
		    context, *explain.children[0],
		    [&](PhysicalPlan &physical_plan, string &reason) {
			    return PhysicalPlanFragmenter::Fragment(context, physical_plan, output_names, query_id,
			                                            selection.cluster_name, selection.available_workers, frozen,
			                                            worker_settings, reason);
		    },
		    refusal);
		if (!dist_plan) {
			return;
		}

		auto snapshot = DistributedQueryCoordinator::BuildExplainSnapshot(context, *dist_plan);
		auto explain_state =
		    context.registered_state->GetOrCreate<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
		explain_state->pending_custom_snapshot = make_shared_ptr<const DuckSkeinExplainSnapshot>(std::move(snapshot));
		explain_state->pending_custom_overlay.reset();

		if (explain.explain_type == ExplainType::EXPLAIN_ANALYZE) {
			shared_ptr<DistributedQueryPlan> shared_plan(std::move(dist_plan));
			explain.children[0] =
			    MakeDistributedPlanLogicalGet(input.optimizer.binder, std::move(shared_plan), child_output_types);
		}
		return;
	}

	// Handle distributed parallel directory Parquet writes: COPY (<query>) TO '<dir>/' (FORMAT PARQUET, ...).
	if (plan->type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
		auto &copy = plan->Cast<LogicalCopyToFile>();
		if (!context.transaction.IsAutoCommit() || copy.return_type != CopyFunctionReturnType::CHANGED_ROWS ||
		    copy.rotate || copy.batches_per_file.IsValid() || copy.file_size_bytes.IsValid() ||
		    copy.batch_size_bytes.IsValid() || copy.use_tmp_file || copy.write_partition_columns ||
		    !copy.partition_columns.empty() || !copy.order_columns.empty() ||
		    copy.partition_path_expression != nullptr || !copy.hive_file_pattern ||
		    copy.preserve_order == PreserveOrderType::PRESERVE_ORDER ||
		    !IsDefaultFilenamePattern(copy.filename_pattern) ||
		    (!copy.file_extension.empty() && !StringUtil::CIEquals(copy.file_extension, "parquet")) ||
		    copy.children.size() != 1 || !copy.children[0]) {
			return;
		}
		case_insensitive_map_t<vector<Value>> copy_options;
		if (copy.copy_info) {
			for (const auto &entry : copy.copy_info->options) {
				copy_options.emplace(entry.first.GetIdentifierName(), entry.second);
			}
		}
		if (!IsSupportedParallelParquetCopyOptions(copy.overwrite_mode, copy_options)) {
			return;
		}
		auto &fs = FileSystem::GetFileSystem(context);
		if (!ShouldUseParallelParquetDirectoryWrite(copy.function.name.GetIdentifierName(), copy.file_path,
		                                            copy.per_thread_output, copy.partition_output, fs)) {
			return;
		}
		string refusal = FindRefusal(context, *copy.children[0]);
		if (!refusal.empty()) {
			RunLocally(context, frozen, refusal);
			return;
		}
		auto selection =
		    cluster_mgr.SelectCluster(frozen.execution, frozen.cluster, worker_settings, /*refresh_probes=*/false);
		if (selection.available_workers.size() < 2) {
			RunLocally(context, frozen, "a distributed COPY needs at least two Workers");
			return;
		}

		copy.children[0]->ResolveOperatorTypes();
		const auto child_output_types = copy.children[0]->types;
		if (child_output_types.empty()) {
			return;
		}

		vector<string> write_column_names;
		write_column_names.reserve(copy.names.size());
		for (const auto &ident : copy.names) {
			write_column_names.push_back(ident.GetIdentifierName());
		}
		if (write_column_names.size() != child_output_types.size()) {
			write_column_names = MakeSyntheticColumnNames(child_output_types.size());
		}

		string compression = "snappy";
		uint64_t row_group_size =
		    copy.batch_size.IsValid() ? static_cast<uint64_t>(copy.batch_size.GetIndex()) : 122880ULL;
		if (copy.copy_info) {
			const auto comp_it = copy.copy_info->options.find(Identifier("compression"));
			if (comp_it != copy.copy_info->options.end() && !comp_it->second.empty() && !comp_it->second[0].IsNull()) {
				compression = comp_it->second[0].ToString();
			} else {
				const auto codec_it = copy.copy_info->options.find(Identifier("codec"));
				if (codec_it != copy.copy_info->options.end() && !codec_it->second.empty() &&
				    !codec_it->second[0].IsNull()) {
					compression = codec_it->second[0].ToString();
				}
			}
			const auto rgs_it = copy.copy_info->options.find(Identifier("row_group_size"));
			if (rgs_it != copy.copy_info->options.end() && !rgs_it->second.empty() && !rgs_it->second[0].IsNull()) {
				const uint64_t parsed = rgs_it->second[0].GetValue<uint64_t>();
				if (parsed > 0) {
					row_group_size = parsed;
				}
			}
		}

		const string query_id = GenerateDistributedQueryId();
		auto dist_plan = TryPlanForWorkers(
		    context, *copy.children[0],
		    [&](PhysicalPlan &physical_plan, string &reason) {
			    return PhysicalPlanFragmenter::FragmentForParallelWrite(
			        context, physical_plan, write_column_names, copy.file_path, compression, row_group_size,
			        copy.write_empty_file, copy.overwrite_mode, query_id, selection.cluster_name,
			        selection.available_workers, frozen, worker_settings, reason);
		    },
		    refusal);
		if (!dist_plan) {
			RunLocally(context, frozen, refusal);
			return;
		}

		const TableIndex copy_table_index = copy.table_index;
		shared_ptr<DistributedQueryPlan> shared_plan(std::move(dist_plan));
		plan = MakeParallelWriteLogicalGet(std::move(shared_plan), copy_table_index);
		return;
	}

	string refusal = FindRefusal(context, *plan);
	if (!refusal.empty()) {
		RunLocally(context, frozen, refusal);
		return;
	}
	auto selection =
	    cluster_mgr.SelectCluster(frozen.execution, frozen.cluster, worker_settings, /*refresh_probes=*/false);
	if (frozen.execution == ExecutionMode::AUTO &&
	    (selection.selection_source == ClusterSelectionSource::NATIVE_LOCAL ||
	     selection.available_workers.size() < 2)) {
		return;
	}
	if (selection.available_workers.empty()) {
		return;
	}

	plan->ResolveOperatorTypes();
	const auto output_types = plan->types;
	auto dist_plan = TryPlanForWorkers(
	    context, *plan,
	    [&](PhysicalPlan &physical_plan, string &reason) {
		    return PhysicalPlanFragmenter::Fragment(
		        context, physical_plan, MakeSyntheticColumnNames(output_types.size()), GenerateDistributedQueryId(),
		        selection.cluster_name, selection.available_workers, frozen, worker_settings, reason);
	    },
	    refusal);
	if (!dist_plan) {
		RunLocally(context, frozen, refusal);
		return;
	}

	shared_ptr<DistributedQueryPlan> shared_plan(std::move(dist_plan));
	plan = MakeDistributedPlanLogicalGet(input.optimizer.binder, std::move(shared_plan), output_types);
}

void DuckSkeinOptimizeFunction(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;

	// If this context is executing a Worker direct physical-plan start, record and exit immediately.
	if (auto worker_counter = context.registered_state->Get<WorkerOptimizerCountState>(WORKER_OPT_COUNTER_KEY)) {
		worker_counter->invocations.fetch_add(1, std::memory_order_relaxed);
		return;
	}

	static thread_local bool in_duckskein_optimizer = false;
	if (in_duckskein_optimizer) {
		return;
	}
	in_duckskein_optimizer = true;
	ScopeExit reset_guard([]() { in_duckskein_optimizer = false; });

	if (plan->type == LogicalOperatorType::LOGICAL_PREPARE) {
		// DuckDB plans a prepared statement that reads files again in every EXECUTE
		return;
	}
	PlaceStatement(input, plan->type == LogicalOperatorType::LOGICAL_EXECUTE ? plan->children[0] : plan);
}

NormalizedEndpoint MakeEphemeralLoopbackEndpoint() {
	NormalizedEndpoint ep;
	ep.host = "127.0.0.1";
	ep.port = 0;
	ep.canonical = "127.0.0.1:0";
	ep.is_ipv6 = false;
	ep.is_loopback = true;
	return ep;
}

// Makes a new session compute what the session of the client would compute. The position of an error refers to the
// statement of the client, which this session does not have. As JSON, an error keeps its position, which would
// otherwise be applied to the label of the stage.
void PrepareStageSession(ClientContext &context, const SessionSemanticsManifest &session_semantics) {
	session_semantics.Apply(context);
	Settings::Set<ErrorsAsJSONSetting>(context, SetScope::SESSION, Value::BOOLEAN(true));
}

[[noreturn]] void ThrowStageError(const ErrorData &error) {
	ErrorData(error.RawMessage()).Throw();
}

// Coordinates Worker stage dispatch, upstream exchange preparation, adaptive Runtime Filter merging & publication,
// cancellation propagation, and execution telemetry for both SELECT and parallel-write distributed plans.
class DistributedStageRunner {
public:
	DistributedStageRunner(ClientContext &context_p, shared_ptr<QueryExchangeHub> hub_p,
	                       const DistributedQueryPlan &plan_p, string actual_coord_endpoint_p,
	                       string write_staging_dir_p = string(), string write_request_id_p = string())
	    : context(context_p), hub(std::move(hub_p)), plan(plan_p), query_id(plan_p.query_id),
	      worker_settings(plan_p.worker_settings), actual_coord_endpoint(std::move(actual_coord_endpoint_p)),
	      write_staging_dir(std::move(write_staging_dir_p)), write_request_id(std::move(write_request_id_p)),
	      local_profile(ExecutionProfile::CurrentLocal()),
	      session_semantics(SessionSemanticsManifest::CaptureFromContext(context_p)),
	      query_deadline(std::chrono::steady_clock::now() +
	                     SafeChronoMilliseconds(plan_p.frozen_settings.max_query_duration_ms)),
	      worker_stats(plan_p.workers.size()), stage_rows(plan_p.stages.size(), 0),
	      stage_bytes(plan_p.stages.size(), 0), exchange_bytes(plan_p.exchanges.size(), 0),
	      exchange_max_part_bytes(plan_p.exchanges.size(), 0) {
		worker_endpoints.reserve(plan.workers.size());
		std::unordered_set<string> seen_endpoints;
		seen_endpoints.reserve(plan.workers.size());
		for (uint32_t p = 0; p < static_cast<uint32_t>(plan.workers.size()); p++) {
			worker_stats[p].worker_position = p;
			worker_stats[p].endpoint = plan.workers[p].endpoint;
			worker_endpoints.push_back(plan.workers[p].endpoint);
			if (!plan.workers[p].endpoint.empty() && seen_endpoints.insert(plan.workers[p].endpoint).second) {
				unique_worker_endpoints.push_back(plan.workers[p].endpoint);
			}
		}
		stage_worker_counts.reserve(plan.stages.size());
		for (const auto &stage : plan.stages) {
			stage_worker_counts.push_back(stage.worker_count);
		}
		for (idx_t i = 0; i < plan.exchanges.size(); i++) {
			exchange_id_to_idx[plan.exchanges[i].exchange_id] = i;
		}
		if (plan.is_parallel_write && plan.parallel_write_stage_id < plan.stages.size()) {
			const uint32_t writer_count = plan.stages[plan.parallel_write_stage_id].worker_count;
			collected_written_files.resize(writer_count);
			worker_write_completed.assign(writer_count, false);
		}

		live_filters.reserve(plan.runtime_filters.size());
		for (const auto &rf : plan.runtime_filters) {
			if (rf.producer_stage_id >= plan.stages.size() || rf.consumer_stage_id >= plan.stages.size()) {
				continue;
			}
			LiveRuntimeFilter lf;
			lf.desc = rf;
			const uint32_t expected_producers = MaxValue<uint32_t>(1U, plan.stages[rf.producer_stage_id].worker_count);
			const uint32_t bloom_blocks = (rf.bloom_num_blocks >= SplitBlockBloomFilter::MIN_BLOCKS &&
			                               rf.bloom_num_blocks <= SplitBlockBloomFilter::MAX_BLOCKS &&
			                               (rf.bloom_num_blocks & (rf.bloom_num_blocks - 1U)) == 0U)
			                                  ? rf.bloom_num_blocks
			                                  : 1024U;
			lf.merger = make_uniq<AdaptiveRuntimeFilterMerger>(expected_producers, bloom_blocks, rf.in_set_limit,
			                                                   RUNTIME_FILTER_MAX_BLOOM_NDV, rf.supports_min_max);
			filter_id_to_idx[rf.filter_id] = live_filters.size();
			live_filters.push_back(std::move(lf));
		}
	}

	void PrepareExchanges(DatabaseInstance &db, vector<uint32_t> *out_coordinator_gather_exchanges) {
		if (plan.use_shared_spool) {
			return;
		}
		for (const auto &ex : plan.exchanges) {
			if (ex.kind == StageOutputRoutingKind::PARALLEL_PARQUET_WRITE) {
				continue;
			}
			if (ex.kind == StageOutputRoutingKind::GATHER) {
				if (out_coordinator_gather_exchanges) {
					out_coordinator_gather_exchanges->push_back(ex.exchange_id);
				}
				hub->PrepareChannel(plan.query_id, ex.exchange_id, 0, ex.producer_count,
				                    plan.frozen_settings.exchange_credit_bytes, &BufferManager::GetBufferManager(db),
				                    ex.ordered);
			} else {
				for (uint32_t p = 0; p < ex.consumer_count; p++) {
					PrepareExchangeRequest prep;
					prep.query_id = plan.query_id;
					prep.exchange_id = ex.exchange_id;
					prep.partition_id = p;
					prep.expected_producers = ex.producer_count;
					prep.credit_limit_bytes = plan.frozen_settings.exchange_credit_bytes;
					const auto target_ep = ParseAndNormalizeEndpoint(plan.workers[p].endpoint);
					WorkerRpcClient::PrepareExchange(target_ep, plan.worker_settings, prep);
				}
			}
		}
	}

	// Waits until all threads finish while polling ClientContext::IsInterrupted and QueryExchangeHub cancellation,
	// propagating remote CANCEL_QUERY_REQ promptly without stalling on long-running Worker RPCs.
	void JoinThreadsWithInterruptWatch(vector<std::thread> &threads, const std::atomic<idx_t> &remaining,
	                                   std::mutex &done_mu, std::condition_variable &done_cv,
	                                   const string &cancel_reason) {
		while (remaining.load(std::memory_order_acquire) > 0) {
			if (CheckAndMarkTimedOut()) {
				CancelAllWorkers("Query exceeded duckskein_max_query_duration");
			} else if (context.IsInterrupted() || hub->IsQueryCancelled(query_id)) {
				MarkExternallyCancelledIfNoFailure();
				CancelAllWorkers(cancel_reason);
			}
			std::unique_lock<std::mutex> lk(done_mu);
			done_cv.wait_for(lk, std::chrono::milliseconds(20),
			                 [&]() { return remaining.load(std::memory_order_acquire) == 0; });
		}
		for (auto &t : threads) {
			if (t.joinable()) {
				t.join();
			}
		}
		threads.clear();
	}

	void JoinLaunchedWorkersWithInterruptWatch(vector<std::thread> &worker_threads, const string &cancel_reason) {
		JoinThreadsWithInterruptWatch(worker_threads, active_worker_threads, active_done_mu, active_done_cv,
		                              cancel_reason);
	}

	void LaunchWorkerStages(vector<std::thread> &worker_threads) {
		if (plan.use_shared_spool) {
			const idx_t num_stages = plan.stages.size();
			vector<bool> is_worker_stage(num_stages, false);
			idx_t worker_stage_count = 0;
			for (idx_t s = 0; s < num_stages; s++) {
				if (!plan.stages[s].is_coordinator_root) {
					is_worker_stage[s] = true;
					worker_stage_count++;
				}
			}

			std::set<std::pair<uint32_t, uint32_t>> dep_edges;
			for (idx_t s = 0; s < num_stages; s++) {
				if (!is_worker_stage[s]) {
					continue;
				}
				for (uint32_t in_ex : plan.stages[s].input_exchange_ids) {
					const auto ex_it = exchange_id_to_idx.find(in_ex);
					if (ex_it != exchange_id_to_idx.end()) {
						const uint32_t prod = plan.exchanges[ex_it->second].producer_stage_id;
						if (prod < num_stages && is_worker_stage[prod] && prod != static_cast<uint32_t>(s)) {
							dep_edges.insert({prod, static_cast<uint32_t>(s)});
						}
					}
				}
			}
			for (const auto &rf : plan.runtime_filters) {
				if (rf.producer_stage_id < num_stages && rf.consumer_stage_id < num_stages &&
				    is_worker_stage[rf.producer_stage_id] && is_worker_stage[rf.consumer_stage_id] &&
				    rf.producer_stage_id != rf.consumer_stage_id) {
					dep_edges.insert({rf.producer_stage_id, rf.consumer_stage_id});
				}
			}

			vector<vector<uint32_t>> adj(num_stages);
			vector<uint32_t> in_degree(num_stages, 0);
			for (const auto &edge : dep_edges) {
				adj[edge.first].push_back(edge.second);
				in_degree[edge.second]++;
			}

			std::priority_queue<uint32_t, vector<uint32_t>, std::greater<uint32_t>> ready;
			for (uint32_t s = 0; s < static_cast<uint32_t>(num_stages); s++) {
				if (is_worker_stage[s] && in_degree[s] == 0) {
					ready.push(s);
				}
			}

			vector<uint32_t> topo_order;
			topo_order.reserve(worker_stage_count);
			while (!ready.empty()) {
				const uint32_t u = ready.top();
				ready.pop();
				topo_order.push_back(u);
				for (uint32_t v : adj[u]) {
					in_degree[v]--;
					if (in_degree[v] == 0) {
						ready.push(v);
					}
				}
			}
			if (topo_order.size() != worker_stage_count) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "STAGE_DEPENDENCY_CYCLE",
				                    "Distributed stage DAG contains a cycle across exchange and runtime filter edges");
			}

			for (uint32_t stage_idx : topo_order) {
				if (CheckAndMarkTimedOut()) {
					CancelAllWorkers("Query exceeded duckskein_max_query_duration");
					ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
					                    "Distributed query '" + query_id + "' exceeded duckskein_max_query_duration");
				}
				if (context.IsInterrupted() || hub->IsQueryCancelled(query_id)) {
					MarkExternallyCancelledIfNoFailure();
					CancelAllWorkers("Query cancelled before SHARED_SPOOL wave");
					ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "QUERY_CANCELLED",
					                    "Distributed query '" + query_id + "' was cancelled before SHARED_SPOOL wave");
				}
				const DistributedStageDescriptor *stage_ptr = &plan.stages[stage_idx];
				{
					vector<std::thread> wave_threads;
					std::atomic<idx_t> wave_remaining {0};
					std::mutex wave_done_mu;
					std::condition_variable wave_done_cv;
					ScopeExit join_wave_guard([&]() {
						for (auto &t : wave_threads) {
							if (t.joinable()) {
								t.join();
							}
						}
					});
					wave_threads.reserve(stage_ptr->worker_count);
					for (uint32_t p = 0; p < stage_ptr->worker_count; p++) {
						SpawnTrackedWorkerThread(wave_threads, wave_remaining, wave_done_mu, wave_done_cv, stage_ptr,
						                         p);
					}
					JoinThreadsWithInterruptWatch(wave_threads, wave_remaining, wave_done_mu, wave_done_cv,
					                              "Query cancelled during SHARED_SPOOL wave");
				}
				if (WasTimedOut()) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
					                    "Distributed query '" + query_id + "' exceeded duckskein_max_query_duration");
				}
				if (context.IsInterrupted() || WasExternallyCancelled()) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "QUERY_CANCELLED",
					                    "Distributed query '" + query_id + "' was cancelled during SHARED_SPOOL wave");
				}
				if (any_worker_failed.load(std::memory_order_acquire)) {
					ThrowRemoteError(FirstWorkerError(), "WORKER_STAGE_FAILED");
				}
			}
		} else {
			if (CheckAndMarkTimedOut()) {
				CancelAllWorkers("Query exceeded duckskein_max_query_duration");
				ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
				                    "Distributed query '" + query_id + "' exceeded duckskein_max_query_duration");
			}
			if (context.IsInterrupted() || hub->IsQueryCancelled(query_id)) {
				MarkExternallyCancelledIfNoFailure();
				CancelAllWorkers("Query cancelled before worker stage launch");
				ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "QUERY_CANCELLED",
				                    "Distributed query '" + query_id + "' was cancelled before launch");
			}
			idx_t total_tasks = 0;
			for (const auto &stage : plan.stages) {
				if (!stage.is_coordinator_root) {
					total_tasks += stage.worker_count;
				}
			}
			active_worker_threads.store(0, std::memory_order_release);
			worker_threads.reserve(total_tasks);
			for (const auto &stage : plan.stages) {
				if (stage.is_coordinator_root) {
					continue;
				}
				const DistributedStageDescriptor *stage_ptr = &stage;
				for (uint32_t p = 0; p < stage.worker_count; p++) {
					SpawnTrackedWorkerThread(worker_threads, active_worker_threads, active_done_mu, active_done_cv,
					                         stage_ptr, p);
				}
			}
		}
	}

	// Idempotent cancellation dispatch: only accesses owned value members so concurrent callbacks cannot UAF `plan`.
	void CancelAllWorkers(const string &reason) {
		if (cancel_dispatched.exchange(true, std::memory_order_acq_rel)) {
			return;
		}
		std::lock_guard<std::mutex> exec_guard(cancel_exec_mutex);
		DisableUnpublishedFilters(NumericLimits<uint32_t>::Maximum());
		CancelQueryRequest cancel_req;
		cancel_req.query_id = query_id;
		cancel_req.reason = reason;
		for (const auto &ep_str : unique_worker_endpoints) {
			try {
				const auto ep = ParseAndNormalizeEndpoint(ep_str);
				WorkerRpcClient::CancelQuery(ep, worker_settings, cancel_req, 2000);
			} catch (...) {
				// Best-effort remote cancellation.
			}
		}
		hub->CancelQuery(query_id, reason);
	}

	void MarkExternallyCancelledIfNoFailure() {
		// CancelAllWorkers also cancels the query in the hub of this process, which is not an external cancellation.
		if (!any_worker_failed.load(std::memory_order_acquire) && !cancel_dispatched.load(std::memory_order_acquire)) {
			externally_cancelled.store(true, std::memory_order_release);
		}
	}

	bool WasExternallyCancelled() const {
		return externally_cancelled.load(std::memory_order_acquire);
	}

	bool CheckAndMarkTimedOut() {
		if (timed_out.load(std::memory_order_acquire)) {
			return true;
		}
		if (std::chrono::steady_clock::now() >= query_deadline) {
			timed_out.store(true, std::memory_order_release);
			return true;
		}
		return false;
	}

	bool WasTimedOut() const {
		return timed_out.load(std::memory_order_acquire);
	}

	// Prevents late cancellation callbacks from firing after teardown and waits for any in-flight CancelAllWorkers call
	// to complete before CLEANUP_QUERY_REQ releases hub state.
	void FinalizeCancellation() {
		cancel_dispatched.store(true, std::memory_order_release);
		std::lock_guard<std::mutex> exec_guard(cancel_exec_mutex);
	}

	DistributedQueryExecutionSummary BuildExecutionSummary() const {
		DistributedQueryExecutionSummary summary;
		summary.query_id = plan.query_id;
		summary.cluster_name = plan.cluster_name;
		summary.total_stages = static_cast<uint64_t>(plan.stages.size());
		summary.total_bytes_exchanged = total_bytes_sent.load(std::memory_order_relaxed);
		summary.total_worker_optimizer_invocations = total_worker_opt_invocations.load(std::memory_order_relaxed);
		summary.per_worker = worker_stats;
		summary.per_filter.reserve(live_filters.size());
		for (const auto &lf : live_filters) {
			RuntimeFilterExecutionStats rfs;
			rfs.filter_id = lf.desc.filter_id;
			const auto st = lf.merger->GetState();
			if (st == FilterPublishState::PUBLISHED) {
				rfs.state = "PUBLISHED";
			} else if (st == FilterPublishState::DISABLED) {
				rfs.state = "DISABLED";
			} else {
				rfs.state = "NOT_READY";
			}
			rfs.effective_mode = AdaptiveFilterModeToString(lf.merger->GetEffectiveMode());
			rfs.rows_before = lf.rows_before;
			rfs.rows_after = lf.rows_after;
			rfs.pruned_rows = (lf.rows_before >= lf.rows_after) ? (lf.rows_before - lf.rows_after) : 0;
			rfs.scan_pushed = lf.any_scan_pushed;
			rfs.bypassed = lf.any_bypassed;
			summary.per_filter.push_back(std::move(rfs));
		}
		return summary;
	}

	bool HasWorkerFailure() const {
		return any_worker_failed.load(std::memory_order_acquire);
	}

	string FirstWorkerError() const {
		std::lock_guard<std::mutex> guard(error_mutex);
		return first_worker_error;
	}

	const SessionSemanticsManifest &SessionSemantics() const {
		return session_semantics;
	}

	uint64_t TotalBytesSent() const {
		return total_bytes_sent.load(std::memory_order_relaxed);
	}

	uint64_t TotalWorkerOptInvocations() const {
		return total_worker_opt_invocations.load(std::memory_order_relaxed);
	}

	const vector<uint64_t> &StageRows() const {
		return stage_rows;
	}

	const vector<uint64_t> &StageBytes() const {
		return stage_bytes;
	}

	bool TryGetExchangeTelemetry(uint32_t exchange_id, uint64_t &out_bytes, uint64_t &out_max_part_bytes) const {
		const auto it = exchange_id_to_idx.find(exchange_id);
		if (it == exchange_id_to_idx.end()) {
			return false;
		}
		out_bytes = exchange_bytes[it->second];
		out_max_part_bytes = exchange_max_part_bytes[it->second];
		return true;
	}

	bool FilterAnyApplied(idx_t filter_idx) const {
		return filter_idx < live_filters.size() && live_filters[filter_idx].any_applied;
	}

	const vector<vector<WrittenFileWire>> &CollectedWrittenFiles() const {
		return collected_written_files;
	}

	const vector<bool> &WorkerWriteCompleted() const {
		return worker_write_completed;
	}

private:
	// Increments `counter` right before spawning so any mid-spawn std::thread failure keeps JoinThreads exact.
	void SpawnTrackedWorkerThread(vector<std::thread> &threads, std::atomic<idx_t> &counter, std::mutex &done_mu,
	                              std::condition_variable &done_cv, const DistributedStageDescriptor *stage_ptr,
	                              uint32_t worker_pos) {
		auto decrement_and_notify = [&counter, &done_mu, &done_cv]() {
			{
				std::lock_guard<std::mutex> lk(done_mu);
				counter.fetch_sub(1, std::memory_order_acq_rel);
			}
			done_cv.notify_all();
		};
		counter.fetch_add(1, std::memory_order_acq_rel);
		try {
			threads.emplace_back([this, stage_ptr, worker_pos, decrement_and_notify]() {
				ScopeExit notify_done(decrement_and_notify);
				RunWorkerTask(*stage_ptr, worker_pos, /*cancel_on_fail=*/true);
			});
		} catch (...) {
			decrement_and_notify();
			throw;
		}
	}

	struct LiveRuntimeFilter {
		DistributedRuntimeFilterDescriptor desc;
		unique_ptr<AdaptiveRuntimeFilterMerger> merger;
		bool published_to_consumers = false;
		uint64_t rows_before = 0;
		uint64_t rows_after = 0;
		bool any_applied = false;
		bool any_scan_pushed = false;
		bool any_bypassed = false;
	};

	StartStageRequest BuildStartRequest(const DistributedStageDescriptor &stage, uint32_t worker_pos) const {
		const string session_id = plan.workers[worker_pos].worker_session_id.empty()
		                              ? StringUtil::Format("worker-session-%u", worker_pos)
		                              : plan.workers[worker_pos].worker_session_id;

		StartStageRequest req;
		req.query_id = plan.query_id;
		req.worker_session_id = session_id;
		req.stage_id = stage.stage_id;
		req.worker_position = worker_pos;

		// Reuse the sealed PlanEnvelope wire bytes directly unless a caller mutated stage digests after sealing.
		const bool use_cached_wire =
		    worker_pos < stage.per_worker_envelope_wire_bytes.size() &&
		    !stage.per_worker_envelope_wire_bytes[worker_pos].empty() &&
		    worker_pos < stage.per_worker_sealed_pipeline_digests.size() &&
		    stage.per_worker_pipeline_digests[worker_pos] == stage.per_worker_sealed_pipeline_digests[worker_pos];
		if (use_cached_wire) {
			req.plan_envelope_bytes = stage.per_worker_envelope_wire_bytes[worker_pos];
		} else {
			PlanEnvelope env;
			env.ir_version = CURRENT_PLAN_IR_VERSION;
			env.query_id = plan.query_id;
			env.worker_session_id = session_id;
			env.worker_position = worker_pos;
			env.execution_profile = local_profile;
			env.session_semantics = session_semantics;
			env.query_settings = plan.frozen_settings;
			env.frozen_environment_digest = env.ComputeFrozenEnvironmentDigest();
			env.plan_metadata = stage.metadata;
			env.physical_plan_bytes = stage.per_worker_plan_bytes[worker_pos];
			env.physical_plan_digest = stage.per_worker_plan_digests[worker_pos];
			env.expected_pipeline_graph_digest = stage.per_worker_pipeline_digests[worker_pos];
			env.remaining_budget_ms = plan.frozen_settings.max_query_duration_ms;
			env.envelope_checksum = env.ComputeEnvelopeChecksum();
			req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(env);
		}
		req.output_routing = stage.output_routing;
		req.output_routing.producer_partition = worker_pos;
		if (plan.is_parallel_write && stage.stage_id == plan.parallel_write_stage_id) {
			req.output_routing.write_staging_dir = write_staging_dir;
			req.output_routing.write_request_id = write_request_id;
		}
		req.force_saturation = true;
		req.build_filters = stage.build_filters;
		req.probe_filters = stage.probe_filters;
		for (auto &ep : req.output_routing.target_endpoints) {
			if (ep == COORDINATOR_ENDPOINT_PLACEHOLDER) {
				ep = actual_coord_endpoint;
			}
		}
		return req;
	}

	void BroadcastRuntimeFilter(const DistributedRuntimeFilterDescriptor &desc,
	                            const PublishRuntimeFilterRequest &pub_req) {
		const uint32_t target_workers = MinValue<uint32_t>(stage_worker_counts[desc.consumer_stage_id],
		                                                   static_cast<uint32_t>(worker_endpoints.size()));
		for (uint32_t p = 0; p < target_workers; p++) {
			try {
				const auto ep = ParseAndNormalizeEndpoint(worker_endpoints[p]);
				WorkerRpcClient::PublishRuntimeFilter(ep, worker_settings, pub_req);
			} catch (...) {
				// Best-effort publication so unreachable workers never stall remaining peers.
			}
		}
	}

	void DisableUnpublishedFilters(uint32_t only_producer_stage_id) {
		vector<std::pair<DistributedRuntimeFilterDescriptor, PublishRuntimeFilterRequest>> to_publish;
		{
			std::lock_guard<std::mutex> guard(filter_mutex);
			for (auto &lf : live_filters) {
				if (lf.published_to_consumers) {
					continue;
				}
				if (only_producer_stage_id != NumericLimits<uint32_t>::Maximum() &&
				    lf.desc.producer_stage_id != only_producer_stage_id) {
					continue;
				}
				lf.merger->Disable();
				lf.published_to_consumers = true;

				PublishRuntimeFilterRequest pub_req;
				pub_req.query_id = query_id;
				pub_req.filter_id = lf.desc.filter_id;
				pub_req.filter_kind = lf.desc.filter_kind;
				pub_req.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::DISABLED);
				pub_req.disabled = true;
				to_publish.emplace_back(lf.desc, std::move(pub_req));
			}
		}
		for (const auto &entry : to_publish) {
			BroadcastRuntimeFilter(entry.first, entry.second);
		}
	}

	void RecordWorkerError(const string &what, bool notify_cancel) {
		bool first = false;
		{
			std::lock_guard<std::mutex> guard(error_mutex);
			first = first_worker_error.empty();
			// The other stages are interrupted when one of them fails. The error of that stage is the one to report,
			// also if it arrives later.
			if (first || (IsInterrupt(first_worker_error) && !IsInterrupt(what))) {
				first_worker_error = what;
			}
		}
		any_worker_failed.store(true, std::memory_order_release);
		DisableUnpublishedFilters(NumericLimits<uint32_t>::Maximum());
		if (first && notify_cancel) {
			CancelAllWorkers(what);
		}
	}

	static bool IsInterrupt(const string &what) {
		return ErrorData(what).Type() == ExceptionType::INTERRUPT;
	}

	void RunWorkerTask(const DistributedStageDescriptor &stage, uint32_t worker_pos, bool cancel_on_fail) {
		try {
			auto req = BuildStartRequest(stage, worker_pos);
			const auto target_ep = ParseAndNormalizeEndpoint(plan.workers[worker_pos].endpoint);
			const auto resp = WorkerRpcClient::StartStageTask(target_ep, plan.worker_settings, req);
			total_bytes_sent.fetch_add(resp.bytes_sent, std::memory_order_relaxed);
			total_worker_opt_invocations.fetch_add(resp.optimizer_invocations, std::memory_order_relaxed);
			{
				std::lock_guard<std::mutex> guard(telemetry_mutex);
				if (worker_pos < worker_stats.size()) {
					worker_stats[worker_pos].stages_executed += 1;
					worker_stats[worker_pos].rows_produced += resp.rows_produced;
					worker_stats[worker_pos].bytes_sent += resp.bytes_sent;
					worker_stats[worker_pos].optimizer_invocations += resp.optimizer_invocations;
				}
				if (stage.stage_id < stage_rows.size()) {
					stage_rows[stage.stage_id] += resp.rows_produced;
					stage_bytes[stage.stage_id] += resp.bytes_sent;
				}
				const auto ex_it = exchange_id_to_idx.find(stage.output_routing.exchange_id);
				if (ex_it != exchange_id_to_idx.end()) {
					exchange_bytes[ex_it->second] += resp.bytes_sent;
					exchange_max_part_bytes[ex_it->second] =
					    MaxValue<uint64_t>(exchange_max_part_bytes[ex_it->second], resp.bytes_sent);
				}
			}

			if (!resp.ok) {
				DisableUnpublishedFilters(stage.stage_id);
				const string err = resp.error_message.empty() ? "Worker stage task failed" : resp.error_message;
				RecordWorkerError(err, cancel_on_fail);
				return;
			}

			if (plan.is_parallel_write && stage.stage_id == plan.parallel_write_stage_id) {
				std::lock_guard<std::mutex> guard(written_files_mutex);
				if (worker_pos < collected_written_files.size()) {
					collected_written_files[worker_pos] = resp.written_files;
					worker_write_completed[worker_pos] = true;
				}
			}

			vector<std::pair<DistributedRuntimeFilterDescriptor, PublishRuntimeFilterRequest>> to_publish;
			if (!resp.filter_apply_stats.empty() || !resp.filter_contributions.empty()) {
				std::lock_guard<std::mutex> guard(filter_mutex);
				for (const auto &st : resp.filter_apply_stats) {
					auto it = filter_id_to_idx.find(st.filter_id);
					if (it != filter_id_to_idx.end()) {
						auto &lf = live_filters[it->second];
						lf.rows_before += st.rows_before;
						lf.rows_after += st.rows_after;
						if (st.applied) {
							lf.any_applied = true;
						}
						if (st.scan_pushed) {
							lf.any_scan_pushed = true;
						}
						if (st.bypassed) {
							lf.any_bypassed = true;
						}
					}
				}
				for (const auto &wire : resp.filter_contributions) {
					auto it = filter_id_to_idx.find(wire.filter_id);
					if (it == filter_id_to_idx.end()) {
						continue;
					}
					auto &lf = live_filters[it->second];
					AdaptiveFilterContribution contrib;
					contrib.producer_partition = wire.producer_partition;
					contrib.empty = wire.empty;
					contrib.has_bounds = wire.has_bounds;
					contrib.min_val = wire.min_val;
					contrib.max_val = wire.max_val;
					contrib.distinct_count = wire.distinct_count;
					contrib.is_string_key = wire.is_string_key;
					contrib.exact_int_keys = wire.keys;
					contrib.exact_string_keys = wire.string_keys;
					contrib.bloom_bytes = wire.bloom_bytes;
					contrib.saturated = wire.overflowed;

					lf.merger->SubmitWorkerContribution(contrib);

					const auto new_state = lf.merger->GetState();
					if (!lf.published_to_consumers && new_state != FilterPublishState::NOT_READY) {
						lf.published_to_consumers = true;
						const auto eff = lf.merger->GetEffectiveMode();
						PublishRuntimeFilterRequest pub_req;
						pub_req.query_id = plan.query_id;
						pub_req.filter_id = lf.desc.filter_id;
						pub_req.filter_kind = (eff == AdaptiveFilterMode::MIN_MAX) ? uint8_t(0) : lf.desc.filter_kind;
						pub_req.effective_mode = static_cast<uint8_t>(eff);
						pub_req.disabled = (new_state == FilterPublishState::DISABLED);
						if (!pub_req.disabled) {
							pub_req.complete_empty = (eff == AdaptiveFilterMode::COMPLETE_EMPTY);
							pub_req.has_bounds = lf.merger->GetMinMaxBounds(pub_req.min_val, pub_req.max_val);
							pub_req.bloom_keys = lf.merger->GetExactIntKeys();
							pub_req.string_keys = lf.merger->GetExactStringKeys();
							pub_req.bloom_bytes = lf.merger->GetBloomBytes();
						}
						to_publish.emplace_back(lf.desc, std::move(pub_req));
					}
				}
			}
			// Broadcast merged runtime filter artifacts outside filter_mutex to avoid holding locks over RPCs.
			for (const auto &entry : to_publish) {
				BroadcastRuntimeFilter(entry.first, entry.second);
			}
		} catch (const std::exception &ex) {
			DisableUnpublishedFilters(stage.stage_id);
			RecordWorkerError(ex.what(), cancel_on_fail);
		}
	}

	ClientContext &context;
	shared_ptr<QueryExchangeHub> hub;
	const DistributedQueryPlan &plan;
	// Owned cancellation metadata so concurrent CancelAllWorkers callbacks never dereference `plan`.
	string query_id;
	GlobalWorkerSettings worker_settings;
	vector<string> worker_endpoints;
	vector<string> unique_worker_endpoints;
	vector<uint32_t> stage_worker_counts;
	string actual_coord_endpoint;
	string write_staging_dir;
	string write_request_id;
	ExecutionProfile local_profile;
	SessionSemanticsManifest session_semantics;
	std::chrono::steady_clock::time_point query_deadline;

	std::atomic<bool> cancel_dispatched {false};
	std::atomic<bool> externally_cancelled {false};
	std::atomic<bool> timed_out {false};
	std::mutex cancel_exec_mutex;
	std::atomic<idx_t> active_worker_threads {0};
	std::mutex active_done_mu;
	std::condition_variable active_done_cv;

	std::mutex filter_mutex;
	vector<LiveRuntimeFilter> live_filters;
	std::unordered_map<uint32_t, idx_t> filter_id_to_idx;

	std::mutex telemetry_mutex;
	vector<WorkerExecutionStats> worker_stats;
	vector<uint64_t> stage_rows;
	vector<uint64_t> stage_bytes;
	std::unordered_map<uint32_t, idx_t> exchange_id_to_idx;
	vector<uint64_t> exchange_bytes;
	vector<uint64_t> exchange_max_part_bytes;

	std::mutex written_files_mutex;
	vector<vector<WrittenFileWire>> collected_written_files;
	vector<bool> worker_write_completed;

	std::atomic<uint64_t> total_bytes_sent {0};
	std::atomic<uint64_t> total_worker_opt_invocations {0};
	std::atomic<bool> any_worker_failed {false};
	mutable std::mutex error_mutex;
	string first_worker_error;
};

enum class StreamChunkStatus : uint8_t { CHUNK = 0, BLOCKED = 1, FINISHED = 2 };

// Streaming distributed query execution session shared by DistributedPlanScan (yielding one chunk per scan call)
// and DistributedQueryCoordinator::ExecuteDistributedPlan, with idempotent RAII cleanup on EOF, error, or early LIMIT.
class DistributedExecutionSession {
public:
	DistributedExecutionSession(ClientContext &context_p, shared_ptr<const DistributedQueryPlan> owned_plan_p,
	                            const DistributedQueryPlan *raw_plan_p, string coordinator_endpoint_p,
	                            bool register_in_db_state_p)
	    : context(context_p), owned_plan(std::move(owned_plan_p)), plan(owned_plan ? *owned_plan : *raw_plan_p),
	      coordinator_endpoint(std::move(coordinator_endpoint_p)), register_in_db_state(register_in_db_state_p),
	      db(*context_p.db), hub(QueryExchangeHub::Get(db)), runtime_state(WorkerRpcRuntimeState::Get(db)),
	      db_state(GetDatabaseState(db)), fs(FileSystem::GetFileSystem(context_p)) {
	}

	~DistributedExecutionSession() {
		// Idempotent fallback teardown for early LIMIT, exceptions, or aborted streaming reads.
		FinishAndCleanupNoThrow(/*finished_cleanly=*/false);
	}

	DistributedExecutionSession(const DistributedExecutionSession &) = delete;
	DistributedExecutionSession &operator=(const DistributedExecutionSession &) = delete;

	void Start() {
		if (plan.workers.empty() || plan.stages.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_DISTRIBUTED_PLAN",
			                    "DistributedQueryPlan must contain at least one worker and one stage");
		}
		started = true;

		try {
			runtime_state->TryGetBoundEndpoint(local_endpoint);

			if (register_in_db_state) {
				db_state->RegisterQuery(BuildDistributedQueryRegistryEntry(context, plan));
				query_registered = true;
			}

			if (plan.use_shared_spool) {
				const string query_dir = SharedSpoolExchange::BuildQueryDirectoryPath(plan.spool_uri, plan.query_id);
				fs.CreateDirectoriesRecursive(query_dir);
			}

			// Reuse the DatabaseInstance's active WorkerRpcServer when present; otherwise bind an ephemeral loopback
			// receiver.
			string actual_coord_endpoint = coordinator_endpoint;
			if (!plan.use_shared_spool) {
				if (actual_coord_endpoint.empty() && !local_endpoint.empty()) {
					actual_coord_endpoint = local_endpoint;
				}
				if (actual_coord_endpoint.empty()) {
					TlsMode actual_tls = TlsMode::PLAINTEXT_LOOPBACK;
					auto listener =
					    TcpListener::Bind(MakeEphemeralLoopbackEndpoint(), plan.worker_settings, actual_tls);
					auto handlers = DistributedQueryCoordinator::BuildWorkerRpcHandlers(
					    db, plan.worker_settings, listener->BoundEndpoint().canonical, "coord-" + plan.query_id);
					ephemeral_coord_server = make_uniq<WorkerRpcServer>(std::move(listener), std::move(handlers));
					ephemeral_coord_server->Start();
					actual_coord_endpoint = ephemeral_coord_server->BoundEndpoint().canonical;
				}
			}

			runner = make_shared_ptr<DistributedStageRunner>(context, hub, plan, actual_coord_endpoint);
			weak_ptr<DistributedStageRunner> weak_runner = runner;
			runner_cancel_handle = hub->RegisterCancelCallback(plan.query_id, [weak_runner]() {
				if (auto r = weak_runner.lock()) {
					r->MarkExternallyCancelledIfNoFailure();
					r->CancelAllWorkers("Query cancelled via QueryExchangeHub");
				}
			});
			has_runner_cancel_handle = true;

			runner->PrepareExchanges(db, &coordinator_gather_exchanges);
			runner->LaunchWorkerStages(worker_threads);

			if (plan.has_coordinator_root_plan) {
				coord_con = make_uniq<Connection>(Connection::CreateInternal(context));
				auto &coord_ctx = *coord_con->context;
				PrepareStageSession(coord_ctx, runner->SessionSemantics());
				weak_ptr<ClientContext> weak_coord_ctx = coord_con->context;
				coord_cancel_handle = hub->RegisterCancelCallback(plan.query_id, [weak_coord_ctx]() {
					if (auto ctx = weak_coord_ctx.lock()) {
						ctx->Interrupt();
					}
				});
				has_coord_cancel_handle = true;
				if (hub->IsQueryCancelled(plan.query_id) || context.IsInterrupted()) {
					coord_ctx.Interrupt();
				}

				PhysicalPlanStartRequest start_req;
				start_req.metadata = plan.coordinator_root_metadata;
				// This plan produces the rows of the query, so it needs the collector that keeps the order the plan
				// defines, chosen by the rules of a local query.
				start_req.metadata.collector_mode = PhysicalPlanCollectorMode::CUSTOM_COLLECTOR;
				start_req.metadata.custom_collector_factory = PhysicalResultCollector::GetResultCollector;
				start_req.retain_result = false;
				const auto *plan_ptr = &plan;
				start_req.plan_factory = [plan_ptr](ClientContext &ctx) {
					ConstBytesReadStream stream(plan_ptr->coordinator_root_plan_bytes.data(),
					                            plan_ptr->coordinator_root_plan_bytes.size());
					bound_parameter_map_t params;
					return PhysicalPlanCodec::Deserialize(ctx, stream, params);
				};

				auto query_result = coord_ctx.SubmitPhysicalPlan(std::move(start_req));
				if (query_result->HasError()) {
					ThrowStageError(query_result->GetErrorObject());
				}
				coord_result_stream = make_uniq<QueryResultStream<ChunkFormat>>(std::move(query_result));
			} else if (plan.use_shared_spool) {
				if (plan.root_gather_exchange_id >= plan.exchanges.size()) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MISSING_ROOT_GATHER_EXCHANGE",
					                    "Coordinator root gather exchange descriptor is out of range");
				}
				const auto &ex = plan.exchanges[plan.root_gather_exchange_id];
				spool_exchange_id = ex.exchange_id;
				spool_segments.reserve(ex.producer_count);
				for (uint32_t prod = 0; prod < ex.producer_count; prod++) {
					const uint32_t seg_key = MakeSpoolSegmentPartitionKey(0, prod);
					SpoolTarget target;
					target.segment_key = seg_key;
					target.segment_path =
					    SharedSpoolExchange::BuildSegmentPath(plan.spool_uri, plan.query_id, ex.exchange_id, seg_key);
					spool_segments.push_back(std::move(target));
				}
			} else {
				root_gather_channel = hub->GetChannel(plan.query_id, plan.root_gather_exchange_id, 0);
				if (!root_gather_channel) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MISSING_ROOT_GATHER_CHANNEL",
					                    "Coordinator root gather channel was not prepared");
				}
			}
		} catch (...) {
			HandleConsumerFailureAndRethrow();
		}
	}

	StreamChunkStatus NextChunk(DataChunk &output, const InterruptState *interrupt_state, bool can_park_async) {
		if (finalized) {
			return StreamChunkStatus::FINISHED;
		}
		try {
			if (runner && runner->CheckAndMarkTimedOut()) {
				if (coord_con && coord_con->context) {
					coord_con->context->Interrupt();
				}
				ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
				                    "Distributed query '" + plan.query_id + "' exceeded duckskein_max_query_duration");
			}
			if (context.IsInterrupted()) {
				if (coord_con && coord_con->context) {
					coord_con->context->Interrupt();
				}
				throw InterruptException();
			}
			if (plan.has_coordinator_root_plan) {
				while (true) {
					auto chunk = coord_result_stream->Fetch();
					if (!chunk) {
						if (coord_result_stream->HasError()) {
							ThrowStageError(coord_result_stream->GetErrorObject());
						}
						// Detect early-stop roots (e.g. LIMIT) where Coordinator finished before all upstream gather
						// EOS arrived.
						if (!plan.use_shared_spool && runner && !runner->HasWorkerFailure()) {
							auto &allocator = Allocator::Get(context);
							for (uint32_t ex_id : coordinator_gather_exchanges) {
								auto ch = hub->GetChannel(plan.query_id, ex_id, 0);
								if (!ch) {
									continue;
								}
								DataChunk probe_chunk;
								DataChunkFrameHeader probe_hdr;
								if (ch->PopChunkAsync(allocator, probe_chunk, probe_hdr, InterruptState()) !=
								    PopStatus::FINISHED) {
									early_stop_cancelled = true;
									break;
								}
							}
							if (early_stop_cancelled) {
								if (has_runner_cancel_handle) {
									hub->UnregisterCancelCallback(plan.query_id, runner_cancel_handle);
									has_runner_cancel_handle = false;
								}
								runner->CancelAllWorkers("Coordinator root completed early (LIMIT/early-stop)");
								hub->CancelQuery(plan.query_id, "early_stop");
							}
						}
						FinishAndCleanup(/*finished_cleanly=*/true);
						return StreamChunkStatus::FINISHED;
					}
					if (chunk->size() > 0) {
						coord_output_rows += static_cast<uint64_t>(chunk->size());
						output.Move(*chunk);
						return StreamChunkStatus::CHUNK;
					}
				}
			}

			auto &allocator = Allocator::Get(context);
			if (plan.use_shared_spool) {
				while (true) {
					if (!spool_reader) {
						if (spool_segment_idx >= spool_segments.size()) {
							FinishAndCleanup(/*finished_cleanly=*/true);
							return StreamChunkStatus::FINISHED;
						}
						const auto &seg = spool_segments[spool_segment_idx];
						spool_reader = make_uniq<SharedSpoolSegmentReader>(fs, seg.segment_path, spool_exchange_id,
						                                                   seg.segment_key);
					}
					DataChunk decoded;
					if (!spool_reader->NextChunk(allocator, decoded)) {
						spool_reader.reset();
						spool_segment_idx++;
						continue;
					}
					if (decoded.size() > 0) {
						coord_output_rows += static_cast<uint64_t>(decoded.size());
						output.Move(decoded);
						return StreamChunkStatus::CHUNK;
					}
				}
			}

			while (true) {
				DataChunk decoded;
				DataChunkFrameHeader hdr;
				const PopStatus status =
				    (can_park_async && interrupt_state != nullptr)
				        ? root_gather_channel->PopChunkAsync(allocator, decoded, hdr, *interrupt_state)
				        : root_gather_channel->PopChunkBlocking(allocator, decoded, hdr, context);
				if (status == PopStatus::CHUNK) {
					if (decoded.size() > 0) {
						coord_output_rows += static_cast<uint64_t>(decoded.size());
						output.Move(decoded);
						return StreamChunkStatus::CHUNK;
					}
					continue;
				}
				if (status == PopStatus::BLOCKED) {
					return StreamChunkStatus::BLOCKED;
				}
				FinishAndCleanup(/*finished_cleanly=*/true);
				return StreamChunkStatus::FINISHED;
			}
		} catch (...) {
			HandleConsumerFailureAndRethrow();
		}
	}

	uint64_t TotalBytesExchanged() const {
		return final_bytes_exchanged;
	}

	uint64_t TotalWorkerOptInvocations() const {
		return final_worker_opt_invocations;
	}

private:
	struct SpoolTarget {
		string segment_path;
		uint32_t segment_key = 0;
	};

	void PopulateExplainAnalyzeOverlayIfApplicable(const DistributedQueryExecutionSummary &summary) {
		auto explain_state = context.registered_state->Get<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
		if (!explain_state || explain_state->last_finalized_kind != PhysicalPlanFinalizationKind::EXPLAIN_ANALYZE ||
		    !explain_state->sealed_snapshot ||
		    (!StringUtil::CIEquals(explain_state->last_explain_format, "duckskein") &&
		     !StringUtil::CIEquals(explain_state->last_explain_format, "duckskein_json"))) {
			return;
		}

		DuckSkeinRuntimeProfileOverlay overlay;
		overlay.overlay_kind = "ANALYZE_SUCCESS";
		overlay.runtime_replan = false;
		overlay.terminal_class = "SUCCEEDED";

		for (const auto &ws : summary.per_worker) {
			WorkerTargetActual wta;
			wta.position = ws.worker_position;
			wta.endpoint = ws.endpoint;
			wta.start_state = (ws.stages_executed > 0) ? "STARTED" : "UNUSED";
			overlay.worker_targets.push_back(std::move(wta));
		}

		const auto &stage_rows = runner->StageRows();
		const auto &stage_bytes = runner->StageBytes();
		for (const auto &stage : plan.stages) {
			FragmentActual fa;
			fa.fragment_id = StringUtil::Format("F%u", stage.stage_id);
			if (stage.is_coordinator_root) {
				fa.actual_rows = coord_output_rows;
				fa.actual_bytes = coord_output_rows * 64ULL;
			} else if (stage.stage_id < stage_rows.size()) {
				fa.actual_rows = stage_rows[stage.stage_id];
				fa.actual_bytes = stage_bytes[stage.stage_id];
			}
			overlay.fragments_actual.push_back(std::move(fa));
		}
		if (!plan.has_coordinator_root_plan) {
			FragmentActual gather_fa;
			gather_fa.fragment_id = StringUtil::Format("F%u", static_cast<uint32_t>(plan.stages.size()));
			gather_fa.actual_rows = coord_output_rows;
			gather_fa.actual_bytes = coord_output_rows * 64ULL;
			overlay.fragments_actual.push_back(std::move(gather_fa));
		}

		for (const auto &ex : plan.exchanges) {
			ExchangeActual ea;
			ea.exchange_id = StringUtil::Format("E%u", ex.exchange_id);
			uint64_t ex_bytes = 0;
			uint64_t ex_max_bytes = 0;
			if (runner->TryGetExchangeTelemetry(ex.exchange_id, ex_bytes, ex_max_bytes)) {
				ea.bytes = ex_bytes;
				ea.max_partition_bytes = ex_max_bytes;
			}
			ea.credit_stall_ms = 0.0;
			overlay.exchanges_actual.push_back(std::move(ea));
		}

		for (idx_t i = 0; i < summary.per_filter.size(); i++) {
			const auto &rfs = summary.per_filter[i];
			FilterActual fa;
			fa.filter_id = StringUtil::Format("RF%u", rfs.filter_id);
			fa.state = rfs.state;
			fa.consumer_states.push_back(runner->FilterAnyApplied(i) ? "APPLIED" : "PASS_ALL");
			fa.rows_before = rfs.rows_before;
			fa.rows_after = rfs.rows_after;
			overlay.filters_actual.push_back(std::move(fa));
		}

		overlay.profile_completeness.push_back({"COORDINATOR", "COMPLETE"});
		for (const auto &ws : summary.per_worker) {
			overlay.profile_completeness.push_back({StringUtil::Format("WORKER_%u", ws.worker_position), "COMPLETE"});
		}
		SealRuntimeOverlay(overlay, explain_state->sealed_snapshot->snapshot_digest);
		explain_state->pending_custom_overlay =
		    make_shared_ptr<const DuckSkeinRuntimeProfileOverlay>(std::move(overlay));
	}

	void TeardownResources(bool finished_cleanly, const char *cancel_reason, bool *out_worker_failed,
	                       string *out_first_worker_error, bool *out_externally_cancelled) {
		if (!started || finalized) {
			return;
		}
		finalized = true;

		// Cancel workers and interrupt internal coordinator connection first when terminating early so any blocked
		// exchange pops wake immediately before joining worker threads and closing local handles. Unregister the
		// runner cancel callback before CancelAllWorkers so internal teardown never falsely marks externally_cancelled.
		if (!finished_cleanly) {
			if (has_runner_cancel_handle) {
				hub->UnregisterCancelCallback(plan.query_id, runner_cancel_handle);
				has_runner_cancel_handle = false;
			}
			if (coord_con && coord_con->context) {
				coord_con->context->Interrupt();
			}
			if (runner) {
				if (context.IsInterrupted()) {
					runner->MarkExternallyCancelledIfNoFailure();
				}
				runner->CancelAllWorkers(cancel_reason);
			}
		}

		if (has_coord_cancel_handle) {
			hub->UnregisterCancelCallback(plan.query_id, coord_cancel_handle);
			has_coord_cancel_handle = false;
		}
		coord_result_stream.reset();
		coord_con.reset();
		spool_reader.reset();
		root_gather_channel.reset();

		if (runner) {
			runner->JoinLaunchedWorkersWithInterruptWatch(worker_threads, cancel_reason);
		}

		if (has_runner_cancel_handle) {
			hub->UnregisterCancelCallback(plan.query_id, runner_cancel_handle);
			has_runner_cancel_handle = false;
		}
		if (runner) {
			runner->FinalizeCancellation();
		}

		if (ephemeral_coord_server) {
			ephemeral_coord_server->Stop();
			ephemeral_coord_server.reset();
		}

		const bool worker_failed = runner && runner->HasWorkerFailure();
		const string first_err = worker_failed ? runner->FirstWorkerError() : string();
		const bool ext_cancelled = runner && runner->WasExternallyCancelled();
		if (out_worker_failed) {
			*out_worker_failed = worker_failed;
		}
		if (out_first_worker_error) {
			*out_first_worker_error = first_err;
		}
		if (out_externally_cancelled) {
			*out_externally_cancelled = ext_cancelled;
		}

		if (runner) {
			final_bytes_exchanged = runner->TotalBytesSent();
			final_worker_opt_invocations = runner->TotalWorkerOptInvocations();
		}

		if (finished_cleanly && runner && !(worker_failed && !early_stop_cancelled)) {
			const auto summary = runner->BuildExecutionSummary();
			runtime_state->RecordExecutionSummary(summary);
			PopulateExplainAnalyzeOverlayIfApplicable(summary);
			if (query_registered) {
				db_state->UpdateQuery(plan.query_id, final_bytes_exchanged, 0, "FINISHED");
			}
		}

		CleanupQueryOnRemoteWorkers(plan, local_endpoint);
		hub->CleanupQuery(plan.query_id);
		if (plan.use_shared_spool && !plan.spool_uri.empty()) {
			try {
				SharedSpoolExchange::CleanupQuerySpool(fs, plan.spool_uri, plan.query_id);
			} catch (...) {
				// Best-effort cleanup on unwind.
			}
		}
		if (query_registered) {
			db_state->UnregisterQuery(plan.query_id);
			query_registered = false;
		}
	}

	void FinishAndCleanup(bool finished_cleanly) {
		bool worker_failed = false;
		string first_err;
		TeardownResources(finished_cleanly,
		                  finished_cleanly ? "Distributed query cancelled" : "Distributed query terminated early",
		                  &worker_failed, &first_err, nullptr);
		if (finished_cleanly && worker_failed && !early_stop_cancelled) {
			ThrowRemoteError(first_err, "WORKER_STAGE_FAILED");
		}
	}

	void FinishAndCleanupNoThrow(bool finished_cleanly) noexcept {
		try {
			TeardownResources(finished_cleanly, "Distributed query terminated early", nullptr, nullptr, nullptr);
		} catch (...) {
			// Destructor teardown must never throw.
		}
	}

	[[noreturn]] void HandleConsumerFailureAndRethrow() {
		bool worker_failed = false;
		string first_err;
		bool ext_cancelled = false;
		const bool was_timed_out = runner && runner->WasTimedOut();
		TeardownResources(/*finished_cleanly=*/false,
		                  was_timed_out ? "Query exceeded duckskein_max_query_duration"
		                                : "Coordinator root execution failed",
		                  &worker_failed, &first_err, &ext_cancelled);
		if (was_timed_out) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
			                    "Distributed query '" + plan.query_id + "' exceeded duckskein_max_query_duration");
		}
		if (worker_failed && !first_err.empty() && !context.IsInterrupted() && !ext_cancelled) {
			ThrowRemoteError(first_err, "WORKER_STAGE_FAILED");
		}
		throw;
	}

	ClientContext &context;
	shared_ptr<const DistributedQueryPlan> owned_plan;
	const DistributedQueryPlan &plan;
	string coordinator_endpoint;
	bool register_in_db_state = false;
	DatabaseInstance &db;
	shared_ptr<QueryExchangeHub> hub;
	shared_ptr<WorkerRpcRuntimeState> runtime_state;
	shared_ptr<DuckSkeinDatabaseState> db_state;
	FileSystem &fs;

	bool started = false;
	bool finalized = false;
	bool query_registered = false;
	bool early_stop_cancelled = false;
	string local_endpoint;
	unique_ptr<WorkerRpcServer> ephemeral_coord_server;
	vector<uint32_t> coordinator_gather_exchanges;
	shared_ptr<DistributedStageRunner> runner;
	uint64_t runner_cancel_handle = 0;
	bool has_runner_cancel_handle = false;
	vector<std::thread> worker_threads;

	unique_ptr<Connection> coord_con;
	uint64_t coord_cancel_handle = 0;
	bool has_coord_cancel_handle = false;
	unique_ptr<QueryResultStream<ChunkFormat>> coord_result_stream;

	uint32_t spool_exchange_id = 0;
	vector<SpoolTarget> spool_segments;
	idx_t spool_segment_idx = 0;
	unique_ptr<SharedSpoolSegmentReader> spool_reader;

	shared_ptr<MultiProducerExchangeChannel> root_gather_channel;

	uint64_t coord_output_rows = 0;
	uint64_t final_bytes_exchanged = 0;
	uint64_t final_worker_opt_invocations = 0;
};

struct DistributedPlanGlobalState : public GlobalTableFunctionState {
	unique_ptr<DistributedExecutionSession> session;

	idx_t MaxThreads() const override {
		return 1;
	}
};

unique_ptr<GlobalTableFunctionState> DistributedPlanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	if (!input.bind_data) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MISSING_DISTRIBUTED_PLAN",
		                    "duckskein_distributed_plan initialized without bind_data");
	}
	const auto &bind_data = input.bind_data->Cast<DistributedPlanBindData>();
	if (!bind_data.plan) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "NULL_DISTRIBUTED_PLAN",
		                    "duckskein_distributed_plan has null DistributedQueryPlan");
	}

	auto state = make_uniq<DistributedPlanGlobalState>();
	state->session = make_uniq<DistributedExecutionSession>(context, bind_data.plan, nullptr, string(),
	                                                        /*register_in_db_state=*/true);
	state->session->Start();
	return std::move(state);
}

void DistributedPlanScan(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<DistributedPlanGlobalState>();
	const bool can_park_async =
	    (data.interrupt_state != nullptr && data.results_execution_mode != AsyncResultsExecutionMode::SYNCHRONOUS);
	const StreamChunkStatus status = state.session->NextChunk(output, data.interrupt_state.get(), can_park_async);
	switch (status) {
	case StreamChunkStatus::CHUNK:
		data.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
		return;
	case StreamChunkStatus::BLOCKED:
		output.Reset();
		data.async_result = AsyncResultType::BLOCKED;
		return;
	case StreamChunkStatus::FINISHED:
		output.Reset();
		data.async_result = AsyncResultType::FINISHED;
		return;
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// PhysicalPlanFragmenter
//===--------------------------------------------------------------------===//

static void SetRefusal(optional_ptr<string> refusal, string reason) {
	if (refusal) {
		*refusal = std::move(reason);
	}
}

unique_ptr<DistributedQueryPlan>
PhysicalPlanFragmenter::Fragment(ClientContext &context, PhysicalPlan &physical_plan,
                                 const vector<string> &output_names, const string &query_id, const string &cluster_name,
                                 const vector<WorkerCandidate> &workers, const FrozenQuerySettings &frozen_settings,
                                 const GlobalWorkerSettings &worker_settings, optional_ptr<string> refusal) {
	if (workers.empty() || query_id.empty()) {
		return nullptr;
	}

	auto &root = physical_plan.Root();
	if (root.types.empty() || !ContainsDistributableMultiFileScan(root)) {
		SetRefusal(refusal, "no scan of the physical plan can run on a Worker");
		return nullptr;
	}

	const bool use_shared_spool = (frozen_settings.exchange_mode == ExchangeTransportMode::OBJECT_STORE);
	string spool_uri;
	if (use_shared_spool) {
		spool_uri = !frozen_settings.exchange_spool_uri.empty() ? frozen_settings.exchange_spool_uri
		                                                        : worker_settings.spool_directory;
		if (spool_uri.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
			                    "object_store exchange mode requires duckskein_exchange_spool_uri");
		}
	}

	FragmenterContext ctx(context, physical_plan, query_id, cluster_name, workers, frozen_settings, worker_settings,
	                      use_shared_spool, spool_uri);
	auto root_res = ctx.Walk(root);
	if (root_res.replacement_op) {
		physical_plan.SetRoot(*root_res.replacement_op);
	}
	auto &effective_root = physical_plan.Root();

	auto plan = make_uniq<DistributedQueryPlan>();
	plan->query_id = query_id;
	plan->cluster_name = cluster_name;
	plan->workers = workers;
	plan->output_types = effective_root.types;
	plan->output_names = (output_names.size() == effective_root.types.size())
	                         ? output_names
	                         : MakeSyntheticColumnNames(effective_root.types.size());
	plan->frozen_settings = frozen_settings;
	plan->worker_settings = worker_settings;
	plan->spool_uri = spool_uri;
	plan->use_shared_spool = use_shared_spool;

	if (root_res.dist != SubtreeDist::LOCAL_ONLY && IsCodecSupportedSubtree(effective_root)) {
		const bool ordered = ctx.MustGatherInOrder(nullptr, effective_root, root_res.dist);
		if (ctx.order_unavailable) {
			SetRefusal(refusal, ctx.DescribeRefusal(effective_root));
			return nullptr;
		}
		const uint32_t gather_ex =
		    ctx.EmitStage(effective_root, root_res.dist, StageOutputRoutingKind::GATHER, {},
		                  root_res.pending_input_exchanges, plan->output_names, root_res.pending_scan_filters, ordered);
		plan->has_coordinator_root_plan = false;
		plan->root_gather_exchange_id = gather_ex;
		plan->stages = std::move(ctx.stages);
		plan->exchanges = std::move(ctx.exchanges);
		plan->runtime_filters = std::move(ctx.runtime_filters);
		plan->exchanges[gather_ex].consumer_stage_id = static_cast<uint32_t>(plan->stages.size());
		return plan;
	}

	if (ctx.stages.empty() || ctx.order_unavailable || !IsCodecSupportedSubtree(effective_root)) {
		SetRefusal(refusal, ctx.DescribeRefusal(effective_root));
		return nullptr;
	}

	// Coordinator root consumes gathered Worker exchanges and executes remaining root operators.
	SanitizeDynamicFiltersForFragment(effective_root);
	const uint32_t coord_stage_id = static_cast<uint32_t>(ctx.stages.size());
	for (uint32_t in_ex_id : root_res.pending_input_exchanges) {
		ctx.exchanges[in_ex_id].consumer_stage_id = coord_stage_id;
	}

	MemoryStream root_stream;
	PhysicalPlanCodec::Serialize(context, effective_root, root_stream);
	plan->coordinator_root_plan_bytes.assign(root_stream.GetData(), root_stream.GetData() + root_stream.GetPosition());
	plan->coordinator_root_metadata =
	    BuildStageMetadata("duckskein_coordinator_root:" + query_id, effective_root.types, plan->output_names);
	plan->has_coordinator_root_plan = true;

	DistributedStageDescriptor coord_stage;
	coord_stage.stage_id = coord_stage_id;
	coord_stage.is_coordinator_root = true;
	coord_stage.worker_count = 1;
	coord_stage.input_exchange_ids = std::move(root_res.pending_input_exchanges);
	coord_stage.metadata = plan->coordinator_root_metadata;
	coord_stage.physical_outline = BuildPhysicalOutline(effective_root);
	coord_stage.estimated_rows = effective_root.estimated_cardinality;
	ctx.stages.push_back(std::move(coord_stage));

	plan->stages = std::move(ctx.stages);
	plan->exchanges = std::move(ctx.exchanges);
	plan->runtime_filters = std::move(ctx.runtime_filters);
	return plan;
}

unique_ptr<DistributedQueryPlan> PhysicalPlanFragmenter::FragmentForParallelWrite(
    ClientContext &context, PhysicalPlan &input_physical_plan, const vector<string> &write_column_names,
    const string &target_dir, const string &compression, uint64_t row_group_size, bool write_empty_file,
    CopyOverwriteMode overwrite_mode, const string &query_id, const string &cluster_name,
    const vector<WorkerCandidate> &workers, const FrozenQuerySettings &frozen_settings,
    const GlobalWorkerSettings &worker_settings, optional_ptr<string> refusal) {
	if (target_dir.empty()) {
		return nullptr;
	}
	const string normalized_target = DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(target_dir);
	if (normalized_target.empty()) {
		return nullptr;
	}

	auto dist_plan = PhysicalPlanFragmenter::Fragment(context, input_physical_plan, write_column_names, query_id,
	                                                  cluster_name, workers, frozen_settings, worker_settings, refusal);
	if (!dist_plan) {
		return nullptr;
	}
	if (dist_plan->has_coordinator_root_plan || dist_plan->stages.empty()) {
		SetRefusal(refusal, "the Coordinator produces the last rows of the query, so Workers cannot write them");
		return nullptr;
	}

	auto &final_stage = dist_plan->stages.back();
	if (final_stage.is_coordinator_root || final_stage.worker_count == 0) {
		return nullptr;
	}

	const uint32_t root_ex_id = dist_plan->root_gather_exchange_id;
	if (final_stage.output_routing.exchange_id == root_ex_id) {
		dist_plan->exchanges.erase(std::remove_if(dist_plan->exchanges.begin(), dist_plan->exchanges.end(),
		                                          [root_ex_id](const DistributedExchangeDescriptor &ex) {
			                                          return ex.exchange_id == root_ex_id;
		                                          }),
		                           dist_plan->exchanges.end());
	}

	const vector<string> effective_col_names =
	    (write_column_names.size() == dist_plan->output_types.size()) ? write_column_names : dist_plan->output_names;
	const string effective_compression = compression.empty() ? string("snappy") : compression;
	const uint64_t effective_row_group_size = (row_group_size > 0) ? row_group_size : 122880ULL;

	final_stage.output_routing.kind = StageOutputRoutingKind::PARALLEL_PARQUET_WRITE;
	final_stage.output_routing.target_endpoints.clear();
	final_stage.output_routing.spool_uri.clear();
	final_stage.output_routing.hash_key_columns.clear();
	final_stage.output_routing.write_column_names = effective_col_names;
	final_stage.output_routing.write_compression = effective_compression;
	final_stage.output_routing.write_row_group_size = effective_row_group_size;
	final_stage.output_routing.write_empty_file = write_empty_file;

	dist_plan->is_parallel_write = true;
	dist_plan->write_target_dir = normalized_target;
	dist_plan->write_column_names = effective_col_names;
	dist_plan->write_compression = effective_compression;
	dist_plan->write_row_group_size = effective_row_group_size;
	dist_plan->write_empty_file = write_empty_file;
	dist_plan->write_overwrite_mode = overwrite_mode;
	dist_plan->parallel_write_stage_id = final_stage.stage_id;
	return dist_plan;
}

//===--------------------------------------------------------------------===//
// DistributedQueryCoordinator
//===--------------------------------------------------------------------===//

vector<unique_ptr<DataChunk>> DistributedQueryCoordinator::ExecuteDistributedPlan(
    ClientContext &context, const DistributedQueryPlan &plan, const string &coordinator_endpoint,
    uint64_t *out_total_bytes_exchanged, uint64_t *out_worker_optimizer_invocations) {
	DistributedExecutionSession session(context, nullptr, &plan, coordinator_endpoint,
	                                    /*register_in_db_state=*/false);
	session.Start();

	vector<unique_ptr<DataChunk>> result_chunks;
	while (true) {
		auto chunk = make_uniq<DataChunk>();
		const StreamChunkStatus status = session.NextChunk(*chunk, nullptr, /*can_park_async=*/false);
		if (status == StreamChunkStatus::CHUNK) {
			if (chunk->size() > 0) {
				result_chunks.push_back(std::move(chunk));
			}
			continue;
		}
		if (status == StreamChunkStatus::FINISHED) {
			break;
		}
	}

	if (out_total_bytes_exchanged) {
		*out_total_bytes_exchanged = session.TotalBytesExchanged();
	}
	if (out_worker_optimizer_invocations) {
		*out_worker_optimizer_invocations = session.TotalWorkerOptInvocations();
	}
	return result_chunks;
}

ParallelWriteCommitResult DistributedQueryCoordinator::ExecuteParallelWritePlan(
    ClientContext &context, const DistributedQueryPlan &plan, shared_ptr<ParallelWriteCommitAdapter> commit_adapter,
    uint64_t *out_total_bytes_exchanged, uint64_t *out_worker_optimizer_invocations) {
	if (!plan.is_parallel_write || plan.write_target_dir.empty() || plan.workers.empty() || plan.stages.empty() ||
	    plan.parallel_write_stage_id >= plan.stages.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_PARALLEL_WRITE_PLAN",
		                    "DistributedQueryPlan is not a valid parallel-write plan");
	}
	const auto &write_stage = plan.stages[plan.parallel_write_stage_id];
	if (write_stage.is_coordinator_root || write_stage.worker_count == 0 ||
	    write_stage.worker_count > plan.workers.size() ||
	    write_stage.output_routing.kind != StageOutputRoutingKind::PARALLEL_PARQUET_WRITE) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_PARALLEL_WRITE_STAGE",
		                    "Parallel-write plan final stage must be a non-empty PARALLEL_PARQUET_WRITE worker stage");
	}

	auto adapter = commit_adapter ? std::move(commit_adapter)
	                              : make_shared_ptr<DirectoryParquetCommitAdapter>(plan.write_overwrite_mode);
	auto &db = *context.db;
	auto hub = QueryExchangeHub::Get(db);
	auto runtime_state = WorkerRpcRuntimeState::Get(db);
	auto write_coord = WriteCoordinator::Get(context);
	auto db_state = GetDatabaseState(db);
	auto &fs = FileSystem::GetFileSystem(context);

	const string write_request_id = write_coord->GenerateWriteRequestId();

	auto record_write_outcome = [&](WriteOutcomeState outcome_state, bool terminal, const string &err_msg) {
		const string sanitized = WriteCoordinator::SanitizeErrorMessage(err_msg);
		WriteOutcomeRecord rec;
		rec.write_request_id = write_request_id;
		rec.target = plan.write_target_dir;
		rec.outcome = outcome_state;
		rec.terminal = terminal;
		rec.safe_error_message = sanitized;
		write_coord->RecordWriteOutcome(context.GetConnectionId(), rec);

		WriteOutcomeRow row;
		row.write_request_id = write_request_id;
		row.target = plan.write_target_dir;
		row.outcome = WriteOutcomeStateToString(outcome_state);
		row.terminal = terminal;
		row.safe_error_message = sanitized;
		db_state->RecordWriteOutcome(context, std::move(row));
	};

	string staging_dir;
	try {
		staging_dir = adapter->BeginWrite(fs, write_request_id, plan.write_target_dir);
	} catch (const std::exception &ex) {
		record_write_outcome(WriteOutcomeState::NOT_COMMITTED, /*terminal=*/true, ex.what());
		throw;
	}

	string local_endpoint;
	runtime_state->TryGetBoundEndpoint(local_endpoint);

	// Clean up remote Worker hubs and intermediate exchange channels/spool segments only (runs after worker threads
	// join and cancel callbacks unregister); write staging cleanup is governed strictly by tri-state commit semantics
	// (forbidden when commit state is UNKNOWN).
	ScopeExit cleanup_exchange_guard([&]() {
		CleanupQueryOnRemoteWorkers(plan, local_endpoint);
		hub->CleanupQuery(plan.query_id);
		if (plan.use_shared_spool && !plan.spool_uri.empty()) {
			try {
				SharedSpoolExchange::CleanupQuerySpool(fs, plan.spool_uri, plan.query_id);
			} catch (...) {
				// Best-effort cleanup of intermediate exchange spool segments.
			}
		}
	});

	auto runner = make_shared_ptr<DistributedStageRunner>(context, hub, plan, /*actual_coord_endpoint=*/string(),
	                                                      staging_dir, write_request_id);
	weak_ptr<DistributedStageRunner> weak_runner = runner;
	const uint64_t runner_cancel_handle = hub->RegisterCancelCallback(plan.query_id, [weak_runner]() {
		if (auto r = weak_runner.lock()) {
			r->MarkExternallyCancelledIfNoFailure();
			r->CancelAllWorkers("Parallel write query cancelled");
		}
	});
	ScopeExit cleanup_runner_cancel([&]() {
		hub->UnregisterCancelCallback(plan.query_id, runner_cancel_handle);
		runner->FinalizeCancellation();
	});

	vector<std::thread> worker_threads;
	ScopeExit join_workers_guard([&]() {
		for (auto &t : worker_threads) {
			if (t.joinable()) {
				t.join();
			}
		}
	});

	try {
		if (plan.use_shared_spool && !plan.exchanges.empty()) {
			const string query_dir = SharedSpoolExchange::BuildQueryDirectoryPath(plan.spool_uri, plan.query_id);
			fs.CreateDirectoriesRecursive(query_dir);
		}
		runner->PrepareExchanges(db, /*out_coordinator_gather_exchanges=*/nullptr);
		runner->LaunchWorkerStages(worker_threads);
		runner->JoinLaunchedWorkersWithInterruptWatch(worker_threads, "Parallel write query cancelled");

		if (context.IsInterrupted() || runner->WasExternallyCancelled()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "PARALLEL_WRITE_CANCELLED",
			                    "Parallel write query was cancelled before commit dispatch");
		}
		if (runner->HasWorkerFailure()) {
			ThrowRemoteError(runner->FirstWorkerError(), "WORKER_STAGE_FAILED");
		}
	} catch (const std::exception &ex) {
		runner->CancelAllWorkers(ex.what());
		runner->JoinLaunchedWorkersWithInterruptWatch(worker_threads, "Parallel write query aborted");
		adapter->AbortBestEffort(fs, write_request_id, staging_dir);
		record_write_outcome(WriteOutcomeState::NOT_COMMITTED, /*terminal=*/true, ex.what());
		throw;
	}

	// Assemble and validate all W Worker task write manifests before entering the atomic commit boundary.
	const uint32_t writer_count = write_stage.worker_count;
	const auto &collected_files = runner->CollectedWrittenFiles();
	const auto &completed_flags = runner->WorkerWriteCompleted();
	vector<TaskWriteManifest> worker_manifests;
	worker_manifests.reserve(writer_count);
	for (uint32_t p = 0; p < writer_count; p++) {
		if (!completed_flags[p]) {
			continue;
		}
		TaskWriteManifest manifest;
		manifest.write_request_id = write_request_id;
		manifest.worker_position = p;
		manifest.staging_namespace = staging_dir;
		manifest.entries.reserve(collected_files[p].size());
		for (const auto &wire : collected_files[p]) {
			WrittenFileEntry entry;
			entry.file_ordinal = wire.file_ordinal;
			entry.worker_position = p;
			entry.file_path = wire.file_path;
			entry.final_file_name = wire.final_file_name;
			entry.row_count = wire.row_count;
			entry.byte_size = wire.byte_size;
			entry.sha256_checksum = wire.sha256_checksum;
			manifest.total_rows += entry.row_count;
			manifest.total_bytes += entry.byte_size;
			manifest.entries.push_back(std::move(entry));
		}
		manifest.content_id = ComputeTaskManifestContentId(manifest);
		worker_manifests.push_back(std::move(manifest));
	}

	ValidatedWriteSet validated;
	try {
		validated = ValidateAndSealWriteSet(write_request_id, plan.write_target_dir, staging_dir, writer_count,
		                                    worker_manifests);
	} catch (const std::exception &ex) {
		adapter->AbortBestEffort(fs, write_request_id, staging_dir);
		record_write_outcome(WriteOutcomeState::NOT_COMMITTED, /*terminal=*/true, ex.what());
		throw;
	}

	// Register authoritative read-only receipt resolver before commit dispatch so UNKNOWN outcomes remain resolvable
	// across connections without dangling references.
	weak_ptr<DatabaseInstance> db_weak = db.shared_from_this();
	const string target_copy = plan.write_target_dir;
	write_coord->RegisterResolver(target_copy, [adapter, target_copy, db_weak](const string &req_id) {
		auto db_strong = db_weak.lock();
		if (!db_strong) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "WORKER_SHUTTING_DOWN",
			                    "DatabaseInstance is shutting down");
		}
		auto &resolve_fs = FileSystem::GetFileSystem(*db_strong);
		return adapter->LookupOutcome(resolve_fs, req_id, target_copy);
	});

	// Record execution telemetry for all parallel writer workers & upstream stages.
	const auto summary = runner->BuildExecutionSummary();
	runtime_state->RecordExecutionSummary(summary);
	if (out_total_bytes_exchanged) {
		*out_total_bytes_exchanged = runner->TotalBytesSent();
	}
	if (out_worker_optimizer_invocations) {
		*out_worker_optimizer_invocations = runner->TotalWorkerOptInvocations();
	}

	ParallelWriteCommitResult commit_res;
	try {
		commit_res = adapter->Commit(fs, write_request_id, plan.write_target_dir, validated);
	} catch (const std::exception &ex) {
		// Post-dispatch exception without proof of non-commit must be treated as UNKNOWN; never delete staged files.
		record_write_outcome(WriteOutcomeState::UNKNOWN, /*terminal=*/false, ex.what());
		ThrowDuckSkeinError(DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN, "COMMIT_STATE_UNKNOWN",
		                    "Parallel write commit outcome is UNKNOWN (write_request_id: " + write_request_id +
		                        "): " + WriteCoordinator::SanitizeErrorMessage(ex.what()));
	}

	if (commit_res.write_request_id.empty()) {
		commit_res.write_request_id = write_request_id;
	}
	if (commit_res.target.empty()) {
		commit_res.target = plan.write_target_dir;
	}

	const bool is_terminal = (commit_res.outcome != WriteOutcomeState::UNKNOWN);
	record_write_outcome(commit_res.outcome, is_terminal, commit_res.safe_error_message);

	if (commit_res.outcome == WriteOutcomeState::NOT_COMMITTED) {
		adapter->AbortBestEffort(fs, write_request_id, staging_dir);
		ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "PARALLEL_WRITE_NOT_COMMITTED",
		                    commit_res.safe_error_message.empty() ? string("Parallel write commit was rejected")
		                                                          : commit_res.safe_error_message);
	}
	if (commit_res.outcome == WriteOutcomeState::UNKNOWN) {
		// Strictly forbidden to call AbortBestEffort or delete staged files when commit state is UNKNOWN.
		ThrowDuckSkeinError(DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN, "COMMIT_STATE_UNKNOWN",
		                    "Parallel write commit outcome is UNKNOWN (write_request_id: " + write_request_id +
		                        "): " + commit_res.safe_error_message);
	}

	return commit_res;
}

StartStageResponse DistributedQueryCoordinator::ExecuteStageTaskOnWorker(DatabaseInstance &db,
                                                                         const GlobalWorkerSettings &worker_settings,
                                                                         const StartStageRequest &request) {
	StartStageResponse resp;
	auto db_state = GetDatabaseState(db);
	auto &cluster_mgr = db_state->GetClusterManager();
	auto hub = QueryExchangeHub::Get(db);

	const auto &routing = request.output_routing;
	const bool is_parallel_write = (routing.kind == StageOutputRoutingKind::PARALLEL_PARQUET_WRITE);
	const bool use_spool =
	    !is_parallel_write && (routing.kind == StageOutputRoutingKind::SHARED_SPOOL || !routing.spool_uri.empty());
	auto opt_counter = make_shared_ptr<WorkerOptimizerCountState>();

	auto notify_downstream_error = [&](const string &reason) {
		if (is_parallel_write || use_spool || routing.target_endpoints.empty()) {
			return;
		}
		try {
			PersistentExchangeSender err_sender(worker_settings, 3000);
			for (uint32_t p = 0; p < static_cast<uint32_t>(routing.target_endpoints.size()); p++) {
				ExchangeErrorRequest err_req;
				err_req.query_id = request.query_id;
				err_req.exchange_id = routing.exchange_id;
				err_req.partition_id = (routing.kind == StageOutputRoutingKind::GATHER) ? 0U : p;
				err_req.reason = reason;
				try {
					err_sender.SendError(routing.target_endpoints[p], err_req);
				} catch (...) {
					// Continue notifying remaining downstream consumers.
				}
			}
		} catch (...) {
			// Best-effort error propagation.
		}
	};

	try {
		const auto local_status = cluster_mgr.GetWorkerStatus();
		const uint64_t effective_max_active = (worker_settings.worker_max_active_queries > 0)
		                                          ? worker_settings.worker_max_active_queries
		                                          : ReadGlobalWorkerSettings(db).worker_max_active_queries;
		WorkerAdmissionStatus admission_status = WorkerAdmissionStatus::NOT_READY;
		const uint64_t worker_gen =
		    (local_status.worker_state == WorkerServiceState::READY)
		        ? cluster_mgr.TryAcquireActiveWorkerQuery(effective_max_active, &admission_status)
		        : 0;
		if (local_status.worker_state != WorkerServiceState::STOPPED && worker_gen == 0) {
			if (admission_status == WorkerAdmissionStatus::QUERY_LIMIT_EXCEEDED) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_QUERY_LIMIT, "WORKER_QUERY_LIMIT",
				                    StringUtil::Format("Worker reached duckskein_worker_max_active_queries (%llu)",
				                                       static_cast<unsigned long long>(effective_max_active)));
			}
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "WORKER_DRAINING",
			                    "Worker is draining and not accepting new stage tasks");
		}
		ScopeExit release_active_guard([&]() {
			if (worker_gen != 0) {
				cluster_mgr.ReleaseActiveWorkerQuery(worker_gen);
			}
		});

		if (request.query_id.empty() || request.plan_envelope_bytes.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_START_STAGE_REQUEST",
			                    "StartStageRequest requires non-empty query_id and plan_envelope_bytes");
		}

		// Enforce the Worker's live session ID whenever present; only allow empty local session ID when STOPPED
		// for direct in-process unit tests that do not start a Worker service.
		const auto admitted_status = (worker_gen != 0) ? cluster_mgr.GetWorkerStatus() : local_status;
		const string expected_session_id =
		    !admitted_status.worker_session_id.empty() ? admitted_status.worker_session_id : request.worker_session_id;

		const auto local_profile = ExecutionProfile::CurrentLocal();
		const auto envelope =
		    PlanEnvelopeCodec::DecodeAndValidate(request.plan_envelope_bytes, local_profile, expected_session_id);
		if (envelope.remaining_budget_ms == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
			                    "Query '" + request.query_id + "' arrived with zero remaining duration budget");
		}
		const auto stage_deadline =
		    std::chrono::steady_clock::now() + SafeChronoMilliseconds(envelope.remaining_budget_ms);
		auto check_stage_deadline = [&]() {
			if (std::chrono::steady_clock::now() >= stage_deadline) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT",
				                    "Stage task for query '" + request.query_id +
				                        "' exceeded remaining duration budget");
			}
		};

		auto worker_con = Connection::CreateInternal(db);
		auto &worker_ctx = *worker_con.context;
		worker_ctx.registered_state->Insert(WORKER_OPT_COUNTER_KEY, opt_counter);
		auto checkpoint = make_shared_ptr<StageWorkerCheckpointState>(envelope.expected_pipeline_graph_digest);
		worker_ctx.registered_state->Insert(STAGE_CHECKPOINT_KEY, checkpoint);

		weak_ptr<ClientContext> weak_worker_ctx = worker_con.context;
		const uint64_t cancel_handle = hub->RegisterCancelCallback(request.query_id, [weak_worker_ctx]() {
			if (auto ctx = weak_worker_ctx.lock()) {
				ctx->Interrupt();
			}
		});
		ScopeExit cleanup_ctx([&]() {
			hub->UnregisterCancelCallback(request.query_id, cancel_handle);
			worker_ctx.registered_state->Remove(STAGE_CHECKPOINT_KEY);
			worker_ctx.registered_state->Remove(WORKER_OPT_COUNTER_KEY);
		});
		if (hub->IsQueryCancelled(request.query_id) || worker_ctx.IsInterrupted()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "QUERY_CANCELLED",
			                    "Query '" + request.query_id + "' was cancelled before stage execution started");
		}

		PrepareStageSession(worker_ctx, envelope.session_semantics);

		// Wait for all probe-side Runtime Filters BEFORE launching the physical plan so Layer-1 scan pushdown can
		// inject native TableFilters into PhysicalTableScan before Parquet RowGroups are opened.
		struct ActiveProbeFilter {
			ProbeRuntimeFilterSpec spec;
			shared_ptr<const PublishedRuntimeFilter> published;
			RuntimeFilterApplyStats stats;
		};
		vector<ActiveProbeFilter> active_probe_filters;
		active_probe_filters.reserve(request.probe_filters.size());
		// Share a single pre-start wait budget across all probe filters so k unpublished filters wait at most
		// once rather than k * wait_timeout_ms sequentially.
		uint32_t shared_budget_ms = 0;
		for (const auto &pf : request.probe_filters) {
			shared_budget_ms = MaxValue<uint32_t>(shared_budget_ms, pf.wait_timeout_ms);
		}
		const auto shared_rf_deadline =
		    std::min(stage_deadline, std::chrono::steady_clock::now() + std::chrono::milliseconds(shared_budget_ms));
		for (const auto &pf : request.probe_filters) {
			ActiveProbeFilter apf;
			apf.spec = pf;
			apf.stats.filter_id = pf.filter_id;
			const auto filter_deadline = std::min(
			    shared_rf_deadline, std::chrono::steady_clock::now() + std::chrono::milliseconds(pf.wait_timeout_ms));
			apf.published = hub->WaitForRuntimeFilter(request.query_id, pf.filter_id, filter_deadline);
			if (apf.published && apf.published->state == FilterPublishState::PUBLISHED &&
			    pf.key_column_idx != NumericLimits<uint32_t>::Maximum()) {
				apf.stats.applied = true;
			}
			active_probe_filters.push_back(std::move(apf));
		}
		check_stage_deadline();
		if (hub->IsQueryCancelled(request.query_id) || worker_ctx.IsInterrupted()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "QUERY_CANCELLED",
			                    "Query '" + request.query_id + "' was cancelled before physical plan start");
		}

		// The stage may end before it has read all its inputs, for example if the build side of a join is empty. Its
		// producers would then wait for credit forever, so they are told that it needs no more chunks.
		vector<std::pair<uint32_t, uint32_t>> input_channels;
		ScopeExit finish_inputs([&]() {
			for (const auto &input : input_channels) {
				hub->FinishConsumer(request.query_id, input.first, input.second);
			}
		});

		PhysicalPlanStartRequest start_req;
		start_req.metadata = envelope.plan_metadata;
		start_req.retain_result = false;
		start_req.configure_context = [force_sat = request.force_saturation](ClientContext &ctx) {
			const string mode_str = force_sat ? "FORCE_SATURATION" : "RESPECT_PARALLELISM";
			ctx.config.user_settings.SetUserSetting(PipelineDependencyModeSetting::SettingIndex, Value(mode_str));
		};
		start_req.plan_factory = [&envelope, &active_probe_filters, &input_channels](ClientContext &ctx) {
			auto restored = PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(ctx, envelope);
			if (restored) {
				CollectInputChannels(restored->Root(), input_channels);
				VisitFragmentOperators(restored->Root(), [&](PhysicalOperator &node) {
					if (node.type != PhysicalOperatorType::TABLE_SCAN) {
						return;
					}
					auto *files = dynamic_cast<MultiFileBindData *>(node.Cast<PhysicalTableScan>().bind_data.get());
					if (files) {
						VerifyScanFiles(ctx, *files);
					}
				});
			}
			if (restored && !active_probe_filters.empty()) {
				vector<PhysicalTableScan *> scans;
				CollectStageTableScans(restored->Root(), scans);
				for (auto &apf : active_probe_filters) {
					if (!apf.published || apf.published->state != FilterPublishState::PUBLISHED) {
						continue;
					}
					if (!apf.spec.allow_scan_pushdown || apf.spec.target_scan_ordinal < 0) {
						continue;
					}
					const idx_t scan_ord = static_cast<idx_t>(apf.spec.target_scan_ordinal);
					if (scan_ord >= scans.size() || !scans[scan_ord]) {
						continue;
					}
					if (TryPushRuntimeFilterToTableScan(
					        *scans[scan_ord], static_cast<idx_t>(apf.spec.target_scan_col_idx), *apf.published)) {
						apf.stats.scan_pushed = true;
						apf.stats.applied = true;
					}
				}
			}
			return restored;
		};

		auto query_result = worker_ctx.SubmitPhysicalPlan(std::move(start_req));
		resp.actual_pipeline_graph_digest = checkpoint->actual_digest;
		if (checkpoint->digest_mismatched.load(std::memory_order_acquire)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::PIPELINE_GRAPH_DIGEST_MISMATCH, "PIPELINE_DIGEST_MISMATCH",
			                    StringUtil::Format("Expected pipeline graph digest '%s' but computed '%s'",
			                                       envelope.expected_pipeline_graph_digest, checkpoint->actual_digest));
		}
		if (query_result->HasError()) {
			ThrowStageError(query_result->GetErrorObject());
		}

		const auto output_types = query_result->GetTypes();
		QueryResultStream<ChunkFormat> result_stream(std::move(query_result));
		uint64_t rows_produced = 0;
		uint64_t bytes_sent = 0;

		// Prepare build-side adaptive Runtime Filter accumulators for this stage's emitted chunks.
		vector<RuntimeFilterBuildAccumulator> active_build_filters;
		active_build_filters.reserve(request.build_filters.size());
		for (const auto &bf : request.build_filters) {
			RuntimeFilterBuildAccumulator acc;
			acc.spec = bf;
			acc.contrib.filter_id = bf.filter_id;
			acc.contrib.producer_partition = routing.producer_partition;
			acc.contrib.empty = true;
			acc.contrib.overflowed = false;
			active_build_filters.push_back(std::move(acc));
		}

		auto apply_stage_filters = [&](unique_ptr<DataChunk> &chunk) -> bool {
			check_stage_deadline();
			if (!chunk || chunk->size() == 0) {
				return false;
			}
			for (auto &apf : active_probe_filters) {
				// Scan-only pushdown filters (e.g. BROADCAST-to-scan) have no stage-output key column.
				if (apf.spec.key_column_idx == NumericLimits<uint32_t>::Maximum()) {
					continue;
				}
				const uint64_t in_rows = static_cast<uint64_t>(chunk->size());
				apf.stats.rows_before += in_rows;
				if (!apf.stats.applied || !apf.published || apf.stats.bypassed) {
					apf.stats.rows_after += in_rows;
					continue;
				}
				auto filtered = make_uniq<DataChunk>();
				const idx_t surviving = ApplyRuntimeFilterToChunk(*chunk, apf.spec.key_column_idx, *apf.published,
				                                                  *filtered, Allocator::Get(worker_ctx));
				apf.stats.rows_after += static_cast<uint64_t>(surviving);

				// Adaptive low-selectivity bypass: disable Layer-2 SplitBlockBloomFilter probing when
				// cumulative pruning falls below 5% after ADAPTIVE_BYPASS_MIN_ROWS rows.
				if (apf.spec.enable_adaptive_bypass &&
				    apf.published->ResolveEffectiveMode() == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM &&
				    apf.stats.rows_before >= ADAPTIVE_BYPASS_MIN_ROWS &&
				    (apf.stats.rows_before - apf.stats.rows_after) * 20ULL < apf.stats.rows_before) {
					apf.stats.bypassed = true;
				}

				if (surviving == 0) {
					return false;
				}
				chunk = std::move(filtered);
			}
			for (auto &acc : active_build_filters) {
				AccumulateRuntimeFilterChunk(*chunk, static_cast<idx_t>(acc.spec.key_column_idx), acc);
			}
			return chunk && chunk->size() > 0;
		};

		if (is_parallel_write) {
			ParquetShardWriteOptions write_opts;
			write_opts.staging_dir = routing.write_staging_dir;
			write_opts.write_request_id = routing.write_request_id;
			write_opts.worker_position = request.worker_position;
			write_opts.column_names = !routing.write_column_names.empty()
			                              ? routing.write_column_names
			                              : ((envelope.plan_metadata.names.size() == output_types.size())
			                                     ? envelope.plan_metadata.names
			                                     : MakeSyntheticColumnNames(output_types.size()));
			write_opts.column_types = output_types;
			write_opts.compression = routing.write_compression.empty() ? string("snappy") : routing.write_compression;
			write_opts.row_group_size = (routing.write_row_group_size > 0) ? routing.write_row_group_size : 122880ULL;
			write_opts.write_empty_file = routing.write_empty_file;

			WorkerParquetShardWriter shard_writer(worker_ctx, std::move(write_opts));
			try {
				while (auto chunk = result_stream.Fetch()) {
					if (!apply_stage_filters(chunk)) {
						continue;
					}
					shard_writer.AppendChunk(*chunk);
				}
				if (result_stream.HasError()) {
					ThrowStageError(result_stream.GetErrorObject());
				}
				const auto manifest = shard_writer.FinalizeAndSeal();
				resp.written_files.reserve(manifest.entries.size());
				for (const auto &entry : manifest.entries) {
					WrittenFileWire wire;
					wire.file_ordinal = entry.file_ordinal;
					wire.file_path = entry.file_path;
					wire.final_file_name = entry.final_file_name;
					wire.row_count = entry.row_count;
					wire.byte_size = entry.byte_size;
					wire.sha256_checksum = entry.sha256_checksum;
					resp.written_files.push_back(std::move(wire));
				}
				rows_produced = manifest.total_rows;
				bytes_sent = manifest.total_bytes;
			} catch (...) {
				shard_writer.AbortAndCleanup();
				throw;
			}
		} else if (use_spool) {
			auto &fs = FileSystem::GetFileSystem(worker_ctx);
			const uint32_t num_targets =
			    (routing.kind == StageOutputRoutingKind::GATHER)
			        ? 1U
			        : MaxValue<uint32_t>(1U, static_cast<uint32_t>(routing.target_endpoints.size()));
			vector<unique_ptr<SharedSpoolSegmentWriter>> writers;
			writers.reserve(num_targets);
			for (uint32_t p = 0; p < num_targets; p++) {
				const uint32_t seg_key = MakeSpoolSegmentPartitionKey(p, routing.producer_partition);
				writers.push_back(SharedSpoolExchange::CreateWriter(
				    fs, routing.spool_uri, request.query_id, routing.exchange_id, seg_key, routing.compress_chunks));
			}

			const bool hash_route = (routing.kind == StageOutputRoutingKind::HASH_REPARTITION) ||
			                        (routing.kind == StageOutputRoutingKind::SHARED_SPOOL &&
			                         !routing.hash_key_columns.empty() && num_targets > 1);
			const bool broadcast_route = (routing.kind == StageOutputRoutingKind::BROADCAST);

			while (auto chunk = result_stream.Fetch()) {
				if (!apply_stage_filters(chunk)) {
					continue;
				}
				rows_produced += chunk->size();
				if (hash_route) {
					auto parts =
					    HashPartitionChunk(*chunk, routing.hash_key_columns, num_targets, Allocator::Get(worker_ctx));
					for (uint32_t p = 0; p < num_targets; p++) {
						if (parts[p] && parts[p]->size() > 0) {
							writers[p]->AppendChunk(*parts[p]);
						}
					}
				} else if (broadcast_route) {
					for (uint32_t p = 0; p < num_targets; p++) {
						writers[p]->AppendChunk(*chunk);
					}
				} else {
					writers[0]->AppendChunk(*chunk);
				}
			}
			if (result_stream.HasError()) {
				ThrowStageError(result_stream.GetErrorObject());
			}
			for (auto &w : writers) {
				const auto seal = w->SealSegment();
				bytes_sent += seal.total_bytes;
			}
		} else {
			if (routing.target_endpoints.empty()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_TARGET_ENDPOINTS",
				                    "DIRECT_STREAM output routing requires at least one target endpoint");
			}
			const uint32_t num_targets = static_cast<uint32_t>(routing.target_endpoints.size());
			PersistentExchangeSender sender(worker_settings);
			vector<uint64_t> seq_nos(num_targets, 0);
			vector<bool> target_finished(num_targets, false);
			uint32_t open_targets = num_targets;
			auto send_direct_frame = [&](uint32_t target_idx, uint32_t part_id, const DataChunk &c) {
				if (target_finished[target_idx]) {
					return;
				}
				auto frame = DataChunkWireCodec::EncodeChunk(c, routing.exchange_id, part_id, seq_nos[target_idx]++,
				                                             optional_idx(), routing.compress_chunks);
				bytes_sent += frame.size();
				ExchangeDataRequest data_req;
				data_req.query_id = request.query_id;
				data_req.exchange_id = routing.exchange_id;
				data_req.partition_id = part_id;
				data_req.producer_partition = routing.producer_partition;
				data_req.chunk_frame_bytes = std::move(frame);
				auto result = ExchangePushResult::NO_CREDIT;
				while (result == ExchangePushResult::NO_CREDIT) {
					check_stage_deadline();
					// A failed pipeline interrupts its own query, so only the stream knows whether this is a
					// cancellation.
					if (worker_ctx.IsInterrupted() && result_stream.Poll() == QueryResultState::EXECUTION_ERROR) {
						ThrowStageError(result_stream.GetErrorObject());
					}
					result = sender.SendData(routing.target_endpoints[target_idx], data_req);
				}
				if (result == ExchangePushResult::CONSUMER_FINISHED) {
					target_finished[target_idx] = true;
					open_targets--;
				}
			};

			// Runtime filters cover all rows of the stage, so a stage that builds them runs to its end.
			while (open_targets > 0 || !active_build_filters.empty()) {
				auto chunk = result_stream.Fetch();
				if (!chunk) {
					break;
				}
				if (!apply_stage_filters(chunk)) {
					continue;
				}
				rows_produced += chunk->size();
				if (routing.kind == StageOutputRoutingKind::GATHER) {
					send_direct_frame(0, 0, *chunk);
				} else if (routing.kind == StageOutputRoutingKind::BROADCAST) {
					for (uint32_t p = 0; p < num_targets; p++) {
						send_direct_frame(p, p, *chunk);
					}
				} else if (routing.kind == StageOutputRoutingKind::HASH_REPARTITION) {
					auto parts =
					    HashPartitionChunk(*chunk, routing.hash_key_columns, num_targets, Allocator::Get(worker_ctx));
					for (uint32_t p = 0; p < num_targets; p++) {
						if (parts[p] && parts[p]->size() > 0) {
							send_direct_frame(p, p, *parts[p]);
						}
					}
				}
			}
			if (result_stream.HasError()) {
				ThrowStageError(result_stream.GetErrorObject());
			}

			for (uint32_t p = 0; p < num_targets; p++) {
				if (target_finished[p]) {
					continue;
				}
				ExchangeEosRequest eos_req;
				eos_req.query_id = request.query_id;
				eos_req.exchange_id = routing.exchange_id;
				eos_req.partition_id = (routing.kind == StageOutputRoutingKind::GATHER) ? 0U : p;
				eos_req.producer_partition = routing.producer_partition;
				sender.SendEos(routing.target_endpoints[p], eos_req);
			}
			sender.CloseAll();
		}

		resp.filter_contributions.reserve(active_build_filters.size());
		for (auto &acc : active_build_filters) {
			FinalizeRuntimeFilterAccumulator(acc);
			resp.filter_contributions.push_back(std::move(acc.contrib));
		}
		resp.filter_apply_stats.reserve(active_probe_filters.size());
		for (const auto &apf : active_probe_filters) {
			resp.filter_apply_stats.push_back(apf.stats);
		}

		resp.ok = true;
		resp.rows_produced = rows_produced;
		resp.bytes_sent = bytes_sent;
		resp.optimizer_invocations = opt_counter->invocations.load(std::memory_order_relaxed);
		return resp;
	} catch (const std::exception &ex) {
		notify_downstream_error(ex.what());
		resp.ok = false;
		resp.error_message = ex.what();
		resp.optimizer_invocations = opt_counter->invocations.load(std::memory_order_relaxed);
		return resp;
	}
}

DuckSkeinExplainSnapshot DistributedQueryCoordinator::BuildExplainSnapshot(ClientContext &context,
                                                                           const DistributedQueryPlan &plan) {
	DuckSkeinExplainSnapshot snap;
	snap.schema_version = 1;
	snap.decision = plan.has_coordinator_root_plan ? "HYBRID" : "REMOTE";
	snap.decision_reason = (plan.frozen_settings.execution == ExecutionMode::FORCE) ? "FORCED_CLUSTER" : "COST_WINNER";
	snap.provisional = false;

	const auto &core = CorePatchSet::Get();
	snap.compute_build.duckdb_commit = core.source_id;
	snap.compute_build.patch_set_id = core.core_patch_set_id;

	const auto profile = ExecutionProfile::CurrentLocal();
	snap.execution_profile_id = profile.ComputeProfileId();

	snap.has_cluster = true;
	snap.cluster.name = plan.cluster_name;
	snap.cluster.configured_worker_count = static_cast<uint64_t>(plan.workers.size());
	snap.cluster.available_worker_count = static_cast<uint64_t>(plan.workers.size());

	snap.frozen_environment_digest = PlanEnvelope::ComputeFrozenEnvironmentDigest(
	    SessionSemanticsManifest::CaptureFromContext(context), plan.frozen_settings);

	snap.plan.search_mode = "DP";
	snap.plan.region_count = MaxValue<uint64_t>(1, static_cast<uint64_t>(plan.stages.size()));
	snap.plan.memo_frontier_max = MaxValue<uint64_t>(1, static_cast<uint64_t>(plan.stages.size()));

	string fingerprint_seed = plan.cluster_name + "|";
	for (const auto &stage : plan.stages) {
		FragmentExplainInfo fi;
		fi.fragment_id = StringUtil::Format("F%u", stage.stage_id);
		fi.placement = stage.is_coordinator_root ? "COORDINATOR" : "WORKER_COHORT";
		fi.has_cohort_width = !stage.is_coordinator_root;
		fi.cohort_width = stage.worker_count;
		fi.physical_root_id = StringUtil::Format("stage_%u_root", stage.stage_id);
		fi.physical_outline = stage.physical_outline;
		fi.estimated_rows = stage.estimated_rows;
		fi.estimated_bytes = stage.estimated_rows * 64ULL;
		fingerprint_seed += fi.fragment_id + ":" + fi.placement + ":" + fi.physical_outline + ";";
		snap.fragments.push_back(std::move(fi));
	}

	if (!plan.has_coordinator_root_plan && !plan.is_parallel_write) {
		FragmentExplainInfo gather_frag;
		gather_frag.fragment_id = StringUtil::Format("F%u", static_cast<uint32_t>(plan.stages.size()));
		gather_frag.placement = "COORDINATOR";
		gather_frag.has_cohort_width = false;
		gather_frag.physical_root_id = "coordinator_gather_root";
		gather_frag.physical_outline = "COORDINATOR_GATHER";
		gather_frag.estimated_rows = plan.stages.empty() ? 0 : plan.stages.back().estimated_rows;
		gather_frag.estimated_bytes = gather_frag.estimated_rows * 64ULL;
		fingerprint_seed += gather_frag.fragment_id + ":COORDINATOR:COORDINATOR_GATHER;";
		snap.fragments.push_back(std::move(gather_frag));
	}

	for (uint32_t p = 0; p < static_cast<uint32_t>(plan.workers.size()); p++) {
		WorkerPositionExplainInfo wp;
		wp.position = p;
		wp.endpoint = plan.workers[p].endpoint;
		for (const auto &stage : plan.stages) {
			if (stage.is_coordinator_root || p >= stage.worker_count) {
				continue;
			}
			wp.fragment_ids.push_back(StringUtil::Format("F%u", stage.stage_id));
			if (p < stage.per_worker_plan_digests.size()) {
				wp.physical_plan_digest = stage.per_worker_plan_digests[p];
			}
			if (p < stage.per_worker_pipeline_digests.size()) {
				wp.expected_pipeline_graph_digest = stage.per_worker_pipeline_digests[p];
			}
		}
		snap.worker_positions.push_back(std::move(wp));
	}

	for (const auto &ex : plan.exchanges) {
		ExchangeExplainInfo ei;
		ei.exchange_id = StringUtil::Format("E%u", ex.exchange_id);
		ei.producer_fragment = StringUtil::Format("F%u", ex.producer_stage_id);
		ei.consumer_fragment = StringUtil::Format("F%u", ex.consumer_stage_id);
		switch (ex.kind) {
		case StageOutputRoutingKind::HASH_REPARTITION:
			ei.distribution = "HASH";
			break;
		case StageOutputRoutingKind::BROADCAST:
			ei.distribution = "BROADCAST";
			break;
		case StageOutputRoutingKind::PARALLEL_PARQUET_WRITE:
			ei.distribution = "PARALLEL_WRITE";
			break;
		case StageOutputRoutingKind::GATHER:
		case StageOutputRoutingKind::SHARED_SPOOL:
			ei.distribution = "GATHER";
			break;
		}
		ei.partition_count = ex.consumer_count;
		ei.mode = ex.use_shared_spool ? "SHARED_SPOOL" : "DIRECT_STREAM";
		ei.materialization_reason = ex.use_shared_spool ? "OBJECT_STORE_MODE" : "STREAMING_DEFAULT";
		ei.order_preservation = false;
		fingerprint_seed +=
		    ei.exchange_id + ":" + ei.producer_fragment + "->" + ei.consumer_fragment + ":" + ei.distribution + ";";
		snap.exchanges.push_back(std::move(ei));
	}

	for (const auto &rf : plan.runtime_filters) {
		FilterExplainInfo fei;
		fei.filter_id = StringUtil::Format("RF%u", rf.filter_id);
		fei.kind = (rf.filter_kind == 0) ? "MIN_MAX" : "BLOOM_SET";
		fei.producer_fragment = StringUtil::Format("F%u", rf.producer_stage_id);
		fei.applied_side = "PROBE";
		FilterConsumerExplainInfo fce;
		fce.fragment_id = StringUtil::Format("F%u", rf.consumer_stage_id);
		fce.wait_policy = rf.wait_policy.empty() ? string("WAIT_UP_TO") : rf.wait_policy;
		fei.consumers.push_back(std::move(fce));
		fingerprint_seed +=
		    fei.filter_id + ":" + fei.kind + ":" + fei.producer_fragment + "->" + fei.consumers[0].fragment_id + ";";
		snap.filters.push_back(std::move(fei));
	}

	snap.query_semantic_fingerprint = ComputeSha256Hex("DUCKSKEIN_QUERY_FINGERPRINT", fingerprint_seed);
	SealExplainSnapshot(snap);
	return snap;
}

bool DistributedQueryCoordinator::GetLastExecutionSummary(DatabaseInstance &db,
                                                          DistributedQueryExecutionSummary &out_summary) {
	auto runtime_state = WorkerRpcRuntimeState::Get(db);
	return runtime_state->TryGetLastExecutionSummary(out_summary);
}

WorkerRpcHandlers DistributedQueryCoordinator::BuildWorkerRpcHandlers(DatabaseInstance &db,
                                                                      const GlobalWorkerSettings &worker_settings,
                                                                      const string &advertised_endpoint,
                                                                      const string &session_id) {
	// Capture weak_ptr<DatabaseInstance> rather than raw pointers so every RPC callback fails cleanly with
	// WORKER_SHUTTING_DOWN if invoked during or after DatabaseInstance destruction (zero shutdown UAF or cycle).
	weak_ptr<DatabaseInstance> db_weak = db.shared_from_this();
	auto lock_live_db = [db_weak]() -> shared_ptr<DatabaseInstance> {
		auto db_strong = db_weak.lock();
		if (!db_strong) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "WORKER_SHUTTING_DOWN",
			                    "Worker DatabaseInstance is shutting down");
		}
		return db_strong;
	};

	WorkerRpcHandlers handlers;
	handlers.on_hello = [lock_live_db, advertised_endpoint, session_id](const HelloRequest &) -> WorkerProbeResult {
		auto db_strong = lock_live_db();
		auto db_state = GetDatabaseState(*db_strong);
		const auto status = db_state->GetClusterManager().GetWorkerStatus();
		const bool is_ready = (status.worker_state == WorkerServiceState::READY);
		WorkerProbeResult resp;
		resp.reachable = is_ready;
		resp.advertised_endpoint = advertised_endpoint;
		resp.worker_session_id = session_id;
		resp.protocol_version = "1";
		resp.core_build_id = db_state->GetClusterManager().GetCoreBuildId();
		resp.execution_profile_id = db_state->GetClusterManager().GetExecutionProfileId();
		resp.active_query_count = status.active_query_count;
		resp.catalog_parity = true;
		resp.detail =
		    is_ready ? "Ready" : (status.worker_state == WorkerServiceState::DRAINING ? "Draining" : "Stopped");
		return resp;
	};
	handlers.on_prepare_exchange = [lock_live_db](const PrepareExchangeRequest &req) {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		hub->PrepareChannel(req.query_id, req.exchange_id, req.partition_id, req.expected_producers,
		                    req.credit_limit_bytes, &BufferManager::GetBufferManager(*db_strong));
	};
	handlers.on_start_stage = [lock_live_db, worker_settings](const StartStageRequest &req) -> StartStageResponse {
		auto db_strong = lock_live_db();
		return DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*db_strong, worker_settings, req);
	};
	handlers.on_exchange_data = [lock_live_db](const ExchangeDataRequest &req) {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		return hub->PushFrame(req.query_id, req.exchange_id, req.partition_id, req.producer_partition,
		                      req.chunk_frame_bytes);
	};
	handlers.on_exchange_eos = [lock_live_db](const ExchangeEosRequest &req) {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		hub->MarkProducerEos(req.query_id, req.exchange_id, req.partition_id, req.producer_partition);
	};
	handlers.on_exchange_error = [lock_live_db](const ExchangeErrorRequest &req) {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		hub->FailChannel(req.query_id, req.exchange_id, req.partition_id, req.reason);
	};
	handlers.on_cancel_query = [lock_live_db](const CancelQueryRequest &req) {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		hub->CancelQuery(req.query_id, req.reason);
	};
	handlers.on_heartbeat = [lock_live_db](const HeartbeatRequest &) -> HeartbeatResponse {
		auto db_strong = lock_live_db();
		auto db_state = GetDatabaseState(*db_strong);
		HeartbeatResponse resp;
		resp.ok = true;
		resp.worker_active_queries = db_state->GetClusterManager().GetWorkerStatus().active_query_count;
		return resp;
	};
	handlers.on_publish_runtime_filter = [lock_live_db](const PublishRuntimeFilterRequest &req) {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		hub->PublishRuntimeFilter(req);
	};
	handlers.on_cleanup_query = [lock_live_db](const CleanupQueryRequest &req) -> CleanupQueryResponse {
		auto db_strong = lock_live_db();
		auto hub = QueryExchangeHub::Get(*db_strong);
		hub->CleanupQuery(req.query_id);
		return CleanupQueryResponse {true};
	};
	return handlers;
}

//===--------------------------------------------------------------------===//
// Registration & Lifecycle Wiring
//===--------------------------------------------------------------------===//

void RegisterDistributedExecution(ExtensionLoader &loader) {
	auto &db = loader.GetDatabaseInstance();
	auto runtime_state = WorkerRpcRuntimeState::Get(db);
	if (!runtime_state->MarkExecutionRegistered()) {
		return;
	}

	RegisterExchangeSourceFunction(loader);
	loader.RegisterFunction(CreateDistributedPlanTableFunction());
	loader.RegisterFunction(CreateParallelWriteTableFunction());

	OptimizerExtension opt_ext;
	opt_ext.optimize_function = DuckSkeinOptimizeFunction;
	OptimizerExtension::Register(DBConfig::GetConfig(db), std::move(opt_ext));

	// Wire live Distributed Property-Aware DPhyp Join Hypergraph optimizer into Core Seam #8.
	CoreSeam8HookOptions dphyp_options;
	dphyp_options.worker_count_provider = [](ClientContext &ctx) -> uint64_t {
		try {
			const auto frozen = ReadFrozenQuerySettings(ctx);
			if (frozen.execution == ExecutionMode::OFF) {
				return 0;
			}
			const auto wsettings = ReadGlobalWorkerSettings(ctx);
			auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(ctx));
			const auto sel =
			    db_state->GetClusterManager().SelectCluster(frozen.execution, frozen.cluster, wsettings, false);
			if (frozen.execution == ExecutionMode::AUTO &&
			    (sel.selection_source == ClusterSelectionSource::NATIVE_LOCAL || sel.available_workers.size() < 2)) {
				return 0;
			}
			return static_cast<uint64_t>(sel.available_workers.size());
		} catch (...) {
			return 0;
		}
	};
	DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(db),
	                                           BuildCoreSeam8JoinOrderHook(std::move(dphyp_options)));

	auto db_state = GetDatabaseState(db);
	auto &cluster_mgr = db_state->GetClusterManager();
	weak_ptr<DatabaseInstance> db_weak = db.shared_from_this();

	weak_ptr<WorkerRpcRuntimeState> runtime_weak = runtime_state;
	cluster_mgr.SetServiceLifecycleHooks(
	    [db_weak, runtime_weak](const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                            TlsMode /*tls_mode*/, const string &session_id) {
		    auto db_strong = db_weak.lock();
		    auto runtime = runtime_weak.lock();
		    if (!db_strong || !runtime) {
			    return;
		    }
		    runtime->JoinRetiredStoppers();
		    TlsMode bound_tls = TlsMode::PLAINTEXT_LOOPBACK;
		    auto listener = TcpListener::Bind(endpoint, settings, bound_tls);
		    auto handlers = DistributedQueryCoordinator::BuildWorkerRpcHandlers(*db_strong, settings,
		                                                                        endpoint.canonical, session_id);
		    auto server = make_uniq<WorkerRpcServer>(std::move(listener), std::move(handlers));
		    runtime->StartServer(std::move(server));
	    },
	    [runtime_weak]() {
		    auto runtime = runtime_weak.lock();
		    if (runtime) {
			    runtime->StopServer();
		    }
	    });

	const string local_build = cluster_mgr.GetCoreBuildId();
	const string local_profile = cluster_mgr.GetExecutionProfileId();
	cluster_mgr.SetProbeFunction(
	    [local_build, local_profile](const NormalizedEndpoint &endpoint,
	                                 const GlobalWorkerSettings &settings) -> WorkerProbeResult {
		    try {
			    HelloRequest hello;
			    hello.caller_core_build_id = local_build;
			    hello.caller_execution_profile_id = local_profile;
			    return WorkerRpcClient::Hello(endpoint, settings, hello);
		    } catch (const std::exception &ex) {
			    WorkerProbeResult fail;
			    fail.reachable = false;
			    fail.detail = ex.what();
			    return fail;
		    }
	    });
}

} // namespace duckskein
} // namespace duckdb
