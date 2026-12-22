#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/config.hpp"
#include "duckskein/interface/explain_snapshot.hpp"
#include "duckskein/network/worker_rpc.hpp"
#include "duckskein/provider/parallel_writer.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class ExtensionLoader;
class PhysicalPlan;

namespace duckskein {

// Describes one distributed execution stage (W parallel Worker fragments or 1 Coordinator root).
struct DistributedStageDescriptor {
	uint32_t stage_id = 0;
	bool is_coordinator_root = false;
	uint32_t worker_count = 0;
	StageOutputRouting output_routing;
	vector<uint32_t> input_exchange_ids;
	// Serialized Core Seam #4 PhysicalPlan bytes per worker position (with per-worker Core Seam #11 SealedFileList).
	vector<vector<data_t>> per_worker_plan_bytes;
	vector<string> per_worker_plan_digests;
	vector<string> per_worker_pipeline_digests;
	// Cached wire-encoded PlanEnvelopes and sealed pipeline digests avoiding re-encoding on dispatch.
	vector<vector<data_t>> per_worker_envelope_wire_bytes;
	vector<string> per_worker_sealed_pipeline_digests;
	PhysicalPlanStartMetadata metadata;
	string physical_outline;
	uint64_t estimated_rows = 0;
	vector<BuildRuntimeFilterSpec> build_filters;
	vector<ProbeRuntimeFilterSpec> probe_filters;
};

// Describes a distributed Runtime Filter edge from a build stage to a probe stage (Design Doc 05).
struct DistributedRuntimeFilterDescriptor {
	uint32_t filter_id = 0;
	uint32_t producer_stage_id = 0;
	uint32_t consumer_stage_id = 0;
	uint32_t build_key_col = 0;
	uint32_t probe_key_col = 0;
	uint8_t filter_kind = 1; // 0 = MIN_MAX, 1 = BLOOM_SET
	uint64_t max_bloom_entries = 500000ULL;
	uint32_t bloom_num_blocks = 1024U;
	uint32_t in_set_limit = 1024U;
	bool supports_min_max = true;
	bool is_scan_only_pushdown = false;
	string wait_policy = "WAIT_UP_TO";
};

// Per-Worker execution telemetry captured during the most recent distributed query on a DatabaseInstance.
struct WorkerExecutionStats {
	uint32_t worker_position = 0;
	string endpoint;
	uint64_t stages_executed = 0;
	uint64_t rows_produced = 0;
	uint64_t bytes_sent = 0;
	uint64_t optimizer_invocations = 0;
};

// Per-Runtime-Filter pruning telemetry captured during the most recent distributed query.
struct RuntimeFilterExecutionStats {
	uint32_t filter_id = 0;
	string state = "NOT_READY";
	string effective_mode;
	uint64_t rows_before = 0;
	uint64_t rows_after = 0;
	uint64_t pruned_rows = 0;
	bool scan_pushed = false;
	bool bypassed = false;
};

// Aggregate telemetry for the most recent distributed query on a DatabaseInstance (for EXPLAIN ANALYZE and tests).
struct DistributedQueryExecutionSummary {
	string query_id;
	string cluster_name;
	uint64_t total_stages = 0;
	uint64_t total_bytes_exchanged = 0;
	uint64_t total_worker_optimizer_invocations = 0;
	vector<WorkerExecutionStats> per_worker;
	vector<RuntimeFilterExecutionStats> per_filter;
};

// Describes one producer-to-consumer native DataChunk Exchange edge in the distributed stage DAG.
struct DistributedExchangeDescriptor {
	uint32_t exchange_id = 0;
	uint32_t producer_stage_id = 0;
	uint32_t consumer_stage_id = 0;
	StageOutputRoutingKind kind = StageOutputRoutingKind::GATHER;
	uint32_t producer_count = 1;
	uint32_t consumer_count = 1;
	vector<LogicalType> types;
	vector<string> names;
	vector<uint32_t> hash_key_columns;
	bool use_shared_spool = false;
	// GATHER only: delivers the rows of the producers one after the other, in the order of a local run.
	bool ordered = false;
};

// Complete sealed distributed execution plan ready for dispatch across W Workers over TCP/mTLS or SHARED_SPOOL.
struct DistributedQueryPlan {
	string query_id;
	string cluster_name;
	vector<WorkerCandidate> workers;
	// Stages in strict topological order (leaf scans first, root stage last).
	vector<DistributedStageDescriptor> stages;
	vector<DistributedExchangeDescriptor> exchanges;
	vector<DistributedRuntimeFilterDescriptor> runtime_filters;
	vector<LogicalType> output_types;
	vector<string> output_names;
	// When true, the Coordinator runs `coordinator_root_plan_bytes` consuming gathered Worker exchange channels;
	// when false, the final Worker stage gathers output chunks directly into `root_gather_exchange_id`.
	bool has_coordinator_root_plan = false;
	vector<data_t> coordinator_root_plan_bytes;
	PhysicalPlanStartMetadata coordinator_root_metadata;
	uint32_t root_gather_exchange_id = 0;
	FrozenQuerySettings frozen_settings;
	GlobalWorkerSettings worker_settings;
	string spool_uri;
	bool use_shared_spool = false;
	// Parallel multi-Worker Parquet / Lakehouse write specification (when is_parallel_write == true).
	bool is_parallel_write = false;
	string write_target_dir;
	vector<string> write_column_names;
	string write_compression = "snappy";
	uint64_t write_row_group_size = 122880ULL;
	bool write_empty_file = true;
	CopyOverwriteMode write_overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	uint32_t parallel_write_stage_id = 0;
};

// Cuts a Coordinator DuckDB PhysicalPlan into a multi-stage distributed DAG using Core Seams #4 and #11.
class PhysicalPlanFragmenter {
public:
	// Fragments `physical_plan` for execution across `workers`. Returns nullptr, and the reason in `refusal`, if no
	// part of it can run there.
	static unique_ptr<DistributedQueryPlan> Fragment(ClientContext &context, PhysicalPlan &physical_plan,
	                                                 const vector<string> &output_names, const string &query_id,
	                                                 const string &cluster_name, const vector<WorkerCandidate> &workers,
	                                                 const FrozenQuerySettings &frozen_settings,
	                                                 const GlobalWorkerSettings &worker_settings,
	                                                 optional_ptr<string> refusal = nullptr);

	// Fragments the input query of a COPY TO directory Parquet statement for parallel multi-Worker shard writing.
	// Returns nullptr when the top operator requires Coordinator-only execution (falls back cleanly to native COPY).
	static unique_ptr<DistributedQueryPlan>
	FragmentForParallelWrite(ClientContext &context, PhysicalPlan &input_physical_plan,
	                         const vector<string> &write_column_names, const string &target_dir,
	                         const string &compression, uint64_t row_group_size, bool write_empty_file,
	                         CopyOverwriteMode overwrite_mode, const string &query_id, const string &cluster_name,
	                         const vector<WorkerCandidate> &workers, const FrozenQuerySettings &frozen_settings,
	                         const GlobalWorkerSettings &worker_settings, optional_ptr<string> refusal = nullptr);
};

// Orchestrates end-to-end distributed query execution across real TCP/mTLS Worker processes and Coordinator gather.
class DistributedQueryCoordinator {
public:
	// Executes a sealed DistributedQueryPlan across all Workers and returns the collected result chunks.
	static vector<unique_ptr<DataChunk>> ExecuteDistributedPlan(ClientContext &context,
	                                                            const DistributedQueryPlan &plan,
	                                                            const string &coordinator_endpoint,
	                                                            uint64_t *out_total_bytes_exchanged = nullptr,
	                                                            uint64_t *out_worker_optimizer_invocations = nullptr);

	// Executes a sealed parallel-write DistributedQueryPlan across all Workers, validates every Worker's
	// TaskWriteManifest, commits atomically via `commit_adapter` (defaulting to DirectoryParquetCommitAdapter when
	// null), records the tri-state outcome in WriteCoordinator + DuckSkeinDatabaseState, and cleans up all staged
	// files on any pre-commit Worker failure.
	static ParallelWriteCommitResult
	ExecuteParallelWritePlan(ClientContext &context, const DistributedQueryPlan &plan,
	                         shared_ptr<ParallelWriteCommitAdapter> commit_adapter = nullptr,
	                         uint64_t *out_total_bytes_exchanged = nullptr,
	                         uint64_t *out_worker_optimizer_invocations = nullptr);

	// Worker-side RPC handler for START_STAGE_REQ: decodes PlanEnvelope, runs zero-rebind ExecutePhysicalPlan
	// (Core Seams #1/#2/#4/#5), and streams native DataChunk frames (Core Seam #6) per `request.output_routing`.
	static StartStageResponse ExecuteStageTaskOnWorker(DatabaseInstance &db,
	                                                   const GlobalWorkerSettings &worker_settings,
	                                                   const StartStageRequest &request);

	// Projects a DistributedQueryPlan into a sealed EXPLAIN snapshot (design doc 12 section 8.3).
	static DuckSkeinExplainSnapshot BuildExplainSnapshot(ClientContext &context, const DistributedQueryPlan &plan);

	// Returns execution telemetry for the most recent distributed query run on `db` (false if none yet).
	static bool GetLastExecutionSummary(DatabaseInstance &db, DistributedQueryExecutionSummary &out_summary);

	// Builds lifetime-safe WorkerRpcHandlers capturing a weak_ptr<DatabaseInstance> so RPC callbacks fail cleanly
	// with WORKER_SHUTTING_DOWN if invoked during or after DatabaseInstance teardown.
	static WorkerRpcHandlers BuildWorkerRpcHandlers(DatabaseInstance &db, const GlobalWorkerSettings &worker_settings,
	                                                const string &advertised_endpoint, const string &session_id);
};

// Registers `duckskein_exchange_source`, internal distributed plan scan, the automatic SQL OptimizerExtension hook,
// and wires LocalClusterManager to live WorkerRpcServer + WorkerRpcClient::Hello.
void RegisterDistributedExecution(ExtensionLoader &loader);

} // namespace duckskein
} // namespace duckdb
