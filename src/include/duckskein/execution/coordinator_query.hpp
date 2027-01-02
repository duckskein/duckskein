#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/persistent/copy_output_lifecycle.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/running_queries.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/planning/cost_model.hpp"

#include <condition_variable>
#include <functional>
#include <mutex>
#include <set>

namespace duckdb {
class BufferedData;
class ClientContext;
class FileSystem;
class LocalSinkState;
class PhysicalOperator;
class Pipeline;
class PipelineBroadcastExchange;

namespace duckskein {

struct RetryExecutionSpec;

// Tracks root pipeline Combine(), top-level constant LIMIT, empty non-spilled HASH_JOIN spill pipelines, and buffered
// streaming CTE completion so both DistributedResultSink and retry-wrapped execution classify early closes accurately.
class RootPipelineCompletionTracker {
public:
	RootPipelineCompletionTracker();
	~RootPipelineCompletionTracker();

	static optional_idx ExtractTopLevelConstantLimit(const PhysicalOperator &root);

	void ResetForPipelines(const vector<shared_ptr<Pipeline>> &sink_pipelines, const PhysicalOperator &plan);
	void OnParallelPipelineScheduled(idx_t task_count) const;
	void OnGetLocalSinkState(Pipeline &pipeline) const;
	bool OnSinkChunk(idx_t chunk_size, const LocalSinkState &local_state, bool blocked,
	                 bool allow_immediate_limit) const;
	bool OnCombine(ClientContext &context, Pipeline &pipeline) const;
	bool IsBufferedCteCompleteOnClose(ClientContext &context, idx_t completed, idx_t total,
	                                  bool allow_buffered_cte) const;

private:
	struct PipelineTrack {
		bool initialized = false;
		bool external_input = false;
		bool empty_spill = false;
		bool exact_tasks = false;
		bool in_parallel_pool = false;
		idx_t expected_tasks = 0;
		idx_t combined_tasks = 0;
		vector<weak_ptr<Pipeline>> external_producers;
		unordered_map<const Pipeline *, idx_t> external_producer_tasks;
	};

	struct BufferedCteTrack {
		bool checked = false;
		bool active = false;
		bool spill_scheduled = false;
		shared_ptr<PipelineBroadcastExchange> exchange;
		idx_t consumer_idx = 0;
		optional_ptr<PhysicalOperator> spill_join;
		shared_ptr<Pipeline> spill_pipeline;
	};

	void RecordBufferedCteSource(Pipeline &pipeline) const;
	void ResolveExternalInputInLocalSinkState(Pipeline &pipeline) const;
	bool AllInitializedPipelinesComplete() const;
	bool AllTrackedPipelinesComplete() const;
	bool IsTrackComplete(const PipelineTrack &track) const;

	optional_idx constant_limit;
	mutable std::mutex track_lock;
	mutable std::condition_variable resolve_cv;
	mutable unordered_map<Pipeline *, PipelineTrack> tracked_pipelines;
	mutable unordered_set<const Pipeline *> resolving_producers;
	mutable unordered_map<const LocalSinkState *, bool> counted_blocked_chunks;
	mutable BufferedCteTrack buffered_cte;
	mutable idx_t pool_pipeline_count = 0;
	mutable idx_t pool_scheduled_pipelines = 0;
	mutable idx_t pool_scheduled_tasks = 0;
	mutable idx_t pool_combined_tasks = 0;
	mutable idx_t emitted_rows = 0;
};

// Returns true iff `error` is a transient Worker or network failure eligible for pre-first-row failover retry.
bool IsRetryableWorkerError(const ErrorData &error);

// A distributed query while it runs, on its Coordinator. All Worker communication runs over shared persistent
// PeerMultiplexer streams on IoReactor (zero dedicated threads per query).
class CoordinatorQuery {
public:
	using FailureHook = std::function<void(const ErrorData &error)>;

	// `new_directory` is the directory of a COPY if the statement has created it.
	CoordinatorQuery(ClientContext &context, shared_ptr<const DistributedPlan> plan, string new_directory);
	// Returns when no Worker works on the query any more, or cannot be reached.
	~CoordinatorQuery();

	CoordinatorQuery(const CoordinatorQuery &) = delete;
	CoordinatorQuery &operator=(const CoordinatorQuery &) = delete;

	// Registers a callback invoked on the first CoordinatorQuery failure, strictly before exchanges fail/wake readers.
	void SetFailureHook(FailureHook hook);
	void Start(ClientContext &context, bool record_started = true);
	// Stops all Workers and joins receiver threads; idempotent and safe to call before destruction.
	void Stop();
	// Suppresses recording a terminal outcome metric for this query (used when a failed attempt will be retried).
	void SuppressOutcomeMetric();
	// Returns endpoints of Workers whose own Coordinator link failed or reported WORKER_UNAVAILABLE.
	vector<string> FailedWorkers();

	OpenExchange OpenInput(uint32_t exchange) const {
		return exchanges.OpenInput(exchange);
	}

	const shared_ptr<ExchangeOutput> &GetOutput(uint32_t exchange) const {
		return exchanges.GetOutput(exchange);
	}
	enum class ReadyState : uint8_t { READY, BLOCKED, FAILED };

	// Must be called when the Coordinator has sent all rows of a stage that it runs itself.
	void FinishStage(uint32_t stage);
	// Reports whether all Workers sent QUERY_READY (READY), the query failed or is stopping (FAILED), or registers
	// `interrupt_state` until one of those transitions occurs (BLOCKED).
	ReadyState WaitUntilReady(const InterruptState &interrupt_state);
	// Adds the keys that a participant has for a runtime filter. The filter goes to the Workers when it is complete.
	void AddFilterKeys(idx_t participant, RuntimeFilterMessage contribution);
	// Sends EXCHANGE_CLOSE to a Worker once all Workers reached QUERY_READY, or drops it if the query failed/stopped.
	void SendExchangeClose(idx_t worker, uint32_t exchange);

	// Has the files deleted that a COPY has written, when the query ends. See StopQueryMessage.
	void DiscardFiles(string directory, string file_tag, string copy_new_directory) {
		std::lock_guard<std::mutex> guard(lock);
		discard_files = true;
		discard_copies.push_back({std::move(directory), std::move(file_tag), std::move(copy_new_directory)});
	}
	// Clears Coordinator-side COPY discard targets after CoordinatorState::StatementEnd has already swept them.
	void ClearDiscardCopies() {
		std::lock_guard<std::mutex> guard(lock);
		discard_files = false;
		discard_copies.clear();
	}
	// Returns all file paths reported by Workers as created during this query.
	vector<string> CreatedFiles() {
		std::lock_guard<std::mutex> guard(lock);
		return created_files;
	}
	const vector<string> &SerializedSecrets() const {
		return serialized_secrets;
	}

	// Describes the stages that the rows of an exchange went through, once the last row has arrived.
	InsertionOrderPreservingMap<string> DescribeStages(uint32_t exchange);
	// Marks that all Coordinator result work completed cleanly without error.
	void MarkPipelinesCompleted();
	bool PipelinesCompleted();
	// Records the final query outcome metric once when the Coordinator statement finishes.
	void RecordEnd(bool interrupted, optional_ptr<ErrorData> error);

private:
	// How long to wait for the Workers at the end of the query
	static constexpr idx_t STOP_TIMEOUT_MS = 5000;
	// How long to wait for the reports of stages whose rows have arrived
	static constexpr idx_t REPORT_TIMEOUT_MS = 1000;

	// What the participants of a stage have reported about it
	struct StageStatistics {
		unordered_set<idx_t> finished_senders;
		idx_t finished_participants = 0;
		// Of the participant that has sent the most
		idx_t most_rows_sent = 0;
		// Of each consumer
		vector<idx_t> rows;
		idx_t bytes = 0;
	};

	void OpenWorkerMuxStream(idx_t worker, idx_t attempt, const shared_ptr<const MemoryStream> &start_message,
	                         const ErrorData &retry_lost_error);
	void FinishWorkerLink(idx_t worker, const ErrorData &error);
	StartQueryMessage CreateStartMessage(idx_t worker) const;
	void HandleMessage(idx_t worker, MessageType type, AllocatedData payload);
	void HandleRangeSample(idx_t worker, RangeSampleMessage sample);
	void HandleWindowSummary(idx_t worker, WindowSummaryMessage summary);
	void HandleWindowHaloInfo(idx_t worker, WindowHaloInfoMessage info);
	void HandleWindowHaloSlice(idx_t worker, WindowHaloSliceMessage slice);
	void HandleAdaptiveBuildStats(idx_t worker, const AdaptiveBuildStatsMessage &stats);
	void HandleAdaptiveProbeStats(idx_t worker, AdaptiveProbeStatsMessage stats);
	void MaybeDecideAdaptivePairLocked(uint32_t pair_id, vector<pair<vector<idx_t>, AdaptiveRouteMessage>> &to_send);
	void AddStatistics(idx_t participant, const StageFinishedMessage &finished);
	bool HasFinished(uint32_t stage) const;
	idx_t SendToWorkers(const vector<idx_t> &participants, MessageType type,
	                    const shared_ptr<const MemoryStream> &payload = nullptr);
	void SendExchangeCloseLocked(idx_t worker, uint32_t exchange);
	void SetStopped(idx_t worker);
	void Fail(const ErrorData &error);

	const shared_ptr<const DistributedPlan> plan;
	const string query_id;
	const TransportSettings settings;
	const SessionSemanticsManifest session;
	const timestamp_t transaction_start;
	const idx_t exchange_credit_bytes;
	const bool exchange_compression;
	const uint32_t runtime_filter_max_wait_ms;
	const DistributedCostModel cost_model;
	FileSystem &fs;
	// Empty if no exchange goes through files
	const string spool_directory;
	const string new_directory;
	const vector<string> serialized_secrets;
	// Declared before `exchanges` so the authenticated spool FileSystem outlives all SpoolWriters/SpoolInputs.
	unique_ptr<QuerySecretSession> spool_session;
	const shared_ptr<RunningQueries> running_queries;
	DatabaseInstance &db;

	struct FilterState {
		unordered_set<idx_t> contributors;
		// The keys of `merged` contributors. Empty while they are merged with others, and when the filter is complete.
		shared_ptr<JoinKeyFilter> keys;
		idx_t merged = 0;
		// For EXPLAIN ANALYZE
		string description;
	};

	struct RangeState {
		unordered_set<idx_t> contributors;
		vector<WeightedRangeSample> samples;
	};

	struct WindowPatchState {
		unordered_set<idx_t> contributors;
		vector<WindowSummaryData> summaries;
	};

	struct WindowHaloSliceKey {
		idx_t src_idx = 0;
		idx_t target_idx = 0;
		bool is_leading = false;

		bool operator<(const WindowHaloSliceKey &other) const {
			if (src_idx != other.src_idx) {
				return src_idx < other.src_idx;
			}
			if (target_idx != other.target_idx) {
				return target_idx < other.target_idx;
			}
			return is_leading < other.is_leading;
		}
	};

	struct IncomingHaloInfo {
		unique_ptr<ColumnDataCollection> head;
		ColumnDataAppendState head_append;
		unique_ptr<ColumnDataCollection> tail;
		ColumnDataAppendState tail_append;
		idx_t row_count = 0;
		bool complete = false;
	};

	struct WindowHaloState {
		unordered_set<idx_t> contributors;
		vector<WindowHaloInfoData> infos;
		vector<IncomingHaloInfo> incoming_infos;
		std::set<WindowHaloSliceKey> expected_slices;
		// By target producer index -> (source producer index -> BufferAllocator-backed chunks), preserving source
		// order.
		vector<map<idx_t, vector<AllocatedData>>> leading_by_target;
		vector<map<idx_t, vector<AllocatedData>>> trailing_by_target;
		idx_t accumulated_chunks = 0;
		idx_t accumulated_bytes = 0;
	};

	struct AdaptivePairState {
		unordered_set<idx_t> build_contributors;
		idx_t total_build_rows = 0;
		idx_t total_build_bytes = 0;
		bool any_build_overflow = false;
		unordered_set<idx_t> probe_contributors;
		idx_t total_probe_sampled = 0;
		unordered_map<uint64_t, idx_t> merged_probe_hashes;
		bool decided = false;
	};

	struct PendingFilter {
		vector<idx_t> receivers;
		shared_ptr<const MemoryStream> message;
	};

	struct PendingClose {
		idx_t worker;
		uint32_t exchange;
	};

	std::mutex lock;
	std::condition_variable changed;
	idx_t ready_workers = 0;
	vector<bool> ready_worker_flags;
	vector<InterruptState> ready_waiters;
	vector<PendingFilter> pending_filters;
	vector<PendingClose> pending_closes;
	// Whether nothing has to be awaited from the Worker any more: it has stopped the query, or is gone, or has never
	// been asked
	vector<bool> stopped_workers;
	// Whether the Worker's receiver thread has finished RunWorkerLink (including clean SESSION_END teardown).
	vector<bool> link_exited;
	vector<StageStatistics> statistics;
	vector<FilterState> filters;
	unordered_map<uint32_t, RangeState> range_states;
	unordered_map<uint32_t, WindowPatchState> window_patch_states;
	unordered_map<uint32_t, WindowHaloState> window_halo_states;
	vector<AdaptivePairState> adaptive_pair_states;
	unordered_set<uint32_t> cancelled_stages;
	bool started = false;
	bool outcome_recorded = false;
	bool pipelines_completed = false;
	bool failed = false;
	ErrorData failure_error;
	bool stopping = false;
	bool threads_stopped = false;
	struct DiscardCopyTarget {
		string directory;
		string file_tag;
		string new_directory;
	};

	struct CallbackGate {
		std::mutex lock;
		std::condition_variable cv;
		bool closed = false;
		idx_t in_flight = 0;
	};

	bool discard_files = false;
	vector<DiscardCopyTarget> discard_copies;
	vector<string> created_files;
	vector<ErrorData> worker_errors;
	vector<bool> failed_workers;
	FailureHook failure_hook;
	shared_ptr<CallbackGate> callback_gate;

	// Declared after spool_session, callback_gate, and lock/pending state so spool inputs and close callbacks never
	// outlive the spool FileSystem, gate, mutex, or queues during teardown.
	QueryExchanges exchanges;
};

// Runs the distributed queries of a connection. A query starts when the first operator needs it, and ends with the
// statement.
class CoordinatorState : public ExchangeProvider {
public:
	using CompletionCheck = std::function<bool(ClientContext &, idx_t, idx_t)>;

	CoordinatorState();
	~CoordinatorState() override;

	static shared_ptr<CoordinatorState> Get(ClientContext &context);

	// Returns the running query of the statement, which has this plan.
	shared_ptr<CoordinatorQuery> GetQuery(ClientContext &context, const shared_ptr<const DistributedPlan> &plan);
	// Starts a query attempt controlled by DistributedRetrySource with failure and exchange-error interception hooks.
	shared_ptr<CoordinatorQuery> StartRetryableAttempt(ClientContext &context,
	                                                   const shared_ptr<const DistributedPlan> &plan,
	                                                   CoordinatorQuery::FailureHook on_failure,
	                                                   std::function<bool(const ErrorData &)> suppress_check,
	                                                   bool is_retry);
	// Stops and clears the active CoordinatorQuery after a failed attempt, returning endpoints that failed.
	vector<string> ResetAttemptForRetry(ClientContext &context, bool suppress_outcome = true);
	// Installs a one-shot result sink wrapper to observe root pipeline Combine() completion on streaming results, and
	// optionally wrap execution with pre-first-row failover retry without altering the statement's PhysicalPlan root.
	void InstallResultCollector(ClientContext &context, bool has_copy = false);
	void InstallResultCollector(ClientContext &context, bool has_copy, unique_ptr<RetryExecutionSpec> retry_spec);
	unique_ptr<RetryExecutionSpec> TakePendingRetrySpec();
	void SetResultBuffer(weak_ptr<BufferedData> buffer);
	void SetCompletionCheck(weak_ptr<const CompletionCheck> check);
	void OnRootPipelinesCombined(ClientContext &context);
	// Marks the active CoordinatorQuery's pipelines complete without looking up Executor::Get(context) (safe during
	// Executor teardown when active_query->executor is already being reset).
	void MarkPipelinesCompleted();
	OpenExchange Open(ClientContext &context, const ExchangeSourceData &source) override;
	void OnExchangeClose(ClientContext &context) override;
	bool ShouldSuppressErrorForRetry(ClientContext &context, const ErrorData &error) override;
	InsertionOrderPreservingMap<string> DescribeStages(uint32_t exchange) override;

	// Prepares the directory that the Workers copy to and returns an opaque handle for MarkCopyProduced. Newly written
	// files are only committed once the enclosing statement (and transaction, for transactional lakehouse writes)
	// succeeds; any failure deletes them while leaving pre-existing files intact.
	idx_t BeginCopy(ClientContext &context, const string &directory, CopyOverwriteMode overwrite_mode, string file_tag,
	                bool transactional = false);
	// Materializes any deferred COPY targets on `plan` (if not already done for this statement) and prepares or claims
	// the directory for `copy_index`, returning an opaque handle for MarkCopyProduced.
	idx_t BeginCopyForPlan(ClientContext &context, const shared_ptr<const DistributedPlan> &plan, idx_t copy_index);
	// Validates that every Worker-reported COPY output path belongs to `copy_id`'s target directory and query tag.
	void ValidateCopyFiles(idx_t copy_id, const vector<string> &written_files);
	// Records that all Workers finished writing and reported their output files for `copy_id`; actual commit is
	// deferred until the statement and enclosing commit succeed.
	void MarkCopyProduced(idx_t copy_id, vector<string> written_files);

	void StatementBegin(ClientContext &context) override;
	void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) override;
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override;
	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override;
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context,
	                         optional_ptr<ErrorData> error) override;

private:
	struct PendingCopy {
		unique_ptr<CopyOutputLifecycle> directory;
		string directory_path;
		// Normalized local path if this statement created the directory; empty if it existed or is remote.
		string new_directory;
		// Highest newly created local ancestor when `create_parents` created missing parent directories.
		string created_root_directory;
		string file_tag;
		optional_idx copy_index;
		vector<string> replaced_files;
		vector<string> created_files;
		TransportSettings settings;
		vector<string> serialized_secrets;
		bool produced = false;
		bool transactional = false;
		bool from_current_query = true;
		bool created_directory = false;
		bool pre_prepared = false;
	};

	shared_ptr<const DistributedPlan> EnsureMaterializedPlan(ClientContext &context,
	                                                         const shared_ptr<const DistributedPlan> &plan,
	                                                         std::unique_lock<std::mutex> &guard);
	idx_t BeginCopyLocked(ClientContext &context, const string &directory, CopyOverwriteMode overwrite_mode,
	                      string file_tag, bool transactional, bool pre_prepare, bool create_parents = false,
	                      optional_idx copy_index = optional_idx(), bool materialized_empty_directory = false);
	void RestoreResultCollector(ClientContext &context);
	void BeginTrackedStatement(bool writes);
	void CommitPending(ClientContext &context, PendingCopy &pending);
	void DiscardPending(ClientContext &context, PendingCopy &pending);
	void CommitAllPending(ClientContext &context, bool include_transactional);
	void DiscardAllPending(ClientContext &context);
	void DiscardCurrentQueryPending(ClientContext &context);

	std::mutex lock;
	std::condition_variable state_changed;
	shared_ptr<CoordinatorQuery> query;
	std::function<bool(const ErrorData &)> attempt_suppress_check;
	shared_ptr<const DistributedPlan> active_plan_key;
	shared_ptr<const DistributedPlan> materialized_plan;
	bool materializing = false;
	bool starting_query = false;
	ErrorData materialization_error;
	shared_ptr<const DistributedPlan> query_start_error_plan;
	ErrorData query_start_error;
	weak_ptr<BufferedData> result_buffer;
	weak_ptr<const CompletionCheck> completion_check;
	unique_ptr<RetryExecutionSpec> pending_retry_spec;
	bool result_collector_installed = false;
	bool tracks_pipelines = false;
	bool statement_writes = false;
	shared_ptr<CoordinatorQuery> pending_outcome_query;
	bool pending_outcome_writes = false;
	vector<PendingCopy> active_copies;
	vector<PendingCopy> pending_commits;
};

// Returns true iff `path` is a strict descendant inside `directory` without parent-directory traversal or
// non-native separator confusion.
bool IsPathWithinDirectory(const string &path, const string &directory);

} // namespace duckskein
} // namespace duckdb
