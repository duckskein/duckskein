#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/enums/pipeline_dependency_mode.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckdb/parallel/pipeline_graph_view.hpp"

#include <condition_variable>
#include <functional>
#include <mutex>

namespace duckdb {
namespace duckskein {

//===--------------------------------------------------------------------===//
// Active Query Registry (duckskein_queries / duckskein_cancel_query)
//===--------------------------------------------------------------------===//

struct QueryRuntimeRecord {
	string query_id;
	// "COORDINATOR" or "WORKER".
	string role;
	uint64_t connection_id = 0;
	string decision;
	string cluster_name;
	uint64_t worker_positions = 0;
	// "PLANNING", "RUNNING", "CANCELLING", "FINISHED", or "FAILED".
	string state = "PLANNING";
	uint64_t started_at_ms = 0;
	uint64_t deadline_ms = 0;
	uint64_t bytes_exchanged = 0;
	uint64_t tasks_live = 0;
	string primary_error;
	std::function<void()> cancel_callback;
};

// Thread-safe registry tracking active Coordinator and Worker queries within a DatabaseInstance.
class QueryRegistry {
public:
	void RegisterQuery(QueryRuntimeRecord record);
	void UpdateQuery(const string &query_id, const std::function<void(QueryRuntimeRecord &)> &updater);
	void FinishQuery(const string &query_id, const string &terminal_state, const string &primary_error = "");

	// Idempotent cancellation for active queries: returns true on the first transition to CANCELLING
	// (invoking `cancel_callback` once outside the lock), false if already CANCELLING.
	// Throws INVALID_ARGUMENT if `query_id` is unknown or already finished (Design Doc 12 section 8.2).
	bool CancelQuery(const string &query_id);

	// Returns a deterministic snapshot of all non-terminal queries sorted by (started_at_ms, query_id).
	vector<QueryRuntimeRecord> SnapshotActiveQueries() const;

	// Merges DuckDB max_execution_time_ms (0 = unlimited) with duckskein_max_query_duration_ms (> 0),
	// returning the earlier finite deadline in milliseconds using saturating arithmetic (Design Doc 09 section 7.2).
	static uint64_t ComputeEffectiveDeadlineMs(uint64_t now_ms, uint64_t max_execution_time_ms,
	                                           uint64_t duckskein_max_query_duration_ms);

private:
	mutable std::mutex mutex;
	unordered_map<string, QueryRuntimeRecord> records;
};

//===--------------------------------------------------------------------===//
// Worker Query Driver Pool (Core Seams #1, #2, #4, #5 + QueryScopeSet)
//===--------------------------------------------------------------------===//

// Network/runtime scope published atomically before entering DuckDB's native query lifecycle.
struct QueryScopeSet {
	string query_id;
	string worker_session_id;
	bool published = false;
	bool closed = false;
};

struct WorkerPlanExecutionResult {
	bool deduplicated_replay = false;
	bool succeeded = false;
	string query_id;
	string worker_session_id;
	string request_digest;
	string actual_pipeline_graph_digest;
	uint64_t pipelines_built_count = 0;
	uint64_t schedule_committed_count = 0;
	uint64_t tasks_started_count = 0;
	uint64_t executor_created_count = 0;
	uint64_t row_count = 0;
	vector<string> column_names;
	vector<LogicalType> column_types;
	vector<vector<Value>> rows;
};

// Coordinates Worker direct physical-plan starts: enforces `max_active_queries` (WORKER_QUERY_LIMIT),
// deduplicates identical `(query_id, worker_session_id)` Start requests (DSK-START-010), publishes
// `QueryScopeSet`, and executes via Core Seams #1, #2, #4, and #5 with zero re-planning (DSK-START-001/004).
class WorkerQueryDriverPool {
public:
	explicit WorkerQueryDriverPool(uint64_t max_active_queries, uint64_t admission_wait_ms = 0);

	// Coordinator/validation helper: restores the serialized plan and stops at OnPipelinesBuilt
	// (zero scheduled tasks) to compute the canonical 64-hex PipelineGraphView digest.
	static string ComputePipelineGraphDigest(ClientContext &validation_ctx, const vector<data_t> &physical_plan_bytes,
	                                         const PhysicalPlanStartMetadata &metadata, bool force_saturation = true);

	// Executes (or attaches to an identical in-flight/completed) Worker physical plan start.
	WorkerPlanExecutionResult
	ExecuteWorkerPlan(ClientContext &worker_ctx, const string &query_id, const string &worker_session_id,
	                  const vector<data_t> &physical_plan_bytes, const PhysicalPlanStartMetadata &metadata,
	                  const string &expected_pipeline_graph_digest, bool force_saturation = true);

	uint64_t MaxActiveQueries() const;
	uint64_t ActiveQueries() const;
	uint64_t QueuedWaiters() const;
	uint64_t TotalExecutorsCreated() const;
	bool HasPublishedScope(const string &query_id, const string &worker_session_id) const;

private:
	struct ExecutionEntry;

	static string MakeExecutionKey(const string &query_id, const string &worker_session_id);

private:
	const uint64_t max_active_queries;
	const uint64_t admission_wait_ms;

	mutable std::mutex pool_mutex;
	std::condition_variable admission_cv;
	uint64_t active_queries = 0;
	uint64_t queued_waiters = 0;
	atomic<uint64_t> total_executors_created {0};
	unordered_map<string, shared_ptr<ExecutionEntry>> executions;
	unordered_map<string, QueryScopeSet> active_scopes;
};

//===--------------------------------------------------------------------===//
// Speculative Local-vs-Cluster Racing (DSK-START-014)
//===--------------------------------------------------------------------===//

enum class RaceBranch : uint8_t { LOCAL = 0, DISTRIBUTED = 1 };

enum class CompletionState : uint8_t { PENDING = 0, LOCAL_WON = 1, DISTRIBUTED_WON = 2, CANCELLED = 3 };

// Atomic single-winner completion latch arbitrating local vs distributed racing and cancellation.
// Guarantees at most one branch wins and invokes the loser's cancel callback immediately.
class QueryCompletionLatch {
public:
	void SetCancelCallback(RaceBranch branch, std::function<void()> callback);
	void SetStateChangeCallback(std::function<void()> callback);

	// Atomically claims PENDING -> LOCAL_WON or DISTRIBUTED_WON; triggers loser cancellation outside the lock.
	bool TryClaimWinner(RaceBranch branch);

	// Atomically transitions PENDING -> CANCELLED; triggers both branch cancellation callbacks outside the lock.
	bool TryCancel();

	CompletionState State() const {
		return state.load(std::memory_order_acquire);
	}
	bool IsPending() const {
		return State() == CompletionState::PENDING;
	}

private:
	atomic<CompletionState> state {CompletionState::PENDING};
	mutable std::mutex callback_mutex;
	std::function<void()> cancel_local;
	std::function<void()> cancel_distributed;
	std::function<void()> on_state_change;
	bool local_cancel_invoked = false;
	bool distributed_cancel_invoked = false;
};

struct RaceBranchOutcome {
	bool succeeded = false;
	string result_value;
	string error_message;
};

struct RaceResult {
	CompletionState winner = CompletionState::PENDING;
	bool distributed_launched = false;
	bool local_cancelled = false;
	bool distributed_cancelled = false;
	string winner_payload;
	string error_message;
};

using race_branch_fn_t = std::function<RaceBranchOutcome()>;
using race_cancel_fn_t = std::function<void()>;

// Coordinates `auto` mode speculative local-vs-cluster racing with deterministic cv synchronization.
class SpeculativeRaceCoordinator {
public:
	// Starts local immediately; if `race_delay_ms == 0`, never launches distributed.
	// Otherwise waits on a condition variable woken immediately on local completion or external cancellation,
	// launching distributed only if local is still running when `race_delay_ms` elapses (or `on_race_armed`
	// fires its trigger). Joins all launched threads before returning.
	static RaceResult RunRace(uint64_t race_delay_ms, race_branch_fn_t local_fn, race_branch_fn_t distributed_fn,
	                          race_cancel_fn_t cancel_local_fn, race_cancel_fn_t cancel_distributed_fn,
	                          shared_ptr<QueryCompletionLatch> external_latch = nullptr,
	                          std::function<void(std::function<void()>)> on_race_armed = nullptr);
};

//===--------------------------------------------------------------------===//
// Pre-First-Row Statement Retry Controller (DSK-FAIL-013)
//===--------------------------------------------------------------------===//

struct StatementAttemptResult {
	bool succeeded = false;
	bool first_row_delivered = false;
	bool is_retryable_worker_or_transport_failure = false;
	string failed_worker;
	string error_message;
};

struct StatementRetryOutcome {
	bool succeeded = false;
	uint32_t attempts_made = 0;
	uint32_t retries_performed = 0;
	vector<string> excluded_workers;
	string final_error;
};

using statement_attempt_fn_t = std::function<StatementAttemptResult(
    uint32_t attempt_idx, const string &pinned_read_view, const vector<string> &candidate_workers)>;

// Enforces Design Doc 09 section 11 bounded pre-first-row whole-statement retry semantics.
class StatementRetryController {
public:
	static StatementRetryOutcome ExecuteWithRetry(bool is_read_only, uint64_t max_retries,
	                                              const string &pinned_read_view_token,
	                                              const vector<string> &available_workers,
	                                              const statement_attempt_fn_t &attempt_fn);
};

//===--------------------------------------------------------------------===//
// Owner-Loss Watchdog Policy (DSK-FAIL-006 / DSK-FAIL-007)
//===--------------------------------------------------------------------===//

// Deterministic check returning true iff elapsed time strictly exceeds `owner_loss_timeout_ms`.
bool CheckOwnerLoss(uint64_t last_heartbeat_ms, uint64_t now_ms, uint64_t owner_loss_timeout_ms);

// Cancels `query_id` in `registry` with OWNER_UNREACHABLE when CheckOwnerLoss returns true.
bool TriggerOwnerLossIfExpired(QueryRegistry &registry, const string &query_id, uint64_t last_heartbeat_ms,
                               uint64_t now_ms, uint64_t owner_loss_timeout_ms);

} // namespace duckskein
} // namespace duckdb
