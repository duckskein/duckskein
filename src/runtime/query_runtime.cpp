#include "duckskein/runtime/query_runtime.hpp"

#include "duckskein/error.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <thread>

namespace duckdb {
namespace duckskein {

namespace {

// Read-only stream over caller-owned plan bytes without copying or const_cast.
class PlanBytesReadStream : public ReadStream {
public:
	PlanBytesReadStream(const_data_ptr_t data_p, idx_t size_p) : data(data_p), size(size_p), position(0) {
	}

	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		ReadData(QueryContext(), buffer, read_size);
	}

	void ReadData(QueryContext, data_ptr_t buffer, idx_t read_size) override {
		if (read_size > size - position) {
			throw SerializationException("Failed to deserialize physical plan: unexpected end of payload");
		}
		if (read_size > 0) {
			std::memcpy(buffer, data + position, read_size);
			position += read_size;
		}
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t position;
};

bool IsValidQueryRole(const string &role) {
	return role == "COORDINATOR" || role == "WORKER";
}

bool IsValidQueryState(const string &state) {
	return state == "PLANNING" || state == "RUNNING" || state == "CANCELLING" || state == "FINISHED" ||
	       state == "FAILED";
}

bool IsTerminalQueryState(const string &state) {
	return state == "FINISHED" || state == "FAILED";
}

// RAII scope guard for restoring ClientContext state and settings across direct physical plan starts.
struct ScopeExitGuard {
	explicit ScopeExitGuard(std::function<void()> fn_p) : fn(std::move(fn_p)) {
	}
	~ScopeExitGuard() {
		if (fn) {
			fn();
		}
	}
	ScopeExitGuard(const ScopeExitGuard &) = delete;
	ScopeExitGuard &operator=(const ScopeExitGuard &) = delete;

	std::function<void()> fn;
};

// Core Seam #2 ClientContextState enforcing pre-schedule PipelineGraphView digest verification
// and counting OnScheduleCommitted / OnTaskStart invocations.
class WorkerCheckpointState : public ClientContextState {
public:
	WorkerCheckpointState(string expected_digest_p, bool stop_always_p)
	    : expected_digest(std::move(expected_digest_p)), stop_always(stop_always_p) {
	}

	PipelineBuildCheckpointAction OnPipelinesBuilt(ClientContext &, const PipelineGraphView &view) override {
		pipelines_built++;
		actual_digest = view.ComputeDigest();
		if (stop_always) {
			return PipelineBuildCheckpointAction::STOP;
		}
		if (!expected_digest.empty() && actual_digest != expected_digest) {
			digest_mismatched.store(true, std::memory_order_release);
			return PipelineBuildCheckpointAction::STOP;
		}
		return PipelineBuildCheckpointAction::CONTINUE;
	}

	void OnScheduleCommitted(ClientContext &) override {
		schedule_committed++;
	}

	void OnTaskStart(ClientContext &) override {
		tasks_started++;
	}

	string expected_digest;
	bool stop_always = false;
	string actual_digest;
	atomic<uint64_t> pipelines_built {0};
	atomic<uint64_t> schedule_committed {0};
	atomic<uint64_t> tasks_started {0};
	atomic<bool> digest_mismatched {false};
};

// Restores `pipeline_dependency_mode` on `ctx` to its prior local setting state on scope exit.
ScopeExitGuard SavePipelineDependencyMode(ClientContext &ctx) {
	const bool was_set = ctx.config.user_settings.IsSet(PipelineDependencyModeSetting::SettingIndex);
	const auto prev_mode = Settings::Get<PipelineDependencyModeSetting>(ctx);
	return ScopeExitGuard([&ctx, was_set, prev_mode]() {
		if (was_set) {
			ctx.config.user_settings.SetUserSetting(PipelineDependencyModeSetting::SettingIndex,
			                                        Value(EnumUtil::ToString(prev_mode)));
		} else {
			ctx.config.user_settings.ClearSetting(PipelineDependencyModeSetting::SettingIndex);
		}
	});
}

} // namespace

//===--------------------------------------------------------------------===//
// QueryRegistry
//===--------------------------------------------------------------------===//

void QueryRegistry::RegisterQuery(QueryRuntimeRecord record) {
	if (record.query_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_QUERY_ID", "query_id must not be empty");
	}
	if (!IsValidQueryRole(record.role)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_QUERY_ROLE",
		                    "role must be 'COORDINATOR' or 'WORKER'; got '" + record.role + "'");
	}
	if (!IsValidQueryState(record.state)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_QUERY_STATE",
		                    "Invalid query state '" + record.state + "'");
	}

	std::lock_guard<std::mutex> lock(mutex);
	if (records.find(record.query_id) != records.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_QUERY_ID",
		                    "Query '" + record.query_id + "' is already registered");
	}
	const string key = record.query_id;
	records.emplace(key, std::move(record));
}

void QueryRegistry::UpdateQuery(const string &query_id, const std::function<void(QueryRuntimeRecord &)> &updater) {
	if (!updater) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_UPDATER", "updater callback must not be null");
	}
	std::lock_guard<std::mutex> lock(mutex);
	auto it = records.find(query_id);
	if (it == records.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNKNOWN_QUERY",
		                    "Unknown query_id '" + query_id + "'");
	}
	updater(it->second);
}

void QueryRegistry::FinishQuery(const string &query_id, const string &terminal_state, const string &primary_error) {
	if (!IsTerminalQueryState(terminal_state)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_TERMINAL_STATE",
		                    "Terminal state must be 'FINISHED' or 'FAILED'; got '" + terminal_state + "'");
	}
	std::lock_guard<std::mutex> lock(mutex);
	auto it = records.find(query_id);
	if (it == records.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNKNOWN_QUERY",
		                    "Unknown query_id '" + query_id + "'");
	}
	it->second.state = terminal_state;
	it->second.tasks_live = 0;
	if (it->second.primary_error.empty() && !primary_error.empty()) {
		it->second.primary_error = primary_error;
	}
	// Release captured resources held by the cancel callback once terminal.
	it->second.cancel_callback = nullptr;
}

bool QueryRegistry::CancelQuery(const string &query_id) {
	std::function<void()> callback;
	{
		std::lock_guard<std::mutex> lock(mutex);
		auto it = records.find(query_id);
		if (it == records.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNKNOWN_QUERY",
			                    "Cannot cancel unknown query_id '" + query_id + "'");
		}
		if (IsTerminalQueryState(it->second.state)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "QUERY_ALREADY_FINISHED",
			                    "Cannot cancel already finished query_id '" + query_id + "'");
		}
		if (it->second.state == "CANCELLING") {
			return false;
		}
		it->second.state = "CANCELLING";
		if (it->second.primary_error.empty()) {
			it->second.primary_error = FormatDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "ADMIN_REQUESTED",
			                                                "Query cancelled via QueryRegistry");
		}
		callback = std::move(it->second.cancel_callback);
		it->second.cancel_callback = nullptr;
	}
	if (callback) {
		callback();
	}
	return true;
}

vector<QueryRuntimeRecord> QueryRegistry::SnapshotActiveQueries() const {
	vector<QueryRuntimeRecord> snapshot;
	{
		std::lock_guard<std::mutex> lock(mutex);
		for (const auto &entry : records) {
			if (!IsTerminalQueryState(entry.second.state)) {
				QueryRuntimeRecord copy = entry.second;
				copy.cancel_callback = nullptr;
				snapshot.push_back(std::move(copy));
			}
		}
	}
	std::sort(snapshot.begin(), snapshot.end(), [](const QueryRuntimeRecord &a, const QueryRuntimeRecord &b) {
		if (a.started_at_ms != b.started_at_ms) {
			return a.started_at_ms < b.started_at_ms;
		}
		return a.query_id < b.query_id;
	});
	return snapshot;
}

uint64_t QueryRegistry::ComputeEffectiveDeadlineMs(uint64_t now_ms, uint64_t max_execution_time_ms,
                                                   uint64_t duckskein_max_query_duration_ms) {
	if (duckskein_max_query_duration_ms == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_DEADLINE",
		                    "duckskein_max_query_duration_ms must be strictly positive");
	}
	// max_execution_time_ms == 0 means unlimited in DuckDB; distributed queries always have a finite deadline.
	const uint64_t effective_duration =
	    (max_execution_time_ms > 0 && max_execution_time_ms < duckskein_max_query_duration_ms)
	        ? max_execution_time_ms
	        : duckskein_max_query_duration_ms;
	const uint64_t max_u64 = NumericLimits<uint64_t>::Maximum();
	if (effective_duration > max_u64 - now_ms) {
		return max_u64;
	}
	return now_ms + effective_duration;
}

//===--------------------------------------------------------------------===//
// WorkerQueryDriverPool
//===--------------------------------------------------------------------===//

struct WorkerQueryDriverPool::ExecutionEntry {
	explicit ExecutionEntry(string request_digest_p) : request_digest(std::move(request_digest_p)) {
	}

	const string request_digest;
	std::mutex entry_mutex;
	std::condition_variable entry_cv;
	bool completed = false;
	bool has_error = false;
	bool is_duckskein_error = false;
	DuckSkeinErrorClass error_class = DuckSkeinErrorClass::INVALID_ARGUMENT;
	string error_sub_code;
	string error_detail;
	WorkerPlanExecutionResult result;
};

WorkerQueryDriverPool::WorkerQueryDriverPool(uint64_t max_active_queries_p, uint64_t admission_wait_ms_p)
    : max_active_queries(max_active_queries_p), admission_wait_ms(admission_wait_ms_p) {
	if (max_active_queries == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_MAX_ACTIVE_QUERIES",
		                    "max_active_queries must be strictly positive");
	}
}

string WorkerQueryDriverPool::MakeExecutionKey(const string &query_id, const string &worker_session_id) {
	return query_id + "\x1f" + worker_session_id;
}

string WorkerQueryDriverPool::ComputePipelineGraphDigest(ClientContext &validation_ctx,
                                                         const vector<data_t> &physical_plan_bytes,
                                                         const PhysicalPlanStartMetadata &metadata,
                                                         bool force_saturation) {
	if (physical_plan_bytes.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "EMPTY_PLAN_PAYLOAD",
		                    "Serialized physical plan payload must not be empty");
	}

	auto restore_mode_guard = SavePipelineDependencyMode(validation_ctx);
	const string state_key =
	    "duckskein_validation_checkpoint_" +
	    ComputeSha256Hex("DUCKSKEIN_VALIDATION_KEY", physical_plan_bytes.data(), physical_plan_bytes.size());
	auto checkpoint_state = make_shared_ptr<WorkerCheckpointState>("", true);
	validation_ctx.registered_state->Insert(state_key, checkpoint_state);
	ScopeExitGuard remove_state_guard([&]() { validation_ctx.registered_state->Remove(state_key); });

	PhysicalPlanStartRequest request;
	request.metadata = metadata;
	if (request.metadata.query_label.empty()) {
		request.metadata.query_label = "duckskein_validation_copy";
	}
	request.configure_context = [force_saturation](ClientContext &ctx) {
		const string mode_str = force_saturation ? "FORCE_SATURATION" : "RESPECT_PARALLELISM";
		ctx.config.user_settings.SetUserSetting(PipelineDependencyModeSetting::SettingIndex, Value(mode_str));
	};
	request.plan_factory = [&physical_plan_bytes](ClientContext &ctx) {
		PlanBytesReadStream read_stream(physical_plan_bytes.data(), physical_plan_bytes.size());
		bound_parameter_map_t parameters;
		return PhysicalPlanCodec::Deserialize(ctx, read_stream, parameters);
	};

	auto result = validation_ctx.ExecutePhysicalPlan(std::move(request));
	if (checkpoint_state->pipelines_built.load() == 0) {
		if (result->HasError() && result->GetErrorType() == ExceptionType::SERIALIZATION) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "PLAN_DESERIALIZE_FAILED",
			                    result->GetError());
		}
		D_ASSERT(result->HasError());
		result->ThrowError();
	}
	D_ASSERT(checkpoint_state->schedule_committed.load() == 0);
	D_ASSERT(checkpoint_state->tasks_started.load() == 0);
	return checkpoint_state->actual_digest;
}

WorkerPlanExecutionResult WorkerQueryDriverPool::ExecuteWorkerPlan(ClientContext &worker_ctx, const string &query_id,
                                                                   const string &worker_session_id,
                                                                   const vector<data_t> &physical_plan_bytes,
                                                                   const PhysicalPlanStartMetadata &metadata,
                                                                   const string &expected_pipeline_graph_digest,
                                                                   bool force_saturation) {
	if (query_id.empty() || worker_session_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_START_IDENTITY",
		                    "query_id and worker_session_id must be non-empty");
	}
	if (physical_plan_bytes.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "EMPTY_PLAN_PAYLOAD",
		                    "Serialized physical plan payload must not be empty");
	}

	const string plan_hash =
	    ComputeSha256Hex("DUCKSKEIN_PLAN_BYTES", physical_plan_bytes.data(), physical_plan_bytes.size());
	const string request_digest =
	    ComputeSha256Hex("DUCKSKEIN_WORKER_START",
	                     plan_hash + ":" + expected_pipeline_graph_digest + ":" + (force_saturation ? "1" : "0"));
	const string exec_key = MakeExecutionKey(query_id, worker_session_id);

	shared_ptr<ExecutionEntry> existing_entry;
	shared_ptr<ExecutionEntry> owned_entry;
	{
		std::unique_lock<std::mutex> lock(pool_mutex);
		auto it = executions.find(exec_key);
		if (it != executions.end()) {
			existing_entry = it->second;
			if (existing_entry->request_digest != request_digest) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "START_IDEMPOTENCY_CONFLICT",
				                    "Conflicting payload for duplicate Start (query_id='" + query_id +
				                        "', worker_session_id='" + worker_session_id + "')");
			}
		} else {
			owned_entry = make_shared_ptr<ExecutionEntry>(request_digest);
			executions.emplace(exec_key, owned_entry);

			if (active_queries >= max_active_queries) {
				queued_waiters++;
				if (admission_wait_ms > 0) {
					const auto deadline =
					    std::chrono::steady_clock::now() + std::chrono::milliseconds(admission_wait_ms);
					admission_cv.wait_until(lock, deadline, [&]() { return active_queries < max_active_queries; });
				}
				queued_waiters--;
				if (active_queries >= max_active_queries) {
					lock.unlock();
					{
						std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
						owned_entry->has_error = true;
						owned_entry->is_duckskein_error = true;
						owned_entry->error_class = DuckSkeinErrorClass::WORKER_QUERY_LIMIT;
						owned_entry->error_sub_code = "DRIVER_POOL_EXHAUSTED";
						owned_entry->error_detail = StringUtil::Format(
						    "Worker driver pool reached max_active_queries (%llu)", max_active_queries);
						owned_entry->completed = true;
					}
					owned_entry->entry_cv.notify_all();
					ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_QUERY_LIMIT, "DRIVER_POOL_EXHAUSTED",
					                    owned_entry->error_detail);
				}
			}
			active_queries++;
			QueryScopeSet scope;
			scope.query_id = query_id;
			scope.worker_session_id = worker_session_id;
			scope.published = true;
			scope.closed = false;
			active_scopes[exec_key] = std::move(scope);
		}
	}

	// Duplicate Start path (DSK-START-010): attach to the original execution without creating a second Executor.
	if (existing_entry) {
		std::unique_lock<std::mutex> entry_lock(existing_entry->entry_mutex);
		existing_entry->entry_cv.wait(entry_lock, [&]() { return existing_entry->completed; });
		if (existing_entry->has_error) {
			if (existing_entry->is_duckskein_error) {
				ThrowDuckSkeinError(existing_entry->error_class, existing_entry->error_sub_code,
				                    existing_entry->error_detail);
			}
			throw InvalidInputException("%s", existing_entry->error_detail);
		}
		WorkerPlanExecutionResult replay_result = existing_entry->result;
		replay_result.deduplicated_replay = true;
		return replay_result;
	}

	ScopeExitGuard cleanup_guard([&]() {
		{
			std::lock_guard<std::mutex> lock(pool_mutex);
			auto scope_it = active_scopes.find(exec_key);
			if (scope_it != active_scopes.end()) {
				scope_it->second.published = false;
				scope_it->second.closed = true;
				active_scopes.erase(scope_it);
			}
			D_ASSERT(active_queries > 0);
			active_queries--;
		}
		admission_cv.notify_one();
	});

	auto record_duckskein_failure = [&](DuckSkeinErrorClass err_class, const string &sub_code, const string &detail) {
		{
			std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
			owned_entry->has_error = true;
			owned_entry->is_duckskein_error = true;
			owned_entry->error_class = err_class;
			owned_entry->error_sub_code = sub_code;
			owned_entry->error_detail = detail;
			owned_entry->completed = true;
		}
		owned_entry->entry_cv.notify_all();
		ThrowDuckSkeinError(err_class, sub_code, detail);
	};

	auto restore_mode_guard = SavePipelineDependencyMode(worker_ctx);
	const string state_key = "duckskein_worker_checkpoint_" + exec_key;
	auto checkpoint_state = make_shared_ptr<WorkerCheckpointState>(expected_pipeline_graph_digest, false);
	worker_ctx.registered_state->Insert(state_key, checkpoint_state);
	ScopeExitGuard remove_state_guard([&]() { worker_ctx.registered_state->Remove(state_key); });

	PhysicalPlanStartRequest request;
	request.metadata = metadata;
	if (request.metadata.query_label.empty()) {
		request.metadata.query_label = "duckskein_worker:" + query_id;
	}
	request.configure_context = [force_saturation](ClientContext &ctx) {
		// Core Seam #1: deterministic pipeline dependency mode independent of thread count.
		const string mode_str = force_saturation ? "FORCE_SATURATION" : "RESPECT_PARALLELISM";
		ctx.config.user_settings.SetUserSetting(PipelineDependencyModeSetting::SettingIndex, Value(mode_str));
	};
	request.plan_factory = [&physical_plan_bytes](ClientContext &ctx) {
		// Core Seam #4: restore native physical plan with zero Binder/Optimizer/PhysicalPlanGenerator invocations.
		PlanBytesReadStream read_stream(physical_plan_bytes.data(), physical_plan_bytes.size());
		bound_parameter_map_t parameters;
		return PhysicalPlanCodec::Deserialize(ctx, read_stream, parameters);
	};

	total_executors_created.fetch_add(1, std::memory_order_acq_rel);
	// Core Seam #5: execute restored physical plan directly inside the normal DuckDB ClientContext lifecycle.
	auto query_result = worker_ctx.ExecutePhysicalPlan(std::move(request));

	if (checkpoint_state->digest_mismatched.load(std::memory_order_acquire)) {
		D_ASSERT(checkpoint_state->schedule_committed.load() == 0);
		D_ASSERT(checkpoint_state->tasks_started.load() == 0);
		record_duckskein_failure(
		    DuckSkeinErrorClass::PIPELINE_GRAPH_DIGEST_MISMATCH, "CHECKPOINT_DIGEST_MISMATCH",
		    StringUtil::Format("Expected pipeline graph digest '%s' but built '%s' (tasks_started=%llu)",
		                       expected_pipeline_graph_digest, checkpoint_state->actual_digest,
		                       checkpoint_state->tasks_started.load()));
	}

	if (query_result->HasError()) {
		if (query_result->GetErrorType() == ExceptionType::INTERRUPT) {
			record_duckskein_failure(DuckSkeinErrorClass::QUERY_CANCELLED, "WORKER_EXECUTION_INTERRUPTED",
			                         query_result->GetError());
		}
		if (query_result->GetErrorType() == ExceptionType::SERIALIZATION) {
			record_duckskein_failure(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "PLAN_DESERIALIZE_FAILED",
			                         query_result->GetError());
		}
		{
			std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
			owned_entry->has_error = true;
			owned_entry->is_duckskein_error = false;
			owned_entry->error_detail = query_result->GetError();
			owned_entry->completed = true;
		}
		owned_entry->entry_cv.notify_all();
		query_result->ThrowError();
	}

	WorkerPlanExecutionResult result;
	result.deduplicated_replay = false;
	result.succeeded = true;
	result.query_id = query_id;
	result.worker_session_id = worker_session_id;
	result.request_digest = request_digest;
	result.actual_pipeline_graph_digest = checkpoint_state->actual_digest;
	result.pipelines_built_count = checkpoint_state->pipelines_built.load();
	result.schedule_committed_count = checkpoint_state->schedule_committed.load();
	result.tasks_started_count = checkpoint_state->tasks_started.load();
	result.executor_created_count = 1;
	result.column_names = IdentifiersToStrings(query_result->GetNames());
	result.column_types = query_result->GetTypes();

	while (true) {
		auto chunk = query_result->FetchRaw();
		if (!chunk || chunk->size() == 0) {
			break;
		}
		for (idx_t r = 0; r < chunk->size(); r++) {
			vector<Value> row;
			row.reserve(chunk->ColumnCount());
			for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
				row.push_back(chunk->GetValue(c, r));
			}
			result.rows.push_back(std::move(row));
			result.row_count++;
		}
	}

	{
		std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
		owned_entry->result = result;
		owned_entry->completed = true;
	}
	owned_entry->entry_cv.notify_all();
	return result;
}

uint64_t WorkerQueryDriverPool::MaxActiveQueries() const {
	return max_active_queries;
}

uint64_t WorkerQueryDriverPool::ActiveQueries() const {
	std::lock_guard<std::mutex> lock(pool_mutex);
	return active_queries;
}

uint64_t WorkerQueryDriverPool::QueuedWaiters() const {
	std::lock_guard<std::mutex> lock(pool_mutex);
	return queued_waiters;
}

uint64_t WorkerQueryDriverPool::TotalExecutorsCreated() const {
	return total_executors_created.load(std::memory_order_acquire);
}

bool WorkerQueryDriverPool::HasPublishedScope(const string &query_id, const string &worker_session_id) const {
	std::lock_guard<std::mutex> lock(pool_mutex);
	auto it = active_scopes.find(MakeExecutionKey(query_id, worker_session_id));
	return it != active_scopes.end() && it->second.published && !it->second.closed;
}

//===--------------------------------------------------------------------===//
// QueryCompletionLatch & SpeculativeRaceCoordinator
//===--------------------------------------------------------------------===//

void QueryCompletionLatch::SetCancelCallback(RaceBranch branch, std::function<void()> callback) {
	std::function<void()> immediate_callback;
	{
		std::lock_guard<std::mutex> lock(callback_mutex);
		const auto current = state.load(std::memory_order_acquire);
		if (branch == RaceBranch::LOCAL) {
			if ((current == CompletionState::DISTRIBUTED_WON || current == CompletionState::CANCELLED) &&
			    !local_cancel_invoked) {
				local_cancel_invoked = true;
				immediate_callback = std::move(callback);
			} else {
				cancel_local = std::move(callback);
			}
		} else {
			if ((current == CompletionState::LOCAL_WON || current == CompletionState::CANCELLED) &&
			    !distributed_cancel_invoked) {
				distributed_cancel_invoked = true;
				immediate_callback = std::move(callback);
			} else {
				cancel_distributed = std::move(callback);
			}
		}
	}
	if (immediate_callback) {
		immediate_callback();
	}
}

void QueryCompletionLatch::SetStateChangeCallback(std::function<void()> callback) {
	std::function<void()> immediate_callback;
	{
		std::lock_guard<std::mutex> lock(callback_mutex);
		if (state.load(std::memory_order_acquire) != CompletionState::PENDING) {
			immediate_callback = std::move(callback);
		} else {
			on_state_change = std::move(callback);
		}
	}
	if (immediate_callback) {
		immediate_callback();
	}
}

bool QueryCompletionLatch::TryClaimWinner(RaceBranch branch) {
	CompletionState expected = CompletionState::PENDING;
	const CompletionState target =
	    (branch == RaceBranch::LOCAL) ? CompletionState::LOCAL_WON : CompletionState::DISTRIBUTED_WON;
	if (!state.compare_exchange_strong(expected, target, std::memory_order_acq_rel, std::memory_order_acquire)) {
		return false;
	}

	std::function<void()> loser_cancel;
	std::function<void()> state_change;
	{
		std::lock_guard<std::mutex> lock(callback_mutex);
		if (branch == RaceBranch::LOCAL && !distributed_cancel_invoked && cancel_distributed) {
			distributed_cancel_invoked = true;
			loser_cancel = std::move(cancel_distributed);
			cancel_distributed = nullptr;
		} else if (branch == RaceBranch::DISTRIBUTED && !local_cancel_invoked && cancel_local) {
			local_cancel_invoked = true;
			loser_cancel = std::move(cancel_local);
			cancel_local = nullptr;
		}
		state_change = std::move(on_state_change);
		on_state_change = nullptr;
	}
	if (loser_cancel) {
		loser_cancel();
	}
	if (state_change) {
		state_change();
	}
	return true;
}

bool QueryCompletionLatch::TryCancel() {
	CompletionState expected = CompletionState::PENDING;
	if (!state.compare_exchange_strong(expected, CompletionState::CANCELLED, std::memory_order_acq_rel,
	                                   std::memory_order_acquire)) {
		return false;
	}

	std::function<void()> local_cb;
	std::function<void()> dist_cb;
	std::function<void()> state_change;
	{
		std::lock_guard<std::mutex> lock(callback_mutex);
		if (!local_cancel_invoked && cancel_local) {
			local_cancel_invoked = true;
			local_cb = std::move(cancel_local);
			cancel_local = nullptr;
		}
		if (!distributed_cancel_invoked && cancel_distributed) {
			distributed_cancel_invoked = true;
			dist_cb = std::move(cancel_distributed);
			cancel_distributed = nullptr;
		}
		state_change = std::move(on_state_change);
		on_state_change = nullptr;
	}
	if (local_cb) {
		local_cb();
	}
	if (dist_cb) {
		dist_cb();
	}
	if (state_change) {
		state_change();
	}
	return true;
}

RaceResult SpeculativeRaceCoordinator::RunRace(uint64_t race_delay_ms, race_branch_fn_t local_fn,
                                               race_branch_fn_t distributed_fn, race_cancel_fn_t cancel_local_fn,
                                               race_cancel_fn_t cancel_distributed_fn,
                                               shared_ptr<QueryCompletionLatch> external_latch,
                                               std::function<void(std::function<void()>)> on_race_armed) {
	if (!local_fn) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_LOCAL_BRANCH",
		                    "Speculative race requires a non-null local_fn");
	}

	auto latch = external_latch ? std::move(external_latch) : make_shared_ptr<QueryCompletionLatch>();
	struct RaceSharedState {
		std::mutex wait_mutex;
		std::condition_variable wait_cv;
		bool local_finished = false;
		bool manual_trigger_fired = false;

		std::mutex result_mutex;
		string winner_payload;
		string local_error;
		string distributed_error;

		atomic<bool> local_cancelled {false};
		atomic<bool> distributed_cancelled {false};
	};
	auto shared = make_shared_ptr<RaceSharedState>();

	latch->SetCancelCallback(RaceBranch::LOCAL, [shared, cb = std::move(cancel_local_fn)]() {
		shared->local_cancelled.store(true, std::memory_order_release);
		if (cb) {
			cb();
		}
	});

	RaceResult result;
	if (!latch->IsPending()) {
		result.winner = latch->State();
		result.local_cancelled = shared->local_cancelled.load(std::memory_order_acquire);
		result.distributed_cancelled = shared->distributed_cancelled.load(std::memory_order_acquire);
		return result;
	}

	// race_delay_ms == 0 disables speculative racing: execute local only with zero cluster dispatch.
	if (race_delay_ms == 0 || !distributed_fn) {
		auto outcome = local_fn();
		if (outcome.succeeded) {
			if (latch->TryClaimWinner(RaceBranch::LOCAL)) {
				result.winner_payload = std::move(outcome.result_value);
			}
		} else {
			result.error_message = std::move(outcome.error_message);
		}
		result.winner = latch->State();
		result.distributed_launched = false;
		result.local_cancelled = shared->local_cancelled.load(std::memory_order_acquire);
		result.distributed_cancelled = shared->distributed_cancelled.load(std::memory_order_acquire);
		return result;
	}

	latch->SetStateChangeCallback([shared]() {
		{
			std::lock_guard<std::mutex> lock(shared->wait_mutex);
		}
		shared->wait_cv.notify_all();
	});

	if (on_race_armed) {
		on_race_armed([shared]() {
			{
				std::lock_guard<std::mutex> wlock(shared->wait_mutex);
				shared->manual_trigger_fired = true;
			}
			shared->wait_cv.notify_all();
		});
	}

	std::thread local_thread([shared, latch, fn = std::move(local_fn)]() {
		auto outcome = fn();
		if (outcome.succeeded) {
			if (latch->TryClaimWinner(RaceBranch::LOCAL)) {
				std::lock_guard<std::mutex> rlock(shared->result_mutex);
				shared->winner_payload = std::move(outcome.result_value);
			}
		} else {
			std::lock_guard<std::mutex> rlock(shared->result_mutex);
			shared->local_error = std::move(outcome.error_message);
		}
		{
			std::lock_guard<std::mutex> wlock(shared->wait_mutex);
			shared->local_finished = true;
		}
		shared->wait_cv.notify_all();
	});

	bool should_launch_distributed = false;
	{
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(race_delay_ms);
		std::unique_lock<std::mutex> wlock(shared->wait_mutex);
		shared->wait_cv.wait_until(wlock, deadline, [&]() {
			return shared->local_finished || shared->manual_trigger_fired || !latch->IsPending();
		});
		should_launch_distributed = !shared->local_finished && latch->IsPending();
	}

	std::thread distributed_thread;
	if (should_launch_distributed) {
		// Register distributed cancel callback only once the distributed branch is actually launched.
		latch->SetCancelCallback(RaceBranch::DISTRIBUTED, [shared, cb = std::move(cancel_distributed_fn)]() {
			shared->distributed_cancelled.store(true, std::memory_order_release);
			if (cb) {
				cb();
			}
		});
		result.distributed_launched = true;
		distributed_thread = std::thread([shared, latch, fn = std::move(distributed_fn)]() {
			auto outcome = fn();
			if (outcome.succeeded) {
				if (latch->TryClaimWinner(RaceBranch::DISTRIBUTED)) {
					std::lock_guard<std::mutex> rlock(shared->result_mutex);
					shared->winner_payload = std::move(outcome.result_value);
				}
			} else {
				std::lock_guard<std::mutex> rlock(shared->result_mutex);
				shared->distributed_error = std::move(outcome.error_message);
			}
		});
	}

	local_thread.join();
	if (distributed_thread.joinable()) {
		distributed_thread.join();
	}

	result.winner = latch->State();
	result.local_cancelled = shared->local_cancelled.load(std::memory_order_acquire);
	result.distributed_cancelled = shared->distributed_cancelled.load(std::memory_order_acquire);
	{
		std::lock_guard<std::mutex> rlock(shared->result_mutex);
		result.winner_payload = shared->winner_payload;
		if (result.winner == CompletionState::PENDING) {
			result.error_message = !shared->local_error.empty() ? shared->local_error : shared->distributed_error;
		}
	}
	return result;
}

//===--------------------------------------------------------------------===//
// StatementRetryController
//===--------------------------------------------------------------------===//

StatementRetryOutcome StatementRetryController::ExecuteWithRetry(bool is_read_only, uint64_t max_retries,
                                                                 const string &pinned_read_view_token,
                                                                 const vector<string> &available_workers,
                                                                 const statement_attempt_fn_t &attempt_fn) {
	if (!attempt_fn) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_ATTEMPT_CALLBACK",
		                    "attempt_fn must not be null");
	}
	if (available_workers.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "EMPTY_WORKER_LIST",
		                    "No available workers to execute statement");
	}

	vector<string> candidate_workers = available_workers;
	StatementRetryOutcome outcome;

	for (uint64_t attempt = 0;; attempt++) {
		outcome.attempts_made++;
		const auto res = attempt_fn(static_cast<uint32_t>(attempt), pinned_read_view_token, candidate_workers);
		if (res.succeeded) {
			outcome.succeeded = true;
			return outcome;
		}
		outcome.final_error = res.error_message;

		// Design Doc 09 section 11: retry only for pure read-only queries before the first client row on
		// Worker or transport failure within `max_retries`.
		const bool can_retry = is_read_only && !res.first_row_delivered &&
		                       res.is_retryable_worker_or_transport_failure && attempt < max_retries;
		if (!can_retry) {
			return outcome;
		}

		if (!res.failed_worker.empty()) {
			candidate_workers.erase(std::remove(candidate_workers.begin(), candidate_workers.end(), res.failed_worker),
			                        candidate_workers.end());
			outcome.excluded_workers.push_back(res.failed_worker);
		}
		if (candidate_workers.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "RETRY_WORKERS_EXHAUSTED",
			                    "No remaining healthy workers after excluding failed worker(s); last error: " +
			                        res.error_message);
		}
		outcome.retries_performed++;
	}
}

//===--------------------------------------------------------------------===//
// Owner-Loss Watchdog Policy
//===--------------------------------------------------------------------===//

bool CheckOwnerLoss(uint64_t last_heartbeat_ms, uint64_t now_ms, uint64_t owner_loss_timeout_ms) {
	if (owner_loss_timeout_ms == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_OWNER_LOSS_TIMEOUT",
		                    "owner_loss_timeout_ms must be strictly positive");
	}
	if (now_ms <= last_heartbeat_ms) {
		return false;
	}
	return (now_ms - last_heartbeat_ms) > owner_loss_timeout_ms;
}

bool TriggerOwnerLossIfExpired(QueryRegistry &registry, const string &query_id, uint64_t last_heartbeat_ms,
                               uint64_t now_ms, uint64_t owner_loss_timeout_ms) {
	if (!CheckOwnerLoss(last_heartbeat_ms, now_ms, owner_loss_timeout_ms)) {
		return false;
	}
	const string detail = StringUtil::Format("Coordinator heartbeat elapsed %llu ms > owner_loss_timeout_ms %llu ms",
	                                         now_ms - last_heartbeat_ms, owner_loss_timeout_ms);
	const string owner_err =
	    FormatDuckSkeinError(DuckSkeinErrorClass::OWNER_UNREACHABLE, "COORDINATOR_HEARTBEAT_TIMEOUT", detail);
	registry.UpdateQuery(query_id, [&](QueryRuntimeRecord &rec) {
		if (rec.primary_error.empty()) {
			rec.primary_error = owner_err;
		}
	});
	registry.CancelQuery(query_id);
	return true;
}

} // namespace duckskein
} // namespace duckdb
