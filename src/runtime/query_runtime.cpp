#include "duckskein/runtime/query_runtime.hpp"

#include "duckskein/error.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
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

	idx_t Remaining() const {
		return size - position;
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t position;
};

// Clamps caller-supplied uint64_t millisecond timeouts so adding to steady_clock::now() cannot overflow int64_t.
std::chrono::milliseconds SafeChronoMilliseconds(uint64_t ms) {
	constexpr uint64_t MAX_SAFE_TIMEOUT_MS = 1000000000000ULL;
	return std::chrono::milliseconds(static_cast<int64_t>(std::min<uint64_t>(ms, MAX_SAFE_TIMEOUT_MS)));
}

void AppendCanonicalU8(string &out, uint8_t value) {
	out.push_back(static_cast<char>(value));
}

void AppendCanonicalU64(string &out, uint64_t value) {
	for (idx_t i = 0; i < 8; i++) {
		out.push_back(static_cast<char>((value >> (i * 8U)) & 0xFFU));
	}
}

void AppendCanonicalBytes(string &out, const void *data, idx_t len) {
	AppendCanonicalU64(out, static_cast<uint64_t>(len));
	if (len > 0 && data != nullptr) {
		out.append(reinterpret_cast<const char *>(data), len);
	}
}

void AppendCanonicalString(string &out, const string &value) {
	AppendCanonicalBytes(out, value.data(), value.size());
}

uint8_t EncodeModificationFlags(const DatabaseModificationType &mods) {
	uint8_t mask = 0;
	if (mods.InsertData()) {
		mask |= static_cast<uint8_t>(1U << 0U);
	}
	if (mods.DeleteData()) {
		mask |= static_cast<uint8_t>(1U << 1U);
	}
	if (mods.UpdateData()) {
		mask |= static_cast<uint8_t>(1U << 2U);
	}
	if (mods.AlterTable()) {
		mask |= static_cast<uint8_t>(1U << 3U);
	}
	if (mods.CreateCatalogEntry()) {
		mask |= static_cast<uint8_t>(1U << 4U);
	}
	if (mods.DropCatalogEntry()) {
		mask |= static_cast<uint8_t>(1U << 5U);
	}
	if (mods.Sequence()) {
		mask |= static_cast<uint8_t>(1U << 6U);
	}
	if (mods.CreateIndex()) {
		mask |= static_cast<uint8_t>(1U << 7U);
	}
	return mask;
}

string ComputeWorkerStartRequestDigest(const string &plan_hash, const PhysicalPlanStartMetadata &metadata,
                                       const string &expected_pipeline_graph_digest, bool force_saturation) {
	string buf;
	AppendCanonicalString(buf, plan_hash);
	AppendCanonicalString(buf, expected_pipeline_graph_digest);
	AppendCanonicalU8(buf, force_saturation ? 1U : 0U);
	AppendCanonicalU8(buf, static_cast<uint8_t>(metadata.collector_mode));
	AppendCanonicalU8(buf, static_cast<uint8_t>(metadata.statement_type));

	AppendCanonicalU64(buf, static_cast<uint64_t>(metadata.names.size()));
	for (const auto &name : metadata.names) {
		AppendCanonicalString(buf, name);
	}

	AppendCanonicalU64(buf, static_cast<uint64_t>(metadata.types.size()));
	for (const auto &type : metadata.types) {
		MemoryStream type_stream;
		BinarySerializer serializer(type_stream);
		serializer.Begin();
		type.Serialize(serializer);
		serializer.End();
		AppendCanonicalBytes(buf, type_stream.GetData(), type_stream.GetPosition());
	}

	const auto &props = metadata.properties;
	AppendCanonicalU8(buf, props.requires_valid_transaction ? 1U : 0U);
	AppendCanonicalU8(buf, props.bound_all_parameters ? 1U : 0U);
	AppendCanonicalU8(buf, static_cast<uint8_t>(props.return_type));
	AppendCanonicalU64(buf, static_cast<uint64_t>(props.parameter_count));
	AppendCanonicalU8(buf, props.always_require_rebind ? 1U : 0U);

	vector<pair<string, StatementProperties::CatalogIdentity>> sorted_reads;
	sorted_reads.reserve(props.read_databases.size());
	for (const auto &entry : props.read_databases) {
		sorted_reads.emplace_back(StringUtil::Lower(entry.first.GetIdentifierName()), entry.second);
	}
	std::sort(sorted_reads.begin(), sorted_reads.end(), [](const auto &a, const auto &b) { return a.first < b.first; });
	AppendCanonicalU64(buf, static_cast<uint64_t>(sorted_reads.size()));
	for (const auto &entry : sorted_reads) {
		AppendCanonicalString(buf, entry.first);
		AppendCanonicalU64(buf, static_cast<uint64_t>(entry.second.catalog_oid));
		AppendCanonicalU8(buf, entry.second.catalog_version.IsValid() ? 1U : 0U);
		AppendCanonicalU64(buf, entry.second.catalog_version.IsValid()
		                            ? static_cast<uint64_t>(entry.second.catalog_version.GetIndex())
		                            : 0ULL);
	}

	vector<pair<string, StatementProperties::ModificationInfo>> sorted_mods;
	sorted_mods.reserve(props.modified_databases.size());
	for (const auto &entry : props.modified_databases) {
		sorted_mods.emplace_back(StringUtil::Lower(entry.first.GetIdentifierName()), entry.second);
	}
	std::sort(sorted_mods.begin(), sorted_mods.end(), [](const auto &a, const auto &b) { return a.first < b.first; });
	AppendCanonicalU64(buf, static_cast<uint64_t>(sorted_mods.size()));
	for (const auto &entry : sorted_mods) {
		AppendCanonicalString(buf, entry.first);
		AppendCanonicalU64(buf, static_cast<uint64_t>(entry.second.identity.catalog_oid));
		AppendCanonicalU8(buf, entry.second.identity.catalog_version.IsValid() ? 1U : 0U);
		AppendCanonicalU64(buf, entry.second.identity.catalog_version.IsValid()
		                            ? static_cast<uint64_t>(entry.second.identity.catalog_version.GetIndex())
		                            : 0ULL);
		AppendCanonicalU8(buf, EncodeModificationFlags(entry.second.modifications));
	}

	return ComputeSha256Hex("DUCKSKEIN_WORKER_START", buf.data(), buf.size());
}

void RunRaceBranch(const shared_ptr<QueryCompletionLatch> &latch, RaceBranch branch, const race_branch_fn_t &fn,
                   std::mutex &result_mutex, string &winner_payload, string &branch_error) {
	try {
		auto outcome = fn();
		if (outcome.succeeded) {
			if (latch->TryClaimWinner(branch)) {
				std::lock_guard<std::mutex> rlock(result_mutex);
				winner_payload = std::move(outcome.result_value);
			}
		} else {
			std::lock_guard<std::mutex> rlock(result_mutex);
			branch_error = std::move(outcome.error_message);
		}
	} catch (const std::exception &ex) {
		std::lock_guard<std::mutex> rlock(result_mutex);
		if (branch_error.empty()) {
			branch_error = ex.what();
		}
	} catch (...) {
		std::lock_guard<std::mutex> rlock(result_mutex);
		if (branch_error.empty()) {
			branch_error = "Unknown exception thrown by speculative race branch";
		}
	}
}

// Joins an active thread on scope exit, triggering cancellation on unwind so exceptions never invoke std::terminate.
struct RaceThreadJoinGuard {
	std::thread &thread;
	shared_ptr<QueryCompletionLatch> latch;
	bool cancel_on_unwind = true;

	~RaceThreadJoinGuard() {
		if (thread.joinable()) {
			if (cancel_on_unwind && latch) {
				try {
					latch->TryCancel();
				} catch (...) {
				}
			}
			thread.join();
		}
	}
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

QueryRegistry::QueryRegistry(idx_t max_terminal_records_p) : max_terminal_records(max_terminal_records_p) {
}

void QueryRegistry::EvictTerminalRecordsLocked() {
	while (terminal_order.size() > max_terminal_records) {
		const string oldest_id = std::move(terminal_order.front());
		terminal_order.pop_front();
		auto it = records.find(oldest_id);
		if (it != records.end() && IsTerminalQueryState(it->second.state)) {
			records.erase(it);
		}
	}
}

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
	const bool is_terminal = IsTerminalQueryState(record.state);
	records.emplace(key, std::move(record));
	if (!is_terminal) {
		active_ids.insert(key);
	} else {
		terminal_order.push_back(key);
		EvictTerminalRecordsLocked();
	}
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
	const string original_query_id = it->second.query_id;
	const bool was_terminal = IsTerminalQueryState(it->second.state);
	updater(it->second);
	if (it->second.query_id != original_query_id) {
		it->second.query_id = original_query_id;
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "IMMUTABLE_QUERY_ID",
		                    "Cannot modify query_id in QueryRegistry::UpdateQuery");
	}
	const bool is_terminal = IsTerminalQueryState(it->second.state);
	if (!was_terminal && is_terminal) {
		active_ids.erase(query_id);
		terminal_order.push_back(query_id);
		EvictTerminalRecordsLocked();
	} else if (was_terminal && !is_terminal) {
		active_ids.insert(query_id);
	}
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
	const bool was_terminal = IsTerminalQueryState(it->second.state);
	it->second.state = terminal_state;
	it->second.tasks_live = 0;
	if (it->second.primary_error.empty() && !primary_error.empty()) {
		it->second.primary_error = primary_error;
	}
	// Release captured resources held by the cancel callback once terminal.
	it->second.cancel_callback = nullptr;
	active_ids.erase(query_id);
	if (!was_terminal) {
		terminal_order.push_back(query_id);
		EvictTerminalRecordsLocked();
	}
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

bool QueryRegistry::TryMarkOwnerLossAndCancel(const string &query_id, const string &error_message) {
	std::function<void()> callback;
	{
		std::lock_guard<std::mutex> lock(mutex);
		auto it = records.find(query_id);
		if (it == records.end() || IsTerminalQueryState(it->second.state) || it->second.state == "CANCELLING") {
			return false;
		}
		it->second.state = "CANCELLING";
		if (it->second.primary_error.empty() && !error_message.empty()) {
			it->second.primary_error = error_message;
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
		snapshot.reserve(active_ids.size());
		for (const auto &qid : active_ids) {
			auto it = records.find(qid);
			if (it != records.end() && !IsTerminalQueryState(it->second.state)) {
				QueryRuntimeRecord copy = it->second;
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

idx_t QueryRegistry::TotalRecordCount() const {
	std::lock_guard<std::mutex> lock(mutex);
	return records.size();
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
	ErrorData error_data;
	WorkerPlanExecutionResult result;
};

WorkerQueryDriverPool::WorkerQueryDriverPool(uint64_t max_active_queries_p, uint64_t admission_wait_ms_p,
                                             idx_t max_cached_completed_p)
    : max_active_queries(max_active_queries_p), admission_wait_ms(admission_wait_ms_p),
      max_cached_completed(max_cached_completed_p) {
	if (max_active_queries == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_MAX_ACTIVE_QUERIES",
		                    "max_active_queries must be strictly positive");
	}
}

string WorkerQueryDriverPool::MakeExecutionKey(const string &query_id, const string &worker_session_id) {
	return std::to_string(query_id.size()) + ":" + query_id + ":" + worker_session_id;
}

void WorkerQueryDriverPool::RecordCompletedEntryLocked(const string &exec_key,
                                                       const shared_ptr<ExecutionEntry> &entry) {
	auto it = executions.find(exec_key);
	if (it == executions.end() || it->second != entry) {
		return;
	}
	if (max_cached_completed == 0) {
		executions.erase(it);
		return;
	}
	completed_order.emplace_back(exec_key, weak_ptr<ExecutionEntry>(entry));
	completed_cached_count++;
	while (completed_cached_count > max_cached_completed && !completed_order.empty()) {
		auto oldest = std::move(completed_order.front());
		completed_order.pop_front();
		auto locked = oldest.second.lock();
		if (!locked) {
			continue;
		}
		auto old_it = executions.find(oldest.first);
		if (old_it != executions.end() && old_it->second == locked) {
			executions.erase(old_it);
			D_ASSERT(completed_cached_count > 0);
			completed_cached_count--;
		}
	}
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
		auto plan = PhysicalPlanCodec::Deserialize(ctx, read_stream, parameters);
		if (read_stream.Remaining() != 0) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "TRAILING_PLAN_BYTES",
			    StringUtil::Format("Found %llu unexpected trailing bytes after serialized physical plan",
			                       read_stream.Remaining()));
		}
		return plan;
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
	    ComputeWorkerStartRequestDigest(plan_hash, metadata, expected_pipeline_graph_digest, force_saturation);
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
			bool admitted = false;
			bool limit_rejected = false;
			string limit_detail;
			ScopeExitGuard admit_rollback([&]() {
				if (admitted) {
					return;
				}
				auto erase_it = executions.find(exec_key);
				if (erase_it != executions.end() && erase_it->second == owned_entry) {
					executions.erase(erase_it);
				}
				lock.unlock();
				{
					std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
					owned_entry->has_error = true;
					if (limit_rejected) {
						owned_entry->is_duckskein_error = true;
						owned_entry->error_class = DuckSkeinErrorClass::WORKER_QUERY_LIMIT;
						owned_entry->error_sub_code = "DRIVER_POOL_EXHAUSTED";
						owned_entry->error_detail = limit_detail;
					} else {
						owned_entry->error_data =
						    ErrorData(ExceptionType::OUT_OF_MEMORY, "Failed to admit worker query");
					}
					owned_entry->completed = true;
				}
				owned_entry->entry_cv.notify_all();
			});

			if (active_queries >= max_active_queries) {
				queued_waiters++;
				if (admission_wait_ms > 0) {
					const auto deadline = std::chrono::steady_clock::now() + SafeChronoMilliseconds(admission_wait_ms);
					admission_cv.wait_until(lock, deadline, [&]() { return active_queries < max_active_queries; });
				}
				queued_waiters--;
				if (active_queries >= max_active_queries) {
					// Transient admission rejection: rollback erases from `executions` so retries succeed after drain.
					limit_rejected = true;
					limit_detail =
					    StringUtil::Format("Worker driver pool reached max_active_queries (%llu)", max_active_queries);
					ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_QUERY_LIMIT, "DRIVER_POOL_EXHAUSTED", limit_detail);
				}
			}

			QueryScopeSet scope;
			scope.query_id = query_id;
			scope.worker_session_id = worker_session_id;
			scope.published = true;
			scope.closed = false;
			active_scopes.emplace(exec_key, std::move(scope));
			// Increment `active_queries` only after scope publication succeeds, immediately before `cleanup_guard`.
			active_queries++;
			admitted = true;
		}
	}

	// Duplicate Start path (DSK-START-010): attach to the original execution without creating a second Executor.
	if (existing_entry) {
		duplicate_waiters.fetch_add(1, std::memory_order_acq_rel);
		ScopeExitGuard dec_dup_waiters([&]() { duplicate_waiters.fetch_sub(1, std::memory_order_acq_rel); });
		std::unique_lock<std::mutex> entry_lock(existing_entry->entry_mutex);
		existing_entry->entry_cv.wait(entry_lock, [&]() { return existing_entry->completed; });
		if (existing_entry->has_error) {
			if (existing_entry->is_duckskein_error) {
				ThrowDuckSkeinError(existing_entry->error_class, existing_entry->error_sub_code,
				                    existing_entry->error_detail);
			}
			existing_entry->error_data.Throw();
		}
		WorkerPlanExecutionResult replay_result = existing_entry->result;
		replay_result.deduplicated_replay = true;
		return replay_result;
	}

	ErrorData escaped_error;
	ScopeExitGuard cleanup_guard([&]() {
		// Always finalize `owned_entry` even on unexpected exception unwind so duplicate waiters never deadlock.
		bool finalized_on_unwind = false;
		{
			std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
			if (!owned_entry->completed) {
				owned_entry->has_error = true;
				owned_entry->error_data = escaped_error.HasError()
				                              ? std::move(escaped_error)
				                              : ErrorData(ExceptionType::INTERNAL,
				                                          "Worker plan execution aborted with an unhandled exception");
				owned_entry->completed = true;
				finalized_on_unwind = true;
			}
		}
		if (finalized_on_unwind) {
			owned_entry->entry_cv.notify_all();
		}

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
			RecordCompletedEntryLocked(exec_key, owned_entry);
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

	try {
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
			auto plan = PhysicalPlanCodec::Deserialize(ctx, read_stream, parameters);
			if (read_stream.Remaining() != 0) {
				ThrowDuckSkeinError(
				    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "TRAILING_PLAN_BYTES",
				    StringUtil::Format("Found %llu unexpected trailing bytes after serialized physical plan",
				                       read_stream.Remaining()));
			}
			return plan;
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
				record_duckskein_failure(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED,
				                         "PLAN_DESERIALIZE_FAILED", query_result->GetError());
			}
			{
				std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
				owned_entry->has_error = true;
				owned_entry->is_duckskein_error = false;
				owned_entry->error_data = query_result->GetErrorObject();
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

		if (max_cached_completed == 0) {
			// Unlink before checking `use_count()` so no new waiter can attach; skip copying `result` if unshared.
			{
				std::lock_guard<std::mutex> lock(pool_mutex);
				auto erase_it = executions.find(exec_key);
				if (erase_it != executions.end() && erase_it->second == owned_entry) {
					executions.erase(erase_it);
				}
			}
			{
				std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
				if (owned_entry.use_count() > 1) {
					owned_entry->result = result;
				}
				owned_entry->completed = true;
			}
		} else {
			std::lock_guard<std::mutex> entry_lock(owned_entry->entry_mutex);
			owned_entry->result = result;
			owned_entry->completed = true;
		}
		owned_entry->entry_cv.notify_all();
		return result;
	} catch (const std::exception &ex) {
		escaped_error = ErrorData(ex);
		throw;
	}
}

bool WorkerQueryDriverPool::EvictExecution(const string &query_id, const string &worker_session_id) {
	const string exec_key = MakeExecutionKey(query_id, worker_session_id);
	std::lock_guard<std::mutex> lock(pool_mutex);
	auto it = executions.find(exec_key);
	if (it == executions.end()) {
		return false;
	}
	{
		// Lock ordering invariant: `pool_mutex` -> `entry_mutex`.
		std::lock_guard<std::mutex> entry_lock(it->second->entry_mutex);
		if (!it->second->completed) {
			return false;
		}
	}
	executions.erase(it);
	if (completed_cached_count > 0) {
		completed_cached_count--;
	}
	while (!completed_order.empty() && completed_order.front().second.expired()) {
		completed_order.pop_front();
	}
	return true;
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

uint64_t WorkerQueryDriverPool::DuplicateWaiters() const {
	return duplicate_waiters.load(std::memory_order_acquire);
}

uint64_t WorkerQueryDriverPool::TotalExecutorsCreated() const {
	return total_executors_created.load(std::memory_order_acquire);
}

idx_t WorkerQueryDriverPool::CachedExecutionCount() const {
	std::lock_guard<std::mutex> lock(pool_mutex);
	return executions.size();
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

bool QueryCompletionLatch::TryArmDistributedBranch(std::function<void()> cancel_cb) {
	std::lock_guard<std::mutex> lock(callback_mutex);
	if (state.load(std::memory_order_acquire) != CompletionState::PENDING) {
		return false;
	}
	cancel_distributed = std::move(cancel_cb);
	return true;
}

bool QueryCompletionLatch::TryClaimWinner(RaceBranch branch) {
	std::function<void()> loser_cancel;
	std::function<void()> state_change;
	{
		std::lock_guard<std::mutex> lock(callback_mutex);
		if (state.load(std::memory_order_acquire) != CompletionState::PENDING) {
			return false;
		}
		const CompletionState target =
		    (branch == RaceBranch::LOCAL) ? CompletionState::LOCAL_WON : CompletionState::DISTRIBUTED_WON;
		state.store(target, std::memory_order_release);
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
	ScopeExitGuard notify_state_change([&]() {
		if (state_change) {
			state_change();
		}
	});
	if (loser_cancel) {
		loser_cancel();
	}
	return true;
}

bool QueryCompletionLatch::TryCancel() {
	std::function<void()> local_cb;
	std::function<void()> dist_cb;
	std::function<void()> state_change;
	{
		std::lock_guard<std::mutex> lock(callback_mutex);
		if (state.load(std::memory_order_acquire) != CompletionState::PENDING) {
			return false;
		}
		state.store(CompletionState::CANCELLED, std::memory_order_release);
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
	ScopeExitGuard notify_state_change([&]() {
		if (state_change) {
			state_change();
		}
	});
	if (local_cb) {
		local_cb();
	}
	if (dist_cb) {
		dist_cb();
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
		RunRaceBranch(latch, RaceBranch::LOCAL, local_fn, shared->result_mutex, shared->winner_payload,
		              shared->local_error);
		result.winner = latch->State();
		result.distributed_launched = false;
		result.local_cancelled = shared->local_cancelled.load(std::memory_order_acquire);
		result.distributed_cancelled = shared->distributed_cancelled.load(std::memory_order_acquire);
		{
			std::lock_guard<std::mutex> rlock(shared->result_mutex);
			result.winner_payload = shared->winner_payload;
			if (result.winner == CompletionState::PENDING) {
				result.error_message = shared->local_error;
			}
		}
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

	{
		std::thread local_thread([shared, latch, fn = std::move(local_fn)]() {
			ScopeExitGuard mark_finished([shared]() {
				{
					std::lock_guard<std::mutex> wlock(shared->wait_mutex);
					shared->local_finished = true;
				}
				shared->wait_cv.notify_all();
			});
			RunRaceBranch(latch, RaceBranch::LOCAL, fn, shared->result_mutex, shared->winner_payload,
			              shared->local_error);
		});
		RaceThreadJoinGuard local_join_guard {local_thread, latch, true};

		bool should_launch_distributed = false;
		{
			const auto deadline = std::chrono::steady_clock::now() + SafeChronoMilliseconds(race_delay_ms);
			std::unique_lock<std::mutex> wlock(shared->wait_mutex);
			shared->wait_cv.wait_until(wlock, deadline, [&]() {
				return shared->local_finished || shared->manual_trigger_fired || !latch->IsPending();
			});
			should_launch_distributed = !shared->local_finished && latch->IsPending();
		}

		std::thread distributed_thread;
		RaceThreadJoinGuard distributed_join_guard {distributed_thread, latch, true};
		if (should_launch_distributed) {
			auto dist_cancel_cb = [shared, cb = std::move(cancel_distributed_fn)]() {
				shared->distributed_cancelled.store(true, std::memory_order_release);
				if (cb) {
					cb();
				}
			};
			// Atomically check PENDING and arm distributed cancel callback so LOCAL_WON/CANCELLED cannot race with
			// launch.
			if (latch->TryArmDistributedBranch(std::move(dist_cancel_cb))) {
				distributed_thread = std::thread([shared, latch, fn = std::move(distributed_fn)]() {
					RunRaceBranch(latch, RaceBranch::DISTRIBUTED, fn, shared->result_mutex, shared->winner_payload,
					              shared->distributed_error);
				});
				result.distributed_launched = true;
			}
		}

		local_join_guard.cancel_on_unwind = false;
		distributed_join_guard.cancel_on_unwind = false;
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
	return registry.TryMarkOwnerLossAndCancel(query_id, owner_err);
}

} // namespace duckskein
} // namespace duckdb
