#include "duckskein/execution/worker_query.hpp"

#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_sink.hpp"
#include "duckskein/exchange/join_key_tap.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/execution/adaptive_partial_aggregate.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/execution/worker_connection.hpp"
#include "duckskein/network/io_reactor.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"

#include <algorithm>
#include <chrono>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_HALO_SLICE_BATCH_BYTES = 16ULL * 1024ULL * 1024ULL;
constexpr uint32_t PEER_END_GRACE_MS = 1000;
constexpr uint32_t PEER_SESSION_END_TIMEOUT_MS = 200;

// Gives the exchange sources of a stage their rows.
class WorkerExchangeProvider : public ExchangeProvider {
public:
	explicit WorkerExchangeProvider(const QueryExchanges &exchanges_p) : exchanges(exchanges_p) {
	}
	OpenExchange Open(ClientContext &, const ExchangeSourceData &source) override {
		const auto &exchange = exchanges.Get(source.exchange);
		if (source.types != exchange.types) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "exchange source column types do not match exchange descriptor");
		}
		return exchanges.OpenInput(source.exchange);
	}

private:
	const QueryExchanges &exchanges;
};

idx_t SumHaloChunkBytes(const vector<string> &chunks) {
	idx_t total = 0;
	for (const auto &c : chunks) {
		total += c.size();
	}
	return total;
}

void AppendHaloChunk(DataChunk &chunk, const vector<LogicalType> &types, BufferManager &buffer_manager,
                     unique_ptr<ColumnDataCollection> &out, ColumnDataAppendState &append_state) {
	if (chunk.size() == 0) {
		return;
	}
	if (!out) {
		out = make_uniq<ColumnDataCollection>(buffer_manager, types);
		out->InitializeAppend(append_state);
	}
	out->Append(append_state, chunk);
	chunk.Destroy();
}

// Stands for a stage while DuckDB plans a statement. Instead of having a physical plan created, it binds the already
// decoded physical plan and applies runtime filters.
class LogicalStage : public LogicalExtensionOperator {
public:
	using restore_plan_t = std::function<PhysicalOperator &(PhysicalPlan &plan)>;

	LogicalStage(vector<LogicalType> stage_types_p, restore_plan_t restore_plan_p)
	    : stage_types(std::move(stage_types_p)), restore_plan(std::move(restore_plan_p)) {
		ResolveOperatorTypes();
	}

	string GetName() const override {
		return "DUCKSKEIN_STAGE";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(TableIndex(0), stage_types.size());
	}
	bool SupportSerialization() const override {
		return false;
	}

	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		auto &root = restore_plan(planner.PlanRef());
		// The planner gives the estimate of the logical operator to the physical one.
		estimated_cardinality = root.estimated_cardinality;
		return root;
	}

protected:
	void ResolveTypes() override {
		types = stage_types;
	}

private:
	const vector<LogicalType> stage_types;
	const restore_plan_t restore_plan;
};

// Reports every file that a COPY is about to create.
class CopyListener : public ClientContextState {
public:
	using listener_t = std::function<void(const string &path)>;

	static void Attach(ClientContext &context, PhysicalCopyToFile &copy, listener_t on_create) {
		auto listener = make_shared_ptr<CopyListener>();
		listener->create_file = copy.function.copy_to_initialize_global;
		listener->on_create = std::move(on_create);
		context.registered_state->Insert(STATE_KEY, std::move(listener));
		copy.function.copy_to_initialize_global = CreateFile;
	}

private:
	static constexpr const char *STATE_KEY = "duckskein_copy_listener";

	// The callback of a copy function has no state of its own, so it finds the listener through the connection.
	static unique_ptr<GlobalFunctionData> CreateFile(ClientContext &context, FunctionData &data, const string &path) {
		const auto listener = context.registered_state->Get<CopyListener>(STATE_KEY);
		listener->on_create(path);
		return listener->create_file(context, data, path);
	}

	copy_to_initialize_global_t create_file = nullptr;
	listener_t on_create;
};

// Throws the error of a session with the setting errors_as_json, where the message is the whole error as JSON. DuckDB
// leaves an error as it is if its own text looks like JSON.
template <class RESULT>
void ThrowIfFailed(const RESULT &result) {
	if (result.HasError()) {
		const auto &error = result.GetErrorObject();
		(StringUtil::StartsWith(error.Message(), "{") ? ErrorData(error.Message()) : error).Throw();
	}
}

bool IsRemotePath(const string &path) {
	return FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal();
}

template <class FN>
void IgnoreExceptions(FN &&fn) noexcept {
	try {
		fn();
	} catch (...) {
	}
}

template <class FN, class FALLBACK>
void RunNoThrowCleanup(FN &&fn, FALLBACK &&fallback) noexcept {
	bool completed = false;
	IgnoreExceptions([&]() {
		fn();
		completed = true;
	});
	if (!completed) {
		IgnoreExceptions(std::forward<FALLBACK>(fallback));
	}
}

void TerminateUnregisteredStream(const shared_ptr<MuxConnection> &conn, uint64_t sid) noexcept {
	if (!conn) {
		return;
	}
	if (sid != 0) {
		try {
			conn->SendOneShotReply(sid, MessageType::SESSION_END);
			return;
		} catch (...) {
		}
	}
	IgnoreExceptions([&]() { conn->RequestClose(); });
}

unique_ptr<QuerySecretSession> MaybeCreateWorkerSpoolSession(DatabaseInstance &db, const TransportSettings &settings,
                                                             const StartQueryMessage &message) {
	if (message.spool_directory.empty() || !IsRemotePath(message.spool_directory) ||
	    message.serialized_secrets.empty()) {
		return nullptr;
	}
	return make_uniq<QuerySecretSession>(db, settings, message.serialized_secrets);
}

} // namespace

//===--------------------------------------------------------------------===//
// WorkerDbReaper
//===--------------------------------------------------------------------===//

WorkerDbReaper::WorkerDbReaper() : state(make_shared_ptr<State>()) {
	auto s = state;
	thread = std::thread([s = std::move(s)]() { Run(std::move(s)); });
}

WorkerDbReaper::~WorkerDbReaper() {
	Stop();
}

void WorkerDbReaper::Drop(shared_ptr<DatabaseInstance> db) {
	if (!db) {
		return;
	}
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->pending.push_back(std::move(db));
	}
	state->cv.notify_one();
}

void WorkerDbReaper::Stop() {
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->stopping = true;
	}
	state->cv.notify_all();
	std::lock_guard<std::mutex> tguard(thread_lock);
	if (thread.joinable()) {
		if (thread.get_id() == std::this_thread::get_id()) {
			thread.detach();
		} else {
			thread.join();
		}
	}
}

void WorkerDbReaper::Run(shared_ptr<State> state) {
	while (true) {
		shared_ptr<DatabaseInstance> next;
		{
			std::unique_lock<std::mutex> guard(state->lock);
			state->cv.wait(guard, [&]() { return !state->pending.empty() || state->stopping; });
			if (!state->pending.empty()) {
				next = std::move(state->pending.front());
				state->pending.pop_front();
			} else if (state->stopping) {
				return;
			}
		}
		// Release outside `state->lock` so if this drops the last DatabaseInstance ref, ~DatabaseInstance() ->
		// WorkerServer::Stop() -> WorkerDbReaper::Stop() can detach this thread cleanly without deadlocking.
		next.reset();
	}
}

//===--------------------------------------------------------------------===//
// WorkerTaskPump
//===--------------------------------------------------------------------===//

WorkerTaskPump::WorkerTaskPump(DatabaseInstance &db_p) : state(make_shared_ptr<PumpState>(db_p)) {
}

WorkerTaskPump::~WorkerTaskPump() {
	Stop();
}

shared_ptr<WorkerTaskPump> WorkerTaskPump::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<WorkerTaskPump>(ObjectType(), db);
}

uint64_t WorkerTaskPump::RegisterProducer(ProducerToken &token, bool is_stage, std::function<void()> on_idle_poll) {
	auto entry = make_shared_ptr<ProducerEntry>();
	entry->token = &token;
	entry->is_stage = is_stage;
	entry->on_idle_poll = std::move(on_idle_poll);
	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->stopping) {
			return 0;
		}
		if (!state->started) {
			auto s = state;
			pump_thread = std::thread([s = std::move(s)]() { PumpLoop(std::move(s)); });
			state->started = true;
		}
		entry->id = state->next_id++;
		state->producers.push_back(entry);
		if (is_stage) {
			state->stage_producers++;
		}
		state->woken = true;
	}
	state->cv.notify_one();
	return entry->id;
}

void WorkerTaskPump::UnregisterProducer(uint64_t id) {
	if (id == 0) {
		return;
	}
	bool wake_remaining = false;
	{
		std::unique_lock<std::mutex> guard(state->lock);
		shared_ptr<ProducerEntry> removed;
		for (idx_t i = 0; i < state->producers.size(); i++) {
			if (state->producers[i]->id == id) {
				removed = std::move(state->producers[i]);
				state->producers.erase(state->producers.begin() + static_cast<std::ptrdiff_t>(i));
				if (i < state->control_cursor && state->control_cursor > 0) {
					state->control_cursor--;
				}
				if (i < state->stage_cursor && state->stage_cursor > 0) {
					state->stage_cursor--;
				}
				if (removed->is_stage && state->stage_producers > 0) {
					state->stage_producers--;
				}
				removed->removed = true;
				if (!state->producers.empty()) {
					state->woken = true;
					wake_remaining = true;
				}
				break;
			}
		}
		if (removed) {
			state->cv.wait(guard, [&]() { return !removed->executing; });
		}
	}
	if (wake_remaining) {
		state->cv.notify_one();
	}
}

void WorkerTaskPump::WakeIfNeeded() {
	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->stopping || state->producers.empty()) {
			return;
		}
		state->woken = true;
	}
	state->cv.notify_one();
}

void WorkerTaskPump::Stop() {
	std::thread to_join;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->stopping = true;
		to_join = std::move(pump_thread);
	}
	state->cv.notify_all();
	if (to_join.joinable()) {
		if (to_join.get_id() == std::this_thread::get_id()) {
			to_join.detach();
		} else {
			to_join.join();
		}
	}
}

void WorkerTaskPump::PumpLoop(shared_ptr<PumpState> state) {
	auto &scheduler = TaskScheduler::GetScheduler(state->db);
	auto try_dequeue = [&](bool want_stage, shared_ptr<Task> &out_task) -> bool {
		idx_t scanned = 0;
		while (true) {
			shared_ptr<ProducerEntry> entry;
			{
				std::lock_guard<std::mutex> guard(state->lock);
				if (state->stopping) {
					return false;
				}
				const idx_t n = state->producers.size();
				if (n == 0 || scanned >= n) {
					return false;
				}
				auto &cursor = want_stage ? state->stage_cursor : state->control_cursor;
				const idx_t idx = cursor % n;
				cursor = (idx + 1) % n;
				scanned++;
				if (state->producers[idx]->is_stage != want_stage) {
					continue;
				}
				entry = state->producers[idx];
				entry->executing = true;
			}
			const bool got = scheduler.GetTaskFromProducer(*entry->token, out_task);
			if (!got && entry->on_idle_poll) {
				// Run while entry->executing == true so UnregisterProducer() fences destruction of captured Executor.
				IgnoreExceptions([&]() { entry->on_idle_poll(); });
			}
			{
				std::lock_guard<std::mutex> guard(state->lock);
				entry->executing = false;
				if (entry->removed) {
					state->cv.notify_all();
				}
			}
			if (got && out_task) {
				return true;
			}
		}
	};
	auto retry_until_stopping = [&](auto &&fn) {
		while (true) {
			try {
				fn();
				return;
			} catch (...) {
				std::unique_lock<std::mutex> guard(state->lock);
				if (state->stopping) {
					return;
				}
				state->cv.wait_for(guard, std::chrono::milliseconds(10), [&]() { return state->stopping; });
				if (state->stopping) {
					return;
				}
			}
		}
	};
	while (true) {
		bool did_work = false;
		while (true) {
			// Always prioritize microsecond control tasks (CoordinatorLifecycleTask, StageRunner, ReplicatedDrainTask)
			// ahead of stage PipelineTasks, and run stage PipelineTasks in PROCESS_PARTIAL slices so CPU-heavy queries
			// never starve STOP_QUERY / QUERY_STOPPED or sibling query control transitions.
			shared_ptr<Task> task;
			bool is_stage_task = false;
			if (!try_dequeue(/*want_stage=*/false, task)) {
				if (!try_dequeue(/*want_stage=*/true, task)) {
					break;
				}
				is_stage_task = true;
			}
			did_work = true;
			const auto mode = is_stage_task ? TaskExecutionMode::PROCESS_PARTIAL : TaskExecutionMode::PROCESS_ALL;
			TaskExecutionResult res = TaskExecutionResult::TASK_FINISHED;
			try {
				res = task->Execute(mode);
			} catch (...) {
				res = TaskExecutionResult::TASK_ERROR;
			}
			if (res == TaskExecutionResult::TASK_NOT_FINISHED) {
				if (task->token) {
					retry_until_stopping([&]() { scheduler.ScheduleTask(*task->token, task); });
				}
			} else if (res == TaskExecutionResult::TASK_BLOCKED) {
				retry_until_stopping([&]() { task->Deschedule(); });
			}
			task.reset();
		}
		std::unique_lock<std::mutex> guard(state->lock);
		if (state->stopping) {
			return;
		}
		if (state->woken || did_work) {
			state->woken = false;
			if (!state->producers.empty()) {
				continue;
			}
		}
		if (state->stage_producers > 0) {
			// Wake instantaneously on WakeIfNeeded() (network/exchange/task events), with a 1ms backstop in case a
			// DuckDB-internal pipeline event reschedules a stage task under SET threads = 1.
			state->cv.wait_for(guard, std::chrono::milliseconds(1), [&]() { return state->stopping || state->woken; });
		} else {
			state->cv.wait(guard, [&]() { return state->stopping || state->woken; });
		}
		if (state->stopping) {
			return;
		}
		state->woken = false;
	}
}

//===--------------------------------------------------------------------===//
// ReschedulableTask
//===--------------------------------------------------------------------===//

ReschedulableTask::ReschedulableTask(DatabaseInstance &db_p, shared_ptr<ProducerToken> token_p,
                                     weak_ptr<WorkerTaskPump> pump_p)
    : db(db_p), producer_token(std::move(token_p)), pump(std::move(pump_p)) {
}

void ReschedulableTask::ScheduleOrWake() {
	// Declare outside `state_lock` so any final `~Task` never runs under `state_lock`.
	shared_ptr<Task> to_schedule;
	{
		std::lock_guard<std::mutex> guard(state_lock);
		if (state == State::DONE) {
			return;
		}
		if (state == State::RUNNING || state == State::DESCHEDULING || state == State::QUEUED) {
			wake_pending = true;
			return;
		}
		to_schedule = (state == State::BLOCKED) ? parked_self : shared_from_this();
		// ScheduleTask acquires only leaf producer_lock and signals a semaphore; invoking it before mutating
		// state/parked_self ensures a throw never exposes a transient QUEUED state or loses concurrent wakes.
		TaskScheduler::GetScheduler(db).ScheduleTask(*producer_token, to_schedule);
		parked_self.reset();
		state = State::QUEUED;
		wake_pending = false;
	}
	if (auto active_pump = pump.lock()) {
		active_pump->WakeIfNeeded();
	}
}

bool ReschedulableTask::TryCancelIfIdle() {
	std::lock_guard<std::mutex> guard(state_lock);
	if (state != State::IDLE) {
		return false;
	}
	state = State::DONE;
	return true;
}

TaskExecutionResult ReschedulableTask::Execute(TaskExecutionMode mode) {
	while (true) {
		{
			std::lock_guard<std::mutex> guard(state_lock);
			if (state == State::DONE) {
				return TaskExecutionResult::TASK_FINISHED;
			}
			state = State::RUNNING;
			wake_pending = false;
		}
		const auto res = Step(mode);
		if (res == TaskExecutionResult::TASK_NOT_FINISHED) {
			if (mode == TaskExecutionMode::PROCESS_PARTIAL) {
				std::lock_guard<std::mutex> guard(state_lock);
				state = State::QUEUED;
				return TaskExecutionResult::TASK_NOT_FINISHED;
			}
			continue;
		}
		if (res == TaskExecutionResult::TASK_BLOCKED) {
			std::lock_guard<std::mutex> guard(state_lock);
			if (wake_pending) {
				wake_pending = false;
				if (mode == TaskExecutionMode::PROCESS_PARTIAL) {
					state = State::QUEUED;
					return TaskExecutionResult::TASK_NOT_FINISHED;
				}
				continue;
			}
			state = State::DESCHEDULING;
			return TaskExecutionResult::TASK_BLOCKED;
		}
		{
			std::lock_guard<std::mutex> guard(state_lock);
			state = State::DONE;
			parked_self.reset();
		}
		OnFinalized();
		return res;
	}
}

void ReschedulableTask::Deschedule() {
	shared_ptr<Task> to_schedule;
	bool scheduled = false;
	{
		std::lock_guard<std::mutex> guard(state_lock);
		if (state == State::DONE) {
			parked_self.reset();
			return;
		}
		// Guard TaskScheduler::ExecuteForever retries if another thread already woke/ran this task.
		if (state != State::DESCHEDULING && !(state == State::BLOCKED && wake_pending)) {
			return;
		}
		if (wake_pending) {
			to_schedule = (state == State::BLOCKED && parked_self) ? parked_self : shared_from_this();
			try {
				TaskScheduler::GetScheduler(db).ScheduleTask(*producer_token, to_schedule);
			} catch (...) {
				// Preserve wake_pending=true across ExecuteForever's retry while parking safely as BLOCKED.
				parked_self = to_schedule;
				state = State::BLOCKED;
				throw;
			}
			wake_pending = false;
			parked_self.reset();
			state = State::QUEUED;
			scheduled = true;
		} else {
			state = State::BLOCKED;
			parked_self = shared_from_this();
		}
	}
	if (scheduled) {
		if (auto active_pump = pump.lock()) {
			active_pump->WakeIfNeeded();
		}
	}
}

//===--------------------------------------------------------------------===//
// WorkerQuery::StageRunner — runs a single stage natively on TaskScheduler
//===--------------------------------------------------------------------===//

class WorkerQuery::StageRunner : public ReschedulableTask {
public:
	StageRunner(WorkerQuery &query_p, const StageTask &task_p)
	    : ReschedulableTask(query_p.db, query_p.producer_token, query_p.task_pump), query(query_p), task(task_p),
	      metrics(query_p.metrics) {
	}
	~StageRunner() override {
		UnregisterStagePump();
	}

protected:
	TaskExecutionResult Step(TaskExecutionMode) override {
		try {
			while (true) {
				switch (phase) {
				case Phase::PREPARE:
					DoPrepare();
					phase = Phase::WAIT_START;
					break;
				case Phase::WAIT_START:
					if (!TryPassStartGate()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					phase = Phase::SUBMIT;
					break;
				case Phase::SUBMIT:
					DoSubmit();
					phase = Phase::WAIT_EXECUTION;
					break;
				case Phase::WAIT_EXECUTION:
					if (!TryPollExecution()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					phase = Phase::POST_EXECUTE;
					break;
				case Phase::POST_EXECUTE:
					if (DoPostExecute()) {
						FinishClean();
						return TaskExecutionResult::TASK_FINISHED;
					}
					break;
				case Phase::WAIT_WINDOW_PATCH:
					if (!TryCompleteWindowPatch()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					FinishClean();
					return TaskExecutionResult::TASK_FINISHED;
				case Phase::WAIT_HALO_REQUEST:
					if (!TryProcessHaloRequests()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					phase = Phase::WAIT_HALO_DATA;
					break;
				case Phase::WAIT_HALO_DATA:
					if (!TryCompleteHaloData()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					FinishClean();
					return TaskExecutionResult::TASK_FINISHED;
				case Phase::WAIT_RANGE_SPLITTERS:
					if (!TryBeginRangeRouting()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					phase = Phase::ROUTE_RANGE;
					break;
				case Phase::ROUTE_RANGE:
					if (!TryStepRangeRouting()) {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					FinishClean();
					return TaskExecutionResult::TASK_FINISHED;
				}
			}
		} catch (const std::exception &ex) {
			HandleStageCatch([&]() { return ErrorData(ex); });
			return TaskExecutionResult::TASK_FINISHED;
		} catch (...) {
			HandleStageCatch([]() { return ErrorData(ExceptionType::INTERNAL, "unknown error in Worker stage"); });
			return TaskExecutionResult::TASK_FINISHED;
		}
	}

	template <class MAKE_ERROR>
	void HandleStageCatch(MAKE_ERROR &&make_error) noexcept {
		RunNoThrowCleanup([&]() { HandleStageError(make_error()); },
		                  [&]() {
			                  IgnoreExceptions([&]() { CleanupResources(); });
			                  IgnoreExceptions([&]() { query.Abort(); });
		                  });
	}

	void OnFinalized() override {
		query.OnTaskFinished();
	}

private:
	enum class Phase : uint8_t {
		PREPARE,
		WAIT_START,
		SUBMIT,
		WAIT_EXECUTION,
		POST_EXECUTE,
		WAIT_WINDOW_PATCH,
		WAIT_HALO_REQUEST,
		WAIT_HALO_DATA,
		WAIT_RANGE_SPLITTERS,
		ROUTE_RANGE
	};

	void CancelFilterTimer() noexcept {
		if (filter_timer_id != 0) {
			const uint64_t id = filter_timer_id;
			filter_timer_id = 0;
			if (auto r = query.reactor.lock()) {
				IgnoreExceptions([&]() { r->CancelTimer(id); });
			}
		}
	}

	void UnregisterStagePump() {
		if (stage_pump_id != 0) {
			const uint64_t id = stage_pump_id;
			stage_pump_id = 0;
			if (auto active_pump = query.task_pump.lock()) {
				active_pump->UnregisterProducer(id);
			}
		}
	}

	void CleanupResources() {
		UnregisterStagePump();
		CancelFilterTimer();
		range_router.reset();
		collected.reset();
		// Destroy QueryResult -> rollback transaction -> destroy ClientContext -> destroy restored_plan in strict
		// reverse dependency order so PhysicalOperators in restored_plan outlive Executor and ClientContext.
		if (result) {
			try {
				result->Close();
			} catch (const std::exception &) {
			}
			result.reset();
		}
		wake_handle.reset();
		stage_finished_sent.reset();
		if (connection) {
			if (connection->HasActiveTransaction()) {
				try {
					connection->Rollback();
				} catch (const std::exception &) {
				}
			}
			connection.reset();
		}
		restored_root = nullptr;
		restored_plan.reset();
	}

	void FinishClean() {
		CleanupResources();
	}

	void HandleStageError(const ErrorData &error) {
		auto sent_flag = stage_finished_sent;
		CleanupResources();
		if (error.Type() == ExceptionType::INTERRUPT && query.IsStageCancelled(task.stage) && !query.IsStopping()) {
			// Empty-build short-circuit cancelled this stage cleanly: close its ExchangeOutput if not already finished
			// so downstream joins receive EXCHANGE_END, and report STAGE_FINISHED once so EXPLAIN ANALYZE does not
			// stall (guarding against a CANCEL_STAGE race right after Finalize() already emitted STAGE_FINISHED).
			try {
				const auto &exchange = query.exchanges.Get(task.stage);
				const bool already_sent = sent_flag && sent_flag->exchange(true, std::memory_order_acq_rel);
				if (exchange.kind != ExchangeKind::MATERIALIZED || exchange.replicated) {
					const auto &output = query.exchanges.GetOutput(task.stage);
					if (!output->HasFinished()) {
						output->Finish();
					}
					if (!already_sent) {
						query.exchanges.GetLink(query.Coordinator())
						    .Send(MessageType::STAGE_FINISHED,
						          EncodeMessage(
						              StageFinishedMessage {task.stage, output->RowsSent(), output->BytesSent()}));
					}
				}
				// Close any direct streaming input exchanges this cancelled stage was reading so upstream producers
				// receive EXCHANGE_CLOSE instead of stalling on the credit window.
				for (const auto input_id : direct_input_exchanges) {
					const auto opened = query.exchanges.OpenInput(input_id);
					if (opened.input) {
						opened.input->CloseAll();
					}
				}
				if (stage_started && !already_sent) {
					metrics->RecordWorkerStageCompleted();
				}
			} catch (const std::exception &cleanup_ex) {
				if (stage_started) {
					metrics->RecordWorkerStageFailed();
				}
				query.ReportError(ErrorData(cleanup_ex));
			}
			return;
		}
		bool expected_stop = false;
		{
			std::lock_guard<std::mutex> guard(query.lock);
			// Coordination waits (RANGE_SPLITTERS, WINDOW_*) wake on failed and throw InterruptException;
			// treat those and DatabaseInstance shutdown as expected aborts rather than a stage failure.
			expected_stop =
			    query.stopping || query.weak_db.expired() || (query.failed && error.Type() == ExceptionType::INTERRUPT);
		}
		if (stage_started && !expected_stop) {
			metrics->RecordWorkerStageFailed();
		}
		query.ReportError(error);
	}

	void DoPrepare() {
		if (query.IsStopping() || query.weak_db.expired()) {
			throw InterruptException();
		}
		connection = make_uniq<Connection>(Connection::CreateInternal(query.db));
		{
			std::lock_guard<std::mutex> guard(query.lock);
			if (query.stopping) {
				throw InterruptException();
			}
			query.contexts.push_back(connection->context);
			query.stage_contexts[task.stage] = connection->context;
		}
		stage_started = true;
		metrics->RecordWorkerStageStarted();

		auto &context = *connection->context;
		context.registered_state->Insert(ExchangeProvider::STATE_KEY,
		                                 make_shared_ptr<WorkerExchangeProvider>(query.exchanges));
		query.message.session.Apply(context);
		// The position of an error refers to the statement, which this session does not know. As JSON, the error keeps
		// it. See ThrowIfFailed.
		Settings::Set<ErrorsAsJSONSetting>(context, SetScope::SESSION, Value::BOOLEAN(true));

		const auto &exchange = query.exchanges.Get(task.stage);
		if (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated) {
			const bool keep_order = exchange.ordered || exchange.window_patch.enabled || exchange.window_halo.enabled;
			Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(keep_order));
		} else if (exchange.kind == ExchangeKind::RANGE) {
			Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(false));
		} else if (exchange.ordered && exchange.fixed_order) {
			Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(true));
		}

		// Keep a single explicit transaction open across plan restore and stage execution so transaction-scoped secrets
		// and `transaction_start` apply consistently.
		connection->BeginTransaction();
		MetaTransaction::Get(context).start_timestamp = query.message.transaction_start;
		InstallQuerySecrets(context, query.settings, query.message.serialized_secrets);

		restored_plan = make_uniq<PhysicalPlan>(Allocator::Get(context));
		try {
			restored_root = &DecodePlan(context, task.plan, *restored_plan);
		} catch (const std::exception &ex) {
			const ErrorData error(ex);
			if (error.Type() != ExceptionType::CATALOG) {
				throw;
			}
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "MISSING_ON_WORKER",
			    "the Worker " + query.message.workers[query.message.position] +
			        " lacks something that the statement uses, such as an extension: " + error.RawMessage());
		}

		const auto &expected_types = exchange.window_patch.enabled  ? exchange.window_patch.stage_types
		                             : exchange.window_halo.enabled ? exchange.window_halo.input_types
		                                                            : exchange.types;
		const bool types_match =
		    exchange.kind == ExchangeKind::REPARTITION
		        ? std::all_of(exchange.hash_columns.begin(), exchange.hash_columns.end(),
		                      [&](idx_t col) { return col < restored_root->types.size(); }) &&
		              (exchange.ordered
		                   ? restored_root->types == expected_types
		                   : restored_root->types.size() >= expected_types.size() &&
		                         std::equal(expected_types.begin(), expected_types.end(), restored_root->types.begin()))
		        : restored_root->types == expected_types;
		if (!types_match) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "restored stage root types do not match exchange descriptor");
		}
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(*restored_root, scans);
		for (auto &scan : scans) {
			if (const auto source = TryGetExchangeSource(scan.get())) {
				const auto &in_ex = query.exchanges.Get(source->exchange);
				if (in_ex.kind != ExchangeKind::MATERIALIZED && !in_ex.spooled &&
				    std::find(direct_input_exchanges.begin(), direct_input_exchanges.end(), source->exchange) ==
				        direct_input_exchanges.end()) {
					direct_input_exchanges.push_back(source->exchange);
				}
			}
			if (const auto files = dynamic_cast<const MultiFileBindData *>(scan.get().bind_data.get())) {
				VerifyScanFiles(context, *files);
			}
		}
		if (restored_root->type == PhysicalOperatorType::COPY_TO_FILE) {
			auto report = query.exchanges.GetOutput(task.stage);
			{
				std::lock_guard<std::mutex> guard(query.lock);
				query.copy_reports.push_back(std::move(report));
			}
			CopyListener::Attach(context, restored_root->Cast<PhysicalCopyToFile>(), [this](const string &path) {
				// Should this process die, the Coordinator deletes the file. Flush the notice to the socket before
				// creating the file so an abrupt Abort() cannot drop it from outbox, and refuse to create the file if
				// the notice was not written.
				auto &coord_link = query.exchanges.GetLink(query.Coordinator());
				const auto seq = coord_link.Send(MessageType::FILE_CREATED, EncodeMessage(FileCreatedMessage {path}));
				coord_link.Flush();
				if (!coord_link.HasWritten(seq)) {
					throw InterruptException();
				}
				std::lock_guard<std::mutex> guard(query.lock);
				query.written_files.push_back(path);
			});
		}

		// Announce stage readiness once decode & validation succeeded.
		std::lock_guard<std::mutex> guard(query.lock);
		query.ready_stages++;
		if (query.ready_stages == query.message.tasks.size()) {
			query.exchanges.GetLink(query.Coordinator()).Send(MessageType::QUERY_READY);
		}
	}

	bool TryPassStartGate() {
		std::unique_lock<std::mutex> guard(query.lock);
		if (query.stopping || query.cancelled_stages.count(task.stage) > 0) {
			throw InterruptException();
		}
		if (!query.running) {
			query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
			return false;
		}
		const bool has_target = std::any_of(query.message.filters.begin(), query.message.filters.end(),
		                                    [&](const RuntimeFilter &filter) { return filter.IsFor(task.stage); });
		if (!has_target || query.message.runtime_filter_max_wait_ms == 0) {
			return true;
		}
		const auto all_eager_only_arrived = [&]() {
			return std::all_of(
			    query.message.filters.begin(), query.message.filters.end(), [&](const RuntimeFilter &filter) {
				    const bool has_eager_only = std::any_of(filter.targets.begin(), filter.targets.end(),
				                                            [&](const RuntimeFilter::Target &target) {
					                                            return target.stage == task.stage && !target.allow_late;
				                                            });
				    return !has_eager_only || query.filters.count(filter.id) > 0;
			    });
		};
		const auto all_arrived = [&]() {
			return std::all_of(query.message.filters.begin(), query.message.filters.end(),
			                   [&](const RuntimeFilter &filter) {
				                   return !filter.IsFor(task.stage) || query.filters.count(filter.id) > 0;
			                   });
		};
		if (!all_eager_only_arrived()) {
			query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
			return false;
		}
		if (all_arrived()) {
			CancelFilterTimer();
			return true;
		}
		const auto now = std::chrono::steady_clock::now();
		if (!filter_deadline_set) {
			filter_deadline_set = true;
			filter_deadline = now + std::chrono::milliseconds(query.message.runtime_filter_max_wait_ms);
		}
		if (now >= filter_deadline) {
			CancelFilterTimer();
			return true;
		}
		query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
		if (filter_timer_id == 0) {
			weak_ptr<Task> weak_self = shared_from_this();
			if (auto r = query.reactor.lock()) {
				filter_timer_id = r->ScheduleTimer(filter_deadline, [weak_self]() {
					if (auto t = weak_self.lock()) {
						t->Reschedule();
					}
				});
			}
		}
		return false;
	}

	void DoSubmit() {
		CancelFilterTimer();
		if (query.IsStopping() || query.IsStageCancelled(task.stage)) {
			throw InterruptException();
		}
		auto &context = *connection->context;
		const auto &exchange = query.exchanges.Get(task.stage);
		const auto &stage_types = exchange.window_patch.enabled  ? exchange.window_patch.stage_types
		                          : exchange.window_halo.enabled ? exchange.window_halo.input_types
		                                                         : exchange.types;

		auto statement = make_uniq<LogicalPlanStatement>(
		    make_uniq<LogicalStage>(stage_types, [&](PhysicalPlan &plan) -> PhysicalOperator & {
			    MetaTransaction::Get(context).start_timestamp = query.message.transaction_start;
			    auto &filtered = query.ApplyRuntimeFilters(context, plan, *restored_root, task.stage);
			    if (exchange.adaptive_partial_agg && AdaptivePartialAggregate::CanWrap(filtered)) {
				    return plan.Make<AdaptivePartialAggregate>(context, filtered.Cast<PhysicalHashAggregate>());
			    }
			    return filtered;
		    }));
		statement->query = StringUtil::Format("stage %u of query %s", task.stage, query.message.query_id);

		InterruptState wake_runner {weak_ptr<Task>(shared_from_this())};
		wake_handle = make_shared_ptr<StageWakeHandle>(wake_runner);
		stage_finished_sent = make_shared_ptr<std::atomic<bool>>(false);
		const bool needs_collection = (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated) ||
		                              exchange.kind == ExchangeKind::RANGE;

		auto make_stage_finished_cb = [&](const shared_ptr<ExchangeOutput> &output) {
			auto sent_flag = stage_finished_sent;
			auto m = metrics;
			const uint32_t stage_id = task.stage;
			return [this, output, sent_flag, m, stage_id]() {
				if (!sent_flag->exchange(true, std::memory_order_acq_rel) && !query.IsStopping()) {
					query.exchanges.GetLink(query.Coordinator())
					    .Send(MessageType::STAGE_FINISHED,
					          EncodeMessage(StageFinishedMessage {stage_id, output->RowsSent(), output->BytesSent()}));
					m->RecordWorkerStageCompleted();
				}
			};
		};

		if (needs_collection) {
			auto wh = wake_handle;
			ClientConfig::GetConfig(context).get_result_collector = [wh](ClientContext &ctx,
			                                                             PreparedStatementData &prepared) {
				auto &root = prepared.physical_plan->Root();
				ResultOrdering ord = ResultOrdering::UNORDERED;
				if (PhysicalPlanGenerator::PreserveInsertionOrder(ctx, root)) {
					ord = PhysicalPlanGenerator::UseBatchIndex(ctx, root) ? ResultOrdering::BATCH_INDEX_ORDERED
					                                                      : ResultOrdering::SOURCE_ORDERED;
				}
				return unique_ptr<PhysicalOperator>(make_uniq<StageCollectSink>(prepared, ord, wh));
			};
			result =
			    context.SubmitInternalStatement(std::move(statement), QueryParameters(ChunkFormat::BufferManaged()));
		} else if (exchange.ordered) {
			const auto output = query.exchanges.GetOutput(task.stage);
			auto wh = wake_handle;
			auto on_fin = make_stage_finished_cb(output);
			ClientConfig::GetConfig(context).get_result_collector = [output, wh,
			                                                         on_fin](ClientContext &ctx,
			                                                                 PreparedStatementData &prepared) {
				auto &root = prepared.physical_plan->Root();
				const auto ord = PhysicalPlanGenerator::UseBatchIndex(ctx, root) ? ResultOrdering::BATCH_INDEX_ORDERED
				                                                                 : ResultOrdering::SOURCE_ORDERED;
				return unique_ptr<PhysicalOperator>(make_uniq<OrderedExchangeSink>(prepared, ord, output, wh, on_fin));
			};
			result = context.SubmitInternalStatement(std::move(statement), QueryParameters());
		} else {
			const auto output = query.exchanges.GetOutput(task.stage);
			AdaptiveSinkConfig adaptive_cfg;
			if (exchange.adaptive_role != AdaptiveRole::NONE) {
				const auto self_it =
				    std::find(exchange.consumers.begin(), exchange.consumers.end(), query.message.position);
				if (self_it != exchange.consumers.end()) {
					adaptive_cfg.role = exchange.adaptive_role;
					adaptive_cfg.pair_id = exchange.adaptive_pair_id;
					adaptive_cfg.self_consumer = NumericCast<idx_t>(self_it - exchange.consumers.begin());
					adaptive_cfg.buffer_budget_bytes =
					    MinValue<idx_t>(AdaptiveSinkConfig::DEFAULT_BUFFER_BUDGET_BYTES,
					                    MaxValue<idx_t>(64ULL * 1024ULL, query.message.exchange_credit_bytes));
					adaptive_cfg.route = query.GetOrCreateAdaptiveGate(exchange.adaptive_pair_id);
					adaptive_cfg.send_build_stats = [this](const AdaptiveBuildStatsMessage &msg) {
						query.exchanges.GetLink(query.Coordinator())
						    .Send(MessageType::ADAPTIVE_BUILD_STATS, EncodeMessage(msg));
					};
					adaptive_cfg.send_probe_stats = [this](const AdaptiveProbeStatsMessage &msg) {
						query.exchanges.GetLink(query.Coordinator())
						    .Send(MessageType::ADAPTIVE_PROBE_STATS, EncodeMessage(msg));
					};
				}
			}
			auto wh = wake_handle;
			auto on_fin = make_stage_finished_cb(output);
			ClientConfig::GetConfig(context).get_result_collector =
			    [exchange, output, adaptive_cfg, wh, on_fin](ClientContext &, PreparedStatementData &prepared) {
				    return unique_ptr<PhysicalOperator>(
				        make_uniq<ExchangeSink>(prepared, exchange, output, adaptive_cfg, wh, on_fin));
			    };
			result = context.SubmitInternalStatement(std::move(statement), QueryParameters());
		}

		ClientConfig::GetConfig(context).get_result_collector = nullptr;
		// SubmitInternalStatement clears ClientContext's interrupt_state during InitialCleanup(); re-apply immediately
		// if STOP_QUERY / Abort() / CANCEL_STAGE raced with submission.
		if (query.IsStopping() || query.IsStageCancelled(task.stage)) {
			context.Interrupt();
		}
		ThrowIfFailed(*result);
		// Settle ResultLifetime::RETAINED immediately so producers never park awaiting a consumer decision.
		result->Materialize();
		ThrowIfFailed(*result);
		if (!context.ExecutionIsFinished()) {
			if (auto active_pump = query.task_pump.lock()) {
				weak_ptr<ReschedulableTask> weak_runner = shared_ptr_cast<Task, ReschedulableTask>(shared_from_this());
				// Poll completion/error on idle stage-producer ticks so a race between
				// PipelineCompleteEvent::FinalizeFinish() and StageCompletionEvent (or an early GetGlobalSinkState()
				// failure before StageWakeHandle::Attach()) can never strand StageRunner in WAIT_EXECUTION.
				// ExecutionIsFinished() checks both completed_pipelines >= total_pipelines and HasError() safely under
				// ClientContext::context_lock.
				stage_pump_id = active_pump->RegisterProducer(
				    Executor::Get(context).GetToken(), /*is_stage=*/true, [&context, weak_runner]() {
					    if (context.ExecutionIsFinished() || context.IsInterrupted()) {
						    if (auto runner = weak_runner.lock()) {
							    runner->ScheduleOrWake();
						    }
					    }
				    });
			}
		}
	}

	bool TryPollExecution() {
		// Never call result->Poll() or result->ExecuteTask() while stage_pump_id != 0: on error, interrupt, or
		// completion, ClientContext::EndStatementInternal() destroys active_query->executor (and its ProducerToken)
		// before Poll()/ExecuteTask() returns. ExecutionIsFinished() only reads executor flags under context_lock.
		auto check_once = [&]() -> int {
			if (result->HasError() || connection->context->ExecutionIsFinished()) {
				UnregisterStagePump();
				const auto state = result->Poll();
				if (state == QueryResultState::FINISHED) {
					result->Complete();
					ThrowIfFailed(*result);
					return 1;
				}
				ThrowIfFailed(*result);
				throw InterruptException();
			}
			if (query.IsStopping() || query.IsStageCancelled(task.stage) || connection->context->IsInterrupted()) {
				UnregisterStagePump();
				// Re-assert ClientContext interrupt before CancelTasks() drains running CPU-bound PipelineTasks.
				connection->context->Interrupt();
				const auto next_state = result->ExecuteTask();
				if (next_state == QueryResultState::EXECUTION_ERROR || result->HasError()) {
					ThrowIfFailed(*result);
				}
				if (next_state == QueryResultState::FINISHED) {
					result->Complete();
					ThrowIfFailed(*result);
					return 1;
				}
				throw InterruptException();
			}
			return 0;
		};
		if (check_once() != 0) {
			return true;
		}
		// Re-arm StageWakeHandle in case PreventSinkBlocking() fired early (e.g. LIMIT or empty hash join probe), then
		// re-check Poll()/HasError() to close the Dekker window before parking.
		if (wake_handle) {
			wake_handle->Rearm(*connection->context);
		}
		return check_once() != 0;
	}

	// Returns true when the stage finished immediately; false when `phase` advanced to a follow-up async phase.
	bool DoPostExecute() {
		const auto &exchange = query.exchanges.Get(task.stage);
		auto &allocator = BufferAllocator::Get(query.db);
		auto &context = *connection->context;

		if (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated) {
			collected = result->TakeCollection();
			result.reset();
			if (exchange.window_patch.enabled) {
				auto summary = ExtractWindowSummary(*collected, exchange.window_patch);
				query.exchanges.GetLink(query.Coordinator())
				    .Send(MessageType::WINDOW_SUMMARY,
				          EncodeMessage(WindowSummaryMessage {task.stage, std::move(summary)}, allocator));
				phase = Phase::WAIT_WINDOW_PATCH;
				return false;
			}
			if (exchange.window_halo.enabled) {
				auto info = ExtractWindowHaloInfo(context, *collected, exchange.window_halo, allocator,
				                                  query.message.exchange_compression);
				auto head_chunks = std::move(info.head_chunks);
				auto tail_chunks = std::move(info.tail_chunks);
				info.head_chunks.clear();
				info.tail_chunks.clear();
				WindowHaloInfoData batch;
				idx_t batch_bytes = 0;
				idx_t batch_chunks = 0;
				auto flush_continuation = [&]() {
					query.exchanges.GetLink(query.Coordinator())
					    .Send(MessageType::WINDOW_HALO_INFO,
					          EncodeMessage(WindowHaloInfoMessage {task.stage, std::move(batch), /*has_more=*/true},
					                        allocator));
					batch = WindowHaloInfoData {};
					batch_bytes = 0;
					batch_chunks = 0;
				};
				for (auto &chunk : head_chunks) {
					if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, chunk.size(), MAX_HALO_SLICE_BATCH_BYTES)) {
						flush_continuation();
					}
					batch_bytes += chunk.size();
					batch_chunks++;
					batch.head_chunks.push_back(std::move(chunk));
				}
				for (auto &chunk : tail_chunks) {
					if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, chunk.size(), MAX_HALO_SLICE_BATCH_BYTES)) {
						flush_continuation();
					}
					batch_bytes += chunk.size();
					batch_chunks++;
					batch.tail_chunks.push_back(std::move(chunk));
				}
				info.head_chunks = std::move(batch.head_chunks);
				info.tail_chunks = std::move(batch.tail_chunks);
				query.exchanges.GetLink(query.Coordinator())
				    .Send(MessageType::WINDOW_HALO_INFO,
				          EncodeMessage(WindowHaloInfoMessage {task.stage, std::move(info), /*has_more=*/false},
				                        allocator));
				phase = exchange.window_halo.has_range_halo ? Phase::WAIT_HALO_REQUEST : Phase::WAIT_HALO_DATA;
				return false;
			}
			PublishMaterializedAndFinish();
			return true;
		}

		if (exchange.kind == ExchangeKind::RANGE) {
			collected = result->TakeCollection();
			result.reset();
			const idx_t total_rows = collected->Count();
			const uint64_t seed =
			    0x9E3779B97F4A7C15ULL ^ (static_cast<uint64_t>(task.stage) << 32) ^ query.message.position;
			auto sample_keys =
			    SampleRangeKeys(*collected, exchange.range_keys, exchange.consumers.size(), seed, allocator);
			query.exchanges.GetLink(query.Coordinator())
			    .Send(MessageType::RANGE_SAMPLE,
			          EncodeMessage(RangeSampleMessage {task.stage, total_rows, std::move(sample_keys)}, allocator));
			phase = Phase::WAIT_RANGE_SPLITTERS;
			return false;
		}

		// Streaming exchange stage (ExchangeSink or OrderedExchangeSink): STAGE_FINISHED was already sent synchronously
		// in Finalize() right after output->Finish().
		result.reset();
		return true;
	}

	void PublishMaterializedAndFinish() {
		const auto &materialized = query.exchanges.GetMaterialized(task.stage);
		const idx_t rows_materialized = collected->Count();
		if (materialized->Publish(std::move(collected)) && !query.IsStopping()) {
			query.exchanges.GetLink(query.Coordinator())
			    .Send(MessageType::STAGE_FINISHED,
			          EncodeMessage(StageFinishedMessage {task.stage, {rows_materialized}, 0}));
			metrics->RecordWorkerStageCompleted();
		}
	}

	bool TryCompleteWindowPatch() {
		WindowPatchData patch;
		{
			std::lock_guard<std::mutex> guard(query.lock);
			if (query.stopping || query.failed) {
				throw InterruptException();
			}
			const auto it = query.window_patches.find(task.stage);
			if (it == query.window_patches.end()) {
				query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
				return false;
			}
			patch = std::move(it->second);
			query.window_patches.erase(it);
			query.completed_window_patches.insert(task.stage);
		}
		const auto &exchange = query.exchanges.Get(task.stage);
		collected = ApplyWindowPatch(*collected, exchange.types, exchange.window_patch, patch,
		                             BufferManager::GetBufferManager(query.db));
		PublishMaterializedAndFinish();
		return true;
	}

	bool TryProcessHaloRequests() {
		vector<WindowHaloRangeSliceRequest> requests;
		{
			std::lock_guard<std::mutex> guard(query.lock);
			if (query.stopping || query.failed) {
				throw InterruptException();
			}
			const auto it = query.window_halo_requests.find(task.stage);
			if (it == query.window_halo_requests.end()) {
				query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
				return false;
			}
			requests = std::move(it->second);
			query.window_halo_requests.erase(it);
			query.completed_window_halo_requests.insert(task.stage);
		}
		const auto &exchange = query.exchanges.Get(task.stage);
		auto &allocator = BufferAllocator::Get(query.db);
		auto slices = ExtractRangeHaloSlices(*connection->context, *collected, exchange.window_halo, requests,
		                                     allocator, query.message.exchange_compression);
		for (idx_t req_idx = 0; req_idx < requests.size(); req_idx++) {
			const auto &req = requests[req_idx];
			auto &chunks = slices[req_idx];
			vector<string> batch;
			idx_t batch_bytes = 0;
			for (auto &chunk : chunks) {
				if (ShouldFlushHaloBatch(batch.size(), batch_bytes, chunk.size(), MAX_HALO_SLICE_BATCH_BYTES)) {
					query.exchanges.GetLink(query.Coordinator())
					    .Send(MessageType::WINDOW_HALO_SLICE,
					          EncodeMessage(WindowHaloSliceMessage {task.stage, req.target_producer_idx, req.is_leading,
					                                                std::move(batch), /*has_more=*/true},
					                        allocator));
					batch.clear();
					batch_bytes = 0;
				}
				batch_bytes += chunk.size();
				batch.push_back(std::move(chunk));
			}
			query.exchanges.GetLink(query.Coordinator())
			    .Send(MessageType::WINDOW_HALO_SLICE,
			          EncodeMessage(WindowHaloSliceMessage {task.stage, req.target_producer_idx, req.is_leading,
			                                                std::move(batch), /*has_more=*/false},
			                        allocator));
		}
		return true;
	}

	bool TryCompleteHaloData() {
		IncomingWindowHalo halo;
		{
			std::lock_guard<std::mutex> guard(query.lock);
			if (query.stopping || query.failed) {
				throw InterruptException();
			}
			const auto it = query.window_halo_data.find(task.stage);
			if (it == query.window_halo_data.end() || !it->second.complete) {
				query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
				return false;
			}
			halo = std::move(it->second);
			query.window_halo_data.erase(it);
			query.completed_window_halos.insert(task.stage);
		}
		const auto &exchange = query.exchanges.Get(task.stage);
		collected = AssembleWindowHaloCollection(*collected, *halo.leading, *halo.trailing, exchange.types,
		                                         BufferManager::GetBufferManager(query.db));
		PublishMaterializedAndFinish();
		return true;
	}

	bool TryBeginRangeRouting() {
		vector<string> splitters;
		{
			std::lock_guard<std::mutex> guard(query.lock);
			if (query.stopping || query.failed || query.cancelled_stages.count(task.stage) > 0) {
				throw InterruptException();
			}
			const auto it = query.range_splitters.find(task.stage);
			if (it == query.range_splitters.end()) {
				query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
				return false;
			}
			splitters = std::move(it->second);
			query.range_splitters.erase(it);
		}
		const auto &exchange = query.exchanges.Get(task.stage);
		range_router =
		    make_uniq<RangeRouter>(*collected, exchange.range_keys, std::move(splitters), exchange.preserve_peers,
		                           *query.exchanges.GetOutput(task.stage), BufferAllocator::Get(query.db));
		return true;
	}

	bool TryStepRangeRouting() {
		const bool done = range_router->Step(InterruptState(weak_ptr<Task>(shared_from_this())), [this]() {
			return query.IsStopping() || query.IsStageCancelled(task.stage) || connection->context->IsInterrupted();
		});
		if (!done) {
			return false;
		}
		range_router.reset();
		collected.reset();
		const auto &output = query.exchanges.GetOutput(task.stage);
		if (output->HasFinished() && !query.IsStopping()) {
			query.exchanges.GetLink(query.Coordinator())
			    .Send(MessageType::STAGE_FINISHED,
			          EncodeMessage(StageFinishedMessage {task.stage, output->RowsSent(), output->BytesSent()}));
			metrics->RecordWorkerStageCompleted();
		}
		return true;
	}

	WorkerQuery &query;
	const StageTask &task;
	const shared_ptr<MetricsRegistry> metrics;
	Phase phase = Phase::PREPARE;
	bool stage_started = false;
	bool filter_deadline_set = false;
	std::chrono::steady_clock::time_point filter_deadline {};
	uint64_t filter_timer_id = 0;
	uint64_t stage_pump_id = 0;

	// Destruction order: result -> connection -> restored_plan (see CleanupResources).
	unique_ptr<PhysicalPlan> restored_plan;
	optional_ptr<PhysicalOperator> restored_root;
	unique_ptr<Connection> connection;
	unique_ptr<QueryResult> result;
	shared_ptr<StageWakeHandle> wake_handle;
	shared_ptr<std::atomic<bool>> stage_finished_sent;
	// Direct streaming (non-MATERIALIZED, non-spooled) input exchanges read by this stage, closed on cancel.
	vector<uint32_t> direct_input_exchanges;
	unique_ptr<ColumnDataCollection> collected;
	unique_ptr<RangeRouter> range_router;
};

//===--------------------------------------------------------------------===//
// WorkerQuery::ReplicatedDrainTask — drains replicated MATERIALIZED exchange
//===--------------------------------------------------------------------===//

class WorkerQuery::ReplicatedDrainTask : public ReschedulableTask {
public:
	ReplicatedDrainTask(WorkerQuery &query_p, uint32_t exchange_id_p)
	    : ReschedulableTask(query_p.db, query_p.producer_token, query_p.task_pump), query(query_p),
	      exchange_id(exchange_id_p), metrics(query_p.metrics) {
	}

protected:
	TaskExecutionResult Step(TaskExecutionMode mode) override {
		try {
			if (!initialized) {
				materialized = query.exchanges.GetMaterialized(exchange_id);
				{
					std::lock_guard<std::mutex> guard(query.lock);
					if (query.stopping) {
						Finish();
						return TaskExecutionResult::TASK_FINISHED;
					}
					if (!query.running) {
						query.waiting_tasks.push_back(shared_ptr_cast<Task, ReschedulableTask>(shared_from_this()));
						return TaskExecutionResult::TASK_BLOCKED;
					}
				}
				const auto &exchange = query.exchanges.Get(exchange_id);
				source = query.exchanges.OpenReplicatedSource(exchange_id);
				auto &bm = BufferManager::GetBufferManager(query.db);
				collection = make_uniq<ColumnDataCollection>(bm, exchange.types);
				collection->InitializeAppend(append_state);
				initialized = true;
			}

			const auto &exchange = query.exchanges.Get(exchange_id);
			auto &allocator = BufferAllocator::Get(query.db);
			constexpr idx_t CHUNKS_PER_SLICE = 64;
			idx_t chunks_processed = 0;

			while (!query.IsStopping()) {
				ExchangeRows rows;
				const auto pop = source.input->Pop(reader, rows, InterruptState(weak_ptr<Task>(shared_from_this())));
				if (pop == ExchangePopResult::BLOCKED) {
					return TaskExecutionResult::TASK_BLOCKED;
				}
				if (pop == ExchangePopResult::FINISHED) {
					if (source.spool) {
						SpoolInput::Position spool_pos;
						while (!query.IsStopping() && source.spool->Read(spool_pos, exchange.types, decoded)) {
							if (decoded.size() > 0) {
								collection->Append(append_state, decoded);
								metrics->AddExchangeRowsReceived(decoded.size());
							}
						}
					}
					break;
				}
				if (rows.chunk) {
					if (rows.chunk->size() > 0) {
						collection->Append(append_state, *rows.chunk);
						metrics->AddExchangeRowsReceived(rows.chunk->size());
					}
				} else {
					ChunkCodec::DecodeRows(rows.message.get(), rows.message.GetSize(), exchange.types, decoded,
					                       allocator);
					if (decoded.size() > 0) {
						collection->Append(append_state, decoded);
						metrics->AddExchangeRowsReceived(decoded.size());
					}
				}
				if (mode == TaskExecutionMode::PROCESS_PARTIAL && ++chunks_processed >= CHUNKS_PER_SLICE) {
					return TaskExecutionResult::TASK_NOT_FINISHED;
				}
			}

			append_state = ColumnDataAppendState {};
			if (!query.IsStopping()) {
				materialized->Publish(std::move(collection));
			}
			Finish();
			return TaskExecutionResult::TASK_FINISHED;
		} catch (const std::exception &ex) {
			return HandleDrainCatch([&]() { return ErrorData(ex); });
		} catch (...) {
			return HandleDrainCatch(
			    []() { return ErrorData(ExceptionType::INTERNAL, "unknown error in replicated exchange drain"); });
		}
	}

	template <class MAKE_ERROR>
	TaskExecutionResult HandleDrainCatch(MAKE_ERROR &&make_error) noexcept {
		RunNoThrowCleanup([&]() { FailDrain(make_error()); },
		                  [&]() {
			                  IgnoreExceptions([&]() { Finish(); });
			                  IgnoreExceptions([&]() { query.Abort(); });
		                  });
		return TaskExecutionResult::TASK_FINISHED;
	}

	void FailDrain(const ErrorData &error) {
		if (materialized) {
			materialized->Fail(error);
		}
		Finish();
		query.ReportError(error);
	}

	void OnFinalized() override {
		query.OnTaskFinished();
	}

private:
	void Finish() {
		if (source.input) {
			source.input->Close(reader);
			source.input.reset();
		}
		source.spool.reset();
		append_state = ColumnDataAppendState {};
		collection.reset();
	}

	WorkerQuery &query;
	const uint32_t exchange_id;
	const shared_ptr<MetricsRegistry> metrics;
	bool initialized = false;
	shared_ptr<MaterializedExchange> materialized;
	OpenExchange source;
	unique_ptr<ColumnDataCollection> collection;
	ColumnDataAppendState append_state;
	ExchangeReader reader;
	DataChunk decoded;
};

//===--------------------------------------------------------------------===//
// WorkerQuery::CoordinatorLifecycleTask — non-blocking reactor teardown driver
//===--------------------------------------------------------------------===//

class WorkerQuery::CoordinatorLifecycleTask : public ReschedulableTask {
public:
	CoordinatorLifecycleTask(shared_ptr<WorkerQuery> query_p, weak_ptr<MuxConnection> coord_conn_p,
	                         uint64_t coord_stream_id_p, std::function<void(shared_ptr<WorkerQuery>)> on_finished_p)
	    : ReschedulableTask(query_p->db, query_p->producer_token, query_p->task_pump), query(std::move(query_p)),
	      coord_conn(std::move(coord_conn_p)), coord_stream_id(coord_stream_id_p),
	      on_finished(std::move(on_finished_p)) {
	}

	// Drops strong query/callback references after TryCancelIfIdle() atomically prevented execution so no transient
	// holder can extend WorkerQuery past WorkerServer's finishing_queries / db_reaper fence.
	void DetachCancelled() noexcept {
		on_finished = nullptr;
		query.reset();
	}

protected:
	TaskExecutionResult Step(TaskExecutionMode) override {
		try {
			return StepBody();
		} catch (...) {
			// Strictly noexcept boundary: never let OOM/teardown exceptions escape into DuckDB's TaskScheduler worker
			// thread (which would std::terminate()) or skip OnFinalized() -> CompleteQuery() (deadlocking Stop()).
			CancelPeerTimer();
			IgnoreExceptions([&]() { query->exchanges.GetLink(query->Coordinator()).Close(); });
			query->InterruptRunningTasks();
			ClosePeerLinksNoThrow();
			if (HasActiveTasksOrPeers()) {
				phase = Phase::WAIT_TASKS_AND_PEERS;
				return TaskExecutionResult::TASK_BLOCKED;
			}
			query->callback_gate->CloseAndWait();
			query->stopped = true;
			bool terminate_coord = had_non_conn_error || had_stop_query;
			{
				std::lock_guard<std::mutex> guard(query->lock);
				terminate_coord = terminate_coord || query->coord_had_non_conn_error;
			}
			if (terminate_coord) {
				TerminateUnregisteredStream(coord_conn.lock(), coord_stream_id);
			}
			return TaskExecutionResult::TASK_FINISHED;
		}
	}

	TaskExecutionResult StepBody() {
		while (true) {
			switch (phase) {
			case Phase::RUNNING: {
				bool start_stop_query = false;
				bool start_disconnect = false;
				ErrorData non_conn_err;
				{
					std::lock_guard<std::mutex> guard(query->lock);
					if (query->stop_query_pending) {
						start_stop_query = true;
						stop_msg = query->stop_query_msg;
						had_stop_query = true;
					} else if (query->coord_stream_closed) {
						start_disconnect = true;
						if (query->coord_had_non_conn_error) {
							had_non_conn_error = true;
							non_conn_err = std::move(query->coord_close_error);
						}
					}
				}
				if (!start_stop_query && !start_disconnect) {
					return TaskExecutionResult::TASK_BLOCKED;
				}
				if (start_disconnect) {
					// Drain/abort any in-flight Coordinator write strictly before inspecting HasWritten(failed_seq)
					// so a dropped outbox QUERY_FAILED is reliably detected and resent via one-shot reply.
					query->exchanges.GetLink(query->Coordinator()).CloseAndWait();
				}
				if (start_disconnect && non_conn_err.HasError()) {
					uint64_t failed_seq = 0;
					{
						std::lock_guard<std::mutex> guard(query->lock);
						failed_seq = query->coord_failed_seq;
						query->failed = true;
					}
					const bool already_sent =
					    failed_seq != 0 && query->exchanges.GetLink(query->Coordinator()).HasWritten(failed_seq);
					if (already_sent) {
						sent_non_conn_failed = true;
					} else if (auto conn = coord_conn.lock()) {
						try {
							conn->SendOneShotReply(coord_stream_id, MessageType::QUERY_FAILED,
							                       EncodeMessage(QueryFailedMessage {non_conn_err}));
							sent_non_conn_failed = true;
						} catch (const std::exception &) {
						}
					}
				}
				BeginTeardown(start_stop_query && stop_msg.end_session && !stop_msg.discard_files);
				phase = Phase::WAIT_TASKS_AND_PEERS;
				break;
			}
			case Phase::WAIT_TASKS_AND_PEERS: {
				bool still_waiting = false;
				bool close_remaining_peers = false;
				{
					std::lock_guard<std::mutex> guard(query->lock);
					if (query->active_tasks > 0) {
						still_waiting = true;
					} else if (query->connected_workers > 0) {
						if (clean_peer_end && !peer_close_sent) {
							const auto now = std::chrono::steady_clock::now();
							if (now < peer_end_deadline) {
								still_waiting = true;
							} else {
								close_remaining_peers = true;
								peer_close_sent = true;
								still_waiting = true;
							}
						} else {
							still_waiting = true;
						}
					}
				}
				if (close_remaining_peers) {
					CancelPeerTimer();
					for (idx_t w = 0; w < query->Coordinator(); w++) {
						if (w != query->message.position) {
							query->exchanges.GetLink(w).Close();
						}
					}
				}
				if (still_waiting) {
					return TaskExecutionResult::TASK_BLOCKED;
				}
				CancelPeerTimer();
				FinishTeardown();
				if (had_stop_query) {
					phase = Phase::WAIT_COORD_CLOSE;
					break;
				}
				return TaskExecutionResult::TASK_FINISHED;
			}
			case Phase::WAIT_COORD_CLOSE: {
				bool closed_now = false;
				{
					std::lock_guard<std::mutex> guard(query->lock);
					closed_now = query->coord_stream_closed;
				}
				if (!closed_now) {
					return TaskExecutionResult::TASK_BLOCKED;
				}
				return TaskExecutionResult::TASK_FINISHED;
			}
			}
		}
	}

	void OnFinalized() override {
		CompleteQuery();
	}

private:
	enum class Phase : uint8_t { RUNNING, WAIT_TASKS_AND_PEERS, WAIT_COORD_CLOSE };

	void CancelPeerTimer() noexcept {
		if (peer_timer_id != 0) {
			const uint64_t id = peer_timer_id;
			peer_timer_id = 0;
			if (auto r = query->reactor.lock()) {
				IgnoreExceptions([&]() { r->CancelTimer(id); });
			}
		}
	}

	bool HasActiveTasksOrPeers() const noexcept {
		std::lock_guard<std::mutex> guard(query->lock);
		return query->active_tasks > 0 || query->connected_workers > 0;
	}

	void ClosePeerLinksNoThrow() noexcept {
		peer_close_sent = true;
		for (idx_t w = 0; w < query->Coordinator(); w++) {
			if (w != query->message.position) {
				IgnoreExceptions([&]() { query->exchanges.GetLink(w).Close(); });
			}
		}
	}

	void BeginTeardown(bool allow_peer_end_session) {
		{
			std::lock_guard<std::mutex> guard(query->lock);
			clean_peer_end = allow_peer_end_session && !query->failed && query->received_stop_query;
		}
		query->InterruptRunningTasks();
		if (clean_peer_end) {
			peer_end_deadline =
			    std::chrono::steady_clock::now() + std::chrono::milliseconds(PEER_SESSION_END_TIMEOUT_MS);
			for (idx_t w = 0; w < query->Coordinator(); w++) {
				if (w != query->message.position) {
					query->exchanges.GetLink(w).EndSession();
				}
			}
			weak_ptr<Task> weak_self = shared_from_this();
			if (auto r = query->reactor.lock()) {
				peer_timer_id = r->ScheduleTimer(peer_end_deadline, [weak_self]() {
					if (auto t = weak_self.lock()) {
						t->Reschedule();
					}
				});
			}
		} else {
			ClosePeerLinksNoThrow();
		}
	}

	void FinishTeardown() {
		vector<shared_ptr<ClientContext>> old_contexts;
		{
			std::lock_guard<std::mutex> guard(query->lock);
			query->window_halo_data.clear();
			query->completed_window_halos.clear();
			query->completed_window_patches.clear();
			query->completed_window_halo_requests.clear();
			query->adaptive_gates.clear();
			query->stage_contexts.clear();
			query->waiting_tasks.clear();
			query->all_tasks.clear();
			old_contexts = std::move(query->contexts);
			query->contexts.clear();
		}
		// Destroy ClientContexts outside WorkerQuery::lock so ~ClientContext() cannot invert lock order.
		old_contexts.clear();
		// Fence any in-flight IoReactor peer stream callbacks before WorkerQuery can be destroyed.
		query->callback_gate->CloseAndWait();

		auto &coord_link = query->exchanges.GetLink(query->Coordinator());
		if (had_stop_query) {
			if (stop_msg.discard_files) {
				query->DiscardFiles();
			}
			query->stopped = true;
			bool clean = false;
			{
				std::lock_guard<std::mutex> guard(query->lock);
				clean = !query->failed;
			}
			// On multiplexed streams (coord_stream_id != 0), keep using `coord_link` whenever Coordinator requested a
			// clean session end even if a late stage error set `query->failed`: queued QUERY_FAILED flushes FIFO ahead
			// of QUERY_STOPPED and both sides complete SESSION_END in <1ms without stalling STOP_TIMEOUT_MS.
			if (!stop_msg.discard_files && stop_msg.end_session && (clean || coord_stream_id != 0)) {
				try {
					coord_link.SendAndEndSession(MessageType::QUERY_STOPPED);
				} catch (const std::exception &) {
					coord_link.Close();
				}
			} else {
				// Cleanly detach the stream so neither side leaks a stream entry or injects a spurious abort
				// SESSION_END, then flush QUERY_STOPPED via one-shot reply (closing after write for stream_id == 0).
				coord_link.Close(/*clean=*/true);
				if (auto conn = coord_conn.lock()) {
					try {
						conn->SendOneShotReply(coord_stream_id, MessageType::QUERY_STOPPED, nullptr,
						                       /*close_after_write=*/coord_stream_id == 0);
					} catch (const std::exception &) {
						IgnoreExceptions([&]() { conn->RequestClose(); });
					}
				}
			}
		} else {
			if (query->HasIncompleteCopy(coord_link)) {
				query->DiscardFiles();
			}
			query->stopped = true;
			bool need_non_conn_reply = had_non_conn_error;
			{
				std::lock_guard<std::mutex> guard(query->lock);
				need_non_conn_reply = need_non_conn_reply || query->coord_had_non_conn_error;
			}
			if (need_non_conn_reply) {
				if (auto conn = coord_conn.lock()) {
					if (sent_non_conn_failed) {
						try {
							conn->SendOneShotReply(coord_stream_id, MessageType::QUERY_STOPPED, nullptr,
							                       /*close_after_write=*/coord_stream_id == 0);
						} catch (const std::exception &) {
							IgnoreExceptions([&]() { conn->RequestClose(); });
						}
					} else {
						// Never emit bare QUERY_STOPPED without QUERY_FAILED (Coordinator would hang waiting for an
						// error); terminate the stream directly so Coordinator fails cleanly.
						TerminateUnregisteredStream(conn, coord_stream_id);
					}
				}
			}
		}
	}

	void CompleteQuery() {
		CancelPeerTimer();
		query->UnregisterQueryPump();
		auto cb = std::move(on_finished);
		{
			std::lock_guard<std::mutex> guard(query->lock);
			query->lifecycle_task.reset();
		}
		query->changed.notify_all();
		// Hand the lifecycle's final shared_ptr<WorkerQuery> to `cb` so WorkerServer erases the map entry and resets
		// both references outside server_state->lock while `finishing_queries > 0` fences db_reaper->Stop().
		auto finished_query = std::move(query);
		if (cb) {
			cb(std::move(finished_query));
		}
	}

	shared_ptr<WorkerQuery> query;
	weak_ptr<MuxConnection> coord_conn;
	uint64_t coord_stream_id = 0;
	std::function<void(shared_ptr<WorkerQuery>)> on_finished;
	Phase phase = Phase::RUNNING;
	bool had_stop_query = false;
	StopQueryMessage stop_msg;
	bool had_non_conn_error = false;
	bool sent_non_conn_failed = false;
	bool clean_peer_end = false;
	bool peer_close_sent = false;
	std::chrono::steady_clock::time_point peer_end_deadline {};
	uint64_t peer_timer_id = 0;
};

//===--------------------------------------------------------------------===//
// WorkerQuery
//===--------------------------------------------------------------------===//

WorkerQuery::WorkerQuery(DatabaseInstance &db_p, const TransportSettings &settings_p, StartQueryMessage message_p,
                         WorkerRuntimeServices services)
    : db(db_p), weak_db(db_p.shared_from_this()),
      pinned_db_guard(std::move(services.pinned_db), std::move(services.db_reaper)), settings(settings_p),
      message(std::move(message_p)), reactor(services.reactor ? services.reactor : IoReactor::Get(db_p)),
      task_pump(services.task_pump ? services.task_pump : WorkerTaskPump::Get(db_p)),
      mux(services.mux ? services.mux : PeerMultiplexer::Get(db_p)),
      metrics(services.metrics ? std::move(services.metrics) : MetricsRegistry::Get(db_p)),
      callback_gate(make_shared_ptr<CallbackGate>()),
      producer_token(shared_ptr<ProducerToken>(TaskScheduler::GetScheduler(db_p).CreateProducer().release())),
      spool_session(MaybeCreateWorkerSpoolSession(db, settings, message)),
      exchanges(db, message.position, message.workers.size() + 1, message.exchanges, message.exchange_credit_bytes,
                message.spool_directory,
                spool_session ? optional_ptr<FileSystem>(spool_session->GetFileSystem()) : nullptr,
                message.exchange_compression, nullptr, metrics) {
	for (const auto &filter : message.filters) {
		if (std::any_of(message.tasks.begin(), message.tasks.end(),
		                [&](const StageTask &task) { return filter.IsFor(task.stage); })) {
			expected_filter_ids.insert(filter.id);
		}
	}
}

WorkerQuery::~WorkerQuery() {
	Stop();
	UnregisterQueryPump();
}

void WorkerQuery::WakePump() {
	if (auto active_pump = task_pump.lock()) {
		active_pump->WakeIfNeeded();
	}
}

void WorkerQuery::UnregisterQueryPump() {
	uint64_t id = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		id = pump_producer_id;
		pump_producer_id = 0;
	}
	if (id != 0) {
		if (auto active_pump = task_pump.lock()) {
			active_pump->UnregisterProducer(id);
		}
	}
}

vector<shared_ptr<ReschedulableTask>> WorkerQuery::PrepareStageTasks() {
	vector<shared_ptr<ReschedulableTask>> to_launch;
	to_launch.reserve(message.tasks.size() + message.exchanges.size());
	for (const auto &task : message.tasks) {
		to_launch.push_back(make_shared_ptr<StageRunner>(*this, task));
	}
	for (const auto &exchange : message.exchanges) {
		if (exchange.kind == ExchangeKind::MATERIALIZED && exchange.replicated &&
		    std::find(exchange.consumers.begin(), exchange.consumers.end(), message.position) !=
		        exchange.consumers.end()) {
			to_launch.push_back(make_shared_ptr<ReplicatedDrainTask>(*this, exchange.id));
		}
	}
	return to_launch;
}

void WorkerQuery::SchedulePreparedTasks(vector<shared_ptr<ReschedulableTask>> &to_launch, idx_t &scheduled) {
	if (message.tasks.empty()) {
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_READY);
	}
	for (auto &t : to_launch) {
		{
			std::lock_guard<std::mutex> guard(lock);
			active_tasks++;
			all_tasks.push_back(t);
		}
		try {
			t->ScheduleOrWake();
			scheduled++;
		} catch (...) {
			if (t->TryCancelIfIdle()) {
				std::lock_guard<std::mutex> guard(lock);
				if (active_tasks > 0) {
					active_tasks--;
				}
				if (!all_tasks.empty() && all_tasks.back() == t) {
					all_tasks.pop_back();
				}
			} else {
				// Concurrent InterruptRunningTasks() already scheduled `t`; keep it accounted in
				// active_tasks/all_tasks.
				scheduled++;
			}
			throw;
		}
	}
}

void WorkerQuery::LaunchStageTasks() {
	auto to_launch = PrepareStageTasks();
	{
		std::lock_guard<std::mutex> guard(lock);
		all_tasks.reserve(to_launch.size());
	}
	if (pump_producer_id == 0) {
		if (auto active_pump = task_pump.lock()) {
			const uint64_t id = active_pump->RegisterProducer(*producer_token, /*is_stage=*/false);
			std::lock_guard<std::mutex> guard(lock);
			pump_producer_id = id;
		}
	}
	idx_t scheduled = 0;
	SchedulePreparedTasks(to_launch, scheduled);
}

void WorkerQuery::WakeTasks(vector<shared_ptr<ReschedulableTask>> &tasks) {
	for (auto &t : tasks) {
		if (t) {
			t->ScheduleOrWake();
		}
	}
}

void WorkerQuery::WakeAllWaitingTasks() {
	vector<shared_ptr<ReschedulableTask>> to_wake;
	{
		std::lock_guard<std::mutex> guard(lock);
		to_wake.swap(waiting_tasks);
	}
	WakeTasks(to_wake);
}

void WorkerQuery::OnTaskFinished() {
	shared_ptr<CoordinatorLifecycleTask> lc;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (active_tasks > 0) {
			active_tasks--;
		}
		if (active_tasks == 0 && (stopping || coord_stream_closed || stop_query_pending)) {
			lc = lifecycle_task;
		}
		changed.notify_all();
	}
	if (lc) {
		IgnoreExceptions([&]() { lc->ScheduleOrWake(); });
	}
}

void WorkerQuery::OnPeerStreamClosed() noexcept {
	shared_ptr<CoordinatorLifecycleTask> lc;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (connected_workers > 0) {
			connected_workers--;
		}
		if (connected_workers == 0 && (stopping || coord_stream_closed || stop_query_pending)) {
			lc = lifecycle_task;
		}
		changed.notify_all();
	}
	if (lc) {
		IgnoreExceptions([&]() { lc->ScheduleOrWake(); });
	}
}

void WorkerQuery::ReportPeerLostNoThrow(const ErrorData &err, bool is_join, bool connected_before_close,
                                        const ErrorData &prior_lost_error,
                                        const shared_ptr<PeerMultiplexer> &active_mux, const string &peer_ep) noexcept {
	try {
		ErrorData report = err;
		if (err.Type() == ExceptionType::CONNECTION) {
			if (prior_lost_error.HasError() && !connected_before_close) {
				report = prior_lost_error;
			} else {
				string reason = err.RawMessage();
				if (!StringUtil::Contains(reason, peer_ep)) {
					reason = is_join
					             ? ("the connection to " + peer_ep + " failed while joining the query (" + reason + ")")
					             : ("the connection to " + peer_ep + " failed (" + reason + ")");
				}
				report = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "", reason);
			}
		}
		const bool query_stopping = IsStopping();
		ReportError(report);
		if (!query_stopping && active_mux) {
			active_mux->Invalidate(peer_ep);
		}
	} catch (...) {
		IgnoreExceptions([&]() { Abort(); });
	}
}

bool WorkerQuery::StartCoordinatorStream(const shared_ptr<WorkerQuery> &self, shared_ptr<MuxStreamHandle> stream,
                                         std::function<void(shared_ptr<WorkerQuery>)> on_finished) {
	// Pre-allocate lifecycle, stage tasks, callback wrappers, and `all_tasks` capacity strictly BEFORE registering
	// WorkerTaskPump or installing strong callback cycles so any allocation failure leaves zero leaked cycles, pump
	// entries, or tasks.
	auto lc = make_shared_ptr<CoordinatorLifecycleTask>(self, stream->Connection(), stream->StreamId(),
	                                                    std::move(on_finished));
	auto to_launch = PrepareStageTasks();
	MuxStreamHandle::message_cb_t on_msg = [self](MessageType type, AllocatedData payload) {
		try {
			self->HandleCoordinatorMessage(type, std::move(payload), /*reactor_mode=*/true);
		} catch (const std::exception &ex) {
			self->ReportError(ErrorData(ex));
		}
	};
	MuxStreamHandle::close_cb_t on_closed = [self](const MuxStreamCloseInfo &info) {
		shared_ptr<CoordinatorLifecycleTask> wake_lc;
		bool interrupt_now = false;
		{
			std::lock_guard<std::mutex> guard(self->lock);
			self->coord_stream_closed = true;
			self->coord_had_non_conn_error = info.error.HasError() && info.error.Type() != ExceptionType::CONNECTION;
			IgnoreExceptions([&]() { self->coord_close_error = info.error; });
			interrupt_now = !self->received_stop_query;
			wake_lc = self->lifecycle_task;
		}
		if (interrupt_now) {
			// Interrupt busy PipelineTasks immediately so single-thread / low-thread Workers never starve
			// CoordinatorLifecycleTask behind a CPU-bound stage.
			self->InterruptRunningTasks();
		}
		self->changed.notify_all();
		if (wake_lc) {
			IgnoreExceptions([&]() { wake_lc->ScheduleOrWake(); });
		}
	};
	{
		std::lock_guard<std::mutex> guard(lock);
		all_tasks.reserve(to_launch.size());
	}
	if (pump_producer_id == 0) {
		if (auto active_pump = task_pump.lock()) {
			const uint64_t id = active_pump->RegisterProducer(*producer_token, /*is_stage=*/false);
			std::lock_guard<std::mutex> guard(lock);
			pump_producer_id = id;
		}
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		lifecycle_task = lc;
	}
	auto rollback_unscheduled = [&](bool close_link) noexcept {
		{
			std::lock_guard<std::mutex> guard(lock);
			lifecycle_task.reset();
		}
		lc->DetachCancelled();
		if (close_link) {
			IgnoreExceptions([&]() { exchanges.GetLink(Coordinator()).Close(/*clean=*/true); });
		}
		UnregisterQueryPump();
	};
	if (!exchanges.GetLink(Coordinator()).AttachMux(stream)) {
		{
			std::lock_guard<std::mutex> guard(lock);
			coord_stream_closed = true;
		}
		changed.notify_all();
		try {
			lc->ScheduleOrWake();
		} catch (...) {
			if (lc->TryCancelIfIdle()) {
				rollback_unscheduled(/*close_link=*/false);
				throw;
			}
			// Concurrent Abort() already scheduled `lc`; leave teardown exclusively to `lc`.
			return false;
		}
		return false;
	}
	idx_t scheduled = 0;
	try {
		SchedulePreparedTasks(to_launch, scheduled);
	} catch (const std::exception &ex) {
		if (scheduled == 0 && lc->TryCancelIfIdle()) {
			rollback_unscheduled(/*close_link=*/true);
			throw;
		}
		// Some stage tasks (or `lc` itself) are already live on TaskScheduler: hand teardown to
		// CoordinatorLifecycleTask (which drains tasks and invokes on_finished) without installing stream callbacks.
		ErrorData err;
		IgnoreExceptions([&]() { err = ErrorData(ex); });
		const bool has_err = err.HasError();
		{
			std::lock_guard<std::mutex> guard(lock);
			coord_stream_closed = true;
			stopping = true;
			// Closing the unregistered Coordinator link below discards any queued QUERY_FAILED in its outbox.
			coord_failed_seq = 0;
			if (has_err) {
				coord_close_error = std::move(err);
				coord_had_non_conn_error = true;
			}
		}
		IgnoreExceptions([&]() { exchanges.GetLink(Coordinator()).Close(/*clean=*/true); });
		InterruptRunningTasks();
		changed.notify_all();
		try {
			lc->ScheduleOrWake();
		} catch (...) {
			bool idle_now = false;
			{
				std::lock_guard<std::mutex> guard(lock);
				idle_now = active_tasks == 0 && connected_workers == 0;
			}
			if (idle_now && lc->TryCancelIfIdle()) {
				rollback_unscheduled(/*close_link=*/false);
				throw;
			}
		}
		if (!has_err) {
			// ErrorData(ex) failed under OOM, so FinishTeardown() has no error to send; terminate the unregistered
			// Coordinator stream directly (strictly noexcept) so Coordinator fails fast instead of waiting 15s.
			TerminateUnregisteredStream(stream->Connection(), stream->StreamId());
		}
		return false;
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		coord_stream_ready = true;
	}
	// Install pre-constructed callbacks strictly on the success path (noexcept moves) so no early return or throw can
	// ever leave a strong `Link::mux -> stream -> on_msg/on_closed -> WorkerQuery` cycle on an unregistered stream.
	stream->SetCallbacks(std::move(on_msg), std::move(on_closed));
	return true;
}

bool WorkerQuery::AttachPeerStream(idx_t worker, shared_ptr<MuxStreamHandle> stream) {
	if (worker >= Coordinator() || worker == message.position) {
		return false;
	}
	// Pre-construct peer_ep and both std::function callbacks BEFORE incrementing connected_workers so OOM can never
	// leave an unclosed connected_workers slot behind and SetCallbacks() is strictly noexcept.
	const string peer_ep = message.workers[worker];
	const auto gate = callback_gate;
	MuxStreamHandle::message_cb_t on_msg = [this, gate, worker](MessageType type, AllocatedData payload) {
		CallbackGate::Guard guard(gate);
		if (!guard.active) {
			return;
		}
		try {
			exchanges.HandleMessage(worker, type, std::move(payload));
		} catch (const std::exception &ex) {
			ReportError(ErrorData(ex));
		}
		WakePump();
	};
	MuxStreamHandle::close_cb_t on_closed = [this, gate, peer_ep](const MuxStreamCloseInfo &info) {
		CallbackGate::Guard guard(gate);
		if (!guard.active) {
			return;
		}
		PeerCloseGuard close_guard {*this};
		if (info.error.HasError()) {
			ReportPeerLostNoThrow(info.error, /*is_join=*/false, info.connected_before_close, ErrorData(), nullptr,
			                      peer_ep);
		}
	};
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!coord_stream_ready || stopping || !joined_workers.insert(worker).second) {
			return false;
		}
		connected_workers++;
	}
	// AttachMux runs on the reactor thread before `stream` is inserted into MuxConnection::streams, so checking
	// AttachMux before installing callbacks guarantees OnPeerStreamClosed() runs exactly once on failure or throw.
	bool attached = false;
	try {
		attached = exchanges.GetLink(worker).AttachMux(stream);
	} catch (...) {
		OnPeerStreamClosed();
		throw;
	}
	if (!attached) {
		OnPeerStreamClosed();
		return false;
	}
	stream->SetCallbacks(std::move(on_msg), std::move(on_closed));
	return true;
}

unique_ptr<TcpStream> WorkerQuery::ServeCoordinator(unique_ptr<TcpStream> connection) {
	LaunchStageTasks();
	auto &link = exchanges.GetLink(Coordinator());
	unique_ptr<TcpStream> reusable;
	try {
		link.Run(
		    std::move(connection),
		    [this](MessageType type, AllocatedData payload) {
			    try {
				    HandleCoordinatorMessage(type, std::move(payload), /*reactor_mode=*/false);
			    } catch (const std::exception &ex) {
				    // Stays until the Coordinator stops the query. Otherwise the other Workers would report that they
				    // have lost this one, maybe before its error arrives.
				    ReportError(ErrorData(ex));
			    }
		    },
		    &reusable);
	} catch (const std::exception &ex) {
		reusable.reset();
		const ErrorData error(ex);
		// Without a connection, there is nobody to tell. If STOP_QUERY already ran, its discard_files decision and
		// QUERY_STOPPED reply are final, so only flush the already-queued QUERY_STOPPED before returning.
		if (error.Type() != ExceptionType::CONNECTION) {
			if (received_stop_query) {
				link.Flush();
				link.CloseAndWait();
			} else {
				// The Coordinator would take a Worker that just leaves for lost, and not use it for the next queries.
				ReportError(error);
				link.Flush();
				Stop();
				link.Flush();
				if (HasIncompleteCopy(link)) {
					DiscardFiles();
				}
				stopped = true;
				link.Send(MessageType::QUERY_STOPPED);
				link.Flush();
			}
		}
	}
	if (!received_stop_query) {
		reusable.reset();
		// Close the Coordinator link and wait for any in-flight write to settle before Stop(), so racing
		// ExchangeOutput::Finish() calls cannot enqueue EXCHANGE_END onto a dead link and written_seq is final.
		link.CloseAndWait();
	}
	Stop();
	// If the connection broke without STOP_QUERY, the statement may have succeeded only if every COPY report finished
	// and its EXCHANGE_END frame was written to the Coordinator link.
	if (!received_stop_query && HasIncompleteCopy(link)) {
		DiscardFiles();
	}
	stopped = true;
	UnregisterQueryPump();
	return reusable;
}

void WorkerQuery::HandleCoordinatorMessage(MessageType type, AllocatedData payload, bool reactor_mode) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (received_stop_query) {
			return;
		}
	}
	switch (type) {
	case MessageType::RUN_QUERY:
		ConnectToWorkers();
		{
			std::lock_guard<std::mutex> guard(lock);
			running = true;
		}
		changed.notify_all();
		WakeAllWaitingTasks();
		break;
	case MessageType::RUNTIME_FILTER: {
		auto received = DecodeMessage<RuntimeFilterMessage>(payload, db);
		if (expected_filter_ids.count(received.id) == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected runtime filter id");
		}
		shared_ptr<const JoinKeyFilter> keys = std::move(received.filter);
		vector<shared_ptr<LateJoinKeyFilter>> to_activate;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!filters.emplace(received.id, keys).second) {
				break;
			}
			const auto late = late_filters.find(received.id);
			if (late != late_filters.end()) {
				to_activate = std::move(late->second);
				late_filters.erase(late);
			}
		}
		changed.notify_all();
		WakeAllWaitingTasks();
		for (const auto &slot : to_activate) {
			slot->Activate(keys);
		}
		break;
	}
	case MessageType::RANGE_SPLITTERS: {
		auto received = DecodeMessage<RangeSplittersMessage>(payload, db);
		const auto &exchange = exchanges.Get(received.exchange);
		if (exchange.kind != ExchangeKind::RANGE ||
		    !AreValidRangeSplitters(received.splitters, exchange.consumers.size(), exchange.preserve_peers)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "invalid range splitters for exchange");
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!range_splitters.emplace(received.exchange, std::move(received.splitters)).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate range splitters for exchange");
			}
		}
		changed.notify_all();
		WakeAllWaitingTasks();
		break;
	}
	case MessageType::WINDOW_PATCH: {
		auto received = DecodeMessage<WindowPatchMessage>(payload, db);
		const auto &exchange = exchanges.Get(received.stage);
		if (!exchange.window_patch.enabled) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected window patch for stage");
		}
		try {
			received.patch.Validate(exchange.window_patch);
		} catch (const std::exception &ex) {
			ThrowMalformedMessage(ex);
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (completed_window_patches.count(received.stage) > 0 ||
			    !window_patches.emplace(received.stage, std::move(received.patch)).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window patch for stage");
			}
		}
		changed.notify_all();
		WakeAllWaitingTasks();
		break;
	}
	case MessageType::WINDOW_HALO_REQUEST: {
		auto received = DecodeMessage<WindowHaloRequestMessage>(payload, db);
		const auto &exchange = exchanges.Get(received.stage);
		if (!exchange.window_halo.enabled || !exchange.window_halo.has_range_halo) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected window halo request for stage");
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (completed_window_halo_requests.count(received.stage) > 0 ||
			    !window_halo_requests.emplace(received.stage, std::move(received.requests)).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo request for stage");
			}
		}
		changed.notify_all();
		WakeAllWaitingTasks();
		break;
	}
	case MessageType::WINDOW_HALO_DATA: {
		auto received = DecodeMessage<WindowHaloDataMessage>(payload, db);
		payload.Reset();
		const auto &exchange = exchanges.Get(received.stage);
		if (!exchange.window_halo.enabled) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected window halo data for stage");
		}
		auto &bm = BufferManager::GetBufferManager(db);
		const idx_t frame_chunks = received.delivery.leading_chunks.size() + received.delivery.trailing_chunks.size();
		const idx_t frame_bytes =
		    SumHaloChunkBytes(received.delivery.leading_chunks) + SumHaloChunkBytes(received.delivery.trailing_chunks);
		const idx_t max_bytes = MinValue<idx_t>(bm.GetMaxMemory(), MAX_HALO_TOTAL_BYTES);
		{
			std::lock_guard<std::mutex> guard(lock);
			if (completed_window_halos.count(received.stage) > 0) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo data for stage");
			}
			auto &entry = window_halo_data[received.stage];
			if (entry.complete) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo data for stage");
			}
			if (ExceedsHaloQuota(entry.received_chunks, frame_chunks, entry.received_bytes, frame_bytes, max_bytes)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
				                    "accumulated window halo data exceeds limit");
			}
			entry.received_chunks += frame_chunks;
			entry.received_bytes += frame_bytes;
		}
		auto &allocator = bm.GetBufferAllocator();
		auto stream_append = [&](vector<string> &raw_chunks, bool is_leading) {
			for (auto &bytes : raw_chunks) {
				DataChunk decoded;
				ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(),
				                       exchange.window_halo.input_types, decoded, allocator);
				bytes.clear();
				bytes.shrink_to_fit();
				std::lock_guard<std::mutex> guard(lock);
				auto &entry = window_halo_data[received.stage];
				AppendHaloChunk(decoded, exchange.window_halo.input_types, bm,
				                is_leading ? entry.leading : entry.trailing,
				                is_leading ? entry.leading_append : entry.trailing_append);
			}
		};
		stream_append(received.delivery.leading_chunks, /*is_leading=*/true);
		stream_append(received.delivery.trailing_chunks, /*is_leading=*/false);
		bool notify = false;
		if (!received.has_more) {
			std::lock_guard<std::mutex> guard(lock);
			auto &entry = window_halo_data[received.stage];
			entry.leading_append = ColumnDataAppendState {};
			entry.trailing_append = ColumnDataAppendState {};
			if (!entry.leading) {
				entry.leading = make_uniq<ColumnDataCollection>(bm, exchange.window_halo.input_types);
			}
			if (!entry.trailing) {
				entry.trailing = make_uniq<ColumnDataCollection>(bm, exchange.window_halo.input_types);
			}
			entry.complete = true;
			notify = true;
		}
		if (notify) {
			changed.notify_all();
			WakeAllWaitingTasks();
		}
		break;
	}
	case MessageType::CANCEL_STAGE: {
		const auto cancel = DecodeMessage<CancelStageMessage>(payload);
		const auto &exchange = exchanges.Get(cancel.stage);
		const bool assigned_task = std::any_of(message.tasks.begin(), message.tasks.end(),
		                                       [&](const StageTask &task) { return task.stage == cancel.stage; });
		if (!assigned_task || (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected CANCEL_STAGE for non-cancellable or unassigned stage");
		}
		shared_ptr<ClientContext> ctx_to_interrupt;
		shared_ptr<AdaptiveRouteGate> gate_to_cancel;
		vector<shared_ptr<ReschedulableTask>> to_wake;
		{
			std::lock_guard<std::mutex> guard(lock);
			cancelled_stages.insert(cancel.stage);
			const auto ctx_it = stage_contexts.find(cancel.stage);
			if (ctx_it != stage_contexts.end()) {
				ctx_to_interrupt = ctx_it->second;
			}
			if (exchange.adaptive_role != AdaptiveRole::NONE) {
				const auto gate_it = adaptive_gates.find(exchange.adaptive_pair_id);
				if (gate_it != adaptive_gates.end()) {
					gate_to_cancel = gate_it->second;
				}
			}
			to_wake = all_tasks;
		}
		changed.notify_all();
		if (ctx_to_interrupt) {
			ctx_to_interrupt->Interrupt();
		}
		if (gate_to_cancel) {
			gate_to_cancel->Cancel();
		}
		if (exchange.kind != ExchangeKind::MATERIALIZED || exchange.replicated) {
			exchanges.GetOutput(cancel.stage)->WakeBlockedProducers();
		}
		WakeTasks(to_wake);
		break;
	}
	case MessageType::ADAPTIVE_ROUTE: {
		auto route = DecodeMessage<AdaptiveRouteMessage>(payload);
		const bool valid_pair =
		    std::any_of(message.exchanges.begin(), message.exchanges.end(), [&](const Exchange &ex) {
			    return ex.adaptive_role != AdaptiveRole::NONE && ex.adaptive_pair_id == route.pair_id &&
			           std::find(ex.producers.begin(), ex.producers.end(), message.position) != ex.producers.end();
		    });
		if (!valid_pair) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected ADAPTIVE_ROUTE for unknown or unowned join pair");
		}
		const auto gate = GetOrCreateAdaptiveGate(route.pair_id);
		if (!gate->SetDecision(route.mode, std::move(route.hot_hashes))) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate ADAPTIVE_ROUTE for join pair");
		}
		break;
	}
	case MessageType::STOP_QUERY: {
		const auto stop = DecodeMessage<StopQueryMessage>(payload);
		if (reactor_mode) {
			// Interrupt busy stage pipelines immediately (non-blocking) so low-thread Workers cannot starve
			// CoordinatorLifecycleTask, then offload blocking teardown/DiscardFiles onto TaskScheduler.
			shared_ptr<CoordinatorLifecycleTask> wake_lc;
			{
				std::lock_guard<std::mutex> guard(lock);
				received_stop_query = true;
				stopping = true;
				stop_query_pending = true;
				stop_query_msg = stop;
				wake_lc = lifecycle_task;
			}
			InterruptRunningTasks();
			if (wake_lc) {
				wake_lc->ScheduleOrWake();
			}
			break;
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			received_stop_query = true;
			stopping = true;
		}
		Stop(/*allow_peer_end_session=*/stop.end_session && !stop.discard_files);
		if (stop.discard_files) {
			DiscardFiles();
		}
		stopped = true;
		auto &coord_link = exchanges.GetLink(Coordinator());
		bool clean = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			clean = !failed;
		}
		if (clean && !stop.discard_files && stop.end_session) {
			coord_link.SendAndEndSession(MessageType::QUERY_STOPPED);
		} else {
			coord_link.Send(MessageType::QUERY_STOPPED);
		}
		break;
	}
	default:
		exchanges.HandleMessage(Coordinator(), type, std::move(payload));
	}
	WakePump();
}

bool WorkerQuery::IsStopping() const {
	std::lock_guard<std::mutex> guard(lock);
	return stopping;
}

bool WorkerQuery::IsStageCancelled(uint32_t stage) const {
	std::lock_guard<std::mutex> guard(lock);
	return cancelled_stages.count(stage) > 0;
}

shared_ptr<AdaptiveRouteGate> WorkerQuery::GetOrCreateAdaptiveGate(uint32_t pair_id) {
	std::lock_guard<std::mutex> guard(lock);
	auto &slot = adaptive_gates[pair_id];
	if (!slot) {
		slot = make_shared_ptr<AdaptiveRouteGate>();
		if (stopping) {
			slot->Cancel();
		}
	}
	return slot;
}

void WorkerQuery::OpenPeerMuxStream(idx_t worker, idx_t attempt, const shared_ptr<const MemoryStream> &join_msg,
                                    const ErrorData &prior_lost_error) {
	auto peer_mux = mux.lock();
	auto weak_mux = mux;
	auto peer_metrics = metrics;
	const auto gate = callback_gate;

	PeerCloseGuard open_close_guard {*this};
	shared_ptr<MuxStreamHandle> stream;
	try {
		const string peer_ep = message.workers[worker];
		auto received_any = make_shared_ptr<std::atomic<bool>>(false);
		if (!peer_mux) {
			throw ConnectionException("multiplexer is closed");
		}
		stream = peer_mux->OpenStream(
		    peer_ep, settings, BufferAllocator::Get(db), Link::DEFAULT_TIMEOUT_MS,
		    [this, gate, worker, received_any](MessageType type, AllocatedData payload) {
			    CallbackGate::Guard guard(gate);
			    if (!guard.active) {
				    return;
			    }
			    received_any->store(true, std::memory_order_relaxed);
			    try {
				    exchanges.HandleMessage(worker, type, std::move(payload));
			    } catch (const std::exception &ex) {
				    ReportError(ErrorData(ex));
			    }
			    WakePump();
		    },
		    [this, gate, worker, attempt, join_msg, prior_lost_error, peer_ep, weak_mux,
		     received_any](const MuxStreamCloseInfo &info) {
			    CallbackGate::Guard guard(gate);
			    if (!guard.active) {
				    return;
			    }
			    PeerCloseGuard close_guard {*this};
			    const bool got_any = received_any->load(std::memory_order_relaxed);

			    // If a reused persistent channel closed before any frame arrived and no outgoing frames were sent,
			    // retry once on a fresh TCP/mTLS connection.
			    if (attempt == 0 && info.reused_connection && !got_any && info.error.HasError() &&
			        info.error.Type() == ExceptionType::CONNECTION && info.connected_before_close && !IsStopping() &&
			        exchanges.GetLink(worker).ResetIfUnused() && !IsStopping()) {
				    try {
					    string reason = info.error.RawMessage();
					    if (!StringUtil::Contains(reason, peer_ep)) {
						    reason = "the connection to " + peer_ep + " failed (" + reason + ")";
					    }
					    ErrorData retry_err = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "", reason);
					    // Hand ownership of the peer slot strictly to the retry attempt before calling
					    // OpenPeerMuxStream.
					    close_guard.Dismiss();
					    OpenPeerMuxStream(worker, 1, join_msg, retry_err);
					    return;
				    } catch (...) {
					    // Fall through under OOM: close_guard remains armed and aborts cleanly below.
					    IgnoreExceptions([&]() { Abort(); });
					    return;
				    }
			    }
			    if (info.error.HasError()) {
				    // ConnectToWorkers runs strictly after RUN_QUERY (every peer already admitted START_QUERY and
				    // replied QUERY_READY), so a peer refusing JOIN_QUERY died mid-query: report WORKER_LOST so the
				    // Coordinator never blacklists this healthy reporting Worker.
				    ReportPeerLostNoThrow(info.error, /*is_join=*/true, info.connected_before_close, prior_lost_error,
				                          weak_mux.lock(), peer_ep);
			    }
		    },
		    /*allow_reuse=*/attempt == 0, MessageType::JOIN_QUERY, join_msg, /*send_initial=*/true, peer_metrics.get(),
		    PEER_END_GRACE_MS);
		// OpenStream registered `stream` with `on_closed`, which now owns the single OnPeerStreamClosed() call.
		open_close_guard.Dismiss();
	} catch (const std::exception &ex) {
		// Guaranteed noexcept cleanup: open_close_guard invokes OnPeerStreamClosed() even if ErrorData(ex) throws OOM.
		try {
			ReportPeerLostNoThrow(ErrorData(ex), /*is_join=*/true, /*connected_before_close=*/false, prior_lost_error,
			                      peer_mux, message.workers[worker]);
		} catch (...) {
			IgnoreExceptions([&]() { Abort(); });
		}
		return;
	}
	// Handle AttachMux outside the OpenStream try/catch so an OOM during pre-queued frame flush closes `stream`
	// cleanly instead of double-decrementing connected_workers.
	try {
		exchanges.GetLink(worker).AttachMux(stream);
	} catch (const std::exception &ex) {
		try {
			ReportError(ErrorData(ex));
		} catch (...) {
			IgnoreExceptions([&]() { Abort(); });
		}
		IgnoreExceptions([&]() { stream->Close(); });
	}
}

void WorkerQuery::ConnectToWorkers() {
	// If the statement is cancelled while it starts, STOP_QUERY can come before RUN_QUERY.
	if (connected || IsStopping()) {
		return;
	}
	connected = true;
	const auto join_msg = EncodeMessage(JoinQueryMessage {message.query_id, message.position});
	// Of two Workers, the one with the lower position connects to the other one.
	for (idx_t worker = message.position + 1; worker < Coordinator(); worker++) {
		if (!exchanges.ExchangesRowsWith(worker)) {
			continue;
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (stopping || !joined_workers.insert(worker).second) {
				continue;
			}
			connected_workers++;
		}
		OpenPeerMuxStream(worker, /*attempt=*/0, join_msg, ErrorData());
	}
}

unique_ptr<TcpStream> WorkerQuery::ServeWorker(idx_t worker, unique_ptr<TcpStream> connection) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (stopping || worker >= Coordinator() || worker == message.position ||
		    !joined_workers.insert(worker).second) {
			return nullptr;
		}
		connected_workers++;
	}
	struct ConnectedWorkerGuard {
		WorkerQuery &query;
		~ConnectedWorkerGuard() {
			query.OnPeerStreamClosed();
		}
	} connected_guard {*this};
	unique_ptr<TcpStream> reusable;
	const auto error = RunWorkerLink(
	    exchanges.GetLink(worker), std::move(connection), message.workers[worker],
	    [&](MessageType type, AllocatedData payload) {
		    exchanges.HandleMessage(worker, type, std::move(payload));
		    WakePump();
	    },
	    &reusable, PEER_END_GRACE_MS);
	if (error.HasError()) {
		ReportError(error);
	}
	return reusable;
}

void WorkerQuery::ReportError(const ErrorData &error) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (failed || stopping || received_stop_query) {
			return;
		}
	}
	try {
		// Encode and enqueue QUERY_FAILED before setting `failed = true` so an allocation failure cannot leave `failed`
		// true without notifying the Coordinator.
		const auto encoded = EncodeMessage(QueryFailedMessage {error});
		{
			std::lock_guard<std::mutex> guard(lock);
			// The other errors are consequences of the first one, or of the end of the query.
			if (failed || stopping || received_stop_query) {
				return;
			}
			const uint64_t seq = exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_FAILED, encoded);
			failed = true;
			if (seq != 0) {
				coord_failed_seq = seq;
			}
		}
		changed.notify_all();
		WakeAllWaitingTasks();
	} catch (const std::exception &) {
		// Under severe OOM when even QUERY_FAILED cannot be allocated, close the Coordinator link only if this call
		// won the first-error race so a late failure never discards an earlier QUERY_FAILED or clean STOP_QUERY.
		bool should_close = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!failed && !stopping && !received_stop_query) {
				failed = true;
				should_close = true;
			}
		}
		if (should_close) {
			IgnoreExceptions([&]() { exchanges.GetLink(Coordinator()).Close(); });
			changed.notify_all();
			WakeAllWaitingTasks();
		}
	}
}

void WorkerQuery::InterruptRunningTasks() noexcept {
	{
		std::lock_guard<std::mutex> guard(lock);
		stopping = true;
		for (auto &entry : adaptive_gates) {
			if (entry.second) {
				IgnoreExceptions([&]() { entry.second->Cancel(); });
			}
		}
	}
	changed.notify_all();
	// Fail exchanges before interrupting contexts so unwinding ExchangeSourceLocalState sees the error
	// and does not emit spurious EXCHANGE_CLOSE frames while stopping.
	IgnoreExceptions([&]() { exchanges.Fail(ErrorData(InterruptException())); });
	{
		std::lock_guard<std::mutex> guard(lock);
		for (auto &context : contexts) {
			if (context) {
				context->Interrupt();
			}
		}
	}
	// Wake every scheduled stage/drain task without heap allocation (`all_tasks` is immutable between
	// StartCoordinatorStream and FinishTeardown); copy one shared_ptr per iteration outside `lock`.
	for (idx_t i = 0;; i++) {
		shared_ptr<ReschedulableTask> task;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (i >= all_tasks.size()) {
				break;
			}
			task = all_tasks[i];
		}
		if (task) {
			IgnoreExceptions([&]() { task->ScheduleOrWake(); });
		}
	}
	IgnoreExceptions([&]() { WakePump(); });
}

void WorkerQuery::Abort() {
	InterruptRunningTasks();
	exchanges.GetLink(Coordinator()).Close();
	shared_ptr<CoordinatorLifecycleTask> wake_lc;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (coord_stream_closed) {
			wake_lc = lifecycle_task;
		}
	}
	if (wake_lc) {
		IgnoreExceptions([&]() { wake_lc->ScheduleOrWake(); });
	}
}

void WorkerQuery::Stop(bool allow_peer_end_session) {
	// Always interrupt running tasks AND wait until every scheduled task and peer stream finishes, even if Abort()
	// already set `stopping = true` earlier.
	InterruptRunningTasks();
	bool clean_peer_end = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		clean_peer_end = allow_peer_end_session && !failed && received_stop_query;
	}
	if (clean_peer_end) {
		for (idx_t worker = 0; worker < Coordinator(); worker++) {
			if (worker != message.position) {
				exchanges.GetLink(worker).EndSession();
			}
		}
		std::unique_lock<std::mutex> guard(lock);
		changed.wait_for(guard, std::chrono::milliseconds(PEER_SESSION_END_TIMEOUT_MS),
		                 [this]() { return connected_workers == 0; });
	}
	for (idx_t worker = 0; worker < Coordinator(); worker++) {
		if (worker != message.position) {
			exchanges.GetLink(worker).Close();
		}
	}
	vector<shared_ptr<ClientContext>> old_contexts;
	{
		std::unique_lock<std::mutex> guard(lock);
		changed.wait(guard, [this]() { return active_tasks == 0 && connected_workers == 0; });
		window_halo_data.clear();
		completed_window_halos.clear();
		completed_window_patches.clear();
		completed_window_halo_requests.clear();
		adaptive_gates.clear();
		stage_contexts.clear();
		waiting_tasks.clear();
		all_tasks.clear();
		old_contexts = std::move(contexts);
		contexts.clear();
	}
	// Destroy ClientContexts outside WorkerQuery::lock so ~ClientContext() cannot invert lock order.
	old_contexts.clear();
	callback_gate->CloseAndWait();
}

bool WorkerQuery::HasIncompleteCopy(const Link &link) const {
	std::lock_guard<std::mutex> guard(lock);
	return !copy_reports.empty() &&
	       std::any_of(copy_reports.begin(), copy_reports.end(),
	                   [&](const shared_ptr<ExchangeOutput> &report) { return !report->HasWrittenEndTo(link); });
}

void WorkerQuery::DiscardFiles() {
	vector<string> files;
	{
		std::lock_guard<std::mutex> guard(lock);
		files = std::move(written_files);
		written_files.clear();
	}
	if (files.empty()) {
		return;
	}
	const bool has_remote =
	    std::any_of(files.begin(), files.end(), [](const string &path) { return IsRemotePath(path); });
	if (has_remote && !message.serialized_secrets.empty()) {
		try {
			QuerySecretSession secret_session(db, settings, message.serialized_secrets);
			DeleteCopiedFiles(secret_session.GetFileSystem(), files, message.new_directory);
		} catch (const std::exception &) {
		}
		return;
	}
	try {
		DeleteCopiedFiles(FileSystem::GetFileSystem(db), files, message.new_directory);
	} catch (const std::exception &) {
	}
}

PhysicalOperator &WorkerQuery::ApplyRuntimeFilters(ClientContext &context, PhysicalPlan &plan,
                                                   PhysicalOperator &stage_root, uint32_t stage) {
	reference<PhysicalOperator> root = stage_root;
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(root, scans);
	const auto get_or_register = [&](uint32_t filter_id, const LogicalType &column_type, bool allow_late,
	                                 shared_ptr<const JoinKeyFilter> &keys, shared_ptr<LateJoinKeyFilter> &late) {
		// Enforce cluster-wide all-off for eager-only targets when runtime_filter_max_wait_ms == 0, even if a
		// RUNTIME_FILTER already arrived on this Worker before ApplyRuntimeFilters runs.
		if (!allow_late && message.runtime_filter_max_wait_ms == 0) {
			return;
		}
		std::lock_guard<std::mutex> guard(lock);
		const auto entry = filters.find(filter_id);
		if (entry != filters.end()) {
			keys = entry->second;
		} else if (allow_late) {
			late = make_shared_ptr<LateJoinKeyFilter>(column_type);
			late_filters[filter_id].push_back(late);
		}
	};
	for (const auto &filter : message.filters) {
		if (filter.stage == stage) {
			JoinKeyTap::Insert(plan, root, filter, [this, id = filter.id, stage](ClientContext &, auto keys) {
				keys->Shrink(/*contributors=*/exchanges.Get(stage).producers.size());
				auto &allocator = BufferAllocator::Get(db);
				exchanges.GetLink(Coordinator())
				    .Send(MessageType::RUNTIME_FILTER, EncodeMessage(RuntimeFilterMessage {id, keys}, allocator));
			});
		}
		for (const auto &target : filter.targets) {
			if (target.stage != stage) {
				continue;
			}
			shared_ptr<const JoinKeyFilter> keys;
			shared_ptr<LateJoinKeyFilter> late;
			if (!target.scan.IsValid()) {
				if (target.column >= root.get().types.size()) {
					throw SerializationException("a runtime filter targets a column that the stage does not have");
				}
				get_or_register(filter.id, root.get().types[target.column], target.allow_late, keys, late);
				if (keys) {
					root = JoinKeyFilter::PutAbove(keys, plan, root, target.column);
				} else if (late) {
					root = JoinKeyFilter::PutLateAbove(late, plan, root, target.column);
				}
			} else if (target.scan.GetIndex() < scans.size()) {
				auto &scan = scans[target.scan.GetIndex()].get();
				const auto &column_type = JoinKeyFilter::FilterColumnType(scan, target.column);
				get_or_register(filter.id, column_type, target.allow_late, keys, late);
				if (keys) {
					// Validate key compatibility and push the filter first so malformed filters never mutate file_list
					// or pollute dpp_files_pruned before throwing RUNTIME_FILTER_MISMATCH.
					JoinKeyFilter::PushInto(keys, scan, target.column);
					// Dynamic Partition Pruning (DPP): prune scan files before opening any Parquet footers when the
					// eager runtime filter is empty or filters a Hive partition column.
					if (auto *mf = dynamic_cast<MultiFileBindData *>(scan.bind_data.get()); mf && mf->file_list) {
						const auto all_files = mf->file_list->GetAllFiles();
						if (!all_files.empty()) {
							if (keys->IsEmpty()) {
								mf->file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {});
								MultiFileReader::PruneReaders(*mf, *mf->file_list);
								metrics->AddDppFilesPruned(all_files.size());
							} else {
								const auto &col_index = scan.column_ids[target.column];
								const column_t base_col = col_index.GetPrimaryIndex();
								const auto &hive = mf->reader_bind.hive_partitioning_indexes;
								const auto hp =
								    std::find_if(hive.begin(), hive.end(), [base_col](const HivePartitioningIndex &e) {
									    return e.index == base_col;
								    });
								if (hp != hive.end()) {
									vector<OpenFileInfo> kept;
									kept.reserve(all_files.size());
									for (idx_t file_idx = 0; file_idx < all_files.size(); file_idx++) {
										auto file = all_files[file_idx];
										if (!file.file_index.IsValid()) {
											file.file_index = file_idx;
										}
										const auto parsed = HivePartitioning::Parse(file.path);
										const auto it = parsed.find(hp->value);
										if (it == parsed.end()) {
											kept.push_back(std::move(file));
											continue;
										}
										Value val;
										try {
											val =
											    mf->file_options.GetHivePartitionValue(it->second, hp->value, context);
										} catch (const std::exception &ex) {
											if (ErrorData(ex).Type() == ExceptionType::INTERRUPT) {
												throw;
											}
											// Defer uncastable partition paths to scan time so LIMIT parity holds.
											kept.push_back(std::move(file));
											continue;
										}
										if (keys->MayMatchValue(val)) {
											kept.push_back(std::move(file));
										}
									}
									if (kept.size() < all_files.size()) {
										const idx_t pruned = all_files.size() - kept.size();
										mf->file_list = make_shared_ptr<SimpleMultiFileList>(std::move(kept));
										MultiFileReader::PruneReaders(*mf, *mf->file_list);
										metrics->AddDppFilesPruned(pruned);
									}
								}
							}
						}
					}
				} else if (late) {
					JoinKeyFilter::PushLateInto(late, scan, target.column);
				}
			} else {
				throw SerializationException("a runtime filter is for a scan that the stage does not have");
			}
		}
	}
	return root;
}

} // namespace duckskein
} // namespace duckdb
