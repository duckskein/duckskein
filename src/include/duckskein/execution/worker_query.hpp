#pragma once

#include "duckdb/common/deque.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/execution/query_messages.hpp"

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>

namespace duckdb {
class ClientContext;
class PhysicalOperator;
class PhysicalPlan;

namespace duckskein {

class AdaptiveRouteGate;
class IoReactor;
class MetricsRegistry;
class MuxStreamHandle;
class PeerMultiplexer;
struct TransportSettings;

// Off-scheduler reaper thread that releases pinned `shared_ptr<DatabaseInstance>` handles strictly outside DuckDB's
// TaskScheduler, WorkerTaskPump, and IoReactor threads so destroying DuckDB while a Worker query holds a
// ClientContext or spool session never self-deadlocks WorkerServer::Stop() or UAFs ~TaskScheduler()/WorkerTaskPump.
class WorkerDbReaper {
public:
	WorkerDbReaper();
	~WorkerDbReaper();

	WorkerDbReaper(const WorkerDbReaper &) = delete;
	WorkerDbReaper &operator=(const WorkerDbReaper &) = delete;

	void Drop(shared_ptr<DatabaseInstance> db);
	void Stop();

private:
	struct State {
		std::mutex lock;
		std::condition_variable cv;
		deque<shared_ptr<DatabaseInstance>> pending;
		bool stopping = false;
	};
	static void Run(shared_ptr<State> state);

	shared_ptr<State> state;
	std::mutex thread_lock;
	std::thread thread;
};

// Per-DatabaseInstance single foreground pump thread supplying the external caller thread expected by DuckDB's
// TaskScheduler (which spawns `threads - external_threads` background threads) strictly for registered Worker
// ProducerTokens, so Workers execute with all configured threads (including `SET threads = 1`) without ever stealing
// Coordinator or local SQL tasks on co-located Coordinator+Worker nodes.
class WorkerTaskPump : public ObjectCacheEntry {
public:
	explicit WorkerTaskPump(DatabaseInstance &db);
	~WorkerTaskPump() override;

	WorkerTaskPump(const WorkerTaskPump &) = delete;
	WorkerTaskPump &operator=(const WorkerTaskPump &) = delete;

	static shared_ptr<WorkerTaskPump> Get(DatabaseInstance &db);

	// Registers a Worker ProducerToken (query control tasks or an executing stage's Executor token) and starts the
	// pump thread on first use. Returns a non-zero registration ID to pass to UnregisterProducer().
	uint64_t RegisterProducer(ProducerToken &token, bool is_stage = false,
	                          std::function<void()> on_idle_poll = nullptr);
	// Unregisters `id` and waits for any in-flight GetTaskFromProducer() call on that token (~50ns) to finish before
	// returning, so callers may safely destroy the ProducerToken immediately afterward. Safe to call from inside a
	// task executing on the pump thread itself.
	void UnregisterProducer(uint64_t id);
	void WakeIfNeeded();
	void Stop();

	static string ObjectType() {
		return "duckskein_worker_task_pump";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

private:
	struct ProducerEntry {
		uint64_t id = 0;
		ProducerToken *token = nullptr;
		bool is_stage = false;
		bool executing = false;
		bool removed = false;
		std::function<void()> on_idle_poll;
	};
	struct PumpState {
		explicit PumpState(DatabaseInstance &db_p) : db(db_p) {
		}
		DatabaseInstance &db;
		std::mutex lock;
		std::condition_variable cv;
		vector<shared_ptr<ProducerEntry>> producers;
		uint64_t next_id = 1;
		idx_t control_cursor = 0;
		idx_t stage_cursor = 0;
		idx_t stage_producers = 0;
		bool woken = false;
		bool started = false;
		bool stopping = false;
	};
	static void PumpLoop(shared_ptr<PumpState> state);

	shared_ptr<PumpState> state;
	std::thread pump_thread;
};

// Base class for non-blocking tasks scheduled on DuckDB's native TaskScheduler with race-free Deschedule/Reschedule.
class ReschedulableTask : public Task {
public:
	ReschedulableTask(DatabaseInstance &db, shared_ptr<ProducerToken> token, weak_ptr<WorkerTaskPump> pump);

	// Safe to invoke from any thread (including IoReactor shard threads or InterruptState::Callback) at any point.
	void ScheduleOrWake();
	// Atomically marks an IDLE task as DONE and returns true, or returns false if it has already been scheduled.
	bool TryCancelIfIdle();

	TaskExecutionResult Execute(TaskExecutionMode mode) override;
	void Deschedule() override;
	void Reschedule() override {
		ScheduleOrWake();
	}

protected:
	// Returns TASK_FINISHED, TASK_NOT_FINISHED, TASK_BLOCKED, or TASK_ERROR. Must never block waiting on other tasks.
	virtual TaskExecutionResult Step(TaskExecutionMode mode) = 0;
	// Invoked once after transitioning to State::DONE so owners can safely release resources after all reschedules
	// stop.
	virtual void OnFinalized() {
	}

private:
	enum class State : uint8_t { IDLE, QUEUED, RUNNING, DESCHEDULING, BLOCKED, DONE };

	DatabaseInstance &db;
	const shared_ptr<ProducerToken> producer_token;
	// Weak so ObjectCache/WorkerServer remains the sole strong owner and ~WorkerTaskPump() always joins pump_thread
	// during object_cache.reset() strictly before ~DatabaseInstance() destroys TaskScheduler.
	const weak_ptr<WorkerTaskPump> pump;

	std::mutex state_lock;
	State state = State::IDLE;
	bool wake_pending = false;
	shared_ptr<Task> parked_self;
};

// Pre-resolved per-DatabaseInstance runtime services passed from WorkerServer so reactor and TaskScheduler threads
// never dereference `db.GetObjectCache()` during ~DatabaseInstance() teardown and never drop the last
// `shared_ptr<DatabaseInstance>` on a reactor, TaskScheduler, or WorkerTaskPump thread.
struct WorkerRuntimeServices {
	shared_ptr<DatabaseInstance> pinned_db;
	shared_ptr<WorkerDbReaper> db_reaper;
	shared_ptr<IoReactor> reactor;
	shared_ptr<WorkerTaskPump> task_pump;
	shared_ptr<PeerMultiplexer> mux;
	shared_ptr<MetricsRegistry> metrics;
};

// The part of a distributed query that this Worker runs.
//
// All stages and replicated materialized drains run natively on DuckDB's TaskScheduler without spawning per-stage OS
// threads, and all peer/Coordinator I/O runs over shared persistent multiplexed connections on IoReactor.
class WorkerQuery {
public:
	WorkerQuery(DatabaseInstance &db, const TransportSettings &settings, StartQueryMessage message,
	            WorkerRuntimeServices services = {});
	~WorkerQuery();

	WorkerQuery(const WorkerQuery &) = delete;
	WorkerQuery &operator=(const WorkerQuery &) = delete;

	const string &Id() const {
		return message.query_id;
	}

	// Reactor-multiplexed mode (used by WorkerServer): attaches the Coordinator's MuxStreamHandle and schedules all
	// stage tasks on DuckDB's TaskScheduler. Invokes `on_finished` with the lifecycle's final `shared_ptr<WorkerQuery>`
	// once teardown completes so the caller can release both map and lifecycle references outside server locks. Returns
	// true if `stream` should stay registered on MuxConnection, or false if teardown has already been handed off to
	// CoordinatorLifecycleTask (which will still invoke `on_finished`).
	bool StartCoordinatorStream(const shared_ptr<WorkerQuery> &self, shared_ptr<MuxStreamHandle> stream,
	                            std::function<void(shared_ptr<WorkerQuery>)> on_finished);
	// Reactor-multiplexed mode: attaches an accepted peer Worker's JOIN_QUERY MuxStreamHandle.
	bool AttachPeerStream(idx_t worker, shared_ptr<MuxStreamHandle> stream);

	// Standalone stream mode (used by direct transport unit tests): runs the Coordinator Link synchronously on the
	// calling thread while stages execute natively on TaskScheduler.
	unique_ptr<TcpStream> ServeCoordinator(unique_ptr<TcpStream> connection);
	// Standalone stream mode for peer Workers.
	unique_ptr<TcpStream> ServeWorker(idx_t worker, unique_ptr<TcpStream> connection);

	// Ends the query as if the Coordinator were gone.
	void Abort();
	// Whether the query has ended, although its Coordinator stream may still be closing.
	bool HasStopped() const {
		return stopped;
	}
	// Whether a message of `type` is currently queued in the Coordinator link's outbox.
	bool HasPendingCoordinatorMessage(MessageType type) const {
		return exchanges.GetLink(Coordinator()).HasPending(type);
	}

private:
	class StageRunner;
	class ReplicatedDrainTask;
	class CoordinatorLifecycleTask;

	struct CallbackGate {
		std::mutex lock;
		std::condition_variable cv;
		idx_t in_flight = 0;
		bool closed = false;

		struct Guard {
			shared_ptr<CallbackGate> gate;
			bool active = false;
			explicit Guard(shared_ptr<CallbackGate> g) : gate(std::move(g)) {
				std::lock_guard<std::mutex> l(gate->lock);
				if (!gate->closed) {
					gate->in_flight++;
					active = true;
				}
			}
			~Guard() {
				if (!active) {
					return;
				}
				std::lock_guard<std::mutex> l(gate->lock);
				gate->in_flight--;
				if (gate->in_flight == 0 && gate->closed) {
					gate->cv.notify_all();
				}
			}
		};

		void CloseAndWait() {
			std::unique_lock<std::mutex> guard(lock);
			closed = true;
			cv.wait(guard, [this]() { return in_flight == 0; });
		}
	};

	struct PeerCloseGuard {
		WorkerQuery &query;
		bool active = true;
		void Dismiss() noexcept {
			active = false;
		}
		~PeerCloseGuard() noexcept {
			if (active) {
				query.OnPeerStreamClosed();
			}
		}
	};

	struct IncomingWindowHalo {
		unique_ptr<ColumnDataCollection> leading;
		ColumnDataAppendState leading_append;
		unique_ptr<ColumnDataCollection> trailing;
		ColumnDataAppendState trailing_append;
		idx_t received_chunks = 0;
		idx_t received_bytes = 0;
		bool complete = false;
	};

	idx_t Coordinator() const {
		return message.workers.size();
	}

	void LaunchStageTasks();
	vector<shared_ptr<ReschedulableTask>> PrepareStageTasks();
	// Schedules `to_launch` on TaskScheduler, incrementing `scheduled` after each successful ScheduleOrWake() so
	// partial-failure callers observe the exact count already live on TaskScheduler even when a later task throws.
	void SchedulePreparedTasks(vector<shared_ptr<ReschedulableTask>> &to_launch, idx_t &scheduled);
	void WakeTasks(vector<shared_ptr<ReschedulableTask>> &tasks);
	void WakeAllWaitingTasks();
	void WakePump();
	void UnregisterQueryPump();
	void HandleCoordinatorMessage(MessageType type, AllocatedData payload, bool reactor_mode);
	bool IsStopping() const;
	bool IsStageCancelled(uint32_t stage) const;
	shared_ptr<AdaptiveRouteGate> GetOrCreateAdaptiveGate(uint32_t pair_id);
	void ConnectToWorkers();
	void OpenPeerMuxStream(idx_t worker, idx_t attempt, const shared_ptr<const MemoryStream> &join_msg,
	                       const ErrorData &prior_lost_error);
	void Stop(bool allow_peer_end_session = false);
	bool HasIncompleteCopy(const Link &link) const;
	// Deletes what a COPY has written. Its tasks must have stopped.
	void DiscardFiles();
	void ReportError(const ErrorData &error);
	void OnTaskFinished();
	void OnPeerStreamClosed() noexcept;
	void ReportPeerLostNoThrow(const ErrorData &err, bool is_join, bool connected_before_close,
	                           const ErrorData &prior_lost_error, const shared_ptr<PeerMultiplexer> &active_mux,
	                           const string &peer_ep) noexcept;
	// Non-blocking, allocation-free, strictly noexcept interrupt of all running stage contexts, gates, exchanges, and
	// scheduled tasks (safe on IoReactor shard threads and CoordinatorLifecycleTask::Step OOM catch paths).
	void InterruptRunningTasks() noexcept;

	PhysicalOperator &ApplyRuntimeFilters(ClientContext &context, PhysicalPlan &plan, PhysicalOperator &stage_root,
	                                      uint32_t stage);

	struct PinnedDbReaperGuard {
		shared_ptr<DatabaseInstance> db;
		shared_ptr<WorkerDbReaper> reaper;
		PinnedDbReaperGuard() = default;
		PinnedDbReaperGuard(shared_ptr<DatabaseInstance> db_p, shared_ptr<WorkerDbReaper> reaper_p)
		    : db(std::move(db_p)), reaper(std::move(reaper_p)) {
		}
		~PinnedDbReaperGuard() {
			if (db && reaper) {
				reaper->Drop(std::move(db));
			}
		}
	};

	DatabaseInstance &db;
	// Captured at construction (while db is live) so shutdown checks work across libstdc++/libc++ without
	// relying on duckdb::enable_shared_from_this::weak_from_this(), which is libc++-only in DuckDB v2.0.1.
	const weak_ptr<DatabaseInstance> weak_db;
	// Declared strictly BEFORE producer_token, spool_session, exchanges, and contexts so reverse member destruction
	// ALWAYS destroys every ClientContext and spool_session while DatabaseInstance is still pinned, then hands the pin
	// to WorkerDbReaper off-scheduler regardless of which thread drops the final shared_ptr<WorkerQuery>.
	PinnedDbReaperGuard pinned_db_guard;
	const TransportSettings &settings;
	const StartQueryMessage message;
	// Weak references prevent WorkerQuery / TaskScheduler tasks from extending IoReactor, WorkerTaskPump, or
	// PeerMultiplexer lifetimes past ObjectCache teardown during ~DatabaseInstance().
	const weak_ptr<IoReactor> reactor;
	const weak_ptr<WorkerTaskPump> task_pump;
	const weak_ptr<PeerMultiplexer> mux;
	const shared_ptr<MetricsRegistry> metrics;
	const shared_ptr<CallbackGate> callback_gate;
	shared_ptr<ProducerToken> producer_token;
	// Declared before `exchanges` so the authenticated spool FileSystem outlives all SpoolWriters/SpoolInputs.
	unique_ptr<QuerySecretSession> spool_session;
	QueryExchanges exchanges;
	// Runtime filter IDs targeting at least one stage assigned to this Worker (immutable after construction).
	unordered_set<uint32_t> expected_filter_ids;

	mutable std::mutex lock;
	std::condition_variable changed;
	idx_t ready_stages = 0;
	bool running = false;
	uint64_t pump_producer_id = 0;

	unordered_map<uint32_t, shared_ptr<const JoinKeyFilter>> filters;
	unordered_map<uint32_t, vector<shared_ptr<LateJoinKeyFilter>>> late_filters;
	unordered_map<uint32_t, vector<string>> range_splitters;
	unordered_map<uint32_t, WindowPatchData> window_patches;
	unordered_set<uint32_t> completed_window_patches;
	unordered_map<uint32_t, vector<WindowHaloRangeSliceRequest>> window_halo_requests;
	unordered_set<uint32_t> completed_window_halo_requests;
	unordered_map<uint32_t, IncomingWindowHalo> window_halo_data;
	unordered_set<uint32_t> completed_window_halos;
	unordered_set<uint32_t> cancelled_stages;
	unordered_map<uint32_t, shared_ptr<AdaptiveRouteGate>> adaptive_gates;
	unordered_map<uint32_t, shared_ptr<ClientContext>> stage_contexts;
	vector<shared_ptr<ClientContext>> contexts;

	// Tasks scheduled on TaskScheduler for this query.
	vector<shared_ptr<ReschedulableTask>> all_tasks;
	vector<shared_ptr<ReschedulableTask>> waiting_tasks;
	idx_t active_tasks = 0;
	shared_ptr<CoordinatorLifecycleTask> lifecycle_task;

	// Reactor-mode Coordinator teardown state (driven by CoordinatorLifecycleTask on TaskScheduler).
	bool coord_stream_ready = false;
	bool stop_query_pending = false;
	StopQueryMessage stop_query_msg;
	bool coord_stream_closed = false;
	ErrorData coord_close_error;
	bool coord_had_non_conn_error = false;

	// What a COPY has written, and where each COPY stage reports that
	vector<string> written_files;
	vector<shared_ptr<ExchangeOutput>> copy_reports;
	// The Workers that have been connected to this one, and how many of them still are
	unordered_set<idx_t> joined_workers;
	idx_t connected_workers = 0;
	bool failed = false;
	uint64_t coord_failed_seq = 0;
	bool stopping = false;
	std::atomic<bool> stopped {false};

	bool connected = false;
	bool received_stop_query = false;
};

} // namespace duckskein
} // namespace duckdb
