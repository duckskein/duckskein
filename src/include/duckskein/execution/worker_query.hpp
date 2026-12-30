#pragma once

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/execution/query_messages.hpp"

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace duckdb {
class ClientContext;
class PhysicalOperator;
class PhysicalPlan;

namespace duckskein {

class AdaptiveRouteGate;
struct TransportSettings;

// The part of a distributed query that this Worker runs.
//
// Every stage has a thread, which restores its plan at once and then waits until the Coordinator lets the stage run.
// Errors go to the Coordinator, which decides about the end of the query. The query ends when the Coordinator says so,
// or when its connection breaks.
class WorkerQuery {
public:
	WorkerQuery(DatabaseInstance &db, const TransportSettings &settings, StartQueryMessage message);

	const string &Id() const {
		return message.query_id;
	}

	// Runs the query. Returns an intact keep-alive stream if both sides cleanly finished via SESSION_END, or nullptr.
	unique_ptr<TcpStream> ServeCoordinator(unique_ptr<TcpStream> connection);
	// Exchanges rows with another Worker until the end of the query. Returns an intact keep-alive stream for accepted
	// peer connections when both sides finish cleanly via SESSION_END, or nullptr.
	unique_ptr<TcpStream> ServeWorker(idx_t worker, unique_ptr<TcpStream> connection);
	// Ends the query as if the Coordinator were gone.
	void Abort();
	// Whether the query has ended, although its Coordinator is still connected.
	bool HasStopped() const {
		return stopped;
	}
	// Whether a message of `type` is currently queued in the Coordinator link's outbox.
	bool HasPendingCoordinatorMessage(MessageType type) const {
		return exchanges.GetLink(Coordinator()).HasPending(type);
	}

private:
	idx_t Coordinator() const {
		return message.workers.size();
	}

	// The thread is joined when the query stops. If it cannot start, that is an error of the query.
	void StartThread(std::function<void()> run);
	void HandleCoordinatorMessage(MessageType type, AllocatedData payload);
	bool IsStopping() const;
	bool IsStageCancelled(uint32_t stage) const;
	shared_ptr<AdaptiveRouteGate> GetOrCreateAdaptiveGate(uint32_t pair_id);
	void ConnectToWorkers();
	void Stop(bool allow_peer_end_session = false);
	bool HasIncompleteCopy(const Link &link) const;
	// Deletes what a COPY has written. Its threads must have stopped.
	void DiscardFiles();
	void ReportError(const ErrorData &error);

	void RunStage(const StageTask &task);
	void DrainReplicatedMaterialized(uint32_t exchange_id);
	// Executes a stage and returns true only if it completed without being stopped or having its output cancelled.
	bool ExecuteStage(ClientContext &context, const StageTask &task);
	// Adds the operators of a stage to an empty plan and returns the last one, once the stage may run.
	PhysicalOperator &RestorePlan(ClientContext &context, const StageTask &task, PhysicalPlan &plan);
	// Waits until the query runs, eagerly for any non-late-eligible filters when runtime_filter_max_wait_ms > 0, and
	// up to runtime_filter_max_wait_ms for remaining late-eligible runtime filters.
	void WaitForStart(uint32_t stage);
	// Returns the last operator, which can be a new one.
	PhysicalOperator &ApplyRuntimeFilters(ClientContext &context, PhysicalPlan &plan, PhysicalOperator &stage_root,
	                                      uint32_t stage);

	DatabaseInstance &db;
	const TransportSettings &settings;
	const StartQueryMessage message;
	// Declared before `exchanges` so the authenticated spool FileSystem outlives all SpoolWriters/SpoolInputs.
	unique_ptr<QuerySecretSession> spool_session;
	QueryExchanges exchanges;
	// Runtime filter IDs targeting at least one stage assigned to this Worker (immutable after construction).
	unordered_set<uint32_t> expected_filter_ids;

	mutable std::mutex lock;
	std::condition_variable changed;
	idx_t ready_stages = 0;
	bool running = false;
	struct IncomingWindowHalo {
		unique_ptr<ColumnDataCollection> leading;
		ColumnDataAppendState leading_append;
		unique_ptr<ColumnDataCollection> trailing;
		ColumnDataAppendState trailing_append;
		idx_t received_chunks = 0;
		idx_t received_bytes = 0;
		bool complete = false;
	};

	unordered_map<uint32_t, shared_ptr<const JoinKeyFilter>> filters;
	unordered_map<uint32_t, vector<shared_ptr<LateJoinKeyFilter>>> late_filters;
	unordered_map<uint32_t, vector<string>> range_splitters;
	unordered_map<uint32_t, WindowPatchData> window_patches;
	unordered_map<uint32_t, vector<WindowHaloRangeSliceRequest>> window_halo_requests;
	unordered_map<uint32_t, IncomingWindowHalo> window_halo_data;
	unordered_set<uint32_t> completed_window_halos;
	unordered_set<uint32_t> cancelled_stages;
	unordered_map<uint32_t, shared_ptr<AdaptiveRouteGate>> adaptive_gates;
	unordered_map<uint32_t, shared_ptr<ClientContext>> stage_contexts;
	vector<shared_ptr<ClientContext>> contexts;
	// What a COPY has written, and where each COPY stage reports that
	vector<string> written_files;
	vector<shared_ptr<ExchangeOutput>> copy_reports;
	// The Workers that have been connected to this one, and how many of them still are
	unordered_set<idx_t> joined_workers;
	idx_t connected_workers = 0;
	bool failed = false;
	bool stopping = false;
	std::atomic<bool> stopped {false};

	// Only used by the thread that serves the Coordinator
	vector<std::thread> threads;
	bool connected = false;
	bool received_stop_query = false;
};

} // namespace duckskein
} // namespace duckdb
