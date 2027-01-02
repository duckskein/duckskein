#pragma once

#include "duckdb/common/unordered_map.hpp"
#include "duckskein/execution/worker_query.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace duckdb {
namespace duckskein {

// The Worker of this process. Accepts connections from Coordinators and peer Workers and registers them as
// non-blocking multiplexed connections on IoReactor (zero per-connection or idle keep-alive threads).
class WorkerServer {
public:
	// Maximum unauthenticated connections awaiting their first valid frame.
	static constexpr idx_t MAX_WAITING_CONNECTIONS = 1024;
	// Maximum idle authenticated keep-alive connections held open awaiting future streams.
	static constexpr idx_t MAX_IDLE_CONNECTIONS = 128;
	// How long an idle authenticated connection stays open awaiting another stream. Kept strictly above
	// PeerMultiplexer::DEFAULT_IDLE_TTL (20s) so clients retire idle sockets before the Worker closes them.
	static constexpr uint32_t KEEPALIVE_IDLE_TIMEOUT_MS = 60000;

	WorkerServer(DatabaseInstance &db, const Endpoint &endpoint,
	             idx_t max_waiting_connections = MAX_WAITING_CONNECTIONS,
	             uint32_t first_message_timeout_ms = Link::DEFAULT_TIMEOUT_MS);
	WorkerServer(DatabaseInstance &db, const Endpoint &endpoint, const TransportSettings &settings,
	             idx_t max_waiting_connections = MAX_WAITING_CONNECTIONS,
	             uint32_t first_message_timeout_ms = Link::DEFAULT_TIMEOUT_MS);
	WorkerServer(DatabaseInstance &db, const Endpoint &bind_endpoint, const Endpoint &advertise_endpoint,
	             const TransportSettings &settings, idx_t max_waiting_connections = MAX_WAITING_CONNECTIONS,
	             uint32_t first_message_timeout_ms = Link::DEFAULT_TIMEOUT_MS);
	// Ends all queries.
	~WorkerServer();

	WorkerServer(const WorkerServer &) = delete;
	WorkerServer &operator=(const WorkerServer &) = delete;

	const Endpoint &BoundEndpoint() const {
		return listener.BoundEndpoint();
	}
	const Endpoint &AdvertiseEndpoint() const {
		return advertise_endpoint;
	}
	const TransportSettings &Settings() const {
		return state->settings;
	}
	idx_t ActiveQueries() const;

	// Refuses new queries from now on, and waits for the others, but not longer than `wait_ms`. If the statement that
	// waits is interrupted, the Worker goes on as before, unless another one waits, too.
	void Drain(ClientContext &context, uint32_t wait_ms);
	// Closes the listener, aborts all running queries, closes server connections, and waits for teardown. Idempotent.
	void Stop();
	bool IsStopping() const;

private:
	// Shared lifecycle state safe to reference from IoReactor callbacks without capturing `this`.
	// `db` remains valid because WorkerServer::Stop() waits until all queries and accepted connections finish closing
	// before returning inside ~ClusterManager() (strictly prior to ~DatabaseInstance() tearing down subsystems).
	// Runtime services are cached at foreground construction time so reactor/scheduler threads never call
	// `db.GetObjectCache()` during ~DatabaseInstance() (which nulls `object_cache` before destroying entries).
	struct State {
		explicit State(DatabaseInstance &db_p);
		DatabaseInstance &db;
		weak_ptr<DatabaseInstance> weak_db;
		shared_ptr<WorkerDbReaper> db_reaper;
		TransportSettings settings;
		string advertise_endpoint;
		shared_ptr<MetricsRegistry> metrics;
		weak_ptr<IoReactor> reactor;
		weak_ptr<WorkerTaskPump> task_pump;
		weak_ptr<PeerMultiplexer> peer_mux;
		mutable std::mutex lock;
		std::condition_variable query_ended;
		unordered_map<string, shared_ptr<WorkerQuery>> queries;
		unordered_map<const MuxConnection *, shared_ptr<MuxConnection>> connections;
		// Queries erased from `queries` whose shared_ptr<WorkerQuery> refs are actively being destroyed outside
		// `lock` (and handing pinned_db to db_reaper) so WorkerServer::Stop() fences db_reaper->Stop() after them.
		idx_t finishing_queries = 0;
		// How many statements want the Worker to stop
		idx_t draining = 0;
		bool stopping = false;
	};

	void AcceptConnections();
	void RegisterAccepted(unique_ptr<TcpStream> stream);
	static shared_ptr<MuxStreamHandle> HandleNewStream(const shared_ptr<State> &server_state,
	                                                   const shared_ptr<MuxConnection> &conn, uint64_t stream_id,
	                                                   MessageType type, AllocatedData payload);
	static shared_ptr<WorkerQuery> AdmitQuery(const shared_ptr<State> &server_state, DatabaseInstance &open_db,
	                                          StartQueryMessage message);
	static shared_ptr<WorkerQuery> FindQuery(const State &server_state, const string &query_id);
	// Returns why the Worker accepts no queries, or an empty string. Must hold server_state.lock.
	static string FindProblem(const State &server_state, DatabaseInstance &open_db);
	// Counts queries that have not yet stopped. Must hold server_state.lock.
	static idx_t CountActiveQueries(const State &server_state);

	DatabaseInstance &db;
	const idx_t max_waiting_connections;
	const uint32_t first_message_timeout_ms;
	const shared_ptr<IoReactor> reactor;
	const shared_ptr<WorkerTaskPump> task_pump;
	const shared_ptr<PeerMultiplexer> peer_mux;
	const shared_ptr<MetricsRegistry> metrics;
	TcpListener listener;
	const Endpoint advertise_endpoint;

	shared_ptr<State> state;
	std::mutex stop_lock;
	bool stopped = false;

	std::thread accept_thread;
};

} // namespace duckskein
} // namespace duckdb
