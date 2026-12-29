#pragma once

#include "duckdb/common/unordered_map.hpp"
#include "duckskein/execution/worker_query.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <condition_variable>
#include <list>
#include <mutex>
#include <thread>

namespace duckdb {
namespace duckskein {

// The Worker of this process. It accepts the connections of Coordinators and of other Workers. Every connection has a
// thread, and its first message says what it is for.
class WorkerServer {
public:
	// Anybody can open connections, and each takes a thread. So only this many may be open that have not sent their
	// first message yet, which takes a certificate if the cluster uses TLS. More are closed at once.
	static constexpr idx_t MAX_WAITING_CONNECTIONS = 1024;

	WorkerServer(DatabaseInstance &db, const Endpoint &endpoint,
	             idx_t max_waiting_connections = MAX_WAITING_CONNECTIONS,
	             uint32_t first_message_timeout_ms = Link::DEFAULT_TIMEOUT_MS);
	WorkerServer(DatabaseInstance &db, const Endpoint &endpoint, const TransportSettings &settings,
	             idx_t max_waiting_connections = MAX_WAITING_CONNECTIONS,
	             uint32_t first_message_timeout_ms = Link::DEFAULT_TIMEOUT_MS);
	// Ends all queries.
	~WorkerServer();

	WorkerServer(const WorkerServer &) = delete;
	WorkerServer &operator=(const WorkerServer &) = delete;

	const Endpoint &BoundEndpoint() const {
		return listener.BoundEndpoint();
	}
	idx_t ActiveQueries() const;

	// Refuses new queries from now on, and waits for the others, but not longer than `wait_ms`. If the statement that
	// waits is interrupted, the Worker goes on as before, unless another one waits, too.
	void Drain(ClientContext &context, uint32_t wait_ms);
	// Closes the listener, aborts all running queries, and joins every server thread. Idempotent and safe to call
	// concurrently.
	void Stop();
	bool IsStopping() const;

private:
	struct Connection {
		std::thread thread;
		// The connection as long as its first message has not arrived. The thread owns it.
		optional_ptr<TcpStream> waiting;
		// Then the thread does not use the server any more.
		bool finished = false;
	};

	void AcceptConnections(const weak_ptr<DatabaseInstance> &weak_db);
	void StartConnection(const weak_ptr<DatabaseInstance> &weak_db, unique_ptr<TcpStream> stream);
	void DropFinishedConnections();
	void ServeConnection(Connection &connection, unique_ptr<TcpStream> &stream);
	void ReplyToHello(TcpStream &stream);
	void ServeQuery(const AllocatedData &start_message, unique_ptr<TcpStream> stream);
	shared_ptr<WorkerQuery> AdmitQuery(StartQueryMessage message);
	shared_ptr<WorkerQuery> FindQuery(const string &query_id) const;
	// Returns why the Worker accepts no queries, or an empty string. Must hold the lock.
	string FindProblem() const;
	// Counts queries that have not yet stopped. Must hold the lock.
	idx_t CountActiveQueries() const;

	DatabaseInstance &db;
	const TransportSettings settings;
	const idx_t max_waiting_connections;
	const uint32_t first_message_timeout_ms;
	TcpListener listener;

	mutable std::mutex lock;
	std::condition_variable query_ended;
	unordered_map<string, shared_ptr<WorkerQuery>> queries;
	std::list<Connection> connections;
	// How many statements want the Worker to stop
	idx_t draining = 0;
	bool stopping = false;
	std::mutex stop_lock;
	bool stopped = false;

	std::thread accept_thread;
};

} // namespace duckskein
} // namespace duckdb
