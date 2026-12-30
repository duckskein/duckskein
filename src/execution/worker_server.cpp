#include "duckskein/execution/worker_server.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"

#include <algorithm>
#include <chrono>

namespace duckdb {
namespace duckskein {

WorkerServer::WorkerServer(DatabaseInstance &db_p, const Endpoint &endpoint, idx_t max_waiting_connections_p,
                           uint32_t first_message_timeout_ms_p)
    : WorkerServer(db_p, endpoint, TransportSettings::Read(db_p), max_waiting_connections_p,
                   first_message_timeout_ms_p) {
}

WorkerServer::WorkerServer(DatabaseInstance &db_p, const Endpoint &endpoint, const TransportSettings &settings_p,
                           idx_t max_waiting_connections_p, uint32_t first_message_timeout_ms_p)
    : db(db_p), settings(settings_p), max_waiting_connections(max_waiting_connections_p),
      first_message_timeout_ms(first_message_timeout_ms_p), listener(endpoint, settings),
      state(make_shared_ptr<State>()) {
	// The thread may start when the database is closing already, and could not get a reference to it then.
	const weak_ptr<DatabaseInstance> weak_db = db.shared_from_this();
	accept_thread = std::thread([this, weak_db]() { AcceptConnections(weak_db); });
}

WorkerServer::~WorkerServer() {
	Stop();
}

void WorkerServer::Stop() {
	std::lock_guard<std::mutex> stop_guard(stop_lock);
	if (stopped) {
		return;
	}
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->stopping = true;
	}
	state->query_ended.notify_all();
	listener.Stop();
	if (accept_thread.joinable()) {
		accept_thread.join();
	}
	listener.Close();
	std::list<shared_ptr<Connection>> to_join;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		for (const auto &connection : state->connections) {
			if (connection->waiting) {
				connection->waiting->Close();
			}
			if (connection->idle) {
				connection->idle->Close();
			}
		}
		for (auto &query : state->queries) {
			query.second->Abort();
		}
		to_join.swap(state->connections);
	}
	// No thread adds connections any more.
	for (const auto &connection : to_join) {
		if (connection->thread.get_id() == std::this_thread::get_id()) {
			// The user has closed the database while this thread was still busy, so the thread closes it at its end.
			connection->thread.detach();
		} else {
			connection->thread.join();
		}
	}
	stopped = true;
}

bool WorkerServer::IsStopping() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->draining > 0 || state->stopping;
}

void WorkerServer::Drain(ClientContext &context, uint32_t wait_ms) {
	constexpr std::chrono::milliseconds CHECK_INTERVAL(100);
	const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
	std::unique_lock<std::mutex> guard(state->lock);
	state->draining++;
	try {
		while (!state->stopping && !state->queries.empty() && std::chrono::steady_clock::now() < end) {
			state->query_ended.wait_until(guard, MinValue(end, std::chrono::steady_clock::now() + CHECK_INTERVAL));
			context.BlockingInterruptCheck();
		}
	} catch (const std::exception &) {
		state->draining--;
		throw;
	}
}

void WorkerServer::AcceptConnections(const weak_ptr<DatabaseInstance> &weak_db) {
	while (true) {
		try {
			auto stream = listener.Accept();
			if (!stream) {
				return;
			}
			DropFinishedConnections();
			StartConnection(weak_db, std::move(stream));
		} catch (const std::exception &) {
			// The process has no file descriptor, thread or memory left for the connection. Others have to end first.
			std::this_thread::sleep_for(std::chrono::milliseconds(100));
		}
	}
}

void WorkerServer::StartConnection(const weak_ptr<DatabaseInstance> &weak_db, unique_ptr<TcpStream> stream) {
	auto conn = make_shared_ptr<Connection>();
	conn->waiting = stream.get();
	const auto server_state = state;
	const auto serve = [this, server_state, conn, weak_db](unique_ptr<TcpStream> stream) {
		try {
			ServeConnection(server_state, *conn, weak_db, stream);
		} catch (const std::exception &) {
			// Whoever connected is gone, or does not speak our protocol.
		}
		// Never touch `this` after ServeConnection: releasing the last open_db inside the loop may have already
		// destroyed `WorkerServer` synchronously on this detached thread.
		std::lock_guard<std::mutex> guard(server_state->lock);
		conn->waiting = nullptr;
		conn->idle = nullptr;
		conn->finished = true;
	};
	std::lock_guard<std::mutex> guard(state->lock);
	if (state->stopping) {
		return;
	}
	const auto waiting = std::count_if(state->connections.begin(), state->connections.end(),
	                                   [](const shared_ptr<Connection> &other) { return other->waiting != nullptr; });
	if (NumericCast<idx_t>(waiting) >= max_waiting_connections) {
		return;
	}
	conn->thread = std::thread(serve, std::move(stream));
	state->connections.push_back(std::move(conn));
}

void WorkerServer::DropFinishedConnections() {
	std::lock_guard<std::mutex> guard(state->lock);
	for (auto it = state->connections.begin(); it != state->connections.end();) {
		if ((*it)->finished) {
			// To wait for the thread could be a deadlock: it may be closing the database, which waits for this thread.
			(*it)->thread.detach();
			it = state->connections.erase(it);
		} else {
			++it;
		}
	}
}

void WorkerServer::ServeConnection(const shared_ptr<State> &server_state, Connection &connection,
                                   const weak_ptr<DatabaseInstance> &weak_db, unique_ptr<TcpStream> &stream) {
	stream->AcceptTls(first_message_timeout_ms);
	bool first_session = true;
	while (stream) {
		const uint32_t read_timeout_ms = first_session ? first_message_timeout_ms : KEEPALIVE_IDLE_TIMEOUT_MS;
		if (!first_session) {
			std::lock_guard<std::mutex> guard(server_state->lock);
			if (server_state->stopping) {
				return;
			}
			// If at the idle connection cap, evict the oldest idle connection rather than killing this freshly
			// active keep-alive stream that just completed SESSION_END.
			idx_t idle_count = 0;
			optional_ptr<Connection> oldest_idle;
			for (const auto &other : server_state->connections) {
				if (other->idle) {
					idle_count++;
					if (!oldest_idle || other->idle_since < oldest_idle->idle_since) {
						oldest_idle = other.get();
					}
				}
			}
			if (idle_count >= MAX_IDLE_CONNECTIONS) {
				if (oldest_idle && oldest_idle->idle) {
					oldest_idle->idle->Close();
					oldest_idle->idle = nullptr;
				} else {
					return;
				}
			}
			connection.waiting = nullptr;
			connection.idle = stream.get();
			connection.idle_since = std::chrono::steady_clock::now();
		}
		const auto clear_waiting = [&]() {
			std::lock_guard<std::mutex> guard(server_state->lock);
			connection.waiting = nullptr;
		};
		// Never hold shared_ptr<DatabaseInstance> while awaiting the next frame, so idle pooled sockets (including
		// loopback sockets from this process's own ConnectionPool) cannot pin DatabaseInstance alive.
		const bool ready = stream->WaitReadable(read_timeout_ms);
		{
			std::lock_guard<std::mutex> guard(server_state->lock);
			const bool evicted = !first_session && !connection.idle;
			connection.idle = nullptr;
			if (!ready || evicted || server_state->stopping) {
				connection.waiting = nullptr;
				return;
			}
			// Keep `waiting` registered across ReadFrame and short control writes (HELLO_REPLY / rejected START_QUERY)
			// so Stop() can interrupt stalled writes immediately.
			connection.waiting = stream.get();
		}
		{
			const auto open_db = weak_db.lock();
			if (!open_db) {
				clear_waiting();
				return;
			}
			// Clear `connection.waiting` before `open_db` (or `stream`) is ever destroyed on normal exit or throw, so
			// Stop() can never call Close() on a freed TcpStream.
			struct WaitingGuard {
				const shared_ptr<State> &server_state;
				Connection &connection;
				~WaitingGuard() {
					std::lock_guard<std::mutex> guard(server_state->lock);
					connection.waiting = nullptr;
				}
			} waiting_guard {server_state, connection};
			Frame first;
			if (!stream->ReadFrame(BufferAllocator::Get(*open_db), first, first_message_timeout_ms)) {
				return;
			}
			{
				std::lock_guard<std::mutex> guard(server_state->lock);
				if (server_state->stopping) {
					return;
				}
			}
			first_session = false;
			switch (static_cast<MessageType>(first.type)) {
			case MessageType::HELLO:
				ReplyToHello(*stream);
				break;
			case MessageType::START_QUERY:
				stream = ServeQuery(connection, first.payload, std::move(stream));
				break;
			case MessageType::JOIN_QUERY: {
				const auto join = DecodeMessage<JoinQueryMessage>(first.payload);
				if (const auto query = FindQuery(join.query_id)) {
					clear_waiting();
					stream = query->ServeWorker(join.position, std::move(stream));
				} else {
					clear_waiting();
					stream.reset();
				}
				break;
			}
			default:
				clear_waiting();
				stream.reset();
				break;
			}
		}
		// `open_db` has been released; check `server_state->stopping` before touching `this` on the next iteration.
		std::lock_guard<std::mutex> guard(server_state->lock);
		if (server_state->stopping) {
			return;
		}
	}
}

void WorkerServer::ReplyToHello(TcpStream &stream) {
	HelloReply reply;
	reply.build_id = LocalBuildId();
	{
		std::lock_guard<std::mutex> guard(state->lock);
		reply.active_queries = CountActiveQueries();
		reply.problem = FindProblem();
	}
	WriteMessage(stream, MessageType::HELLO_REPLY, reply);
}

unique_ptr<TcpStream> WorkerServer::ServeQuery(Connection &connection, const AllocatedData &start_message,
                                               unique_ptr<TcpStream> stream) {
	// Always clear `connection.waiting` before by-value parameter `stream` is destroyed on rejection or throw.
	struct ClearWaiting {
		const shared_ptr<State> &server_state;
		Connection &connection;
		~ClearWaiting() {
			std::lock_guard<std::mutex> guard(server_state->lock);
			connection.waiting = nullptr;
		}
	} clear_waiting {state, connection};
	shared_ptr<WorkerQuery> query;
	try {
		StartQueryMessage::CheckBuild(start_message);
		query = AdmitQuery(DecodeMessage<StartQueryMessage>(start_message));
	} catch (const std::exception &ex) {
		WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {ErrorData(ex)});
		return nullptr;
	}
	{
		std::lock_guard<std::mutex> guard(state->lock);
		connection.waiting = nullptr;
	}
	auto reusable = query->ServeCoordinator(std::move(stream));
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->queries.erase(query->Id());
	}
	state->query_ended.notify_all();
	return reusable;
}

shared_ptr<WorkerQuery> WorkerServer::AdmitQuery(StartQueryMessage message) {
	const auto metrics = MetricsRegistry::Get(db);
	const auto check_admission = [&](const string &query_id, idx_t max_concurrent) {
		const auto problem = FindProblem();
		if (!problem.empty()) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                    "cannot use the Worker " + BoundEndpoint().ToString() + ": " + problem);
		}
		if (max_concurrent > 0 && CountActiveQueries() >= max_concurrent) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED, "MAX_CONCURRENT_QUERIES_EXCEEDED",
			                    StringUtil::Format("the Worker %s is at its limit of %llu concurrent queries",
			                                       BoundEndpoint().ToString(), max_concurrent));
		}
		if (state->queries.count(query_id) > 0) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::EXCHANGE_FAILED, "DUPLICATE_QUERY",
			    "the Worker " + BoundEndpoint().ToString() +
			        " already takes part in the query; the cluster has it twice, under different names");
		}
	};
	// Pre-check admission before constructing WorkerQuery (which opens a secret session/transaction for remote spools).
	{
		const auto max_concurrent = GetMaxConcurrentQueries(db);
		std::lock_guard<std::mutex> guard(state->lock);
		check_admission(message.query_id, max_concurrent);
	}
	auto query = make_shared_ptr<WorkerQuery>(db, settings, std::move(message));
	// Re-check atomically under lock before registering, in case stopping or another query arrived concurrently.
	const auto max_concurrent = GetMaxConcurrentQueries(db);
	std::lock_guard<std::mutex> guard(state->lock);
	check_admission(query->Id(), max_concurrent);
	state->queries.emplace(query->Id(), query);
	metrics->RecordWorkerQueryAdmitted();
	return query;
}

idx_t WorkerServer::ActiveQueries() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return CountActiveQueries();
}

idx_t WorkerServer::CountActiveQueries() const {
	return NumericCast<idx_t>(std::count_if(state->queries.begin(), state->queries.end(),
	                                        [](const auto &query) { return !query.second->HasStopped(); }));
}

shared_ptr<WorkerQuery> WorkerServer::FindQuery(const string &query_id) const {
	std::lock_guard<std::mutex> guard(state->lock);
	const auto entry = state->queries.find(query_id);
	return entry == state->queries.end() ? nullptr : entry->second;
}

string WorkerServer::FindProblem() const {
	if (state->draining > 0 || state->stopping) {
		return "it is stopping";
	}
	return ValidChecker::IsInvalidated(db) ? ValidChecker::InvalidatedMessage(db) : string();
}

} // namespace duckskein
} // namespace duckdb
