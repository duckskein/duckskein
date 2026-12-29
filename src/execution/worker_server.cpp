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
      first_message_timeout_ms(first_message_timeout_ms_p), listener(endpoint, settings) {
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
		std::lock_guard<std::mutex> guard(lock);
		stopping = true;
	}
	query_ended.notify_all();
	listener.Stop();
	if (accept_thread.joinable()) {
		accept_thread.join();
	}
	listener.Close();
	{
		std::lock_guard<std::mutex> guard(lock);
		for (auto &connection : connections) {
			if (connection.waiting) {
				connection.waiting->Close();
			}
		}
		for (auto &query : queries) {
			query.second->Abort();
		}
	}
	// No thread adds connections any more.
	for (auto &connection : connections) {
		if (connection.thread.get_id() == std::this_thread::get_id()) {
			// The user has closed the database while this thread was still busy, so the thread closes it at its end.
			connection.thread.detach();
		} else {
			connection.thread.join();
		}
	}
	connections.clear();
	stopped = true;
}

bool WorkerServer::IsStopping() const {
	std::lock_guard<std::mutex> guard(lock);
	return draining > 0 || stopping;
}

void WorkerServer::Drain(ClientContext &context, uint32_t wait_ms) {
	constexpr std::chrono::milliseconds CHECK_INTERVAL(100);
	const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
	std::unique_lock<std::mutex> guard(lock);
	draining++;
	try {
		while (!stopping && !queries.empty() && std::chrono::steady_clock::now() < end) {
			query_ended.wait_until(guard, MinValue(end, std::chrono::steady_clock::now() + CHECK_INTERVAL));
			context.BlockingInterruptCheck();
		}
	} catch (const std::exception &) {
		draining--;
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
	std::list<Connection> added(1);
	auto &connection = added.front();
	connection.waiting = stream.get();
	const auto serve = [this, &connection, weak_db](unique_ptr<TcpStream> stream) {
		// Keeps the database open while the thread uses it. This thread closes it if the user has done so meanwhile.
		const auto open_db = weak_db.lock();
		if (open_db) {
			try {
				ServeConnection(connection, stream);
			} catch (const std::exception &) {
				// Whoever connected is gone, or does not speak our protocol.
			}
		}
		std::lock_guard<std::mutex> guard(lock);
		connection.waiting = nullptr;
		connection.finished = true;
	};
	std::lock_guard<std::mutex> guard(lock);
	const auto waiting = std::count_if(connections.begin(), connections.end(),
	                                   [](const Connection &other) { return other.waiting != nullptr; });
	if (NumericCast<idx_t>(waiting) >= max_waiting_connections) {
		return;
	}
	connection.thread = std::thread(serve, std::move(stream));
	connections.splice(connections.end(), added);
}

void WorkerServer::DropFinishedConnections() {
	std::lock_guard<std::mutex> guard(lock);
	for (auto connection = connections.begin(); connection != connections.end();) {
		if (connection->finished) {
			// To wait for the thread could be a deadlock: it may be closing the database, which waits for this thread.
			connection->thread.detach();
			connection = connections.erase(connection);
		} else {
			connection++;
		}
	}
}

void WorkerServer::ServeConnection(Connection &connection, unique_ptr<TcpStream> &stream) {
	Frame first;
	stream->AcceptTls(first_message_timeout_ms);
	if (!stream->ReadFrame(BufferAllocator::Get(db), first, first_message_timeout_ms)) {
		return;
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		connection.waiting = nullptr;
		if (stopping) {
			return;
		}
	}
	switch (static_cast<MessageType>(first.type)) {
	case MessageType::HELLO:
		ReplyToHello(*stream);
		break;
	case MessageType::START_QUERY:
		ServeQuery(first.payload, std::move(stream));
		break;
	case MessageType::JOIN_QUERY: {
		const auto join = DecodeMessage<JoinQueryMessage>(first.payload);
		if (const auto query = FindQuery(join.query_id)) {
			query->ServeWorker(join.position, std::move(stream));
		}
		break;
	}
	default:
		break;
	}
}

void WorkerServer::ReplyToHello(TcpStream &stream) {
	HelloReply reply;
	reply.build_id = LocalBuildId();
	{
		std::lock_guard<std::mutex> guard(lock);
		reply.active_queries = CountActiveQueries();
		reply.problem = FindProblem();
	}
	WriteMessage(stream, MessageType::HELLO_REPLY, reply);
}

void WorkerServer::ServeQuery(const AllocatedData &start_message, unique_ptr<TcpStream> stream) {
	shared_ptr<WorkerQuery> query;
	try {
		StartQueryMessage::CheckBuild(start_message);
		query = AdmitQuery(DecodeMessage<StartQueryMessage>(start_message));
	} catch (const std::exception &ex) {
		WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {ErrorData(ex)});
		return;
	}
	query->ServeCoordinator(std::move(stream));
	{
		std::lock_guard<std::mutex> guard(lock);
		queries.erase(query->Id());
	}
	query_ended.notify_all();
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
		if (queries.count(query_id) > 0) {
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
		std::lock_guard<std::mutex> guard(lock);
		check_admission(message.query_id, max_concurrent);
	}
	auto query = make_shared_ptr<WorkerQuery>(db, settings, std::move(message));
	// Re-check atomically under lock before registering, in case stopping or another query arrived concurrently.
	const auto max_concurrent = GetMaxConcurrentQueries(db);
	std::lock_guard<std::mutex> guard(lock);
	check_admission(query->Id(), max_concurrent);
	queries.emplace(query->Id(), query);
	metrics->RecordWorkerQueryAdmitted();
	return query;
}

idx_t WorkerServer::ActiveQueries() const {
	std::lock_guard<std::mutex> guard(lock);
	return CountActiveQueries();
}

idx_t WorkerServer::CountActiveQueries() const {
	return NumericCast<idx_t>(
	    std::count_if(queries.begin(), queries.end(), [](const auto &query) { return !query.second->HasStopped(); }));
}

shared_ptr<WorkerQuery> WorkerServer::FindQuery(const string &query_id) const {
	std::lock_guard<std::mutex> guard(lock);
	const auto entry = queries.find(query_id);
	return entry == queries.end() ? nullptr : entry->second;
}

string WorkerServer::FindProblem() const {
	if (draining > 0 || stopping) {
		return "it is stopping";
	}
	return ValidChecker::IsInvalidated(db) ? ValidChecker::InvalidatedMessage(db) : string();
}

} // namespace duckskein
} // namespace duckdb
