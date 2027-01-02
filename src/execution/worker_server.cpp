#include "duckskein/execution/worker_server.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"

#include <algorithm>
#include <chrono>

namespace duckdb {
namespace duckskein {

namespace {

const Endpoint &ValidateBindAndAdvertise(const Endpoint &bind_endpoint, const Endpoint &advertise_endpoint,
                                         const TransportSettings &settings) {
	if (advertise_endpoint.IsWildcard()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "advertise endpoint '" + advertise_endpoint.ToString() + "' cannot be a wildcard address");
	}
	UsesTls(bind_endpoint, settings);
	UsesTls(advertise_endpoint, settings);
	return bind_endpoint;
}

Endpoint ResolveAdvertiseEndpoint(Endpoint advertise, const Endpoint &bound) {
	if (advertise.port == 0) {
		advertise.port = bound.port;
	}
	return advertise;
}

} // namespace

WorkerServer::State::State(DatabaseInstance &db_p)
    : db(db_p), weak_db(db_p.shared_from_this()), db_reaper(make_shared_ptr<WorkerDbReaper>()) {
}

WorkerServer::WorkerServer(DatabaseInstance &db_p, const Endpoint &endpoint, idx_t max_waiting_connections_p,
                           uint32_t first_message_timeout_ms_p)
    : WorkerServer(db_p, endpoint, endpoint, TransportSettings::Read(db_p), max_waiting_connections_p,
                   first_message_timeout_ms_p) {
}

WorkerServer::WorkerServer(DatabaseInstance &db_p, const Endpoint &endpoint, const TransportSettings &settings_p,
                           idx_t max_waiting_connections_p, uint32_t first_message_timeout_ms_p)
    : WorkerServer(db_p, endpoint, endpoint, settings_p, max_waiting_connections_p, first_message_timeout_ms_p) {
}

WorkerServer::WorkerServer(DatabaseInstance &db_p, const Endpoint &bind_endpoint_p,
                           const Endpoint &advertise_endpoint_p, const TransportSettings &settings_p,
                           idx_t max_waiting_connections_p, uint32_t first_message_timeout_ms_p)
    : db(db_p), max_waiting_connections(max_waiting_connections_p),
      first_message_timeout_ms(first_message_timeout_ms_p), reactor(IoReactor::Get(db_p)),
      task_pump(WorkerTaskPump::Get(db_p)), peer_mux(PeerMultiplexer::Get(db_p)), metrics(MetricsRegistry::Get(db_p)),
      listener(ValidateBindAndAdvertise(bind_endpoint_p, advertise_endpoint_p, settings_p), settings_p),
      advertise_endpoint(ResolveAdvertiseEndpoint(advertise_endpoint_p, listener.BoundEndpoint())),
      state(make_shared_ptr<State>(db_p)) {
	state->settings = settings_p;
	state->advertise_endpoint = advertise_endpoint.ToString();
	state->metrics = metrics;
	state->reactor = reactor;
	state->task_pump = task_pump;
	state->peer_mux = peer_mux;
	accept_thread = std::thread([this]() { AcceptConnections(); });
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

	vector<shared_ptr<MuxConnection>> conns_to_close;
	vector<shared_ptr<WorkerQuery>> queries_to_abort;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		conns_to_close.reserve(state->connections.size());
		for (auto &kv : state->connections) {
			conns_to_close.push_back(kv.second);
		}
		queries_to_abort.reserve(state->queries.size());
		for (auto &kv : state->queries) {
			queries_to_abort.push_back(kv.second);
		}
	}
	for (auto &conn : conns_to_close) {
		conn->RequestClose();
	}
	for (auto &query : queries_to_abort) {
		query->Abort();
	}
	// Release local refs before waiting so Stop() itself never pins a WorkerQuery/MuxConnection past db_reaper->Stop().
	conns_to_close.clear();
	queries_to_abort.clear();
	// Wait until every running WorkerQuery finishes teardown and destruction (including its PinnedDbReaperGuard
	// hand-off to db_reaper) AND every accepted MuxConnection completes OnClosed() on IoReactor.
	task_pump->WakeIfNeeded();
	{
		std::unique_lock<std::mutex> guard(state->lock);
		state->query_ended.wait(guard, [this]() {
			return state->queries.empty() && state->connections.empty() && state->finishing_queries == 0;
		});
	}
	// Stop the off-scheduler DatabaseInstance reaper strictly after all queries and connections have ended so no new
	// Drop() can arrive; detaches cleanly if Stop() itself is running on the reaper thread during ~DatabaseInstance().
	state->db_reaper->Stop();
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
		while (!state->stopping && (!state->queries.empty() || state->finishing_queries > 0) &&
		       std::chrono::steady_clock::now() < end) {
			state->query_ended.wait_until(guard, MinValue(end, std::chrono::steady_clock::now() + CHECK_INTERVAL));
			context.BlockingInterruptCheck();
		}
	} catch (const std::exception &) {
		state->draining--;
		throw;
	}
}

void WorkerServer::AcceptConnections() {
	while (true) {
		try {
			auto stream = listener.Accept();
			if (!stream) {
				return;
			}
			RegisterAccepted(std::move(stream));
		} catch (const std::exception &) {
			// The process has no file descriptor or memory left for the connection. Others have to end first.
			std::this_thread::sleep_for(std::chrono::milliseconds(100));
		}
	}
}

void WorkerServer::RegisterAccepted(unique_ptr<TcpStream> stream) {
	shared_ptr<MuxConnection> to_evict;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->stopping) {
			return;
		}
		idx_t waiting_count = 0;
		idx_t idle_count = 0;
		shared_ptr<MuxConnection> oldest_idle;
		for (const auto &kv : state->connections) {
			const auto &other = kv.second;
			if (other->IsClosing()) {
				continue;
			}
			if (!other->HasReceivedFirstFrame()) {
				waiting_count++;
			} else if (other->IsIdle()) {
				idle_count++;
				if (!oldest_idle || other->IdleSince() < oldest_idle->IdleSince()) {
					oldest_idle = other;
				}
			}
		}
		if (waiting_count >= max_waiting_connections) {
			return;
		}
		if (idle_count >= MAX_IDLE_CONNECTIONS && oldest_idle) {
			// Keep `oldest_idle` in `state->connections` until its OnClosed() callback erases it so Stop() waits for
			// all shard callbacks to finish before returning.
			to_evict = std::move(oldest_idle);
		}
	}
	if (to_evict) {
		to_evict->RequestClose();
	}

	// Capture only shared_ptr/weak_ptr to State (never `this` and never shared_ptr<DatabaseInstance>) so IoReactor
	// shard threads can never execute ~DatabaseInstance() while WorkerServer::Stop() fences all callbacks cleanly.
	const auto server_state = state;
	weak_ptr<State> weak_state = state;
	auto conn = make_shared_ptr<MuxConnection>(
	    reactor, std::move(stream), /*is_server=*/true, std::chrono::milliseconds(KEEPALIVE_IDLE_TIMEOUT_MS),
	    first_message_timeout_ms, &BufferAllocator::Get(db),
	    [server_state](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType type, AllocatedData payload) {
		    return HandleNewStream(server_state, c, sid, type, std::move(payload));
	    },
	    [weak_state](const MuxConnection &c) {
		    auto st = weak_state.lock();
		    if (!st) {
			    return;
		    }
		    bool notify = false;
		    {
			    std::lock_guard<std::mutex> guard(st->lock);
			    st->connections.erase(&c);
			    notify = st->stopping && st->connections.empty();
		    }
		    if (notify) {
			    st->query_ended.notify_all();
		    }
	    },
	    /*max_streams=*/4096,
	    [](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType type, const ErrorData &err) {
		    if (type == MessageType::START_QUERY) {
			    try {
				    c->SendOneShotReply(sid, MessageType::QUERY_FAILED, EncodeMessage(QueryFailedMessage {err}));
				    c->SendOneShotReply(sid, MessageType::QUERY_STOPPED, nullptr, /*close_after_write=*/sid == 0);
			    } catch (const std::exception &) {
			    }
		    } else if (sid != 0) {
			    c->SendOneShotReply(sid, MessageType::SESSION_END);
		    }
	    });

	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->stopping) {
			return;
		}
		state->connections.emplace(conn.get(), conn);
	}
	if (!conn->Start()) {
		bool notify = false;
		{
			std::lock_guard<std::mutex> guard(state->lock);
			state->connections.erase(conn.get());
			notify = state->stopping && state->connections.empty();
		}
		if (notify) {
			state->query_ended.notify_all();
		}
	}
}

shared_ptr<MuxStreamHandle> WorkerServer::HandleNewStream(const shared_ptr<State> &server_state,
                                                          const shared_ptr<MuxConnection> &conn, uint64_t stream_id,
                                                          MessageType type, AllocatedData payload) {
	{
		std::lock_guard<std::mutex> guard(server_state->lock);
		if (server_state->stopping) {
			return nullptr;
		}
	}
	auto &open_db = server_state->db;

	switch (type) {
	case MessageType::HELLO: {
		HelloReply reply;
		reply.build_id = LocalBuildId();
		reply.advertise_endpoint = server_state->advertise_endpoint;
		{
			std::lock_guard<std::mutex> guard(server_state->lock);
			reply.active_queries = CountActiveQueries(*server_state);
			reply.problem = FindProblem(*server_state, open_db);
		}
		conn->SendOneShotReply(stream_id, MessageType::HELLO_REPLY, EncodeMessage(reply));
		return nullptr;
	}
	case MessageType::START_QUERY: {
		auto send_start_failure = [&](const ErrorData &err) {
			try {
				conn->SendOneShotReply(stream_id, MessageType::QUERY_FAILED, EncodeMessage(QueryFailedMessage {err}));
				conn->SendOneShotReply(stream_id, MessageType::QUERY_STOPPED, nullptr,
				                       /*close_after_write=*/stream_id == 0);
			} catch (const std::exception &) {
				if (stream_id != 0) {
					try {
						conn->SendOneShotReply(stream_id, MessageType::SESSION_END);
					} catch (const std::exception &) {
					}
				} else {
					conn->RequestClose();
				}
			}
		};
		shared_ptr<WorkerQuery> query;
		try {
			StartQueryMessage::CheckBuild(payload);
			query = AdmitQuery(server_state, open_db, DecodeMessage<StartQueryMessage>(payload));
		} catch (const std::exception &ex) {
			send_start_failure(ErrorData(ex));
			return nullptr;
		}
		auto release_query_entry = [](const shared_ptr<State> &st, shared_ptr<WorkerQuery> ref) {
			shared_ptr<WorkerQuery> map_ref;
			{
				std::lock_guard<std::mutex> guard(st->lock);
				if (ref) {
					const auto it = st->queries.find(ref->Id());
					if (it != st->queries.end() && it->second == ref) {
						map_ref = std::move(it->second);
						st->queries.erase(it);
					}
				}
				st->finishing_queries++;
			}
			// Destroy WorkerQuery strictly outside st->lock while finishing_queries > 0 fences
			// WorkerServer::Stop() -> db_reaper->Stop().
			ref.reset();
			map_ref.reset();
			{
				std::lock_guard<std::mutex> guard(st->lock);
				st->finishing_queries--;
			}
			st->query_ended.notify_all();
		};
		try {
			auto handle = make_shared_ptr<MuxStreamHandle>(conn, stream_id, BufferAllocator::Get(open_db),
			                                               Link::DEFAULT_TIMEOUT_MS, nullptr, nullptr,
			                                               /*reused_connection=*/false, /*peer_end_grace_ms=*/0,
			                                               /*initially_connected=*/true);
			const bool keep_open = query->StartCoordinatorStream(
			    query, handle, [server_state, release_query_entry](shared_ptr<WorkerQuery> finished_query) {
				    release_query_entry(server_state, std::move(finished_query));
			    });
			return keep_open ? handle : nullptr;
		} catch (const std::exception &ex) {
			release_query_entry(server_state, std::move(query));
			send_start_failure(ErrorData(ex));
			return nullptr;
		}
	}
	case MessageType::JOIN_QUERY: {
		JoinQueryMessage join;
		try {
			join = DecodeMessage<JoinQueryMessage>(payload);
		} catch (const std::exception &) {
			conn->RequestClose();
			return nullptr;
		}
		const auto query = FindQuery(*server_state, join.query_id);
		if (!query) {
			if (stream_id == 0) {
				conn->RequestClose();
			} else {
				conn->SendOneShotReply(stream_id, MessageType::SESSION_END);
			}
			return nullptr;
		}
		auto handle = make_shared_ptr<MuxStreamHandle>(conn, stream_id, BufferAllocator::Get(open_db),
		                                               Link::DEFAULT_TIMEOUT_MS, nullptr, nullptr,
		                                               /*reused_connection=*/false, /*peer_end_grace_ms=*/1000,
		                                               /*initially_connected=*/true);
		if (!query->AttachPeerStream(join.position, handle)) {
			if (stream_id == 0) {
				conn->RequestClose();
			} else {
				conn->SendOneShotReply(stream_id, MessageType::SESSION_END);
			}
			return nullptr;
		}
		return handle;
	}
	case MessageType::STOP_QUERY:
		if (stream_id != 0) {
			conn->SendOneShotReply(stream_id, MessageType::QUERY_STOPPED);
		} else {
			conn->RequestClose();
		}
		return nullptr;
	default:
		if (stream_id == 0) {
			conn->RequestClose();
		}
		return nullptr;
	}
}

shared_ptr<WorkerQuery> WorkerServer::AdmitQuery(const shared_ptr<State> &server_state, DatabaseInstance &open_db,
                                                 StartQueryMessage message) {
	const auto &metrics = server_state->metrics;
	const auto check_admission = [&](const string &query_id, idx_t max_concurrent) {
		const auto problem = FindProblem(*server_state, open_db);
		if (!problem.empty()) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                    "cannot use the Worker " + server_state->advertise_endpoint + ": " + problem);
		}
		if (max_concurrent > 0 && CountActiveQueries(*server_state) >= max_concurrent) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED, "MAX_CONCURRENT_QUERIES_EXCEEDED",
			                    StringUtil::Format("the Worker %s is at its limit of %llu concurrent queries",
			                                       server_state->advertise_endpoint, max_concurrent));
		}
		if (server_state->queries.count(query_id) > 0) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::EXCHANGE_FAILED, "DUPLICATE_QUERY",
			    "the Worker " + server_state->advertise_endpoint +
			        " already takes part in the query; the cluster has it twice, under different names");
		}
	};
	struct PinnedDbGuard {
		shared_ptr<DatabaseInstance> db;
		shared_ptr<WorkerDbReaper> reaper;
		~PinnedDbGuard() {
			if (db && reaper) {
				reaper->Drop(std::move(db));
			}
		}
	};
	// Declare `pin_guard` strictly BEFORE `services` so if make_shared_ptr<WorkerQuery>() throws before constructing
	// WorkerQuery, ~WorkerRuntimeServices() runs while `pin_guard` still pins DatabaseInstance, then ~PinnedDbGuard()
	// hands the last DatabaseInstance ref off to WorkerDbReaper outside the IoReactor shard thread.
	PinnedDbGuard pin_guard;
	WorkerRuntimeServices services;
	{
		const auto max_concurrent = GetMaxConcurrentQueries(open_db);
		std::lock_guard<std::mutex> guard(server_state->lock);
		check_admission(message.query_id, max_concurrent);
		services.pinned_db = server_state->weak_db.lock();
		pin_guard.db = services.pinned_db;
		pin_guard.reaper = server_state->db_reaper;
		services.db_reaper = server_state->db_reaper;
		services.reactor = server_state->reactor.lock();
		services.task_pump = server_state->task_pump.lock();
		services.mux = server_state->peer_mux.lock();
		services.metrics = metrics;
		if (!services.pinned_db || !services.reactor || !services.task_pump || !services.mux) {
			metrics->RecordWorkerQueryRejected();
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                    "cannot use the Worker " + server_state->advertise_endpoint + ": it is stopping");
		}
	}
	auto query = make_shared_ptr<WorkerQuery>(open_db, server_state->settings, std::move(message), std::move(services));
	{
		const auto max_concurrent = GetMaxConcurrentQueries(open_db);
		std::lock_guard<std::mutex> guard(server_state->lock);
		check_admission(query->Id(), max_concurrent);
		server_state->queries.emplace(query->Id(), query);
		metrics->RecordWorkerQueryAdmitted();
	}
	return query;
}

idx_t WorkerServer::ActiveQueries() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return CountActiveQueries(*state);
}

idx_t WorkerServer::CountActiveQueries(const State &server_state) {
	return NumericCast<idx_t>(std::count_if(server_state.queries.begin(), server_state.queries.end(),
	                                        [](const auto &query) { return !query.second->HasStopped(); }));
}

shared_ptr<WorkerQuery> WorkerServer::FindQuery(const State &server_state, const string &query_id) {
	std::lock_guard<std::mutex> guard(server_state.lock);
	const auto entry = server_state.queries.find(query_id);
	return entry == server_state.queries.end() ? nullptr : entry->second;
}

string WorkerServer::FindProblem(const State &server_state, DatabaseInstance &open_db) {
	if (server_state.draining > 0 || server_state.stopping || server_state.weak_db.expired() ||
	    server_state.reactor.expired() || server_state.task_pump.expired() || server_state.peer_mux.expired()) {
		return "it is stopping";
	}
	return ValidChecker::IsInvalidated(open_db) ? ValidChecker::InvalidatedMessage(open_db) : string();
}

} // namespace duckskein
} // namespace duckdb
