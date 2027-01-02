#include "duckskein/cluster/cluster_manager.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/peer_multiplexer.hpp"

#include <algorithm>
#include <atomic>
#include <system_error>
#include <thread>

namespace duckdb {
namespace duckskein {

namespace {

// Cached replies stay valid on the query hot path while the background heartbeat refreshes them every 2s.
constexpr std::chrono::seconds HEARTBEAT_STALE_AFTER {10};
constexpr std::chrono::seconds UNAVAILABLE_FOR {10};
constexpr uint32_t PROBE_TIMEOUT_MS = 1000;
constexpr idx_t MAX_PROBE_CONCURRENCY = 16;

WorkerStatus AskWorker(DatabaseInstance &db, const string &endpoint, const TransportSettings &settings,
                       optional_ptr<PeerMultiplexer> mux = nullptr, optional_ptr<MetricsRegistry> metrics = nullptr,
                       const std::atomic<bool> *cancel = nullptr) {
	WorkerStatus result;
	try {
		result.endpoint = endpoint;
		const auto start = std::chrono::steady_clock::now();
		AllocatedData payload;
		if (mux) {
			payload = mux->SendHello(endpoint, settings, PROBE_TIMEOUT_MS, cancel, metrics);
		} else {
			auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), settings, PROBE_TIMEOUT_MS, cancel);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, PROBE_TIMEOUT_MS);
			Frame frame;
			if (!stream->ReadFrame(BufferAllocator::Get(db), frame, PROBE_TIMEOUT_MS,
			                       MuxConnection::MAX_HELLO_PAYLOAD_BYTES, /*total_deadline=*/true)) {
				throw ConnectionException("the Worker has closed the connection");
			}
			const auto reply_type = static_cast<MessageType>(frame.type);
			if (reply_type == MessageType::SESSION_END) {
				throw ConnectionException("the Worker ended the idle session before replying to HELLO");
			}
			if (reply_type != MessageType::HELLO_REPLY) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
				                    "unexpected frame type in HELLO reply");
			}
			payload = std::move(frame.payload);
		}
		const auto reply = DecodeMessage<HelloReply>(payload);
		const std::chrono::duration<double, std::milli> elapsed = std::chrono::steady_clock::now() - start;
		result.round_trip_ms = elapsed.count();
		result.advertise_endpoint = reply.advertise_endpoint;
		result.build_id = reply.build_id;
		result.active_queries = reply.active_queries;
		if (reply.build_id != LocalBuildId()) {
			result.problem = "it runs another build than this node, which is " + LocalBuildId();
		} else {
			result.problem = reply.problem;
		}
	} catch (const std::exception &ex) {
		result.problem = ErrorData(ex).RawMessage();
	}
	return result;
}

struct ProbeThreadJoiner {
	std::atomic<idx_t> &next_idx;
	idx_t end_idx;
	vector<std::thread> workers;

	void Join() {
		for (auto &worker : workers) {
			if (worker.joinable()) {
				worker.join();
			}
		}
		workers.clear();
	}

	~ProbeThreadJoiner() {
		next_idx.store(end_idx, std::memory_order_relaxed);
		Join();
	}
};

vector<WorkerStatus> ProbeWorkers(DatabaseInstance &db, const vector<string> &endpoints,
                                  const TransportSettings &settings, optional_ptr<PeerMultiplexer> mux = nullptr,
                                  optional_ptr<MetricsRegistry> metrics = nullptr,
                                  const std::atomic<bool> *stopping = nullptr) {
	vector<WorkerStatus> results(endpoints.size());
	if (endpoints.empty()) {
		return results;
	}
	const idx_t concurrency = MinValue<idx_t>(endpoints.size(), MAX_PROBE_CONCURRENCY);
	std::atomic<idx_t> next_idx {0};
	auto probe_loop = [&]() {
		while (true) {
			if (stopping && stopping->load(std::memory_order_relaxed)) {
				return;
			}
			const idx_t idx = next_idx.fetch_add(1);
			if (idx >= endpoints.size()) {
				return;
			}
			try {
				results[idx] = AskWorker(db, endpoints[idx], settings, mux, metrics, stopping);
			} catch (const std::exception &ex) {
				results[idx].problem = ex.what();
			}
		}
	};
	// Always join spawned probe threads even if OS thread creation fails partway through.
	ProbeThreadJoiner joiner {next_idx, endpoints.size(), {}};
	joiner.workers.reserve(concurrency - 1);
	for (idx_t i = 1; i < concurrency; i++) {
		try {
			joiner.workers.emplace_back(probe_loop);
		} catch (const std::system_error &) {
			break;
		}
	}
	probe_loop();
	// Join explicitly before returning so results cannot be moved before worker threads finish (e.g. without NRVO).
	joiner.Join();
	return results;
}

} // namespace

ClusterManager::ClusterManager(DatabaseInstance &db_p) : db(db_p) {
}

ClusterManager::~ClusterManager() {
	StopHeartbeat();
	// Stop the local WorkerServer before closing outbound multiplexed channels so active WorkerQueries tear down
	// cleanly instead of racing with a closed PeerMultiplexer or null ObjectCache during ~DatabaseInstance().
	if (server) {
		server->Stop();
	}
	if (heartbeat_mux) {
		heartbeat_mux->CloseAll();
	}
}

void ClusterManager::EnsureHeartbeatStarted() {
	auto mux = PeerMultiplexer::Get(db);
	auto metrics = MetricsRegistry::Get(db);
	std::lock_guard<std::mutex> guard(lock);
	if (heartbeat_stopping) {
		return;
	}
	if (!heartbeat_mux) {
		heartbeat_mux = std::move(mux);
	}
	if (!heartbeat_metrics) {
		heartbeat_metrics = std::move(metrics);
	}
	if (!heartbeat_thread.joinable()) {
		heartbeat_thread = std::thread([this]() { HeartbeatLoop(); });
	}
}

void ClusterManager::StopHeartbeat() {
	heartbeat_stop_flag.store(true, std::memory_order_release);
	{
		std::lock_guard<std::mutex> guard(lock);
		heartbeat_stopping = true;
	}
	heartbeat_cv.notify_all();
	if (heartbeat_thread.joinable()) {
		heartbeat_thread.join();
	}
}

void ClusterManager::HeartbeatLoop() {
	while (true) {
		vector<string> endpoints;
		shared_ptr<PeerMultiplexer> mux;
		shared_ptr<MetricsRegistry> metrics;
		uint64_t probe_epoch = 0;
		uint64_t probe_seq = 0;
		{
			std::unique_lock<std::mutex> guard(lock);
			const auto wait_for = heartbeat_interval;
			heartbeat_cv.wait_for(guard, wait_for,
			                      [this, wait_for]() { return heartbeat_stopping || heartbeat_interval != wait_for; });
			if (heartbeat_stopping) {
				return;
			}
			unordered_set<string> seen;
			for (const auto &entry : clusters) {
				for (const auto &worker : entry.second.workers) {
					if (seen.insert(worker).second) {
						endpoints.push_back(worker);
					}
				}
			}
			mux = heartbeat_mux;
			metrics = heartbeat_metrics;
			probe_epoch = replies_epoch;
			probe_seq = reply_seq;
		}
		if (!endpoints.empty()) {
			TransportSettings settings;
			bool allowed = true;
			try {
				settings = TransportSettings::Read(db);
			} catch (const std::exception &) {
				allowed = false;
			}
			if (allowed) {
				const auto results =
				    ProbeWorkers(db, endpoints, settings, mux.get(), metrics.get(), &heartbeat_stop_flag);
				if (heartbeat_stop_flag.load(std::memory_order_acquire)) {
					return;
				}
				const auto probe_done = std::chrono::steady_clock::now();
				vector<string> to_invalidate;
				{
					std::lock_guard<std::mutex> guard(lock);
					if (replies_epoch == probe_epoch) {
						unordered_set<string> active_endpoints;
						for (const auto &entry : clusters) {
							for (const auto &worker : entry.second.workers) {
								active_endpoints.insert(worker);
							}
						}
						for (const auto &status : results) {
							if (status.endpoint.empty() || active_endpoints.count(status.endpoint) == 0) {
								continue;
							}
							const auto existing = replies.find(status.endpoint);
							const auto inv = invalidated_seq.find(status.endpoint);
							// Never clobber a fresher update (e.g. MarkUnavailable or local Start/StopWorker)
							// recorded while this probe ran.
							if ((existing != replies.end() && existing->second.seq > probe_seq) ||
							    (inv != invalidated_seq.end() && inv->second > probe_seq)) {
								continue;
							}
							replies[status.endpoint] = {status.problem.empty(), probe_done, ++reply_seq};
							if (!status.problem.empty()) {
								to_invalidate.push_back(status.endpoint);
							}
						}
					}
				}
				if (mux) {
					for (const auto &endpoint : to_invalidate) {
						mux->Invalidate(endpoint);
					}
				}
			}
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			heartbeat_ticks++;
		}
		heartbeat_cv.notify_all();
	}
}

void ClusterManager::SetHeartbeatInterval(std::chrono::milliseconds interval) {
	{
		std::lock_guard<std::mutex> guard(lock);
		heartbeat_interval = MaxValue(interval, std::chrono::milliseconds(10));
	}
	heartbeat_cv.notify_all();
}

idx_t ClusterManager::HeartbeatTicks() const {
	std::lock_guard<std::mutex> guard(lock);
	return heartbeat_ticks;
}

bool ClusterManager::WaitForHeartbeatTick(idx_t target_ticks, std::chrono::milliseconds timeout) {
	std::unique_lock<std::mutex> guard(lock);
	heartbeat_cv.wait_for(guard, timeout,
	                      [this, target_ticks]() { return heartbeat_stopping || heartbeat_ticks >= target_ticks; });
	return heartbeat_ticks >= target_ticks;
}

shared_ptr<ClusterManager> ClusterManager::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<ClusterManager>(ObjectType(), db);
}

string ClusterManager::StartWorker(const string &text) {
	return StartWorker(text, TransportSettings::Read(db));
}

string ClusterManager::StartWorker(const string &text, const TransportSettings &settings) {
	const auto endpoint = Endpoint::Parse(text);
	return StartWorkerEndpoints(endpoint, endpoint, settings);
}

string ClusterManager::StartWorker(const string &bind_text, const string &advertise_text) {
	return StartWorker(bind_text, advertise_text, TransportSettings::Read(db));
}

string ClusterManager::StartWorker(const string &bind_text, const string &advertise_text,
                                   const TransportSettings &settings) {
	const auto bind_endpoint = Endpoint::ParseBind(bind_text);
	const auto advertise_endpoint = Endpoint::Parse(advertise_text);
	return StartWorkerEndpoints(bind_endpoint, advertise_endpoint, settings);
}

string ClusterManager::StartWorkerEndpoints(const Endpoint &bind_endpoint, const Endpoint &advertise_endpoint,
                                            const TransportSettings &settings) {
	std::lock_guard<std::mutex> guard(lock);
	if (server) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "WORKER_ALREADY_RUNNING",
		                    "this process already runs a Worker on " + server->AdvertiseEndpoint().ToString());
	}
	server = make_shared_ptr<WorkerServer>(db, bind_endpoint, advertise_endpoint, settings);
	const auto advertised = server->AdvertiseEndpoint().ToString();
	replies.erase(advertised);
	invalidated_seq[advertised] = ++reply_seq;
	return advertised;
}

bool ClusterManager::StopWorker(ClientContext &context, uint32_t wait_ms) {
	shared_ptr<WorkerServer> stopped;
	{
		std::lock_guard<std::mutex> guard(lock);
		stopped = server;
	}
	if (!stopped) {
		return false;
	}
	const auto endpoint = stopped->AdvertiseEndpoint().ToString();
	stopped->Drain(context, wait_ms);
	stopped->Stop();
	PeerMultiplexer::Get(db)->Invalidate(endpoint);
	std::lock_guard<std::mutex> guard(lock);
	if (server.get() == stopped.get()) {
		server.reset();
	}
	replies.erase(endpoint);
	invalidated_seq[endpoint] = ++reply_seq;
	return true;
}

string ClusterManager::WorkerEndpoint() const {
	std::lock_guard<std::mutex> guard(lock);
	return server ? server->AdvertiseEndpoint().ToString() : string();
}

ClusterManager::LocalWorkerState ClusterManager::GetLocalWorkerState() const {
	std::lock_guard<std::mutex> guard(lock);
	if (!server) {
		return {};
	}
	return {server->AdvertiseEndpoint().ToString(), server->BoundEndpoint().ToString(), server->Settings(),
	        server->IsStopping()};
}

idx_t ClusterManager::ActiveWorkerQueries() const {
	shared_ptr<WorkerServer> active;
	{
		std::lock_guard<std::mutex> guard(lock);
		active = server;
	}
	return active ? active->ActiveQueries() : 0;
}

Cluster &ClusterManager::FindCluster(const string &name) {
	const auto entry = clusters.find(name);
	if (entry == clusters.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "", "there is no cluster '" + name + "'");
	}
	return entry->second;
}

Cluster ClusterManager::CreateCluster(const string &name) {
	if (name.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CLUSTER_NAME",
		                    "the name of a cluster must not be empty");
	}
	Cluster cluster;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (clusters.count(name)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_ALREADY_EXISTS, "",
			                    "there already is a cluster '" + name + "'");
		}
		if (!server) {
			// On a free port, as every process of this machine may have a cluster of its own
			server = make_shared_ptr<WorkerServer>(db, Endpoint::Parse("127.0.0.1:0"));
		} else if (server->IsStopping()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                    "cannot use the Worker " + server->AdvertiseEndpoint().ToString() + ": it is stopping");
		}
		const auto advertised = server->AdvertiseEndpoint().ToString();
		cluster = Cluster {name, {advertised}};
		clusters[name] = cluster;
		replies[advertised] = {true, std::chrono::steady_clock::now(), ++reply_seq};
	}
	EnsureHeartbeatStarted();
	return cluster;
}

void ClusterManager::PruneUnusedRepliesLocked() {
	unordered_set<string> active;
	for (const auto &entry : clusters) {
		for (const auto &worker : entry.second.workers) {
			active.insert(worker);
		}
	}
	for (auto it = replies.begin(); it != replies.end();) {
		if (active.count(it->first) == 0) {
			it = replies.erase(it);
		} else {
			++it;
		}
	}
	for (auto it = invalidated_seq.begin(); it != invalidated_seq.end();) {
		if (active.count(it->first) == 0) {
			it = invalidated_seq.erase(it);
		} else {
			++it;
		}
	}
}

Cluster ClusterManager::DropCluster(const string &name) {
	std::lock_guard<std::mutex> guard(lock);
	auto dropped = FindCluster(name);
	clusters.erase(name);
	PruneUnusedRepliesLocked();
	return dropped;
}

Cluster ClusterManager::AddWorker(const string &name, const string &text) {
	const auto parsed = Endpoint::Parse(text);
	if (parsed.port == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "worker endpoint must have a non-zero port");
	}
	const auto endpoint = parsed.ToString();
	// Validate cluster existence and duplicate membership before performing any network I/O.
	{
		std::lock_guard<std::mutex> guard(lock);
		const auto &entry = FindCluster(name);
		if (std::find(entry.workers.begin(), entry.workers.end(), endpoint) != entry.workers.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_ALREADY_EXISTS, "",
			                    "the cluster '" + entry.name + "' already has the Worker " + endpoint);
		}
	}
	const auto mux = PeerMultiplexer::Get(db);
	const auto metrics = MetricsRegistry::Get(db);
	const auto status = AskWorker(db, endpoint, TransportSettings::Read(db), mux.get(), metrics.get());
	Cluster cluster;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &entry = FindCluster(name);
		if (std::find(entry.workers.begin(), entry.workers.end(), endpoint) != entry.workers.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_ALREADY_EXISTS, "",
			                    "the cluster '" + entry.name + "' already has the Worker " + endpoint);
		}
		if (!status.problem.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                    "cannot use the Worker " + endpoint + ": " + status.problem);
		}
		entry.workers.push_back(endpoint);
		replies[endpoint] = {true, std::chrono::steady_clock::now(), ++reply_seq};
		cluster = entry;
	}
	EnsureHeartbeatStarted();
	return cluster;
}

Cluster ClusterManager::RemoveWorker(const string &name, const string &text) {
	const auto endpoint = Endpoint::Parse(text).ToString();
	std::lock_guard<std::mutex> guard(lock);
	auto &cluster = FindCluster(name);
	const auto worker = std::find(cluster.workers.begin(), cluster.workers.end(), endpoint);
	if (worker == cluster.workers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_NOT_FOUND, "",
		                    "the cluster '" + cluster.name + "' has no Worker " + endpoint);
	}
	cluster.workers.erase(worker);
	PruneUnusedRepliesLocked();
	return cluster;
}

void ClusterManager::VerifyWorkers(const vector<string> &endpoints, const TransportSettings &settings) const {
	for (const auto &status : ProbeWorkers(db, endpoints, settings)) {
		if (!status.problem.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                    "cannot use the Worker " + status.endpoint + ": " + status.problem);
		}
	}
}

void ClusterManager::RestoreClusters(const vector<Cluster> &restored, bool reset_availability_cache) {
	bool has_clusters = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (reset_availability_cache) {
			replies.clear();
			invalidated_seq.clear();
			replies_epoch++;
		}
		for (const auto &cluster : restored) {
			clusters[cluster.name] = cluster;
		}
		has_clusters = !clusters.empty();
	}
	if (has_clusters) {
		EnsureHeartbeatStarted();
	}
}

vector<Cluster> ClusterManager::ListClusters() const {
	std::lock_guard<std::mutex> guard(lock);
	vector<Cluster> result;
	for (const auto &entry : clusters) {
		result.push_back(entry.second);
	}
	return result;
}

Cluster ClusterManager::GetCluster(const string &name) const {
	std::lock_guard<std::mutex> guard(lock);
	if (name.empty()) {
		if (clusters.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_REQUIRED, "",
			                    "there is no cluster; create one with CALL duckskein_create_cluster('name')");
		}
		if (clusters.size() > 1) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_AMBIGUOUS, "",
			                    "there are several clusters; choose one with SET duckskein_cluster = 'name'");
		}
		return clusters.begin()->second;
	}
	const auto entry = clusters.find(name);
	if (entry == clusters.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "", "there is no cluster '" + name + "'");
	}
	return entry->second;
}

vector<WorkerStatus> ClusterManager::AskWorkers(const Cluster &cluster) {
	const auto mux = PeerMultiplexer::Get(db);
	const auto metrics = MetricsRegistry::Get(db);
	uint64_t probe_epoch = 0;
	uint64_t probe_seq = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		probe_epoch = replies_epoch;
		probe_seq = reply_seq;
	}
	auto result = ProbeWorkers(db, cluster.workers, TransportSettings::Read(db), mux.get(), metrics.get());
	const auto now = std::chrono::steady_clock::now();
	vector<string> to_invalidate;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (replies_epoch == probe_epoch) {
			for (const auto &status : result) {
				const auto existing = replies.find(status.endpoint);
				const auto inv = invalidated_seq.find(status.endpoint);
				if ((existing != replies.end() && existing->second.seq > probe_seq) ||
				    (inv != invalidated_seq.end() && inv->second > probe_seq)) {
					continue;
				}
				replies[status.endpoint] = {status.problem.empty(), now, ++reply_seq};
				if (!status.problem.empty()) {
					to_invalidate.push_back(status.endpoint);
				}
			}
		}
	}
	for (const auto &endpoint : to_invalidate) {
		mux->Invalidate(endpoint);
	}
	return result;
}

vector<string> ClusterManager::FindAvailableWorkers(const Cluster &cluster) {
	const auto now = std::chrono::steady_clock::now();
	Cluster unknown {cluster.name, {}};
	uint64_t start_epoch = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		start_epoch = replies_epoch;
		for (const auto &worker : cluster.workers) {
			const auto reply = replies.find(worker);
			if (reply == replies.end() ||
			    now - reply->second.time > (reply->second.available ? HEARTBEAT_STALE_AFTER : UNAVAILABLE_FOR)) {
				unknown.workers.push_back(worker);
			}
		}
	}
	unordered_map<string, bool> fresh_available;
	if (!unknown.workers.empty()) {
		for (const auto &status : AskWorkers(unknown)) {
			fresh_available[status.endpoint] = status.problem.empty();
		}
	}
	vector<string> result;
	std::lock_guard<std::mutex> guard(lock);
	const bool epoch_unchanged = replies_epoch == start_epoch;
	for (const auto &worker : cluster.workers) {
		const auto it = replies.find(worker);
		if (it != replies.end()) {
			if (it->second.available) {
				result.push_back(worker);
			}
		} else if (epoch_unchanged) {
			const auto fresh = fresh_available.find(worker);
			if (fresh != fresh_available.end() && fresh->second) {
				result.push_back(worker);
			}
		}
	}
	return result;
}

void ClusterManager::MarkUnavailable(const string &endpoint) {
	shared_ptr<PeerMultiplexer> mux;
	{
		std::lock_guard<std::mutex> guard(lock);
		replies[endpoint] = {false, std::chrono::steady_clock::now(), ++reply_seq};
		mux = heartbeat_mux;
	}
	if (mux) {
		mux->Invalidate(endpoint);
	}
}

void ClusterManager::InvalidateAvailabilityCache() {
	std::lock_guard<std::mutex> guard(lock);
	replies.clear();
	invalidated_seq.clear();
	replies_epoch++;
}

} // namespace duckskein
} // namespace duckdb
