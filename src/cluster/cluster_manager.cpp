#include "duckskein/cluster/cluster_manager.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/database.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/network/link.hpp"

#include <algorithm>
#include <future>

namespace duckdb {
namespace duckskein {

namespace {

// How long a reply counts. A Worker that did not reply is left alone for longer, because every attempt can take
// PROBE_TIMEOUT_MS.
constexpr std::chrono::seconds AVAILABLE_FOR {2};
constexpr std::chrono::seconds UNAVAILABLE_FOR {10};
constexpr uint32_t PROBE_TIMEOUT_MS = 1000;

WorkerStatus AskWorker(const string &endpoint, const TransportSettings &settings) {
	WorkerStatus result;
	result.endpoint = endpoint;
	try {
		const auto start = std::chrono::steady_clock::now();
		const auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), settings, PROBE_TIMEOUT_MS);
		stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, PROBE_TIMEOUT_MS);
		Frame frame;
		if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, PROBE_TIMEOUT_MS)) {
			throw IOException("the Worker has closed the connection");
		}
		const auto reply = DecodeMessage<HelloReply>(frame.payload);
		const std::chrono::duration<double, std::milli> elapsed = std::chrono::steady_clock::now() - start;
		result.round_trip_ms = elapsed.count();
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

} // namespace

ClusterManager::ClusterManager(DatabaseInstance &db_p) : db(db_p) {
}

shared_ptr<ClusterManager> ClusterManager::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<ClusterManager>(ObjectType(), db);
}

string ClusterManager::StartWorker(const string &text) {
	const auto endpoint = Endpoint::Parse(text);
	std::lock_guard<std::mutex> guard(lock);
	if (server) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "WORKER_ALREADY_RUNNING",
		                    "this process already runs a Worker on " + server->BoundEndpoint().ToString());
	}
	server = make_shared_ptr<WorkerServer>(db, endpoint);
	const auto bound = server->BoundEndpoint().ToString();
	replies.erase(bound);
	return bound;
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
	const auto endpoint = stopped->BoundEndpoint().ToString();
	stopped->Drain(context, wait_ms);
	stopped->Stop();
	std::lock_guard<std::mutex> guard(lock);
	if (server.get() == stopped.get()) {
		server.reset();
	}
	replies.erase(endpoint);
	return true;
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
		                    "cannot use the Worker " + server->BoundEndpoint().ToString() + ": it is stopping");
	}
	Cluster cluster {name, {server->BoundEndpoint().ToString()}};
	clusters[name] = cluster;
	return cluster;
}

Cluster ClusterManager::DropCluster(const string &name) {
	std::lock_guard<std::mutex> guard(lock);
	auto dropped = FindCluster(name);
	clusters.erase(name);
	return dropped;
}

Cluster ClusterManager::AddWorker(const string &name, const string &text) {
	const auto endpoint = Endpoint::Parse(text).ToString();
	const auto status = AskWorker(endpoint, TransportSettings::Read(db));
	std::lock_guard<std::mutex> guard(lock);
	auto &cluster = FindCluster(name);
	if (std::find(cluster.workers.begin(), cluster.workers.end(), endpoint) != cluster.workers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_ALREADY_EXISTS, "",
		                    "the cluster '" + cluster.name + "' already has the Worker " + endpoint);
	}
	if (!status.problem.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
		                    "cannot use the Worker " + endpoint + ": " + status.problem);
	}
	cluster.workers.push_back(endpoint);
	replies[endpoint] = {true, std::chrono::steady_clock::now()};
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
	return cluster;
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
	const auto settings = TransportSettings::Read(db);
	vector<std::future<WorkerStatus>> pending;
	for (const auto &worker : cluster.workers) {
		pending.push_back(std::async(std::launch::async, AskWorker, worker, settings));
	}
	vector<WorkerStatus> result;
	for (auto &status : pending) {
		result.push_back(status.get());
	}
	const auto now = std::chrono::steady_clock::now();
	std::lock_guard<std::mutex> guard(lock);
	for (const auto &status : result) {
		replies[status.endpoint] = {status.problem.empty(), now};
	}
	return result;
}

vector<string> ClusterManager::FindAvailableWorkers(const Cluster &cluster) {
	const auto now = std::chrono::steady_clock::now();
	Cluster unknown {cluster.name, {}};
	{
		std::lock_guard<std::mutex> guard(lock);
		for (const auto &worker : cluster.workers) {
			const auto reply = replies.find(worker);
			if (reply == replies.end() ||
			    now - reply->second.time > (reply->second.available ? AVAILABLE_FOR : UNAVAILABLE_FOR)) {
				unknown.workers.push_back(worker);
			}
		}
	}
	if (!unknown.workers.empty()) {
		AskWorkers(unknown);
	}
	vector<string> result;
	std::lock_guard<std::mutex> guard(lock);
	for (const auto &worker : cluster.workers) {
		if (replies[worker].available) {
			result.push_back(worker);
		}
	}
	return result;
}

void ClusterManager::MarkUnavailable(const string &endpoint) {
	std::lock_guard<std::mutex> guard(lock);
	replies[endpoint] = {false, std::chrono::steady_clock::now()};
}

} // namespace duckskein
} // namespace duckdb
