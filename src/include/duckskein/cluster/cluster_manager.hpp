#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/execution/worker_server.hpp"

#include <chrono>
#include <mutex>

namespace duckdb {
namespace duckskein {

struct Cluster {
	string name;
	// The endpoints
	vector<string> workers;
};

// What a Worker has replied when it was asked for its state.
struct WorkerStatus {
	string endpoint;
	// Why the Worker cannot take part in queries, or an empty string if it can
	string problem;
	string build_id;
	idx_t active_queries = 0;
	double round_trip_ms = 0;
};

// The clusters that a database instance can use, and the Worker that it runs itself. Each instance has its own: nodes
// do not tell each other about clusters, and closing the database forgets them.
class ClusterManager : public ObjectCacheEntry {
public:
	static constexpr const char *DEFAULT_ENDPOINT = "127.0.0.1:7400";

	explicit ClusterManager(DatabaseInstance &db);

	static shared_ptr<ClusterManager> Get(DatabaseInstance &db);

	// Returns the endpoint.
	string StartWorker(const string &endpoint);
	// Starts the Worker using explicit transport settings without reading DBConfig.
	string StartWorker(const string &endpoint, const TransportSettings &settings);
	// Lets the running queries continue for `wait_ms`, then ends them. Returns whether there was a Worker.
	bool StopWorker(ClientContext &context, uint32_t wait_ms);
	// Snapshot of this process's local Worker endpoint and stopping state.
	struct LocalWorkerState {
		string endpoint;
		bool stopping = false;
	};

	// Active Worker endpoint of this process, or empty if none is running.
	string WorkerEndpoint() const;
	// Atomic snapshot of the local Worker endpoint and whether it is draining or stopping.
	LocalWorkerState GetLocalWorkerState() const;
	// Active queries currently running on this process's Worker.
	idx_t ActiveWorkerQueries() const;

	// The new cluster has the Worker of this process, which is started if there is none.
	Cluster CreateCluster(const string &name);
	Cluster DropCluster(const string &name);
	Cluster AddWorker(const string &name, const string &endpoint);
	Cluster RemoveWorker(const string &name, const string &endpoint);
	// Probes all given endpoints in parallel using `settings` without mutating DBConfig or the availability cache.
	void VerifyWorkers(const vector<string> &endpoints, const TransportSettings &settings) const;
	// Installs restored clusters atomically; optionally resets cached Worker availability after transport changes.
	void RestoreClusters(const vector<Cluster> &restored, bool reset_availability_cache = false);

	vector<Cluster> ListClusters() const;
	// If `name` is empty, returns the only cluster. Fails if there is no such cluster.
	Cluster GetCluster(const string &name) const;

	// Asks all Workers of a cluster at the same time.
	vector<WorkerStatus> AskWorkers(const Cluster &cluster);
	// Returns the endpoints of the Workers that can take part in a query. Replies that are not old count.
	vector<string> FindAvailableWorkers(const Cluster &cluster);
	// Marks a Worker unavailable right away when a query loses contact with it, avoiding stale cached availability.
	void MarkUnavailable(const string &endpoint);

	static string ObjectType() {
		return "duckskein_cluster_manager";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// never evicted
		return optional_idx();
	}

private:
	struct Reply {
		bool available = false;
		std::chrono::steady_clock::time_point time;
	};

	Cluster &FindCluster(const string &name);

	DatabaseInstance &db;

	mutable std::mutex lock;
	shared_ptr<WorkerServer> server;
	case_insensitive_tree_t<Cluster> clusters;
	// By endpoint
	unordered_map<string, Reply> replies;
};

} // namespace duckskein
} // namespace duckdb
