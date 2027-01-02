#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/execution/worker_server.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace duckdb {
namespace duckskein {

class MetricsRegistry;
class PeerMultiplexer;

struct Cluster {
	string name;
	// The endpoints
	vector<string> workers;
};

// What a Worker has replied when it was asked for its state.
struct WorkerStatus {
	string endpoint;
	string advertise_endpoint;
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
	~ClusterManager() override;

	static shared_ptr<ClusterManager> Get(DatabaseInstance &db);

	// Returns the advertised endpoint (bind == advertise; rejects wildcard addresses).
	string StartWorker(const string &endpoint);
	// Starts the Worker using explicit transport settings without reading DBConfig (bind == advertise).
	string StartWorker(const string &endpoint, const TransportSettings &settings);
	// Binds `bind_endpoint` (may be wildcard "0.0.0.0:port" or "[::]:port") and advertises `advertise_endpoint`.
	// When `advertise_endpoint` has port 0, fills in the actual bound ephemeral port.
	string StartWorker(const string &bind_endpoint, const string &advertise_endpoint);
	string StartWorker(const string &bind_endpoint, const string &advertise_endpoint,
	                   const TransportSettings &settings);
	// Lets the running queries continue for `wait_ms`, then ends them. Returns whether there was a Worker.
	bool StopWorker(ClientContext &context, uint32_t wait_ms);
	// Snapshot of this process's local Worker advertised/bind endpoints, transport settings, and stopping state.
	struct LocalWorkerState {
		string endpoint;
		string bind_endpoint;
		TransportSettings settings;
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
	// Clears all cached Worker availability replies (e.g. when global TLS settings change).
	void InvalidateAvailabilityCache();
	// Adjusts the background heartbeat interval and wakes the heartbeat thread (useful for tests).
	void SetHeartbeatInterval(std::chrono::milliseconds interval);
	// Number of completed background heartbeat cycles.
	idx_t HeartbeatTicks() const;
	// Blocks until at least `target_ticks` background heartbeat cycles have completed or `timeout` elapses.
	bool WaitForHeartbeatTick(idx_t target_ticks, std::chrono::milliseconds timeout);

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
		uint64_t seq = 0;
	};

	string StartWorkerEndpoints(const Endpoint &bind_endpoint, const Endpoint &advertise_endpoint,
	                            const TransportSettings &settings);
	Cluster &FindCluster(const string &name);
	// Removes cached reply/invalidation state for endpoints no longer referenced by any cluster. Caller holds `lock`.
	void PruneUnusedRepliesLocked();
	// Starts the background heartbeat thread lazily once clusters exist. Caller must NOT hold `lock`.
	void EnsureHeartbeatStarted();
	void StopHeartbeat();
	void HeartbeatLoop();

	DatabaseInstance &db;

	mutable std::mutex lock;
	shared_ptr<WorkerServer> server;
	case_insensitive_tree_t<Cluster> clusters;
	// By endpoint
	unordered_map<string, Reply> replies;
	// Per-endpoint invalidation sequence bumped by StartWorker/StopWorker so only that endpoint's in-flight probes
	// are ignored without discarding fresh replies for unrelated Workers.
	unordered_map<string, uint64_t> invalidated_seq;
	// Monotonic counter incremented on every write to `replies` or `invalidated_seq` so stale in-flight probes cannot
	// clobber fresher updates even within the same monotonic clock tick.
	uint64_t reply_seq = 0;
	// Incremented on full availability cache resets (RestoreClusters, global TLS setting changes) so stale in-flight
	// probes using old transport settings cannot re-insert outdated results.
	uint64_t replies_epoch = 0;

	// Background heartbeat state: multiplexer and metrics are cached on a foreground thread before spawning so
	// HeartbeatLoop never touches db.GetObjectCache() during DatabaseInstance teardown.
	shared_ptr<PeerMultiplexer> heartbeat_mux;
	shared_ptr<MetricsRegistry> heartbeat_metrics;
	std::condition_variable heartbeat_cv;
	std::chrono::milliseconds heartbeat_interval {std::chrono::seconds(2)};
	idx_t heartbeat_ticks = 0;
	bool heartbeat_stopping = false;
	std::atomic<bool> heartbeat_stop_flag {false};
	std::thread heartbeat_thread;
};

} // namespace duckskein
} // namespace duckdb
