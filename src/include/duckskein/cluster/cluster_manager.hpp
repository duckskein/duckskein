#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/config.hpp"
#include "duckskein/error.hpp"

#include <chrono>
#include <condition_variable>
#include <functional>

namespace duckdb {
namespace duckskein {

// Canonical literal IP:port identity for a DuckSkein Worker (design doc 08 section 4).
struct NormalizedEndpoint {
	string host;
	uint16_t port = 7400;
	string canonical;
	bool is_ipv6 = false;
	bool is_loopback = false;
};

// Parses a literal IPv4:port or [IPv6]:port endpoint, normalizing IPv4-mapped IPv6 and RFC 5952 compression.
// Throws DuckSkein INVALID_ARGUMENT on hostnames, unspecified addresses, malformed brackets, or invalid ports.
NormalizedEndpoint ParseAndNormalizeEndpoint(const string &raw);

// Transport security mode resolved by ValidateTransportSecurity (design doc 12 section 3 & doc 14 section 1).
enum class TlsMode : uint8_t { MTLS = 0, PLAINTEXT_LOOPBACK = 1, INSECURE_PLAINTEXT = 2 };

const char *TlsModeToString(TlsMode mode);

// Enforces default non-loopback mTLS policy for both local listener activation and Coordinator outbound connections.
TlsMode ValidateTransportSecurity(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                  bool is_listener);

enum class WorkerServiceState : uint8_t { STOPPED = 0, STARTING = 1, READY = 2, DRAINING = 3 };

const char *WorkerServiceStateToString(WorkerServiceState state);

enum class WorkerAvailability : uint8_t { AVAILABLE = 0, UNAVAILABLE = 1, UNKNOWN = 2 };

const char *WorkerAvailabilityToString(WorkerAvailability status);

enum class ClusterSelectionSource : uint8_t { NATIVE_LOCAL = 0, EXPLICIT = 1, INFERRED_UNIQUE = 2 };

const char *ClusterSelectionSourceToString(ClusterSelectionSource source);

struct WorkerProbeResult {
	bool reachable = false;
	string advertised_endpoint;
	string worker_session_id;
	string protocol_version = "1";
	string core_build_id;
	string execution_profile_id;
	uint64_t active_query_count = 0;
	double rtt_ms = 0.0;
	bool catalog_parity = true;
	string detail;
};

using worker_probe_fn_t = std::function<WorkerProbeResult(const NormalizedEndpoint &, const GlobalWorkerSettings &)>;
using worker_service_start_fn_t =
    std::function<void(const NormalizedEndpoint &, const GlobalWorkerSettings &, TlsMode, const string &)>;
using worker_service_stop_fn_t = std::function<void()>;

struct WorkerServiceStatus {
	WorkerServiceState worker_state = WorkerServiceState::STOPPED;
	string endpoint;
	uint64_t active_query_count = 0;
	string message;
	string worker_session_id;
	TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
};

struct ClusterMutationResult {
	string cluster_name;
	string endpoint;
	uint64_t worker_count = 0;
	string operation;
};

struct ClusterSummaryRow {
	string name;
	uint64_t worker_count = 0;
	string local_endpoint;
};

struct WorkerStatusRow {
	string cluster_name;
	string endpoint;
	bool is_local = false;
	WorkerAvailability status = WorkerAvailability::UNKNOWN;
	string reason;
	timestamp_t checked_at = timestamp_t::epoch();
	bool has_checked_at = false;
	string execution_profile_id;
	uint64_t active_query_count = 0;
	bool has_active_query_count = false;
};

struct ExplainClusterSnapshot {
	bool has_any_clusters = false;
	bool resolved_cluster = false;
	ClusterSummaryRow summary;
	vector<WorkerStatusRow> workers;
};

struct ClusterCheckRow {
	string worker_id;
	string endpoint;
	string status;
	string protocol_version;
	string core_build_id;
	string tls_mode;
	double rtt_ms = 0.0;
	bool catalog_parity = false;
	string detail;
};

struct WorkerCandidate {
	string endpoint;
	string worker_session_id;
	string execution_profile_id;
	uint64_t active_query_count = 0;
	bool is_local = false;
};

struct ExcludedWorkerInfo {
	string endpoint;
	string reason;
	timestamp_t checked_at = timestamp_t::epoch();
};

struct ClusterSelectionResult {
	ClusterSelectionSource selection_source = ClusterSelectionSource::NATIVE_LOCAL;
	string cluster_name;
	vector<string> configured_endpoints;
	vector<WorkerCandidate> available_workers;
	vector<ExcludedWorkerInfo> excluded_workers;
};

// Admission decision returned by LocalClusterManager::TryAcquireActiveWorkerQuery.
enum class WorkerAdmissionStatus : uint8_t { ADMITTED = 0, NOT_READY = 1, QUERY_LIMIT_EXCEEDED = 2 };

// Coordinator-local cluster configuration manager and local Worker service controller (design doc 08).
// All state is strictly scoped to one DatabaseInstance; nothing is synchronized across nodes.
class LocalClusterManager {
public:
	static constexpr const char *DEFAULT_LOCAL_ENDPOINT = "127.0.0.1:7400";
	static constexpr uint64_t DEFAULT_PROBE_CACHE_TTL_MS = 2000ULL;

	LocalClusterManager();
	~LocalClusterManager();

	const string &GetCoreBuildId() const {
		return local_core_build_id;
	}
	const string &GetExecutionProfileId() const {
		return local_execution_profile_id;
	}

	// Installs a custom probe callback (used for simulated remote/mTLS/faulty Workers in unit tests).
	void SetProbeFunction(worker_probe_fn_t probe_fn);
	// Installs optional network listener start/stop hooks invoked when the local Worker activates or stops.
	void SetServiceLifecycleHooks(worker_service_start_fn_t on_start, worker_service_stop_fn_t on_stop);
	void SetProbeCacheTtlMs(uint64_t ttl_ms);
	// Resets in-memory availability observations to UNKNOWN (mirrors reopening a persistent database).
	void ClearHealthCache();

	// Tracks active Worker-side queries so StopWorker(drain := true) can enter and exit DRAINING cleanly
	// and duckskein_worker_max_active_queries is enforced atomically under the cluster state lock.
	// Returns a non-zero generation token iff the Worker is READY and below max_active_queries (0 = unlimited).
	// ReleaseActiveWorkerQuery(generation) ignores stale releases from earlier force-stopped generations.
	uint64_t TryAcquireActiveWorkerQuery(uint64_t max_active_queries = 0, WorkerAdmissionStatus *out_status = nullptr);
	void ReleaseActiveWorkerQuery(uint64_t generation);
	void AcquireActiveWorkerQuery();
	void ReleaseActiveWorkerQuery();

	WorkerServiceStatus GetWorkerStatus() const;

	WorkerServiceStatus StartWorker(const string &endpoint_opt, const GlobalWorkerSettings &settings);
	WorkerServiceStatus StopWorker(bool drain, uint64_t wait_ms);

	ClusterMutationResult CreateCluster(const string &name, const GlobalWorkerSettings &settings,
	                                    bool in_explicit_transaction);
	ClusterMutationResult AddWorker(const string &cluster_name, const string &raw_endpoint,
	                                const GlobalWorkerSettings &settings, bool in_explicit_transaction);
	ClusterMutationResult RemoveWorker(const string &cluster_name, const string &raw_endpoint,
	                                   bool in_explicit_transaction);
	ClusterMutationResult DropCluster(const string &cluster_name, bool in_explicit_transaction);

	// Implements the 6-row cluster selection truth table of design doc 12 section 4.2 plus availability filtering.
	ClusterSelectionResult SelectCluster(ExecutionMode mode, const string &explicit_cluster,
	                                     const GlobalWorkerSettings &settings = GlobalWorkerSettings(),
	                                     bool refresh_probes = true);

	// Lists locally configured clusters without probing remote nodes.
	vector<ClusterSummaryRow> ListClusters() const;
	// Atomically captures cluster presence, target cluster metadata, and cached worker status under one lock
	// without probing remote nodes or throwing on concurrent cluster removal (used by EXPLAIN enrichment).
	ExplainClusterSnapshot SnapshotClusterForExplain(const string &cluster_name_opt,
	                                                 const GlobalWorkerSettings &settings) const;
	// Lists Workers in the selected cluster with in-memory health status and optional bounded probe refresh.
	vector<WorkerStatusRow> ListWorkers(const string &cluster_name_opt, const GlobalWorkerSettings &settings,
	                                    bool probe_if_missing = true);
	// Performs a live read-only preflight check across every Worker in the selected cluster (DSK-CLUSTER-017).
	vector<ClusterCheckRow> RunClusterCheck(const string &cluster_name_opt, const GlobalWorkerSettings &settings);

private:
	struct ClusterRecord {
		string name;
		string local_endpoint;
		vector<string> endpoints;
	};

	struct CachedWorkerHealth {
		WorkerAvailability status = WorkerAvailability::UNKNOWN;
		string reason;
		timestamp_t checked_at = timestamp_t::epoch();
		std::chrono::steady_clock::time_point observed_monotonic;
		string worker_session_id;
		string execution_profile_id;
		uint64_t active_query_count = 0;
		string security_fingerprint;
	};

	struct LocalWorkerSnapshot {
		bool has_local_endpoint = false;
		string local_endpoint_canonical;
		WorkerServiceState worker_state = WorkerServiceState::STOPPED;
		string worker_session_id;
		uint64_t active_query_count = 0;
	};

	static string NormalizeClusterKey(const string &name);
	static string ComputeSecurityFingerprint(const GlobalWorkerSettings &settings);
	string GenerateSessionIdLocked(const string &endpoint_canonical);
	LocalWorkerSnapshot SnapshotLocalWorkerLocked() const;
	WorkerProbeResult ProbeEndpointUnlocked(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                        const LocalWorkerSnapshot &local_snap,
	                                        const worker_probe_fn_t &probe_fn) const;
	CachedWorkerHealth EvaluateProbeUnlocked(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                         const string &security_fingerprint, const LocalWorkerSnapshot &local_snap,
	                                         const worker_probe_fn_t &probe_fn) const;
	void ReleaseActiveWorkerQueryInternal(uint64_t generation, bool check_generation);
	const ClusterRecord *ResolveClusterForReadLocked(const string &cluster_name_opt) const;

	mutable mutex lock;
	std::condition_variable drain_cv;

	string local_core_build_id;
	string local_execution_profile_id;

	WorkerServiceState worker_state = WorkerServiceState::STOPPED;
	NormalizedEndpoint local_endpoint;
	bool has_local_endpoint = false;
	TlsMode active_tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
	string worker_session_id;
	uint64_t session_counter = 0;
	uint64_t worker_generation = 0;
	uint64_t health_cache_generation = 0;
	uint64_t active_query_count = 0;
	uint64_t active_drain_waiters = 0;
	bool stop_requested_while_starting = false;

	uint64_t probe_cache_ttl_ms = DEFAULT_PROBE_CACHE_TTL_MS;
	worker_probe_fn_t custom_probe_fn;
	worker_service_start_fn_t service_start_hook;
	worker_service_stop_fn_t service_stop_hook;

	unordered_map<string, ClusterRecord> clusters;
	unordered_map<string, CachedWorkerHealth> health_cache;
};

} // namespace duckskein
} // namespace duckdb
