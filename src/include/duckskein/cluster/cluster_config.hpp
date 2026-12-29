#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/cluster/cluster_manager.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;

namespace duckskein {

// Optional environment overrides applied only during startup DUCKSKEIN_CLUSTER_CONFIG auto-load so container/host
// TLS and concurrency settings take effect before transport validation or Worker listener binding.
struct ClusterConfigEnvOverrides {
	bool has_tls_cert_path = false;
	string tls_cert_path;
	bool has_tls_key_path = false;
	string tls_key_path;
	bool has_tls_ca_path = false;
	string tls_ca_path;
	bool has_insecure_plaintext = false;
	bool insecure_plaintext = false;
	bool has_max_concurrent_queries = false;
	idx_t max_concurrent_queries = 0;

	static ClusterConfigEnvOverrides ReadFromEnvironment();
};

// Saves clusters, optional Worker endpoint, TLS paths, duckskein_max_concurrent_queries, and duckskein_cluster
// atomically as version-1 JSON. Returns the number of clusters written.
idx_t SaveClusterConfig(ClientContext &context, const string &path);

// Loads a version-1 JSON cluster configuration, applying settings, starting the local Worker if specified, and
// restoring clusters. When `verify_workers` is true, probes every Worker before mutating cluster state.
vector<Cluster> LoadClusterConfig(DatabaseInstance &db, optional_ptr<ClientContext> context, const string &path,
                                  bool verify_workers,
                                  optional_ptr<const ClusterConfigEnvOverrides> env_overrides = nullptr);

} // namespace duckskein
} // namespace duckdb
