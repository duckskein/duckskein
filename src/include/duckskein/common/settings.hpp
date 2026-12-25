#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
struct DBConfig;

namespace duckskein {

enum class ExecutionMode : uint8_t {
	// Never use a cluster.
	OFF = 0,
	// Use a cluster for what Workers can run, and run the rest here.
	ON = 1,
	// Use a cluster, or fail.
	FORCE = 2
};

// The settings of a session.
struct QuerySettings {
	ExecutionMode execution = ExecutionMode::ON;
	// Empty if the user has not named one
	string cluster;
	// How many bytes of an exchange may be on their way to a consumer
	idx_t exchange_credit_bytes = 0;
	// A directory on storage that all nodes share. If it is set, Workers exchange rows through files there.
	string exchange_spool_uri;

	static QuerySettings Read(const ClientContext &context);
};

// How the processes of a cluster trust each other. Sessions cannot change it.
struct TransportSettings {
	string tls_cert_path;
	string tls_key_path;
	string tls_ca_path;
	bool insecure_plaintext = false;

	bool HasTls() const {
		return !tls_cert_path.empty() && !tls_key_path.empty() && !tls_ca_path.empty();
	}

	// Fails if the database may not use the network.
	static TransportSettings Read(const DatabaseInstance &db);
};

// Maximum concurrent queries admitted by this Worker (0 disables the limit).
idx_t GetMaxConcurrentQueries(const DatabaseInstance &db);

void RegisterSettings(DBConfig &config);

} // namespace duckskein
} // namespace duckdb
