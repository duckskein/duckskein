#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
struct DBConfig;

namespace duckskein {

constexpr uint32_t DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS = 1000;
constexpr uint32_t MAX_RUNTIME_FILTER_MAX_WAIT_MS = 3600000;
constexpr uint32_t DEFAULT_QUERY_RETRY_COUNT = 1;
constexpr uint32_t MAX_QUERY_RETRY_COUNT = 5;

enum class ExecutionMode : uint8_t {
	// Never use a cluster.
	OFF = 0,
	// Use a cluster for what Workers can run, and run the rest here.
	ON = 1,
	// Use a cluster, or fail.
	FORCE = 2
};

enum class ExchangeMode : uint8_t {
	// Always stream rows directly between Workers over TCP/mTLS.
	DIRECT = 0,
	// Always exchange Worker-to-Worker rows via files under duckskein_exchange_spool_uri.
	OBJECT_STORE = 1,
	// Stream directly for small/low-fanout exchanges; spool large or high-fanout exchanges when
	// duckskein_exchange_spool_uri is configured.
	AUTO = 2
};

// The settings of a session.
struct QuerySettings {
	ExecutionMode execution = ExecutionMode::ON;
	// Empty if the user has not named one
	string cluster;
	// How many bytes of an exchange may be on their way to a consumer
	idx_t exchange_credit_bytes = 0;
	// Transport policy for Worker-to-Worker exchanges.
	ExchangeMode exchange_mode = ExchangeMode::AUTO;
	// A directory on storage that all nodes share. Used when exchange_mode selects object-store spooling.
	string exchange_spool_uri;
	// Whether rows exchanged between nodes use vector-encoding-preserving adaptive LZ4 compression.
	bool exchange_compression = true;
	// How long a stage waits for late-eligible runtime filters after the query runs, in milliseconds (0 skips
	// eager-only filters across all Workers; > 0 waits eagerly for them)
	uint32_t runtime_filter_max_wait_ms = DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS;
	// Maximum transparent pre-first-row retries for read-only distributed queries on Worker failure (0 disables).
	uint32_t query_retry_count = DEFAULT_QUERY_RETRY_COUNT;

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
	bool operator==(const TransportSettings &other) const {
		return tls_cert_path == other.tls_cert_path && tls_key_path == other.tls_key_path &&
		       tls_ca_path == other.tls_ca_path && insecure_plaintext == other.insecure_plaintext;
	}
	bool operator!=(const TransportSettings &other) const {
		return !(*this == other);
	}

	// Fails if the database may not use the network.
	static TransportSettings Read(const DatabaseInstance &db);
};

// Maximum concurrent queries admitted by this Worker (0 disables the limit).
idx_t GetMaxConcurrentQueries(const DatabaseInstance &db);

void RegisterSettings(DBConfig &config);

} // namespace duckskein
} // namespace duckdb
