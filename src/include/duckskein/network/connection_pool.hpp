#pragma once

#include "duckdb/common/deque.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <chrono>
#include <mutex>

namespace duckdb {
class DatabaseInstance;

namespace duckskein {

class MetricsRegistry;

// Bounded per-DatabaseInstance keep-alive pool of established TCP/mTLS client connections, keyed by
// (endpoint, TransportSettings). Streams are checked for idle liveness before checkout and discarded on any error.
class ConnectionPool : public ObjectCacheEntry {
public:
	static constexpr idx_t MAX_IDLE_PER_KEY = 8;
	static constexpr idx_t MAX_TOTAL_IDLE = 64;
	// Kept strictly below WorkerServer::KEEPALIVE_IDLE_TIMEOUT_MS (60s) so clients expire idle sockets first.
	static constexpr std::chrono::seconds DEFAULT_IDLE_TTL {20};

	struct Acquired {
		unique_ptr<TcpStream> stream;
		bool reused = false;
	};

	explicit ConnectionPool(std::chrono::milliseconds idle_ttl = DEFAULT_IDLE_TTL);
	~ConnectionPool() override;

	ConnectionPool(const ConnectionPool &) = delete;
	ConnectionPool &operator=(const ConnectionPool &) = delete;

	static shared_ptr<ConnectionPool> Get(DatabaseInstance &db);

	// Checks out a healthy idle stream matching (endpoint, settings), or dials a fresh one.
	Acquired Acquire(const string &endpoint, const TransportSettings &settings,
	                 uint32_t timeout_ms = TcpStream::CONNECT_TIMEOUT_MS,
	                 optional_ptr<MetricsRegistry> metrics = nullptr);

	// Returns a cleanly delimited idle stream to the pool; drops it if unhealthy, over capacity, or shutting down.
	void Release(const string &endpoint, const TransportSettings &settings, unique_ptr<TcpStream> stream);

	// Closes and removes all idle streams targeting `endpoint` (e.g. after a Worker failure or stop).
	void Invalidate(const string &endpoint);

	// Closes all idle streams and prevents future Release() calls from retaining connections.
	void CloseAll();

	idx_t IdleCount() const;

	static string ObjectType() {
		return "duckskein_connection_pool";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// never evicted
		return optional_idx();
	}

private:
	struct PoolKey {
		string endpoint;
		string tls_cert_path;
		string tls_key_path;
		string tls_ca_path;
		bool insecure_plaintext = false;

		bool operator==(const PoolKey &other) const {
			return endpoint == other.endpoint && tls_cert_path == other.tls_cert_path &&
			       tls_key_path == other.tls_key_path && tls_ca_path == other.tls_ca_path &&
			       insecure_plaintext == other.insecure_plaintext;
		}
	};

	struct PoolKeyHash {
		size_t operator()(const PoolKey &key) const noexcept;
	};

	struct IdleEntry {
		unique_ptr<TcpStream> stream;
		std::chrono::steady_clock::time_point returned_at;
	};

	static PoolKey MakeKey(const string &endpoint, const TransportSettings &settings);
	void EvictExpiredLocked(std::chrono::steady_clock::time_point now, vector<unique_ptr<TcpStream>> &to_close);

	const std::chrono::milliseconds idle_ttl;
	mutable std::mutex lock;
	bool closed = false;
	idx_t total_idle = 0;
	unordered_map<PoolKey, deque<IdleEntry>, PoolKeyHash> idle;
};

} // namespace duckskein
} // namespace duckdb
