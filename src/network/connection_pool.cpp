#include "duckskein/network/connection_pool.hpp"

#include "duckdb/main/database.hpp"
#include "duckskein/common/metrics.hpp"

#include <functional>

namespace duckdb {
namespace duckskein {

size_t ConnectionPool::PoolKeyHash::operator()(const PoolKey &key) const noexcept {
	size_t h = std::hash<string> {}(key.endpoint);
	auto combine = [&](size_t next) {
		h ^= next + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
	};
	combine(std::hash<string> {}(key.tls_cert_path));
	combine(std::hash<string> {}(key.tls_key_path));
	combine(std::hash<string> {}(key.tls_ca_path));
	combine(std::hash<bool> {}(key.insecure_plaintext));
	return h;
}

ConnectionPool::ConnectionPool(std::chrono::milliseconds idle_ttl_p) : idle_ttl(idle_ttl_p) {
}

ConnectionPool::~ConnectionPool() {
	CloseAll();
}

shared_ptr<ConnectionPool> ConnectionPool::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<ConnectionPool>(ObjectType());
}

ConnectionPool::PoolKey ConnectionPool::MakeKey(const string &endpoint, const TransportSettings &settings) {
	return {endpoint, settings.tls_cert_path, settings.tls_key_path, settings.tls_ca_path, settings.insecure_plaintext};
}

void ConnectionPool::EvictExpiredLocked(std::chrono::steady_clock::time_point now,
                                        vector<unique_ptr<TcpStream>> &to_close) {
	for (auto it = idle.begin(); it != idle.end();) {
		auto &bucket = it->second;
		while (!bucket.empty() && now - bucket.front().returned_at >= idle_ttl) {
			to_close.push_back(std::move(bucket.front().stream));
			bucket.pop_front();
			total_idle--;
		}
		if (bucket.empty()) {
			it = idle.erase(it);
		} else {
			++it;
		}
	}
}

ConnectionPool::Acquired ConnectionPool::Acquire(const string &endpoint, const TransportSettings &settings,
                                                 uint32_t timeout_ms, optional_ptr<MetricsRegistry> metrics) {
	const auto key = MakeKey(endpoint, settings);
	unique_ptr<TcpStream> candidate;
	vector<unique_ptr<TcpStream>> stale;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!closed) {
			const auto now = std::chrono::steady_clock::now();
			EvictExpiredLocked(now, stale);
			auto it = idle.find(key);
			while (it != idle.end() && !it->second.empty()) {
				// Pop MRU stream for warmest TCP congestion window / TLS state.
				auto entry = std::move(it->second.back());
				it->second.pop_back();
				total_idle--;
				if (entry.stream && entry.stream->IsIdleHealthy()) {
					candidate = std::move(entry.stream);
					break;
				}
				stale.push_back(std::move(entry.stream));
			}
			if (it != idle.end() && it->second.empty()) {
				idle.erase(it);
			}
		}
	}
	stale.clear();
	if (candidate) {
		if (metrics) {
			metrics->RecordTransportConnectionReused();
		}
		return {std::move(candidate), /*reused=*/true};
	}
	auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), settings, timeout_ms);
	if (metrics) {
		metrics->RecordTransportConnectionOpened();
	}
	return {std::move(stream), /*reused=*/false};
}

void ConnectionPool::Release(const string &endpoint, const TransportSettings &settings, unique_ptr<TcpStream> stream) {
	if (!stream || !stream->IsIdleHealthy()) {
		return;
	}
	const auto key = MakeKey(endpoint, settings);
	vector<unique_ptr<TcpStream>> evicted;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed) {
			evicted.push_back(std::move(stream));
		} else {
			// Sample steady_clock under `lock` so bucket timestamps stay monotonically ordered for FIFO eviction.
			const auto now = std::chrono::steady_clock::now();
			EvictExpiredLocked(now, evicted);
			auto &bucket = idle[key];
			while (bucket.size() >= MAX_IDLE_PER_KEY) {
				evicted.push_back(std::move(bucket.front().stream));
				bucket.pop_front();
				total_idle--;
			}
			while (total_idle >= MAX_TOTAL_IDLE) {
				auto oldest_it = idle.end();
				for (auto it = idle.begin(); it != idle.end(); ++it) {
					if (it->second.empty()) {
						continue;
					}
					if (oldest_it == idle.end() ||
					    it->second.front().returned_at < oldest_it->second.front().returned_at) {
						oldest_it = it;
					}
				}
				if (oldest_it == idle.end()) {
					break;
				}
				evicted.push_back(std::move(oldest_it->second.front().stream));
				oldest_it->second.pop_front();
				total_idle--;
				if (oldest_it->second.empty()) {
					idle.erase(oldest_it);
				}
			}
			idle[key].push_back({std::move(stream), now});
			total_idle++;
		}
	}
	// Close evicted streams outside `lock`.
	evicted.clear();
}

void ConnectionPool::Invalidate(const string &endpoint) {
	vector<unique_ptr<TcpStream>> to_close;
	{
		std::lock_guard<std::mutex> guard(lock);
		for (auto it = idle.begin(); it != idle.end();) {
			if (it->first.endpoint == endpoint) {
				for (auto &entry : it->second) {
					to_close.push_back(std::move(entry.stream));
				}
				total_idle -= it->second.size();
				it = idle.erase(it);
			} else {
				++it;
			}
		}
	}
	to_close.clear();
}

void ConnectionPool::CloseAll() {
	vector<unique_ptr<TcpStream>> to_close;
	{
		std::lock_guard<std::mutex> guard(lock);
		closed = true;
		for (auto &bucket : idle) {
			for (auto &entry : bucket.second) {
				to_close.push_back(std::move(entry.stream));
			}
		}
		idle.clear();
		total_idle = 0;
	}
	to_close.clear();
}

idx_t ConnectionPool::IdleCount() const {
	std::lock_guard<std::mutex> guard(lock);
	return total_idle;
}

} // namespace duckskein
} // namespace duckdb
