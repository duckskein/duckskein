#include "duckskein/network/worker_rpc.hpp"

#include "duckskein/error.hpp"
#include "duckskein/provider/parallel_writer.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>
#include <utility>

namespace duckdb {
namespace duckskein {

namespace {

constexpr uint32_t MAX_RPC_STRING_BYTES = 16U * 1024U * 1024U;
constexpr uint32_t MAX_RPC_VECTOR_ELEMENTS = 65536U;
constexpr uint32_t MAX_RPC_BYTES_FIELD = static_cast<uint32_t>(DEFAULT_MAX_RPC_PAYLOAD_BYTES);
constexpr uint32_t MAX_RUNTIME_FILTERS_PER_STAGE = 1024U;
constexpr uint32_t MAX_RUNTIME_FILTER_KEYS = 1048576U;
constexpr uint32_t MAX_RUNTIME_FILTER_BLOOM_BYTES = 256U * 1024U;
constexpr uint32_t MAX_RUNTIME_FILTER_STRING_KEYS = 4096U;
constexpr uint32_t MAX_RUNTIME_FILTER_STRING_LEN = 4096U;
constexpr uint8_t MAX_RUNTIME_FILTER_KIND = 1U;
constexpr uint8_t MAX_ADAPTIVE_FILTER_MODE = 4U;

constexpr idx_t MAX_IDLE_CONNECTIONS_PER_ENDPOINT = 8;
constexpr idx_t MAX_TOTAL_IDLE_CONNECTIONS = 64;
// Keep client pool idle TTL well below server idle connection timeout so clients retire idle sockets first.
constexpr int64_t CONNECTION_POOL_IDLE_TTL_SECONDS = 15;
constexpr uint32_t SERVER_IDLE_CONNECTION_TIMEOUT_MS = 120000;

void CheckWireLimit(idx_t actual, idx_t limit, const char *field_name) {
	if (actual > limit) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RPC_FIELD_TOO_LARGE",
		                    string("RPC ") + field_name + " size " + std::to_string(actual) + " exceeds maximum " +
		                        std::to_string(limit));
	}
}

void ValidateRuntimeFilterKind(uint8_t filter_kind) {
	if (filter_kind > MAX_RUNTIME_FILTER_KIND) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_PAYLOAD",
		                    "Invalid RuntimeFilterKind value " + std::to_string(filter_kind));
	}
}

void ValidateAdaptiveFilterMode(uint8_t effective_mode) {
	if (effective_mode > MAX_ADAPTIVE_FILTER_MODE) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_PAYLOAD",
		                    "Invalid AdaptiveFilterMode value " + std::to_string(effective_mode));
	}
}

void ValidateTargetScanOrdinal(int32_t target_scan_ordinal) {
	if (target_scan_ordinal < -1) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_PAYLOAD",
		                    "Invalid target_scan_ordinal value " + std::to_string(target_scan_ordinal));
	}
}

void RequireHandler(bool installed, const char *rpc_name) {
	if (!installed) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNHANDLED_RPC",
		                    string(rpc_name) + " handler not installed");
	}
}

class WireWriter {
public:
	void WriteU8(uint8_t val) {
		buf.push_back(static_cast<data_t>(val));
	}

	void WriteBool(bool val) {
		WriteU8(val ? 1U : 0U);
	}

	void WriteU32(uint32_t val) {
		buf.push_back(static_cast<data_t>(val & 0xFFU));
		buf.push_back(static_cast<data_t>((val >> 8U) & 0xFFU));
		buf.push_back(static_cast<data_t>((val >> 16U) & 0xFFU));
		buf.push_back(static_cast<data_t>((val >> 24U) & 0xFFU));
	}

	void WriteI32(int32_t val) {
		WriteU32(static_cast<uint32_t>(val));
	}

	void WriteU64(uint64_t val) {
		for (idx_t i = 0; i < 8; i++) {
			buf.push_back(static_cast<data_t>((val >> (i * 8U)) & 0xFFU));
		}
	}

	void WriteI64(int64_t val) {
		WriteU64(static_cast<uint64_t>(val));
	}

	void WriteDouble(double val) {
		uint64_t bits = 0;
		static_assert(sizeof(double) == sizeof(uint64_t), "IEEE-754 double expected");
		std::memcpy(&bits, &val, sizeof(bits));
		WriteU64(bits);
	}

	void WriteString(const string &str) {
		CheckWireLimit(str.size(), MAX_RPC_STRING_BYTES, "string");
		WriteU32(static_cast<uint32_t>(str.size()));
		const auto *ptr = reinterpret_cast<const data_t *>(str.data());
		buf.insert(buf.end(), ptr, ptr + str.size());
	}

	void WriteBytes(const vector<data_t> &bytes) {
		CheckWireLimit(bytes.size(), MAX_RPC_BYTES_FIELD, "byte vector");
		WriteU32(static_cast<uint32_t>(bytes.size()));
		buf.insert(buf.end(), bytes.begin(), bytes.end());
	}

	void WriteU32Vector(const vector<uint32_t> &values) {
		CheckWireLimit(values.size(), MAX_RPC_VECTOR_ELEMENTS, "uint32 vector");
		WriteU32(static_cast<uint32_t>(values.size()));
		for (uint32_t v : values) {
			WriteU32(v);
		}
	}

	void WriteStringVector(const vector<string> &values) {
		CheckWireLimit(values.size(), MAX_RPC_VECTOR_ELEMENTS, "string vector");
		WriteU32(static_cast<uint32_t>(values.size()));
		for (const auto &v : values) {
			WriteString(v);
		}
	}

	void WriteI64Vector(const vector<int64_t> &values, uint32_t max_elements, const char *field_name) {
		CheckWireLimit(values.size(), max_elements, field_name);
		WriteU32(static_cast<uint32_t>(values.size()));
		for (int64_t v : values) {
			WriteI64(v);
		}
	}

	void WriteU8Vector(const vector<uint8_t> &bytes, uint32_t max_bytes, const char *field_name) {
		CheckWireLimit(bytes.size(), max_bytes, field_name);
		WriteU32(static_cast<uint32_t>(bytes.size()));
		if (!bytes.empty()) {
			const auto *ptr = reinterpret_cast<const data_t *>(bytes.data());
			buf.insert(buf.end(), ptr, ptr + bytes.size());
		}
	}

	void WriteBoundedStringVector(const vector<string> &values, uint32_t max_elements, uint32_t max_str_len,
	                              const char *field_name) {
		CheckWireLimit(values.size(), max_elements, field_name);
		WriteU32(static_cast<uint32_t>(values.size()));
		for (const auto &v : values) {
			CheckWireLimit(v.size(), max_str_len, field_name);
			WriteU32(static_cast<uint32_t>(v.size()));
			if (!v.empty()) {
				const auto *ptr = reinterpret_cast<const data_t *>(v.data());
				buf.insert(buf.end(), ptr, ptr + v.size());
			}
		}
	}

	vector<data_t> Take() {
		return std::move(buf);
	}

private:
	vector<data_t> buf;
};

class WireReader {
public:
	explicit WireReader(const vector<data_t> &bytes) : data(bytes.data()), size(bytes.size()), pos(0) {
	}

	uint8_t ReadU8() {
		RequireBytes(1);
		return static_cast<uint8_t>(data[pos++]);
	}

	bool ReadBool() {
		const uint8_t raw = ReadU8();
		if (raw > 1U) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_PAYLOAD",
			                    "Invalid boolean value in RPC payload");
		}
		return raw == 1U;
	}

	uint32_t ReadU32() {
		RequireBytes(4);
		const uint32_t val = static_cast<uint32_t>(data[pos]) | (static_cast<uint32_t>(data[pos + 1]) << 8U) |
		                     (static_cast<uint32_t>(data[pos + 2]) << 16U) |
		                     (static_cast<uint32_t>(data[pos + 3]) << 24U);
		pos += 4;
		return val;
	}

	int32_t ReadI32() {
		return static_cast<int32_t>(ReadU32());
	}

	uint64_t ReadU64() {
		RequireBytes(8);
		uint64_t val = 0;
		for (idx_t i = 0; i < 8; i++) {
			val |= static_cast<uint64_t>(data[pos + i]) << (i * 8U);
		}
		pos += 8;
		return val;
	}

	int64_t ReadI64() {
		return static_cast<int64_t>(ReadU64());
	}

	double ReadDouble() {
		const uint64_t bits = ReadU64();
		double val = 0.0;
		std::memcpy(&val, &bits, sizeof(val));
		return val;
	}

	string ReadString() {
		const uint32_t len = ReadU32();
		CheckWireLimit(len, MAX_RPC_STRING_BYTES, "string");
		RequireBytes(len);
		string out(reinterpret_cast<const char *>(data + pos), len);
		pos += len;
		return out;
	}

	vector<data_t> ReadBytes() {
		const uint32_t len = ReadU32();
		CheckWireLimit(len, MAX_RPC_BYTES_FIELD, "byte vector");
		RequireBytes(len);
		vector<data_t> out(data + pos, data + pos + len);
		pos += len;
		return out;
	}

	vector<uint32_t> ReadU32Vector() {
		const uint32_t count = ReadU32();
		CheckWireLimit(count, MAX_RPC_VECTOR_ELEMENTS, "uint32 vector");
		RequireBytes(static_cast<idx_t>(count) * 4);
		vector<uint32_t> out;
		out.reserve(count);
		for (uint32_t i = 0; i < count; i++) {
			out.push_back(ReadU32());
		}
		return out;
	}

	vector<string> ReadStringVector() {
		const uint32_t count = ReadU32();
		CheckWireLimit(count, MAX_RPC_VECTOR_ELEMENTS, "string vector");
		RequireBytes(static_cast<idx_t>(count) * 4);
		vector<string> out;
		out.reserve(count);
		for (uint32_t i = 0; i < count; i++) {
			out.push_back(ReadString());
		}
		return out;
	}

	vector<int64_t> ReadI64Vector(uint32_t max_elements, const char *field_name) {
		const uint32_t count = ReadU32();
		CheckWireLimit(count, max_elements, field_name);
		RequireBytes(static_cast<idx_t>(count) * 8);
		vector<int64_t> out;
		out.reserve(count);
		for (uint32_t i = 0; i < count; i++) {
			out.push_back(ReadI64());
		}
		return out;
	}

	vector<uint8_t> ReadU8Vector(uint32_t max_bytes, const char *field_name) {
		const uint32_t len = ReadU32();
		CheckWireLimit(len, max_bytes, field_name);
		RequireBytes(len);
		vector<uint8_t> out(len);
		if (len > 0) {
			std::memcpy(out.data(), data + pos, len);
			pos += len;
		}
		return out;
	}

	vector<string> ReadBoundedStringVector(uint32_t max_elements, uint32_t max_str_len, const char *field_name) {
		const uint32_t count = ReadU32();
		CheckWireLimit(count, max_elements, field_name);
		RequireBytes(static_cast<idx_t>(count) * 4);
		vector<string> out;
		out.reserve(count);
		for (uint32_t i = 0; i < count; i++) {
			const uint32_t len = ReadU32();
			CheckWireLimit(len, max_str_len, field_name);
			RequireBytes(len);
			out.emplace_back(reinterpret_cast<const char *>(data + pos), len);
			pos += len;
		}
		return out;
	}

	void RequireBytes(idx_t needed) const {
		if (needed > size - pos) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "TRUNCATED_RPC_PAYLOAD", "Truncated RPC payload");
		}
	}

	void ExpectEnd() const {
		if (pos != size) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_PAYLOAD",
			                    "Unexpected trailing bytes in RPC payload");
		}
	}

private:
	const data_t *data;
	idx_t size;
	idx_t pos;
};

// Tracks live server-side connection streams so Stop() wakes idle persistent connections immediately.
// Lock ordering invariant: always acquire registry_mutex before any TcpStream::Impl::state_mutex.
struct ActiveStreamRegistry {
	std::mutex mutex;
	unordered_map<const WorkerRpcServer *, vector<TcpStream *>> by_server;

	static ActiveStreamRegistry &Get() {
		static ActiveStreamRegistry instance;
		return instance;
	}

	void Register(const WorkerRpcServer *server, TcpStream *stream) {
		std::lock_guard<std::mutex> lk(mutex);
		by_server[server].push_back(stream);
	}

	void Unregister(const WorkerRpcServer *server, TcpStream *stream) {
		std::lock_guard<std::mutex> lk(mutex);
		auto it = by_server.find(server);
		if (it == by_server.end()) {
			return;
		}
		auto &vec = it->second;
		vec.erase(std::remove(vec.begin(), vec.end(), stream), vec.end());
		if (vec.empty()) {
			by_server.erase(it);
		}
	}

	void CloseAllForServer(const WorkerRpcServer *server) {
		std::lock_guard<std::mutex> lk(mutex);
		auto it = by_server.find(server);
		if (it == by_server.end()) {
			return;
		}
		for (TcpStream *stream : it->second) {
			stream->Close();
		}
	}
};

RpcFrame SendRpcAndExpect(TcpStream &stream, RpcMessageType req_type, RpcMessageType expected_resp_type,
                          const vector<data_t> &payload, uint32_t timeout_ms) {
	stream.SendRpcFrame(static_cast<uint16_t>(req_type), 0, payload, timeout_ms);
	RpcFrame resp_frame;
	if (!stream.RecvRpcFrame(resp_frame, DEFAULT_MAX_RPC_PAYLOAD_BYTES, timeout_ms)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_EOF",
		                    "Peer closed connection before sending RPC response");
	}
	if (resp_frame.msg_type == static_cast<uint16_t>(RpcMessageType::ERROR_RESP)) {
		const auto remote_error = DecodeErrorPayload(resp_frame.payload);
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "REMOTE_RPC_ERROR", remote_error);
	}
	if (resp_frame.msg_type != static_cast<uint16_t>(expected_resp_type)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_RPC_RESPONSE",
		                    "Expected RPC response opcode " +
		                        std::to_string(static_cast<uint16_t>(expected_resp_type)) + ", got " +
		                        std::to_string(resp_frame.msg_type));
	}
	return resp_frame;
}

string MakePoolKey(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings) {
	string key;
	key.reserve(endpoint.canonical.size() + settings.tls_cert_path.size() + settings.tls_key_path.size() +
	            settings.tls_ca_path.size() + 8);
	key.append(endpoint.canonical);
	key.push_back('\0');
	key.append(settings.tls_cert_path);
	key.push_back('\0');
	key.append(settings.tls_key_path);
	key.push_back('\0');
	key.append(settings.tls_ca_path);
	key.push_back('\0');
	key.push_back(settings.insecure_plaintext ? '1' : '0');
	return key;
}

bool IsTransientPoolSocketError(const std::exception &ex) {
	const string msg = ex.what();
	// Remote application errors returned in ERROR_RESP frames must never trigger a socket-level retry, even if the
	// remote error text happens to mention IO_ERROR, UNEXPECTED_EOF, or STREAM_CLOSED.
	if (msg.find("REMOTE_RPC_ERROR") != string::npos) {
		return false;
	}
	return msg.find("UNEXPECTED_EOF") != string::npos || msg.find("IO_ERROR") != string::npos ||
	       msg.find("STREAM_CLOSED") != string::npos;
}

// Bounded, thread-safe TCP/mTLS connection pool shared across WorkerRpcClient and PersistentExchangeSender.
// Prevents FD exhaustion (macOS EMFILE) on deep multi-stage DAGs while bounding per-endpoint and global idle FDs.
// Lock ordering invariant: never hold `pool_mutex` while invoking TcpStream::Close() or TcpClient::Connect().
class WorkerConnectionPool {
public:
	struct AcquiredStream {
		unique_ptr<TcpStream> stream;
		bool from_pool = false;
	};

	static WorkerConnectionPool &Get() {
		// Initialize OpenSSL before constructing the pool singleton so C++ LIFO atexit order runs
		// ~WorkerConnectionPool() (freeing pooled SSL handles) strictly before OPENSSL_cleanup().
		EnsureOpenSslInitialized();
		static WorkerConnectionPool instance;
		return instance;
	}

	~WorkerConnectionPool() {
		Clear();
	}

	AcquiredStream Acquire(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                       uint32_t timeout_ms) {
		const string key = MakePoolKey(endpoint, settings);
		const auto now = std::chrono::steady_clock::now();
		vector<unique_ptr<TcpStream>> to_close;
		unique_ptr<TcpStream> reused;

		{
			std::lock_guard<std::mutex> lk(pool_mutex);
			auto it = idle_by_key.find(key);
			if (it != idle_by_key.end()) {
				auto &bucket = it->second;
				while (!bucket.empty()) {
					auto entry = std::move(bucket.back());
					bucket.pop_back();
					total_idle--;
					const bool expired =
					    (now - entry.last_used) > std::chrono::seconds(CONNECTION_POOL_IDLE_TTL_SECONDS);
					if (!expired && entry.stream && entry.stream->IsPeerAlive()) {
						reused = std::move(entry.stream);
						pool_hits++;
						break;
					}
					if (entry.stream) {
						to_close.push_back(std::move(entry.stream));
					}
					pool_evictions++;
				}
				if (bucket.empty()) {
					idle_by_key.erase(it);
				}
			}
			if (!reused) {
				pool_misses++;
			}
		}

		for (auto &stale : to_close) {
			stale->Close();
		}
		if (reused) {
			return {std::move(reused), /*from_pool=*/true};
		}
		const uint32_t connect_timeout_ms = WorkerRpcClient::EffectiveConnectTimeoutMs(timeout_ms);
		return {TcpClient::Connect(endpoint, settings, connect_timeout_ms), /*from_pool=*/false};
	}

	void Release(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	             unique_ptr<TcpStream> stream) {
		if (!stream || !stream->IsOpen() || stream->IsWriteBroken()) {
			return;
		}
		const string key = MakePoolKey(endpoint, settings);
		const auto now = std::chrono::steady_clock::now();
		vector<unique_ptr<TcpStream>> to_close;

		{
			std::lock_guard<std::mutex> lk(pool_mutex);
			auto &bucket = idle_by_key[key];

			// Drop expired or closed entries in this bucket before enforcing per-endpoint and global caps.
			idx_t write_idx = 0;
			for (idx_t i = 0; i < bucket.size(); i++) {
				const bool expired =
				    (now - bucket[i].last_used) > std::chrono::seconds(CONNECTION_POOL_IDLE_TTL_SECONDS);
				if (expired || !bucket[i].stream || !bucket[i].stream->IsOpen()) {
					if (bucket[i].stream) {
						to_close.push_back(std::move(bucket[i].stream));
					}
					total_idle--;
					pool_evictions++;
				} else {
					if (write_idx != i) {
						bucket[write_idx] = std::move(bucket[i]);
					}
					write_idx++;
				}
			}
			bucket.resize(write_idx);

			while (bucket.size() >= MAX_IDLE_CONNECTIONS_PER_ENDPOINT) {
				if (bucket.front().stream) {
					to_close.push_back(std::move(bucket.front().stream));
				}
				bucket.erase(bucket.begin());
				total_idle--;
				pool_evictions++;
			}

			while (total_idle >= MAX_TOTAL_IDLE_CONNECTIONS) {
				auto oldest_it = idle_by_key.end();
				uint64_t oldest_seq = std::numeric_limits<uint64_t>::max();
				for (auto it = idle_by_key.begin(); it != idle_by_key.end(); ++it) {
					if (!it->second.empty() && it->second.front().lru_seq < oldest_seq) {
						oldest_seq = it->second.front().lru_seq;
						oldest_it = it;
					}
				}
				if (oldest_it == idle_by_key.end()) {
					break;
				}
				if (oldest_it->second.front().stream) {
					to_close.push_back(std::move(oldest_it->second.front().stream));
				}
				oldest_it->second.erase(oldest_it->second.begin());
				total_idle--;
				pool_evictions++;
				if (oldest_it->second.empty() && oldest_it->first != key) {
					idle_by_key.erase(oldest_it);
				}
			}

			PooledEntry entry;
			entry.canonical_endpoint = endpoint.canonical;
			entry.stream = std::move(stream);
			entry.last_used = now;
			entry.lru_seq = next_lru_seq++;
			idle_by_key[key].push_back(std::move(entry));
			total_idle++;
		}

		for (auto &evicted : to_close) {
			evicted->Close();
		}
	}

	void EvictEndpoint(const string &canonical_endpoint) {
		if (canonical_endpoint.empty()) {
			return;
		}
		vector<unique_ptr<TcpStream>> to_close;
		{
			std::lock_guard<std::mutex> lk(pool_mutex);
			for (auto it = idle_by_key.begin(); it != idle_by_key.end();) {
				if (!it->second.empty() && it->second.front().canonical_endpoint == canonical_endpoint) {
					for (auto &entry : it->second) {
						if (entry.stream) {
							to_close.push_back(std::move(entry.stream));
						}
						total_idle--;
						pool_evictions++;
					}
					it = idle_by_key.erase(it);
				} else {
					++it;
				}
			}
		}
		for (auto &stream : to_close) {
			stream->Close();
		}
	}

	void Clear() {
		vector<unique_ptr<TcpStream>> to_close;
		{
			std::lock_guard<std::mutex> lk(pool_mutex);
			for (auto &kv : idle_by_key) {
				for (auto &entry : kv.second) {
					if (entry.stream) {
						to_close.push_back(std::move(entry.stream));
					}
				}
			}
			idle_by_key.clear();
			total_idle = 0;
		}
		for (auto &stream : to_close) {
			stream->Close();
		}
	}

	WorkerConnectionPoolStats GetStats() const {
		std::lock_guard<std::mutex> lk(pool_mutex);
		WorkerConnectionPoolStats stats;
		stats.idle_connections = total_idle;
		stats.hits = pool_hits;
		stats.misses = pool_misses;
		stats.evictions = pool_evictions;
		return stats;
	}

private:
	struct PooledEntry {
		string canonical_endpoint;
		unique_ptr<TcpStream> stream;
		std::chrono::steady_clock::time_point last_used;
		uint64_t lru_seq = 0;
	};

	mutable std::mutex pool_mutex;
	unordered_map<string, vector<PooledEntry>> idle_by_key;
	idx_t total_idle = 0;
	uint64_t next_lru_seq = 1;
	uint64_t pool_hits = 0;
	uint64_t pool_misses = 0;
	uint64_t pool_evictions = 0;
};

RpcFrame ExecutePooledRpc(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                          RpcMessageType req_type, RpcMessageType expected_resp_type, const vector<data_t> &payload,
                          uint32_t timeout_ms, bool allow_recv_retry) {
	auto acquired = WorkerConnectionPool::Get().Acquire(endpoint, settings, timeout_ms);
	bool send_completed = false;
	try {
		acquired.stream->SendRpcFrame(static_cast<uint16_t>(req_type), 0, payload, timeout_ms);
		send_completed = true;
		RpcFrame resp_frame;
		if (!acquired.stream->RecvRpcFrame(resp_frame, DEFAULT_MAX_RPC_PAYLOAD_BYTES, timeout_ms)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_EOF",
			                    "Peer closed connection before sending RPC response");
		}
		if (resp_frame.msg_type == static_cast<uint16_t>(RpcMessageType::ERROR_RESP)) {
			const auto remote_error = DecodeErrorPayload(resp_frame.payload);
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "REMOTE_RPC_ERROR", remote_error);
		}
		if (resp_frame.msg_type != static_cast<uint16_t>(expected_resp_type)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_RPC_RESPONSE",
			                    "Expected RPC response opcode " +
			                        std::to_string(static_cast<uint16_t>(expected_resp_type)) + ", got " +
			                        std::to_string(resp_frame.msg_type));
		}
		WorkerConnectionPool::Get().Release(endpoint, settings, std::move(acquired.stream));
		return resp_frame;
	} catch (const std::exception &ex) {
		if (acquired.stream) {
			acquired.stream->Close();
			acquired.stream.reset();
		}
		const bool can_retry =
		    acquired.from_pool && IsTransientPoolSocketError(ex) && (!send_completed || allow_recv_retry);
		if (!can_retry) {
			throw;
		}
	}

	const uint32_t connect_timeout_ms = WorkerRpcClient::EffectiveConnectTimeoutMs(timeout_ms);
	auto fresh = TcpClient::Connect(endpoint, settings, connect_timeout_ms);
	try {
		auto resp_frame = SendRpcAndExpect(*fresh, req_type, expected_resp_type, payload, timeout_ms);
		WorkerConnectionPool::Get().Release(endpoint, settings, std::move(fresh));
		return resp_frame;
	} catch (...) {
		if (fresh) {
			fresh->Close();
		}
		throw;
	}
}

void JoinWorkers(vector<std::thread> &workers) {
	for (auto &worker : workers) {
		if (worker.joinable()) {
			worker.join();
		}
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// Binary RPC Payload Codecs
//===--------------------------------------------------------------------===//

vector<data_t> EncodeHelloRequest(const HelloRequest &req) {
	WireWriter w;
	w.WriteString(req.caller_core_build_id);
	w.WriteString(req.caller_execution_profile_id);
	return w.Take();
}

HelloRequest DecodeHelloRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	HelloRequest req;
	req.caller_core_build_id = r.ReadString();
	req.caller_execution_profile_id = r.ReadString();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeHelloResponse(const WorkerProbeResult &resp) {
	WireWriter w;
	w.WriteBool(resp.reachable);
	w.WriteString(resp.advertised_endpoint);
	w.WriteString(resp.worker_session_id);
	w.WriteString(resp.protocol_version);
	w.WriteString(resp.core_build_id);
	w.WriteString(resp.execution_profile_id);
	w.WriteU64(resp.active_query_count);
	w.WriteDouble(resp.rtt_ms);
	w.WriteBool(resp.catalog_parity);
	w.WriteString(resp.detail);
	return w.Take();
}

WorkerProbeResult DecodeHelloResponse(const vector<data_t> &bytes) {
	WireReader r(bytes);
	WorkerProbeResult resp;
	resp.reachable = r.ReadBool();
	resp.advertised_endpoint = r.ReadString();
	resp.worker_session_id = r.ReadString();
	resp.protocol_version = r.ReadString();
	resp.core_build_id = r.ReadString();
	resp.execution_profile_id = r.ReadString();
	resp.active_query_count = r.ReadU64();
	resp.rtt_ms = r.ReadDouble();
	resp.catalog_parity = r.ReadBool();
	resp.detail = r.ReadString();
	r.ExpectEnd();
	return resp;
}

vector<data_t> EncodePrepareExchangeRequest(const PrepareExchangeRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteU32(req.exchange_id);
	w.WriteU32(req.partition_id);
	w.WriteU32(req.expected_producers);
	w.WriteU64(req.credit_limit_bytes);
	return w.Take();
}

PrepareExchangeRequest DecodePrepareExchangeRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	PrepareExchangeRequest req;
	req.query_id = r.ReadString();
	req.exchange_id = r.ReadU32();
	req.partition_id = r.ReadU32();
	req.expected_producers = r.ReadU32();
	req.credit_limit_bytes = r.ReadU64();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeStartStageRequest(const StartStageRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteString(req.worker_session_id);
	w.WriteU32(req.stage_id);
	w.WriteU32(req.worker_position);
	w.WriteBytes(req.plan_envelope_bytes);
	w.WriteU8(static_cast<uint8_t>(req.output_routing.kind));
	w.WriteU32(req.output_routing.exchange_id);
	w.WriteU32(req.output_routing.producer_partition);
	w.WriteU32Vector(req.output_routing.hash_key_columns);
	w.WriteStringVector(req.output_routing.target_endpoints);
	w.WriteString(req.output_routing.spool_uri);
	w.WriteBool(req.output_routing.compress_chunks);
	w.WriteBool(req.force_saturation);

	CheckWireLimit(req.build_filters.size(), MAX_RUNTIME_FILTERS_PER_STAGE, "build_filters");
	w.WriteU32(static_cast<uint32_t>(req.build_filters.size()));
	for (const auto &spec : req.build_filters) {
		ValidateRuntimeFilterKind(spec.filter_kind);
		w.WriteU32(spec.filter_id);
		w.WriteU32(spec.key_column_idx);
		w.WriteU8(spec.filter_kind);
		w.WriteU64(spec.max_bloom_entries);
		w.WriteU32(spec.bloom_num_blocks);
		w.WriteU32(spec.in_set_limit);
	}

	CheckWireLimit(req.probe_filters.size(), MAX_RUNTIME_FILTERS_PER_STAGE, "probe_filters");
	w.WriteU32(static_cast<uint32_t>(req.probe_filters.size()));
	for (const auto &spec : req.probe_filters) {
		ValidateTargetScanOrdinal(spec.target_scan_ordinal);
		w.WriteU32(spec.filter_id);
		w.WriteU32(spec.key_column_idx);
		w.WriteU32(spec.wait_timeout_ms);
		w.WriteBool(spec.allow_scan_pushdown);
		w.WriteI32(spec.target_scan_ordinal);
		w.WriteU32(spec.target_scan_col_idx);
		w.WriteBool(spec.enable_adaptive_bypass);
	}

	if (req.output_routing.kind == StageOutputRoutingKind::PARALLEL_PARQUET_WRITE) {
		w.WriteString(req.output_routing.write_staging_dir);
		w.WriteString(req.output_routing.write_request_id);
		w.WriteStringVector(req.output_routing.write_column_names);
		w.WriteString(req.output_routing.write_compression);
		w.WriteU64(req.output_routing.write_row_group_size);
		w.WriteBool(req.output_routing.write_empty_file);
	}
	return w.Take();
}

StartStageRequest DecodeStartStageRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	StartStageRequest req;
	req.query_id = r.ReadString();
	req.worker_session_id = r.ReadString();
	req.stage_id = r.ReadU32();
	req.worker_position = r.ReadU32();
	req.plan_envelope_bytes = r.ReadBytes();

	const uint8_t routing_kind_raw = r.ReadU8();
	if (routing_kind_raw > static_cast<uint8_t>(StageOutputRoutingKind::PARALLEL_PARQUET_WRITE)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_PAYLOAD",
		                    "Invalid StageOutputRoutingKind value " + std::to_string(routing_kind_raw));
	}
	req.output_routing.kind = static_cast<StageOutputRoutingKind>(routing_kind_raw);
	req.output_routing.exchange_id = r.ReadU32();
	req.output_routing.producer_partition = r.ReadU32();
	req.output_routing.hash_key_columns = r.ReadU32Vector();
	req.output_routing.target_endpoints = r.ReadStringVector();
	req.output_routing.spool_uri = r.ReadString();
	req.output_routing.compress_chunks = r.ReadBool();
	req.force_saturation = r.ReadBool();

	const uint32_t build_filter_count = r.ReadU32();
	CheckWireLimit(build_filter_count, MAX_RUNTIME_FILTERS_PER_STAGE, "build_filters");
	r.RequireBytes(static_cast<idx_t>(build_filter_count) * 25);
	req.build_filters.reserve(build_filter_count);
	for (uint32_t i = 0; i < build_filter_count; i++) {
		BuildRuntimeFilterSpec spec;
		spec.filter_id = r.ReadU32();
		spec.key_column_idx = r.ReadU32();
		spec.filter_kind = r.ReadU8();
		ValidateRuntimeFilterKind(spec.filter_kind);
		spec.max_bloom_entries = r.ReadU64();
		spec.bloom_num_blocks = r.ReadU32();
		spec.in_set_limit = r.ReadU32();
		req.build_filters.push_back(spec);
	}

	const uint32_t probe_filter_count = r.ReadU32();
	CheckWireLimit(probe_filter_count, MAX_RUNTIME_FILTERS_PER_STAGE, "probe_filters");
	r.RequireBytes(static_cast<idx_t>(probe_filter_count) * 22);
	req.probe_filters.reserve(probe_filter_count);
	for (uint32_t i = 0; i < probe_filter_count; i++) {
		ProbeRuntimeFilterSpec spec;
		spec.filter_id = r.ReadU32();
		spec.key_column_idx = r.ReadU32();
		spec.wait_timeout_ms = r.ReadU32();
		spec.allow_scan_pushdown = r.ReadBool();
		spec.target_scan_ordinal = r.ReadI32();
		ValidateTargetScanOrdinal(spec.target_scan_ordinal);
		spec.target_scan_col_idx = r.ReadU32();
		spec.enable_adaptive_bypass = r.ReadBool();
		req.probe_filters.push_back(spec);
	}

	if (req.output_routing.kind == StageOutputRoutingKind::PARALLEL_PARQUET_WRITE) {
		req.output_routing.write_staging_dir = r.ReadString();
		req.output_routing.write_request_id = r.ReadString();
		req.output_routing.write_column_names = r.ReadStringVector();
		req.output_routing.write_compression = r.ReadString();
		req.output_routing.write_row_group_size = r.ReadU64();
		req.output_routing.write_empty_file = r.ReadBool();
	}

	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeStartStageResponse(const StartStageResponse &resp) {
	WireWriter w;
	w.WriteBool(resp.ok);
	w.WriteString(resp.actual_pipeline_graph_digest);
	w.WriteU64(resp.rows_produced);
	w.WriteU64(resp.bytes_sent);
	w.WriteU64(resp.optimizer_invocations);
	w.WriteString(resp.error_message);

	CheckWireLimit(resp.filter_contributions.size(), MAX_RUNTIME_FILTERS_PER_STAGE, "filter_contributions");
	w.WriteU32(static_cast<uint32_t>(resp.filter_contributions.size()));
	for (const auto &contrib : resp.filter_contributions) {
		w.WriteU32(contrib.filter_id);
		w.WriteU32(contrib.producer_partition);
		w.WriteBool(contrib.empty);
		w.WriteBool(contrib.overflowed);
		w.WriteI64(contrib.min_val);
		w.WriteI64(contrib.max_val);
		w.WriteI64Vector(contrib.keys, MAX_RUNTIME_FILTER_KEYS, "filter_contribution keys");
		w.WriteBool(contrib.has_bounds);
		w.WriteBool(contrib.is_string_key);
		w.WriteU64(contrib.distinct_count);
		w.WriteU8Vector(contrib.bloom_bytes, MAX_RUNTIME_FILTER_BLOOM_BYTES, "filter_contribution bloom_bytes");
		w.WriteBoundedStringVector(contrib.string_keys, MAX_RUNTIME_FILTER_STRING_KEYS, MAX_RUNTIME_FILTER_STRING_LEN,
		                           "filter_contribution string_keys");
	}

	CheckWireLimit(resp.filter_apply_stats.size(), MAX_RUNTIME_FILTERS_PER_STAGE, "filter_apply_stats");
	w.WriteU32(static_cast<uint32_t>(resp.filter_apply_stats.size()));
	for (const auto &stats : resp.filter_apply_stats) {
		w.WriteU32(stats.filter_id);
		w.WriteU64(stats.rows_before);
		w.WriteU64(stats.rows_after);
		w.WriteBool(stats.applied);
		w.WriteBool(stats.scan_pushed);
		w.WriteBool(stats.bypassed);
	}

	CheckWireLimit(resp.written_files.size(), MAX_WRITE_MANIFEST_FILES, "written_files");
	w.WriteU32(static_cast<uint32_t>(resp.written_files.size()));
	for (const auto &wf : resp.written_files) {
		w.WriteU32(wf.file_ordinal);
		w.WriteString(wf.file_path);
		w.WriteString(wf.final_file_name);
		w.WriteU64(wf.row_count);
		w.WriteU64(wf.byte_size);
		w.WriteString(wf.sha256_checksum);
	}
	return w.Take();
}

StartStageResponse DecodeStartStageResponse(const vector<data_t> &bytes) {
	WireReader r(bytes);
	StartStageResponse resp;
	resp.ok = r.ReadBool();
	resp.actual_pipeline_graph_digest = r.ReadString();
	resp.rows_produced = r.ReadU64();
	resp.bytes_sent = r.ReadU64();
	resp.optimizer_invocations = r.ReadU64();
	resp.error_message = r.ReadString();

	const uint32_t contrib_count = r.ReadU32();
	CheckWireLimit(contrib_count, MAX_RUNTIME_FILTERS_PER_STAGE, "filter_contributions");
	r.RequireBytes(static_cast<idx_t>(contrib_count) * 48);
	resp.filter_contributions.reserve(contrib_count);
	for (uint32_t i = 0; i < contrib_count; i++) {
		RuntimeFilterContributionWire contrib;
		contrib.filter_id = r.ReadU32();
		contrib.producer_partition = r.ReadU32();
		contrib.empty = r.ReadBool();
		contrib.overflowed = r.ReadBool();
		contrib.min_val = r.ReadI64();
		contrib.max_val = r.ReadI64();
		contrib.keys = r.ReadI64Vector(MAX_RUNTIME_FILTER_KEYS, "filter_contribution keys");
		contrib.has_bounds = r.ReadBool();
		contrib.is_string_key = r.ReadBool();
		contrib.distinct_count = r.ReadU64();
		contrib.bloom_bytes = r.ReadU8Vector(MAX_RUNTIME_FILTER_BLOOM_BYTES, "filter_contribution bloom_bytes");
		contrib.string_keys = r.ReadBoundedStringVector(MAX_RUNTIME_FILTER_STRING_KEYS, MAX_RUNTIME_FILTER_STRING_LEN,
		                                                "filter_contribution string_keys");
		resp.filter_contributions.push_back(std::move(contrib));
	}

	const uint32_t apply_stats_count = r.ReadU32();
	CheckWireLimit(apply_stats_count, MAX_RUNTIME_FILTERS_PER_STAGE, "filter_apply_stats");
	r.RequireBytes(static_cast<idx_t>(apply_stats_count) * 23);
	resp.filter_apply_stats.reserve(apply_stats_count);
	for (uint32_t i = 0; i < apply_stats_count; i++) {
		RuntimeFilterApplyStats stats;
		stats.filter_id = r.ReadU32();
		stats.rows_before = r.ReadU64();
		stats.rows_after = r.ReadU64();
		stats.applied = r.ReadBool();
		stats.scan_pushed = r.ReadBool();
		stats.bypassed = r.ReadBool();
		resp.filter_apply_stats.push_back(stats);
	}

	const uint32_t written_files_count = r.ReadU32();
	CheckWireLimit(written_files_count, MAX_WRITE_MANIFEST_FILES, "written_files");
	// Each WrittenFileWire requires at least 4 (ordinal) + 4*3 (empty string lengths) + 8*2 (row/byte counts) = 32
	// bytes.
	r.RequireBytes(static_cast<idx_t>(written_files_count) * 32);
	resp.written_files.reserve(written_files_count);
	for (uint32_t i = 0; i < written_files_count; i++) {
		WrittenFileWire wf;
		wf.file_ordinal = r.ReadU32();
		wf.file_path = r.ReadString();
		wf.final_file_name = r.ReadString();
		wf.row_count = r.ReadU64();
		wf.byte_size = r.ReadU64();
		wf.sha256_checksum = r.ReadString();
		resp.written_files.push_back(std::move(wf));
	}

	r.ExpectEnd();
	return resp;
}

vector<data_t> EncodeExchangeDataRequest(const ExchangeDataRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteU32(req.exchange_id);
	w.WriteU32(req.partition_id);
	w.WriteU32(req.producer_partition);
	w.WriteBytes(req.chunk_frame_bytes);
	return w.Take();
}

ExchangeDataRequest DecodeExchangeDataRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	ExchangeDataRequest req;
	req.query_id = r.ReadString();
	req.exchange_id = r.ReadU32();
	req.partition_id = r.ReadU32();
	req.producer_partition = r.ReadU32();
	req.chunk_frame_bytes = r.ReadBytes();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeExchangePushResult(ExchangePushResult result) {
	WireWriter w;
	w.WriteU8(static_cast<uint8_t>(result));
	return w.Take();
}

ExchangePushResult DecodeExchangePushResult(const vector<data_t> &bytes) {
	WireReader r(bytes);
	const uint8_t result = r.ReadU8();
	r.ExpectEnd();
	if (result > static_cast<uint8_t>(ExchangePushResult::CONSUMER_FINISHED)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_PUSH_RESULT",
		                    StringUtil::Format("unknown exchange push result %u", static_cast<uint32_t>(result)));
	}
	return static_cast<ExchangePushResult>(result);
}

vector<data_t> EncodeExchangeEosRequest(const ExchangeEosRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteU32(req.exchange_id);
	w.WriteU32(req.partition_id);
	w.WriteU32(req.producer_partition);
	return w.Take();
}

ExchangeEosRequest DecodeExchangeEosRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	ExchangeEosRequest req;
	req.query_id = r.ReadString();
	req.exchange_id = r.ReadU32();
	req.partition_id = r.ReadU32();
	req.producer_partition = r.ReadU32();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeExchangeErrorRequest(const ExchangeErrorRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteU32(req.exchange_id);
	w.WriteU32(req.partition_id);
	w.WriteString(req.reason);
	return w.Take();
}

ExchangeErrorRequest DecodeExchangeErrorRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	ExchangeErrorRequest req;
	req.query_id = r.ReadString();
	req.exchange_id = r.ReadU32();
	req.partition_id = r.ReadU32();
	req.reason = r.ReadString();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeCancelQueryRequest(const CancelQueryRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteString(req.reason);
	return w.Take();
}

CancelQueryRequest DecodeCancelQueryRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	CancelQueryRequest req;
	req.query_id = r.ReadString();
	req.reason = r.ReadString();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeHeartbeatRequest(const HeartbeatRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteU64(req.coordinator_time_ms);
	return w.Take();
}

HeartbeatRequest DecodeHeartbeatRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	HeartbeatRequest req;
	req.query_id = r.ReadString();
	req.coordinator_time_ms = r.ReadU64();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeHeartbeatResponse(const HeartbeatResponse &resp) {
	WireWriter w;
	w.WriteBool(resp.ok);
	w.WriteU64(resp.worker_active_queries);
	return w.Take();
}

HeartbeatResponse DecodeHeartbeatResponse(const vector<data_t> &bytes) {
	WireReader r(bytes);
	HeartbeatResponse resp;
	resp.ok = r.ReadBool();
	resp.worker_active_queries = r.ReadU64();
	r.ExpectEnd();
	return resp;
}

vector<data_t> EncodePublishRuntimeFilterRequest(const PublishRuntimeFilterRequest &req) {
	ValidateRuntimeFilterKind(req.filter_kind);
	ValidateAdaptiveFilterMode(req.effective_mode);
	WireWriter w;
	w.WriteString(req.query_id);
	w.WriteU32(req.filter_id);
	w.WriteU8(req.filter_kind);
	w.WriteBool(req.disabled);
	w.WriteBool(req.complete_empty);
	w.WriteBool(req.has_bounds);
	w.WriteI64(req.min_val);
	w.WriteI64(req.max_val);
	w.WriteI64Vector(req.bloom_keys, MAX_RUNTIME_FILTER_KEYS, "bloom_keys");
	w.WriteU8(req.effective_mode);
	w.WriteU8Vector(req.bloom_bytes, MAX_RUNTIME_FILTER_BLOOM_BYTES, "bloom_bytes");
	w.WriteBoundedStringVector(req.string_keys, MAX_RUNTIME_FILTER_STRING_KEYS, MAX_RUNTIME_FILTER_STRING_LEN,
	                           "string_keys");
	return w.Take();
}

PublishRuntimeFilterRequest DecodePublishRuntimeFilterRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	PublishRuntimeFilterRequest req;
	req.query_id = r.ReadString();
	req.filter_id = r.ReadU32();
	req.filter_kind = r.ReadU8();
	ValidateRuntimeFilterKind(req.filter_kind);
	req.disabled = r.ReadBool();
	req.complete_empty = r.ReadBool();
	req.has_bounds = r.ReadBool();
	req.min_val = r.ReadI64();
	req.max_val = r.ReadI64();
	req.bloom_keys = r.ReadI64Vector(MAX_RUNTIME_FILTER_KEYS, "bloom_keys");
	req.effective_mode = r.ReadU8();
	ValidateAdaptiveFilterMode(req.effective_mode);
	req.bloom_bytes = r.ReadU8Vector(MAX_RUNTIME_FILTER_BLOOM_BYTES, "bloom_bytes");
	req.string_keys =
	    r.ReadBoundedStringVector(MAX_RUNTIME_FILTER_STRING_KEYS, MAX_RUNTIME_FILTER_STRING_LEN, "string_keys");
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeCleanupQueryRequest(const CleanupQueryRequest &req) {
	WireWriter w;
	w.WriteString(req.query_id);
	return w.Take();
}

CleanupQueryRequest DecodeCleanupQueryRequest(const vector<data_t> &bytes) {
	WireReader r(bytes);
	CleanupQueryRequest req;
	req.query_id = r.ReadString();
	r.ExpectEnd();
	return req;
}

vector<data_t> EncodeCleanupQueryResponse(const CleanupQueryResponse &resp) {
	WireWriter w;
	w.WriteBool(resp.ok);
	return w.Take();
}

CleanupQueryResponse DecodeCleanupQueryResponse(const vector<data_t> &bytes) {
	WireReader r(bytes);
	CleanupQueryResponse resp;
	resp.ok = r.ReadBool();
	r.ExpectEnd();
	return resp;
}

vector<data_t> EncodeErrorPayload(const string &error_message) {
	WireWriter w;
	w.WriteString(error_message);
	return w.Take();
}

string DecodeErrorPayload(const vector<data_t> &bytes) {
	WireReader r(bytes);
	const auto msg = r.ReadString();
	r.ExpectEnd();
	return msg;
}

//===--------------------------------------------------------------------===//
// WorkerRpcServer
//===--------------------------------------------------------------------===//

WorkerRpcServer::WorkerRpcServer(unique_ptr<TcpListener> listener_p, WorkerRpcHandlers handlers_p,
                                 idx_t max_concurrent_connections_p)
    : listener(std::move(listener_p)), handlers(std::move(handlers_p)),
      max_concurrent_connections(max_concurrent_connections_p) {
	if (!listener) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_LISTENER",
		                    "WorkerRpcServer requires a non-null TcpListener");
	}
	if (max_concurrent_connections == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_MAX_CONNECTIONS",
		                    "WorkerRpcServer max_concurrent_connections must be at least 1");
	}
}

WorkerRpcServer::~WorkerRpcServer() {
	Stop();
}

void WorkerRpcServer::Start() {
	if (started.exchange(true)) {
		return;
	}
	stopping.store(false);
	reaper_thread = std::thread(&WorkerRpcServer::ReapLoop, this);
	accept_thread = std::thread(&WorkerRpcServer::AcceptLoop, this);
}

void WorkerRpcServer::Stop() {
	{
		std::lock_guard<std::mutex> lk(conn_mutex);
		stopping.store(true);
	}
	stop_cv.notify_all();
	reap_cv.notify_all();

	string bound_canonical;
	if (listener) {
		bound_canonical = listener->BoundEndpoint().canonical;
		listener->Stop();
	}
	ActiveStreamRegistry::Get().CloseAllForServer(this);
	if (!bound_canonical.empty()) {
		WorkerConnectionPool::Get().EvictEndpoint(bound_canonical);
	}
	if (accept_thread.joinable()) {
		accept_thread.join();
	}
	if (reaper_thread.joinable()) {
		reaper_thread.join();
	}

	vector<ConnectionThreadSlot> to_join;
	{
		std::lock_guard<std::mutex> lk(conn_mutex);
		to_join.swap(connection_threads);
	}
	for (auto &slot : to_join) {
		if (slot.worker.joinable()) {
			slot.worker.join();
		}
	}
}

const NormalizedEndpoint &WorkerRpcServer::BoundEndpoint() const {
	return listener->BoundEndpoint();
}

TlsMode WorkerRpcServer::ActiveTlsMode() const {
	return listener->ActiveTlsMode();
}

uint64_t WorkerRpcServer::HandledRequests() const {
	return handled_requests.load();
}

uint64_t WorkerRpcServer::RejectedConnections() const {
	return rejected_connections.load(std::memory_order_relaxed);
}

idx_t WorkerRpcServer::MaxConcurrentConnections() const {
	return max_concurrent_connections;
}

idx_t WorkerRpcServer::TrackedConnectionThreadCount() const {
	std::lock_guard<std::mutex> lk(conn_mutex);
	return connection_threads.size();
}

bool WorkerRpcServer::IsCurrentThreadConnectionWorker() const {
	const auto self_id = std::this_thread::get_id();
	std::lock_guard<std::mutex> lk(conn_mutex);
	for (const auto &slot : connection_threads) {
		if (slot.worker.get_id() == self_id) {
			return true;
		}
	}
	return false;
}

void WorkerRpcServer::ExtractFinishedWorkersLocked(vector<std::thread> &out_workers) {
	idx_t write_idx = 0;
	for (idx_t i = 0; i < connection_threads.size(); i++) {
		auto &slot = connection_threads[i];
		if (slot.finished && slot.finished->load(std::memory_order_acquire)) {
			out_workers.push_back(std::move(slot.worker));
		} else {
			if (write_idx != i) {
				connection_threads[write_idx] = std::move(slot);
			}
			write_idx++;
		}
	}
	connection_threads.resize(write_idx);
}

void WorkerRpcServer::NotifyConnectionFinished() {
	{
		std::lock_guard<std::mutex> lk(conn_mutex);
		has_finished_connections = true;
	}
	reap_cv.notify_one();
}

void WorkerRpcServer::ReapLoop() {
	for (;;) {
		vector<std::thread> finished_workers;
		{
			std::unique_lock<std::mutex> lk(conn_mutex);
			reap_cv.wait(lk, [this]() { return stopping.load() || has_finished_connections; });
			if (stopping.load()) {
				return;
			}
			has_finished_connections = false;
			ExtractFinishedWorkersLocked(finished_workers);
		}
		JoinWorkers(finished_workers);
	}
}

void WorkerRpcServer::AcceptLoop() {
	while (!stopping.load()) {
		try {
			// Offload server-side mTLS handshake onto per-connection worker threads so slow/stalled peers never block
			// accept_thread.
			auto stream = listener->Accept(/*defer_tls_handshake=*/true);
			if (!stream) {
				if (stopping.load() || !listener || listener->IsStopped()) {
					break;
				}
				continue;
			}

			vector<std::thread> to_join;
			bool reject = false;
			{
				std::lock_guard<std::mutex> lk(conn_mutex);
				ExtractFinishedWorkersLocked(to_join);
				if (stopping.load()) {
					reject = true;
				} else if (connection_threads.size() >= max_concurrent_connections) {
					rejected_connections.fetch_add(1, std::memory_order_relaxed);
					reject = true;
				} else {
					// Reserve before spawning so push_back cannot throw and terminate a joinable thread.
					connection_threads.reserve(connection_threads.size() + 1);
					auto finished = make_shared_ptr<std::atomic<bool>>(false);
					ConnectionThreadSlot slot;
					slot.finished = finished;
					slot.worker =
					    std::thread(&WorkerRpcServer::HandleConnection, this, std::move(stream), std::move(finished));
					connection_threads.push_back(std::move(slot));
				}
			}
			JoinWorkers(to_join);
			if (reject) {
				stream->Close();
				if (stopping.load()) {
					break;
				}
				continue;
			}
		} catch (...) {
			if (stopping.load() || !listener || listener->IsStopped()) {
				break;
			}
			// Wakeable backoff so transient EMFILE/ENFILE does not busy-spin accept_thread.
			std::unique_lock<std::mutex> lk(conn_mutex);
			stop_cv.wait_for(lk, std::chrono::milliseconds(20), [this]() { return stopping.load(); });
		}
	}
}

void WorkerRpcServer::HandleConnection(unique_ptr<TcpStream> stream, shared_ptr<std::atomic<bool>> finished) {
	// Destruction order (reverse of declaration):
	//   1. reg_guard unregisters raw_stream from ActiveStreamRegistry while `stream` is still alive.
	//   2. close_guard closes the socket/SSL session so peers observe EOF before reaping.
	//   3. finished_guard publishes finished=true and wakes reaper_thread.
	struct FinishedGuard {
		WorkerRpcServer *server;
		shared_ptr<std::atomic<bool>> flag;
		~FinishedGuard() {
			if (flag) {
				flag->store(true, std::memory_order_release);
			}
			if (server) {
				server->NotifyConnectionFinished();
			}
		}
	} finished_guard {this, std::move(finished)};

	struct StreamCloseGuard {
		TcpStream *stream;
		~StreamCloseGuard() {
			if (stream) {
				stream->Close();
			}
		}
	} close_guard {stream.get()};

	TcpStream *raw_stream = stream.get();
	ActiveStreamRegistry::Get().Register(this, raw_stream);
	struct StreamRegGuard {
		const WorkerRpcServer *server;
		TcpStream *stream;
		~StreamRegGuard() {
			ActiveStreamRegistry::Get().Unregister(server, stream);
		}
	} reg_guard {this, raw_stream};

	if (stopping.load()) {
		stream->Close();
		return;
	}
	if (!stream->CompleteServerTlsHandshake(DEFAULT_CONNECT_TIMEOUT_MS)) {
		return;
	}

	while (!stopping.load() && stream->IsOpen()) {
		RpcFrame frame;
		try {
			if (!stream->RecvRpcFrame(frame, DEFAULT_MAX_RPC_PAYLOAD_BYTES, SERVER_IDLE_CONNECTION_TIMEOUT_MS)) {
				break;
			}
		} catch (const std::exception &) {
			break;
		}

		try {
			DispatchFrame(*stream, frame);
		} catch (const std::exception &ex) {
			if (!stream->IsOpen() || stream->IsWriteBroken()) {
				stream->Close();
				break;
			}
			try {
				stream->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::ERROR_RESP), 0,
				                     EncodeErrorPayload(ex.what()));
			} catch (const std::exception &) {
				break;
			}
		}
	}
}

void WorkerRpcServer::DispatchFrame(TcpStream &stream, const RpcFrame &frame) {
	handled_requests.fetch_add(1);
	switch (static_cast<RpcMessageType>(frame.msg_type)) {
	case RpcMessageType::HELLO_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_hello), "HELLO");
		const auto req = DecodeHelloRequest(frame.payload);
		const auto resp = handlers.on_hello(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HELLO_RESP), 0, EncodeHelloResponse(resp));
		return;
	}
	case RpcMessageType::PREPARE_EXCHANGE_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_prepare_exchange), "PREPARE_EXCHANGE");
		const auto req = DecodePrepareExchangeRequest(frame.payload);
		handlers.on_prepare_exchange(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::PREPARE_EXCHANGE_RESP), 0, {});
		return;
	}
	case RpcMessageType::START_STAGE_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_start_stage), "START_STAGE");
		const auto req = DecodeStartStageRequest(frame.payload);
		const auto resp = handlers.on_start_stage(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::START_STAGE_RESP), 0, EncodeStartStageResponse(resp));
		return;
	}
	case RpcMessageType::EXCHANGE_DATA_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_exchange_data), "EXCHANGE_DATA");
		const auto req = DecodeExchangeDataRequest(frame.payload);
		const auto result = handlers.on_exchange_data(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::EXCHANGE_DATA_RESP), 0,
		                    EncodeExchangePushResult(result));
		return;
	}
	case RpcMessageType::EXCHANGE_EOS_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_exchange_eos), "EXCHANGE_EOS");
		const auto req = DecodeExchangeEosRequest(frame.payload);
		handlers.on_exchange_eos(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::EXCHANGE_EOS_RESP), 0, {});
		return;
	}
	case RpcMessageType::EXCHANGE_ERROR_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_exchange_error), "EXCHANGE_ERROR");
		const auto req = DecodeExchangeErrorRequest(frame.payload);
		handlers.on_exchange_error(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::EXCHANGE_ERROR_RESP), 0, {});
		return;
	}
	case RpcMessageType::CANCEL_QUERY_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_cancel_query), "CANCEL_QUERY");
		const auto req = DecodeCancelQueryRequest(frame.payload);
		handlers.on_cancel_query(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::CANCEL_QUERY_RESP), 0, {});
		return;
	}
	case RpcMessageType::HEARTBEAT_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_heartbeat), "HEARTBEAT");
		const auto req = DecodeHeartbeatRequest(frame.payload);
		const auto resp = handlers.on_heartbeat(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0, EncodeHeartbeatResponse(resp));
		return;
	}
	case RpcMessageType::PUBLISH_RUNTIME_FILTER_REQ: {
		RequireHandler(static_cast<bool>(handlers.on_publish_runtime_filter), "PUBLISH_RUNTIME_FILTER");
		const auto req = DecodePublishRuntimeFilterRequest(frame.payload);
		handlers.on_publish_runtime_filter(req);
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::PUBLISH_RUNTIME_FILTER_RESP), 0, {});
		return;
	}
	case RpcMessageType::CLEANUP_QUERY_REQ: {
		const auto req = DecodeCleanupQueryRequest(frame.payload);
		const auto resp = handlers.on_cleanup_query ? handlers.on_cleanup_query(req) : CleanupQueryResponse {true};
		stream.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::CLEANUP_QUERY_RESP), 0,
		                    EncodeCleanupQueryResponse(resp));
		return;
	}
	default:
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNKNOWN_RPC_TYPE",
		                    "Unsupported RPC message opcode " + std::to_string(frame.msg_type));
	}
}

//===--------------------------------------------------------------------===//
// PersistentExchangeSender
//===--------------------------------------------------------------------===//

PersistentExchangeSender::PersistentExchangeSender(const GlobalWorkerSettings &settings_p, uint32_t timeout_ms_p)
    : settings(settings_p), timeout_ms(timeout_ms_p) {
}

PersistentExchangeSender::~PersistentExchangeSender() {
	CloseAll();
}

RpcFrame PersistentExchangeSender::SendPooledExchangeRpc(const string &endpoint, RpcMessageType req_type,
                                                         RpcMessageType expected_resp_type,
                                                         const vector<data_t> &payload, bool allow_recv_retry) {
	const auto normalized = ParseAndNormalizeEndpoint(endpoint);
	auto it = streams.find(normalized.canonical);
	if (it == streams.end() || !it->second.stream || !it->second.stream->IsOpen()) {
		auto acquired = WorkerConnectionPool::Get().Acquire(normalized, settings, timeout_ms);
		ActiveStreamEntry entry;
		entry.endpoint = normalized;
		entry.stream = std::move(acquired.stream);
		entry.from_pool = acquired.from_pool;
		it = streams.insert_or_assign(normalized.canonical, std::move(entry)).first;
	}

	const bool was_from_pool = it->second.from_pool;
	bool send_completed = false;
	try {
		it->second.stream->SendRpcFrame(static_cast<uint16_t>(req_type), 0, payload, timeout_ms);
		send_completed = true;
		RpcFrame resp_frame;
		if (!it->second.stream->RecvRpcFrame(resp_frame, DEFAULT_MAX_RPC_PAYLOAD_BYTES, timeout_ms)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_EOF",
			                    "Peer closed connection before sending RPC response");
		}
		if (resp_frame.msg_type == static_cast<uint16_t>(RpcMessageType::ERROR_RESP)) {
			const auto remote_error = DecodeErrorPayload(resp_frame.payload);
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "REMOTE_RPC_ERROR", remote_error);
		}
		if (resp_frame.msg_type != static_cast<uint16_t>(expected_resp_type)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_RPC_RESPONSE",
			                    "Expected RPC response opcode " +
			                        std::to_string(static_cast<uint16_t>(expected_resp_type)) + ", got " +
			                        std::to_string(resp_frame.msg_type));
		}
		it->second.from_pool = false;
		return resp_frame;
	} catch (const std::exception &ex) {
		if (it->second.stream) {
			it->second.stream->Close();
		}
		streams.erase(it);
		const bool can_retry = was_from_pool && IsTransientPoolSocketError(ex) && (!send_completed || allow_recv_retry);
		if (!can_retry) {
			throw;
		}
	}

	const uint32_t connect_timeout_ms = WorkerRpcClient::EffectiveConnectTimeoutMs(timeout_ms);
	auto fresh = TcpClient::Connect(normalized, settings, connect_timeout_ms);
	auto resp_frame = SendRpcAndExpect(*fresh, req_type, expected_resp_type, payload, timeout_ms);
	ActiveStreamEntry fresh_entry;
	fresh_entry.endpoint = normalized;
	fresh_entry.stream = std::move(fresh);
	fresh_entry.from_pool = false;
	streams.insert_or_assign(normalized.canonical, std::move(fresh_entry));
	return resp_frame;
}

ExchangePushResult PersistentExchangeSender::SendData(const string &endpoint, const ExchangeDataRequest &req) {
	const auto resp_frame =
	    SendPooledExchangeRpc(endpoint, RpcMessageType::EXCHANGE_DATA_REQ, RpcMessageType::EXCHANGE_DATA_RESP,
	                          EncodeExchangeDataRequest(req), /*allow_recv_retry=*/false);
	return DecodeExchangePushResult(resp_frame.payload);
}

void PersistentExchangeSender::SendEos(const string &endpoint, const ExchangeEosRequest &req) {
	SendPooledExchangeRpc(endpoint, RpcMessageType::EXCHANGE_EOS_REQ, RpcMessageType::EXCHANGE_EOS_RESP,
	                      EncodeExchangeEosRequest(req), /*allow_recv_retry=*/true);
}

void PersistentExchangeSender::SendError(const string &endpoint, const ExchangeErrorRequest &req) {
	SendPooledExchangeRpc(endpoint, RpcMessageType::EXCHANGE_ERROR_REQ, RpcMessageType::EXCHANGE_ERROR_RESP,
	                      EncodeExchangeErrorRequest(req), /*allow_recv_retry=*/true);
}

void PersistentExchangeSender::CloseAll() {
	for (auto &entry : streams) {
		if (entry.second.stream && entry.second.stream->IsOpen() && !entry.second.stream->IsWriteBroken()) {
			WorkerConnectionPool::Get().Release(entry.second.endpoint, settings, std::move(entry.second.stream));
		}
	}
	streams.clear();
}

//===--------------------------------------------------------------------===//
// WorkerRpcClient
//===--------------------------------------------------------------------===//

WorkerProbeResult WorkerRpcClient::Hello(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                         const HelloRequest &req, uint32_t timeout_ms) {
	const auto start = std::chrono::steady_clock::now();
	const auto resp_frame = ExecutePooledRpc(endpoint, settings, RpcMessageType::HELLO_REQ, RpcMessageType::HELLO_RESP,
	                                         EncodeHelloRequest(req), timeout_ms, /*allow_recv_retry=*/true);
	auto resp = DecodeHelloResponse(resp_frame.payload);
	const auto elapsed_us =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
	resp.rtt_ms = static_cast<double>(elapsed_us) / 1000.0;
	return resp;
}

void WorkerRpcClient::PrepareExchange(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                      const PrepareExchangeRequest &req, uint32_t timeout_ms) {
	(void)ExecutePooledRpc(endpoint, settings, RpcMessageType::PREPARE_EXCHANGE_REQ,
	                       RpcMessageType::PREPARE_EXCHANGE_RESP, EncodePrepareExchangeRequest(req), timeout_ms,
	                       /*allow_recv_retry=*/true);
}

StartStageResponse WorkerRpcClient::StartStageTask(const NormalizedEndpoint &endpoint,
                                                   const GlobalWorkerSettings &settings, const StartStageRequest &req,
                                                   uint32_t timeout_ms) {
	const auto resp_frame =
	    ExecutePooledRpc(endpoint, settings, RpcMessageType::START_STAGE_REQ, RpcMessageType::START_STAGE_RESP,
	                     EncodeStartStageRequest(req), timeout_ms, /*allow_recv_retry=*/false);
	return DecodeStartStageResponse(resp_frame.payload);
}

void WorkerRpcClient::CancelQuery(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                  const CancelQueryRequest &req, uint32_t timeout_ms) {
	(void)ExecutePooledRpc(endpoint, settings, RpcMessageType::CANCEL_QUERY_REQ, RpcMessageType::CANCEL_QUERY_RESP,
	                       EncodeCancelQueryRequest(req), timeout_ms, /*allow_recv_retry=*/true);
}

HeartbeatResponse WorkerRpcClient::Heartbeat(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                             const HeartbeatRequest &req, uint32_t timeout_ms) {
	const auto resp_frame =
	    ExecutePooledRpc(endpoint, settings, RpcMessageType::HEARTBEAT_REQ, RpcMessageType::HEARTBEAT_RESP,
	                     EncodeHeartbeatRequest(req), timeout_ms, /*allow_recv_retry=*/true);
	return DecodeHeartbeatResponse(resp_frame.payload);
}

void WorkerRpcClient::PublishRuntimeFilter(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                           const PublishRuntimeFilterRequest &req, uint32_t timeout_ms) {
	(void)ExecutePooledRpc(endpoint, settings, RpcMessageType::PUBLISH_RUNTIME_FILTER_REQ,
	                       RpcMessageType::PUBLISH_RUNTIME_FILTER_RESP, EncodePublishRuntimeFilterRequest(req),
	                       timeout_ms, /*allow_recv_retry=*/true);
}

CleanupQueryResponse WorkerRpcClient::CleanupQuery(const NormalizedEndpoint &endpoint,
                                                   const GlobalWorkerSettings &settings, const CleanupQueryRequest &req,
                                                   uint32_t timeout_ms) {
	const auto resp_frame =
	    ExecutePooledRpc(endpoint, settings, RpcMessageType::CLEANUP_QUERY_REQ, RpcMessageType::CLEANUP_QUERY_RESP,
	                     EncodeCleanupQueryRequest(req), timeout_ms, /*allow_recv_retry=*/true);
	return DecodeCleanupQueryResponse(resp_frame.payload);
}

WorkerConnectionPoolStats WorkerRpcClient::GetConnectionPoolStats() {
	return WorkerConnectionPool::Get().GetStats();
}

void WorkerRpcClient::ClearConnectionPool() {
	WorkerConnectionPool::Get().Clear();
}

uint32_t WorkerRpcClient::EffectiveConnectTimeoutMs(uint32_t rpc_timeout_ms) {
	return std::min<uint32_t>(rpc_timeout_ms, DEFAULT_CONNECT_TIMEOUT_MS);
}

void JoinWorkers(vector<std::thread> &workers) {
	for (auto &worker : workers) {
		if (worker.joinable()) {
			worker.join();
		}
	}
}

} // namespace duckskein
void JoinWorkers(vector<std::thread> &workers) {
	for (auto &worker : workers) {
		if (worker.joinable()) {
			worker.join();
		}
	}
}

} // namespace duckdb
