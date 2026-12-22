#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/config.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>

namespace duckdb {
namespace duckskein {

// Wire RPC message opcodes carried in RpcFrame::msg_type.
enum class RpcMessageType : uint16_t {
	HELLO_REQ = 1,
	HELLO_RESP = 2,
	PREPARE_EXCHANGE_REQ = 3,
	PREPARE_EXCHANGE_RESP = 4,
	START_STAGE_REQ = 5,
	START_STAGE_RESP = 6,
	EXCHANGE_DATA_REQ = 7,
	EXCHANGE_DATA_RESP = 8,
	EXCHANGE_EOS_REQ = 9,
	EXCHANGE_EOS_RESP = 10,
	EXCHANGE_ERROR_REQ = 11,
	EXCHANGE_ERROR_RESP = 12,
	CANCEL_QUERY_REQ = 13,
	CANCEL_QUERY_RESP = 14,
	HEARTBEAT_REQ = 15,
	HEARTBEAT_RESP = 16,
	PUBLISH_RUNTIME_FILTER_REQ = 17,
	PUBLISH_RUNTIME_FILTER_RESP = 18,
	CLEANUP_QUERY_REQ = 19,
	CLEANUP_QUERY_RESP = 20,
	ERROR_RESP = 0xFFFF
};

// Output transport routing mode for a distributed Worker stage fragment.
enum class StageOutputRoutingKind : uint8_t {
	GATHER = 0,
	HASH_REPARTITION = 1,
	BROADCAST = 2,
	SHARED_SPOOL = 3,
	PARALLEL_PARQUET_WRITE = 4
};

// Routing contract telling a Worker where to stream output DataChunks from a stage fragment.
struct StageOutputRouting {
	StageOutputRoutingKind kind = StageOutputRoutingKind::GATHER;
	uint32_t exchange_id = 0;
	uint32_t producer_partition = 0;
	// Column indices in the stage output chunk used for HASH_REPARTITION.
	vector<uint32_t> hash_key_columns;
	// Downstream target endpoints: 1 endpoint for GATHER, W endpoints for HASH_REPARTITION / BROADCAST.
	vector<string> target_endpoints;
	// Object-store / filesystem prefix URI for SHARED_SPOOL mode.
	string spool_uri;
	bool compress_chunks = false;
	// Parallel multi-Worker Parquet write parameters (populated only when kind == PARALLEL_PARQUET_WRITE).
	string write_staging_dir;
	string write_request_id;
	vector<string> write_column_names;
	string write_compression;
	uint64_t write_row_group_size = 122880ULL;
	bool write_empty_file = true;
};

struct HelloRequest {
	string caller_core_build_id;
	string caller_execution_profile_id;
};

struct PrepareExchangeRequest {
	string query_id;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	uint32_t expected_producers = 1;
	uint64_t credit_limit_bytes = 64ULL * 1024ULL * 1024ULL;
};

// Build-side specification instructing a Worker stage to extract Runtime Filter keys from its output.
struct BuildRuntimeFilterSpec {
	uint32_t filter_id = 0;
	uint32_t key_column_idx = 0;
	uint8_t filter_kind = 1; // 0 = MIN_MAX, 1 = BLOOM_SET
	uint64_t max_bloom_entries = 65536ULL;
	uint32_t bloom_num_blocks = 1024U;
	uint32_t in_set_limit = 1024U;
};

// Probe-side specification instructing a Worker stage to wait for and apply a published Runtime Filter.
struct ProbeRuntimeFilterSpec {
	uint32_t filter_id = 0;
	uint32_t key_column_idx = 0;
	uint32_t wait_timeout_ms = 5000U;
	bool allow_scan_pushdown = true;
	// -1 = stage output filtering only; >= 0 = DFS ordinal of target PhysicalTableScan inside this stage.
	int32_t target_scan_ordinal = -1;
	uint32_t target_scan_col_idx = 0;
	bool enable_adaptive_bypass = true;
};

// Build-side contribution returned by a Worker stage for Coordinator Runtime Filter merging.
struct RuntimeFilterContributionWire {
	uint32_t filter_id = 0;
	uint32_t producer_partition = 0;
	bool empty = true;
	bool overflowed = false;
	int64_t min_val = 0;
	int64_t max_val = 0;
	vector<int64_t> keys;
	bool has_bounds = false;
	bool is_string_key = false;
	uint64_t distinct_count = 0;
	vector<uint8_t> bloom_bytes;
	vector<string> string_keys;
};

// Probe-side pruning telemetry reported by a Worker stage for EXPLAIN ANALYZE and tests.
struct RuntimeFilterApplyStats {
	uint32_t filter_id = 0;
	uint64_t rows_before = 0;
	uint64_t rows_after = 0;
	bool applied = false;
	bool scan_pushed = false;
	bool bypassed = false;
};

using RuntimeFilterApplyStatsWire = RuntimeFilterApplyStats;

// Coordinator-to-Worker RPC publishing a merged Runtime Filter artifact (Design Doc 05).
struct PublishRuntimeFilterRequest {
	string query_id;
	uint32_t filter_id = 0;
	uint8_t filter_kind = 1; // 0 = MIN_MAX, 1 = BLOOM_SET
	bool disabled = false;
	bool complete_empty = false;
	bool has_bounds = false;
	int64_t min_val = 0;
	int64_t max_val = 0;
	vector<int64_t> bloom_keys;
	uint8_t effective_mode = 0; // AdaptiveFilterMode
	vector<uint8_t> bloom_bytes;
	vector<string> string_keys;
};

struct StartStageRequest {
	string query_id;
	string worker_session_id;
	uint32_t stage_id = 0;
	uint32_t worker_position = 0;
	vector<data_t> plan_envelope_bytes;
	StageOutputRouting output_routing;
	// When the transaction of the statement started, which is what now() and age() use
	timestamp_t transaction_start;
	vector<BuildRuntimeFilterSpec> build_filters;
	vector<ProbeRuntimeFilterSpec> probe_filters;
};

// Wire metadata for one immutable Parquet shard written by a Worker during PARALLEL_PARQUET_WRITE.
struct WrittenFileWire {
	uint32_t file_ordinal = 0;
	string file_path;
	string final_file_name;
	uint64_t row_count = 0;
	uint64_t byte_size = 0;
	string sha256_checksum;
};

struct StartStageResponse {
	bool ok = false;
	string actual_pipeline_graph_digest;
	uint64_t rows_produced = 0;
	uint64_t bytes_sent = 0;
	uint64_t optimizer_invocations = 0;
	string error_message;
	vector<RuntimeFilterContributionWire> filter_contributions;
	vector<RuntimeFilterApplyStats> filter_apply_stats;
	vector<WrittenFileWire> written_files;
};

// Answer of the receiving side to one data frame. A failed exchange is reported as an RPC error instead.
enum class ExchangePushResult : uint8_t {
	ACCEPTED = 0,
	// No credit became available in time; the producer sends the same frame again.
	NO_CREDIT = 1,
	// The consumer needs no more chunks; the producer stops sending to it without an error.
	CONSUMER_FINISHED = 2
};

struct ExchangeDataRequest {
	string query_id;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	uint32_t producer_partition = 0;
	vector<data_t> chunk_frame_bytes;
};

struct ExchangeEosRequest {
	string query_id;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	uint32_t producer_partition = 0;
};

struct ExchangeErrorRequest {
	string query_id;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	string reason;
};

struct CancelQueryRequest {
	string query_id;
	string reason;
};

struct HeartbeatRequest {
	string query_id;
	uint64_t coordinator_time_ms = 0;
};

struct HeartbeatResponse {
	bool ok = true;
	uint64_t worker_active_queries = 0;
};

struct CleanupQueryRequest {
	string query_id;
};

struct CleanupQueryResponse {
	bool ok = true;
};

// Binary wire codecs for all RPC payloads (little-endian, strictly bounds-checked).
vector<data_t> EncodeHelloRequest(const HelloRequest &req);
HelloRequest DecodeHelloRequest(const vector<data_t> &bytes);
vector<data_t> EncodeHelloResponse(const WorkerProbeResult &resp);
WorkerProbeResult DecodeHelloResponse(const vector<data_t> &bytes);

vector<data_t> EncodePrepareExchangeRequest(const PrepareExchangeRequest &req);
PrepareExchangeRequest DecodePrepareExchangeRequest(const vector<data_t> &bytes);

vector<data_t> EncodeStartStageRequest(const StartStageRequest &req);
StartStageRequest DecodeStartStageRequest(const vector<data_t> &bytes);
vector<data_t> EncodeStartStageResponse(const StartStageResponse &resp);
StartStageResponse DecodeStartStageResponse(const vector<data_t> &bytes);

vector<data_t> EncodeExchangeDataRequest(const ExchangeDataRequest &req);
ExchangeDataRequest DecodeExchangeDataRequest(const vector<data_t> &bytes);
vector<data_t> EncodeExchangePushResult(ExchangePushResult result);
ExchangePushResult DecodeExchangePushResult(const vector<data_t> &bytes);
vector<data_t> EncodeExchangeEosRequest(const ExchangeEosRequest &req);
ExchangeEosRequest DecodeExchangeEosRequest(const vector<data_t> &bytes);
vector<data_t> EncodeExchangeErrorRequest(const ExchangeErrorRequest &req);
ExchangeErrorRequest DecodeExchangeErrorRequest(const vector<data_t> &bytes);

vector<data_t> EncodeCancelQueryRequest(const CancelQueryRequest &req);
CancelQueryRequest DecodeCancelQueryRequest(const vector<data_t> &bytes);

vector<data_t> EncodeHeartbeatRequest(const HeartbeatRequest &req);
HeartbeatRequest DecodeHeartbeatRequest(const vector<data_t> &bytes);
vector<data_t> EncodeHeartbeatResponse(const HeartbeatResponse &resp);
HeartbeatResponse DecodeHeartbeatResponse(const vector<data_t> &bytes);

vector<data_t> EncodePublishRuntimeFilterRequest(const PublishRuntimeFilterRequest &req);
PublishRuntimeFilterRequest DecodePublishRuntimeFilterRequest(const vector<data_t> &bytes);

vector<data_t> EncodeCleanupQueryRequest(const CleanupQueryRequest &req);
CleanupQueryRequest DecodeCleanupQueryRequest(const vector<data_t> &bytes);
vector<data_t> EncodeCleanupQueryResponse(const CleanupQueryResponse &resp);
CleanupQueryResponse DecodeCleanupQueryResponse(const vector<data_t> &bytes);

vector<data_t> EncodeErrorPayload(const string &error_message);
string DecodeErrorPayload(const vector<data_t> &bytes);

// Handler callbacks invoked by WorkerRpcServer on incoming persistent connections.
struct WorkerRpcHandlers {
	std::function<WorkerProbeResult(const HelloRequest &)> on_hello;
	std::function<void(const PrepareExchangeRequest &)> on_prepare_exchange;
	std::function<StartStageResponse(const StartStageRequest &)> on_start_stage;
	std::function<ExchangePushResult(const ExchangeDataRequest &)> on_exchange_data;
	std::function<void(const ExchangeEosRequest &)> on_exchange_eos;
	std::function<void(const ExchangeErrorRequest &)> on_exchange_error;
	std::function<void(const CancelQueryRequest &)> on_cancel_query;
	std::function<HeartbeatResponse(const HeartbeatRequest &)> on_heartbeat;
	std::function<void(const PublishRuntimeFilterRequest &)> on_publish_runtime_filter;
	std::function<CleanupQueryResponse(const CleanupQueryRequest &)> on_cleanup_query;
};

// Multi-threaded TCP/mTLS RPC server serving persistent control and native DataChunk exchange connections.
class WorkerRpcServer {
public:
	static constexpr idx_t DEFAULT_MAX_CONCURRENT_CONNECTIONS = 128;

	WorkerRpcServer(unique_ptr<TcpListener> listener_p, WorkerRpcHandlers handlers_p,
	                idx_t max_concurrent_connections_p = DEFAULT_MAX_CONCURRENT_CONNECTIONS);
	~WorkerRpcServer();

	WorkerRpcServer(const WorkerRpcServer &) = delete;
	WorkerRpcServer &operator=(const WorkerRpcServer &) = delete;

	void Start();
	void Stop();

	const NormalizedEndpoint &BoundEndpoint() const;
	TlsMode ActiveTlsMode() const;
	uint64_t HandledRequests() const;
	uint64_t RejectedConnections() const;
	idx_t MaxConcurrentConnections() const;
	idx_t TrackedConnectionThreadCount() const;
	// Returns true iff the calling thread is one of this server's active connection worker threads.
	bool IsCurrentThreadConnectionWorker() const;

private:
	struct ConnectionThreadSlot {
		std::thread worker;
		shared_ptr<std::atomic<bool>> finished;
	};

	void AcceptLoop();
	void ReapLoop();
	void ExtractFinishedWorkersLocked(vector<std::thread> &out_workers);
	void NotifyConnectionFinished();
	void HandleConnection(unique_ptr<TcpStream> stream, shared_ptr<std::atomic<bool>> finished);
	void DispatchFrame(TcpStream &stream, const RpcFrame &frame);

	unique_ptr<TcpListener> listener;
	WorkerRpcHandlers handlers;
	idx_t max_concurrent_connections = DEFAULT_MAX_CONCURRENT_CONNECTIONS;
	std::atomic<bool> started {false};
	std::atomic<bool> stopping {false};
	std::atomic<uint64_t> handled_requests {0};
	std::atomic<uint64_t> rejected_connections {0};
	std::thread accept_thread;
	std::thread reaper_thread;

	mutable std::mutex conn_mutex;
	std::condition_variable stop_cv;
	std::condition_variable reap_cv;
	bool has_finished_connections = false;
	vector<ConnectionThreadSlot> connection_threads;
};

// Persistent streaming sender keeping one pooled TCP/mTLS connection open per downstream endpoint for native
// DataChunks.
class PersistentExchangeSender {
public:
	explicit PersistentExchangeSender(const GlobalWorkerSettings &settings_p, uint32_t timeout_ms_p = 30000);
	~PersistentExchangeSender();

	PersistentExchangeSender(const PersistentExchangeSender &) = delete;
	PersistentExchangeSender &operator=(const PersistentExchangeSender &) = delete;

	ExchangePushResult SendData(const string &endpoint, const ExchangeDataRequest &req);
	void SendEos(const string &endpoint, const ExchangeEosRequest &req);
	void SendError(const string &endpoint, const ExchangeErrorRequest &req);
	void CloseAll();

private:
	struct ActiveStreamEntry {
		NormalizedEndpoint endpoint;
		unique_ptr<TcpStream> stream;
		bool from_pool = false;
	};

	RpcFrame SendRequest(const string &endpoint, RpcMessageType req_type, RpcMessageType expected_resp_type,
	                     const vector<data_t> &payload, bool allow_recv_retry);

	GlobalWorkerSettings settings;
	uint32_t timeout_ms;
	unordered_map<string, ActiveStreamEntry> streams;
};

// Diagnostics snapshot of the process-wide bounded TCP/mTLS Worker connection pool.
struct WorkerConnectionPoolStats {
	idx_t idle_connections = 0;
	uint64_t hits = 0;
	uint64_t misses = 0;
	uint64_t evictions = 0;
};

// Pooled RPC client helpers for control-plane, runtime filter, and preflight probes.
class WorkerRpcClient {
public:
	static WorkerProbeResult Hello(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                               const HelloRequest &req, uint32_t timeout_ms = 5000);

	static void PrepareExchange(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                            const PrepareExchangeRequest &req, uint32_t timeout_ms = 10000);

	static StartStageResponse StartStageTask(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                         const StartStageRequest &req, uint32_t timeout_ms = 300000);

	static void CancelQuery(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                        const CancelQueryRequest &req, uint32_t timeout_ms = 10000);

	static HeartbeatResponse Heartbeat(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                   const HeartbeatRequest &req, uint32_t timeout_ms = 5000);

	static void PublishRuntimeFilter(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                 const PublishRuntimeFilterRequest &req, uint32_t timeout_ms = 10000);

	static CleanupQueryResponse CleanupQuery(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                         const CleanupQueryRequest &req, uint32_t timeout_ms = 5000);

	static WorkerConnectionPoolStats GetConnectionPoolStats();
	static void ClearConnectionPool();
	// Caps outbound TCP connect + mTLS handshake timeout independently from long-running RPC execution timeouts.
	static uint32_t EffectiveConnectTimeoutMs(uint32_t rpc_timeout_ms);
};

} // namespace duckskein
} // namespace duckdb
