#pragma once

#include "duckdb/common/deque.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/io_reactor.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>

namespace duckdb {
class DatabaseInstance;

namespace duckskein {

class MetricsRegistry;
class MuxConnection;

struct MuxStreamCloseInfo {
	ErrorData error;
	bool reused_connection = false;
	bool connected_before_close = false;
};

// A single logical bidirectional stream (`stream_id > 0`) multiplexed over a shared persistent MuxConnection on
// IoReactor. Preserves strict FIFO message ordering within the stream while fair round-robin scheduling across
// concurrent streams on the same TCP/mTLS connection prevents head-of-line starvation.
class MuxStreamHandle {
public:
	using message_cb_t = std::function<void(MessageType type, AllocatedData payload)>;
	using close_cb_t = std::function<void(const MuxStreamCloseInfo &info)>;

	MuxStreamHandle(shared_ptr<MuxConnection> connection, uint64_t stream_id, Allocator &allocator, uint32_t timeout_ms,
	                message_cb_t on_message, close_cb_t on_closed, bool reused_connection,
	                uint32_t peer_end_grace_ms = 0, bool initially_connected = false);
	~MuxStreamHandle();

	MuxStreamHandle(const MuxStreamHandle &) = delete;
	MuxStreamHandle &operator=(const MuxStreamHandle &) = delete;

	uint64_t StreamId() const {
		return stream_id;
	}
	const shared_ptr<MuxConnection> &Connection() const {
		return connection;
	}
	bool WasConnectionReused() const {
		return reused_connection;
	}
	// True if the underlying TCP/mTLS connection completed connect + handshake before this stream closed.
	bool ConnectedBeforeClose() const {
		return connected_before_close.load(std::memory_order_acquire);
	}

	uint64_t Send(MessageType type, shared_ptr<const MemoryStream> payload = nullptr);
	uint64_t SendAndEndSession(MessageType type, shared_ptr<const MemoryStream> payload = nullptr);
	void EndSession();
	void Flush();
	void Close(bool clean = false);
	void CloseAndWait();
	bool HasWritten(uint64_t seq) const;
	bool IsWriting() const;
	bool IsClosed() const;
	bool HasPending(MessageType type) const;

	// Waits until this logical stream closes (via mutual SESSION_END, local Close(), or peer error).
	// Returns empty ErrorData on clean completion, or the transport/protocol error otherwise.
	ErrorData WaitClosed();

	// Allows attaching/updating callbacks immediately after server-side creation on the reactor thread.
	void SetCallbacks(message_cb_t on_message, close_cb_t on_closed);

private:
	friend class MuxConnection;

	struct OutgoingMessage {
		MessageType type = MessageType::HEARTBEAT;
		shared_ptr<const MemoryStream> payload;
		uint64_t seq = 0;
	};

	void DeliverMessage(MessageType type, AllocatedData payload);
	void DeliverClosed(const ErrorData &error) noexcept;
	bool PopNextOutgoing(OutgoingMessage &out);
	void MarkWritten(uint64_t seq, bool is_session_end);
	void AbortInFlightWrite();

	const shared_ptr<MuxConnection> connection;
	const uint64_t stream_id;
	Allocator &allocator;
	const uint32_t timeout_ms;
	const uint32_t peer_end_grace_ms;
	const bool reused_connection;
	const std::chrono::steady_clock::time_point opened_at;
	std::atomic<bool> connected_before_close {false};

	mutable std::mutex lock;
	std::condition_variable changed;
	deque<OutgoingMessage> outbox;
	uint64_t next_seq = 0;
	uint64_t written_seq = 0;
	bool writing = false;
	bool closed = false;
	bool session_ending = false;
	bool session_end_written = false;
	bool peer_session_ended = false;
	std::chrono::steady_clock::time_point peer_session_end_at {};
	bool close_delivered = false;
	ErrorData close_error;
	message_cb_t on_message;
	close_cb_t on_closed;
};

// A single persistent TCP/mTLS connection registered on IoReactor that multiplexes arbitrary concurrent
// MuxStreamHandles (identified by uint64_t stream_id in the v5 frame header).
class MuxConnection : public ReactorHandler, public enable_shared_from_this<MuxConnection> {
public:
	static constexpr idx_t MAX_HELLO_PAYLOAD_BYTES = 64ULL * 1024ULL;
	static constexpr uint32_t DEFAULT_ACTIVE_TIMEOUT_MS = Link::DEFAULT_TIMEOUT_MS;

	// Callback invoked on the reactor thread when a server-side MuxConnection receives a frame for a new stream_id.
	// Returning a non-null MuxStreamHandle attaches that stream to the connection; returning nullptr closes only that
	// logical stream (or the connection if `stream_id == 0`).
	using new_stream_cb_t = std::function<shared_ptr<MuxStreamHandle>(
	    const shared_ptr<MuxConnection> &conn, uint64_t stream_id, MessageType type, AllocatedData payload)>;
	using conn_closed_cb_t = std::function<void(const MuxConnection &conn)>;
	using unmatched_oom_cb_t = std::function<void(const shared_ptr<MuxConnection> &conn, uint64_t stream_id,
	                                              MessageType type, const ErrorData &error)>;

	MuxConnection(weak_ptr<IoReactor> reactor, unique_ptr<TcpStream> tcp, bool is_server,
	              std::chrono::milliseconds idle_ttl, uint32_t handshake_timeout_ms,
	              Allocator *server_allocator = nullptr, new_stream_cb_t on_new_stream = nullptr,
	              conn_closed_cb_t on_conn_closed = nullptr, idx_t max_streams = 4096,
	              unmatched_oom_cb_t on_unmatched_oom = nullptr, string peer_name_override = string());
	~MuxConnection() override;

	MuxConnection(const MuxConnection &) = delete;
	MuxConnection &operator=(const MuxConnection &) = delete;

	// Registers this connection on its IoReactor. Must be called once after construction via shared_ptr.
	bool Start();
	// Delivers the result of an off-reactor asynchronous DNS+connect dial to this pending client connection.
	void CompleteAsyncDial(unique_ptr<TcpStream> connected_tcp, ErrorData error) noexcept;
	// Requests asynchronous closure on the owning reactor shard thread.
	void RequestClose() noexcept;
	// Prevents new streams from using this connection (after removal from PeerMultiplexer) and closes it immediately
	// once all active streams and one-shot replies finish.
	void Retire() noexcept;

	// Client-side: opens a new logical stream on this connection and optionally enqueues an initial frame
	// (e.g., START_QUERY, JOIN_QUERY, or HELLO) atomically. Returns nullptr if the connection is closed/unhealthy.
	shared_ptr<MuxStreamHandle> OpenStream(Allocator &allocator, uint32_t timeout_ms,
	                                       MuxStreamHandle::message_cb_t on_message,
	                                       MuxStreamHandle::close_cb_t on_closed, bool reused_flag,
	                                       MessageType initial_type = MessageType::HEARTBEAT,
	                                       shared_ptr<const MemoryStream> initial_payload = nullptr,
	                                       bool send_initial = false, uint32_t peer_end_grace_ms = 0);

	// Server-side: enqueues a standalone one-shot reply frame (e.g., HELLO_REPLY or rejected QUERY_FAILED) for a
	// stream_id without registering a long-lived MuxStreamHandle. If `close_after_write` is true, closes the
	// connection cleanly once this frame is flushed (used for legacy stream_id == 0 clients expecting EOF).
	void SendOneShotReply(uint64_t stream_id, MessageType type, shared_ptr<const MemoryStream> payload = nullptr,
	                      bool close_after_write = false);

	bool IsUsable() const;
	bool IsIdle() const;
	bool IsClosing() const;
	bool HasReceivedFirstFrame() const;
	std::chrono::steady_clock::time_point IdleSince() const;
	idx_t ActiveStreamCount() const;
	const string &PeerName() const {
		return peer_name;
	}

	// ReactorHandler implementation (runs strictly on the owning IoReactor shard thread):
	int Fd() const override;
	uint32_t DesiredEvents() const override;
	bool HasPendingRead() const override;
	std::chrono::steady_clock::time_point NextDeadline() const override;
	bool OnReadable() override;
	bool OnWritable() override;
	bool OnTimer(std::chrono::steady_clock::time_point now) override;
	bool OnWakeup() override;
	void OnFdSwapped() override;
	void OnClosed(const ErrorData &error) override;

private:
	friend class MuxStreamHandle;

	struct OneShotFrame {
		uint64_t stream_id = 0;
		MessageType type = MessageType::HEARTBEAT;
		shared_ptr<const MemoryStream> payload;
		bool close_after_write = false;
		std::chrono::steady_clock::time_point enqueued_at {};
	};

	void EnqueueReadyLocked(uint64_t stream_id);
	void NotifyReactorNoThrow(uint64_t handle) noexcept;
	void RemoveReactorNoThrow(uint64_t handle) noexcept;
	void NotifyWritable(uint64_t stream_id) noexcept;
	void DetachStream(uint64_t stream_id, bool unclean, const ErrorData &error, bool ever_sent = true) noexcept;
	bool AdvanceConnectAndHandshake();
	bool PumpWrites();
	bool PumpReads();
	bool BeginNextWrite();
	bool DispatchFrame(const FrameHeader &header, AllocatedData payload);
	bool DeliverStreamError(uint64_t stream_id, const ErrorData &error);

	// Weak reference breaks the IoReactor -> Shard::entries -> MuxConnection -> IoReactor ownership cycle so
	// ~IoReactor() always runs on a teardown thread rather than on a shard thread detaching a MuxConnection.
	const weak_ptr<IoReactor> weak_reactor;
	unique_ptr<TcpStream> tcp;
	const string peer_name;
	const bool is_server;
	const std::chrono::milliseconds idle_ttl;
	const uint32_t handshake_timeout_ms;
	Allocator *const server_allocator;
	const new_stream_cb_t on_new_stream;
	const conn_closed_cb_t on_conn_closed;
	const unmatched_oom_cb_t on_unmatched_oom;
	const idx_t max_streams;

	std::atomic<uint64_t> reactor_handle {0};
	std::atomic<bool> closed {false};
	std::atomic<bool> close_requested {false};
	std::atomic<bool> retire_when_idle {false};
	std::atomic<bool> active_write {false};
	std::atomic<uint64_t> next_stream_id {1};

	mutable std::mutex lock;
	unordered_map<uint64_t, shared_ptr<MuxStreamHandle>> streams;
	// Fair round-robin queue of stream_ids with pending outgoing messages.
	deque<uint64_t> ready_streams;
	unordered_set<uint64_t> in_ready_queue;
	deque<OneShotFrame> one_shot_outbox;
	std::chrono::steady_clock::time_point created_at;
	std::chrono::steady_clock::time_point idle_since;
	bool has_received_first_frame = false;
	bool dial_completed = false;
	unique_ptr<TcpStream> dial_tcp;
	ErrorData dial_error;

	// Reactor-thread-only I/O state (no lock required on shard thread):
	std::chrono::steady_clock::time_point last_recv_at;
	std::chrono::steady_clock::time_point last_write_at;
	bool handshake_want_read = false;
	bool handshake_want_write = false;
	bool read_want_write = false;
	bool read_needs_socket = false;
	bool write_want_read = false;
	std::atomic<bool> transport_ready {false};

	// Current incoming frame assembly state:
	data_t read_header_buf[TcpStream::FRAME_HEADER_BYTES];
	idx_t read_header_pos = 0;
	bool have_header = false;
	FrameHeader current_header {};
	AllocatedData read_payload_buf;
	idx_t read_payload_cap = 0;
	idx_t read_payload_pos = 0;
	bool draining_oom = false;
	bool draining_unknown = false;
	ErrorData oom_drain_error;

	// Current outgoing frame assembly state:
	bool has_active_write = false;
	shared_ptr<MuxStreamHandle> write_stream;
	data_t write_header_buf[TcpStream::FRAME_HEADER_BYTES];
	idx_t write_header_pos = 0;
	shared_ptr<const MemoryStream> write_payload;
	idx_t write_payload_pos = 0;
	uint64_t write_stream_id = 0;
	uint64_t write_seq = 0;
	bool write_is_session_end = false;
	bool write_is_one_shot = false;
	bool write_close_after = false;
};

// Per-DatabaseInstance persistent multiplexed peer transport manager. Maintains one shared MuxConnection per
// (endpoint, TransportSettings) on IoReactor so concurrent queries and HELLO probes share persistent TCP/mTLS sockets
// with O(1) I/O threads and O(W) file descriptors.
class PeerMultiplexer : public ObjectCacheEntry {
public:
	static constexpr std::chrono::seconds DEFAULT_IDLE_TTL {20};
	static constexpr idx_t MAX_ACTIVE_CHANNELS = 256;

	PeerMultiplexer(DatabaseInstance &db, shared_ptr<IoReactor> reactor,
	                std::chrono::milliseconds idle_ttl = DEFAULT_IDLE_TTL);
	~PeerMultiplexer() override;

	PeerMultiplexer(const PeerMultiplexer &) = delete;
	PeerMultiplexer &operator=(const PeerMultiplexer &) = delete;

	static shared_ptr<PeerMultiplexer> Get(DatabaseInstance &db);

	// Opens a new multiplexed stream to `endpoint` (reusing an existing persistent MuxConnection when `allow_reuse` is
	// true and one is healthy, or dialing asynchronously via IoReactor). Optionally sends
	// `initial_type`+`initial_payload` as the first frame of the stream.
	shared_ptr<MuxStreamHandle>
	OpenStream(const string &endpoint, const TransportSettings &settings, Allocator &allocator, uint32_t timeout_ms,
	           MuxStreamHandle::message_cb_t on_message, MuxStreamHandle::close_cb_t on_closed, bool allow_reuse = true,
	           MessageType initial_type = MessageType::HEARTBEAT,
	           shared_ptr<const MemoryStream> initial_payload = nullptr, bool send_initial = false,
	           optional_ptr<MetricsRegistry> metrics = nullptr, uint32_t peer_end_grace_ms = 0);

	// Sends a HELLO probe over a multiplexed channel (reusing the persistent connection to `endpoint` when healthy)
	// and waits for HELLO_REPLY within `timeout_ms` or until `cancel` is set. Uses `BufferAllocator::Get(db)` and
	// caps reply payload at MAX_HELLO_PAYLOAD_BYTES (64 KiB).
	AllocatedData SendHello(const string &endpoint, const TransportSettings &settings, uint32_t timeout_ms,
	                        const std::atomic<bool> *cancel = nullptr, optional_ptr<MetricsRegistry> metrics = nullptr);

	// Closes and removes all persistent multiplexed connections targeting `endpoint`.
	void Invalidate(const string &endpoint);
	// Detaches all cached channels (closing idle ones immediately while letting active streams finish) without
	// permanently closing the multiplexer; used when global TLS settings change.
	void InvalidateIdleChannels();
	// Closes all persistent multiplexed connections and prevents retaining new ones.
	void CloseAll();

	idx_t ChannelCount() const;

	static string ObjectType() {
		return "duckskein_peer_multiplexer";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// never evicted
		return optional_idx();
	}

private:
	struct ChannelKey {
		string endpoint;
		string tls_cert_path;
		string tls_key_path;
		string tls_ca_path;
		bool insecure_plaintext = false;

		bool operator==(const ChannelKey &other) const {
			return endpoint == other.endpoint && tls_cert_path == other.tls_cert_path &&
			       tls_key_path == other.tls_key_path && tls_ca_path == other.tls_ca_path &&
			       insecure_plaintext == other.insecure_plaintext;
		}
	};

	struct ChannelKeyHash {
		size_t operator()(const ChannelKey &key) const noexcept;
	};

	struct ChannelState {
		mutable std::mutex lock;
		bool closed = false;
		unordered_map<ChannelKey, shared_ptr<MuxConnection>, ChannelKeyHash> channels;
	};

	struct AsyncDnsPool;

	static ChannelKey MakeKey(const string &endpoint, const TransportSettings &settings);

	Allocator &allocator;
	const shared_ptr<IoReactor> reactor;
	const std::chrono::milliseconds idle_ttl;
	shared_ptr<ChannelState> state;
	unique_ptr<AsyncDnsPool> dns_pool;
};

} // namespace duckskein
} // namespace duckdb
