#pragma once

#include "duckdb/common/deque.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <condition_variable>
#include <exception>
#include <functional>
#include <mutex>
#include <thread>

namespace duckdb {
namespace duckskein {

class MuxStreamHandle;

enum class MessageType : uint16_t {
	// Sent by a link that has nothing else to send.
	HEARTBEAT = 0,

	// A Coordinator asks a Worker for its state.
	HELLO = 1,
	HELLO_REPLY = 2,

	// Between the Coordinator of a query and a Worker, in the order in which they are sent.
	START_QUERY = 10,
	QUERY_READY = 11,
	RUN_QUERY = 12,
	RUNTIME_FILTER = 13,
	STAGE_FINISHED = 14,
	QUERY_FAILED = 15,
	STOP_QUERY = 16,
	QUERY_STOPPED = 17,
	FILE_CREATED = 18,

	// The first message of a link between two Workers.
	JOIN_QUERY = 20,

	// From a producer of an exchange to a consumer, and back.
	EXCHANGE_ROWS = 30,
	EXCHANGE_END = 31,
	EXCHANGE_CREDIT = 32,
	EXCHANGE_CLOSE = 33,

	// Range partitioning coordination (Worker <-> Coordinator).
	RANGE_SAMPLE = 34,
	RANGE_SPLITTERS = 35,

	// Unpartitioned window prefix patch and boundary halo coordination (Worker <-> Coordinator).
	WINDOW_SUMMARY = 36,
	WINDOW_PATCH = 37,
	WINDOW_HALO_INFO = 38,
	WINDOW_HALO_REQUEST = 39,
	WINDOW_HALO_SLICE = 40,
	WINDOW_HALO_DATA = 41,

	// Stage-boundary adaptive query execution (Coordinator <-> Worker).
	CANCEL_STAGE = 42,
	ADAPTIVE_BUILD_STATS = 43,
	ADAPTIVE_PROBE_STATS = 44,
	ADAPTIVE_ROUTE = 45,

	// Clean end-of-session sentinel allowing both sides to detach a logical stream cleanly while keeping the
	// underlying persistent TCP/mTLS connection alive.
	SESSION_END = 46
};

// A connection between two participants of a query. Supports two modes:
// 1. Reactor-multiplexed mode (`AttachMux`): zero dedicated threads; all I/O flows over a shared persistent
//    MuxConnection on IoReactor. Messages enqueued via Send() before AttachMux() are transferred atomically in FIFO
//    order when the stream attaches.
// 2. Standalone stream mode (`Run`): owns a dedicated TcpStream (used by direct transport unit tests).
class Link {
public:
	using handler_t = std::function<void(MessageType type, AllocatedData payload)>;

	// A peer is lost if nothing has arrived from it for this long.
	static constexpr uint32_t DEFAULT_TIMEOUT_MS = 15000;

	// `allocator` provides the memory of received messages.
	explicit Link(Allocator &allocator, uint32_t timeout_ms = DEFAULT_TIMEOUT_MS);
	~Link();

	Link(const Link &) = delete;
	Link &operator=(const Link &) = delete;

	// Enqueues a message for delivery. Returns a monotonic sequence number (> 0), or 0 if the link is already closed.
	uint64_t Send(MessageType type, shared_ptr<const MemoryStream> payload = nullptr);
	// Atomically enqueues a final message followed immediately by SESSION_END so no peer SESSION_END can race between
	// the two frames. Returns the sequence number of `type`, or 0 if already closed or ending.
	uint64_t SendAndEndSession(MessageType type, shared_ptr<const MemoryStream> payload = nullptr);

	// Attaches this Link to a reactor-backed multiplexed stream. Transfers any pre-queued outbox messages in FIFO
	// order. Returns false if the Link is already closed (in which case `mux_stream` is closed).
	bool AttachMux(shared_ptr<MuxStreamHandle> mux_stream);

	// Standalone stream mode: uses `connection` until one side closes or both exchange SESSION_END.
	void Run(unique_ptr<TcpStream> connection, const handler_t &handler, unique_ptr<TcpStream> *reusable_out = nullptr,
	         uint32_t peer_end_grace_ms = 0);

	// Enqueues SESSION_END once and rejects further Send() calls so the stream ends cleanly without closing the
	// underlying TCP/mTLS connection.
	void EndSession();
	// Resets a failed standalone Link for a single retry if and only if no application messages were ever enqueued
	// (next_seq == 0) and EndSession() was not called. Joins any writer thread and returns true on reset.
	bool ResetIfUnused();

	// Waits until all queued messages are written or the link is closed, and any in-flight write has finished.
	void Flush();
	// Drops the messages that are not written yet and closes the stream. Pass `clean = true` when the caller
	// intentionally detaches a multiplexed stream (e.g. before a one-shot QUERY_STOPPED reply) without signaling an
	// unclean stream abort.
	void Close(bool clean = false);
	// Closes the link and waits until any in-flight write finishes so HasWritten() reflects every completed write.
	void CloseAndWait();
	// True if message `seq` (returned by Send()) was written cleanly to the socket. Always false for seq == 0.
	bool HasWritten(uint64_t seq) const;
	// True while a write is currently in flight whose outcome is not yet reflected in HasWritten().
	bool IsWriting() const;
	// True if `outbox` currently contains a queued message of `type` that has not yet been popped for writing.
	bool HasPending(MessageType type) const;

private:
	struct OutgoingMessage {
		MessageType type;
		shared_ptr<const MemoryStream> payload;
		uint64_t seq = 0;
	};

	void Write();
	void CloseInternal();

	Allocator &allocator;
	const uint32_t timeout_ms;

	mutable std::mutex lock;
	std::condition_variable changed;
	deque<OutgoingMessage> outbox;
	uint64_t next_seq = 0;
	uint64_t written_seq = 0;
	bool writing = false;
	// Multiplexed mode handle (non-null once AttachMux succeeds).
	shared_ptr<MuxStreamHandle> mux;
	// Mapping for sequence numbers assigned by Send() before AttachMux() transferred pre-queued messages.
	uint64_t pre_mux_count = 0;
	uint64_t pre_mux_seq_shift = 0;
	bool pre_mux_dropped = false;
	bool sent_after_mux = false;
	// Standalone mode stream + writer thread.
	unique_ptr<TcpStream> stream;
	bool closed = false;
	bool externally_closed = false;
	bool stop_writer = false;
	bool dropped_send = false;
	bool session_ending = false;
	bool session_end_written = false;
	std::exception_ptr write_error;
	std::thread writer;
};

} // namespace duckskein
} // namespace duckdb
