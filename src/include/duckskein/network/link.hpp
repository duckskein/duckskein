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
	ADAPTIVE_ROUTE = 45
};

// A connection between two participants of a query. It carries everything that they tell each other, in both
// directions. Messages may be sent before the connection exists. Sending never blocks, so whoever sends rows has to
// limit how much is under way (see ExchangeOutput).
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

	// Uses the connection until one side closes the link, and passes every received message to `handler`. Throws if
	// the connection breaks, or what the handler throws. That does not close the link, so that the peer does not take
	// an error of this side for a lost connection before the error has been reported. Only a link without a thread that
	// writes is closed at once.
	void Run(unique_ptr<TcpStream> connection, const handler_t &handler);

	// Waits until all queued messages are written or the link is closed, and any in-flight write has finished.
	// Must not be called before Run().
	void Flush();
	// Drops the messages that are not written yet.
	void Close();
	// Closes the link and waits until any in-flight write finishes so HasWritten() reflects every completed write.
	void CloseAndWait();
	// True if message `seq` (returned by Send()) was written cleanly to the socket. Always false for seq == 0.
	bool HasWritten(uint64_t seq) const;
	// True while the writer thread has an in-flight WriteFrame() call whose outcome is not yet reflected in
	// HasWritten().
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

	Allocator &allocator;
	const uint32_t timeout_ms;

	mutable std::mutex lock;
	std::condition_variable changed;
	deque<OutgoingMessage> outbox;
	uint64_t next_seq = 0;
	uint64_t written_seq = 0;
	bool writing = false;
	unique_ptr<TcpStream> stream;
	bool closed = false;
	std::exception_ptr write_error;
	std::thread writer;
};

} // namespace duckskein
} // namespace duckdb
