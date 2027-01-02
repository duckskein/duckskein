#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/endpoint.hpp"

#include <atomic>
#include <chrono>

namespace duckdb {
namespace duckskein {

// Whether connections to `endpoint` use mutual TLS. Fails if they would have to use TLS, but it is not configured.
bool UsesTls(const Endpoint &endpoint, const TransportSettings &settings);

// One message on the wire: a header of TcpStream::FRAME_HEADER_BYTES, then the payload.
struct Frame {
	uint16_t type = 0;
	uint64_t stream_id = 0;
	AllocatedData payload;
};

// Parsed 28-byte v5 frame header.
struct FrameHeader {
	uint16_t type = 0;
	uint64_t stream_id = 0;
	idx_t payload_bytes = 0;
	uint64_t checksum = 0;
};

// Non-blocking step result for event-driven I/O reactor operations.
enum class IoStatus : uint8_t { OK, WANT_READ, WANT_WRITE, CLOSED };

// A TCP connection, with mutual TLS if the settings ask for it. Supports both synchronous framing (for standalone
// callers/tests) and non-blocking single-thread step operations (for IoReactor). Failures of the connection are
// exceptions of the type CONNECTION.
class TcpStream {
public:
	struct Impl;

	// Header v5: magic (4), version (2), type (2), payload_bytes (4), checksum (8), stream_id (8), little-endian.
	static constexpr uint32_t FRAME_MAGIC = 0x4B534B44U; // "DKSK"
	static constexpr uint16_t FRAME_VERSION = 5;
	static constexpr idx_t FRAME_HEADER_BYTES = 28;
	static constexpr idx_t MAX_FRAME_PAYLOAD_BYTES = 1ULL << 30;
	static constexpr idx_t MAX_CONTROL_PAYLOAD_BYTES = 4096;
	static constexpr idx_t INITIAL_READ_BUFFER_BYTES = 64ULL * 1024ULL;
	static constexpr uint32_t CONNECT_TIMEOUT_MS = 5000;

	static unique_ptr<TcpStream> Connect(const Endpoint &endpoint, const TransportSettings &settings,
	                                     uint32_t timeout_ms = CONNECT_TIMEOUT_MS,
	                                     const std::atomic<bool> *cancel = nullptr);

	// Validates endpoint and TLS configuration synchronously without performing DNS resolution or socket I/O.
	static void ValidateConnect(const Endpoint &endpoint, const TransportSettings &settings);

	// Initiates a non-blocking TCP connection (and prepares client SSL state if TLS is required) without waiting for
	// completion. Call TryStepConnect() and TryStepHandshake() on the owning IoReactor thread.
	static unique_ptr<TcpStream> ConnectAsync(const Endpoint &endpoint, const TransportSettings &settings);

	static void EncodeFrameHeader(uint16_t type, uint64_t stream_id, const_data_ptr_t payload, idx_t payload_bytes,
	                              data_ptr_t out_header);
	static bool DecodeFrameHeader(const_data_ptr_t header, idx_t max_payload_bytes, FrameHeader &out);

	explicit TcpStream(unique_ptr<Impl> impl);
	~TcpStream();

	TcpStream(const TcpStream &) = delete;
	TcpStream &operator=(const TcpStream &) = delete;

	// The server side of the TLS handshake, which must come before everything else on an accepted connection.
	void AcceptTls(uint32_t timeout_ms = CONNECT_TIMEOUT_MS);

	void WriteFrame(uint16_t type, const_data_ptr_t payload, idx_t payload_bytes, uint32_t timeout_ms,
	                uint64_t stream_id = 0);
	// Reads the next frame into memory of `allocator` (growing incrementally as bytes arrive). Returns false if either
	// side has closed the connection cleanly before the header begins.
	bool ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms,
	               idx_t max_payload_bytes = MAX_FRAME_PAYLOAD_BYTES, bool total_deadline = false);

	// Any thread may close the connection. Threads that read or write return at once.
	void Close();

	// Non-blocking liveness check for an idle pooled stream: true only if neither closed nor errored and no unexpected
	// bytes are pending on the socket or TLS buffer.
	bool IsIdleHealthy() const;

	// Blocks until bytes/EOF/error arrive on the socket (or buffered TLS data is pending), Close() is called, or
	// `timeout_ms` elapses. Returns true when the stream is ready to read, false on timeout or local close.
	bool WaitReadable(uint32_t timeout_ms) const;

	//===--------------------------------------------------------------------===//
	// Non-blocking reactor primitives (must be called only on the owning reactor thread)
	//===--------------------------------------------------------------------===//
	int NativeFd() const;
	const string &PeerName() const;
	bool IsTls() const;
	bool IsConnectPending() const;
	bool NeedsHandshake() const;
	bool HasPendingTlsRead() const;
	// Completes a pending non-blocking connect() (advancing through resolved DNS candidates if needed).
	// Throws ConnectionException on failure.
	IoStatus TryStepConnect();
	// Closes any previous socket descriptor retired when TryStepConnect() switched to a fallback candidate.
	void CloseRetiredFd();
	// Advances a client or server TLS handshake. Throws ConnectionException on failure.
	IoStatus TryStepHandshake();
	// Attempts one non-blocking read into `dst`. Sets `out_read` when returning IoStatus::OK.
	IoStatus TryReadBytes(data_ptr_t dst, idx_t bytes, idx_t &out_read);
	// Attempts one non-blocking write from `src`. Sets `out_written` when returning IoStatus::OK.
	IoStatus TryWriteBytes(const_data_ptr_t src, idx_t bytes, idx_t &out_written);

private:
	const unique_ptr<Impl> impl;
};

// Accepts TCP connections.
class TcpListener {
public:
	struct Impl;

	TcpListener(const Endpoint &endpoint, const TransportSettings &settings);
	~TcpListener();

	TcpListener(const TcpListener &) = delete;
	TcpListener &operator=(const TcpListener &) = delete;

	// With the port that the system has chosen
	const Endpoint &BoundEndpoint() const;

	// Waits for a connection. Returns nullptr after Stop().
	unique_ptr<TcpStream> Accept();
	// May be called by another thread.
	void Stop();
	// Closes the listening socket. Must only be called after Accept() has returned.
	void Close();

private:
	const unique_ptr<Impl> impl;
};

} // namespace duckskein
} // namespace duckdb
