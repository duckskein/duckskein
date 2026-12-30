#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/endpoint.hpp"

namespace duckdb {
namespace duckskein {

// Whether connections to `endpoint` use mutual TLS. Fails if they would have to use TLS, but it is not configured.
bool UsesTls(const Endpoint &endpoint, const TransportSettings &settings);

// One message on the wire: a header of TcpStream::FRAME_HEADER_BYTES, then the payload.
struct Frame {
	uint16_t type = 0;
	AllocatedData payload;
};

// A TCP connection, with mutual TLS if the settings ask for it. One thread may read while another one writes. A timeout
// is the longest time without any progress. Failures of the connection are exceptions of the type CONNECTION.
class TcpStream {
public:
	struct Impl;

	static constexpr idx_t FRAME_HEADER_BYTES = 20;
	static constexpr idx_t MAX_FRAME_PAYLOAD_BYTES = 1ULL << 30;
	static constexpr uint32_t CONNECT_TIMEOUT_MS = 5000;

	static unique_ptr<TcpStream> Connect(const Endpoint &endpoint, const TransportSettings &settings,
	                                     uint32_t timeout_ms = CONNECT_TIMEOUT_MS);

	explicit TcpStream(unique_ptr<Impl> impl);
	~TcpStream();

	TcpStream(const TcpStream &) = delete;
	TcpStream &operator=(const TcpStream &) = delete;

	// The server side of the TLS handshake, which must come before everything else on an accepted connection.
	void AcceptTls(uint32_t timeout_ms = CONNECT_TIMEOUT_MS);

	void WriteFrame(uint16_t type, const_data_ptr_t payload, idx_t payload_bytes, uint32_t timeout_ms);
	// Reads the next frame into memory of `allocator`. Returns false if either side has closed the connection.
	bool ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms);

	// Any thread may close the connection. Threads that read or write return at once.
	void Close();

	// Non-blocking liveness check for an idle pooled stream: true only if neither closed nor errored and no unexpected
	// bytes are pending on the socket or TLS buffer.
	bool IsIdleHealthy() const;

	// Blocks until bytes/EOF/error arrive on the socket (or buffered TLS data is pending), Close() is called, or
	// `timeout_ms` elapses. Returns true when the stream is ready to read, false on timeout or local close.
	bool WaitReadable(uint32_t timeout_ms) const;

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
