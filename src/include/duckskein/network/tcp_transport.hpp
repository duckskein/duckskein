#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/endpoint.hpp"

#include <chrono>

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
// is the longest time without any progress. Failures of the connection are exceptions of the type NETWORK.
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
	void AcceptTls(std::chrono::steady_clock::time_point deadline);

	void WriteFrame(uint16_t type, const_data_ptr_t payload, idx_t payload_bytes, uint32_t timeout_ms);
	// Reads the next frame into memory of `allocator`. Returns false if either side has closed the connection.
	bool ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms);
	bool ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms,
	               std::chrono::steady_clock::time_point deadline);

	// Any thread may close the connection. Threads that read or write return at once.
	void Close();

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

private:
	const unique_ptr<Impl> impl;
};

} // namespace duckskein
} // namespace duckdb
