#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/config.hpp"

#include <atomic>
#include <mutex>

namespace duckdb {
namespace duckskein {

// Fixed 16-byte RPC frame envelope magic ("DSKR") and version.
static constexpr uint32_t RPC_FRAME_MAGIC = 0x44534B52U;
static constexpr uint16_t RPC_FRAME_VERSION = 1U;
static constexpr idx_t RPC_FRAME_HEADER_BYTES = 16;
static constexpr uint64_t DEFAULT_MAX_RPC_PAYLOAD_BYTES = 64ULL * 1024ULL * 1024ULL;

// Decoded wire RPC frame carrying a message type, flags, and CRC32-verified payload bytes.
struct RpcFrame {
	uint16_t msg_type = 0;
	uint16_t flags = 0;
	vector<data_t> payload;
};

// Move-only POSIX TCP stream optionally wrapped with OpenSSL mutual TLS (mTLS).
class TcpStream {
public:
	struct Impl;

	explicit TcpStream(unique_ptr<Impl> impl_p);
	~TcpStream();

	TcpStream(TcpStream &&other) noexcept;
	TcpStream &operator=(TcpStream &&other) noexcept;
	TcpStream(const TcpStream &) = delete;
	TcpStream &operator=(const TcpStream &) = delete;

	void ReadExact(void *buf, idx_t len, uint32_t timeout_ms = 30000);
	void WriteExact(const void *buf, idx_t len, uint32_t timeout_ms = 30000);

	// Writes a 16-byte CRC32-protected RPC frame header followed by `payload`.
	void SendRpcFrame(uint16_t msg_type, uint16_t flags, const vector<data_t> &payload, uint32_t timeout_ms = 30000);

	// Reads and verifies the next RPC frame. Returns false on clean EOF before header; throws on corruption/timeout.
	bool RecvRpcFrame(RpcFrame &out_frame, uint64_t max_payload_bytes = DEFAULT_MAX_RPC_PAYLOAD_BYTES,
	                  uint32_t timeout_ms = 30000);

	void Close();

	bool IsOpen() const;
	// Non-blocking liveness probe detecting locally closed or peer-closed (EOF/HUP/ERR) sockets before pool reuse.
	bool IsPeerAlive() const;
	bool IsTls() const;
	string PeerEndpoint() const;

private:
	unique_ptr<Impl> impl;
};

// Listening TCP (and optional OpenSSL mTLS) server socket with lock-free self-pipe Stop() wakeup.
class TcpListener {
public:
	struct Impl;

	explicit TcpListener(unique_ptr<Impl> impl_p);
	~TcpListener();

	TcpListener(const TcpListener &) = delete;
	TcpListener &operator=(const TcpListener &) = delete;

	// Binds and listens on `endpoint` (supporting port 0 for OS-assigned ephemeral ports) enforcing
	// ValidateTransportSecurity(..., /*is_listener=*/true).
	static unique_ptr<TcpListener> Bind(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                    TlsMode &out_tls_mode);

	// Blocks until a client connects or Stop() is invoked. Returns nullptr on clean Stop(); throws on handshake error
	// only inside per-connection handling (bad TLS client handshakes are rejected cleanly without killing the
	// listener).
	unique_ptr<TcpStream> Accept();

	// Idempotently wakes any blocked Accept() call via the internal wakeup pipe and closes the listening socket.
	void Stop();

	const NormalizedEndpoint &BoundEndpoint() const;
	TlsMode ActiveTlsMode() const;
	bool IsStopped() const;

private:
	unique_ptr<Impl> impl;
};

// Outbound TCP / OpenSSL mTLS client connector.
class TcpClient {
public:
	// Validates outbound transport security and connects to `endpoint` with bounded connect timeout.
	static unique_ptr<TcpStream> Connect(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
	                                     uint32_t connect_timeout_ms = 5000, TlsMode *out_tls_mode = nullptr);

	// Returns true when this build was compiled with OpenSSL mTLS support.
	static bool HasOpenSslSupport();
};

} // namespace duckskein
} // namespace duckdb
