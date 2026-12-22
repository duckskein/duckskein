#include "duckskein/network/tcp_transport.hpp"

#include "duckdb/common/helper.hpp"
#include "duckskein/error.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#ifdef DUCKSKEIN_HAS_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>
#endif

namespace duckdb {
namespace duckskein {

namespace {

#ifdef MSG_NOSIGNAL
constexpr int SOCKET_SEND_FLAGS = MSG_NOSIGNAL;
#else
constexpr int SOCKET_SEND_FLAGS = 0;
#endif

void IgnoreSigPipeOnce() {
#if !defined(SO_NOSIGPIPE) && defined(SIGPIPE)
	static std::once_flag flag;
	std::call_once(flag, []() { std::signal(SIGPIPE, SIG_IGN); });
#endif
}

struct ScopedFd {
	int fd = -1;

	explicit ScopedFd(int fd_p = -1) : fd(fd_p) {
	}

	~ScopedFd() {
		Reset();
	}

	ScopedFd(const ScopedFd &) = delete;
	ScopedFd &operator=(const ScopedFd &) = delete;

	void Reset(int new_fd = -1) {
		if (fd >= 0) {
			::close(fd);
		}
		fd = new_fd;
	}

	int Release() {
		const int out = fd;
		fd = -1;
		return out;
	}
};

void SetNonBlockingAndCloExec(int fd) {
	const int flags = ::fcntl(fd, F_GETFL, 0);
	if (flags >= 0) {
		::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
	}
	::fcntl(fd, F_SETFD, FD_CLOEXEC);
}

void ConfigureStreamSocket(int fd) {
	IgnoreSigPipeOnce();
	const int one = 1;
	::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
#ifdef SO_NOSIGPIPE
	::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
	SetNonBlockingAndCloExec(fd);
}

void CreateWakeupPipe(int fds[2], DuckSkeinErrorClass err_class) {
	if (::pipe(fds) != 0) {
		ThrowDuckSkeinError(err_class, "PIPE_CREATE_FAILED",
		                    string("Failed to create wakeup pipe: ") + std::strerror(errno));
	}
	SetNonBlockingAndCloExec(fds[0]);
	SetNonBlockingAndCloExec(fds[1]);
}

void BuildSockAddr(const NormalizedEndpoint &endpoint, sockaddr_storage &addr, socklen_t &addr_len) {
	std::memset(&addr, 0, sizeof(addr));
	if (endpoint.is_ipv6) {
		auto &sin6 = *reinterpret_cast<sockaddr_in6 *>(&addr);
		sin6.sin6_family = AF_INET6;
		sin6.sin6_port = htons(endpoint.port);
		if (::inet_pton(AF_INET6, endpoint.host.c_str(), &sin6.sin6_addr) != 1) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
			                    "Invalid IPv6 literal address '" + endpoint.host + "'");
		}
		addr_len = sizeof(sockaddr_in6);
		return;
	}
	auto &sin = *reinterpret_cast<sockaddr_in *>(&addr);
	sin.sin_family = AF_INET;
	sin.sin_port = htons(endpoint.port);
	if (::inet_pton(AF_INET, endpoint.host.c_str(), &sin.sin_addr) != 1) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "Invalid IPv4 literal address '" + endpoint.host + "'");
	}
	addr_len = sizeof(sockaddr_in);
}

string FormatSockAddr(const sockaddr_storage &addr) {
	char buf[INET6_ADDRSTRLEN] = {};
	if (addr.ss_family == AF_INET6) {
		const auto &sin6 = *reinterpret_cast<const sockaddr_in6 *>(&addr);
		if (::inet_ntop(AF_INET6, &sin6.sin6_addr, buf, sizeof(buf)) != nullptr) {
			return "[" + string(buf) + "]:" + std::to_string(ntohs(sin6.sin6_port));
		}
		return "";
	}
	const auto &sin = *reinterpret_cast<const sockaddr_in *>(&addr);
	if (::inet_ntop(AF_INET, &sin.sin_addr, buf, sizeof(buf)) != nullptr) {
		return string(buf) + ":" + std::to_string(ntohs(sin.sin_port));
	}
	return "";
}

uint16_t ExtractSockAddrPort(const sockaddr_storage &addr) {
	if (addr.ss_family == AF_INET6) {
		return ntohs(reinterpret_cast<const sockaddr_in6 *>(&addr)->sin6_port);
	}
	return ntohs(reinterpret_cast<const sockaddr_in *>(&addr)->sin_port);
}

void WriteLeU16(data_t *dst, uint16_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
}

void WriteLeU32(data_t *dst, uint32_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
	dst[2] = static_cast<data_t>((val >> 16U) & 0xFFU);
	dst[3] = static_cast<data_t>((val >> 24U) & 0xFFU);
}

uint16_t ReadLeU16(const data_t *src) {
	return static_cast<uint16_t>(static_cast<uint16_t>(src[0]) | (static_cast<uint16_t>(src[1]) << 8U));
}

uint32_t ReadLeU32(const data_t *src) {
	return static_cast<uint32_t>(src[0]) | (static_cast<uint32_t>(src[1]) << 8U) |
	       (static_cast<uint32_t>(src[2]) << 16U) | (static_cast<uint32_t>(src[3]) << 24U);
}

enum class PollStatus : uint8_t { READY = 0, WAKEUP = 1, TIMEOUT = 2, POLL_ERROR = 3 };

PollStatus PollFdWithWakeup(int fd, short events, int wakeup_read_fd, std::chrono::steady_clock::time_point deadline) {
	for (;;) {
		const auto now = std::chrono::steady_clock::now();
		if (now >= deadline) {
			return PollStatus::TIMEOUT;
		}
		const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
		const int wait_ms =
		    remaining <= 0 ? 1 : static_cast<int>(std::min<int64_t>(remaining, std::numeric_limits<int>::max()));

		struct pollfd pfds[2];
		pfds[0] = {fd, events, 0};
		nfds_t nfds = 1;
		if (wakeup_read_fd >= 0) {
			pfds[1] = {wakeup_read_fd, POLLIN, 0};
			nfds = 2;
		}

		const int rc = ::poll(pfds, nfds, wait_ms);
		if (rc < 0) {
			if (errno == EINTR) {
				continue;
			}
			return PollStatus::POLL_ERROR;
		}
		if (rc == 0) {
			return PollStatus::TIMEOUT;
		}
		if (nfds == 2 && (pfds[1].revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
			return PollStatus::WAKEUP;
		}
		return PollStatus::READY;
	}
}

#ifdef DUCKSKEIN_HAS_OPENSSL

constexpr uint32_t DEFAULT_ACCEPT_TLS_TIMEOUT_MS = DEFAULT_CONNECT_TIMEOUT_MS;

struct SslCtxDeleter {
	void operator()(SSL_CTX *ctx) const noexcept {
		SSL_CTX_free(ctx);
	}
};

struct SslDeleter {
	void operator()(SSL *ssl) const noexcept {
		SSL_free(ssl);
	}
};

struct X509Deleter {
	void operator()(X509 *cert) const noexcept {
		X509_free(cert);
	}
};

using SslCtxPtr = std::unique_ptr<SSL_CTX, SslCtxDeleter>;
using SslPtr = std::unique_ptr<SSL, SslDeleter>;
using X509Ptr = std::unique_ptr<X509, X509Deleter>;

string GetOpenSslErrorString() {
	string result;
	unsigned long err = 0;
	while ((err = ERR_get_error()) != 0) {
		char buf[256] = {};
		ERR_error_string_n(err, buf, sizeof(buf));
		if (!result.empty()) {
			result += "; ";
		}
		result += buf;
	}
	if (result.empty()) {
		return "unknown OpenSSL error";
	}
	return result;
}

SslCtxPtr CreateConfiguredSslCtx(const GlobalWorkerSettings &settings, bool is_server, DuckSkeinErrorClass err_class,
                                 const char *sub_code) {
	EnsureOpenSslInitialized();
	ERR_clear_error();
	SslCtxPtr ctx(SSL_CTX_new(is_server ? TLS_server_method() : TLS_client_method()));
	if (!ctx) {
		ThrowDuckSkeinError(err_class, sub_code, "SSL_CTX_new failed: " + GetOpenSslErrorString());
	}
	SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION);
	SSL_CTX_set_mode(ctx.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);

	if (SSL_CTX_use_certificate_chain_file(ctx.get(), settings.tls_cert_path.c_str()) != 1) {
		ThrowDuckSkeinError(err_class, sub_code,
		                    "Failed to load TLS certificate '" + settings.tls_cert_path +
		                        "': " + GetOpenSslErrorString());
	}
	if (SSL_CTX_use_PrivateKey_file(ctx.get(), settings.tls_key_path.c_str(), SSL_FILETYPE_PEM) != 1) {
		ThrowDuckSkeinError(err_class, sub_code,
		                    "Failed to load TLS private key '" + settings.tls_key_path +
		                        "': " + GetOpenSslErrorString());
	}
	if (SSL_CTX_check_private_key(ctx.get()) != 1) {
		ThrowDuckSkeinError(err_class, sub_code, "TLS certificate and private key do not match");
	}
	if (SSL_CTX_load_verify_locations(ctx.get(), settings.tls_ca_path.c_str(), nullptr) != 1) {
		ThrowDuckSkeinError(err_class, sub_code,
		                    "Failed to load TLS CA bundle '" + settings.tls_ca_path + "': " + GetOpenSslErrorString());
	}

	const int verify_mode = is_server ? (SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT) : SSL_VERIFY_PEER;
	SSL_CTX_set_verify(ctx.get(), verify_mode, nullptr);
	return ctx;
}

bool RunSslHandshake(SSL *ssl, int fd, int wakeup_read_fd, const std::atomic<bool> &stopping, bool is_server,
                     std::chrono::steady_clock::time_point deadline, string &err_out) {
	for (;;) {
		if (stopping.load()) {
			err_out = "listener stopped during TLS handshake";
			return false;
		}
		ERR_clear_error();
		errno = 0;
		const int ret = is_server ? SSL_accept(ssl) : SSL_connect(ssl);
		if (ret == 1) {
			X509Ptr peer_cert(SSL_get_peer_certificate(ssl));
			const long verify_res = SSL_get_verify_result(ssl);
			if (!peer_cert || verify_res != X509_V_OK) {
				err_out = string("peer certificate verification failed: ") + X509_verify_cert_error_string(verify_res);
				return false;
			}
			return true;
		}

		const int ssl_err = SSL_get_error(ssl, ret);
		if (ssl_err == SSL_ERROR_WANT_READ || ssl_err == SSL_ERROR_WANT_WRITE) {
			const short ev = (ssl_err == SSL_ERROR_WANT_READ) ? POLLIN : POLLOUT;
			const auto ps = PollFdWithWakeup(fd, ev, wakeup_read_fd, deadline);
			if (ps != PollStatus::READY) {
				err_out = (ps == PollStatus::TIMEOUT) ? "TLS handshake timed out" : "TLS handshake interrupted";
				return false;
			}
			continue;
		}
		err_out = GetOpenSslErrorString();
		return false;
	}
}

#endif // DUCKSKEIN_HAS_OPENSSL

} // namespace

void EnsureOpenSslInitialized() {
#ifdef DUCKSKEIN_HAS_OPENSSL
	static std::once_flag init_flag;
	std::call_once(init_flag, []() { (void)OPENSSL_init_ssl(0, nullptr); });
#endif
}

//===--------------------------------------------------------------------===//
// TcpStream
//===--------------------------------------------------------------------===//

struct TcpStream::Impl {
	int fd = -1;
	int wakeup_read_fd = -1;
	int wakeup_write_fd = -1;
	string peer_endpoint;
	bool is_tls = false;
#ifdef DUCKSKEIN_HAS_OPENSSL
	SslPtr ssl;
	bool tls_handshake_pending = false;
#endif
	// Coordinates Close() against concurrent poll()-based I/O without holding the lock across poll().
	mutable std::mutex state_mutex;
	std::condition_variable io_done_cv;
	uint32_t in_flight_ops = 0;
	std::atomic<bool> closed {false};
	std::atomic<bool> write_broken {false};
	mutable std::atomic<bool> peer_dead {false};

	~Impl() {
		CloseResources();
	}

	void CloseResources() {
		std::unique_lock<std::mutex> lk(state_mutex);
		if (closed.exchange(true)) {
			return;
		}
		if (wakeup_write_fd >= 0) {
			const char byte = 'C';
			const ssize_t ignored = ::write(wakeup_write_fd, &byte, 1);
			(void)ignored;
		}
		io_done_cv.wait(lk, [this]() { return in_flight_ops == 0; });
#ifdef DUCKSKEIN_HAS_OPENSSL
		if (ssl) {
			if (SSL_is_init_finished(ssl.get())) {
				SSL_shutdown(ssl.get());
			}
			ERR_clear_error();
			ssl.reset();
			tls_handshake_pending = false;
		}
#endif
		if (fd >= 0) {
			::shutdown(fd, SHUT_RDWR);
			::close(fd);
			fd = -1;
		}
		if (wakeup_read_fd >= 0) {
			::close(wakeup_read_fd);
			wakeup_read_fd = -1;
		}
		if (wakeup_write_fd >= 0) {
			::close(wakeup_write_fd);
			wakeup_write_fd = -1;
		}
	}

	bool ReadExactInternal(void *buf, idx_t len, uint32_t timeout_ms, bool allow_clean_eof_at_zero) {
		int local_fd = -1;
		int local_wakeup_fd = -1;
		{
			std::lock_guard<std::mutex> lk(state_mutex);
			if (closed.load() || fd < 0) {
				if (allow_clean_eof_at_zero) {
					return false;
				}
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED", "TCP stream is closed");
			}
			in_flight_ops++;
			local_fd = fd;
			local_wakeup_fd = wakeup_read_fd;
		}

		struct OpGuard {
			Impl &owner;
			~OpGuard() {
				std::lock_guard<std::mutex> lk(owner.state_mutex);
				owner.in_flight_ops--;
				if (owner.in_flight_ops == 0 && owner.closed.load()) {
					owner.io_done_cv.notify_all();
				}
			}
		} guard {*this};

		if (len == 0) {
			return true;
		}

		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		auto *out = static_cast<data_t *>(buf);
		idx_t total_read = 0;

		while (total_read < len) {
			short wait_events = 0;
			{
				std::lock_guard<std::mutex> lk(state_mutex);
				if (closed.load() || fd < 0) {
					if (total_read == 0 && allow_clean_eof_at_zero) {
						return false;
					}
					ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED",
					                    "TCP stream closed during read");
				}
#ifdef DUCKSKEIN_HAS_OPENSSL
				if (ssl) {
					const int chunk = static_cast<int>(
					    std::min<idx_t>(len - total_read, static_cast<idx_t>(std::numeric_limits<int>::max())));
					ERR_clear_error();
					errno = 0;
					const int n = SSL_read(ssl.get(), out + total_read, chunk);
					if (n > 0) {
						total_read += static_cast<idx_t>(n);
						continue;
					}
					const int ssl_err = SSL_get_error(ssl.get(), n);
					if (ssl_err == SSL_ERROR_WANT_READ) {
						wait_events = POLLIN;
					} else if (ssl_err == SSL_ERROR_WANT_WRITE) {
						wait_events = POLLOUT;
					} else if (ssl_err == SSL_ERROR_ZERO_RETURN ||
					           (ssl_err == SSL_ERROR_SYSCALL && n == 0 && errno == 0)) {
						if (total_read == 0 && allow_clean_eof_at_zero) {
							return false;
						}
						ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_EOF",
						                    "Unexpected TLS EOF reading from " + peer_endpoint);
					} else {
						ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_ERROR",
						                    "TLS read error from " + peer_endpoint + ": " + GetOpenSslErrorString());
					}
				} else
#endif
				{
					const ssize_t n = ::recv(local_fd, out + total_read, len - total_read, 0);
					if (n > 0) {
						total_read += static_cast<idx_t>(n);
						continue;
					}
					if (n == 0) {
						if (total_read == 0 && allow_clean_eof_at_zero) {
							return false;
						}
						ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_EOF",
						                    "Unexpected EOF reading from " + peer_endpoint);
					}
					if (errno == EINTR) {
						continue;
					}
					if (errno == EAGAIN || errno == EWOULDBLOCK) {
						wait_events = POLLIN;
					} else {
						ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_ERROR",
						                    "Socket read error from " + peer_endpoint + ": " + std::strerror(errno));
					}
				}
			}

			const auto ps = PollFdWithWakeup(local_fd, wait_events, local_wakeup_fd, deadline);
			if (ps == PollStatus::WAKEUP) {
				if (total_read == 0 && allow_clean_eof_at_zero) {
					return false;
				}
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED",
				                    "TCP stream closed during read");
			}
			if (ps == PollStatus::TIMEOUT) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_TIMEOUT",
				                    "Timed out reading from " + peer_endpoint);
			}
			if (ps == PollStatus::POLL_ERROR) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_ERROR",
				                    "poll() error reading from " + peer_endpoint);
			}
		}
		return true;
	}

	void WriteExactInternal(const void *buf, idx_t len, uint32_t timeout_ms) {
		int local_fd = -1;
		int local_wakeup_fd = -1;
		{
			std::lock_guard<std::mutex> lk(state_mutex);
			if (closed.load() || fd < 0) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED", "TCP stream is closed");
			}
			in_flight_ops++;
			local_fd = fd;
			local_wakeup_fd = wakeup_read_fd;
		}

		struct OpGuard {
			Impl &owner;
			~OpGuard() {
				std::lock_guard<std::mutex> lk(owner.state_mutex);
				owner.in_flight_ops--;
				if (owner.in_flight_ops == 0 && owner.closed.load()) {
					owner.io_done_cv.notify_all();
				}
			}
		} guard {*this};

		if (len == 0) {
			return;
		}

		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		const auto *src = static_cast<const data_t *>(buf);
		idx_t total_written = 0;

		// Any write failure after bytes were transmitted (or on a TLS session) desynchronizes wire framing.
		struct WriteBreakGuard {
			Impl &owner;
			const idx_t &written;
			bool completed = false;
			~WriteBreakGuard() {
				if (!completed && (written > 0 || owner.is_tls)) {
					owner.write_broken.store(true, std::memory_order_release);
				}
			}
		} break_guard {*this, total_written};

		while (total_written < len) {
			short wait_events = 0;
			{
				std::lock_guard<std::mutex> lk(state_mutex);
				if (closed.load() || fd < 0) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED",
					                    "TCP stream closed during write");
				}
#ifdef DUCKSKEIN_HAS_OPENSSL
				if (ssl) {
					const int chunk = static_cast<int>(
					    std::min<idx_t>(len - total_written, static_cast<idx_t>(std::numeric_limits<int>::max())));
					ERR_clear_error();
					errno = 0;
					const int n = SSL_write(ssl.get(), src + total_written, chunk);
					if (n > 0) {
						total_written += static_cast<idx_t>(n);
						continue;
					}
					const int ssl_err = SSL_get_error(ssl.get(), n);
					if (ssl_err == SSL_ERROR_WANT_WRITE) {
						wait_events = POLLOUT;
					} else if (ssl_err == SSL_ERROR_WANT_READ) {
						wait_events = POLLIN;
					} else {
						write_broken.store(true, std::memory_order_release);
						ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_ERROR",
						                    "TLS write error to " + peer_endpoint + ": " + GetOpenSslErrorString());
					}
				} else
#endif
				{
					const ssize_t n = ::send(local_fd, src + total_written, len - total_written, SOCKET_SEND_FLAGS);
					if (n > 0) {
						total_written += static_cast<idx_t>(n);
						continue;
					}
					if (n < 0 && errno == EINTR) {
						continue;
					}
					if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
						wait_events = POLLOUT;
					} else {
						write_broken.store(true, std::memory_order_release);
						ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_ERROR",
						                    "Socket write error to " + peer_endpoint + ": " + std::strerror(errno));
					}
				}
			}

			const auto ps = PollFdWithWakeup(local_fd, wait_events, local_wakeup_fd, deadline);
			if (ps == PollStatus::WAKEUP) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED",
				                    "TCP stream closed during write");
			}
			if (ps == PollStatus::TIMEOUT) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_TIMEOUT",
				                    "Timed out writing to " + peer_endpoint);
			}
			if (ps == PollStatus::POLL_ERROR) {
				write_broken.store(true, std::memory_order_release);
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "IO_ERROR",
				                    "poll() error writing to " + peer_endpoint);
			}
		}
		break_guard.completed = true;
	}
};

TcpStream::TcpStream(unique_ptr<Impl> impl_p) : impl(std::move(impl_p)) {
}

TcpStream::~TcpStream() {
	Close();
}

TcpStream::TcpStream(TcpStream &&other) noexcept = default;
TcpStream &TcpStream::operator=(TcpStream &&other) noexcept = default;

void TcpStream::ReadExact(void *buf, idx_t len, uint32_t timeout_ms) {
	if (!impl) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED", "TCP stream is moved-from");
	}
	impl->ReadExactInternal(buf, len, timeout_ms, /*allow_clean_eof_at_zero=*/false);
}

void TcpStream::WriteExact(const void *buf, idx_t len, uint32_t timeout_ms) {
	if (!impl) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "STREAM_CLOSED", "TCP stream is moved-from");
	}
	impl->WriteExactInternal(buf, len, timeout_ms);
}

// 16-byte little-endian RPC frame header wire layout:
//   [0..3]   magic         (uint32_t = RPC_FRAME_MAGIC "DSKR")
//   [4]      version       (uint8_t  = RPC_FRAME_VERSION)
//   [5]      flags         (uint8_t, zero-extended into RpcFrame::flags)
//   [6..7]   msg_type      (uint16_t)
//   [8..11]  payload_bytes (uint32_t)
//   [12..15] payload_crc32 (uint32_t, IEEE CRC32 over payload bytes)
void TcpStream::SendRpcFrame(uint16_t msg_type, uint16_t flags, const vector<data_t> &payload, uint32_t timeout_ms) {
	if (flags > 0xFFU) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_RPC_FLAGS",
		                    "RPC frame flags exceed 8-bit wire field");
	}
	if (payload.size() > DEFAULT_MAX_RPC_PAYLOAD_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RPC_PAYLOAD_TOO_LARGE",
		                    "RPC payload size " + std::to_string(payload.size()) + " exceeds limit " +
		                        std::to_string(DEFAULT_MAX_RPC_PAYLOAD_BYTES));
	}

	data_t header[RPC_FRAME_HEADER_BYTES];
	WriteLeU32(header + 0, RPC_FRAME_MAGIC);
	header[4] = static_cast<data_t>(RPC_FRAME_VERSION);
	header[5] = static_cast<data_t>(flags);
	WriteLeU16(header + 6, msg_type);
	WriteLeU32(header + 8, static_cast<uint32_t>(payload.size()));
	const uint32_t crc32 = DataChunkWireCodec::ComputeCrc32(payload.data(), payload.size());
	WriteLeU32(header + 12, crc32);

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	WriteExact(header, RPC_FRAME_HEADER_BYTES, timeout_ms);
	if (!payload.empty()) {
		try {
			const auto now = std::chrono::steady_clock::now();
			const auto rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
			const uint32_t payload_timeout_ms =
			    rem_ms <= 0 ? 0U
			                : static_cast<uint32_t>(std::min<int64_t>(rem_ms, std::numeric_limits<uint32_t>::max()));
			WriteExact(payload.data(), payload.size(), payload_timeout_ms);
		} catch (...) {
			// The 16-byte header was already transmitted; any payload write failure desynchronizes wire framing.
			if (impl) {
				impl->write_broken.store(true, std::memory_order_release);
			}
			throw;
		}
	}
}

bool TcpStream::RecvRpcFrame(RpcFrame &out_frame, uint64_t max_payload_bytes, uint32_t timeout_ms) {
	if (!impl) {
		return false;
	}
	data_t header[RPC_FRAME_HEADER_BYTES];
	if (!impl->ReadExactInternal(header, RPC_FRAME_HEADER_BYTES, timeout_ms, /*allow_clean_eof_at_zero=*/true)) {
		return false;
	}

	const uint32_t magic = ReadLeU32(header + 0);
	if (magic != RPC_FRAME_MAGIC) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_FRAME",
		                    "Invalid RPC frame magic header");
	}
	const uint16_t version = header[4];
	if (version != RPC_FRAME_VERSION) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_FRAME",
		                    "Unsupported RPC frame version " + std::to_string(version));
	}
	const uint16_t flags = header[5];
	const uint16_t msg_type = ReadLeU16(header + 6);
	const uint32_t payload_bytes = ReadLeU32(header + 8);
	const uint32_t expected_crc32 = ReadLeU32(header + 12);

	if (static_cast<uint64_t>(payload_bytes) > max_payload_bytes) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RPC_PAYLOAD_TOO_LARGE",
		                    "RPC payload size " + std::to_string(payload_bytes) + " exceeds limit " +
		                        std::to_string(max_payload_bytes));
	}

	// Grow the payload buffer incrementally so a malicious 16-byte header claiming 64 MiB followed by EOF/stall
	// allocates at most one 64 KiB chunk instead of the full declared payload length.
	constexpr idx_t RECV_CHUNK_BYTES = 65536;
	vector<data_t> payload;
	if (payload_bytes > 0) {
		if (payload_bytes <= RECV_CHUNK_BYTES) {
			payload.resize(payload_bytes);
			ReadExact(payload.data(), payload_bytes, timeout_ms);
		} else {
			const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
			idx_t remaining = payload_bytes;
			while (remaining > 0) {
				const idx_t step = std::min<idx_t>(remaining, RECV_CHUNK_BYTES);
				const idx_t offset = payload.size();
				payload.resize(offset + step);
				const auto now = std::chrono::steady_clock::now();
				const auto rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
				const uint32_t step_timeout_ms =
				    rem_ms <= 0
				        ? 0U
				        : static_cast<uint32_t>(std::min<int64_t>(rem_ms, std::numeric_limits<uint32_t>::max()));
				ReadExact(payload.data() + offset, step, step_timeout_ms);
				remaining -= step;
			}
		}
	}
	const uint32_t actual_crc32 = DataChunkWireCodec::ComputeCrc32(payload.data(), payload.size());
	if (actual_crc32 != expected_crc32) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CORRUPT_RPC_FRAME",
		                    "RPC frame CRC32 checksum mismatch");
	}

	out_frame.msg_type = msg_type;
	out_frame.flags = flags;
	out_frame.payload = std::move(payload);
	return true;
}

bool TcpStream::CompleteServerTlsHandshake(uint32_t timeout_ms) {
	if (!impl) {
		return false;
	}
#ifdef DUCKSKEIN_HAS_OPENSSL
	int local_fd = -1;
	int local_wakeup_fd = -1;
	SSL *raw_ssl = nullptr;
	{
		std::lock_guard<std::mutex> lk(impl->state_mutex);
		if (impl->closed.load() || impl->fd < 0) {
			return false;
		}
		if (!impl->tls_handshake_pending) {
			return true;
		}
		impl->in_flight_ops++;
		local_fd = impl->fd;
		local_wakeup_fd = impl->wakeup_read_fd;
		raw_ssl = impl->ssl.get();
	}

	bool ok = false;
	{
		struct OpGuard {
			Impl &owner;
			~OpGuard() {
				std::lock_guard<std::mutex> lk(owner.state_mutex);
				owner.in_flight_ops--;
				if (owner.in_flight_ops == 0 && owner.closed.load()) {
					owner.io_done_cv.notify_all();
				}
			}
		} guard {*impl};

		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		string handshake_err;
		ok = RunSslHandshake(raw_ssl, local_fd, local_wakeup_fd, impl->closed, /*is_server=*/true, deadline,
		                     handshake_err);
		if (!ok) {
			ERR_clear_error();
		}
		std::lock_guard<std::mutex> lk(impl->state_mutex);
		impl->tls_handshake_pending = false;
	}

	if (!ok) {
		Close();
		return false;
	}
	return true;
#else
	(void)timeout_ms;
	return IsOpen();
#endif
}

void TcpStream::Close() {
	if (impl) {
		impl->CloseResources();
	}
}

bool TcpStream::IsOpen() const {
	if (!impl) {
		return false;
	}
	std::lock_guard<std::mutex> lk(impl->state_mutex);
	return !impl->closed.load() && impl->fd >= 0;
}

bool TcpStream::IsWriteBroken() const {
	return impl && impl->write_broken.load(std::memory_order_acquire);
}

bool TcpStream::IsPeerAlive() const {
	if (!impl) {
		return false;
	}
	std::lock_guard<std::mutex> lk(impl->state_mutex);
	if (impl->closed.load() || impl->peer_dead.load(std::memory_order_acquire) || impl->fd < 0) {
		return false;
	}
#ifdef POLLRDHUP
	constexpr short POLL_IN_EVENTS = static_cast<short>(POLLIN | POLLRDHUP);
	constexpr short POLL_DEAD_EVENTS = static_cast<short>(POLLHUP | POLLERR | POLLNVAL | POLLRDHUP);
#else
	constexpr short POLL_IN_EVENTS = POLLIN;
	constexpr short POLL_DEAD_EVENTS = static_cast<short>(POLLHUP | POLLERR | POLLNVAL);
#endif
#ifdef DUCKSKEIN_HAS_OPENSSL
	if (impl->ssl && !impl->tls_handshake_pending) {
		if ((SSL_get_shutdown(impl->ssl.get()) & SSL_RECEIVED_SHUTDOWN) != 0) {
			impl->peer_dead.store(true, std::memory_order_release);
			return false;
		}
		struct pollfd pfd {impl->fd, POLL_IN_EVENTS, 0};
		int rc = 0;
		do {
			rc = ::poll(&pfd, 1, 0);
		} while (rc < 0 && errno == EINTR);
		if (rc < 0 || (pfd.revents & POLL_DEAD_EVENTS) != 0) {
			impl->peer_dead.store(true, std::memory_order_release);
			return false;
		}
		if ((pfd.revents & POLLIN) != 0 || SSL_pending(impl->ssl.get()) > 0) {
			char peek_byte = 0;
			ERR_clear_error();
			errno = 0;
			const int peek_rc = SSL_peek(impl->ssl.get(), &peek_byte, 1);
			if (peek_rc > 0) {
				return true;
			}
			if (peek_rc == 0) {
				impl->peer_dead.store(true, std::memory_order_release);
				return false;
			}
			const int ssl_err = SSL_get_error(impl->ssl.get(), peek_rc);
			ERR_clear_error();
			const bool still_alive = (ssl_err == SSL_ERROR_WANT_READ || ssl_err == SSL_ERROR_WANT_WRITE);
			if (!still_alive) {
				impl->peer_dead.store(true, std::memory_order_release);
			}
			return still_alive;
		}
		return true;
	}
#endif
	struct pollfd pfd {impl->fd, POLL_IN_EVENTS, 0};
	int rc = 0;
	do {
		rc = ::poll(&pfd, 1, 0);
	} while (rc < 0 && errno == EINTR);
	if (rc == 0) {
		return true;
	}
	if (rc < 0 || (pfd.revents & POLL_DEAD_EVENTS) != 0) {
		return false;
	}
	if ((pfd.revents & POLLIN) != 0) {
		char peek_byte = 0;
		const ssize_t n = ::recv(impl->fd, &peek_byte, 1, MSG_PEEK | MSG_DONTWAIT);
		if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
			return false;
		}
	}
	return true;
}

bool TcpStream::IsTls() const {
	return impl && impl->is_tls;
}

string TcpStream::PeerEndpoint() const {
	return impl ? impl->peer_endpoint : "";
}

//===--------------------------------------------------------------------===//
// TcpListener
//===--------------------------------------------------------------------===//

struct TcpListener::Impl {
	int listen_fd = -1;
	int wakeup_read_fd = -1;
	int wakeup_write_fd = -1;
	NormalizedEndpoint bound_endpoint;
	TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
#ifdef DUCKSKEIN_HAS_OPENSSL
	SslCtxPtr ssl_ctx;
#endif
	mutable std::mutex state_mutex;
	std::condition_variable accept_done_cv;
	uint32_t active_accepts = 0;
	std::atomic<bool> stopping {false};

	~Impl() {
		StopResources();
	}

	void StopResources() {
		std::unique_lock<std::mutex> lk(state_mutex);
		if (stopping.exchange(true)) {
			return;
		}
		if (wakeup_write_fd >= 0) {
			const char byte = 'S';
			const ssize_t ignored = ::write(wakeup_write_fd, &byte, 1);
			(void)ignored;
		}
		accept_done_cv.wait(lk, [this]() { return active_accepts == 0; });
		if (listen_fd >= 0) {
			::close(listen_fd);
			listen_fd = -1;
		}
		if (wakeup_read_fd >= 0) {
			::close(wakeup_read_fd);
			wakeup_read_fd = -1;
		}
		if (wakeup_write_fd >= 0) {
			::close(wakeup_write_fd);
			wakeup_write_fd = -1;
		}
	}
};

TcpListener::TcpListener(unique_ptr<Impl> impl_p) : impl(std::move(impl_p)) {
}

TcpListener::~TcpListener() {
	Stop();
}

unique_ptr<TcpListener> TcpListener::Bind(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                          TlsMode &out_tls_mode) {
	out_tls_mode = ValidateTransportSecurity(endpoint, settings, /*is_listener=*/true);

#ifdef DUCKSKEIN_HAS_OPENSSL
	SslCtxPtr ssl_ctx;
	if (out_tls_mode == TlsMode::MTLS) {
		ssl_ctx = CreateConfiguredSslCtx(settings, /*is_server=*/true, DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED,
		                                 "TLS_INIT_FAILED");
	}
#else
	if (out_tls_mode == TlsMode::MTLS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "OPENSSL_UNAVAILABLE",
		                    "OpenSSL mTLS support is not compiled into this DuckSkein build");
	}
#endif

	sockaddr_storage addr {};
	socklen_t addr_len = 0;
	BuildSockAddr(endpoint, addr, addr_len);

	IgnoreSigPipeOnce();
	ScopedFd listen_fd(::socket(endpoint.is_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0));
	if (listen_fd.fd < 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "SOCKET_CREATE_FAILED",
		                    string("socket() failed: ") + std::strerror(errno));
	}

	const int one = 1;
	::setsockopt(listen_fd.fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
	if (endpoint.is_ipv6) {
		::setsockopt(listen_fd.fd, IPPROTO_IPV6, IPV6_V6ONLY, &one, sizeof(one));
	}
	SetNonBlockingAndCloExec(listen_fd.fd);

	if (::bind(listen_fd.fd, reinterpret_cast<const sockaddr *>(&addr), addr_len) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "BIND_FAILED",
		                    "Failed to bind " + endpoint.canonical + ": " + std::strerror(errno));
	}
	if (::listen(listen_fd.fd, SOMAXCONN) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "LISTEN_FAILED",
		                    "Failed to listen on " + endpoint.canonical + ": " + std::strerror(errno));
	}

	sockaddr_storage bound_addr {};
	socklen_t bound_len = sizeof(bound_addr);
	if (::getsockname(listen_fd.fd, reinterpret_cast<sockaddr *>(&bound_addr), &bound_len) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "BIND_FAILED",
		                    string("getsockname() failed: ") + std::strerror(errno));
	}

	NormalizedEndpoint bound = endpoint;
	bound.port = ExtractSockAddrPort(bound_addr);
	bound.canonical = bound.is_ipv6 ? ("[" + bound.host + "]:" + std::to_string(bound.port))
	                                : (bound.host + ":" + std::to_string(bound.port));

	int wakeup_fds[2] = {-1, -1};
	CreateWakeupPipe(wakeup_fds, DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED);

	auto listener_impl = make_uniq<Impl>();
	listener_impl->listen_fd = listen_fd.Release();
	listener_impl->wakeup_read_fd = wakeup_fds[0];
	listener_impl->wakeup_write_fd = wakeup_fds[1];
	listener_impl->bound_endpoint = std::move(bound);
	listener_impl->tls_mode = out_tls_mode;
#ifdef DUCKSKEIN_HAS_OPENSSL
	listener_impl->ssl_ctx = std::move(ssl_ctx);
#endif
	return make_uniq<TcpListener>(std::move(listener_impl));
}

unique_ptr<TcpStream> TcpListener::Accept(bool defer_tls_handshake) {
	int local_listen_fd = -1;
	int local_wakeup_fd = -1;
	{
		std::lock_guard<std::mutex> lk(impl->state_mutex);
		if (impl->stopping.load() || impl->listen_fd < 0) {
			return nullptr;
		}
		impl->active_accepts++;
		local_listen_fd = impl->listen_fd;
		local_wakeup_fd = impl->wakeup_read_fd;
	}

	struct AcceptGuard {
		Impl &owner;
		~AcceptGuard() {
			std::lock_guard<std::mutex> lk(owner.state_mutex);
			owner.active_accepts--;
			if (owner.active_accepts == 0 && owner.stopping.load()) {
				owner.accept_done_cv.notify_all();
			}
		}
	} guard {*impl};

	while (!impl->stopping.load()) {
		struct pollfd pfds[2];
		pfds[0] = {local_listen_fd, POLLIN, 0};
		pfds[1] = {local_wakeup_fd, POLLIN, 0};

		const int rc = ::poll(pfds, 2, -1);
		if (rc < 0) {
			if (errno == EINTR) {
				continue;
			}
			return nullptr;
		}
		if (impl->stopping.load() || (pfds[1].revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
			return nullptr;
		}
		if ((pfds[0].revents & (POLLERR | POLLNVAL)) != 0) {
			return nullptr;
		}
		if ((pfds[0].revents & POLLIN) == 0) {
			continue;
		}

		sockaddr_storage peer_addr {};
		socklen_t peer_len = sizeof(peer_addr);
		ScopedFd client_fd(::accept(local_listen_fd, reinterpret_cast<sockaddr *>(&peer_addr), &peer_len));
		if (client_fd.fd < 0) {
			const int err = errno;
			if (err == EAGAIN || err == EWOULDBLOCK || err == EINTR || err == ECONNABORTED || err == ECONNRESET
#ifdef EPROTO
			    || err == EPROTO
#endif
			) {
				continue;
			}
			if (err == EMFILE || err == ENFILE) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "ACCEPT_EMFILE",
				                    string("accept() exhausted file descriptors: ") + std::strerror(err));
			}
			return nullptr;
		}

		ConfigureStreamSocket(client_fd.fd);
		const string peer_endpoint = FormatSockAddr(peer_addr);

#ifdef DUCKSKEIN_HAS_OPENSSL
		SslPtr ssl;
		bool handshake_pending = false;
		if (impl->tls_mode == TlsMode::MTLS) {
			ssl.reset(SSL_new(impl->ssl_ctx.get()));
			if (!ssl || SSL_set_fd(ssl.get(), client_fd.fd) != 1) {
				ERR_clear_error();
				continue;
			}
			if (defer_tls_handshake) {
				handshake_pending = true;
			} else {
				const auto deadline =
				    std::chrono::steady_clock::now() + std::chrono::milliseconds(DEFAULT_ACCEPT_TLS_TIMEOUT_MS);
				string handshake_err;
				if (!RunSslHandshake(ssl.get(), client_fd.fd, local_wakeup_fd, impl->stopping, /*is_server=*/true,
				                     deadline, handshake_err)) {
					// Reject failed or untrusted client handshakes cleanly while keeping the listener alive.
					ERR_clear_error();
					continue;
				}
			}
		}
#else
		(void)defer_tls_handshake;
#endif

		int stream_wakeup_fds[2] = {-1, -1};
		CreateWakeupPipe(stream_wakeup_fds, DuckSkeinErrorClass::EXCHANGE_FAILED);

		auto stream_impl = make_uniq<TcpStream::Impl>();
		stream_impl->fd = client_fd.Release();
		stream_impl->wakeup_read_fd = stream_wakeup_fds[0];
		stream_impl->wakeup_write_fd = stream_wakeup_fds[1];
		stream_impl->peer_endpoint = peer_endpoint;
		stream_impl->is_tls = (impl->tls_mode == TlsMode::MTLS);
#ifdef DUCKSKEIN_HAS_OPENSSL
		stream_impl->ssl = std::move(ssl);
		stream_impl->tls_handshake_pending = handshake_pending;
#endif
		return make_uniq<TcpStream>(std::move(stream_impl));
	}
	return nullptr;
}

void TcpListener::Stop() {
	if (impl) {
		impl->StopResources();
	}
}

const NormalizedEndpoint &TcpListener::BoundEndpoint() const {
	return impl->bound_endpoint;
}

TlsMode TcpListener::ActiveTlsMode() const {
	return impl->tls_mode;
}

bool TcpListener::IsStopped() const {
	return !impl || impl->stopping.load();
}

//===--------------------------------------------------------------------===//
// TcpClient
//===--------------------------------------------------------------------===//

unique_ptr<TcpStream> TcpClient::Connect(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                         uint32_t connect_timeout_ms, TlsMode *out_tls_mode) {
	const TlsMode tls_mode = ValidateTransportSecurity(endpoint, settings, /*is_listener=*/false);
	if (out_tls_mode != nullptr) {
		*out_tls_mode = tls_mode;
	}

#ifdef DUCKSKEIN_HAS_OPENSSL
	SslCtxPtr ssl_ctx;
	if (tls_mode == TlsMode::MTLS) {
		ssl_ctx = CreateConfiguredSslCtx(settings, /*is_server=*/false, DuckSkeinErrorClass::WORKER_UNAVAILABLE,
		                                 "TLS_HANDSHAKE_FAILED");
	}
#else
	if (tls_mode == TlsMode::MTLS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "OPENSSL_UNAVAILABLE",
		                    "OpenSSL mTLS support is not compiled into this DuckSkein build");
	}
#endif

	sockaddr_storage addr {};
	socklen_t addr_len = 0;
	BuildSockAddr(endpoint, addr, addr_len);

	ScopedFd fd(::socket(endpoint.is_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0));
	if (fd.fd < 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "CONNECT_FAILED",
		                    string("socket() failed: ") + std::strerror(errno));
	}
	ConfigureStreamSocket(fd.fd);

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(connect_timeout_ms);
	const int rc = ::connect(fd.fd, reinterpret_cast<const sockaddr *>(&addr), addr_len);
	if (rc < 0) {
		if (errno != EINPROGRESS) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "CONNECT_FAILED",
			                    "Failed to connect to " + endpoint.canonical + ": " + std::strerror(errno));
		}
		const auto ps = PollFdWithWakeup(fd.fd, POLLOUT, /*wakeup_read_fd=*/-1, deadline);
		if (ps == PollStatus::TIMEOUT) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "CONNECT_TIMEOUT",
			                    "Timed out connecting to " + endpoint.canonical);
		}
		if (ps != PollStatus::READY) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "CONNECT_FAILED",
			                    "poll() failed while connecting to " + endpoint.canonical);
		}
		int so_error = 0;
		socklen_t so_len = sizeof(so_error);
		if (::getsockopt(fd.fd, SOL_SOCKET, SO_ERROR, &so_error, &so_len) != 0 || so_error != 0) {
			const int err = (so_error != 0) ? so_error : errno;
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "CONNECT_FAILED",
			                    "Failed to connect to " + endpoint.canonical + ": " + std::strerror(err));
		}
	}

#ifdef DUCKSKEIN_HAS_OPENSSL
	SslPtr ssl;
	if (tls_mode == TlsMode::MTLS) {
		ssl.reset(SSL_new(ssl_ctx.get()));
		if (!ssl || SSL_set_fd(ssl.get(), fd.fd) != 1) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "TLS_HANDSHAKE_FAILED",
			                    "Failed to initialize client SSL session: " + GetOpenSslErrorString());
		}
		// Enforce server leaf certificate IP SAN matching the literal endpoint IP (IPv4 or IPv6).
		X509_VERIFY_PARAM *param = SSL_get0_param(ssl.get());
		if (!param || X509_VERIFY_PARAM_set1_ip_asc(param, endpoint.host.c_str()) != 1) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "TLS_IP_SAN_CONFIG_FAILED",
			                    "Failed to configure TLS IP SAN verification for '" + endpoint.host + "'");
		}
		std::atomic<bool> never_stop {false};
		string handshake_err;
		if (!RunSslHandshake(ssl.get(), fd.fd, /*wakeup_read_fd=*/-1, never_stop, /*is_server=*/false, deadline,
		                     handshake_err)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "TLS_HANDSHAKE_FAILED",
			                    "mTLS handshake to " + endpoint.canonical + " failed: " + handshake_err);
		}
	}
#endif

	int wakeup_fds[2] = {-1, -1};
	CreateWakeupPipe(wakeup_fds, DuckSkeinErrorClass::WORKER_UNAVAILABLE);

	auto stream_impl = make_uniq<TcpStream::Impl>();
	stream_impl->fd = fd.Release();
	stream_impl->wakeup_read_fd = wakeup_fds[0];
	stream_impl->wakeup_write_fd = wakeup_fds[1];
	stream_impl->peer_endpoint = endpoint.canonical;
	stream_impl->is_tls = (tls_mode == TlsMode::MTLS);
#ifdef DUCKSKEIN_HAS_OPENSSL
	stream_impl->ssl = std::move(ssl);
#endif
	return make_uniq<TcpStream>(std::move(stream_impl));
}

bool TcpClient::HasOpenSslSupport() {
#ifdef DUCKSKEIN_HAS_OPENSSL
	return true;
#else
	return false;
#endif
}

} // namespace duckskein
} // namespace duckdb
