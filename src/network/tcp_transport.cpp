#include "duckskein/network/tcp_transport.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/common/error.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

namespace duckdb {
namespace duckskein {

namespace {

// A lost connection is an error, not a signal that ends the process. Systems have either this flag or SO_NOSIGPIPE.
#ifdef MSG_NOSIGNAL
constexpr int SEND_FLAGS = MSG_NOSIGNAL;
#else
constexpr int SEND_FLAGS = 0;
#endif

string SystemError() {
	return std::strerror(errno);
}

struct FileDescriptor {
	FileDescriptor() = default;
	explicit FileDescriptor(int fd_p) : fd(fd_p) {
	}
	FileDescriptor(FileDescriptor &&other) noexcept : fd(other.fd) {
		other.fd = -1;
	}
	FileDescriptor &operator=(FileDescriptor &&other) noexcept {
		if (this != &other) {
			Reset();
			fd = other.fd;
			other.fd = -1;
		}
		return *this;
	}
	~FileDescriptor() {
		Reset();
	}

	void Reset() noexcept {
		if (fd >= 0) {
			::close(fd);
			fd = -1;
		}
	}

	void SetNonBlocking() const {
		::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
		// Processes that this one starts do not inherit it.
		::fcntl(fd, F_SETFD, FD_CLOEXEC);
	}

	int fd = -1;
};

void ConfigureConnection(const FileDescriptor &socket) {
	const int on = 1;
	// Messages are written whole, so there is nothing to wait for.
	::setsockopt(socket.fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
#ifdef SO_NOSIGPIPE
	::setsockopt(socket.fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif
	socket.SetNonBlocking();
}

struct SocketAddress {
	SocketAddress() = default;
	explicit SocketAddress(const Endpoint &endpoint) {
		if (endpoint.is_ipv6) {
			auto &v6 = reinterpret_cast<sockaddr_in6 &>(storage);
			v6.sin6_family = AF_INET6;
			v6.sin6_port = htons(endpoint.port);
			::inet_pton(AF_INET6, endpoint.host.c_str(), &v6.sin6_addr);
			size = sizeof(v6);
		} else {
			auto &v4 = reinterpret_cast<sockaddr_in &>(storage);
			v4.sin_family = AF_INET;
			v4.sin_port = htons(endpoint.port);
			::inet_pton(AF_INET, endpoint.host.c_str(), &v4.sin_addr);
			size = sizeof(v4);
		}
	}
	SocketAddress(const sockaddr *addr, socklen_t len) {
		memcpy(&storage, addr, len);
		size = len;
	}

	int Family() const {
		return storage.ss_family;
	}
	sockaddr *Get() {
		return reinterpret_cast<sockaddr *>(&storage);
	}
	const sockaddr *Get() const {
		return reinterpret_cast<const sockaddr *>(&storage);
	}
	string ToString() const {
		Endpoint endpoint;
		char host[INET6_ADDRSTRLEN];
		endpoint.is_ipv6 = storage.ss_family == AF_INET6;
		if (endpoint.is_ipv6) {
			const auto &v6 = reinterpret_cast<const sockaddr_in6 &>(storage);
			endpoint.host = ::inet_ntop(AF_INET6, &v6.sin6_addr, host, sizeof(host));
			endpoint.port = ntohs(v6.sin6_port);
		} else {
			const auto &v4 = reinterpret_cast<const sockaddr_in &>(storage);
			endpoint.host = ::inet_ntop(AF_INET, &v4.sin_addr, host, sizeof(host));
			endpoint.port = ntohs(v4.sin_port);
		}
		return endpoint.ToString();
	}

	sockaddr_storage storage {};
	socklen_t size = sizeof(storage);
};

struct AddrInfoDeleter {
	void operator()(addrinfo *info) const {
		if (info) {
			::freeaddrinfo(info);
		}
	}
};

vector<SocketAddress> ResolveEndpoint(const Endpoint &endpoint, string &error_out) {
	if (endpoint.IsIpLiteral()) {
		return {SocketAddress(endpoint)};
	}
	addrinfo hints {};
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_protocol = IPPROTO_TCP;
	// Do not pass AI_ADDRCONFIG: loopback-only containers without non-loopback routes fail to resolve localhost.
	const auto port_str = std::to_string(endpoint.port);
	addrinfo *raw = nullptr;
	const int rc = ::getaddrinfo(endpoint.host.c_str(), port_str.c_str(), &hints, &raw);
	std::unique_ptr<addrinfo, AddrInfoDeleter> list(raw);
	if (rc != 0) {
		error_out = ::gai_strerror(rc);
		return {};
	}
	vector<SocketAddress> results;
	for (const addrinfo *cur = list.get(); cur != nullptr; cur = cur->ai_next) {
		if ((cur->ai_family == AF_INET || cur->ai_family == AF_INET6) && cur->ai_addr &&
		    cur->ai_addrlen <= sizeof(sockaddr_storage)) {
			results.emplace_back(cur->ai_addr, static_cast<socklen_t>(cur->ai_addrlen));
		}
	}
	if (results.empty()) {
		error_out = "no IPv4 or IPv6 addresses returned";
	}
	return results;
}

// Attempts non-blocking socket()+connect() across remaining resolved candidates until one connects or enters
// EINPROGRESS. Returns true if a socket was opened (`out_connected` distinguishes immediate connect vs EINPROGRESS).
bool StartNextCandidateConnect(const vector<SocketAddress> &candidates, idx_t &next_candidate,
                               FileDescriptor &out_socket, bool &out_connected, string &last_error) {
	while (next_candidate < candidates.size()) {
		const auto &address = candidates[next_candidate++];
		FileDescriptor attempt(::socket(address.Family(), SOCK_STREAM, 0));
		if (attempt.fd < 0) {
			last_error = SystemError();
			continue;
		}
		ConfigureConnection(attempt);
		const bool connected = ::connect(attempt.fd, address.Get(), address.size) == 0;
		const int connect_error = connected ? 0 : errno;
		if (!connected && connect_error != EINPROGRESS && connect_error != EINTR) {
			last_error = std::strerror(connect_error);
			continue;
		}
		out_socket = std::move(attempt);
		out_connected = connected;
		return true;
	}
	return false;
}

//===--------------------------------------------------------------------===//
// TLS
//===--------------------------------------------------------------------===//

struct SslDeleter {
	void operator()(SSL_CTX *context) const {
		SSL_CTX_free(context);
	}
	void operator()(SSL *ssl) const {
		SSL_free(ssl);
	}
};
using SslContext = std::shared_ptr<SSL_CTX>;
using SslConnection = std::unique_ptr<SSL, SslDeleter>;

// The BIO of OpenSSL for sockets would write without SEND_FLAGS. This one belongs to a FileDescriptor.
int WriteToSocket(BIO *bio, const char *data, int size) {
	const auto socket = static_cast<const FileDescriptor *>(BIO_get_data(bio));
	const auto count = UnsafeNumericCast<int>(::send(socket->fd, data, UnsafeNumericCast<size_t>(size), SEND_FLAGS));
	BIO_clear_retry_flags(bio);
	if (count <= 0 && BIO_sock_should_retry(count)) {
		BIO_set_retry_write(bio);
	}
	return count;
}

int ReadFromSocket(BIO *bio, char *data, int size) {
	const auto socket = static_cast<const FileDescriptor *>(BIO_get_data(bio));
	const auto count = UnsafeNumericCast<int>(::recv(socket->fd, data, UnsafeNumericCast<size_t>(size), 0));
	BIO_clear_retry_flags(bio);
	if (count < 0 && BIO_sock_should_retry(count)) {
		BIO_set_retry_read(bio);
	}
	return count;
}

long ControlSocket(BIO *, int command, long, void *) {
	// Nothing is buffered, so that there never is anything to flush.
	return command == BIO_CTRL_FLUSH ? 1 : 0;
}

const BIO_METHOD *SocketMethod() {
	static const auto METHOD = []() {
		const auto method = BIO_meth_new(BIO_TYPE_SOURCE_SINK, "duckskein socket");
		BIO_meth_set_read(method, ReadFromSocket);
		BIO_meth_set_write(method, WriteToSocket);
		BIO_meth_set_ctrl(method, ControlSocket);
		return method;
	}();
	return METHOD;
}

string TlsError() {
	string result;
	while (const auto code = ERR_get_error()) {
		char text[256];
		ERR_error_string_n(code, text, sizeof(text));
		result += (result.empty() ? "" : "; ") + string(text);
	}
	return result.empty() ? "the connection was closed" : result;
}

struct FileFingerprint {
	int64_t mtime_sec = 0;
	int64_t mtime_nsec = 0;
	int64_t size = -1;
	uint64_t inode = 0;

	bool operator==(const FileFingerprint &other) const {
		return mtime_sec == other.mtime_sec && mtime_nsec == other.mtime_nsec && size == other.size &&
		       inode == other.inode;
	}
};

bool StatFingerprint(const string &path, FileFingerprint &out) {
	struct stat st {};
	if (::stat(path.c_str(), &st) != 0) {
		return false;
	}
#ifdef __APPLE__
	out.mtime_sec = static_cast<int64_t>(st.st_mtimespec.tv_sec);
	out.mtime_nsec = static_cast<int64_t>(st.st_mtimespec.tv_nsec);
#else
	out.mtime_sec = static_cast<int64_t>(st.st_mtim.tv_sec);
	out.mtime_nsec = static_cast<int64_t>(st.st_mtim.tv_nsec);
#endif
	out.size = static_cast<int64_t>(st.st_size);
	out.inode = static_cast<uint64_t>(st.st_ino);
	return true;
}

SslContext CreateSslContextUncached(const TransportSettings &settings, bool is_server) {
	ERR_clear_error();
	SslContext context(SSL_CTX_new(is_server ? TLS_server_method() : TLS_client_method()), SslDeleter {});
	if (!context || SSL_CTX_set_min_proto_version(context.get(), TLS1_2_VERSION) != 1 ||
	    SSL_CTX_use_certificate_chain_file(context.get(), settings.tls_cert_path.c_str()) != 1 ||
	    SSL_CTX_use_PrivateKey_file(context.get(), settings.tls_key_path.c_str(), SSL_FILETYPE_PEM) != 1 ||
	    SSL_CTX_load_verify_locations(context.get(), settings.tls_ca_path.c_str(), nullptr) != 1) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_TLS_CONFIG",
		                    "cannot use the TLS certificate '" + settings.tls_cert_path + "', the key '" +
		                        settings.tls_key_path + "' and the authorities '" + settings.tls_ca_path +
		                        "': " + TlsError());
	}
	SSL_CTX_set_mode(context.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
#ifdef SSL_OP_NO_RENEGOTIATION
	SSL_CTX_set_options(context.get(), SSL_OP_NO_RENEGOTIATION);
#endif
	SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
#ifdef TLS1_3_VERSION
	if (is_server) {
		// Connections are multiplexed/reused rather than using TLS session resumption; suppress post-handshake
		// NewSessionTicket records so idle TLS 1.3 sockets stay silent for non-blocking liveness checks.
		SSL_CTX_set_num_tickets(context.get(), 0);
	}
#endif
	return context;
}

// Caches client SSL_CTX objects keyed by (cert, key, ca) paths + file fingerprints so repeated dials avoid re-parsing
// PEM files from disk while automatically picking up rotated certificates.
SslContext GetCachedClientSslContext(const TransportSettings &settings) {
	struct CacheEntry {
		FileFingerprint cert_fp;
		FileFingerprint key_fp;
		FileFingerprint ca_fp;
		SslContext ctx;
	};
	// Initialize OpenSSL before constructing the static cache so LIFO atexit runs ~cache before OPENSSL_cleanup().
	OPENSSL_init_ssl(0, nullptr);
	static std::mutex cache_lock;
	static unordered_map<string, CacheEntry> cache;
	constexpr idx_t MAX_CACHED_CONTEXTS = 16;

	FileFingerprint cert_fp;
	FileFingerprint key_fp;
	FileFingerprint ca_fp;
	const bool have_fps = StatFingerprint(settings.tls_cert_path, cert_fp) &&
	                      StatFingerprint(settings.tls_key_path, key_fp) &&
	                      StatFingerprint(settings.tls_ca_path, ca_fp);
	const string key = settings.tls_cert_path + '\0' + settings.tls_key_path + '\0' + settings.tls_ca_path;
	if (have_fps) {
		std::lock_guard<std::mutex> guard(cache_lock);
		const auto it = cache.find(key);
		if (it != cache.end() && it->second.cert_fp == cert_fp && it->second.key_fp == key_fp &&
		    it->second.ca_fp == ca_fp) {
			return it->second.ctx;
		}
	}
	auto ctx = CreateSslContextUncached(settings, /*is_server=*/false);
	if (have_fps) {
		std::lock_guard<std::mutex> guard(cache_lock);
		if (cache.size() >= MAX_CACHED_CONTEXTS) {
			cache.clear();
		}
		cache[key] = CacheEntry {cert_fp, key_fp, ca_fp, ctx};
	}
	return ctx;
}

} // namespace

bool UsesTls(const Endpoint &endpoint, const TransportSettings &settings) {
	const bool has_cert = !settings.tls_cert_path.empty();
	const bool has_key = !settings.tls_key_path.empty();
	const bool has_ca = !settings.tls_ca_path.empty();
	if (has_cert != has_key || has_cert != has_ca) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INCOMPLETE_TLS_CONFIG",
		                    "duckskein_tls_cert_path, duckskein_tls_key_path and duckskein_tls_ca_path must be set "
		                    "together");
	}
	if (!has_cert && !endpoint.IsLoopback() && !settings.insecure_plaintext) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MTLS_REQUIRED_FOR_NON_LOOPBACK",
		                    "connections to " + endpoint.ToString() +
		                        " leave this machine and need TLS: set duckskein_tls_cert_path, "
		                        "duckskein_tls_key_path and duckskein_tls_ca_path");
	}
	return has_cert;
}

//===--------------------------------------------------------------------===//
// TcpStream
//===--------------------------------------------------------------------===//

struct TcpStream::Impl {
	Impl(FileDescriptor socket_p, string peer_p, bool connect_pending_p = false, bool is_server_p = false)
	    : socket(std::move(socket_p)), peer(std::move(peer_p)), connect_pending(connect_pending_p),
	      is_server(is_server_p) {
	}

	[[noreturn]] void Fail(const string &reason) const {
		throw ConnectionException("the connection to " + peer + " failed: " + reason);
	}

	void Wait(short events, uint32_t timeout_ms, const std::atomic<bool> *cancel = nullptr) const {
		if (!WaitUntil(events, std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms), cancel)) {
			if (cancel && cancel->load(std::memory_order_acquire)) {
				Fail("cancelled");
			}
			Fail(StringUtil::Format("no progress for %u ms", timeout_ms));
		}
	}

	// Returns false if nothing can be read or written until `end` (or `cancel` is triggered).
	bool WaitUntil(short events, std::chrono::steady_clock::time_point end,
	               const std::atomic<bool> *cancel = nullptr) const {
		constexpr int64_t CANCEL_POLL_SLICE_MS = 25;
		while (true) {
			if (cancel && cancel->load(std::memory_order_acquire)) {
				return false;
			}
			if (closed.load(std::memory_order_acquire)) {
				return true;
			}
			const auto now = std::chrono::steady_clock::now();
			const auto left_ms = std::chrono::ceil<std::chrono::milliseconds>(end - now).count();
			if (left_ms <= 0) {
				pollfd entry {socket.fd, events, 0};
				int ready;
				do {
					ready = ::poll(&entry, 1, 0);
				} while (ready < 0 && errno == EINTR);
				if (ready < 0) {
					Fail(SystemError());
				}
				return ready > 0;
			}
			int64_t slice_ms = left_ms;
			if (cancel) {
				slice_ms = MinValue<int64_t>(slice_ms, CANCEL_POLL_SLICE_MS);
			}
			const int poll_ms = static_cast<int>(MinValue<int64_t>(slice_ms, NumericLimits<int>::Maximum()));
			pollfd entry {socket.fd, events, 0};
			const int ready = ::poll(&entry, 1, poll_ms);
			if (ready < 0) {
				if (errno == EINTR) {
					continue;
				}
				Fail(SystemError());
			}
			if (ready > 0) {
				return true;
			}
		}
	}

	void StartTls(const SslContext &context) {
		ssl_ctx = context;
		ssl.reset(SSL_new(context.get()));
		const auto bio = BIO_new(SocketMethod());
		if (!ssl || !bio) {
			BIO_free(bio);
			Fail(TlsError());
		}
		BIO_set_data(bio, &socket);
		BIO_set_init(bio, 1);
		SSL_set_bio(ssl.get(), bio, bio);
		handshake_done = false;
	}

	// Nobody knows the peer yet. It must not occupy a thread by sending one byte after the other, so there is a limit
	// for the whole handshake.
	void Handshake(uint32_t timeout_ms, int (*function)(SSL *), const std::atomic<bool> *cancel = nullptr) {
		const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		const auto wait = [&](short events) {
			if (!WaitUntil(events, end, cancel)) {
				if (cancel && cancel->load(std::memory_order_acquire)) {
					Fail("cancelled");
				}
				Fail(StringUtil::Format("the TLS handshake did not finish within %u ms", timeout_ms));
			}
		};
		if (CallTls(function, wait, /*is_write=*/false) == 0) {
			Fail("it was closed during the TLS handshake");
		}
		handshake_done = true;
	}

	// Calls a function of OpenSSL that transfers bytes until it succeeds, and `wait` whenever the socket is not ready.
	// Returns its result, or 0 if either side has closed the connection.
	template <class FUNCTION, class WAIT>
	idx_t CallTls(const FUNCTION &function, const WAIT &wait, bool is_write) {
		while (true) {
			int result;
			int error;
			{
				std::lock_guard<std::mutex> guard(ssl_lock);
				if (closed.load(std::memory_order_relaxed)) {
					if (is_write) {
						write_pending = false;
					}
					return 0;
				}
				if (is_write) {
					write_pending = true;
				}
				ERR_clear_error();
				result = function(ssl.get());
				error = SSL_get_error(ssl.get(), result);
				if (closed.load(std::memory_order_relaxed)) {
					if (is_write) {
						write_pending = false;
					}
					return 0;
				}
				if (error != SSL_ERROR_NONE && error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE &&
				    error != SSL_ERROR_ZERO_RETURN) {
					if (is_write) {
						write_pending = false;
					}
					Fail(TlsError());
				}
				if (is_write && (error == SSL_ERROR_NONE || error == SSL_ERROR_ZERO_RETURN)) {
					write_pending = false;
				}
			}
			switch (error) {
			case SSL_ERROR_NONE:
				return UnsafeNumericCast<idx_t>(result);
			case SSL_ERROR_ZERO_RETURN:
				return 0;
			default:
				wait(error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT);
			}
		}
	}

	// Returns 0 if the connection is closed.
	idx_t ReadSome(data_ptr_t target, idx_t bytes, uint32_t timeout_ms,
	               const std::chrono::steady_clock::time_point *deadline) {
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
		const auto wait = [&](short events) {
			if (deadline) {
				if (!WaitUntil(events, *deadline)) {
					Fail(StringUtil::Format("the message did not finish within %u ms", timeout_ms));
				}
			} else {
				Wait(events, timeout_ms);
			}
		};
		if (ssl) {
			return CallTls([&](SSL *connection) { return SSL_read(connection, target, limit); }, wait,
			               /*is_write=*/false);
		}
		while (true) {
			if (closed.load(std::memory_order_acquire)) {
				return 0;
			}
			const auto count = ::recv(socket.fd, target, limit, 0);
			if (count >= 0) {
				return UnsafeNumericCast<idx_t>(count);
			}
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				wait(POLLIN);
			} else if (errno != EINTR) {
				Fail(SystemError());
			}
		}
	}

	idx_t WriteSome(const_data_ptr_t source, idx_t bytes, uint32_t timeout_ms) {
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
		if (ssl) {
			return CallTls([&](SSL *connection) { return SSL_write(connection, source, limit); },
			               [&](short events) { Wait(events, timeout_ms); }, /*is_write=*/true);
		}
		while (true) {
			if (closed.load(std::memory_order_acquire)) {
				return 0;
			}
			const auto count = ::send(socket.fd, source, limit, SEND_FLAGS);
			if (count > 0) {
				return UnsafeNumericCast<idx_t>(count);
			}
			if (count == 0) {
				return 0;
			}
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				Wait(POLLOUT, timeout_ms);
			} else if (errno != EINTR) {
				Fail(SystemError());
			}
		}
	}

	// Returns false if the connection was closed before the first byte.
	bool Read(data_ptr_t target, idx_t bytes, uint32_t timeout_ms,
	          const std::chrono::steady_clock::time_point *deadline = nullptr) {
		for (idx_t done = 0; done < bytes;) {
			const auto count = ReadSome(target + done, bytes - done, timeout_ms, deadline);
			if (count == 0) {
				if (done == 0) {
					return false;
				}
				Fail("it ended in the middle of a message");
			}
			done += count;
		}
		return true;
	}

	void Write(const_data_ptr_t source, idx_t bytes, uint32_t timeout_ms) {
		for (idx_t done = 0; done < bytes;) {
			const auto count = WriteSome(source + done, bytes - done, timeout_ms);
			if (count == 0) {
				Fail("it is closed");
			}
			done += count;
		}
	}

	FileDescriptor socket;
	// Holds a previous socket replaced during DNS multi-address connect fallback until IoReactor unregisters it.
	FileDescriptor retired_socket;
	vector<SocketAddress> candidates;
	idx_t next_candidate = 0;
	const string peer;
	bool connect_pending = false;
	const bool is_server = false;
	bool handshake_done = true;
	// Keeps SSL_CTX alive for the lifetime of `ssl`.
	SslContext ssl_ctx;
	// Empty without TLS. On reactor-owned streams, all OpenSSL calls run exclusively on the owning shard thread.
	SslConnection ssl;
	std::mutex ssl_lock;
	// True while an SSL_write has a partial record pending in OpenSSL's wbuf (skip SSL_shutdown on Close()).
	bool write_pending = false;
	// Whether this side has closed the stream (checked lock-free by IsIdleHealthy()).
	std::atomic<bool> closed {false};
};

TcpStream::TcpStream(unique_ptr<Impl> impl_p) : impl(std::move(impl_p)) {
}

TcpStream::~TcpStream() {
	Close();
}

void TcpStream::EncodeFrameHeader(uint16_t type, uint64_t stream_id, const_data_ptr_t payload, idx_t payload_bytes,
                                  data_ptr_t out_header) {
	Store<uint32_t>(FRAME_MAGIC, out_header);
	Store<uint16_t>(FRAME_VERSION, out_header + 4);
	Store<uint16_t>(type, out_header + 6);
	Store<uint32_t>(UnsafeNumericCast<uint32_t>(payload_bytes), out_header + 8);
	Store<uint64_t>(Checksum(payload, payload_bytes), out_header + 12);
	Store<uint64_t>(stream_id, out_header + 20);
}

bool TcpStream::DecodeFrameHeader(const_data_ptr_t header, idx_t max_payload_bytes, FrameHeader &out) {
	const idx_t payload_bytes = Load<uint32_t>(header + 8);
	if (Load<uint32_t>(header) != FRAME_MAGIC || Load<uint16_t>(header + 4) != FRAME_VERSION ||
	    payload_bytes > max_payload_bytes || payload_bytes > MAX_FRAME_PAYLOAD_BYTES) {
		return false;
	}
	out.type = Load<uint16_t>(header + 6);
	out.payload_bytes = payload_bytes;
	out.checksum = Load<uint64_t>(header + 12);
	out.stream_id = Load<uint64_t>(header + 20);
	return true;
}

void TcpStream::ValidateConnect(const Endpoint &endpoint, const TransportSettings &settings) {
	if (endpoint.port == 0) {
		throw ConnectionException("the connection to " + endpoint.ToString() + " failed: invalid port 0");
	}
	if (endpoint.IsWildcard()) {
		throw ConnectionException("the connection to " + endpoint.ToString() +
		                          " failed: cannot connect to a wildcard address");
	}
	if (UsesTls(endpoint, settings)) {
		(void)GetCachedClientSslContext(settings);
	}
}

unique_ptr<TcpStream> TcpStream::ConnectAsync(const Endpoint &endpoint, const TransportSettings &settings) {
	ValidateConnect(endpoint, settings);
	SslContext context;
	if (UsesTls(endpoint, settings)) {
		context = GetCachedClientSslContext(settings);
	}
	string resolve_error;
	auto candidates = ResolveEndpoint(endpoint, resolve_error);
	if (candidates.empty()) {
		throw ConnectionException("the connection to " + endpoint.ToString() + " failed: cannot resolve '" +
		                          endpoint.host + "': " + resolve_error);
	}

	FileDescriptor socket;
	bool connected = false;
	idx_t next_candidate = 0;
	string last_error;
	if (!StartNextCandidateConnect(candidates, next_candidate, socket, connected, last_error)) {
		throw ConnectionException("the connection to " + endpoint.ToString() + " failed: " + last_error);
	}

	auto impl = make_uniq<Impl>(std::move(socket), endpoint.ToString(), !connected, /*is_server=*/false);
	impl->candidates = std::move(candidates);
	impl->next_candidate = next_candidate;
	if (context) {
		impl->StartTls(context);
		auto *param = SSL_get0_param(impl->ssl.get());
		if (endpoint.IsDnsHostname()) {
			if (SSL_set_tlsext_host_name(impl->ssl.get(), endpoint.host.c_str()) != 1) {
				impl->Fail(TlsError());
			}
			unsigned int host_flags = X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS;
#ifdef X509_CHECK_FLAG_NEVER_CHECK_SUBJECT
			host_flags |= X509_CHECK_FLAG_NEVER_CHECK_SUBJECT;
#endif
			X509_VERIFY_PARAM_set_hostflags(param, host_flags);
			if (X509_VERIFY_PARAM_set1_host(param, endpoint.host.c_str(), endpoint.host.size()) != 1) {
				impl->Fail(TlsError());
			}
		} else if (X509_VERIFY_PARAM_set1_ip_asc(param, endpoint.host.c_str()) != 1) {
			impl->Fail(TlsError());
		}
	}
	return make_uniq<TcpStream>(std::move(impl));
}

unique_ptr<TcpStream> TcpStream::Connect(const Endpoint &endpoint, const TransportSettings &settings,
                                         uint32_t timeout_ms, const std::atomic<bool> *cancel) {
	auto stream = ConnectAsync(endpoint, settings);
	auto &impl = *stream->impl;
	const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	while (impl.connect_pending) {
		if (!impl.WaitUntil(POLLOUT, end, cancel)) {
			if (cancel && cancel->load(std::memory_order_acquire)) {
				impl.Fail("cancelled");
			}
			impl.Fail(StringUtil::Format("no progress for %u ms", timeout_ms));
		}
		const auto status = stream->TryStepConnect();
		stream->CloseRetiredFd();
		if (status == IoStatus::CLOSED) {
			impl.Fail("it is closed");
		}
	}
	if (impl.ssl) {
		impl.Handshake(timeout_ms, SSL_connect, cancel);
	}
	return stream;
}

void TcpStream::AcceptTls(uint32_t timeout_ms) {
	if (impl->ssl && !impl->handshake_done) {
		impl->Handshake(timeout_ms, SSL_accept);
	}
}

void TcpStream::WriteFrame(uint16_t type, const_data_ptr_t payload, idx_t payload_bytes, uint32_t timeout_ms,
                           uint64_t stream_id) {
	if (payload_bytes > MAX_FRAME_PAYLOAD_BYTES) {
		impl->Fail(StringUtil::Format("a message of %llu bytes is over the limit of %llu", payload_bytes,
		                              MAX_FRAME_PAYLOAD_BYTES));
	}
	// Small messages go out in one packet.
	data_t start[4096];
	EncodeFrameHeader(type, stream_id, payload, payload_bytes, start);
	const auto copied = MinValue<idx_t>(payload_bytes, sizeof(start) - FRAME_HEADER_BYTES);
	if (copied > 0) {
		memcpy(start + FRAME_HEADER_BYTES, payload, copied);
	}
	impl->Write(start, FRAME_HEADER_BYTES + copied, timeout_ms);
	impl->Write(payload + copied, payload_bytes - copied, timeout_ms);
}

bool TcpStream::ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms, idx_t max_payload_bytes,
                          bool total_deadline) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	const auto *deadline_ptr = total_deadline ? &deadline : nullptr;
	data_t header_bytes[FRAME_HEADER_BYTES];
	if (!impl->Read(header_bytes, FRAME_HEADER_BYTES, timeout_ms, deadline_ptr)) {
		return false;
	}
	FrameHeader header;
	if (!DecodeFrameHeader(header_bytes, max_payload_bytes, header)) {
		impl->Fail("this is not a message of this version");
	}
	frame.type = header.type;
	frame.stream_id = header.stream_id;
	frame.payload.Reset();
	if (header.payload_bytes > 0) {
		auto &owner = header.payload_bytes <= MAX_CONTROL_PAYLOAD_BYTES ? Allocator::DefaultAllocator() : allocator;
		idx_t cap =
		    header.payload_bytes <= INITIAL_READ_BUFFER_BYTES ? header.payload_bytes : INITIAL_READ_BUFFER_BYTES;
		AllocatedData buffer = owner.Allocate(cap);
		idx_t done = 0;
		while (done < header.payload_bytes) {
			if (done == cap) {
				const idx_t next_cap = MinValue<idx_t>(header.payload_bytes, cap * 2);
				AllocatedData grown = owner.Allocate(next_cap);
				memcpy(grown.get(), buffer.get(), done);
				buffer = std::move(grown);
				cap = next_cap;
			}
			const auto count = impl->ReadSome(buffer.get() + done, cap - done, timeout_ms, deadline_ptr);
			if (count == 0) {
				impl->Fail("it ended in the middle of a message");
			}
			done += count;
		}
		frame.payload = std::move(buffer);
	}
	if (Checksum(frame.payload.get(), header.payload_bytes) != header.checksum) {
		impl->Fail("a message was damaged on the way");
	}
	return true;
}

void TcpStream::Close() {
	if (impl->ssl) {
		// tells the peer that nothing is missing, unless a partial SSL_write is in flight on OpenSSL's wbuf
		std::lock_guard<std::mutex> guard(impl->ssl_lock);
		if (!impl->closed.load(std::memory_order_relaxed) && !impl->write_pending &&
		    SSL_is_init_finished(impl->ssl.get())) {
			SSL_shutdown(impl->ssl.get());
		}
		impl->closed.store(true, std::memory_order_release);
	} else {
		impl->closed.store(true, std::memory_order_release);
	}
	// This wakes the other threads. The descriptor stays reserved until none of them can use it any more.
	::shutdown(impl->socket.fd, SHUT_RDWR);
}

bool TcpStream::IsIdleHealthy() const {
	if (impl->closed.load(std::memory_order_acquire)) {
		return false;
	}
	if (impl->ssl) {
		std::lock_guard<std::mutex> guard(impl->ssl_lock);
		if (impl->closed.load(std::memory_order_relaxed) || SSL_has_pending(impl->ssl.get()) != 0) {
			return false;
		}
	}
	pollfd entry {impl->socket.fd, POLLIN | POLLERR | POLLHUP, 0};
	int ready;
	do {
		ready = ::poll(&entry, 1, 0);
	} while (ready < 0 && errno == EINTR);
	return ready == 0;
}

bool TcpStream::WaitReadable(uint32_t timeout_ms) const {
	if (impl->closed.load(std::memory_order_acquire)) {
		return false;
	}
	if (impl->ssl) {
		std::lock_guard<std::mutex> guard(impl->ssl_lock);
		if (impl->closed.load(std::memory_order_relaxed)) {
			return false;
		}
		if (SSL_has_pending(impl->ssl.get()) != 0) {
			return true;
		}
	}
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	bool polled_once = false;
	while (true) {
		if (impl->closed.load(std::memory_order_acquire)) {
			return false;
		}
		const auto now = std::chrono::steady_clock::now();
		int wait_ms = 0;
		if (now >= deadline) {
			if (polled_once) {
				return false;
			}
		} else {
			const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
			wait_ms =
			    static_cast<int>(MinValue<int64_t>(MaxValue<int64_t>(remaining, 1), NumericLimits<int>::Maximum()));
		}
		pollfd entry {impl->socket.fd, POLLIN | POLLERR | POLLHUP, 0};
		const int ready = ::poll(&entry, 1, wait_ms);
		if (ready < 0) {
			if (errno == EINTR) {
				continue;
			}
			return false;
		}
		polled_once = true;
		if (ready == 0) {
			continue;
		}
		return !impl->closed.load(std::memory_order_acquire);
	}
}

int TcpStream::NativeFd() const {
	return impl->socket.fd;
}

const string &TcpStream::PeerName() const {
	return impl->peer;
}

bool TcpStream::IsTls() const {
	return impl->ssl != nullptr;
}

bool TcpStream::IsConnectPending() const {
	return impl->connect_pending;
}

bool TcpStream::NeedsHandshake() const {
	return impl->ssl != nullptr && !impl->handshake_done;
}

bool TcpStream::HasPendingTlsRead() const {
	if (!impl->ssl || impl->closed.load(std::memory_order_acquire)) {
		return false;
	}
	return SSL_has_pending(impl->ssl.get()) != 0;
}

IoStatus TcpStream::TryStepConnect() {
	if (!impl->connect_pending) {
		return IoStatus::OK;
	}
	if (impl->closed.load(std::memory_order_acquire)) {
		return IoStatus::CLOSED;
	}
	// Check readiness before reading SO_ERROR, because getsockopt(SO_ERROR) returns 0 while EINPROGRESS is active.
	pollfd entry {impl->socket.fd, POLLOUT | POLLERR | POLLHUP, 0};
	int ready;
	do {
		ready = ::poll(&entry, 1, 0);
	} while (ready < 0 && errno == EINTR);
	if (ready < 0) {
		impl->Fail(SystemError());
	}
	if (ready == 0) {
		return IoStatus::WANT_WRITE;
	}
	int error = 0;
	socklen_t size = sizeof(error);
	if (::getsockopt(impl->socket.fd, SOL_SOCKET, SO_ERROR, &error, &size) != 0) {
		impl->Fail(SystemError());
	}
	if (error == EINPROGRESS || error == EALREADY) {
		return IoStatus::WANT_WRITE;
	}
	if (error == 0) {
		impl->connect_pending = false;
		return IoStatus::OK;
	}
	string last_error = std::strerror(error);
	FileDescriptor next_socket;
	bool connected = false;
	if (StartNextCandidateConnect(impl->candidates, impl->next_candidate, next_socket, connected, last_error)) {
		// Keep the reactor-registered descriptor open in retired_socket until CloseRetiredFd() so the OS cannot
		// recycle the fd number before IoReactor unregisters it.
		if (impl->retired_socket.fd < 0) {
			impl->retired_socket = std::move(impl->socket);
		}
		impl->socket = std::move(next_socket);
		if (connected) {
			impl->connect_pending = false;
			return IoStatus::OK;
		}
		return IoStatus::WANT_WRITE;
	}
	impl->Fail(last_error);
}

void TcpStream::CloseRetiredFd() {
	impl->retired_socket.Reset();
}

IoStatus TcpStream::TryStepHandshake() {
	if (!impl->ssl || impl->handshake_done) {
		return IoStatus::OK;
	}
	if (impl->closed.load(std::memory_order_acquire)) {
		return IoStatus::CLOSED;
	}
	ERR_clear_error();
	const int result = impl->is_server ? SSL_accept(impl->ssl.get()) : SSL_connect(impl->ssl.get());
	const int error = SSL_get_error(impl->ssl.get(), result);
	if (error == SSL_ERROR_NONE) {
		impl->handshake_done = true;
		return IoStatus::OK;
	}
	if (error == SSL_ERROR_WANT_READ) {
		return IoStatus::WANT_READ;
	}
	if (error == SSL_ERROR_WANT_WRITE) {
		return IoStatus::WANT_WRITE;
	}
	if (error == SSL_ERROR_ZERO_RETURN) {
		impl->Fail("it was closed during the TLS handshake");
	}
	impl->Fail(TlsError());
}

IoStatus TcpStream::TryReadBytes(data_ptr_t dst, idx_t bytes, idx_t &out_read) {
	out_read = 0;
	if (bytes == 0) {
		return IoStatus::OK;
	}
	if (impl->closed.load(std::memory_order_acquire)) {
		return IoStatus::CLOSED;
	}
	const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
	if (impl->ssl) {
		ERR_clear_error();
		const int result = SSL_read(impl->ssl.get(), dst, limit);
		const int error = SSL_get_error(impl->ssl.get(), result);
		if (error == SSL_ERROR_NONE) {
			out_read = UnsafeNumericCast<idx_t>(result);
			return IoStatus::OK;
		}
		if (error == SSL_ERROR_WANT_READ) {
			return IoStatus::WANT_READ;
		}
		if (error == SSL_ERROR_WANT_WRITE) {
			return IoStatus::WANT_WRITE;
		}
		if (error == SSL_ERROR_ZERO_RETURN) {
			return IoStatus::CLOSED;
		}
		impl->Fail(TlsError());
	}
	while (true) {
		const auto count = ::recv(impl->socket.fd, dst, limit, 0);
		if (count > 0) {
			out_read = UnsafeNumericCast<idx_t>(count);
			return IoStatus::OK;
		}
		if (count == 0) {
			return IoStatus::CLOSED;
		}
		if (errno == EAGAIN || errno == EWOULDBLOCK) {
			return IoStatus::WANT_READ;
		}
		if (errno == EINTR) {
			continue;
		}
		impl->Fail(SystemError());
	}
}

IoStatus TcpStream::TryWriteBytes(const_data_ptr_t src, idx_t bytes, idx_t &out_written) {
	out_written = 0;
	if (bytes == 0) {
		return IoStatus::OK;
	}
	if (impl->closed.load(std::memory_order_acquire)) {
		return IoStatus::CLOSED;
	}
	const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
	if (impl->ssl) {
		ERR_clear_error();
		impl->write_pending = true;
		const int result = SSL_write(impl->ssl.get(), src, limit);
		const int error = SSL_get_error(impl->ssl.get(), result);
		if (error == SSL_ERROR_NONE) {
			impl->write_pending = false;
			out_written = UnsafeNumericCast<idx_t>(result);
			return IoStatus::OK;
		}
		if (error == SSL_ERROR_WANT_READ) {
			return IoStatus::WANT_READ;
		}
		if (error == SSL_ERROR_WANT_WRITE) {
			return IoStatus::WANT_WRITE;
		}
		impl->write_pending = false;
		if (error == SSL_ERROR_ZERO_RETURN) {
			return IoStatus::CLOSED;
		}
		impl->Fail(TlsError());
	}
	while (true) {
		const auto count = ::send(impl->socket.fd, src, limit, SEND_FLAGS);
		if (count > 0) {
			out_written = UnsafeNumericCast<idx_t>(count);
			return IoStatus::OK;
		}
		if (count == 0) {
			return IoStatus::CLOSED;
		}
		if (errno == EAGAIN || errno == EWOULDBLOCK) {
			return IoStatus::WANT_WRITE;
		}
		if (errno == EINTR) {
			continue;
		}
		impl->Fail(SystemError());
	}
}

//===--------------------------------------------------------------------===//
// TcpListener
//===--------------------------------------------------------------------===//

struct TcpListener::Impl {
	Endpoint endpoint;
	SslContext ssl_context;
	unique_ptr<FileDescriptor> socket;
	// Stop() writes to the pipe, which wakes Accept().
	unique_ptr<FileDescriptor> stop_reader;
	unique_ptr<FileDescriptor> stop_writer;
};

TcpListener::TcpListener(const Endpoint &endpoint, const TransportSettings &settings) : impl(make_uniq<Impl>()) {
	const auto fail_msg = [&](const string &reason) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "LISTEN_FAILED",
		                    "cannot listen on " + endpoint.ToString() + ": " + reason);
	};
	if (UsesTls(endpoint, settings)) {
		impl->ssl_context = CreateSslContextUncached(settings, /*is_server=*/true);
	}
	int stop_pipe[2];
	if (::pipe(stop_pipe) != 0) {
		fail_msg(SystemError());
	}
	impl->stop_reader = make_uniq<FileDescriptor>(stop_pipe[0]);
	impl->stop_writer = make_uniq<FileDescriptor>(stop_pipe[1]);
	impl->stop_reader->SetNonBlocking();
	impl->stop_writer->SetNonBlocking();

	string resolve_error;
	auto candidates = ResolveEndpoint(endpoint, resolve_error);
	if (candidates.empty()) {
		fail_msg("cannot resolve '" + endpoint.host + "': " + resolve_error);
	}

	string last_error;
	for (auto &address : candidates) {
		auto candidate_socket = make_uniq<FileDescriptor>(::socket(address.Family(), SOCK_STREAM, 0));
		const auto fd = candidate_socket->fd;
		if (fd < 0) {
			last_error = SystemError();
			continue;
		}
		const int on = 1;
		::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
		if (address.Family() == AF_INET6 && endpoint.IsWildcard()) {
			// Best-effort dual-stack wildcard bind so IPv4 and IPv6 clients can connect to [::].
			const int off = 0;
			::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &off, sizeof(off));
		}
		candidate_socket->SetNonBlocking();
		if (::bind(fd, address.Get(), address.size) != 0 || ::listen(fd, SOMAXCONN) != 0 ||
		    ::getsockname(fd, address.Get(), &address.size) != 0) {
			last_error = SystemError();
			continue;
		}
		impl->socket = std::move(candidate_socket);
		impl->endpoint = Endpoint::ParseBind(address.ToString());
		return;
	}
	fail_msg(last_error);
}

TcpListener::~TcpListener() = default;

const Endpoint &TcpListener::BoundEndpoint() const {
	return impl->endpoint;
}

unique_ptr<TcpStream> TcpListener::Accept() {
	while (true) {
		pollfd entries[2] = {{impl->socket->fd, POLLIN, 0}, {impl->stop_reader->fd, POLLIN, 0}};
		if (::poll(entries, 2, -1) < 0) {
			if (errno == EINTR) {
				continue;
			}
			throw IOException("cannot wait for connections: %s", SystemError());
		}
		if (entries[1].revents) {
			return nullptr;
		}
		if (entries[0].revents & (POLLERR | POLLNVAL)) {
			throw IOException("listener socket entered an error state");
		}
		if (!entries[0].revents) {
			continue;
		}
		SocketAddress peer;
		FileDescriptor connection(::accept(impl->socket->fd, peer.Get(), &peer.size));
		if (connection.fd < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED
#ifdef EPROTO
			    || errno == EPROTO
#endif
			) {
				// Transient client abort or race; wait for next connection.
				continue;
			}
			throw IOException("cannot accept a connection: %s", SystemError());
		}
		ConfigureConnection(connection);
		auto stream = make_uniq<TcpStream::Impl>(std::move(connection), peer.ToString(), /*connect_pending=*/false,
		                                         /*is_server=*/true);
		if (impl->ssl_context) {
			stream->StartTls(impl->ssl_context);
		}
		return make_uniq<TcpStream>(std::move(stream));
	}
}

void TcpListener::Stop() {
	const data_t stop = 0;
	// There is always room for the first byte, and one is enough.
	const auto written = ::write(impl->stop_writer->fd, &stop, 1);
	(void)written;
}

void TcpListener::Close() {
	impl->socket.reset();
}

} // namespace duckskein
} // namespace duckdb
