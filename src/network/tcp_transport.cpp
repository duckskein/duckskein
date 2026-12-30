#include "duckskein/network/tcp_transport.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace duckdb {
namespace duckskein {

namespace {

constexpr uint32_t FRAME_MAGIC = 0x4B534B44U; // "DKSK"
constexpr uint16_t FRAME_VERSION = 4;

// Larger payloads count towards the memory limit. The small messages that control a query must arrive even when there
// is no memory left, so that the query can end.
constexpr idx_t MAX_CONTROL_PAYLOAD_BYTES = 4096;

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
	~FileDescriptor() {
		if (fd >= 0) {
			::close(fd);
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

	sockaddr *Get() {
		return reinterpret_cast<sockaddr *>(&storage);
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
using SslContext = std::unique_ptr<SSL_CTX, SslDeleter>;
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

SslContext CreateSslContext(const TransportSettings &settings, bool is_server) {
	ERR_clear_error();
	SslContext context(SSL_CTX_new(is_server ? TLS_server_method() : TLS_client_method()));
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
	SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
#ifdef TLS1_3_VERSION
	if (is_server) {
		// Connections are reused via ConnectionPool rather than TLS session resumption; suppress post-handshake
		// NewSessionTicket records so idle TLS 1.3 sockets stay silent for non-blocking liveness checks.
		SSL_CTX_set_num_tickets(context.get(), 0);
	}
#endif
	return context;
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
	Impl(FileDescriptor socket_p, string peer_p) : socket(std::move(socket_p)), peer(std::move(peer_p)) {
	}

	[[noreturn]] void Fail(const string &reason) const {
		throw ConnectionException("the connection to " + peer + " failed: " + reason);
	}

	void Wait(short events, uint32_t timeout_ms) const {
		if (!WaitUntil(events, std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms))) {
			Fail(StringUtil::Format("no progress for %u ms", timeout_ms));
		}
	}

	// Returns false if nothing can be read or written until then.
	bool WaitUntil(short events, std::chrono::steady_clock::time_point end) const {
		pollfd entry {socket.fd, events, 0};
		int ready;
		do {
			const auto left = std::chrono::ceil<std::chrono::milliseconds>(end - std::chrono::steady_clock::now());
			ready = ::poll(&entry, 1, UnsafeNumericCast<int>(MaxValue<int64_t>(left.count(), 0)));
		} while (ready < 0 && errno == EINTR);
		if (ready < 0) {
			Fail(SystemError());
		}
		return ready > 0;
	}

	void StartTls(const SslContext &context) {
		ssl.reset(SSL_new(context.get()));
		const auto bio = BIO_new(SocketMethod());
		if (!ssl || !bio) {
			BIO_free(bio);
			Fail(TlsError());
		}
		BIO_set_data(bio, &socket);
		BIO_set_init(bio, 1);
		SSL_set_bio(ssl.get(), bio, bio);
	}

	// Nobody knows the peer yet. It must not occupy a thread by sending one byte after the other, so there is a limit
	// for the whole handshake.
	void Handshake(uint32_t timeout_ms, int (*function)(SSL *)) {
		const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		const auto wait = [&](short events) {
			if (!WaitUntil(events, end)) {
				Fail(StringUtil::Format("the TLS handshake did not finish within %u ms", timeout_ms));
			}
		};
		if (CallTls(function, wait) == 0) {
			Fail("it was closed during the TLS handshake");
		}
	}

	// Calls a function of OpenSSL that transfers bytes until it succeeds, and `wait` whenever the socket is not ready.
	// Returns its result, or 0 if either side has closed the connection.
	template <class FUNCTION, class WAIT>
	idx_t CallTls(const FUNCTION &function, const WAIT &wait) {
		while (true) {
			int result;
			int error;
			{
				std::lock_guard<std::mutex> guard(ssl_lock);
				ERR_clear_error();
				result = function(ssl.get());
				error = SSL_get_error(ssl.get(), result);
				if (closed) {
					return 0;
				}
				if (error != SSL_ERROR_NONE && error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE &&
				    error != SSL_ERROR_ZERO_RETURN) {
					Fail(TlsError());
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
	idx_t ReadSome(data_ptr_t target, idx_t bytes, uint32_t timeout_ms) {
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
		if (ssl) {
			return CallTls([&](SSL *connection) { return SSL_read(connection, target, limit); },
			               [&](short events) { Wait(events, timeout_ms); });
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
				Wait(POLLIN, timeout_ms);
			} else if (errno != EINTR) {
				Fail(SystemError());
			}
		}
	}

	idx_t WriteSome(const_data_ptr_t source, idx_t bytes, uint32_t timeout_ms) {
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
		if (ssl) {
			return CallTls([&](SSL *connection) { return SSL_write(connection, source, limit); },
			               [&](short events) { Wait(events, timeout_ms); });
		}
		while (true) {
			const auto count = ::send(socket.fd, source, limit, SEND_FLAGS);
			if (count > 0) {
				return UnsafeNumericCast<idx_t>(count);
			}
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				Wait(POLLOUT, timeout_ms);
			} else if (errno != EINTR) {
				Fail(SystemError());
			}
		}
	}

	// Returns false if the connection was closed before the first byte.
	bool Read(data_ptr_t target, idx_t bytes, uint32_t timeout_ms) {
		for (idx_t done = 0; done < bytes;) {
			const auto count = ReadSome(target + done, bytes - done, timeout_ms);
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
	const string peer;
	// Empty without TLS. OpenSSL does not support reading and writing at the same time.
	SslConnection ssl;
	std::mutex ssl_lock;
	// Whether this side has closed the stream (checked lock-free by IsIdleHealthy()).
	std::atomic<bool> closed {false};
};

TcpStream::TcpStream(unique_ptr<Impl> impl_p) : impl(std::move(impl_p)) {
}

TcpStream::~TcpStream() {
	Close();
}

unique_ptr<TcpStream> TcpStream::Connect(const Endpoint &endpoint, const TransportSettings &settings,
                                         uint32_t timeout_ms) {
	SslContext context;
	if (UsesTls(endpoint, settings)) {
		context = CreateSslContext(settings, /*is_server=*/false);
	}
	FileDescriptor socket(::socket(endpoint.is_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0));
	if (socket.fd < 0) {
		throw IOException("cannot create a socket: %s", SystemError());
	}
	ConfigureConnection(socket);
	SocketAddress address(endpoint);
	const auto connected = ::connect(socket.fd, address.Get(), address.size) == 0;
	const auto connect_error = connected ? 0 : errno;

	auto impl = make_uniq<Impl>(std::move(socket), endpoint.ToString());
	if (!connected) {
		int error = connect_error;
		if (error == EINPROGRESS) {
			impl->Wait(POLLOUT, timeout_ms);
			socklen_t size = sizeof(error);
			::getsockopt(impl->socket.fd, SOL_SOCKET, SO_ERROR, &error, &size);
		}
		if (error != 0) {
			impl->Fail(std::strerror(error));
		}
	}
	if (context) {
		impl->StartTls(context);
		// The certificate of the Worker must be for the address that we connect to.
		if (X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(impl->ssl.get()), endpoint.host.c_str()) != 1) {
			impl->Fail(TlsError());
		}
		impl->Handshake(timeout_ms, SSL_connect);
	}
	return make_uniq<TcpStream>(std::move(impl));
}

void TcpStream::AcceptTls(uint32_t timeout_ms) {
	if (impl->ssl) {
		impl->Handshake(timeout_ms, SSL_accept);
	}
}

// Header: magic (4 bytes), version (2), type (2), payload size (4), checksum of the payload (8), all little-endian.
void TcpStream::WriteFrame(uint16_t type, const_data_ptr_t payload, idx_t payload_bytes, uint32_t timeout_ms) {
	if (payload_bytes > MAX_FRAME_PAYLOAD_BYTES) {
		impl->Fail(StringUtil::Format("a message of %llu bytes is over the limit of %llu", payload_bytes,
		                              MAX_FRAME_PAYLOAD_BYTES));
	}
	// Small messages go out in one packet.
	data_t start[4096];
	Store<uint32_t>(FRAME_MAGIC, start);
	Store<uint16_t>(FRAME_VERSION, start + 4);
	Store<uint16_t>(type, start + 6);
	Store<uint32_t>(UnsafeNumericCast<uint32_t>(payload_bytes), start + 8);
	Store<uint64_t>(Checksum(payload, payload_bytes), start + 12);
	const auto copied = MinValue<idx_t>(payload_bytes, sizeof(start) - FRAME_HEADER_BYTES);
	if (copied > 0) {
		memcpy(start + FRAME_HEADER_BYTES, payload, copied);
	}
	impl->Write(start, FRAME_HEADER_BYTES + copied, timeout_ms);
	impl->Write(payload + copied, payload_bytes - copied, timeout_ms);
}

bool TcpStream::ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms) {
	data_t header[FRAME_HEADER_BYTES];
	if (!impl->Read(header, FRAME_HEADER_BYTES, timeout_ms)) {
		return false;
	}
	const idx_t payload_bytes = Load<uint32_t>(header + 8);
	if (Load<uint32_t>(header) != FRAME_MAGIC || Load<uint16_t>(header + 4) != FRAME_VERSION ||
	    payload_bytes > MAX_FRAME_PAYLOAD_BYTES) {
		impl->Fail("this is not a message of this version");
	}
	frame.type = Load<uint16_t>(header + 6);
	frame.payload.Reset();
	if (payload_bytes > 0) {
		auto &owner = payload_bytes <= MAX_CONTROL_PAYLOAD_BYTES ? Allocator::DefaultAllocator() : allocator;
		frame.payload = owner.Allocate(payload_bytes);
		if (!impl->Read(frame.payload.get(), payload_bytes, timeout_ms)) {
			impl->Fail("it ended in the middle of a message");
		}
	}
	if (Checksum(frame.payload.get(), payload_bytes) != Load<uint64_t>(header + 12)) {
		impl->Fail("a message was damaged on the way");
	}
	return true;
}

void TcpStream::Close() {
	if (impl->ssl) {
		// tells the peer that nothing is missing
		std::lock_guard<std::mutex> guard(impl->ssl_lock);
		if (!impl->closed.load(std::memory_order_relaxed) && SSL_is_init_finished(impl->ssl.get())) {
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
	const auto fail = [&]() {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "LISTEN_FAILED",
		                    "cannot listen on " + endpoint.ToString() + ": " + SystemError());
	};
	if (UsesTls(endpoint, settings)) {
		impl->ssl_context = CreateSslContext(settings, /*is_server=*/true);
	}
	int stop_pipe[2];
	if (::pipe(stop_pipe) != 0) {
		fail();
	}
	impl->stop_reader = make_uniq<FileDescriptor>(stop_pipe[0]);
	impl->stop_writer = make_uniq<FileDescriptor>(stop_pipe[1]);
	impl->stop_reader->SetNonBlocking();
	impl->stop_writer->SetNonBlocking();

	impl->socket = make_uniq<FileDescriptor>(::socket(endpoint.is_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0));
	const auto fd = impl->socket->fd;
	if (fd < 0) {
		fail();
	}
	const int on = 1;
	::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
	impl->socket->SetNonBlocking();
	SocketAddress address(endpoint);
	if (::bind(fd, address.Get(), address.size) != 0 || ::listen(fd, SOMAXCONN) != 0 ||
	    ::getsockname(fd, address.Get(), &address.size) != 0) {
		fail();
	}
	impl->endpoint = Endpoint::Parse(address.ToString());
}

TcpListener::~TcpListener() = default;

const Endpoint &TcpListener::BoundEndpoint() const {
	return impl->endpoint;
}

unique_ptr<TcpStream> TcpListener::Accept() {
	while (true) {
		pollfd entries[2] = {{impl->socket->fd, POLLIN, 0}, {impl->stop_reader->fd, POLLIN, 0}};
		if (::poll(entries, 2, -1) < 0 && errno != EINTR) {
			throw IOException("cannot wait for connections: %s", SystemError());
		}
		if (entries[1].revents) {
			return nullptr;
		}
		if (!entries[0].revents) {
			continue;
		}
		SocketAddress peer;
		FileDescriptor connection(::accept(impl->socket->fd, peer.Get(), &peer.size));
		if (connection.fd < 0) {
			if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
				throw IOException("cannot accept a connection: %s", SystemError());
			}
			// Whoever wanted to connect has given up.
			continue;
		}
		ConfigureConnection(connection);
		auto stream = make_uniq<TcpStream::Impl>(std::move(connection), peer.ToString());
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
