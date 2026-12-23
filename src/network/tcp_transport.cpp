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

using TimePoint = std::chrono::steady_clock::time_point;
constexpr TimePoint NO_DEADLINE = TimePoint::max();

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

	// Returns false if this side has closed the connection.
	bool Wait(short events, uint32_t timeout_ms, TimePoint deadline) const {
		while (true) {
			if (closed.load(std::memory_order_acquire)) {
				return false;
			}
			int wait_ms = UnsafeNumericCast<int>(timeout_ms);
			bool capped_by_deadline = false;
			if (deadline != NO_DEADLINE) {
				const auto now = std::chrono::steady_clock::now();
				if (now >= deadline) {
					Fail("the handshake timed out");
				}
				const auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
				if (left <= static_cast<int64_t>(wait_ms)) {
					wait_ms = UnsafeNumericCast<int>(MaxValue<int64_t>(left, 1));
					capped_by_deadline = true;
				}
			}
			pollfd entry {socket.fd, events, 0};
			const int ready = ::poll(&entry, 1, wait_ms);
			if (ready < 0) {
				if (errno == EINTR) {
					continue;
				}
				Fail(SystemError());
			}
			if (ready == 0) {
				if (capped_by_deadline) {
					if (std::chrono::steady_clock::now() < deadline) {
						continue;
					}
					Fail("the handshake timed out");
				}
				Fail(StringUtil::Format("no progress for %u ms", timeout_ms));
			}
			return !closed.load(std::memory_order_acquire);
		}
	}

	void StartTls(const SslContext &context) {
		ssl.reset(SSL_new(context.get()));
		rbio = BIO_new(BIO_s_mem());
		wbio = BIO_new(BIO_s_mem());
		if (!ssl || !rbio || !wbio) {
			BIO_free(rbio);
			BIO_free(wbio);
			rbio = nullptr;
			wbio = nullptr;
			Fail(TlsError());
		}
		// Empty rbio signals SSL_ERROR_WANT_READ rather than EOF.
		BIO_set_mem_eof_return(rbio, -1);
		SSL_set_bio(ssl.get(), rbio, wbio);
	}

	// Must hold `ssl_lock`.
	string DrainWbioLocked() const {
		const int pending = BIO_pending(wbio);
		if (pending <= 0) {
			return string();
		}
		string out(UnsafeNumericCast<size_t>(pending), '\0');
		const int read = BIO_read(wbio, &out[0], pending);
		out.resize(read > 0 ? UnsafeNumericCast<size_t>(read) : 0);
		return out;
	}

	// Returns 0 if either side has closed the connection.
	idx_t RecvRaw(data_ptr_t target, idx_t bytes, uint32_t timeout_ms, TimePoint deadline) const {
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
		while (true) {
			if (closed.load(std::memory_order_acquire)) {
				return 0;
			}
			const auto count = ::recv(socket.fd, target, limit, 0);
			if (count >= 0) {
				return UnsafeNumericCast<idx_t>(count);
			}
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				if (!Wait(POLLIN, timeout_ms, deadline)) {
					return 0;
				}
			} else if (errno != EINTR) {
				if (closed.load(std::memory_order_acquire)) {
					return 0;
				}
				Fail(SystemError());
			}
		}
	}

	void SendRaw(const_data_ptr_t source, idx_t bytes, uint32_t timeout_ms, TimePoint deadline) const {
		for (idx_t done = 0; done < bytes;) {
			if (closed.load(std::memory_order_acquire)) {
				Fail("it is closed");
			}
			const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes - done, NumericLimits<int>::Maximum()));
			const auto count = ::send(socket.fd, source + done, limit, SEND_FLAGS);
			if (count > 0) {
				done += UnsafeNumericCast<idx_t>(count);
			} else if (errno == EAGAIN || errno == EWOULDBLOCK) {
				if (!Wait(POLLOUT, timeout_ms, deadline)) {
					Fail("it is closed");
				}
			} else if (errno != EINTR) {
				Fail(SystemError());
			}
		}
	}

	// Lock order is always write_lock -> ssl_lock so encrypted records reach the socket in OpenSSL's exact order.
	void FlushWbio(uint32_t timeout_ms, TimePoint deadline) {
		std::lock_guard<std::mutex> write_guard(write_lock);
		string outgoing;
		{
			std::lock_guard<std::mutex> ssl_guard(ssl_lock);
			if (closed.load(std::memory_order_acquire)) {
				return;
			}
			outgoing = DrainWbioLocked();
		}
		if (!outgoing.empty()) {
			SendRaw(const_data_ptr_cast(outgoing.data()), outgoing.size(), timeout_ms, deadline);
		}
	}

	void RunHandshake(int (*step)(SSL *), uint32_t timeout_ms, TimePoint deadline) {
		data_t buffer[16384];
		while (true) {
			int result = 0;
			int error = SSL_ERROR_NONE;
			bool has_outgoing = false;
			string tls_error;
			{
				std::lock_guard<std::mutex> ssl_guard(ssl_lock);
				if (closed.load(std::memory_order_acquire)) {
					Fail("it is closed");
				}
				ERR_clear_error();
				result = step(ssl.get());
				error = SSL_get_error(ssl.get(), result);
				has_outgoing = BIO_pending(wbio) > 0;
				if (result != 1 && error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
					tls_error = TlsError();
				}
			}
			if (has_outgoing) {
				try {
					FlushWbio(timeout_ms, deadline);
				} catch (const std::exception &) {
					if (result == 1 || error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
						throw;
					}
				}
			}
			if (result == 1) {
				return;
			}
			if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
				Fail(tls_error.empty() ? "the TLS handshake did not finish" : tls_error);
			}
			if (error == SSL_ERROR_WANT_READ) {
				const auto got = RecvRaw(buffer, sizeof(buffer), timeout_ms, deadline);
				if (got == 0) {
					Fail("the TLS handshake did not finish");
				}
				std::lock_guard<std::mutex> ssl_guard(ssl_lock);
				BIO_write(rbio, buffer, UnsafeNumericCast<int>(got));
			}
		}
	}

	// Returns 0 if the connection is closed.
	idx_t ReadSome(data_ptr_t target, idx_t bytes, uint32_t timeout_ms, TimePoint deadline) {
		if (!ssl) {
			return RecvRaw(target, bytes, timeout_ms, deadline);
		}
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, NumericLimits<int>::Maximum()));
		data_t raw[16384];
		while (true) {
			int result = 0;
			int error = SSL_ERROR_NONE;
			bool has_outgoing = false;
			string tls_error;
			{
				std::lock_guard<std::mutex> ssl_guard(ssl_lock);
				if (closed.load(std::memory_order_acquire)) {
					return 0;
				}
				ERR_clear_error();
				result = SSL_read(ssl.get(), target, limit);
				error = SSL_get_error(ssl.get(), result);
				has_outgoing = BIO_pending(wbio) > 0;
				if (error != SSL_ERROR_NONE && error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE &&
				    error != SSL_ERROR_ZERO_RETURN) {
					tls_error = TlsError();
				}
			}
			if (has_outgoing) {
				try {
					FlushWbio(timeout_ms, deadline);
				} catch (const std::exception &) {
					if (error == SSL_ERROR_NONE || error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
						throw;
					}
				}
			}
			if (error == SSL_ERROR_NONE) {
				return UnsafeNumericCast<idx_t>(result);
			}
			if (error == SSL_ERROR_ZERO_RETURN) {
				return 0;
			}
			if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
				Fail(tls_error);
			}
			if (error == SSL_ERROR_WANT_READ) {
				const auto got = RecvRaw(raw, sizeof(raw), timeout_ms, deadline);
				if (got == 0) {
					return 0;
				}
				std::lock_guard<std::mutex> ssl_guard(ssl_lock);
				BIO_write(rbio, raw, UnsafeNumericCast<int>(got));
			}
		}
	}

	idx_t WriteSome(const_data_ptr_t source, idx_t bytes, uint32_t timeout_ms, TimePoint deadline) {
		if (!ssl) {
			SendRaw(source, bytes, timeout_ms, deadline);
			return bytes;
		}
		// Encrypt in bounded chunks so wbio stays small while socket backpressure applies cleanly.
		constexpr idx_t TLS_CHUNK_BYTES = 65536;
		const auto limit = UnsafeNumericCast<int>(MinValue<idx_t>(bytes, TLS_CHUNK_BYTES));
		std::lock_guard<std::mutex> write_guard(write_lock);
		int result = 0;
		string outgoing;
		{
			std::lock_guard<std::mutex> ssl_guard(ssl_lock);
			if (closed.load(std::memory_order_acquire)) {
				return 0;
			}
			ERR_clear_error();
			result = SSL_write(ssl.get(), source, limit);
			const int error = SSL_get_error(ssl.get(), result);
			if (error != SSL_ERROR_NONE) {
				Fail(TlsError());
			}
			outgoing = DrainWbioLocked();
		}
		if (!outgoing.empty()) {
			SendRaw(const_data_ptr_cast(outgoing.data()), outgoing.size(), timeout_ms, deadline);
		}
		return UnsafeNumericCast<idx_t>(result);
	}

	// Returns false if the connection was closed before the first byte.
	bool Read(data_ptr_t target, idx_t bytes, uint32_t timeout_ms, TimePoint deadline) {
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

	void Write(const_data_ptr_t source, idx_t bytes, uint32_t timeout_ms, TimePoint deadline) {
		for (idx_t done = 0; done < bytes;) {
			const auto count = WriteSome(source + done, bytes - done, timeout_ms, deadline);
			if (count == 0) {
				Fail("it is closed");
			}
			done += count;
		}
	}

	const FileDescriptor socket;
	const string peer;
	// Empty without TLS. Memory BIOs decouple OpenSSL record processing from socket I/O so full-duplex threads never
	// violate OpenSSL's WANT_WRITE retry contract.
	SslConnection ssl;
	BIO *rbio = nullptr;
	BIO *wbio = nullptr;
	std::mutex write_lock;
	std::mutex ssl_lock;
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

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	auto impl = make_uniq<Impl>(std::move(socket), endpoint.ToString());
	if (!connected) {
		int error = connect_error;
		if (error == EINPROGRESS) {
			if (!impl->Wait(POLLOUT, timeout_ms, deadline)) {
				impl->Fail("it is closed");
			}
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
		impl->RunHandshake(SSL_connect, timeout_ms, deadline);
	}
	return make_uniq<TcpStream>(std::move(impl));
}

void TcpStream::AcceptTls(uint32_t timeout_ms) {
	AcceptTls(std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms));
}

void TcpStream::AcceptTls(std::chrono::steady_clock::time_point deadline) {
	if (impl->ssl) {
		impl->RunHandshake(SSL_accept, CONNECT_TIMEOUT_MS, deadline);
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
	impl->Write(start, FRAME_HEADER_BYTES + copied, timeout_ms, NO_DEADLINE);
	impl->Write(payload + copied, payload_bytes - copied, timeout_ms, NO_DEADLINE);
}

bool TcpStream::ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms) {
	return ReadFrame(allocator, frame, timeout_ms, NO_DEADLINE);
}

bool TcpStream::ReadFrame(Allocator &allocator, Frame &frame, uint32_t timeout_ms,
                          std::chrono::steady_clock::time_point deadline) {
	data_t header[FRAME_HEADER_BYTES];
	if (!impl->Read(header, FRAME_HEADER_BYTES, timeout_ms, deadline)) {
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
		if (!impl->Read(frame.payload.get(), payload_bytes, timeout_ms, deadline)) {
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
		// Try to send close_notify without blocking on an active writer; lock order remains write_lock -> ssl_lock.
		std::unique_lock<std::mutex> write_guard(impl->write_lock, std::try_to_lock);
		string outgoing;
		{
			std::lock_guard<std::mutex> ssl_guard(impl->ssl_lock);
			if (!impl->closed.exchange(true, std::memory_order_acq_rel) && SSL_is_init_finished(impl->ssl.get())) {
				SSL_shutdown(impl->ssl.get());
				if (write_guard.owns_lock()) {
					outgoing = impl->DrainWbioLocked();
				}
			}
		}
		if (!outgoing.empty()) {
			const auto sent = ::send(impl->socket.fd, outgoing.data(), outgoing.size(), SEND_FLAGS);
			(void)sent;
		}
	} else {
		impl->closed.store(true, std::memory_order_release);
	}
	// This wakes the other threads. The descriptor stays reserved until none of them can use it any more.
	::shutdown(impl->socket.fd, SHUT_RDWR);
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

} // namespace duckskein
} // namespace duckdb
