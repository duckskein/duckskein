#include "test_certificates.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckskein/execution/worker_connection.hpp"
#include "duckskein/network/endpoint.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <future>
#include <netinet/in.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

constexpr uint32_t TIMEOUT_MS = 10000;

string ErrorOf(const std::function<void()> &function) {
	try {
		function();
	} catch (const std::exception &ex) {
		return ErrorData(ex).RawMessage();
	}
	return string();
}

void RequireError(const std::function<void()> &function, const string &expected) {
	const auto error = ErrorOf(function);
	INFO(error);
	REQUIRE(StringUtil::Contains(error, expected));
}

// Both ends of a connection within this process
struct TestConnection {
	explicit TestConnection(const TransportSettings &settings = TransportSettings(),
	                        const string &address = "127.0.0.1:0")
	    : TestConnection(settings, settings, address) {
	}
	TestConnection(const TransportSettings &server_settings, const TransportSettings &client_settings,
	               const string &address = "127.0.0.1:0")
	    : listener(Endpoint::Parse(address), server_settings) {
		auto accepted = std::async(std::launch::async, [&]() {
			auto stream = listener.Accept();
			server_error = ErrorOf([&]() { stream->AcceptTls(TIMEOUT_MS); });
			return stream;
		});
		client_error = ErrorOf([&]() {
			client = TcpStream::Connect(listener.BoundEndpoint(), client_settings, TIMEOUT_MS);
			if (client_settings.tls_cert_path.empty() || server_settings.tls_cert_path.empty()) {
				return;
			}
			// The client only learns that the server has refused its certificate when it reads.
			client->WriteFrame(1, nullptr, 0, TIMEOUT_MS);
		});
		server = accepted.get();
	}

	TcpListener listener;
	unique_ptr<TcpStream> client;
	unique_ptr<TcpStream> server;
	string client_error;
	string server_error;
};

void SendText(TcpStream &stream, uint16_t type, const string &text) {
	stream.WriteFrame(type, const_data_ptr_cast(text.data()), text.size(), TIMEOUT_MS);
}

Frame Receive(TcpStream &stream) {
	Frame frame;
	REQUIRE(stream.ReadFrame(Allocator::DefaultAllocator(), frame, TIMEOUT_MS));
	return frame;
}

string Text(const AllocatedData &data) {
	return string(const_char_ptr_cast(data.get()), data.GetSize());
}

shared_ptr<const MemoryStream> Message(const string &text) {
	auto stream = make_shared_ptr<MemoryStream>();
	stream->WriteData(const_data_ptr_cast(text.data()), text.size());
	return stream;
}

// Sends bytes that are not necessarily a message.
class RawClient {
public:
	explicit RawClient(const Endpoint &endpoint) : fd(::socket(AF_INET, SOCK_STREAM, 0)) {
		sockaddr_in address {};
		address.sin_family = AF_INET;
		address.sin_port = htons(endpoint.port);
		::inet_pton(AF_INET, endpoint.host.c_str(), &address.sin_addr);
		REQUIRE(::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0);
	}
	~RawClient() {
		::close(fd);
	}
	// Several threads must not use the assertions of Catch at the same time, so this throws.
	void Send(const string &bytes) const {
		if (::send(fd, bytes.data(), bytes.size(), 0) != static_cast<ssize_t>(bytes.size())) {
			throw IOException("the client could not send its bytes");
		}
	}
	void Finish() const {
		::shutdown(fd, SHUT_WR);
	}
	// Whether the other side sends something or closes the connection within this time
	bool HasReply(int timeout_ms) const {
		pollfd entry {fd, POLLIN, 0};
		return ::poll(&entry, 1, timeout_ms) > 0;
	}

private:
	const int fd;
};

} // namespace

TEST_CASE("Endpoints are literal addresses with one spelling", "[network]") {
	REQUIRE(Endpoint::Parse("127.0.0.1:7400").ToString() == "127.0.0.1:7400");
	REQUIRE(Endpoint::Parse("[0:0::0:1]:0").ToString() == "[::1]:0");
	REQUIRE(Endpoint::Parse("[2001:DB8::5]:65535").ToString() == "[2001:db8::5]:65535");
	REQUIRE(Endpoint::Parse("[::ffff:192.0.2.1]:80").ToString() == "192.0.2.1:80");

	REQUIRE(Endpoint::Parse("127.5.0.1:1").IsLoopback());
	REQUIRE(Endpoint::Parse("[::1]:1").IsLoopback());
	REQUIRE(Endpoint::Parse("[::ffff:127.0.0.1]:1").IsLoopback());
	REQUIRE_FALSE(Endpoint::Parse("192.0.2.1:1").IsLoopback());
	REQUIRE_FALSE(Endpoint::Parse("[2001:db8::1]:1").IsLoopback());

	REQUIRE(Endpoint::Parse("localhost:7400").ToString() == "localhost:7400");
	REQUIRE(Endpoint::Parse("localhost:7400").IsDnsHostname());
	REQUIRE(Endpoint::Parse("localhost:7400").IsLoopback());

	for (const string text :
	     {"", "127.0.0.1", "127.0.0.1:", "127.0.0.1:65536", "127.0.0.1:-1", "127.0.0.1:x", ":80", "127.0.0.1.:7400",
	      "::1:7400", "[::1]", "[]:1", "[127.0.0.1]:1", "0.0.0.0:7400", "[::]:7400", "[::ffff:0.0.0.0]:7400"}) {
		INFO(text);
		RequireError([&]() { Endpoint::Parse(text); }, "INVALID_ENDPOINT");
	}
}

TEST_CASE("Connections that leave the machine need TLS", "[network]") {
	const auto remote = Endpoint::Parse("192.0.2.1:7400");
	const auto local = Endpoint::Parse("127.0.0.1:7400");
	TransportSettings settings;
	REQUIRE_FALSE(UsesTls(local, settings));
	RequireError([&]() { UsesTls(remote, settings); }, "MTLS_REQUIRED_FOR_NON_LOOPBACK");
	settings.insecure_plaintext = true;
	REQUIRE_FALSE(UsesTls(remote, settings));

	settings.tls_cert_path = "cert";
	RequireError([&]() { UsesTls(local, settings); }, "INCOMPLETE_TLS_CONFIG");
	settings.tls_key_path = "key";
	RequireError([&]() { UsesTls(local, settings); }, "INCOMPLETE_TLS_CONFIG");
	settings.tls_ca_path = "ca";
	REQUIRE(UsesTls(local, settings));
	REQUIRE(UsesTls(remote, settings));
	RequireError([&]() { TcpListener listener(local, settings); }, "INVALID_TLS_CONFIG");
	RequireError([&]() { TcpStream::Connect(local, settings); }, "INVALID_TLS_CONFIG");
}

TEST_CASE("Connections transfer messages of all sizes in both directions", "[network]") {
	TestCertificates certificates;
	const auto check = [](TestConnection connection) {
		REQUIRE(connection.client_error.empty());
		REQUIRE(connection.server_error.empty());
		// Sizes around the part of a message that is sent together with its header, and more than a socket buffers
		for (const idx_t size : {0, 1, 4075, 4076, 4077, 4096, 4097, 100000, 20000000}) {
			const string text(size, 'x');
			auto sent = std::async(std::launch::async, [&]() { SendText(*connection.client, 7, text); });
			SendText(*connection.server, 9, "reply");
			auto frame = Receive(*connection.server);
			if (frame.type == 1) {
				frame = Receive(*connection.server);
			}
			sent.get();
			REQUIRE(frame.type == 7);
			REQUIRE(Text(frame.payload) == text);
			frame = Receive(*connection.client);
			REQUIRE(frame.type == 9);
			REQUIRE(Text(frame.payload) == "reply");
		}
		Frame frame;
		connection.client->Close();
		REQUIRE_FALSE(connection.server->ReadFrame(Allocator::DefaultAllocator(), frame, TIMEOUT_MS));
	};
	SECTION("IPv4") {
		check(TestConnection());
	}
	SECTION("IPv6") {
		check(TestConnection(TransportSettings(), "[::1]:0"));
	}
	SECTION("SSL routines") {
		check(TestConnection(certificates.Node()));
	}
}

TEST_CASE("Nodes only talk to nodes that their authority has certified", "[network]") {
	TestCertificates certificates;
	TestCertificates others;
	SECTION("the client does not trust the server") {
		TestConnection connection(certificates.Node(), others.Node());
		REQUIRE(StringUtil::Contains(connection.client_error, "SSL routines"));
		REQUIRE(StringUtil::Contains(connection.server_error, "SSL routines"));
	}
	SECTION("the server does not trust the client") {
		auto intruder = others.Node();
		intruder.tls_ca_path = certificates.Node().tls_ca_path;
		TestConnection connection(certificates.Node(), intruder);
		REQUIRE(StringUtil::Contains(connection.server_error, "SSL routines"));
	}
	SECTION("the certificate is for another address") {
		TestCertificates elsewhere("192.0.2.1");
		TestConnection connection(elsewhere.Node());
		REQUIRE(StringUtil::Contains(connection.client_error, "SSL routines"));
	}
	SECTION("the key does not fit the certificate") {
		auto mixed = certificates.Node();
		mixed.tls_key_path = others.Node().tls_key_path;
		RequireError([&]() { TcpListener listener(Endpoint::Parse("127.0.0.1:0"), mixed); }, "key");
	}
	SECTION("the client does not use TLS") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), certificates.Node());
		RawClient client(listener.BoundEndpoint());
		client.Send(string(100, 'x'));
		const auto server = listener.Accept();
		RequireError([&]() { server->AcceptTls(TIMEOUT_MS); }, "SSL routines");
	}
	SECTION("the client closes before the TLS handshake finishes") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), certificates.Node());
		RawClient client(listener.BoundEndpoint());
		client.Finish();
		const auto server = listener.Accept();
		RequireError([&]() { server->AcceptTls(TIMEOUT_MS); }, "the connection was closed");
	}
	SECTION("the client says nothing") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), certificates.Node());
		RawClient client(listener.BoundEndpoint());
		const auto server = listener.Accept();
		RequireError([&]() { server->AcceptTls(50); }, "the TLS handshake did not finish within 50 ms");
	}
	SECTION("the client always sends a little") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), certificates.Node());
		RawClient client(listener.BoundEndpoint());
		const auto server = listener.Accept();
		std::atomic<bool> finished {false};
		auto sender = std::async(std::launch::async, [&]() {
			// the header of a TLS record of 16 KB, and then far fewer bytes than that until the server gives up
			client.Send(string("\x16\x03\x01\x40\x00", 5));
			while (!finished && !client.HasReply(1)) {
				client.Send("x");
			}
		});
		RequireError([&]() { server->AcceptTls(100); }, "the TLS handshake did not finish within 100 ms");
		finished = true;
		sender.get();
	}
}

TEST_CASE("Full-duplex TLS links handle concurrent writes and closes without corrupting state", "[network]") {
	TestCertificates certificates;
	auto &allocator = Allocator::DefaultAllocator();
	for (idx_t iteration = 0; iteration < 10; iteration++) {
		TestConnection connection(certificates.Node());
		REQUIRE(connection.client_error.empty());
		REQUIRE(connection.server_error.empty());
		// Drain the initial handshake probe frame sent by TestConnection.
		REQUIRE(Receive(*connection.server).type == 1);

		Link left(allocator, TIMEOUT_MS);
		Link right(allocator, TIMEOUT_MS);
		constexpr idx_t CHUNKS = 32;
		const string payload(65536, 'a');
		for (idx_t i = 0; i < CHUNKS; i++) {
			left.Send(MessageType::EXCHANGE_ROWS, Message(payload));
			right.Send(MessageType::EXCHANGE_ROWS, Message(payload));
		}
		std::atomic<idx_t> left_received {0};
		std::atomic<idx_t> right_received {0};
		std::atomic<bool> payloads_are_complete {true};
		const bool cancel_early = (iteration % 2 == 1);
		auto left_task = std::async(std::launch::async, [&]() {
			return ErrorOf([&]() {
				left.Run(std::move(connection.client), [&](MessageType, AllocatedData data) {
					if (data.GetSize() != payload.size()) {
						payloads_are_complete = false;
					}
					const auto count = ++left_received;
					if (cancel_early && count == 4) {
						left.Close();
					} else if (!cancel_early && count == CHUNKS && right_received.load() == CHUNKS) {
						left.Close();
					}
				});
			});
		});
		auto right_task = std::async(std::launch::async, [&]() {
			return ErrorOf([&]() {
				right.Run(std::move(connection.server), [&](MessageType, AllocatedData data) {
					if (data.GetSize() != payload.size()) {
						payloads_are_complete = false;
					}
					const auto count = ++right_received;
					if (!cancel_early && count == CHUNKS && left_received.load() == CHUNKS) {
						right.Close();
					}
				});
			});
		});
		const auto left_error = left_task.get();
		const auto right_error = right_task.get();
		REQUIRE(payloads_are_complete);
		if (!cancel_early) {
			REQUIRE(left_error.empty());
			REQUIRE(right_error.empty());
			REQUIRE(left_received == CHUNKS);
			REQUIRE(right_received == CHUNKS);
		}
	}
}

TEST_CASE("Connections report what is wrong", "[network]") {
	TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	Frame frame;
	const auto read = [&](TcpStream &stream, uint32_t timeout_ms = TIMEOUT_MS) {
		return stream.ReadFrame(Allocator::DefaultAllocator(), frame, timeout_ms);
	};
	// A valid v5 28-byte header message with the payload "abc", to change
	const string payload = "abc";
	string valid("DKSK\x05\0\x07\0\x03\0\0\0", 12);
	const uint64_t checksum = Checksum(const_data_ptr_cast(payload.data()), payload.size());
	const uint64_t stream_id = 42;
	valid += string(const_char_ptr_cast(&checksum), sizeof(checksum)) +
	         string(const_char_ptr_cast(&stream_id), sizeof(stream_id)) + payload;

	SECTION("the bytes of a message") {
		RawClient client(listener.BoundEndpoint());
		const auto server = listener.Accept();
		client.Send(valid);
		REQUIRE(read(*server));
		REQUIRE(frame.type == 7);
		REQUIRE(frame.stream_id == 42);
		REQUIRE(Text(frame.payload) == payload);
		client.Finish();
		REQUIRE_FALSE(read(*server));
	}
	SECTION("damaged messages") {
		// one byte of each: the magic number, the version, the size, the checksum, the payload
		for (const idx_t position : {0, 4, 11, 12, 28}) {
			auto damaged = valid;
			damaged[position] = static_cast<char>(damaged[position] ^ 0x41);
			RawClient client(listener.BoundEndpoint());
			const auto server = listener.Accept();
			client.Send(damaged);
			INFO(position);
			RequireError([&]() { read(*server); },
			             position < 12 ? "not a message of this version" : "damaged on the way");
		}
	}
	SECTION("incomplete messages") {
		for (const idx_t size : {1, 27, 28, 30}) {
			RawClient client(listener.BoundEndpoint());
			const auto server = listener.Accept();
			client.Send(valid.substr(0, size));
			client.Finish();
			INFO(size);
			RequireError([&]() { read(*server); }, "it ended in the middle of a message");
		}
	}
	SECTION("silence") {
		RawClient client(listener.BoundEndpoint());
		const auto server = listener.Accept();
		RequireError([&]() { read(*server, 1); }, "no progress for");
	}
	SECTION("a peer that does not read") {
		RawClient client(listener.BoundEndpoint());
		const auto server = listener.Accept();
		const string text(50000000, 'x');
		RequireError([&]() { server->WriteFrame(1, const_data_ptr_cast(text.data()), text.size(), 1); },
		             "no progress for");
	}
	SECTION("a message over the limit") {
		RawClient client(listener.BoundEndpoint());
		const auto server = listener.Accept();
		const data_t byte = 0;
		RequireError([&]() { server->WriteFrame(1, &byte, TcpStream::MAX_FRAME_PAYLOAD_BYTES + 1, TIMEOUT_MS); },
		             "over the limit");
	}
	SECTION("nobody listens") {
		const auto endpoint = listener.BoundEndpoint();
		RequireError([&]() { TcpListener second(endpoint, TransportSettings()); }, "LISTEN_FAILED");
		const auto unused = [&]() {
			TcpListener other(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			return other.BoundEndpoint();
		}();
		RequireError([&]() { TcpStream::Connect(unused, TransportSettings()); }, "refused");
	}
}

TEST_CASE("Closing a connection or a listener wakes the threads that use it", "[network]") {
	TestCertificates certificates;
	SECTION("a reader") {
		for (const auto &settings : {TransportSettings(), certificates.Node()}) {
			TestConnection connection(settings);
			if (!settings.tls_cert_path.empty()) {
				REQUIRE(Receive(*connection.server).type == 1);
			}
			auto reader = std::async(std::launch::async, [&]() {
				Frame frame;
				return connection.server->ReadFrame(Allocator::DefaultAllocator(), frame, TIMEOUT_MS);
			});
			connection.server->Close();
			REQUIRE_FALSE(reader.get());
			REQUIRE_FALSE(ErrorOf([&]() { SendText(*connection.server, 1, "x"); }).empty());
		}
	}
	SECTION("a writer") {
		for (const auto &settings : {TransportSettings(), certificates.Node()}) {
			TestConnection connection(settings);
			connection.client.reset();
			// The first messages may still fit into the buffers. An error follows, and no signal ends the process.
			REQUIRE_FALSE(ErrorOf([&]() {
				              while (true) {
					              SendText(*connection.server, 1, string(100000, 'x'));
				              }
			              }).empty());
		}
	}
	SECTION("a listener") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto accepted = std::async(std::launch::async, [&]() { return listener.Accept(); });
		listener.Stop();
		REQUIRE(accepted.get() == nullptr);
		REQUIRE(listener.Accept() == nullptr);
	}
}

TEST_CASE("Links carry messages until one side closes them", "[network]") {
	auto &allocator = Allocator::DefaultAllocator();
	TestConnection connection;
	SECTION("messages arrive in order, also those that were sent before there was a connection") {
		Link left(allocator);
		Link right(allocator);
		constexpr idx_t COUNT = 1000;
		for (idx_t i = 0; i < COUNT; i++) {
			left.Send(MessageType::EXCHANGE_ROWS, Message(to_string(i)));
		}
		left.Send(MessageType::EXCHANGE_END);
		vector<string> received;
		auto other_side = std::async(std::launch::async, [&]() {
			left.Run(std::move(connection.client), [&](MessageType type, AllocatedData) {
				if (type == MessageType::EXCHANGE_CLOSE) {
					left.Close();
				}
			});
		});
		right.Run(std::move(connection.server), [&](MessageType type, AllocatedData payload) {
			if (type == MessageType::EXCHANGE_END) {
				right.Send(MessageType::EXCHANGE_CLOSE);
			} else {
				REQUIRE(type == MessageType::EXCHANGE_ROWS);
				received.push_back(Text(payload));
			}
		});
		other_side.get();
		REQUIRE(received.size() == COUNT);
		for (idx_t i = 0; i < COUNT; i++) {
			REQUIRE(received[i] == to_string(i));
		}
		// Nothing happens any more.
		left.Send(MessageType::EXCHANGE_END);
		left.Run(nullptr, nullptr);
	}
	SECTION("a link without messages stays alive") {
		constexpr uint32_t SHORT_TIMEOUT_MS = 200;
		Link left(allocator, SHORT_TIMEOUT_MS);
		auto left_side = std::async(
		    std::launch::async, [&]() { left.Run(std::move(connection.client), [](MessageType, AllocatedData) {}); });
		// Reads the heartbeats, which come more often than the timeout.
		Frame frame;
		for (idx_t i = 0; i < 10; i++) {
			REQUIRE(connection.server->ReadFrame(allocator, frame, SHORT_TIMEOUT_MS));
			REQUIRE(frame.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
			connection.server->WriteFrame(frame.type, nullptr, 0, TIMEOUT_MS);
		}
		left.Close();
		left_side.get();
	}
	SECTION("a silent peer is lost") {
		Link left(allocator, 50);
		RequireError([&]() { left.Run(std::move(connection.client), [](MessageType, AllocatedData) {}); },
		             "no progress for");
	}
	SECTION("a peer that lives but does not read is lost") {
		constexpr uint32_t SHORT_TIMEOUT_MS = 300;
		Link left(allocator, SHORT_TIMEOUT_MS);
		// more than the buffers of the operating system hold
		for (idx_t i = 0; i < 64; i++) {
			left.Send(MessageType::EXCHANGE_ROWS, Message(string(1024 * 1024, 'x')));
		}
		auto alive = std::async(std::launch::async, [&]() {
			ErrorOf([&]() {
				while (true) {
					connection.server->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), nullptr, 0,
					                              TIMEOUT_MS);
				}
			});
		});
		RequireError([&]() { left.Run(std::move(connection.client), [](MessageType, AllocatedData) {}); },
		             "no progress for");
		alive.get();
	}
	SECTION("an error of the handler can still be reported") {
		Link left(allocator);
		SendText(*connection.server, 1, "x");
		RequireError(
		    [&]() {
			    left.Run(std::move(connection.client),
			             [](MessageType, AllocatedData) { throw IOException("handler"); });
		    },
		    "handler");
		left.Send(MessageType::QUERY_FAILED);
		REQUIRE(Receive(*connection.server).type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
		left.Close();
		Frame frame;
		REQUIRE_FALSE(connection.server->ReadFrame(allocator, frame, TIMEOUT_MS));
	}
	SECTION("small messages arrive although there is no memory for rows") {
		Allocator full([](PrivateAllocatorData *, idx_t) -> data_ptr_t { throw OutOfMemoryException("full"); },
		               [](PrivateAllocatorData *, data_ptr_t, idx_t) {}, Allocator::DefaultReallocate, nullptr);
		Link left(full);
		SendText(*connection.server, static_cast<uint16_t>(MessageType::STOP_QUERY), "x");
		SendText(*connection.server, static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), string(5000, 'x'));
		vector<MessageType> received;
		string error;
		try {
			left.Run(std::move(connection.client), [&](MessageType type, AllocatedData) { received.push_back(type); });
		} catch (const std::exception &ex) {
			error = ErrorData(ex).Message();
		}
		REQUIRE(received == vector<MessageType> {MessageType::STOP_QUERY});
		REQUIRE(StringUtil::StartsWith(error, "Out of Memory Error"));
	}
}

TEST_CASE("A message that is too large fails its sender, not the connection (DSK-EXCHANGE-017)", "[network]") {
	Link link(Allocator::DefaultAllocator());
	data_t byte = 0;
	// Nobody reads the bytes that this stream does not have.
	auto message = make_shared_ptr<MemoryStream>(&byte, TcpStream::MAX_FRAME_PAYLOAD_BYTES + 1);
	message->SetPosition(TcpStream::MAX_FRAME_PAYLOAD_BYTES);
	REQUIRE_NOTHROW(link.Send(MessageType::EXCHANGE_ROWS, message));
	message->SetPosition(TcpStream::MAX_FRAME_PAYLOAD_BYTES + 1);
	RequireError([&]() { link.Send(MessageType::EXCHANGE_ROWS, message); }, "MESSAGE_TOO_LARGE");
}

TEST_CASE("A Worker is lost however its connection breaks (DSK-FAIL-007, DSK-FAIL-008)", "[network]") {
	TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	RawClient worker(listener.BoundEndpoint());
	Link link(Allocator::DefaultAllocator(), /*timeout_ms=*/200);
	const auto run = [&]() {
		return RunWorkerLink(link, listener.Accept(), "the peer",
		                     [](MessageType, AllocatedData) { throw IOException("handler"); })
		    .Message();
	};
	string expected = "DuckSkein WORKER_LOST: ";
	bool expect_peer_name = true;
	SECTION("closed between two messages") {
		worker.Finish();
		expected += "the Worker the peer has closed the connection";
	}
	SECTION("closed within a message") {
		worker.Send("DKSK");
		worker.Finish();
		expected += "the connection to the peer failed";
	}
	SECTION("silent") {
		expected += "the connection to the peer failed";
	}
	SECTION("damaged") {
		worker.Send(string(100, 'x'));
		expected += "the connection to the peer failed";
	}
	SECTION("dialed endpoint already present is not duplicated") {
		auto dialed = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings(), TIMEOUT_MS);
		Link dialed_link(Allocator::DefaultAllocator(), /*timeout_ms=*/200);
		const string ep = listener.BoundEndpoint().ToString();
		const auto dialed_error =
		    RunWorkerLink(dialed_link, std::move(dialed), ep, [](MessageType, AllocatedData) {}).Message();
		REQUIRE(StringUtil::Contains(dialed_error, "DuckSkein WORKER_LOST: the connection to " + ep + " failed:"));
		REQUIRE(!StringUtil::Contains(dialed_error, "failed (the connection to"));
		worker.Finish();
		expected += "the Worker the peer has closed the connection";
	}
	SECTION("an error of this process is reported as it is") {
		auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings(), TIMEOUT_MS);
		listener.Accept();
		SendText(*client, 1, "x");
		expected = "IO Error: handler";
		expect_peer_name = false;
	}
	const auto error = run();
	INFO(error);
	REQUIRE(StringUtil::Contains(error, expected));
	if (expect_peer_name) {
		REQUIRE(StringUtil::Contains(error, "the peer"));
	}
}

TEST_CASE("A listener goes on after there was no file descriptor for a connection", "[network]") {
	TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	const RawClient client(listener.BoundEndpoint());
	rlimit limit {};
	REQUIRE(::getrlimit(RLIMIT_NOFILE, &limit) == 0);
	const int next = ::dup(0);
	::close(next);
	auto exhausted = limit;
	exhausted.rlim_cur = static_cast<rlim_t>(next);
	REQUIRE(::setrlimit(RLIMIT_NOFILE, &exhausted) == 0);
	const auto error = ErrorOf([&]() { listener.Accept(); });
	REQUIRE(::setrlimit(RLIMIT_NOFILE, &limit) == 0);
	REQUIRE(StringUtil::Contains(error, "cannot accept a connection"));
	// Some systems have dropped the first connection.
	const RawClient second(listener.BoundEndpoint());
	REQUIRE(listener.Accept());
}

TEST_CASE("Link Flush waits for in-flight writes to settle on concurrent Close (link delivery)", "[network]") {
	auto wait_until = [](const std::function<bool()> &condition) {
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
		while (!condition()) {
			if (std::chrono::steady_clock::now() >= deadline) {
				FAIL("timed out waiting for Link state");
			}
			std::this_thread::yield();
		}
	};

	class SmallRcvBufPeer {
	public:
		explicit SmallRcvBufPeer(const Endpoint &endpoint) : fd(::socket(AF_INET, SOCK_STREAM, 0)) {
			REQUIRE(fd >= 0);
			const int small_rcvbuf = 4096;
			REQUIRE(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small_rcvbuf, sizeof(small_rcvbuf)) == 0);
			sockaddr_in address {};
			address.sin_family = AF_INET;
			address.sin_port = htons(endpoint.port);
			REQUIRE(::inet_pton(AF_INET, endpoint.host.c_str(), &address.sin_addr) == 1);
			if (::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0) {
				REQUIRE(errno == EINTR);
				pollfd entry {fd, POLLOUT, 0};
				int ready;
				do {
					ready = ::poll(&entry, 1, static_cast<int>(TIMEOUT_MS));
				} while (ready < 0 && errno == EINTR);
				REQUIRE(ready > 0);
			}
		}
		~SmallRcvBufPeer() {
			Close();
		}
		void Close() {
			if (fd >= 0) {
				::close(fd);
				fd = -1;
			}
		}
		idx_t DrainToEof() const {
			data_t buf[4096];
			idx_t total = 0;
			while (true) {
				pollfd entry {fd, POLLIN, 0};
				int ready;
				do {
					ready = ::poll(&entry, 1, static_cast<int>(TIMEOUT_MS));
				} while (ready < 0 && errno == EINTR);
				if (ready <= 0) {
					break;
				}
				const auto got = ::recv(fd, buf, sizeof(buf), 0);
				if (got > 0) {
					total += UnsafeNumericCast<idx_t>(got);
				} else if (got < 0 && errno == EINTR) {
					continue;
				} else {
					break;
				}
			}
			return total;
		}

	private:
		int fd = -1;
	};

	auto &allocator = Allocator::DefaultAllocator();

	SECTION("Flush does not return while an in-flight WriteFrame is still active after Close") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		SmallRcvBufPeer peer(listener.BoundEndpoint());
		auto server = listener.Accept();
		REQUIRE(server != nullptr);

		Link link(allocator, TIMEOUT_MS);
		auto run_task = std::async(std::launch::async, [&]() {
			return ErrorOf([&]() { link.Run(std::move(server), [](MessageType, AllocatedData) {}); });
		});

		// Ensure the writer thread is live before staging the in-flight frame.
		const auto probe_seq = link.Send(MessageType::EXCHANGE_CREDIT);
		link.Flush();
		REQUIRE(link.HasWritten(probe_seq));
		REQUIRE_FALSE(link.IsWriting());

		// A 64 MiB payload keeps Link::Write inside WriteFrame (checksum + saturated 4 KiB socket) long enough
		// that Close() arrives while writing == true.
		auto large = make_shared_ptr<MemoryStream>(64ULL * 1024ULL * 1024ULL);
		large->SetPosition(64ULL * 1024ULL * 1024ULL);
		memset(large->GetData(), 0, large->GetPosition());

		std::promise<void> go_flush;
		auto go_flush_future = go_flush.get_future();
		std::atomic<bool> entering_flush {false};
		std::atomic<bool> writing_after_flush {true};
		std::atomic<bool> written_large_after_flush {true};
		std::atomic<bool> written_tail_after_flush {true};
		uint64_t seq_large = 0;
		uint64_t seq_tail = 0;

		std::thread flusher([&]() {
			go_flush_future.wait();
			entering_flush.store(true);
			link.Flush();
			writing_after_flush.store(link.IsWriting());
			written_large_after_flush.store(link.HasWritten(seq_large));
			written_tail_after_flush.store(link.HasWritten(seq_tail));
		});

		seq_large = link.Send(MessageType::EXCHANGE_ROWS, std::move(large));
		seq_tail = link.Send(MessageType::EXCHANGE_END);
		REQUIRE(seq_large > 0);
		REQUIRE(seq_tail > seq_large);
		// Once EXCHANGE_ROWS is popped from outbox, Link::Write has set writing = true and entered WriteFrame().
		wait_until([&]() { return !link.HasPending(MessageType::EXCHANGE_ROWS); });
		REQUIRE(link.IsWriting());
		REQUIRE(link.HasPending(MessageType::EXCHANGE_END));

		go_flush.set_value();
		wait_until([&]() { return entering_flush.load(); });
		link.Close();

		flusher.join();
		run_task.get();

		REQUIRE_FALSE(writing_after_flush.load());
		REQUIRE_FALSE(written_large_after_flush.load());
		REQUIRE_FALSE(written_tail_after_flush.load());
		REQUIRE_FALSE(link.HasPending(MessageType::EXCHANGE_END));
		REQUIRE_FALSE(link.IsWriting());
		// A subsequent Flush() on an already-closed link returns immediately with !IsWriting().
		link.Flush();
		REQUIRE_FALSE(link.IsWriting());
	}

	SECTION("Flush waits for saturated outbox delivery and settles HasWritten") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		SmallRcvBufPeer peer(listener.BoundEndpoint());
		auto server = listener.Accept();
		REQUIRE(server != nullptr);

		Link link(allocator, TIMEOUT_MS);
		auto run_task = std::async(std::launch::async, [&]() {
			return ErrorOf([&]() { link.Run(std::move(server), [](MessageType, AllocatedData) {}); });
		});

		auto chunk = make_shared_ptr<MemoryStream>(1024ULL * 1024ULL);
		chunk->SetPosition(1024ULL * 1024ULL);
		memset(chunk->GetData(), 0, chunk->GetPosition());
		for (idx_t i = 0; i < 16; i++) {
			REQUIRE(link.Send(MessageType::EXCHANGE_ROWS, chunk) > 0);
		}
		const auto end_seq = link.Send(MessageType::EXCHANGE_END);
		REQUIRE(end_seq > 0);
		REQUIRE(link.HasPending(MessageType::EXCHANGE_END));

		std::atomic<bool> flushed {false};
		std::thread flusher([&]() {
			link.Flush();
			flushed.store(true);
		});

		auto drainer = std::async(std::launch::async, [&]() { return peer.DrainToEof(); });
		flusher.join();
		REQUIRE(flushed.load());
		REQUIRE(link.HasWritten(end_seq));
		REQUIRE_FALSE(link.HasPending(MessageType::EXCHANGE_END));
		REQUIRE_FALSE(link.IsWriting());

		link.Close();
		run_task.get();
		REQUIRE(drainer.get() > 16ULL * 1024ULL * 1024ULL);
	}
}
