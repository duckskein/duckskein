#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/network/connection_pool.hpp"
#include "duckskein/network/endpoint.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/statement_placement.hpp"
#include "duckskein_extension.hpp"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <mutex>
#include <thread>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

constexpr uint32_t POOL_TEST_TIMEOUT_MS = 10000;

uint64_t ReadMetric(Connection &connection, const string &name) {
	return std::stoull(GetText(connection, "SELECT value FROM duckskein_metrics() WHERE metric_name = '" + name + "'"));
}

shared_ptr<const MemoryStream> TextMessage(const string &text) {
	auto stream = make_shared_ptr<MemoryStream>();
	stream->WriteData(const_data_ptr_cast(text.data()), text.size());
	return stream;
}

string PayloadText(const AllocatedData &payload) {
	return string(const_char_ptr_cast(payload.get()), payload.GetSize());
}

// Loopback TCP listener that accepts connections on a background thread and keeps server sockets alive until stopped.
class HoldingAcceptServer {
public:
	explicit HoldingAcceptServer(const TransportSettings &settings_p = TransportSettings())
	    : settings(settings_p), listener(Endpoint::Parse("127.0.0.1:0"), settings),
	      endpoint(listener.BoundEndpoint().ToString()) {
		worker = std::thread([this]() { AcceptLoop(); });
	}

	~HoldingAcceptServer() {
		Stop();
	}

	const string &EndpointString() const {
		return endpoint;
	}

	void CloseAllAccepted() {
		vector<unique_ptr<TcpStream>> to_close;
		{
			std::lock_guard<std::mutex> guard(lock);
			to_close.swap(accepted);
		}
		for (auto &stream : to_close) {
			stream->Close();
		}
	}

	void WaitForAcceptedCount(idx_t count) {
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (std::chrono::steady_clock::now() < deadline) {
			{
				std::lock_guard<std::mutex> guard(lock);
				if (accepted.size() >= count) {
					return;
				}
			}
			std::this_thread::yield();
		}
		FAIL("timed out waiting for HoldingAcceptServer accept count");
	}

	void SendStrayFrameToLast() {
		std::lock_guard<std::mutex> guard(lock);
		REQUIRE_FALSE(accepted.empty());
		const string payload = "stray";
		accepted.back()->WriteFrame(99, const_data_ptr_cast(payload.data()), payload.size(), POOL_TEST_TIMEOUT_MS);
	}

	void Stop() {
		listener.Stop();
		if (worker.joinable()) {
			worker.join();
		}
		listener.Close();
		CloseAllAccepted();
	}

private:
	void AcceptLoop() {
		while (true) {
			auto stream = listener.Accept();
			if (!stream) {
				break;
			}
			try {
				stream->AcceptTls(POOL_TEST_TIMEOUT_MS);
			} catch (...) {
				continue;
			}
			std::lock_guard<std::mutex> guard(lock);
			accepted.push_back(std::move(stream));
		}
	}

	TransportSettings settings;
	TcpListener listener;
	string endpoint;
	std::mutex lock;
	vector<unique_ptr<TcpStream>> accepted;
	std::thread worker;
};

} // namespace

TEST_CASE("ConnectionPool reuses healthy idle streams, isolates keys, enforces bounds, and drops stale sockets",
          "[network][pool]") {
	SECTION("MRU reuse, key isolation, metrics, and null release") {
		HoldingAcceptServer server;
		DuckDB db;
		db.LoadStaticExtension<DuckskeinExtension>();
		const auto metrics = MetricsRegistry::Get(*db.instance);
		ConnectionPool pool;
		TransportSettings settings;

		pool.Release(server.EndpointString(), settings, nullptr);
		REQUIRE(pool.IdleCount() == 0);

		auto first = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS, metrics.get());
		REQUIRE(first.stream != nullptr);
		REQUIRE_FALSE(first.reused);
		auto *first_ptr = first.stream.get();

		auto second = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS, metrics.get());
		REQUIRE(second.stream != nullptr);
		REQUIRE_FALSE(second.reused);
		auto *second_ptr = second.stream.get();

		pool.Release(server.EndpointString(), settings, std::move(first.stream));
		pool.Release(server.EndpointString(), settings, std::move(second.stream));
		REQUIRE(pool.IdleCount() == 2);

		// MRU checkout returns the most recently released stream first.
		auto third = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS, metrics.get());
		REQUIRE(third.reused);
		REQUIRE(third.stream.get() == second_ptr);

		// Different TransportSettings key does not reuse the plaintext key's idle stream.
		TransportSettings other_settings;
		other_settings.insecure_plaintext = true;
		auto fourth = pool.Acquire(server.EndpointString(), other_settings, POOL_TEST_TIMEOUT_MS, metrics.get());
		REQUIRE_FALSE(fourth.reused);
		REQUIRE(fourth.stream.get() != first_ptr);
		REQUIRE(pool.IdleCount() == 1);

		auto fifth = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS, metrics.get());
		REQUIRE(fifth.reused);
		REQUIRE(fifth.stream.get() == first_ptr);

		Connection conn(db);
		REQUIRE(ReadMetric(conn, "transport_connections_opened") == 3);
		REQUIRE(ReadMetric(conn, "transport_connections_reused") == 2);
	}

	SECTION("Closed, peer-closed, and tainted idle streams are discarded on Release and Acquire") {
		HoldingAcceptServer server;
		ConnectionPool pool;
		TransportSettings settings;

		// Closed stream is rejected on Release().
		auto a = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		a.stream->Close();
		pool.Release(server.EndpointString(), settings, std::move(a.stream));
		REQUIRE(pool.IdleCount() == 0);

		// Peer-closed socket released while healthy is discarded on Acquire() checkout, forcing a fresh dial.
		auto b = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		server.WaitForAcceptedCount(2);
		auto *b_raw = b.stream.get();
		pool.Release(server.EndpointString(), settings, std::move(b.stream));
		REQUIRE(pool.IdleCount() == 1);
		server.CloseAllAccepted();
		// Wait deterministically until kernel delivers FIN so b_raw->IsIdleHealthy() is guaranteed false.
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (b_raw->IsIdleHealthy() && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		auto b_fresh = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		REQUIRE_FALSE(b_fresh.reused);
		REQUIRE(pool.IdleCount() == 0);

		// Unexpected unread bytes arriving while idle in the pool also fail checkout and force a fresh dial.
		server.WaitForAcceptedCount(1);
		auto *stray_raw = b_fresh.stream.get();
		pool.Release(server.EndpointString(), settings, std::move(b_fresh.stream));
		REQUIRE(pool.IdleCount() == 1);
		server.SendStrayFrameToLast();
		while (stray_raw->IsIdleHealthy() && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		auto after_stray = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		REQUIRE_FALSE(after_stray.reused);
		REQUIRE(pool.IdleCount() == 0);

		// Already-tainted stream is also rejected directly by Release().
		TcpListener stray_listener(Endpoint::Parse("127.0.0.1:0"), settings);
		auto accepted = std::async(std::launch::async, [&]() { return stray_listener.Accept(); });
		auto client = TcpStream::Connect(stray_listener.BoundEndpoint(), settings, POOL_TEST_TIMEOUT_MS);
		auto peer = accepted.get();
		const string junk = "unexpected";
		peer->WriteFrame(7, const_data_ptr_cast(junk.data()), junk.size(), POOL_TEST_TIMEOUT_MS);
		while (client->IsIdleHealthy() && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		REQUIRE_FALSE(client->IsIdleHealthy());
		pool.Release(stray_listener.BoundEndpoint().ToString(), settings, std::move(client));
		REQUIRE(pool.IdleCount() == 0);
	}

	SECTION("TTL expiry, per-key and total capacity bounds, Invalidate, and CloseAll") {
		HoldingAcceptServer server_a;
		HoldingAcceptServer server_b;
		TransportSettings settings;

		// Zero TTL expires entries immediately on next checkout.
		ConnectionPool ttl_pool(std::chrono::milliseconds(0));
		auto s0 = ttl_pool.Acquire(server_a.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		ttl_pool.Release(server_a.EndpointString(), settings, std::move(s0.stream));
		auto s1 = ttl_pool.Acquire(server_a.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		REQUIRE_FALSE(s1.reused);

		// Per-key cap (MAX_IDLE_PER_KEY = 8).
		ConnectionPool bounded_pool;
		vector<unique_ptr<TcpStream>> held;
		for (idx_t i = 0; i < ConnectionPool::MAX_IDLE_PER_KEY + 2; i++) {
			held.push_back(bounded_pool.Acquire(server_a.EndpointString(), settings, POOL_TEST_TIMEOUT_MS).stream);
		}
		for (auto &stream : held) {
			bounded_pool.Release(server_a.EndpointString(), settings, std::move(stream));
		}
		REQUIRE(bounded_pool.IdleCount() == ConnectionPool::MAX_IDLE_PER_KEY);

		// Invalidate removes only target endpoint.
		auto b_stream = bounded_pool.Acquire(server_b.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		bounded_pool.Release(server_b.EndpointString(), settings, std::move(b_stream.stream));
		REQUIRE(bounded_pool.IdleCount() == ConnectionPool::MAX_IDLE_PER_KEY + 1);
		bounded_pool.Invalidate(server_a.EndpointString());
		REQUIRE(bounded_pool.IdleCount() == 1);

		// CloseAll drops remaining idle sockets and rejects future Release().
		bounded_pool.CloseAll();
		REQUIRE(bounded_pool.IdleCount() == 0);
		auto post_close = bounded_pool.Acquire(server_b.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
		bounded_pool.Release(server_b.EndpointString(), settings, std::move(post_close.stream));
		REQUIRE(bounded_pool.IdleCount() == 0);

		// Total capacity cap (MAX_TOTAL_IDLE = 64) across 9 distinct listeners.
		vector<unique_ptr<HoldingAcceptServer>> servers;
		for (idx_t i = 0; i < 9; i++) {
			servers.push_back(make_uniq<HoldingAcceptServer>());
		}
		ConnectionPool cap_pool;
		for (auto &srv : servers) {
			vector<unique_ptr<TcpStream>> batch;
			for (idx_t j = 0; j < ConnectionPool::MAX_IDLE_PER_KEY; j++) {
				batch.push_back(cap_pool.Acquire(srv->EndpointString(), settings, POOL_TEST_TIMEOUT_MS).stream);
			}
			for (auto &stream : batch) {
				cap_pool.Release(srv->EndpointString(), settings, std::move(stream));
			}
		}
		REQUIRE(cap_pool.IdleCount() == ConnectionPool::MAX_TOTAL_IDLE);
	}

	SECTION("Concurrent Acquire and Release remain race-free") {
		HoldingAcceptServer server;
		ConnectionPool pool;
		TransportSettings settings;
		vector<std::thread> threads;
		std::atomic<idx_t> iterations {0};
		std::atomic<idx_t> null_streams {0};
		for (idx_t t = 0; t < 4; t++) {
			threads.emplace_back([&]() {
				for (idx_t i = 0; i < 10; i++) {
					auto acq = pool.Acquire(server.EndpointString(), settings, POOL_TEST_TIMEOUT_MS);
					if (!acq.stream) {
						null_streams.fetch_add(1, std::memory_order_relaxed);
						continue;
					}
					pool.Release(server.EndpointString(), settings, std::move(acq.stream));
					iterations.fetch_add(1, std::memory_order_relaxed);
				}
			});
		}
		for (auto &t : threads) {
			t.join();
		}
		REQUIRE(null_streams.load() == 0);
		REQUIRE(iterations.load() == 40);
		REQUIRE(pool.IdleCount() >= 1);
		REQUIRE(pool.IdleCount() <= ConnectionPool::MAX_IDLE_PER_KEY);
	}
}

TEST_CASE("Link::EndSession cleanly detaches keep-alive streams and rejects unexpected mid-session SESSION_END",
          "[network][pool]") {
	TestCertificates certs;
	const bool use_tls = GENERATE(false, true);
	const TransportSettings settings = use_tls ? certs.Node() : TransportSettings();

	TcpListener listener(Endpoint::Parse("127.0.0.1:0"), settings);
	auto accepted = std::async(std::launch::async, [&]() {
		auto s = listener.Accept();
		s->AcceptTls(POOL_TEST_TIMEOUT_MS);
		return s;
	});
	auto client = TcpStream::Connect(listener.BoundEndpoint(), settings, POOL_TEST_TIMEOUT_MS);
	auto server = accepted.get();

	SECTION("Clean two-way SESSION_END allows reusing the same stream for a second Link session") {
		unique_ptr<TcpStream> client_reusable;
		unique_ptr<TcpStream> server_reusable;
		for (idx_t round = 0; round < 2; round++) {
			Link client_link(Allocator::DefaultAllocator());
			Link server_link(Allocator::DefaultAllocator());
			MessageType server_type = MessageType::HEARTBEAT;
			uint64_t send_after_end = 1;
			string server_seen;
			string client_seen;
			auto server_future = std::async(std::launch::async, [&]() {
				server_link.Run(
				    std::move(server),
				    [&](MessageType type, AllocatedData payload) {
					    server_type = type;
					    server_seen = PayloadText(payload);
					    server_link.Send(MessageType::HELLO_REPLY, TextMessage("pong_" + std::to_string(round)));
					    server_link.EndSession();
					    // Send after EndSession() must return 0 and be ignored cleanly.
					    send_after_end = server_link.Send(MessageType::HELLO_REPLY, TextMessage("ignored"));
				    },
				    &server_reusable, 2000);
			});
			REQUIRE(client_link.Send(MessageType::HELLO, TextMessage("ping_" + std::to_string(round))) > 0);
			client_link.Run(
			    std::move(client),
			    [&](MessageType type, AllocatedData payload) {
				    REQUIRE(type == MessageType::HELLO_REPLY);
				    client_seen = PayloadText(payload);
				    client_link.EndSession();
			    },
			    &client_reusable, 2000);
			server_future.get();
			REQUIRE(server_type == MessageType::HELLO);
			REQUIRE(send_after_end == 0);
			REQUIRE(server_seen == "ping_" + std::to_string(round));
			REQUIRE(client_seen == "pong_" + std::to_string(round));
			REQUIRE(client_reusable != nullptr);
			REQUIRE(server_reusable != nullptr);
			REQUIRE(client_reusable->IsIdleHealthy());
			REQUIRE(server_reusable->IsIdleHealthy());
			client = std::move(client_reusable);
			server = std::move(server_reusable);
		}
	}

	SECTION("Clean two-way SESSION_END succeeds without throwing even when reusable_out is nullptr") {
		Link client_link(Allocator::DefaultAllocator());
		Link server_link(Allocator::DefaultAllocator());
		MessageType server_type = MessageType::HEARTBEAT;
		auto server_future = std::async(std::launch::async, [&]() {
			server_link.Run(
			    std::move(server),
			    [&](MessageType type, AllocatedData) {
				    server_type = type;
				    server_link.Send(MessageType::HELLO_REPLY, TextMessage("ok"));
				    server_link.EndSession();
			    },
			    nullptr, 2000);
		});
		client_link.Send(MessageType::HELLO, TextMessage("hi"));
		client_link.Run(
		    std::move(client),
		    [&](MessageType type, AllocatedData) {
			    REQUIRE(type == MessageType::HELLO_REPLY);
			    client_link.EndSession();
		    },
		    nullptr, 2000);
		server_future.get();
		REQUIRE(server_type == MessageType::HELLO);
	}

	SECTION("TcpStream::WaitReadable(0) polls once and Link::ResetIfUnused honors concurrent sends and Close") {
		REQUIRE_FALSE(client->WaitReadable(0));
		const string ping = "probe";
		server->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), const_data_ptr_cast(ping.data()), ping.size(),
		                   POOL_TEST_TIMEOUT_MS);
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
		while (!client->WaitReadable(0) && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		REQUIRE(client->WaitReadable(0));
		Frame drained;
		REQUIRE(client->ReadFrame(Allocator::DefaultAllocator(), drained, POOL_TEST_TIMEOUT_MS));

		// ResetIfUnused succeeds on an unused Link after peer EOF, and refuses once any Send() or Close() occurred.
		Link link(Allocator::DefaultAllocator());
		server->Close();
		link.Run(std::move(client), [](MessageType, AllocatedData) {});
		REQUIRE(link.ResetIfUnused());
		REQUIRE(link.Send(MessageType::HELLO, TextMessage("used")) > 0);
		REQUIRE_FALSE(link.ResetIfUnused());

		Link closed_link(Allocator::DefaultAllocator());
		closed_link.Close();
		REQUIRE_FALSE(closed_link.ResetIfUnused());
	}

	SECTION("Unexpected SESSION_END from peer before local EndSession fails and does not detach stream") {
		Link client_link(Allocator::DefaultAllocator());
		Link server_link(Allocator::DefaultAllocator());
		unique_ptr<TcpStream> client_reusable;
		unique_ptr<TcpStream> server_reusable;

		auto server_future = std::async(std::launch::async, [&]() {
			// Malicious/buggy peer ends session immediately without finishing the protocol.
			server_link.EndSession();
			try {
				server_link.Run(std::move(server), [](MessageType, AllocatedData) {}, &server_reusable, 200);
			} catch (...) {
			}
		});
		bool client_threw = false;
		try {
			client_link.Run(std::move(client), [](MessageType, AllocatedData) {}, &client_reusable, 200);
		} catch (const std::exception &) {
			client_threw = true;
		}
		server_future.get();
		REQUIRE(client_threw);
		REQUIRE(client_reusable == nullptr);
	}
}

TEST_CASE("Multi-query distributed execution reuses persistent connections on Coordinator and Workers",
          "[workers][pool]") {
	TestCertificates certs;
	const bool use_tls = GENERATE(false, true);
	TestCluster cluster(3, 2, use_tls ? certs.Node() : TransportSettings());
	TestDirectory dir;
	auto &coord = cluster.Coordinator();

	for (idx_t i = 0; i < 6; i++) {
		Run(coord, StringUtil::Format(
		               "COPY (SELECT range AS id, range %% 100 AS k, range %% 17 AS g FROM range(%llu, %llu)) TO '%s'",
		               i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("f_%llu.parquet", i))));
	}
	const string fact = "'" + dir.Path("f_*.parquet") + "'";

	// Warm-up query opens initial Coordinator->Worker and Worker<->Worker connections.
	cluster.Compare("SELECT g, count(*), sum(id) FROM " + fact + " GROUP BY g ORDER BY g", /*ordered=*/true);

	Connection worker1(cluster.Instance(1));
	const auto coord_reused_before = ReadMetric(coord, "transport_connections_reused");
	const auto coord_opened_before = ReadMetric(coord, "transport_connections_opened");
	const auto w1_reused_before = ReadMetric(worker1, "transport_connections_reused");

	// Subsequent multi-stage queries reuse pooled TCP/mTLS connections across both Coordinator and Workers.
	for (idx_t round = 0; round < 3; round++) {
		cluster.Compare("SELECT a.g, count(*), sum(a.id) FROM " + fact + " a JOIN (SELECT k, max(g) AS mg FROM " +
		                    fact + " GROUP BY k) b ON a.k = b.k GROUP BY a.g ORDER BY a.g",
		                /*ordered=*/true);
		cluster.Compare("SELECT id FROM " + fact + " ORDER BY id LIMIT 5", /*ordered=*/true);
	}

	const auto coord_reused_after = ReadMetric(coord, "transport_connections_reused");
	const auto coord_opened_after = ReadMetric(coord, "transport_connections_opened");
	const auto w1_reused_after = ReadMetric(worker1, "transport_connections_reused");
	REQUIRE(coord_reused_after > coord_reused_before);
	REQUIRE(w1_reused_after > w1_reused_before);
	// Opening rate stays bounded relative to reuse across repeated queries.
	REQUIRE(coord_reused_after - coord_reused_before >= coord_opened_after - coord_opened_before);

	// A failing query must not poison pooled connections for subsequent queries.
	REQUIRE_THAT(cluster.FailDistributed("SELECT error('pool_err') FROM " + fact), Contains("pool_err"));
	cluster.Compare("SELECT g, count(*) FROM " + fact + " GROUP BY g ORDER BY g", /*ordered=*/true);

	// Repeated duckskein_workers() probes also reuse pooled connections.
	const auto before_probe = ReadMetric(coord, "transport_connections_reused");
	REQUIRE(Rows(*Run(coord, "SELECT available FROM duckskein_workers()")).size() == 3);
	REQUIRE(Rows(*Run(coord, "SELECT available FROM duckskein_workers()")).size() == 3);
	REQUIRE(ReadMetric(coord, "transport_connections_reused") > before_probe);
}

TEST_CASE(
    "ClusterManager background heartbeat tracks availability, auto-recovers Workers, and respects external access",
    "[cluster][pool]") {
	TestCluster cluster(3);
	auto &coord = cluster.Coordinator();
	auto &coord_db = *cluster.Instance(0).instance;
	const auto manager = ClusterManager::Get(coord_db);
	const auto cluster_def = manager->GetCluster("");

	// Speed up heartbeat for deterministic tick-based synchronization (zero sleep).
	manager->SetHeartbeatInterval(std::chrono::milliseconds(15));
	const auto start_ticks = manager->HeartbeatTicks();
	REQUIRE(manager->WaitForHeartbeatTick(start_ticks + 2, std::chrono::seconds(5)));
	REQUIRE(manager->FindAvailableWorkers(cluster_def).size() == 3);

	// Stop Worker 2, verify MarkUnavailable + heartbeat report 2 available Workers, then restart on same endpoint and
	// verify background heartbeat automatically marks it available again.
	const string worker2_endpoint = cluster.Endpoint(2);
	Connection w2_conn(cluster.Instance(2));
	REQUIRE(GetText(w2_conn, "CALL duckskein_stop_worker(1000)") == "true");
	manager->MarkUnavailable(worker2_endpoint);
	REQUIRE(manager->FindAvailableWorkers(cluster_def).size() == 2);

	const auto down_ticks = manager->HeartbeatTicks();
	REQUIRE(manager->WaitForHeartbeatTick(down_ticks + 2, std::chrono::seconds(5)));
	REQUIRE(manager->FindAvailableWorkers(cluster_def).size() == 2);

	// Restart Worker 2 on the exact same endpoint.
	REQUIRE(GetText(w2_conn, "CALL duckskein_start_worker('" + worker2_endpoint + "')") == worker2_endpoint);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (manager->FindAvailableWorkers(cluster_def).size() < 3 && std::chrono::steady_clock::now() < deadline) {
		const auto next_tick = manager->HeartbeatTicks() + 1;
		REQUIRE(manager->WaitForHeartbeatTick(next_tick, std::chrono::seconds(5)));
	}
	REQUIRE(manager->FindAvailableWorkers(cluster_def).size() == 3);

	// Disabling external access stops background heartbeat from opening or reusing connections.
	PeerMultiplexer::Get(coord_db)->CloseAll();
	Run(coord, "SET enable_external_access = false");
	const auto before_disabled_tick = manager->HeartbeatTicks();
	REQUIRE(manager->WaitForHeartbeatTick(before_disabled_tick + 2, std::chrono::seconds(5)));
	const auto opened_after_disable = ReadMetric(coord, "transport_connections_opened");
	const auto reused_after_disable = ReadMetric(coord, "transport_connections_reused");
	REQUIRE(manager->WaitForHeartbeatTick(manager->HeartbeatTicks() + 3, std::chrono::seconds(5)));
	REQUIRE(ReadMetric(coord, "transport_connections_opened") == opened_after_disable);
	REQUIRE(ReadMetric(coord, "transport_connections_reused") == reused_after_disable);
}

TEST_CASE("duckskein_exchange_mode selects direct, object_store, and auto spooling accurately",
          "[statements][exchange]") {
	SECTION("ShouldSpoolExchange boundary conditions") {
		Exchange ex;
		ex.kind = ExchangeKind::REPARTITION;
		ex.producers = {0, 1, 2};
		ex.consumers = {0, 1, 2};
		const idx_t coordinator = 3;
		bool auto_selected = false;

		// DIRECT never spools even above byte and fanout thresholds.
		REQUIRE_FALSE(ShouldSpoolExchange(ex, DistributedCostModel::AUTO_SPOOL_MIN_BYTES * 2, ExchangeMode::DIRECT,
		                                  "/tmp/spool", coordinator, auto_selected));
		REQUIRE_FALSE(auto_selected);

		// OBJECT_STORE always spools eligible exchanges and throws when spool_uri is empty.
		REQUIRE(ShouldSpoolExchange(ex, 0, ExchangeMode::OBJECT_STORE, "/tmp/spool", coordinator, auto_selected));
		REQUIRE_FALSE(auto_selected);
		REQUIRE_THROWS_WITH(ShouldSpoolExchange(ex, 0, ExchangeMode::OBJECT_STORE, "", coordinator, auto_selected),
		                    Contains("MISSING_SPOOL_URI"));

		// AUTO with empty spool_uri stays direct.
		REQUIRE_FALSE(ShouldSpoolExchange(ex, DistributedCostModel::AUTO_SPOOL_MIN_BYTES * 4, ExchangeMode::AUTO, "",
		                                  coordinator, auto_selected));
		REQUIRE_FALSE(auto_selected);

		// AUTO below both byte and fanout thresholds stays direct.
		REQUIRE_FALSE(ShouldSpoolExchange(ex, DistributedCostModel::AUTO_SPOOL_MIN_BYTES - 1, ExchangeMode::AUTO,
		                                  "/tmp/spool", coordinator, auto_selected));
		REQUIRE_FALSE(auto_selected);

		// AUTO at exact byte threshold auto-spools.
		REQUIRE(ShouldSpoolExchange(ex, DistributedCostModel::AUTO_SPOOL_MIN_BYTES, ExchangeMode::AUTO, "/tmp/spool",
		                            coordinator, auto_selected));
		REQUIRE(auto_selected);

		// AUTO at exact fanout threshold (8 * 8 = 64) requires meaningful volume (>= AUTO_SPOOL_FANOUT_MIN_BYTES) so
		// tiny exchanges stay direct (preserving AQE eligibility on W >= 8 clusters).
		Exchange high_fanout;
		high_fanout.kind = ExchangeKind::REPARTITION;
		high_fanout.producers = {0, 1, 2, 3, 4, 5, 6, 7};
		high_fanout.consumers = {0, 1, 2, 3, 4, 5, 6, 7};
		REQUIRE_FALSE(
		    ShouldSpoolExchange(high_fanout, 0, ExchangeMode::AUTO, "/tmp/spool", /*coordinator=*/8, auto_selected));
		REQUIRE_FALSE(auto_selected);
		REQUIRE_FALSE(ShouldSpoolExchange(high_fanout, DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES - 1,
		                                  ExchangeMode::AUTO, "/tmp/spool", /*coordinator=*/8, auto_selected));
		REQUIRE_FALSE(auto_selected);
		REQUIRE(ShouldSpoolExchange(high_fanout, DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES, ExchangeMode::AUTO,
		                            "/tmp/spool", /*coordinator=*/8, auto_selected));
		REQUIRE(auto_selected);

		// AUTO below fanout threshold (7 * 9 = 63) stays direct even above AUTO_SPOOL_FANOUT_MIN_BYTES.
		Exchange below_fanout;
		below_fanout.kind = ExchangeKind::REPARTITION;
		below_fanout.producers = {0, 1, 2, 3, 4, 5, 6};
		below_fanout.consumers = {0, 1, 2, 3, 4, 5, 6, 7, 8};
		REQUIRE_FALSE(ShouldSpoolExchange(below_fanout, DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES,
		                                  ExchangeMode::AUTO, "/tmp/spool", /*coordinator=*/9, auto_selected));
		REQUIRE_FALSE(auto_selected);

		// Ineligible exchanges (Coordinator consumer/producer, local MATERIALIZED, empty) never spool.
		Exchange gather = ex;
		gather.consumers = {coordinator};
		REQUIRE_FALSE(ShouldSpoolExchange(gather, 1ULL << 30, ExchangeMode::OBJECT_STORE, "/tmp/spool", coordinator,
		                                  auto_selected));

		Exchange coord_prod = ex;
		coord_prod.producers = {coordinator};
		REQUIRE_FALSE(ShouldSpoolExchange(coord_prod, 1ULL << 30, ExchangeMode::OBJECT_STORE, "/tmp/spool", coordinator,
		                                  auto_selected));

		Exchange local_mat = ex;
		local_mat.kind = ExchangeKind::MATERIALIZED;
		local_mat.replicated = false;
		REQUIRE_FALSE(ShouldSpoolExchange(local_mat, 1ULL << 30, ExchangeMode::OBJECT_STORE, "/tmp/spool", coordinator,
		                                  auto_selected));

		// Replicated MATERIALIZED IS spool-eligible.
		local_mat.replicated = true;
		REQUIRE(ShouldSpoolExchange(local_mat, DistributedCostModel::AUTO_SPOOL_MIN_BYTES, ExchangeMode::AUTO,
		                            "/tmp/spool", coordinator, auto_selected));
		REQUIRE(auto_selected);
	}

	SECTION("End-to-end SQL modes, EXPLAIN Transport annotation, cost model, and auto-spool threshold") {
		TestCluster cluster(3);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();

		for (idx_t i = 0; i < 6; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range AS id, range %% 50 AS k FROM range(%llu, %llu)) TO '%s'",
			                              i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("s_%llu.parquet", i))));
		}
		const string small_files = "'" + dir.Path("s_*.parquet") + "'";
		const string group_sql = "SELECT k, count(*), sum(id) FROM " + small_files + " GROUP BY k ORDER BY k";

		// 1. object_store without spool URI fails with MISSING_SPOOL_URI.
		Run(coord, "SET duckskein_exchange_mode = 'object_store'");
		REQUIRE_THAT(cluster.FailDistributed(group_sql), Contains("MISSING_SPOOL_URI"));

		// Verify DistributedCostModel::FromContext reflects exchange_mode and unified ShouldAutoSpool thresholds.
		{
			auto &ctx = *coord.context;
			const auto forced_model = DistributedCostModel::FromContext(ctx, 3);
			REQUIRE(forced_model.IsSpooled());
			REQUIRE(forced_model.WillSpool(1024.0, 3, 3));

			Run(coord, "SET duckskein_exchange_mode = 'direct'");
			const auto direct_model = DistributedCostModel::FromContext(ctx, 8);
			REQUIRE_FALSE(direct_model.IsSpooled());
			REQUIRE_FALSE(direct_model.IsAutoSpoolEnabled());
			REQUIRE_FALSE(direct_model.WillSpool(double(DistributedCostModel::AUTO_SPOOL_MIN_BYTES), 8, 8));

			Run(coord, "SET duckskein_exchange_mode = 'auto'");
			Run(coord, "SET duckskein_exchange_spool_uri = '" + dir.Path("cost_spool") + "'");
			const auto auto_w3 = DistributedCostModel::FromContext(ctx, 3);
			const auto auto_w8 = DistributedCostModel::FromContext(ctx, 8);
			const auto auto_huge = DistributedCostModel::FromContext(ctx, 1ULL << 32);
			// In auto mode, IsSpooled() is false (never forces spooling for tiny exchanges on W >= 8).
			REQUIRE_FALSE(auto_w3.IsSpooled());
			REQUIRE_FALSE(auto_w8.IsSpooled());
			REQUIRE(auto_w3.IsAutoSpoolEnabled());
			REQUIRE(auto_w8.IsAutoSpoolEnabled());
			// Low fanout (W=3): only spools >= AUTO_SPOOL_MIN_BYTES (64 MiB).
			REQUIRE_FALSE(auto_w3.WillSpool(double(DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES), 3, 3));
			REQUIRE(auto_w3.WillSpool(double(DistributedCostModel::AUTO_SPOOL_MIN_BYTES), 3, 3));
			// High fanout (W=8, 8*8 >= 64): tiny exchanges stay direct (preserving AQE), >= 4 MiB auto-spools.
			REQUIRE_FALSE(auto_w8.WillSpool(1024.0, 8, 8));
			REQUIRE_FALSE(auto_w8.WillSpool(double(DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES - 1), 8, 8));
			REQUIRE(auto_w8.WillSpool(double(DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES), 8, 8));
			REQUIRE(auto_w8.EffectiveNetCostPerByte(double(DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES), 8, 8) >
			        auto_w8.EffectiveNetCostPerByte(1024.0, 8, 8));
			// Large worker counts must not overflow producers * consumers.
			REQUIRE_FALSE(auto_huge.WillSpool(1024.0, 1ULL << 32, 1ULL << 32));
			REQUIRE(
			    auto_huge.WillSpool(double(DistributedCostModel::AUTO_SPOOL_FANOUT_MIN_BYTES), 1ULL << 32, 1ULL << 32));
		}

		// 2. direct ignores spool_uri completely.
		const string direct_spool = dir.Path("unused_direct_spool");
		Run(coord, "SET duckskein_exchange_mode = 'direct'");
		Run(coord, "SET duckskein_exchange_spool_uri = '" + direct_spool + "'");
		const auto direct_plan = GetPlan(*cluster.RunDistributed("EXPLAIN " + group_sql));
		REQUIRE_FALSE(StringUtil::Contains(direct_plan, "Transport: spooled"));
		cluster.Compare(group_sql, /*ordered=*/true);
		REQUIRE_FALSE(std::filesystem::exists(direct_spool));
		REQUIRE(GetText(coord, "SELECT spooled_exchanges FROM duckskein_last_placement()") == "0");

		// 3. object_store forces spooling on both Worker-to-Worker exchanges (REPARTITION + RANGE) and annotates
		// EXPLAIN.
		const string forced_spool = dir.Path("forced_spool");
		Run(coord, "SET duckskein_exchange_mode = 'object_store'");
		Run(coord, "SET duckskein_exchange_spool_uri = '" + forced_spool + "'");
		const auto spooled_plan = GetPlan(*cluster.RunDistributed("EXPLAIN " + group_sql));
		REQUIRE(StringUtil::Contains(spooled_plan, "Transport: spooled"));
		cluster.Compare(group_sql, /*ordered=*/true);
		REQUIRE(std::filesystem::exists(forced_spool));
		REQUIRE(std::filesystem::is_empty(forced_spool));
		REQUIRE(GetText(coord, "SELECT spooled_exchanges FROM duckskein_last_placement()") == "2");

		// 4. auto keeps small queries direct without incrementing exchange_auto_spooled.
		const string auto_spool = dir.Path("auto_spool");
		Run(coord, "SET duckskein_exchange_mode = 'auto'");
		Run(coord, "SET duckskein_exchange_spool_uri = '" + auto_spool + "'");
		const auto auto_before = ReadMetric(coord, "exchange_auto_spooled");
		const auto small_auto_plan = GetPlan(*cluster.RunDistributed("EXPLAIN " + group_sql));
		REQUIRE_FALSE(StringUtil::Contains(small_auto_plan, "Transport: spooled"));
		cluster.Compare(group_sql, /*ordered=*/true);
		REQUIRE_FALSE(std::filesystem::exists(auto_spool));
		REQUIRE(ReadMetric(coord, "exchange_auto_spooled") == auto_before);

		// 5. auto promotes a high-estimated-byte shuffle (>= 64 MiB) to spooled and increments exchange_auto_spooled.
		// 120,000 rows x 18 VARCHAR columns (32B each => ~69 MiB estimated) across 6 files, grouped on k with 20 keys.
		for (idx_t i = 0; i < 6; i++) {
			Run(coord,
			    StringUtil::Format("COPY (SELECT range %% 20 AS k, "
			                       "'a' AS c0, 'b' AS c1, 'c' AS c2, 'd' AS c3, 'e' AS c4, 'f' AS c5, "
			                       "'g' AS c6, 'h' AS c7, 'i' AS c8, 'j' AS c9, 'k' AS c10, 'l' AS c11, "
			                       "'m' AS c12, 'n' AS c13, 'o' AS c14, 'p' AS c15, 'q' AS c16, 'r' AS c17 "
			                       "FROM range(%llu, %llu)) TO '%s'",
			                       i * 20000, (i + 1) * 20000, dir.Path(StringUtil::Format("wide_%llu.parquet", i))));
		}
		const string wide_files = "'" + dir.Path("wide_*.parquet") + "'";
		const string wide_sql = "SELECT k, min(c0), min(c1), min(c2), min(c3), min(c4), min(c5), min(c6), min(c7), "
		                        "min(c8), min(c9), min(c10), min(c11), min(c12), min(c13), min(c14), min(c15), "
		                        "min(c16), min(c17) FROM (SELECT * FROM " +
		                        wide_files + " ORDER BY k) t GROUP BY k ORDER BY k";
		// EXPLAIN shows Transport: spooled without incrementing exchange_auto_spooled.
		const auto wide_plan = GetPlan(*cluster.RunDistributed("EXPLAIN " + wide_sql));
		INFO(wide_plan);
		REQUIRE(StringUtil::Contains(wide_plan, "Transport: spooled"));
		REQUIRE(ReadMetric(coord, "exchange_auto_spooled") == auto_before);

		cluster.Compare(wide_sql, /*ordered=*/true);
		REQUIRE(std::filesystem::exists(auto_spool));
		REQUIRE(std::filesystem::is_empty(auto_spool));
		REQUIRE(ReadMetric(coord, "exchange_auto_spooled") > auto_before);
		REQUIRE(std::stoull(GetText(coord, "SELECT spooled_exchanges FROM duckskein_last_placement()")) >= 1);
	}
}

TEST_CASE("duckskein_last_placement and categorized fallback metrics explain every placement outcome",
          "[statements][ops]") {
	TestDirectory dir;

	SECTION("Fresh session, no cluster, execution off, and local-table unsupported fallback") {
		DuckDB db;
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		Run(conn, "SET enable_logging = true");
		Run(conn, "SET logging_level = 'INFO'");

		// Empty before first file/table statement.
		REQUIRE(Rows(*Run(conn, "SELECT * FROM duckskein_last_placement()")).empty());

		Run(conn, "COPY (SELECT range AS i FROM range(100)) TO '" + dir.Path("one.parquet") + "'");
		Run(conn, "CREATE TABLE local_t AS SELECT range AS x FROM range(5)");

		// 1. No cluster -> no_workers fallback, INFO log (not WARNING).
		const auto no_workers_before = ReadMetric(conn, "coordinator_local_fallback_no_workers");
		const auto total_before = ReadMetric(conn, "coordinator_local_fallbacks");
		REQUIRE(GetText(conn, "SELECT sum(i) FROM '" + dir.Path("one.parquet") + "'") == "4950");
		REQUIRE(ReadMetric(conn, "coordinator_local_fallback_no_workers") == no_workers_before + 1);
		REQUIRE(ReadMetric(conn, "coordinator_local_fallbacks") == total_before + 1);
		REQUIRE(Rows(*Run(conn, "SELECT * FROM duckskein_last_placement()")) ==
		        vector<string> {"local | there is no cluster | NULL | 0 | 0 | 0 | 0"});

		// Reading duckskein_last_placement() and SELECT 1 do not overwrite last placement.
		REQUIRE(GetText(conn, "SELECT 1") == "1");
		REQUIRE(Rows(*Run(conn, "SELECT * FROM duckskein_last_placement()")) ==
		        vector<string> {"local | there is no cluster | NULL | 0 | 0 | 0 | 0"});

		// 2. Local DuckDB table -> unsupported fallback.
		const auto unsup_before = ReadMetric(conn, "coordinator_local_fallback_unsupported");
		REQUIRE(GetText(conn, "SELECT sum(x) FROM local_t") == "10");
		REQUIRE(ReadMetric(conn, "coordinator_local_fallback_unsupported") == unsup_before + 1);
		REQUIRE(Rows(*Run(conn, "SELECT * FROM duckskein_last_placement()")) ==
		        vector<string> {"local | the statement reads no files | NULL | 0 | 0 | 0 | 0"});
		REQUIRE(GetText(conn,
		                "SELECT count(*) FROM duckdb_logs() "
		                "WHERE log_level = 'WARNING' AND message LIKE '%DuckSkein runs the statement locally%'") ==
		        "0");
		REQUIRE(std::stoull(GetText(conn, "SELECT count(*) FROM duckdb_logs() "
		                                  "WHERE log_level = 'INFO' AND message LIKE '%DuckSkein runs the statement "
		                                  "locally%'")) >= 2);

		// 3. duckskein_execution = 'off' records NULL cluster_name and never increments fallback counters.
		const auto fallbacks_before_off = ReadMetric(conn, "coordinator_local_fallbacks");
		Run(conn, "SET duckskein_cluster = 'nonexistent'");
		Run(conn, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(conn, "SELECT sum(i) FROM '" + dir.Path("one.parquet") + "'") == "4950");
		REQUIRE(ReadMetric(conn, "coordinator_local_fallbacks") == fallbacks_before_off);
		REQUIRE(Rows(*Run(conn, "SELECT * FROM duckskein_last_placement()")) ==
		        vector<string> {"local | duckskein_execution is 'off' | NULL | 0 | 0 | 0 | 0"});
		REQUIRE(ReadMetric(conn, "coordinator_local_fallback_no_workers") +
		            ReadMetric(conn, "coordinator_local_fallback_single_worker") +
		            ReadMetric(conn, "coordinator_local_fallback_unsupported") ==
		        ReadMetric(conn, "coordinator_local_fallbacks"));
	}

	SECTION("Single-worker fallback, unavailable-cluster WARNING, and distributed placement summary") {
		TestCluster cluster(3);
		auto &coord = cluster.Coordinator();
		Run(coord, "SET enable_logging = true");
		Run(coord, "SET logging_level = 'INFO'");

		for (idx_t i = 0; i < 6; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range AS id, range %% 10 AS k FROM range(%llu, %llu)) TO '%s'",
			                              i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("p_%llu.parquet", i))));
		}
		const string files = "'" + dir.Path("p_*.parquet") + "'";

		// 1. Distributed 2-stage query reports exact placement counts.
		Run(coord, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*Run(coord, "SELECT k, count(*) FROM " + files + " GROUP BY k")).size() == 10);
		REQUIRE(Rows(*Run(coord, "SELECT execution_mode, reason, workers_used, stages, direct_exchanges, "
		                         "spooled_exchanges FROM duckskein_last_placement()")) ==
		        vector<string> {"distributed | NULL | 3 | 2 | 2 | 0"});

		// 2. Single-worker cluster in 'on' mode -> single_worker fallback counter.
		Run(coord, "CALL duckskein_create_cluster('solo')");
		Run(coord, "SET duckskein_cluster = 'solo'");
		const auto single_before = ReadMetric(coord, "coordinator_local_fallback_single_worker");
		REQUIRE(GetText(coord, "SELECT count(*) FROM " + files) == "3000");
		REQUIRE(ReadMetric(coord, "coordinator_local_fallback_single_worker") == single_before + 1);
		REQUIRE(Rows(*Run(coord, "SELECT execution_mode, reason, cluster_name, workers_used "
		                         "FROM duckskein_last_placement()")) ==
		        vector<string> {"local | no part of it would run on several Workers | solo | 0"});

		// 3. Cluster whose Workers are all unavailable -> no_workers fallback + WARNING log.
		Run(coord, "CALL duckskein_stop_worker(1000)");
		const auto no_workers_before = ReadMetric(coord, "coordinator_local_fallback_no_workers");
		REQUIRE(GetText(coord, "SELECT count(*) FROM " + files) == "3000");
		REQUIRE(ReadMetric(coord, "coordinator_local_fallback_no_workers") == no_workers_before + 1);
		REQUIRE(Rows(*Run(coord, "SELECT execution_mode, reason, cluster_name FROM duckskein_last_placement()")) ==
		        vector<string> {"local | no Worker is available | solo"});
		REQUIRE(std::stoull(GetText(coord,
		                            "SELECT count(*) FROM duckdb_logs() "
		                            "WHERE log_level = 'WARNING' AND message LIKE '%no Worker is available%'")) >= 1);
		REQUIRE(ReadMetric(coord, "coordinator_local_fallback_no_workers") +
		            ReadMetric(coord, "coordinator_local_fallback_single_worker") +
		            ReadMetric(coord, "coordinator_local_fallback_unsupported") ==
		        ReadMetric(coord, "coordinator_local_fallbacks"));
	}
}

TEST_CASE("Idle pooled connections and heartbeats never pin DatabaseInstance alive on teardown", "[cluster][pool]") {
	weak_ptr<DatabaseInstance> weak_coord;
	weak_ptr<DatabaseInstance> weak_worker;
	{
		TestDirectory dir;
		TestCluster cluster(2);
		weak_coord = cluster.Instance(0).instance;
		weak_worker = cluster.Instance(1).instance;
		auto &coord = cluster.Coordinator();
		const auto manager = ClusterManager::Get(*cluster.Instance(0).instance);
		manager->SetHeartbeatInterval(std::chrono::milliseconds(15));
		REQUIRE(manager->WaitForHeartbeatTick(manager->HeartbeatTicks() + 2, std::chrono::seconds(5)));
		for (idx_t i = 0; i < 4; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range AS id, range %% 10 AS k FROM range(%llu, %llu)) TO '%s'",
			                              i * 200, (i + 1) * 200, dir.Path(StringUtil::Format("t_%llu.parquet", i))));
		}
		cluster.Compare("SELECT k, count(*) FROM '" + dir.Path("t_*.parquet") + "' GROUP BY k ORDER BY k",
		                /*ordered=*/true);
		REQUIRE(PeerMultiplexer::Get(*cluster.Instance(0).instance)->ChannelCount() >= 1);
	}
	// Both DatabaseInstances must be destroyed immediately with zero reference-cycle leaks.
	REQUIRE(weak_coord.expired());
	REQUIRE(weak_worker.expired());
}

TEST_CASE("Worker crash mid-prepare on reused socket or before JOIN_QUERY reports WORKER_LOST (DSK-FAIL-008)",
          "[cluster][pool]") {
	TestDirectory dir;
	TestCluster cluster(2);
	auto &coord = cluster.Coordinator();
	for (idx_t i = 0; i < 4; i++) {
		Run(coord, StringUtil::Format("COPY (SELECT range AS id, range %% 10 AS k FROM range(%llu, %llu)) TO '%s'",
		                              i * 200, (i + 1) * 200, dir.Path(StringUtil::Format("w_%llu.parquet", i))));
	}
	const string files = "'" + dir.Path("w_*.parquet") + "'";

	SECTION("Worker dying after accepting START_QUERY on reused pooled socket reports WORKER_LOST") {
		auto listener = make_uniq<TcpListener>(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const string ep = listener->BoundEndpoint().ToString();
		std::mutex listener_lock;
		std::thread dying([&]() {
			unique_ptr<TcpStream> stream;
			{
				// Hold a raw pointer only while blocking in Accept(); Stop() wakes Accept() before destruction.
				stream = listener->Accept();
			}
			if (!stream) {
				return;
			}
			Frame f;
			// 1. Reply to duckskein_add_worker's HELLO and keep the socket open so the Coordinator pools it.
			if (!stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS) ||
			    static_cast<MessageType>(f.type) != MessageType::HELLO) {
				return;
			}
			HelloReply reply;
			reply.build_id = LocalBuildId();
			const auto encoded = EncodeMessage(reply);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), encoded->GetData(),
			                   encoded->GetPosition(), Link::DEFAULT_TIMEOUT_MS, f.stream_id);
			// 2. Accept START_QUERY on the reused socket, then close both the listening socket and stream before
			// QUERY_READY (simulating SIGKILL mid-prepare so attempt 1's fresh dial gets ECONNREFUSED).
			if (!stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS) ||
			    static_cast<MessageType>(f.type) != MessageType::START_QUERY) {
				return;
			}
			{
				std::lock_guard<std::mutex> guard(listener_lock);
				listener.reset();
			}
			stream.reset();
		});
		struct JoinGuard {
			std::mutex &mu;
			unique_ptr<TcpListener> &l;
			std::thread &t;
			~JoinGuard() {
				{
					std::lock_guard<std::mutex> guard(mu);
					if (l) {
						l->Stop();
					}
				}
				if (t.joinable()) {
					t.join();
				}
			}
		} guard {listener_lock, listener, dying};

		Run(coord, "CALL duckskein_add_worker('test', '" + ep + "')");
		const auto err = cluster.FailDistributed("SELECT k, count(*) FROM " + files + " GROUP BY k");
		REQUIRE_THAT(err, Catch::Matchers::Contains("WORKER_LOST"));
		REQUIRE_THAT(err, Catch::Matchers::Contains(ep));
		REQUIRE_FALSE(StringUtil::Contains(err, "WORKER_UNAVAILABLE"));
		REQUIRE(GetText(coord, "SELECT available FROM duckskein_workers('test') WHERE endpoint = '" + ep + "'") ==
		        "false");
	}

	SECTION("Peer refusing JOIN_QUERY after RUN_QUERY reports WORKER_LOST without blacklisting healthy peer") {
		// Ensure the mock endpoint sorts after BOTH real Workers so Worker 1 (in a separate DatabaseInstance with no
		// existing multiplexed channel to the mock) always initiates a fresh JOIN_QUERY dial to it.
		const string max_worker = std::max(cluster.Endpoint(0), cluster.Endpoint(1));
		unique_ptr<TcpListener> listener;
		vector<unique_ptr<TcpListener>> held;
		for (idx_t attempt = 0; attempt < 64; attempt++) {
			auto candidate = make_uniq<TcpListener>(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			if (candidate->BoundEndpoint().ToString() > max_worker) {
				listener = std::move(candidate);
				break;
			}
			held.push_back(std::move(candidate));
		}
		held.clear();
		REQUIRE(listener != nullptr);
		const string ep = listener->BoundEndpoint().ToString();
		std::mutex listener_lock;
		std::thread peer_die_before_join([&]() {
			auto stream = listener->Accept();
			if (!stream) {
				return;
			}
			Frame f;
			while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
				const auto t = static_cast<MessageType>(f.type);
				if (t == MessageType::HELLO) {
					HelloReply reply;
					reply.build_id = LocalBuildId();
					const auto encoded = EncodeMessage(reply);
					stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), encoded->GetData(),
					                   encoded->GetPosition(), Link::DEFAULT_TIMEOUT_MS, f.stream_id);
				} else if (t == MessageType::START_QUERY) {
					// Destroy the listening socket so JOIN_QUERY gets immediate ECONNREFUSED, then send QUERY_READY so
					// the Coordinator issues RUN_QUERY while keeping the Coordinator link alive until STOP_QUERY.
					{
						std::lock_guard<std::mutex> guard(listener_lock);
						listener.reset();
					}
					stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
					                   Link::DEFAULT_TIMEOUT_MS, f.stream_id);
				} else if (t == MessageType::STOP_QUERY) {
					stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
					                   Link::DEFAULT_TIMEOUT_MS, f.stream_id);
					return;
				}
			}
		});
		struct JoinGuard {
			std::mutex &mu;
			unique_ptr<TcpListener> &l;
			std::thread &t;
			~JoinGuard() {
				{
					std::lock_guard<std::mutex> guard(mu);
					if (l) {
						l->Stop();
					}
				}
				if (t.joinable()) {
					t.join();
				}
			}
		} guard {listener_lock, listener, peer_die_before_join};

		Run(coord, "CALL duckskein_add_worker('test', '" + ep + "')");
		const auto err = cluster.FailDistributed("SELECT k, count(*) FROM " + files + " GROUP BY k");
		REQUIRE_THAT(err, Catch::Matchers::Contains("WORKER_LOST"));
		REQUIRE_THAT(err, Catch::Matchers::Contains(ep));
		REQUIRE_FALSE(StringUtil::Contains(err, "WORKER_UNAVAILABLE"));
		// Healthy peer Workers (positions 0 and 1) must remain available!
		REQUIRE(GetText(coord, "SELECT count(*) FROM duckskein_workers('test') WHERE available AND endpoint <> '" + ep +
		                           "'") == "2");
	}

	SECTION("Peer dying mid-JOIN_QUERY on reused pooled socket preserves WORKER_LOST on retry failure") {
		const string max_worker = std::max(cluster.Endpoint(0), cluster.Endpoint(1));
		unique_ptr<TcpListener> listener;
		vector<unique_ptr<TcpListener>> held;
		for (idx_t attempt = 0; attempt < 64; attempt++) {
			auto candidate = make_uniq<TcpListener>(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			if (candidate->BoundEndpoint().ToString() > max_worker) {
				listener = std::move(candidate);
				break;
			}
			held.push_back(std::move(candidate));
		}
		held.clear();
		REQUIRE(listener != nullptr);
		const string ep = listener->BoundEndpoint().ToString();
		std::mutex listener_lock;
		std::thread peer_die_reused([&]() {
			HelloReply reply;
			reply.build_id = LocalBuildId();
			const auto encoded = EncodeMessage(reply);

			// 1st connection: Instance 0 (Coordinator) HELLO -> reused for START_QUERY.
			auto coord_stream = listener->Accept();
			if (!coord_stream) {
				return;
			}
			Frame f;
			if (!coord_stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS) ||
			    static_cast<MessageType>(f.type) != MessageType::HELLO) {
				return;
			}
			coord_stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), encoded->GetData(),
			                         encoded->GetPosition(), Link::DEFAULT_TIMEOUT_MS, f.stream_id);

			// 2nd connection: Instance 1 (Worker 1) pre-warmed HELLO -> reused by Worker 1 for JOIN_QUERY.
			auto peer_stream = listener->Accept();
			if (!peer_stream) {
				return;
			}
			if (!peer_stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS) ||
			    static_cast<MessageType>(f.type) != MessageType::HELLO) {
				return;
			}
			peer_stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), encoded->GetData(),
			                        encoded->GetPosition(), Link::DEFAULT_TIMEOUT_MS, f.stream_id);

			while (coord_stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
				const auto t = static_cast<MessageType>(f.type);
				if (t == MessageType::START_QUERY) {
					coord_stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
					                         Link::DEFAULT_TIMEOUT_MS, f.stream_id);
					// Wait for JOIN_QUERY on Worker 1's reused persistent channel, then destroy listener and drop
					// peer_stream so Worker 1's attempt 0 gets WORKER_LOST and attempt 1 gets ECONNREFUSED.
					Frame jf;
					if (peer_stream->ReadFrame(Allocator::DefaultAllocator(), jf, Link::DEFAULT_TIMEOUT_MS) &&
					    static_cast<MessageType>(jf.type) == MessageType::JOIN_QUERY) {
						{
							std::lock_guard<std::mutex> guard(listener_lock);
							listener.reset();
						}
						peer_stream.reset();
					}
				} else if (t == MessageType::STOP_QUERY) {
					coord_stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
					                         Link::DEFAULT_TIMEOUT_MS, f.stream_id);
					return;
				}
			}
		});
		struct JoinGuard {
			std::mutex &mu;
			unique_ptr<TcpListener> &l;
			std::thread &t;
			~JoinGuard() {
				{
					std::lock_guard<std::mutex> guard(mu);
					if (l) {
						l->Stop();
					}
				}
				if (t.joinable()) {
					t.join();
				}
			}
		} guard {listener_lock, listener, peer_die_reused};

		Run(coord, "CALL duckskein_add_worker('test', '" + ep + "')");
		// Pre-warm Worker 1's persistent PeerMultiplexer channel to `ep` so Worker 1 reuses it for JOIN_QUERY.
		PeerMultiplexer::Get(*cluster.Instance(1).instance)->SendHello(ep, TransportSettings(), 5000);

		const auto err = cluster.FailDistributed("SELECT k, count(*) FROM " + files + " GROUP BY k");
		REQUIRE_THAT(err, Catch::Matchers::Contains("WORKER_LOST"));
		REQUIRE_THAT(err, Catch::Matchers::Contains(ep));
		REQUIRE_FALSE(StringUtil::Contains(err, "WORKER_UNAVAILABLE"));
	}
}
