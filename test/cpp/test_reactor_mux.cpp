#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parallel/event.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/pipeline_event.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/cluster/cluster_config.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_sink.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/session_semantics.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/endpoint.hpp"
#include "duckskein/network/io_reactor.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein_extension.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <fcntl.h>
#include <future>
#include <mutex>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

const TransportSettings kPlainTransportSettings {};

template <class CONDITION>
void WaitUntil(CONDITION &&condition, std::chrono::seconds limit = std::chrono::seconds(15)) {
	const auto deadline = std::chrono::steady_clock::now() + limit;
	while (!condition()) {
		if (std::chrono::steady_clock::now() >= deadline) {
			FAIL("timed out waiting for condition");
		}
		std::this_thread::yield();
	}
}

uint64_t MetricVal(DatabaseInstance &db, const string &name) {
	for (const auto &entry : MetricsRegistry::Get(db)->Snapshot(db)) {
		if (entry.name == name) {
			return entry.value;
		}
	}
	FAIL("metric not found: " << name);
	return 0;
}

class WakeFlagTask : public Task {
public:
	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Deschedule() override {
	}
	void Reschedule() override {
		woken.fetch_add(1, std::memory_order_acq_rel);
	}
	string TaskType() const override {
		return "WakeFlagTask";
	}
	std::atomic<idx_t> woken {0};
};

class SocketPairHandler : public ReactorHandler {
public:
	explicit SocketPairHandler(int fd_p) : fd(fd_p) {
		const int flags = ::fcntl(fd, F_GETFL, 0);
		REQUIRE(flags >= 0);
		REQUIRE(::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0);
	}
	~SocketPairHandler() override {
		if (fd >= 0) {
			::close(fd);
		}
	}

	int Fd() const override {
		return fd;
	}
	uint32_t DesiredEvents() const override {
		return REACTOR_READ | (want_write.load(std::memory_order_acquire) ? REACTOR_WRITE : 0);
	}
	bool OnReadable() override {
		char buf[64];
		while (true) {
			const auto n = ::recv(fd, buf, sizeof(buf), 0);
			if (n > 0) {
				std::lock_guard<std::mutex> guard(lock);
				received.append(buf, static_cast<size_t>(n));
				cv.notify_all();
			} else if (n == 0) {
				return false;
			} else if (errno == EAGAIN || errno == EWOULDBLOCK) {
				return true;
			} else if (errno != EINTR) {
				return false;
			}
		}
	}
	bool OnWritable() override {
		want_write.store(false, std::memory_order_release);
		writable_calls.fetch_add(1, std::memory_order_relaxed);
		return true;
	}
	bool OnWakeup() override {
		wakeup_calls.fetch_add(1, std::memory_order_relaxed);
		return true;
	}
	void OnClosed(const ErrorData &error) override {
		std::lock_guard<std::mutex> guard(lock);
		closed = true;
		close_error = error;
		cv.notify_all();
	}

	string WaitForBytes(idx_t count) {
		std::unique_lock<std::mutex> guard(lock);
		REQUIRE(cv.wait_for(guard, std::chrono::seconds(10), [&]() { return received.size() >= count || closed; }));
		return received;
	}
	void WaitClosed() {
		std::unique_lock<std::mutex> guard(lock);
		REQUIRE(cv.wait_for(guard, std::chrono::seconds(10), [&]() { return closed; }));
	}

	int fd = -1;
	std::atomic<bool> want_write {true};
	std::atomic<idx_t> writable_calls {0};
	std::atomic<idx_t> wakeup_calls {0};
	std::mutex lock;
	std::condition_variable cv;
	string received;
	bool closed = false;
	ErrorData close_error;
};

} // namespace

TEST_CASE("IoReactor dispatches socket I/O, wakeups, timers, cancellation, and clean teardown (DSK-EXCHANGE-001)",
          "[reactor][mux]") {
	IoReactor reactor(2);
	REQUIRE(reactor.ShardCount() == 2);
	REQUIRE(reactor.ActiveConnections() == 0);

	SECTION("Socket read, write, wakeup, and explicit removal") {
		int fds[2] = {-1, -1};
		REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
		auto handler = make_shared_ptr<SocketPairHandler>(fds[0]);
		const uint64_t handle = reactor.Register(handler);
		REQUIRE(handle != 0);

		WaitUntil([&]() { return reactor.ActiveConnections() == 1 && handler->writable_calls.load() >= 1; });
		reactor.Notify(handle);
		WaitUntil([&]() { return handler->wakeup_calls.load() >= 1; });

		const string msg = "hello_reactor";
		REQUIRE(::send(fds[1], msg.data(), msg.size(), 0) == static_cast<ssize_t>(msg.size()));
		REQUIRE(handler->WaitForBytes(msg.size()) == msg);

		reactor.Remove(handle);
		handler->WaitClosed();
		WaitUntil([&]() { return reactor.ActiveConnections() == 0; });
		::close(fds[1]);
	}

	SECTION("One-shot timers fire and cancelled timers do not fire") {
		std::promise<void> fired;
		auto fired_fut = fired.get_future();
		const auto now = std::chrono::steady_clock::now();
		const uint64_t t1 = reactor.ScheduleTimer(now + std::chrono::milliseconds(15), [&]() { fired.set_value(); });
		REQUIRE(t1 != 0);

		std::atomic<bool> cancelled_fired {false};
		const uint64_t t2 =
		    reactor.ScheduleTimer(now + std::chrono::milliseconds(50), [&]() { cancelled_fired.store(true); });
		REQUIRE(t2 != 0);
		reactor.CancelTimer(t2);
		// Re-cancelling an unknown/already-cancelled timer is a safe no-op.
		reactor.CancelTimer(t2);
		reactor.CancelTimer(0);

		REQUIRE(fired_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		fired_fut.get();

		// Schedule a second timer after t2's original deadline to prove t2 did not fire.
		std::promise<void> after_t2;
		auto after_fut = after_t2.get_future();
		reactor.ScheduleTimer(now + std::chrono::milliseconds(70), [&]() { after_t2.set_value(); });
		REQUIRE(after_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		after_fut.get();
		REQUIRE_FALSE(cancelled_fired.load());
	}

	SECTION("Stop rejects new registrations/timers and releases DatabaseInstance cleanly") {
		reactor.Stop();
		REQUIRE(reactor.ScheduleTimer(std::chrono::steady_clock::now(), []() {}) == 0);
		int fds[2] = {-1, -1};
		REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
		auto handler = make_shared_ptr<SocketPairHandler>(fds[0]);
		REQUIRE(reactor.Register(handler) == 0);
		::close(fds[1]);

		weak_ptr<DatabaseInstance> weak_db;
		{
			DuckDB db(nullptr);
			db.LoadStaticExtension<DuckskeinExtension>();
			weak_db = db.instance;
			auto r = IoReactor::Get(*db.instance);
			auto mux = PeerMultiplexer::Get(*db.instance);
			REQUIRE(r != nullptr);
			REQUIRE(mux != nullptr);
		}
		REQUIRE(weak_db.expired());
	}
}

TEST_CASE("PeerMultiplexer multiplexes concurrent plaintext and mTLS queries over single sockets (DSK-EXCHANGE-012)",
          "[reactor][mux]") {
	for (const bool use_tls : {false, true}) {
		DYNAMIC_SECTION((use_tls ? "mTLS" : "plaintext")) {
			unique_ptr<TestCertificates> certs;
			TransportSettings transport;
			if (use_tls) {
				certs = make_uniq<TestCertificates>();
				transport = certs->Node();
			}
			TestCluster cluster(3, 2, transport);
			TestDirectory dir;
			auto &coord = cluster.Coordinator();
			for (idx_t f = 0; f < 6; f++) {
				Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 500 AS id, (range %% 17)::BIGINT AS k "
				                              "FROM range(500)) TO '%s'",
				                              f, dir.Path(StringUtil::Format("f_%llu.parquet", f))));
			}
			Run(coord, "CREATE VIEW t AS FROM '" + dir.Path("f_*.parquet") + "'");

			const string sql = "SELECT a.k, count(*), sum(a.id + b.id) FROM t a JOIN t b ON a.id = b.id "
			                   "GROUP BY a.k ORDER BY a.k";
			Run(coord, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*Run(coord, sql));

			// Warm up persistent multiplexed channels between Coordinator and all 3 Workers (plus Worker-to-Worker).
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);

			auto &coord_db = *cluster.Instance(0).instance;
			const auto coord_opened_before = MetricVal(coord_db, "transport_connections_opened");
			const auto coord_reused_before = MetricVal(coord_db, "transport_connections_reused");

			// Launch 4 concurrent distributed queries simultaneously; all share the already-open multiplexed sockets.
			// Use Connection::Query directly on worker threads (Catch2 macros inside Run() are not thread-safe).
			constexpr idx_t CONCURRENT = 4;
			vector<std::future<vector<string>>> futs;
			futs.reserve(CONCURRENT);
			for (idx_t q = 0; q < CONCURRENT; q++) {
				futs.push_back(std::async(std::launch::async, [&]() {
					Connection c(cluster.Instance(0));
					auto set_res = c.Query("SET duckskein_execution = 'force'");
					if (set_res->HasError()) {
						throw std::runtime_error(set_res->GetError());
					}
					auto res = c.Query(sql);
					if (res->HasError()) {
						throw std::runtime_error(res->GetError());
					}
					return Rows(*res);
				}));
			}
			for (auto &fut : futs) {
				REQUIRE(fut.get() == expected);
			}

			// Zero new Coordinator TCP/mTLS sockets needed while multiplexing 4 concurrent queries!
			REQUIRE(MetricVal(coord_db, "transport_connections_opened") == coord_opened_before);
			REQUIRE(MetricVal(coord_db, "transport_connections_reused") >= coord_reused_before + CONCURRENT * 3);
		}
	}
}

TEST_CASE("MuxConnection isolates per-stream OOM draining, START_QUERY OOM, and per-stream timeouts (DSK-EXCHANGE-012)",
          "[reactor][mux]") {
	SECTION("Per-stream OOM drains wire payload without breaking sibling streams on the same MuxConnection") {
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto ep = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		DuckDB client_db(nullptr);
		client_db.LoadStaticExtension<DuckskeinExtension>();
		auto mux = PeerMultiplexer::Get(*client_db.instance);
		auto &alloc = BufferAllocator::Get(*client_db.instance);

		// Open Stream 1 (a real WorkerQuery stream) on a persistent MuxConnection.
		StartQueryMessage start;
		start.query_id = "mux_oom_stream1";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {ep};
		std::promise<void> got_ready;
		auto ready_fut = got_ready.get_future();
		std::promise<string> got_failed;
		auto failed_fut = got_failed.get_future();
		std::promise<void> got_stopped;
		auto stopped_fut = got_stopped.get_future();
		std::once_flag ready_once, fail_once, stop_once;

		auto stream1 = mux->OpenStream(
		    ep, TransportSettings(), alloc, Link::DEFAULT_TIMEOUT_MS,
		    [&](MessageType type, AllocatedData payload) {
			    if (type == MessageType::QUERY_READY) {
				    std::call_once(ready_once, [&]() { got_ready.set_value(); });
			    } else if (type == MessageType::QUERY_FAILED) {
				    const auto msg = DecodeMessage<QueryFailedMessage>(payload).error.Message();
				    std::call_once(fail_once, [&]() { got_failed.set_value(msg); });
			    } else if (type == MessageType::QUERY_STOPPED) {
				    std::call_once(stop_once, [&]() { got_stopped.set_value(); });
			    }
		    },
		    [](const MuxStreamCloseInfo &) {}, /*allow_reuse=*/true, MessageType::START_QUERY, EncodeMessage(start),
		    /*send_initial=*/true);
		REQUIRE(ready_fut.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
		ready_fut.get();

		// Lower Worker memory_limit and send an oversized EXCHANGE_ROWS frame on stream1 to trigger incremental OOM.
		Run(worker_con, "SET memory_limit = '100KB'");
		auto oversized = make_shared_ptr<MemoryStream>(256ULL * 1024ULL);
		const vector<data_t> zeros(256ULL * 1024ULL, 0);
		oversized->WriteData(zeros.data(), zeros.size());
		stream1->Send(MessageType::EXCHANGE_ROWS, oversized);

		REQUIRE(failed_fut.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
		REQUIRE_THAT(failed_fut.get(), Contains("Out of Memory"));
		REQUIRE(stopped_fut.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
		stopped_fut.get();
		stream1->Close(/*clean=*/true);

		// Restore memory limit and prove the SAME persistent MuxConnection still serves HELLO cleanly!
		Run(worker_con, "SET memory_limit = '1GB'");
		const auto opened_before = MetricVal(*client_db.instance, "transport_connections_opened");
		const auto reply_bytes =
		    mux->SendHello(ep, TransportSettings(), 5000, nullptr, MetricsRegistry::Get(*client_db.instance).get());
		const auto reply = DecodeMessage<HelloReply>(reply_bytes);
		REQUIRE(reply.build_id == LocalBuildId());
		REQUIRE(reply.active_queries == 0);
		REQUIRE(MetricVal(*client_db.instance, "transport_connections_opened") == opened_before);
	}

	SECTION("Unmatched START_QUERY read OOM returns QUERY_FAILED + QUERY_STOPPED cleanly") {
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto ep = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");
		Run(worker_con, "SET memory_limit = '100KB'");

		DuckDB client_db(nullptr);
		client_db.LoadStaticExtension<DuckskeinExtension>();
		auto mux = PeerMultiplexer::Get(*client_db.instance);
		auto &alloc = BufferAllocator::Get(*client_db.instance);

		auto big_start = make_shared_ptr<MemoryStream>(256ULL * 1024ULL);
		const vector<data_t> zeros(256ULL * 1024ULL, 0);
		big_start->WriteData(zeros.data(), zeros.size());

		std::promise<string> got_failed;
		auto failed_fut = got_failed.get_future();
		std::promise<void> got_stopped;
		auto stopped_fut = got_stopped.get_future();
		std::once_flag fail_once, stop_once;

		auto stream = mux->OpenStream(
		    ep, TransportSettings(), alloc, Link::DEFAULT_TIMEOUT_MS,
		    [&](MessageType type, AllocatedData payload) {
			    if (type == MessageType::QUERY_FAILED) {
				    const auto msg = DecodeMessage<QueryFailedMessage>(payload).error.Message();
				    std::call_once(fail_once, [&]() { got_failed.set_value(msg); });
			    } else if (type == MessageType::QUERY_STOPPED) {
				    std::call_once(stop_once, [&]() { got_stopped.set_value(); });
			    }
		    },
		    [](const MuxStreamCloseInfo &) {}, /*allow_reuse=*/false, MessageType::START_QUERY, big_start,
		    /*send_initial=*/true);
		REQUIRE(failed_fut.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
		REQUIRE_THAT(failed_fut.get(), Contains("Out of Memory"));
		REQUIRE(stopped_fut.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
		stopped_fut.get();
		stream->Close(/*clean=*/true);
		Run(worker_con, "SET memory_limit = '1GB'");
	}

	SECTION("Short-timeout stream expires without closing a healthy longer-timeout sibling stream") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const string ep = listener.BoundEndpoint().ToString();
		std::promise<void> release_reply;
		auto release_fut = release_reply.get_future();
		std::atomic<bool> stop_srv {false};
		auto srv = std::async(std::launch::async, [&]() -> bool {
			auto stream = listener.Accept();
			if (!stream) {
				return false;
			}
			Frame f1, f2;
			if (!stream->ReadFrame(Allocator::DefaultAllocator(), f1, 5000) ||
			    !stream->ReadFrame(Allocator::DefaultAllocator(), f2, 5000)) {
				return false;
			}
			// Wait until the short-timeout stream (f2) times out on the client, then reply on stream 1 (f1).
			release_fut.wait();
			if (!stop_srv) {
				HelloReply reply;
				reply.build_id = LocalBuildId();
				WriteMessage(*stream, MessageType::HELLO_REPLY, reply, f1.stream_id);
			}
			return true;
		});

		DuckDB client_db(nullptr);
		client_db.LoadStaticExtension<DuckskeinExtension>();
		auto mux = PeerMultiplexer::Get(*client_db.instance);
		auto &alloc = BufferAllocator::Get(*client_db.instance);

		std::promise<MessageType> s1_reply;
		auto s1_fut = s1_reply.get_future();
		std::promise<string> s2_err;
		auto s2_fut = s2_err.get_future();
		std::once_flag s1_once, s2_once;

		auto s1 = mux->OpenStream(
		    ep, TransportSettings(), alloc, /*timeout_ms=*/10000,
		    [&](MessageType type, AllocatedData) { std::call_once(s1_once, [&]() { s1_reply.set_value(type); }); },
		    [&](const MuxStreamCloseInfo &info) {
			    if (info.error.HasError()) {
				    std::call_once(s1_once, [&]() { s1_reply.set_value(MessageType::QUERY_FAILED); });
			    }
		    },
		    /*allow_reuse=*/true, MessageType::HELLO, nullptr, /*send_initial=*/true);

		auto s2 = mux->OpenStream(
		    ep, TransportSettings(), alloc, /*timeout_ms=*/50, [](MessageType, AllocatedData) {},
		    [&](const MuxStreamCloseInfo &info) {
			    std::call_once(s2_once, [&]() { s2_err.set_value(info.error.Message()); });
		    },
		    /*allow_reuse=*/true, MessageType::HELLO, nullptr, /*send_initial=*/true);
		REQUIRE(s2->WasConnectionReused());

		REQUIRE(s2_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		REQUIRE_THAT(s2_fut.get(), Contains("no progress for 50 ms"));

		// Now let the server answer stream 1 on the STILL-ALIVE TCP socket!
		release_reply.set_value();
		REQUIRE(s1_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		REQUIRE(s1_fut.get() == MessageType::HELLO_REPLY);
		s1->Close(/*clean=*/true);
		stop_srv = true;
		REQUIRE(srv.get());
	}

	SECTION("SendHello honours cancellation, rejects oversized HELLO_REPLY, and global TLS SET retires idle channels") {
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto ep = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		DuckDB client_db(nullptr);
		client_db.LoadStaticExtension<DuckskeinExtension>();
		Connection client_con(client_db);
		auto mux = PeerMultiplexer::Get(*client_db.instance);

		// Pre-cancelled SendHello fails immediately without network I/O.
		std::atomic<bool> cancel {true};
		REQUIRE_THROWS_WITH(mux->SendHello(ep, TransportSettings(), 5000, &cancel), Contains("cancelled"));

		// Warm up an idle channel, then mutate global TLS setting -> InvalidateTransportCache retires idle channel.
		const auto reply = DecodeMessage<HelloReply>(mux->SendHello(ep, TransportSettings(), 5000));
		REQUIRE(reply.build_id == LocalBuildId());
		const auto opened_before = MetricVal(*client_db.instance, "transport_connections_opened");
		Run(client_con, "SET GLOBAL duckskein_tls_cert_path = ''");
		const auto reply2 = DecodeMessage<HelloReply>(
		    mux->SendHello(ep, TransportSettings(), 5000, nullptr, MetricsRegistry::Get(*client_db.instance).get()));
		REQUIRE(reply2.build_id == LocalBuildId());
		REQUIRE(MetricVal(*client_db.instance, "transport_connections_opened") == opened_before + 1);

		// Oversized HELLO_REPLY (> 64 KiB) is rejected by MuxConnection header limit.
		TcpListener rogue(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto rogue_srv = std::async(std::launch::async, [&]() {
			auto s = rogue.Accept();
			if (!s) {
				return;
			}
			Frame req;
			if (!s->ReadFrame(Allocator::DefaultAllocator(), req, 5000)) {
				return;
			}
			const vector<data_t> huge(MuxConnection::MAX_HELLO_PAYLOAD_BYTES + 64, 0);
			try {
				s->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), huge.data(), huge.size(), 5000,
				              req.stream_id);
			} catch (const std::exception &) {
			}
		});
		REQUIRE_THROWS_WITH(mux->SendHello(rogue.BoundEndpoint().ToString(), TransportSettings(), 5000),
		                    Contains("not a message of this version"));
		rogue_srv.get();
	}
}

TEST_CASE("Native TaskScheduler stages, OrderedExchangeSink, and error preservation work under threads=1 and threads=4 "
          "(DSK-WRITE-001, DSK-EXCHANGE-005)",
          "[reactor][mux]") {
	for (const idx_t threads : {idx_t(1), idx_t(4)}) {
		DYNAMIC_SECTION("threads=" << threads) {
			TestCluster cluster(3, threads);
			TestDirectory dir;
			auto &coord = cluster.Coordinator();
			for (idx_t f = 0; f < 6; f++) {
				Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 400 AS id, (range %% 11)::BIGINT AS g, "
				                              "repeat('v', 64) || range::VARCHAR AS pad FROM range(400)) TO '%s'",
				                              f, dir.Path(StringUtil::Format("ord_%llu.parquet", f))));
			}
			Run(coord, "CREATE VIEW src AS FROM '" + dir.Path("ord_*.parquet") + "'");
			Run(coord, "SET duckskein_exchange_credit_bytes = 1048576");

			// Ordered GATHER (BATCH_INDEX_ORDERED), RANGE ORDER BY, materialized CTE, and window function.
			cluster.Compare("SELECT id, pad FROM src ORDER BY id", /*ordered=*/true);
			cluster.Compare("(SELECT id FROM src WHERE id < 50 ORDER BY id) UNION ALL "
			                "(SELECT id FROM src WHERE id >= 2350 ORDER BY id DESC)",
			                /*ordered=*/true);
			cluster.Compare("WITH m AS MATERIALIZED (SELECT g, sum(id) AS s FROM src GROUP BY g) "
			                "SELECT a.g, a.s + b.s FROM m a JOIN m b ON a.g = b.g ORDER BY a.g",
			                /*ordered=*/true);
			cluster.Compare("SELECT id, sum(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) "
			                "FROM src ORDER BY id LIMIT 100",
			                /*ordered=*/true);

			// SQL error inside an ordered stage preserves exact error (never masked by InterruptException).
			REQUIRE_THAT(
			    cluster.FailDistributed("SELECT CASE WHEN id = 1234 THEN error('ordered_stage_boom') ELSE pad END "
			                            "FROM src ORDER BY id"),
			    Contains("ordered_stage_boom"));
		}
	}
}

TEST_CASE("OrderedExchangeInput prevents deadlocks on CloseAll, low consumer threads, and Fail/Close wakes "
          "(DSK-EXCHANGE-005, DSK-EXCHANGE-014)",
          "[reactor][mux][exchange]") {
	SECTION("Fail() and CloseProducers() wake a reader parked on queue.last->blocked_reader") {
		for (const bool test_fail : {true, false}) {
			DYNAMIC_SECTION((test_fail ? "Fail" : "CloseAll")) {
				vector<ExchangeInput::Producer> producers(2);
				std::atomic<idx_t> close_calls {0};
				for (auto &p : producers) {
					p.grant_credit = [](idx_t) {
					};
					p.close = [&]() {
						close_calls.fetch_add(1);
					};
				}
				OrderedExchangeInput input(std::move(producers), /*window_bytes=*/1024 * 1024, /*threads=*/2);

				// Push one chunk to producer 0 and pop it so reader.batch == queue.last (now empty).
				auto chunk = make_uniq<DataChunk>();
				chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
				chunk->data[0].Append(Value::BIGINT(7));
				chunk->CheckCardinality(1);
				input.Push(0, ExchangeRows {std::move(chunk), AllocatedData(), 1, 64});

				ExchangeReader reader;
				ExchangeRows out;
				auto wake_task = make_shared_ptr<WakeFlagTask>();
				InterruptState istate {weak_ptr<Task>(wake_task)};
				REQUIRE(input.Pop(reader, out, istate) == ExchangePopResult::ROWS);
				REQUIRE(out.count == 1);

				// Second Pop parks `istate` inside `queue.last->blocked_reader`.
				REQUIRE(input.Pop(reader, out, istate) == ExchangePopResult::BLOCKED);
				REQUIRE(wake_task->woken.load() == 0);

				if (test_fail) {
					input.Fail(ErrorData(IOException("synthetic_fail")));
					REQUIRE(wake_task->woken.load() == 1);
					REQUIRE_THROWS_WITH(input.Pop(reader, out, istate), Contains("synthetic_fail"));
				} else {
					input.CloseAll();
					REQUIRE(wake_task->woken.load() == 1);
					REQUIRE(close_calls.load() == 2);
					REQUIRE(input.Pop(reader, out, istate) == ExchangePopResult::FINISHED);
				}
			}
		}
	}

	SECTION(
	    "OrderedExchangeInput spills unread higher producers into BufferManager when consumer_threads < producers") {
		DuckDB db(nullptr);
		auto &bm = BufferManager::GetBufferManager(*db.instance);
		const vector<LogicalType> types = {LogicalType::BIGINT};

		std::atomic<idx_t> p1_credit {0};
		vector<ExchangeInput::Producer> producers(2);
		producers[0].grant_credit = [](idx_t) {
		};
		producers[0].close = []() {
		};
		producers[1].grant_credit = [&](idx_t bytes) {
			p1_credit.fetch_add(bytes);
		};
		producers[1].close = []() {
		};

		constexpr idx_t WINDOW = 1024;
		OrderedExchangeInput input(std::move(producers), WINDOW, /*threads=*/1, nullptr, &bm, types);

		// Producer 1 pushes > WINDOW/2 bytes while NO reader is blocked on producer 0: credit backpressure MUST hold
		// (prevents paused cursors / LIMIT queries from spilling unboundedly).
		auto push_p1 = [&](int64_t v) {
			auto chunk = make_uniq<DataChunk>();
			chunk->Initialize(bm.GetBufferAllocator(), types);
			chunk->data[0].Append(Value::BIGINT(v));
			chunk->CheckCardinality(1);
			input.Push(1, ExchangeRows {std::move(chunk), AllocatedData(), 1, 256});
		};
		for (int64_t v = 100; v < 105; v++) {
			push_p1(v);
		}
		REQUIRE(p1_credit.load() == 0);

		// Once the single consumer thread blocks waiting on unfinished producer 0, buffered higher-producer rows spill
		// into BufferManager and return credit immediately (and subsequent pushes keep spilling while blocked).
		ExchangeReader reader;
		ExchangeRows rows;
		auto wake_task = make_shared_ptr<WakeFlagTask>();
		InterruptState istate {weak_ptr<Task>(wake_task)};
		REQUIRE(input.Pop(reader, rows, istate) == ExchangePopResult::BLOCKED);
		REQUIRE(p1_credit.load() == 256 * 5);

		for (int64_t v = 105; v < 110; v++) {
			push_p1(v);
		}
		REQUIRE(p1_credit.load() >= 256 * 8);
		input.Finish(1);

		// Now producer 0 pushes its rows (waking `reader`) and finishes.
		for (int64_t v = 0; v < 5; v++) {
			auto chunk = make_uniq<DataChunk>();
			chunk->Initialize(bm.GetBufferAllocator(), types);
			chunk->data[0].Append(Value::BIGINT(v));
			chunk->CheckCardinality(1);
			input.Push(0, ExchangeRows {std::move(chunk), AllocatedData(), 1, 64});
		}
		REQUIRE(wake_task->woken.load() == 1);
		input.Finish(0);

		// Single consumer thread drains producer 0 then spilled producer 1 in exact order!
		vector<int64_t> values;
		while (true) {
			const auto res = input.Pop(reader, rows, istate);
			if (res == ExchangePopResult::FINISHED) {
				break;
			}
			REQUIRE(res == ExchangePopResult::ROWS);
			REQUIRE(rows.chunk != nullptr);
			for (idx_t r = 0; r < rows.chunk->size(); r++) {
				values.push_back(rows.chunk->GetValue(0, r).GetValue<int64_t>());
			}
		}
		REQUIRE(values == vector<int64_t> {0, 1, 2, 3, 4, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109});
	}

	SECTION("Empty build side join above ordered exchange closes producers cleanly via CloseAll()") {
		TestCluster cluster(3, 1);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		for (idx_t f = 0; f < 6; f++) {
			Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 1000 AS id, repeat('a', 128) AS pad "
			                              "FROM range(1000)) TO '%s'",
			                              f, dir.Path(StringUtil::Format("j_%llu.parquet", f))));
		}
		Run(coord, "CREATE VIEW big AS FROM '" + dir.Path("j_*.parquet") + "'");
		Run(coord, "CREATE TABLE empty_dim (id BIGINT)");
		Run(coord, "SET duckskein_exchange_credit_bytes = 1048576");
		cluster.Compare("SELECT b.id FROM big b JOIN empty_dim d ON b.id = d.id ORDER BY b.id", /*ordered=*/true);
	}
}

TEST_CASE("Module 1 & 3B hardening: Endpoint, Error, Settings, ClusterConfig, Copy, WindowHalo, and SessionSemantics",
          "[reactor][mux]") {
	SECTION("Endpoint::Parse rejects embedded NUL and non-digit ports; AddWorker validates port and cluster pre-dial") {
		REQUIRE_THROWS(Endpoint::Parse(string("127.0.0.1:80\0x", 14)));
		REQUIRE_THROWS(Endpoint::Parse("127.0.0.1:+80"));
		REQUIRE_THROWS(Endpoint::Parse("127.0.0.1: 80"));
		REQUIRE_THROWS(Endpoint::Parse("127.0.0.1:80a"));

		TestCluster cluster(1);
		auto &con = cluster.Coordinator();
		REQUIRE_THAT(con.Query("CALL duckskein_add_worker('test', '127.0.0.1:0')")->GetError(),
		             Contains("non-zero port"));
		REQUIRE_THAT(con.Query("CALL duckskein_add_worker('no_such_cluster', '127.0.0.1:1')")->GetError(),
		             Contains("CLUSTER_NOT_FOUND"));
		REQUIRE_THAT(con.Query("CALL duckskein_add_worker('test', '" + cluster.Endpoint(0) + "')")->GetError(),
		             Contains("WORKER_ALREADY_EXISTS"));
	}

	SECTION("IsDuckSkeinError checks ExceptionType in addition to message prefix") {
		const ErrorData genuine = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "", "real");
		REQUIRE(IsDuckSkeinError(genuine, DuckSkeinErrorClass::WORKER_LOST));
		REQUIRE_FALSE(IsDuckSkeinError(genuine, DuckSkeinErrorClass::INVALID_ARGUMENT));

		const ErrorData spoofed(InvalidInputException("DuckSkein WORKER_LOST: spoofed"));
		REQUIRE_FALSE(IsDuckSkeinError(spoofed, DuckSkeinErrorClass::WORKER_LOST));
	}

	SECTION("Settings reject NULL execution mode and enforce bounds") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection con(db);
		REQUIRE(con.Query("SET duckskein_execution = NULL")->HasError());
		REQUIRE(con.Query("SET duckskein_exchange_credit_bytes = 1")->HasError());
	}

	SECTION("ClusterConfig rejects FIFO pipes, locked config, and WorkerServer TransportSettings mismatch") {
		TestDirectory dir;
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection con(db);

		const string fifo_path = dir.Path("config_fifo.json");
		REQUIRE(::mkfifo(fifo_path.c_str(), 0600) == 0);
		REQUIRE_THROWS(LoadClusterConfig(*db.instance, con.context.get(), fifo_path, /*verify_workers=*/false));

		// Save a valid plaintext config, start worker, then verify TransportSettings mismatch is rejected cleanly.
		Run(con, "CALL duckskein_create_cluster('c1')");
		const string cfg_path = dir.Path("saved.json");
		REQUIRE(SaveClusterConfig(*con.context, cfg_path) == 1);

		const TestCertificates certs;
		ClusterConfigEnvOverrides tls_override;
		tls_override.has_tls_cert_path = true;
		tls_override.tls_cert_path = certs.Node().tls_cert_path;
		tls_override.has_tls_key_path = true;
		tls_override.tls_key_path = certs.Node().tls_key_path;
		tls_override.has_tls_ca_path = true;
		tls_override.tls_ca_path = certs.Node().tls_ca_path;
		REQUIRE_THROWS_WITH(
		    LoadClusterConfig(*db.instance, con.context.get(), cfg_path, /*verify_workers=*/false, &tls_override),
		    Contains("different transport settings"));

		// Locked configuration blocks LoadClusterConfig cleanly.
		Run(con, "SET GLOBAL lock_configuration = true");
		REQUIRE_THROWS_WITH(LoadClusterConfig(*db.instance, con.context.get(), cfg_path, /*verify_workers=*/false),
		                    Contains("configuration has been locked"));
	}

	SECTION("DistributedCopy::Sink validates bounds, duplicates, overflow, NULLs, and negative stats") {
		TestDirectory dir;
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection con(db);
		Run(con, "CREATE TABLE src AS SELECT 1::BIGINT AS id");

		con.context->RunFunctionInTransaction([&]() {
			// WRITTEN_FILE_STATISTICS validation: NULL count, negative count, negative file_size, duplicate filename,
			// empty filename, oversized filename.
			Parser parser(*con.context);
			parser.ParseQuery("COPY (FROM src) TO '" + dir.Path("stats_copy") +
			                  "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &copy_op = phys->Root().Cast<PhysicalCopyToFile>();
			auto &dcopy = phys->Make<DistributedCopy>(copy_op, "stat_tag");
			ThreadContext thread_ctx(*con.context);
			ExecutionContext exec_ctx(*con.context, thread_ctx, nullptr);
			InterruptState interrupt;

			auto run_stat_chunk = [&](const Value &fname, const Value &cnt, const Value &fsize,
			                          bool use_signed_stats = false) {
				auto gstate = dcopy.GetGlobalSinkState(*con.context);
				auto lstate = dcopy.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*gstate, *lstate, interrupt};
				auto chunk_types = dcopy.types;
				if (use_signed_stats) {
					chunk_types[1] = LogicalType::BIGINT;
					if (chunk_types.size() >= 3) {
						chunk_types[2] = LogicalType::BIGINT;
					}
				}
				DataChunk ch;
				ch.Initialize(*con.context, chunk_types);
				ch.SetChildCardinality(1);
				for (idx_t c = 0; c < chunk_types.size(); c++) {
					ch.data[c].SetValue(0, Value(chunk_types[c]));
				}
				ch.data[0].SetValue(0, fname);
				ch.data[1].SetValue(0, cnt);
				if (chunk_types.size() >= 3) {
					ch.data[2].SetValue(0, fsize);
				}
				dcopy.Sink(exec_ctx, ch, in);
			};

			REQUIRE_THROWS_WITH(run_stat_chunk(Value(""), Value::UBIGINT(1), Value::UBIGINT(10)),
			                    Contains("empty or oversized"));
			REQUIRE_THROWS_WITH(run_stat_chunk(Value(string(5000, 'a')), Value::UBIGINT(1), Value::UBIGINT(10)),
			                    Contains("empty or oversized"));
			REQUIRE_THROWS_WITH(run_stat_chunk(Value(dir.Path("a.parquet")), Value(dcopy.types[1]), Value::UBIGINT(10)),
			                    Contains("NULL row count"));
			REQUIRE_THROWS_WITH(
			    run_stat_chunk(Value(dir.Path("a.parquet")), Value::BIGINT(-1), Value::BIGINT(10), true),
			    Contains("negative row count"));
			REQUIRE_THROWS_WITH(run_stat_chunk(Value(dir.Path("a.parquet")), Value::BIGINT(1), Value::BIGINT(-5), true),
			                    Contains("negative file size"));
			// NULL file_size_bytes with valid count succeeds.
			REQUIRE_NOTHROW(run_stat_chunk(Value(dir.Path("ok.parquet")), Value::UBIGINT(1), Value(dcopy.types[2])));

			// CHANGED_ROWS_AND_FILE_LIST validation: NULL count, negative count, overflow, NULL path, duplicate path.
			Parser p2(*con.context);
			p2.ParseQuery("COPY (FROM src) TO '" + dir.Path("list_copy") +
			              "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_FILES)");
			Planner pl2(*con.context);
			pl2.CreatePlan(std::move(p2.statements[0]));
			auto phys2 = PhysicalPlanGenerator(*con.context).Plan(std::move(pl2.plan));
			auto &copy2 = phys2->Root().Cast<PhysicalCopyToFile>();
			auto &dcopy2 = phys2->Make<DistributedCopy>(copy2, "list_tag");
			const auto report_types = DistributedCopy::ReportTypes();

			auto make_report_chunk = [&](const Value &cnt, const Value &files) {
				auto ch = make_uniq<DataChunk>();
				ch->Initialize(*con.context, report_types);
				ch->SetChildCardinality(1);
				ch->data[0].SetValue(0, cnt);
				ch->data[1].SetValue(0, files);
				return ch;
			};
			{
				auto g = dcopy2.GetGlobalSinkState(*con.context);
				auto l = dcopy2.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*g, *l, interrupt};
				auto ch = make_report_chunk(Value(LogicalType::BIGINT), Value::LIST(LogicalType::VARCHAR, {}));
				REQUIRE_THROWS_WITH(dcopy2.Sink(exec_ctx, *ch, in), Contains("NULL row count"));
			}
			{
				auto g = dcopy2.GetGlobalSinkState(*con.context);
				auto l = dcopy2.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*g, *l, interrupt};
				auto ch = make_report_chunk(Value::BIGINT(-3), Value::LIST(LogicalType::VARCHAR, {}));
				REQUIRE_THROWS_WITH(dcopy2.Sink(exec_ctx, *ch, in), Contains("negative row count"));
			}
			{
				auto g = dcopy2.GetGlobalSinkState(*con.context);
				auto l = dcopy2.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*g, *l, interrupt};
				auto ch1 = make_report_chunk(Value::BIGINT(NumericLimits<int64_t>::Maximum()),
				                             Value::LIST(LogicalType::VARCHAR, {Value(dir.Path("f1.parquet"))}));
				REQUIRE(dcopy2.Sink(exec_ctx, *ch1, in) == SinkResultType::NEED_MORE_INPUT);
				auto ch2 = make_report_chunk(Value::BIGINT(1),
				                             Value::LIST(LogicalType::VARCHAR, {Value(dir.Path("f2.parquet"))}));
				REQUIRE_THROWS_WITH(dcopy2.Sink(exec_ctx, *ch2, in), Contains("overflow"));
			}
			{
				auto g = dcopy2.GetGlobalSinkState(*con.context);
				auto l = dcopy2.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*g, *l, interrupt};
				auto ch = make_report_chunk(Value::BIGINT(1),
				                            Value::LIST(LogicalType::VARCHAR, {Value(LogicalType::VARCHAR)}));
				REQUIRE_THROWS_WITH(dcopy2.Sink(exec_ctx, *ch, in), Contains("NULL file path"));
			}
			{
				auto g = dcopy2.GetGlobalSinkState(*con.context);
				auto l = dcopy2.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*g, *l, interrupt};
				const string dup = dir.Path("dup.parquet");
				auto ch =
				    make_report_chunk(Value::BIGINT(1), Value::LIST(LogicalType::VARCHAR, {Value(dup), Value(dup)}));
				REQUIRE_THROWS_WITH(dcopy2.Sink(exec_ctx, *ch, in), Contains("duplicate file path"));
			}
			{
				auto g = dcopy2.GetGlobalSinkState(*con.context);
				auto l = dcopy2.GetLocalSinkState(exec_ctx);
				OperatorSinkInput in {*g, *l, interrupt};
				vector<Value> too_many;
				too_many.reserve(65537);
				for (idx_t i = 0; i < 65537; i++) {
					too_many.emplace_back(dir.Path(StringUtil::Format("f_%llu.parquet", i)));
				}
				auto ch = make_report_chunk(Value::BIGINT(1), Value::LIST(LogicalType::VARCHAR, std::move(too_many)));
				REQUIRE_THROWS_WITH(dcopy2.Sink(exec_ctx, *ch, in), Contains("maximum number of files"));
			}
		});
	}

	SECTION("WindowHaloSpec and WindowHaloInfoData reject oversized expressions, sort keys, and invalid absent keys") {
		const vector<LogicalType> halo_out_types {LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::BIGINT};
		WindowHaloSpec spec;
		spec.enabled = true;
		spec.input_types = {LogicalType::BIGINT};
		spec.has_range_halo = true;
		spec.range_order_expr = "x";
		spec.range_leading_exprs.assign(300, "x");
		REQUIRE_THROWS_WITH(spec.Validate(halo_out_types), Contains("invalid window range halo"));

		WindowHaloSpec spec_big_expr;
		spec_big_expr.enabled = true;
		spec_big_expr.input_types = {LogicalType::BIGINT};
		spec_big_expr.has_range_halo = true;
		spec_big_expr.range_order_expr = string(100000, 'x');
		MemoryStream s0;
		BinarySerializer::Serialize(spec_big_expr, s0);
		s0.Rewind();
		REQUIRE_THROWS_WITH(
		    [&]() {
			    BinaryDeserializer d0(s0);
			    d0.Begin();
			    WindowHaloSpec::Deserialize(d0);
			    d0.End();
		    }(),
		    Contains("exceeds limits"));

		// Oversized leading & trailing bound expressions.
		for (const bool trailing : {false, true}) {
			WindowHaloSpec spec_bound;
			spec_bound.enabled = true;
			spec_bound.input_types = {LogicalType::BIGINT};
			spec_bound.has_range_halo = true;
			spec_bound.range_order_expr = "x";
			if (!trailing) {
				spec_bound.range_leading_exprs.push_back(string(100000, 'l'));
			} else {
				spec_bound.range_trailing_exprs.push_back(string(100000, 't'));
			}
			MemoryStream sb;
			BinarySerializer::Serialize(spec_bound, sb);
			sb.Rewind();
			REQUIRE_THROWS_WITH(
			    [&]() {
				    BinaryDeserializer db_ser(sb);
				    db_ser.Begin();
				    WindowHaloSpec::Deserialize(db_ser);
				    db_ser.End();
			    }(),
			    Contains("bound expression exceeds limit"));
		}

		WindowHaloInfoData absent_with_key;
		absent_with_key.has_non_null = false;
		absent_with_key.first_sort_key = "nonempty";
		MemoryStream s1;
		BinarySerializer::Serialize(absent_with_key, s1);
		s1.Rewind();
		REQUIRE_THROWS_WITH(
		    [&]() {
			    BinaryDeserializer d1(s1);
			    d1.Begin();
			    WindowHaloInfoData::Deserialize(d1);
			    d1.End();
		    }(),
		    Contains("absent"));

		WindowHaloInfoData absent_with_range_req;
		absent_with_range_req.has_non_null = false;
		absent_with_range_req.has_need_leading = true;
		MemoryStream s1b;
		BinarySerializer::Serialize(absent_with_range_req, s1b);
		s1b.Rewind();
		REQUIRE_THROWS_WITH(
		    [&]() {
			    BinaryDeserializer d1b(s1b);
			    d1b.Begin();
			    WindowHaloInfoData::Deserialize(d1b);
			    d1b.End();
		    }(),
		    Contains("without non-NULL keys"));

		WindowHaloInfoData huge_key;
		huge_key.has_non_null = true;
		huge_key.first_sort_key = string(2ULL * 1024ULL * 1024ULL, 'k');
		MemoryStream s2;
		BinarySerializer::Serialize(huge_key, s2);
		s2.Rewind();
		REQUIRE_THROWS_WITH(
		    [&]() {
			    BinaryDeserializer d2(s2);
			    d2.Begin();
			    WindowHaloInfoData::Deserialize(d2);
			    d2.End();
		    }(),
		    Contains("exceeds limit"));
	}

	SECTION("SessionSemanticsManifest::Apply validates setting values through set_callback") {
		DuckDB db(nullptr);
		Connection con(db);
		auto manifest = SessionSemanticsManifest::CaptureFromContext(*con.context);
		for (auto &entry : manifest.entries) {
			if (entry.name == "default_order") {
				entry.value = Value("NOT_A_VALID_ORDER");
				break;
			}
		}
		REQUIRE_THROWS(manifest.Apply(*con.context));

		// Applying a valid manifest inside an active transaction exercises the in-transaction set_callback path.
		auto valid_manifest = SessionSemanticsManifest::CaptureFromContext(*con.context);
		con.context->RunFunctionInTransaction([&]() { REQUIRE_NOTHROW(valid_manifest.Apply(*con.context)); });
	}

	SECTION("Settings validate exchange_mode, runtime_filter_max_wait_ms, and exchange_credit_bytes bounds") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection con(db);
		REQUIRE(con.Query("SET duckskein_exchange_mode = 'invalid_mode'")->HasError());
		REQUIRE(con.Query("SET duckskein_exchange_mode = NULL")->HasError());
		REQUIRE(con.Query("SET duckskein_runtime_filter_max_wait_ms = 99999999")->HasError());
		REQUIRE(con.Query("SET duckskein_runtime_filter_max_wait_ms = -1")->HasError());
		REQUIRE(con.Query("SET duckskein_runtime_filter_max_wait_ms = NULL")->HasError());
		REQUIRE(con.Query("SET duckskein_exchange_credit_bytes = NULL")->HasError());
		REQUIRE(con.Query("SET duckskein_exchange_credit_bytes = 2147483648")->HasError());
	}
}

TEST_CASE("PeerMultiplexer, MuxConnection, Link, IoReactor, and TcpStream protocol & lifecycle hardening "
          "(DSK-EXCHANGE-012)",
          "[reactor][mux]") {
	SECTION("IoReactor guards null/zero inputs, post-Stop calls, throwing handlers, and HasPendingRead") {
		auto reactor = make_shared_ptr<IoReactor>(1);
		REQUIRE(reactor->Register(nullptr) == 0);
		REQUIRE(reactor->ScheduleTimer(std::chrono::steady_clock::now(), nullptr) == 0);
		reactor->Notify(0);
		reactor->Remove(0);
		reactor->CancelTimer(0);

		struct ThrowHandler : public ReactorHandler {
			int fd;
			bool throw_on_read;
			bool throw_on_timer;
			bool pending_read;
			std::promise<string> closed_err;
			std::once_flag once;
			ThrowHandler(int fd_p, bool tr, bool tt, bool pr)
			    : fd(fd_p), throw_on_read(tr), throw_on_timer(tt), pending_read(pr) {
			}
			int Fd() const override {
				return fd;
			}
			uint32_t DesiredEvents() const override {
				return REACTOR_READ;
			}
			bool HasPendingRead() const override {
				return pending_read;
			}
			std::chrono::steady_clock::time_point NextDeadline() const override {
				return throw_on_timer ? (std::chrono::steady_clock::now() - std::chrono::milliseconds(1))
				                      : std::chrono::steady_clock::time_point::max();
			}
			bool OnReadable() override {
				pending_read = false;
				if (throw_on_read) {
					throw IOException("injected_read_error");
				}
				return true;
			}
			bool OnWritable() override {
				return true;
			}
			bool OnWakeup() override {
				return true;
			}
			bool OnTimer(std::chrono::steady_clock::time_point) override {
				if (throw_on_timer) {
					throw IOException("injected_timer_error");
				}
				return true;
			}
			void OnClosed(const ErrorData &err) override {
				std::call_once(once, [&]() { closed_err.set_value(err.HasError() ? err.RawMessage() : ""); });
			}
		};

		int fds1[2];
		REQUIRE(::pipe(fds1) == 0);
		::fcntl(fds1[0], F_SETFL, O_NONBLOCK);
		auto h1 = make_shared_ptr<ThrowHandler>(fds1[0], true, false, true);
		auto f1 = h1->closed_err.get_future();
		REQUIRE(reactor->Register(h1) != 0);
		REQUIRE(f1.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		REQUIRE_THAT(f1.get(), Contains("injected_read_error"));
		::close(fds1[0]);
		::close(fds1[1]);

		int fds2[2];
		REQUIRE(::pipe(fds2) == 0);
		::fcntl(fds2[0], F_SETFL, O_NONBLOCK);
		auto h2 = make_shared_ptr<ThrowHandler>(fds2[0], false, true, false);
		auto f2 = h2->closed_err.get_future();
		REQUIRE(reactor->Register(h2) != 0);
		REQUIRE(f2.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		REQUIRE_THAT(f2.get(), Contains("injected_timer_error"));
		::close(fds2[0]);
		::close(fds2[1]);

		// Minimal ReactorHandler relying on default virtual OnTimer/OnWakeup.
		{
			struct MinimalHandler : public ReactorHandler {
				int fd;
				std::promise<void> read_p;
				std::once_flag read_once;
				std::promise<void> closed_p;
				std::once_flag once;
				explicit MinimalHandler(int fd_p) : fd(fd_p) {
				}
				int Fd() const override {
					return fd;
				}
				uint32_t DesiredEvents() const override {
					return REACTOR_READ;
				}
				std::chrono::steady_clock::time_point NextDeadline() const override {
					return std::chrono::steady_clock::now() - std::chrono::milliseconds(1);
				}
				bool OnReadable() override {
					uint8_t b = 0;
					(void)::read(fd, &b, 1);
					std::call_once(read_once, [&]() { read_p.set_value(); });
					return true;
				}
				bool OnWritable() override {
					return true;
				}
				void OnClosed(const ErrorData &) override {
					std::call_once(once, [&]() { closed_p.set_value(); });
				}
			};
			int mfds[2];
			REQUIRE(::pipe(mfds) == 0);
			::fcntl(mfds[0], F_SETFL, O_NONBLOCK);
			auto mh = make_shared_ptr<MinimalHandler>(mfds[0]);
			auto rf = mh->read_p.get_future();
			auto mfut = mh->closed_p.get_future();
			const auto mid = reactor->Register(mh);
			REQUIRE(mid != 0);
			WaitUntil([&]() { return reactor->ActiveConnections() == 1; });
			// Notify wakes OnWakeup() and NextDeadline()=now triggers OnTimer(); writing 1 byte synchronizes the shard
			// after both have executed so Remove() never races ahead of them.
			reactor->Notify(mid);
			const uint8_t b = 1;
			REQUIRE(::write(mfds[1], &b, 1) == 1);
			REQUIRE(rf.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			// Explicitly exercise base ReactorHandler::OnTimer default virtual implementation.
			REQUIRE(static_cast<ReactorHandler &>(*mh).OnTimer(std::chrono::steady_clock::now()));
			reactor->Remove(mid);
			REQUIRE(mfut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			::close(mfds[0]);
			::close(mfds[1]);
		}

		// Keep one live handler registered when Stop() runs so teardown Detach() closes it cleanly.
		int fds3[2];
		REQUIRE(::pipe(fds3) == 0);
		::fcntl(fds3[0], F_SETFL, O_NONBLOCK);
		auto h3 = make_shared_ptr<ThrowHandler>(fds3[0], false, false, false);
		auto f3 = h3->closed_err.get_future();
		const auto h3_id = reactor->Register(h3);
		REQUIRE(h3_id != 0);
		WaitUntil([&]() { return reactor->ActiveConnections() == 1; });
		reactor->Stop();
		REQUIRE(f3.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		::close(fds3[0]);
		::close(fds3[1]);

		// Post-Stop calls are clean no-ops / return 0.
		REQUIRE(reactor->Register(h3) == 0);
		REQUIRE(reactor->ScheduleTimer(std::chrono::steady_clock::now(), []() {}) == 0);
		reactor->Notify(h3_id);
		reactor->Remove(h3_id);
		reactor->CancelTimer(1);
	}

	SECTION("MuxConnection::Start on stopped reactor, max_streams isolation, and direct handle methods") {
		auto stopped_reactor = make_shared_ptr<IoReactor>(1);
		stopped_reactor->Stop();
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto accept_fut = std::async(std::launch::async, [&]() { return listener.Accept(); });
		auto tcp = TcpStream::ConnectAsync(listener.BoundEndpoint(), TransportSettings());
		auto dead_conn = make_shared_ptr<MuxConnection>(stopped_reactor, std::move(tcp), false,
		                                                std::chrono::milliseconds(5000), 5000);
		auto pre_stream = dead_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
		                                        MessageType::HELLO, nullptr, true);
		REQUIRE(pre_stream != nullptr);
		REQUIRE_FALSE(dead_conn->Start());
		REQUIRE(dead_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false) == nullptr);
		dead_conn->SendOneShotReply(1, MessageType::HELLO_REPLY);
		REQUIRE(dead_conn->NextDeadline() == std::chrono::steady_clock::time_point::max());
		listener.Stop();
		accept_fut.get();

		// Server MuxConnection with max_streams = 1 isolates overflow stream without harming active stream 1.
		auto reactor = make_shared_ptr<IoReactor>(1);
		TcpListener srv_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		std::atomic<idx_t> unmatched_calls {0};
		shared_ptr<MuxConnection> srv_conn;
		auto srv_fut = std::async(std::launch::async, [&]() -> bool {
			auto accepted = srv_listener.Accept();
			if (!accepted) {
				return false;
			}
			srv_conn = make_shared_ptr<MuxConnection>(
			    reactor, std::move(accepted), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
			    &Allocator::DefaultAllocator(),
			    [](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType type,
			       AllocatedData) -> shared_ptr<MuxStreamHandle> {
				    if (type == MessageType::HELLO) {
					    c->SendOneShotReply(sid, MessageType::HELLO_REPLY);
					    return nullptr;
				    }
				    if (type == MessageType::START_QUERY) {
					    auto h = make_shared_ptr<MuxStreamHandle>(
					        c, sid, Allocator::DefaultAllocator(), 5000, [](MessageType, AllocatedData) {},
					        [](const MuxStreamCloseInfo &) {}, false, 0, true);
					    h->Send(MessageType::QUERY_READY);
					    return h;
				    }
				    return nullptr;
			    },
			    nullptr, /*max_streams=*/1,
			    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType type, const ErrorData &err) {
				    unmatched_calls.fetch_add(1);
				    if (type == MessageType::START_QUERY) {
					    c->SendOneShotReply(sid, MessageType::QUERY_FAILED, EncodeMessage(QueryFailedMessage {err}));
					    c->SendOneShotReply(sid, MessageType::QUERY_STOPPED);
				    } else if (sid != 0) {
					    c->SendOneShotReply(sid, MessageType::SESSION_END);
				    }
			    });
			return srv_conn->Start();
		});

		auto cli_tcp = TcpStream::ConnectAsync(srv_listener.BoundEndpoint(), TransportSettings());
		auto cli_conn =
		    make_shared_ptr<MuxConnection>(reactor, std::move(cli_tcp), false, std::chrono::milliseconds(5000), 5000);
		std::promise<void> s1_ready;
		auto s1_ready_fut = s1_ready.get_future();
		std::once_flag s1_once;
		auto s1 = cli_conn->OpenStream(
		    Allocator::DefaultAllocator(), 5000,
		    [&](MessageType t, AllocatedData) {
			    if (t == MessageType::QUERY_READY) {
				    std::call_once(s1_once, [&]() { s1_ready.set_value(); });
			    }
		    },
		    nullptr, false, MessageType::START_QUERY, nullptr, true);
		REQUIRE(cli_conn->Start());
		REQUIRE(srv_fut.get());
		REQUIRE(s1_ready_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		REQUIRE(cli_conn->ActiveStreamCount() == 1);
		REQUIRE_FALSE(cli_conn->PeerName().empty());
		REQUIRE(s1->ConnectedBeforeClose());
		REQUIRE_FALSE(s1->IsWriting());
		REQUIRE_FALSE(s1->HasPending(MessageType::HEARTBEAT));

		// Stream 2 hits max_streams=1 on server: receives QUERY_FAILED + QUERY_STOPPED while s1 stays open!
		std::promise<string> s2_fail;
		auto s2_fail_fut = s2_fail.get_future();
		std::once_flag s2_once;
		auto s2 = cli_conn->OpenStream(
		    Allocator::DefaultAllocator(), 5000,
		    [&](MessageType t, AllocatedData payload) {
			    if (t == MessageType::QUERY_FAILED) {
				    auto msg = DecodeMessage<QueryFailedMessage>(payload).error.RawMessage();
				    std::call_once(s2_once, [&]() { s2_fail.set_value(msg); });
			    }
		    },
		    nullptr, true, MessageType::START_QUERY, nullptr, true);
		REQUIRE(s2_fail_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
		REQUIRE_THAT(s2_fail_fut.get(), Contains("too many concurrent streams"));
		REQUIRE(unmatched_calls.load() == 1);
		s2->Close(/*clean=*/true);

		// Stream 3 sends JOIN_QUERY hitting max_streams=1 -> receives SESSION_END cleanly while s1 is STILL alive!
		auto s3 = cli_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, true,
		                               MessageType::JOIN_QUERY, nullptr, true);
		const auto s3_err = s3->WaitClosed();
		REQUIRE(s3_err.HasError());
		REQUIRE_THAT(s3_err.RawMessage(), Contains("ended the session unexpectedly"));

		// Verify s1 is STILL alive and can exchange HELLO / clean EndSession!
		// Oversized payload (> MAX_FRAME_PAYLOAD_BYTES) is rejected before enqueueing without reading the buffer.
		{
			data_t dummy[1] = {0};
			auto oversized = make_shared_ptr<MemoryStream>(dummy, TcpStream::MAX_FRAME_PAYLOAD_BYTES + 64);
			oversized->SetPosition(TcpStream::MAX_FRAME_PAYLOAD_BYTES + 1);
			REQUIRE_THROWS_WITH(s1->Send(MessageType::EXCHANGE_ROWS, oversized), Contains("at most"));
		}
		s1->EndSession();
		s1->EndSession(); // idempotent second EndSession
		s1->Close(/*clean=*/true);
		s1->Close(/*clean=*/true); // idempotent second Close
		s1->EndSession();          // EndSession on already-closed stream is a no-op
		REQUIRE(s1->Send(MessageType::HEARTBEAT) == 0);
		(void)cli_conn->IdleSince();
		cli_conn->RequestClose();
		// Post-RequestClose callbacks immediately return false.
		REQUIRE_FALSE(cli_conn->OnReadable());
		REQUIRE_FALSE(cli_conn->OnWritable());
		REQUIRE_FALSE(cli_conn->OnWakeup());
		REQUIRE_FALSE(cli_conn->OnTimer(std::chrono::steady_clock::now()));
		srv_conn->RequestClose();

		// Server MuxConnection with max_streams=1 and nullptr on_unmatched_oom + already-closed stream from
		// on_new_stream exercises fallback SESSION_END and outside-lock DeliverClosed cleanly.
		{
			TcpListener s_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			shared_ptr<MuxConnection> sc;
			std::promise<void> closed_stream_returned;
			auto closed_stream_fut = closed_stream_returned.get_future();
			std::once_flag csr_once;
			auto sfut = std::async(std::launch::async, [&]() -> bool {
				auto accepted = s_listener.Accept();
				if (!accepted) {
					return false;
				}
				sc = make_shared_ptr<MuxConnection>(
				    reactor, std::move(accepted), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
				    &Allocator::DefaultAllocator(),
				    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType type,
				        AllocatedData) -> shared_ptr<MuxStreamHandle> {
					    if (type == MessageType::START_QUERY) {
						    auto h = make_shared_ptr<MuxStreamHandle>(
						        c, sid, Allocator::DefaultAllocator(), 5000, [](MessageType, AllocatedData) {},
						        [](const MuxStreamCloseInfo &) {}, false, 0, true);
						    h->Send(MessageType::QUERY_READY);
						    return h;
					    }
					    if (type == MessageType::JOIN_QUERY) {
						    // Return a handle that was already closed before insertion!
						    auto h = make_shared_ptr<MuxStreamHandle>(
						        c, sid, Allocator::DefaultAllocator(), 5000, [](MessageType, AllocatedData) {},
						        [](const MuxStreamCloseInfo &) {}, false, 0, true);
						    h->Close();
						    std::call_once(csr_once, [&]() { closed_stream_returned.set_value(); });
						    return h;
					    }
					    return nullptr;
				    },
				    nullptr, /*max_streams=*/1, /*on_unmatched_oom=*/nullptr);
				return sc->Start();
			});
			auto cc = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(s_listener.BoundEndpoint(), {}),
			                                         false, std::chrono::milliseconds(5000), 5000);
			std::promise<void> ready_p;
			auto ready_f = ready_p.get_future();
			std::once_flag ro;
			auto st1 = cc->OpenStream(
			    Allocator::DefaultAllocator(), 5000,
			    [&](MessageType t, AllocatedData) {
				    if (t == MessageType::QUERY_READY) {
					    std::call_once(ro, [&]() { ready_p.set_value(); });
				    }
			    },
			    nullptr, false, MessageType::START_QUERY, nullptr, true);
			REQUIRE(cc->Start());
			REQUIRE(sfut.get());
			REQUIRE(ready_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			// Stream 2 hits max_streams=1 with nullptr on_unmatched_oom -> receives SESSION_END!
			auto st2 = cc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, true,
			                          MessageType::JOIN_QUERY, nullptr, true);
			REQUIRE(st2->WaitClosed().HasError());
			// Flush SESSION_END to server so server closes st1 cleanly (streams.size() drops to 0), then send
			// JOIN_QUERY so on_new_stream returns an already-closed handle -> DispatchFrame rejects it cleanly.
			st1->EndSession();
			st1->Flush();
			st1->Close(/*clean=*/true);
			WaitUntil([&]() { return sc->ActiveStreamCount() == 0; });
			auto st3 = cc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, true,
			                          MessageType::JOIN_QUERY, nullptr, true);
			REQUIRE(closed_stream_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			st3->Close(/*clean=*/true);
			cc->RequestClose();
			sc->RequestClose();
		}

		// Direct OnTimer() with queued one_shot_outbox on idle MuxConnection, OnWakeup() on retired idle connection,
		// and reused idle connection refreshing last_write_at in BeginNextWrite() on a new one-shot reply (Audit R3
		// A4).
		{
			TcpListener rl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto accept_fut = std::async(std::launch::async, [&]() { return rl.Accept(); });
			auto raw_cli = TcpStream::Connect(rl.BoundEndpoint(), {}, 5000);
			auto accepted = accept_fut.get();
			auto idle_conn = make_shared_ptr<MuxConnection>(reactor, std::move(raw_cli), false,
			                                                std::chrono::milliseconds(60000), 100);
			idle_conn->SendOneShotReply(1, MessageType::HELLO_REPLY);
			const auto now = std::chrono::steady_clock::now();
			REQUIRE(idle_conn->OnTimer(now));
			REQUIRE_FALSE(idle_conn->OnTimer(now + std::chrono::seconds(1)));
			// OnWakeup() immediately returns false when retired and idle.
			idle_conn->Retire();
			REQUIRE_FALSE(idle_conn->OnWakeup());
			accepted->Close();
		}
		{
			// DeliverStreamError closes connection immediately when retire_when_idle is set on last stream.
			TcpListener rl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> accepted_p;
			auto accepted_fut = accepted_p.get_future();
			std::promise<void> release_srv;
			auto rel_fut = release_srv.get_future();
			auto srv = std::async(std::launch::async, [&]() {
				auto s = rl.Accept();
				accepted_p.set_value();
				if (s) {
					Frame f;
					(void)s->ReadFrame(Allocator::DefaultAllocator(), f, 5000);
					s->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, f.stream_id);
				}
				rel_fut.wait();
				return s != nullptr;
			});
			std::promise<void> conn_closed;
			auto cc_fut = conn_closed.get_future();
			std::once_flag cc_once;
			auto conn = make_shared_ptr<MuxConnection>(
			    reactor, TcpStream::ConnectAsync(rl.BoundEndpoint(), {}), false, std::chrono::milliseconds(60000), 5000,
			    nullptr, nullptr,
			    [&](const MuxConnection &) { std::call_once(cc_once, [&]() { conn_closed.set_value(); }); });
			auto s = conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true);
			REQUIRE(conn->Start());
			accepted_fut.wait();
			conn->Retire();
			// Peer sends unexpected SESSION_END -> DeliverStreamError sees retire_when_idle && IsIdle() -> closes!
			REQUIRE(s->WaitClosed().HasError());
			REQUIRE(cc_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			release_srv.set_value();
			REQUIRE(srv.get());
		}
		{
			// Reused idle connection (idle > handshake_timeout_ms) serving a new one-shot HELLO_REPLY stays alive!
			TcpListener rl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto accept_fut = std::async(std::launch::async, [&]() { return rl.Accept(); });
			auto raw_cli = TcpStream::Connect(rl.BoundEndpoint(), {}, 5000);
			auto accepted = accept_fut.get();
			auto conn = make_shared_ptr<MuxConnection>(reactor, std::move(raw_cli), false,
			                                           std::chrono::milliseconds(60000), /*handshake_timeout_ms=*/20);
			// Enqueue one-shot and drive OnWritable() -> BeginNextWrite() refreshes last_write_at cleanly.
			conn->SendOneShotReply(1, MessageType::HELLO_REPLY);
			REQUIRE(conn->OnWritable());
			REQUIRE(conn->OnTimer(std::chrono::steady_clock::now()));
			accepted->Close();
		}
		{
			TcpListener rl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> accepted_p;
			auto accepted_fut = accepted_p.get_future();
			std::promise<void> release_srv;
			auto rel_fut = release_srv.get_future();
			auto srv = std::async(std::launch::async, [&]() {
				auto s = rl.Accept();
				accepted_p.set_value();
				rel_fut.wait();
				return s != nullptr;
			});
			std::promise<void> retired_closed;
			auto retired_fut = retired_closed.get_future();
			std::once_flag rc_once;
			auto conn = make_shared_ptr<MuxConnection>(
			    reactor, TcpStream::ConnectAsync(rl.BoundEndpoint(), {}), false, std::chrono::milliseconds(60000), 5000,
			    nullptr, nullptr,
			    [&](const MuxConnection &) { std::call_once(rc_once, [&]() { retired_closed.set_value(); }); });
			auto s = conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true);
			REQUIRE(conn->Start());
			accepted_fut.wait();
			conn->Retire();
			s->Close(/*clean=*/true);
			// Must close immediately via Retire() rather than waiting 60s idle_ttl.
			REQUIRE(retired_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			release_srv.set_value();
			REQUIRE(srv.get());
		}

		// Server-side unclean MuxStreamHandle::Close() sends SESSION_END on multiplexed stream_id != 0 without
		// disrupting sibling streams.
		{
			TcpListener sl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::mutex srv_lock;
			vector<shared_ptr<MuxStreamHandle>> srv_streams;
			std::promise<void> two_streams_ready;
			auto two_ready_fut = two_streams_ready.get_future();
			std::once_flag two_once;
			shared_ptr<MuxConnection> sconn;
			auto sfut = std::async(std::launch::async, [&]() -> bool {
				auto accepted = sl.Accept();
				if (!accepted) {
					return false;
				}
				sconn = make_shared_ptr<MuxConnection>(
				    reactor, std::move(accepted), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
				    &Allocator::DefaultAllocator(),
				    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType type,
				        AllocatedData) -> shared_ptr<MuxStreamHandle> {
					    if (type == MessageType::START_QUERY) {
						    auto h = make_shared_ptr<MuxStreamHandle>(
						        c, sid, Allocator::DefaultAllocator(), 5000,
						        [c, sid](MessageType t, AllocatedData) {
							        if (t == MessageType::HELLO) {
								        c->SendOneShotReply(sid, MessageType::HELLO_REPLY);
							        }
						        },
						        [](const MuxStreamCloseInfo &) {}, false, 0, true);
						    h->Send(MessageType::QUERY_READY);
						    std::lock_guard<std::mutex> guard(srv_lock);
						    srv_streams.push_back(h);
						    if (srv_streams.size() == 2) {
							    std::call_once(two_once, [&]() { two_streams_ready.set_value(); });
						    }
						    return h;
					    }
					    return nullptr;
				    });
				return sconn->Start();
			});
			auto cconn = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(sl.BoundEndpoint(), {}), false,
			                                            std::chrono::milliseconds(5000), 5000);
			std::promise<void> s2_hello_reply;
			auto s2_reply_fut = s2_hello_reply.get_future();
			std::once_flag s2_reply_once;
			auto c1 = cconn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
			                            MessageType::START_QUERY, nullptr, true);
			auto c2 = cconn->OpenStream(
			    Allocator::DefaultAllocator(), 5000,
			    [&](MessageType t, AllocatedData) {
				    if (t == MessageType::HELLO_REPLY) {
					    std::call_once(s2_reply_once, [&]() { s2_hello_reply.set_value(); });
				    }
			    },
			    nullptr, true, MessageType::START_QUERY, nullptr, true);
			REQUIRE(cconn->Start());
			REQUIRE(sfut.get());
			REQUIRE(two_ready_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			{
				std::lock_guard<std::mutex> guard(srv_lock);
				srv_streams[0]->Close(/*clean=*/false);
			}
			const auto c1_err = c1->WaitClosed();
			REQUIRE(c1_err.HasError());
			REQUIRE_THAT(c1_err.RawMessage(), Contains("ended the session unexpectedly"));
			c2->Send(MessageType::HELLO);
			REQUIRE(s2_reply_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			c2->Close(/*clean=*/true);
			cconn->RequestClose();
			sconn->RequestClose();
		}
		reactor->Stop();
	}

	SECTION("Client PumpReads isolates closed-stream late frames, rejects stream_id=0 ambiguity, bad CRC, and EOF") {
		auto reactor = make_shared_ptr<IoReactor>(1);

		// 1. Late 16 KiB frame for unknown stream_id is drained with 0 heap alloc while live stream 1 succeeds.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame req;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), req, 5000)) {
					return false;
				}
				const vector<data_t> junk(16384, 0x5A);
				s->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), junk.data(), junk.size(), 5000, 9999);
				s->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), nullptr, 0, 5000, req.stream_id);
				return true;
			});
			auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                          false, std::chrono::milliseconds(5000), 5000);
			std::promise<void> got_reply;
			auto fut = got_reply.get_future();
			std::once_flag once;
			auto s1 = cli->OpenStream(
			    Allocator::DefaultAllocator(), 5000,
			    [&](MessageType t, AllocatedData) {
				    if (t == MessageType::HELLO_REPLY) {
					    std::call_once(once, [&]() { got_reply.set_value(); });
				    }
			    },
			    nullptr, false, MessageType::HELLO, nullptr, true);
			REQUIRE(cli->Start());
			REQUIRE(fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			REQUIRE(srv.get());
			s1->Close(/*clean=*/true);
			cli->RequestClose();
		}

		// 2. stream_id=0 frame (both non-empty payload in PumpReads and 0-byte payload in DispatchFrame) while 2
		// streams are active triggers ConnectionException immediately.
		for (const bool zero_payload : {false, true}) {
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f1, f2;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f1, 5000) ||
				    !s->ReadFrame(Allocator::DefaultAllocator(), f2, 5000)) {
					return false;
				}
				if (zero_payload) {
					s->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), nullptr, 0, 5000, 0);
				} else {
					const vector<data_t> body(32, 1);
					s->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), body.data(), body.size(), 5000, 0);
				}
				return true;
			});
			auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                          false, std::chrono::milliseconds(5000), 5000);
			auto s1 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true);
			auto s2 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, true, MessageType::HELLO,
			                          nullptr, true);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("stream_id=0"));
			REQUIRE(srv.get());
		}

		// 3. Corrupted payload CRC fails with "damaged on the way".
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					return false;
				}
				data_t hdr[TcpStream::FRAME_HEADER_BYTES];
				data_t payload[4] = {1, 2, 3, 4};
				TcpStream::EncodeFrameHeader(static_cast<uint16_t>(MessageType::HELLO_REPLY), f.stream_id, payload, 4,
				                             hdr);
				payload[0] ^= 0xFF; // corrupt payload byte so checksum verification fails
				const int fd = s->NativeFd();
				::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) & ~O_NONBLOCK);
				return ::write(fd, hdr, sizeof(hdr)) == static_cast<ssize_t>(sizeof(hdr)) &&
				       ::write(fd, payload, sizeof(payload)) == static_cast<ssize_t>(sizeof(payload));
			});
			auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                          false, std::chrono::milliseconds(5000), 5000);
			auto s1 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("damaged on the way"));
			REQUIRE(srv.get());
		}

		// 4. Truncated header / truncated payload EOF fails with "middle of a message".
		for (const bool truncate_payload : {false, true}) {
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					return false;
				}
				data_t hdr[TcpStream::FRAME_HEADER_BYTES];
				const data_t payload[16] = {};
				TcpStream::EncodeFrameHeader(static_cast<uint16_t>(MessageType::HELLO_REPLY), f.stream_id, payload, 16,
				                             hdr);
				const int fd = s->NativeFd();
				::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) & ~O_NONBLOCK);
				if (!truncate_payload) {
					return ::write(fd, hdr, 10) == 10;
				}
				return ::write(fd, hdr, sizeof(hdr)) == static_cast<ssize_t>(sizeof(hdr)) &&
				       ::write(fd, payload, 4) == 4;
			});
			auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                          false, std::chrono::milliseconds(5000), 5000);
			auto s1 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("middle of a message"));
			REQUIRE(srv.get());
		}

		// 5. peer_end_grace_ms expiry, all-streams recv timeout, idle_ttl expiry, and handshake_timeout_ms expiry.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> release_srv;
			auto release_fut = release_srv.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					return false;
				}
				s->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, f.stream_id);
				release_fut.wait();
				return true;
			});
			std::promise<void> conn_closed;
			auto conn_closed_fut = conn_closed.get_future();
			std::once_flag cc_once;
			auto cli = make_shared_ptr<MuxConnection>(
			    reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}), false,
			    /*idle_ttl=*/std::chrono::milliseconds(30), 5000, nullptr, nullptr,
			    [&](const MuxConnection &) { std::call_once(cc_once, [&]() { conn_closed.set_value(); }); });
			auto s1 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true, /*peer_end_grace_ms=*/25);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("ended the session unexpectedly"));
			// Connection is now idle and should expire via idle_ttl=30ms.
			REQUIRE(conn_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			release_srv.set_value();
			REQUIRE(srv.get());
		}
		{
			// All active streams time out -> connection closes with "no progress for 30 ms".
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> release_srv;
			auto release_fut = release_srv.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				release_fut.wait();
				return s != nullptr;
			});
			auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                          false, std::chrono::milliseconds(5000), 5000);
			auto s1 = cli->OpenStream(Allocator::DefaultAllocator(), /*timeout_ms=*/30, nullptr, nullptr, false,
			                          MessageType::HELLO, nullptr, true);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("no progress for 30 ms"));
			release_srv.set_value();
			REQUIRE(srv.get());
		}
		{
			// TLS handshake timeout against a plaintext silent peer.
			const TestCertificates certs;
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> release_srv;
			auto release_fut = release_srv.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				release_fut.wait();
				return s != nullptr;
			});
			auto cli =
			    make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), certs.Node()),
			                                   false, std::chrono::milliseconds(5000), /*handshake_timeout_ms=*/35);
			auto s1 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
			                          nullptr, true);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("handshake did not finish"));
			release_srv.set_value();
			REQUIRE(srv.get());
		}

		// 6. Client OOM on stream_id=0 data frame (> MAX_CONTROL_PAYLOAD_BYTES) with a single active stream delivers
		// OOM error to that stream.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> release_srv;
			auto release_fut = release_srv.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					return false;
				}
				const vector<data_t> body(8192, 0xAB);
				s->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), body.data(), body.size(), 5000, 0);
				release_fut.wait();
				return true;
			});
			Allocator failing_alloc(
			    [](PrivateAllocatorData *, idx_t) -> data_ptr_t { throw OutOfMemoryException("synthetic_mux_oom"); },
			    [](PrivateAllocatorData *, data_ptr_t, idx_t) {},
			    [](PrivateAllocatorData *, data_ptr_t, idx_t, idx_t) -> data_ptr_t {
				    throw OutOfMemoryException("synthetic_mux_oom");
			    },
			    nullptr);
			auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                          false, std::chrono::milliseconds(5000), 5000);
			auto s1 = cli->OpenStream(failing_alloc, 5000, nullptr, nullptr, false, MessageType::HELLO, nullptr, true);
			REQUIRE(cli->Start());
			const auto err = s1->WaitClosed();
			REQUIRE(err.HasError());
			REQUIRE_THAT(err.RawMessage(), Contains("synthetic_mux_oom"));
			cli->RequestClose();
			release_srv.set_value();
			REQUIRE(srv.get());
		}
		reactor->Stop();
	}

	SECTION("PeerMultiplexer SendHello handles unexpected reply, timeout, mid-wait cancel, stale retry, and CloseAll") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		auto mux = PeerMultiplexer::Get(*db.instance);

		// 1. Unexpected reply type.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					return false;
				}
				s->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0, 5000, f.stream_id);
				return true;
			});
			REQUIRE_THROWS_WITH(mux->SendHello(listener.BoundEndpoint().ToString(), {}, 5000),
			                    Contains("unexpected reply to HELLO"));
			REQUIRE(srv.get());
		}

		// 2. Timeout retires channel cleanly.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> done;
			auto done_fut = done.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				done_fut.wait();
				return s != nullptr;
			});
			REQUIRE_THROWS_WITH(mux->SendHello(listener.BoundEndpoint().ToString(), {}, 40), Contains("no progress"));
			done.set_value();
			REQUIRE(srv.get());
		}

		// 3. Mid-wait cancel wakes SendHello cleanly.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> accepted_p;
			auto accepted_fut = accepted_p.get_future();
			std::promise<void> done;
			auto done_fut = done.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				accepted_p.set_value();
				done_fut.wait();
				return s != nullptr;
			});
			std::atomic<bool> cancel {false};
			auto canceler = std::async(std::launch::async, [&]() {
				accepted_fut.wait();
				cancel.store(true, std::memory_order_release);
			});
			REQUIRE_THROWS_WITH(mux->SendHello(listener.BoundEndpoint().ToString(), {}, 5000, &cancel),
			                    Contains("cancelled"));
			canceler.get();
			done.set_value();
			REQUIRE(srv.get());
		}

		// 4. Stale reused socket closed before 2nd HELLO retries transparently on fresh socket.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> first_closed;
			auto first_closed_fut = first_closed.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				HelloReply reply;
				reply.build_id = LocalBuildId();
				{
					auto s1 = listener.Accept();
					if (!s1) {
						return false;
					}
					Frame f;
					if (!s1->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
						return false;
					}
					WriteMessage(*s1, MessageType::HELLO_REPLY, reply, f.stream_id);
					// Read and drop the 2nd HELLO on the old socket to force retry on a fresh socket!
					Frame f2;
					(void)s1->ReadFrame(Allocator::DefaultAllocator(), f2, 5000);
				}
				auto s2 = listener.Accept();
				if (!s2) {
					return false;
				}
				Frame f3;
				if (!s2->ReadFrame(Allocator::DefaultAllocator(), f3, 5000)) {
					return false;
				}
				WriteMessage(*s2, MessageType::HELLO_REPLY, reply, f3.stream_id);
				first_closed_fut.wait();
				return true;
			});
			const auto ep = listener.BoundEndpoint().ToString();
			REQUIRE(DecodeMessage<HelloReply>(mux->SendHello(ep, {}, 5000)).build_id == LocalBuildId());
			REQUIRE(DecodeMessage<HelloReply>(mux->SendHello(ep, {}, 5000)).build_id == LocalBuildId());
			first_closed.set_value();
			REQUIRE(srv.get());
		}

		// 2b. SendHello local deadline expires even while server sends HEARTBEATs (exercises SendHello timeout path).
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::atomic<bool> stop_hb {false};
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					return false;
				}
				while (!stop_hb.load(std::memory_order_acquire)) {
					try {
						s->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), nullptr, 0, 100, 0);
					} catch (const std::exception &) {
						break;
					}
					std::this_thread::yield();
				}
				return true;
			});
			REQUIRE_THROWS_WITH(mux->SendHello(listener.BoundEndpoint().ToString(), {}, 25), Contains("no progress"));
			stop_hb.store(true, std::memory_order_release);
			REQUIRE(srv.get());
		}

		// 2c. PeerMultiplexer OpenStream with allow_reuse=false retires extra channel, and InvalidateIdleChannels
		// retires an active channel so the next OpenStream replaces the retired entry cleanly.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::atomic<bool> stop_srv {false};
			auto srv = std::async(std::launch::async, [&]() {
				vector<unique_ptr<TcpStream>> conns;
				for (idx_t i = 0; i < 3; i++) {
					auto s = listener.Accept();
					if (!s) {
						break;
					}
					conns.push_back(std::move(s));
				}
				while (!stop_srv.load(std::memory_order_acquire)) {
					std::this_thread::yield();
				}
			});
			const auto ep = listener.BoundEndpoint().ToString();
			auto st1 = mux->OpenStream(ep, {}, Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
			                           /*allow_reuse=*/false);
			auto st2 = mux->OpenStream(ep, {}, Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
			                           /*allow_reuse=*/false);
			mux->InvalidateIdleChannels();
			auto st3 = mux->OpenStream(ep, {}, Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
			                           /*allow_reuse=*/true);
			st1->Close(/*clean=*/true);
			st2->Close(/*clean=*/true);
			st3->Close(/*clean=*/true);
			stop_srv.store(true, std::memory_order_release);
			listener.Stop();
			srv.get();
		}

		// 5. CloseAll rejects subsequent OpenStream and SendHello.
		mux->CloseAll();
		REQUIRE_THROWS_WITH(mux->OpenStream("127.0.0.1:1", {}, Allocator::DefaultAllocator(), 5000, nullptr, nullptr),
		                    Contains("closed"));
		REQUIRE_THROWS_WITH(mux->SendHello("127.0.0.1:1", {}, 5000), Contains("closing"));
	}

	SECTION("Link::AttachMux drains pre-queued Send + EndSession cleanly and rejects invalid attachments") {
		auto reactor = make_shared_ptr<IoReactor>(1);
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto srv = std::async(std::launch::async, [&]() -> vector<MessageType> {
			vector<MessageType> types;
			auto s = listener.Accept();
			if (!s) {
				return types;
			}
			Frame f;
			while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
				if (f.stream_id != 1) {
					continue;
				}
				types.push_back(static_cast<MessageType>(f.type));
				if (f.type == static_cast<uint16_t>(MessageType::SESSION_END)) {
					s->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, f.stream_id);
					break;
				}
			}
			return types;
		});

		auto cli = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}), false,
		                                          std::chrono::milliseconds(5000), 5000);
		// Open stream with an initial HELLO frame so stream's seq starts at 1 -> pre-queued Link seq=1 shifts to 2!
		auto handle = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false, MessageType::HELLO,
		                              nullptr, true);
		REQUIRE(cli->Start());

		Link link(Allocator::DefaultAllocator(), 5000);
		REQUIRE_FALSE(link.AttachMux(nullptr));
		const auto seq1 = link.Send(MessageType::QUERY_READY);
		link.EndSession();
		REQUIRE(link.AttachMux(handle));
		// Second AttachMux on already-attached Link must reject without overwriting live `handle`.
		auto dup = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, true);
		REQUIRE_FALSE(link.AttachMux(dup));
		link.Flush();
		REQUIRE(link.HasWritten(seq1));
		REQUIRE_FALSE(link.IsWriting());
		REQUIRE_FALSE(link.HasPending(MessageType::QUERY_READY));
		handle->WaitClosed();

		const auto seen = srv.get();
		// Exactly ONE SESSION_END (never duplicated!) after HELLO and QUERY_READY.
		REQUIRE(seen == vector<MessageType> {MessageType::HELLO, MessageType::QUERY_READY, MessageType::SESSION_END});

		// Closed link rejects AttachMux and EndSession cleanly.
		Link closed_link(Allocator::DefaultAllocator(), 5000);
		closed_link.Close();
		closed_link.EndSession();
		auto s3 = cli->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, true);
		REQUIRE_FALSE(closed_link.AttachMux(s3));
		// Destroying a Link while attached to a live MuxStreamHandle closes the stream cleanly.
		{
			TcpListener l2(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> accepted_l2;
			auto accepted_l2_fut = accepted_l2.get_future();
			std::promise<void> release_l2;
			auto l2_fut = release_l2.get_future();
			auto s2_fut = std::async(std::launch::async, [&]() {
				auto s = l2.Accept();
				accepted_l2.set_value();
				l2_fut.wait();
				return s != nullptr;
			});
			auto cli2 = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(l2.BoundEndpoint(), {}), false,
			                                           std::chrono::milliseconds(5000), 5000);
			auto s4 = cli2->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
			REQUIRE(cli2->Start());
			accepted_l2_fut.wait();
			{
				Link scoped_link(Allocator::DefaultAllocator(), 5000);
				REQUIRE(scoped_link.AttachMux(s4));
			}
			REQUIRE(s4->IsClosed());
			cli2->RequestClose();
			release_l2.set_value();
			REQUIRE(s2_fut.get());
		}

		// Concurrent Link::Flush() waiting before AttachMux() must flush the newly attached MuxStreamHandle before
		// returning.
		{
			TcpListener l3(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> release_l3;
			auto l3_fut = release_l3.get_future();
			auto s3_fut = std::async(std::launch::async, [&]() -> bool {
				auto s = l3.Accept();
				if (!s) {
					return false;
				}
				Frame f;
				const bool got = s->ReadFrame(Allocator::DefaultAllocator(), f, 5000);
				l3_fut.wait();
				return got && f.type == static_cast<uint16_t>(MessageType::HELLO);
			});
			Link link3(Allocator::DefaultAllocator(), 5000);
			const auto seq = link3.Send(MessageType::HELLO);
			std::atomic<bool> flusher_started {false};
			auto flush_fut = std::async(std::launch::async, [&]() {
				flusher_started.store(true, std::memory_order_release);
				link3.Flush();
			});
			WaitUntil([&]() { return flusher_started.load(std::memory_order_acquire); });
			auto cli3 = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(l3.BoundEndpoint(), {}), false,
			                                           std::chrono::milliseconds(5000), 5000);
			auto h3 = cli3->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
			REQUIRE(cli3->Start());
			REQUIRE(link3.AttachMux(h3));
			flush_fut.get();
			REQUIRE(link3.HasWritten(seq));
			h3->Close(/*clean=*/true);
			cli3->RequestClose();
			release_l3.set_value();
			REQUIRE(s3_fut.get());
		}
		cli->RequestClose();
		reactor->Stop();
	}

	SECTION("TcpStream non-blocking TLS handshake abort, IsTls, and WorkerServer unknown/STOP/JOIN edge cases") {
		const TestCertificates certs;
		{
			// TLS client against a server that closes immediately during TLS handshake.
			TcpListener plain_srv(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() {
				auto s = plain_srv.Accept();
				if (s) {
					s->Close();
				}
			});
			auto cli = TcpStream::ConnectAsync(plain_srv.BoundEndpoint(), certs.Node());
			REQUIRE(cli->IsTls());
			bool failed = false;
			try {
				while (cli->IsConnectPending()) {
					if (cli->TryStepConnect() == IoStatus::CLOSED) {
						failed = true;
						break;
					}
					std::this_thread::yield();
				}
				while (!failed && cli->NeedsHandshake()) {
					const auto st = cli->TryStepHandshake();
					if (st == IoStatus::CLOSED) {
						failed = true;
						break;
					}
					std::this_thread::yield();
				}
			} catch (const std::exception &) {
				failed = true;
			}
			REQUIRE(failed);
			srv.get();
		}

		// Pre-cancelled TcpStream::Connect fails immediately.
		{
			std::atomic<bool> cancel {true};
			REQUIRE_THROWS_WITH(TcpStream::Connect(Endpoint::Parse("127.0.0.1:1"), {}, 5000, &cancel),
			                    Contains("cancelled"));
		}

		// Direct non-blocking TcpStream API edge cases: plaintext OK/0-byte/CLOSED + mTLS TryStepHandshake/Read/Write
		// + blocking ReadFrame timeout & mid-wait cancel.
		{
			TcpListener plain(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto srv = std::async(std::launch::async, [&]() { return plain.Accept(); });
			auto cli = TcpStream::Connect(plain.BoundEndpoint(), {}, 5000);
			auto accepted = srv.get();
			REQUIRE(cli->TryStepConnect() == IoStatus::OK);
			REQUIRE(cli->TryStepHandshake() == IoStatus::OK);
			idx_t n = 99;
			REQUIRE(cli->TryReadBytes(nullptr, 0, n) == IoStatus::OK);
			REQUIRE(n == 0);
			REQUIRE(cli->TryWriteBytes(nullptr, 0, n) == IoStatus::OK);
			REQUIRE(n == 0);
			Frame f;
			REQUIRE_THROWS_WITH(cli->ReadFrame(Allocator::DefaultAllocator(), f, 15, TcpStream::MAX_FRAME_PAYLOAD_BYTES,
			                                   /*total_deadline=*/true),
			                    Contains("did not finish within"));
			cli->Close();
			REQUIRE(cli->TryStepConnect() == IoStatus::OK);
			REQUIRE(cli->TryStepHandshake() == IoStatus::OK);
			data_t buf[4] = {};
			REQUIRE(cli->TryReadBytes(buf, sizeof(buf), n) == IoStatus::CLOSED);
			REQUIRE(cli->TryWriteBytes(buf, sizeof(buf), n) == IoStatus::CLOSED);
			accepted->Close();
			// Closed TLS stream before handshake reports CLOSED from TryStepHandshake().
			auto closed_tls = TcpStream::ConnectAsync(plain.BoundEndpoint(), certs.Node());
			closed_tls->Close();
			REQUIRE(closed_tls->TryStepHandshake() == IoStatus::CLOSED);
		}
		{
			// Non-blocking mTLS TryStepHandshake + TryWriteBytes + TryReadBytes + clean SSL_shutdown -> CLOSED.
			TcpListener tls_srv(Endpoint::Parse("127.0.0.1:0"), certs.Node());
			auto srv_fut = std::async(std::launch::async, [&]() -> bool {
				auto s = tls_srv.Accept();
				if (!s) {
					return false;
				}
				while (s->NeedsHandshake()) {
					if (s->TryStepHandshake() == IoStatus::CLOSED) {
						return false;
					}
					std::this_thread::yield();
				}
				data_t b[8] = {};
				idx_t got = 0;
				while (got < 4) {
					idx_t n = 0;
					const auto st = s->TryReadBytes(b + got, 4 - got, n);
					if (st == IoStatus::CLOSED) {
						return false;
					}
					if (st == IoStatus::OK) {
						got += n;
					} else {
						std::this_thread::yield();
					}
				}
				s->Close();
				return b[0] == 'O' && b[1] == 'K';
			});
			auto cli = TcpStream::ConnectAsync(tls_srv.BoundEndpoint(), certs.Node());
			while (cli->IsConnectPending()) {
				(void)cli->TryStepConnect();
				std::this_thread::yield();
			}
			while (cli->NeedsHandshake()) {
				(void)cli->TryStepHandshake();
				std::this_thread::yield();
			}
			const data_t msg[4] = {'O', 'K', '!', '\n'};
			idx_t sent = 0;
			while (sent < 4) {
				idx_t n = 0;
				if (cli->TryWriteBytes(msg + sent, 4 - sent, n) == IoStatus::OK) {
					sent += n;
				} else {
					std::this_thread::yield();
				}
			}
			data_t eof_buf[4];
			idx_t n = 0;
			IoStatus st = IoStatus::WANT_READ;
			while (st == IoStatus::WANT_READ || st == IoStatus::WANT_WRITE) {
				st = cli->TryReadBytes(eof_buf, sizeof(eof_buf), n);
				if (st == IoStatus::WANT_READ || st == IoStatus::WANT_WRITE) {
					std::this_thread::yield();
				}
			}
			REQUIRE(st == IoStatus::CLOSED);
			REQUIRE(srv_fut.get());
		}
		{
			// Partial TLS record hitting SSL_ERROR_WANT_READ must NOT keep HasPendingRead() true (prevents 100% CPU
			// spin on IoReactor shard).
			TcpListener tls_srv(Endpoint::Parse("127.0.0.1:0"), certs.Node());
			std::promise<void> release_srv;
			auto rel_fut = release_srv.get_future();
			auto srv_fut = std::async(std::launch::async, [&]() -> bool {
				auto s = tls_srv.Accept();
				if (!s) {
					return false;
				}
				s->AcceptTls(5000);
				// Write an incomplete 64-byte TLS Application Data record directly to the raw socket so SSL_read
				// buffers it in OpenSSL's rbuf (SSL_has_pending == 1) and returns SSL_ERROR_WANT_READ.
				const data_t partial_tls_record[10] = {0x17, 0x03, 0x03, 0x00, 0x40, 0x01, 0x02, 0x03, 0x04, 0x05};
				const int fd = s->NativeFd();
				::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) & ~O_NONBLOCK);
				const bool ok = ::write(fd, partial_tls_record, sizeof(partial_tls_record)) ==
				                static_cast<ssize_t>(sizeof(partial_tls_record));
				rel_fut.wait();
				return ok;
			});
			auto cli_tcp = TcpStream::Connect(tls_srv.BoundEndpoint(), certs.Node(), 5000);
			auto dummy_reactor = make_shared_ptr<IoReactor>(1);
			auto mux_conn = make_shared_ptr<MuxConnection>(dummy_reactor, std::move(cli_tcp), false,
			                                               std::chrono::milliseconds(5000), 5000);
			struct pollfd pfd {};
			pfd.fd = mux_conn->Fd();
			pfd.events = POLLIN;
			REQUIRE(::poll(&pfd, 1, 5000) == 1);
			REQUIRE(mux_conn->OnReadable());
			REQUIRE_FALSE(mux_conn->HasPendingRead());
			release_srv.set_value();
			REQUIRE(srv_fut.get());
		}
		{
			// Mid-handshake cancel during blocking TcpStream::Connect(TLS) exits cleanly with "cancelled".
			TcpListener silent_srv(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> accepted_p;
			auto accepted_fut = accepted_p.get_future();
			std::promise<void> done_p;
			auto done_fut = done_p.get_future();
			auto srv = std::async(std::launch::async, [&]() {
				auto s = silent_srv.Accept();
				accepted_p.set_value();
				done_fut.wait();
				return s != nullptr;
			});
			std::atomic<bool> cancel {false};
			auto canceler = std::async(std::launch::async, [&]() {
				accepted_fut.wait();
				cancel.store(true, std::memory_order_release);
			});
			REQUIRE_THROWS_WITH(TcpStream::Connect(silent_srv.BoundEndpoint(), certs.Node(), 5000, &cancel),
			                    Contains("cancelled"));
			canceler.get();
			done_p.set_value();
			REQUIRE(srv.get());
		}

		// WorkerServer edge cases: unknown first frame, STOP_QUERY on idle stream, unknown JOIN_QUERY, and teardown
		// with active heartbeat thread (verifies ~DatabaseInstance() never deadlocks/terminates).
		{
			DuckDB worker_db(nullptr);
			worker_db.LoadStaticExtension<DuckskeinExtension>();
			Connection wcon(worker_db);
			const auto ep_str = GetText(wcon, "CALL duckskein_start_worker('127.0.0.1:0')");
			const auto ep = Endpoint::Parse(ep_str);

			// Unknown first frame on waiting server connection closes connection cleanly.
			{
				auto s = TcpStream::Connect(ep, {}, 5000);
				s->WriteFrame(999, nullptr, 0, 5000, 1);
				Frame f;
				REQUIRE_FALSE(s->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
			}
			// STOP_QUERY with stream_id != 0 replies QUERY_STOPPED; stream_id == 0 closes.
			{
				auto s = TcpStream::Connect(ep, {}, 5000);
				s->WriteFrame(static_cast<uint16_t>(MessageType::STOP_QUERY), nullptr, 0, 5000, 7);
				Frame f;
				REQUIRE(s->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
				REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
				// Unknown JOIN_QUERY with stream_id != 0 replies SESSION_END.
				WriteMessage(*s, MessageType::JOIN_QUERY, JoinQueryMessage {"no_such_query", 0}, 8);
				REQUIRE(s->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
				REQUIRE(f.type == static_cast<uint16_t>(MessageType::SESSION_END));
			}
			{
				auto s = TcpStream::Connect(ep, {}, 5000);
				s->WriteFrame(static_cast<uint16_t>(MessageType::STOP_QUERY), nullptr, 0, 5000, 0);
				Frame f;
				REQUIRE_FALSE(s->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
			}
			// Active query rejects JOIN_QUERY with invalid position: stream_id != 0 replies SESSION_END,
			// stream_id == 0 closes connection cleanly.
			{
				auto coord_s = TcpStream::Connect(ep, {}, 5000);
				StartQueryMessage start;
				start.query_id = "reject_join_pos";
				start.build_id = LocalBuildId();
				start.position = 0;
				start.workers = {ep_str};
				WriteMessage(*coord_s, MessageType::START_QUERY, start, 1);
				Frame ready;
				REQUIRE(coord_s->ReadFrame(Allocator::DefaultAllocator(), ready, 5000));
				REQUIRE(ready.type == static_cast<uint16_t>(MessageType::QUERY_READY));

				auto j1 = TcpStream::Connect(ep, {}, 5000);
				WriteMessage(*j1, MessageType::JOIN_QUERY, JoinQueryMessage {"reject_join_pos", 99}, 5);
				Frame rf;
				REQUIRE(j1->ReadFrame(Allocator::DefaultAllocator(), rf, 5000));
				REQUIRE(rf.type == static_cast<uint16_t>(MessageType::SESSION_END));

				auto j0 = TcpStream::Connect(ep, {}, 5000);
				WriteMessage(*j0, MessageType::JOIN_QUERY, JoinQueryMessage {"reject_join_pos", 99}, 0);
				REQUIRE_FALSE(j0->ReadFrame(Allocator::DefaultAllocator(), rf, 5000));

				WriteMessage(*coord_s, MessageType::STOP_QUERY, StopQueryMessage {false, false}, 1);
				REQUIRE(coord_s->ReadFrame(Allocator::DefaultAllocator(), rf, 5000));
				REQUIRE(rf.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
			}
			// Aborting an unwritten client stream before Start() on a fresh shared MuxConnection must NOT inject a
			// rogue SESSION_END ahead of a sibling START_QUERY.
			{
				auto r = make_shared_ptr<IoReactor>(1);
				auto mc = make_shared_ptr<MuxConnection>(r, TcpStream::ConnectAsync(ep, {}), false,
				                                         std::chrono::milliseconds(5000), 5000);
				StartQueryMessage start;
				start.query_id = "sibling_survives_unwritten_abort";
				start.build_id = LocalBuildId();
				start.position = 0;
				start.workers = {ep_str};
				auto encoded_start = EncodeMessage(start);
				auto s1 = mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
				                         MessageType::START_QUERY, encoded_start, true);
				std::promise<void> s2_ready;
				auto s2_ready_fut = s2_ready.get_future();
				std::once_flag s2_ready_once;
				std::promise<void> s2_stopped;
				auto s2_stopped_fut = s2_stopped.get_future();
				std::once_flag s2_stopped_once;
				auto s2 = mc->OpenStream(
				    Allocator::DefaultAllocator(), 5000,
				    [&](MessageType t, AllocatedData) {
					    if (t == MessageType::QUERY_READY) {
						    std::call_once(s2_ready_once, [&]() { s2_ready.set_value(); });
					    } else if (t == MessageType::QUERY_STOPPED) {
						    std::call_once(s2_stopped_once, [&]() { s2_stopped.set_value(); });
					    }
				    },
				    nullptr, false, MessageType::START_QUERY, encoded_start, true);
				s1->Close(/*clean=*/false);
				REQUIRE(mc->Start());
				REQUIRE(s2_ready_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				s2->Send(MessageType::STOP_QUERY, EncodeMessage(StopQueryMessage {false, true}));
				REQUIRE(s2_stopped_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				s2->EndSession();
				s2->WaitClosed();
				mc->RequestClose();
				r->Stop();
			}
			// Oversized JOIN_QUERY frame hitting Worker memory_limit triggers server on_unmatched_oom -> SESSION_END.
			{
				DuckDB oom_wdb(nullptr);
				oom_wdb.LoadStaticExtension<DuckskeinExtension>();
				Connection oom_wcon(oom_wdb);
				Run(oom_wcon, "SET memory_limit = '2MB'");
				const auto oom_ep = Endpoint::Parse(GetText(oom_wcon, "CALL duckskein_start_worker('127.0.0.1:0')"));
				auto s = TcpStream::Connect(oom_ep, {}, 5000);
				// First authenticate connection with HELLO so it's a live keepalive channel, then send 10 MiB
				// JOIN_QUERY on stream_id=9 -> server drains OOM and replies SESSION_END on stream_id=9!
				s->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, 5000, 1);
				Frame hf;
				REQUIRE(s->ReadFrame(Allocator::DefaultAllocator(), hf, 5000));
				REQUIRE(hf.type == static_cast<uint16_t>(MessageType::HELLO_REPLY));
				const vector<data_t> big(10ULL * 1024ULL * 1024ULL, 0x33);
				s->WriteFrame(static_cast<uint16_t>(MessageType::JOIN_QUERY), big.data(), big.size(), 5000, 9);
				Frame rf;
				REQUIRE(s->ReadFrame(Allocator::DefaultAllocator(), rf, 5000));
				REQUIRE(rf.type == static_cast<uint16_t>(MessageType::SESSION_END));
				REQUIRE(rf.stream_id == 9);
			}
			// WorkerServer::RegisterAccepted cleans up cleanly when IoReactor is already stopped
			// (conn->Start()==false).
			{
				DuckDB stop_wdb(nullptr);
				stop_wdb.LoadStaticExtension<DuckskeinExtension>();
				WorkerServer ws(*stop_wdb.instance, Endpoint::Parse("127.0.0.1:0"), TransportSettings());
				IoReactor::Get(*stop_wdb.instance)->Stop();
				auto s = TcpStream::Connect(ws.BoundEndpoint(), {}, 5000);
				Frame rf;
				REQUIRE_FALSE(s->ReadFrame(Allocator::DefaultAllocator(), rf, 5000));
				ws.Stop();
			}
			// Destroying DuckDB while a Worker query holds an active stage ClientContext must NOT self-deadlock
			// WorkerServer::Stop() or UAF ~TaskScheduler()/WorkerTaskPump under either threads=1 or threads=2:
			// WorkerDbReaper releases the final DatabaseInstance ref cleanly off-scheduler once the query ends.
			for (const idx_t t : {idx_t(1), idx_t(2)}) {
				auto mid_wdb = make_uniq<DuckDB>(nullptr);
				mid_wdb->LoadStaticExtension<DuckskeinExtension>();
				weak_ptr<DatabaseInstance> weak_inst = mid_wdb->instance;
				string mid_ep_str;
				{
					Connection mid_con(*mid_wdb);
					Run(mid_con, StringUtil::Format("SET threads = %llu", t));
					mid_ep_str = GetText(mid_con, "CALL duckskein_start_worker('127.0.0.1:0')");
				}
				const auto mid_ep = Endpoint::Parse(mid_ep_str);
				string stage_plan;
				SessionSemanticsManifest session_manifest;
				{
					DuckDB plan_db(nullptr);
					Connection plan_con(plan_db);
					session_manifest = SessionSemanticsManifest::CaptureFromContext(*plan_con.context);
					plan_con.context->RunFunctionInTransaction([&]() {
						Parser p(*plan_con.context);
						p.ParseQuery("SELECT 42::BIGINT");
						Planner pl(*plan_con.context);
						pl.CreatePlan(std::move(p.statements[0]));
						auto phys = PhysicalPlanGenerator(*plan_con.context).Plan(std::move(pl.plan));
						MemoryStream ms;
						PhysicalPlanCodec::Serialize(*plan_con.context, phys->Root(), ms);
						stage_plan.assign(reinterpret_cast<const char *>(ms.GetData()), ms.GetPosition());
					});
				}
				auto cs = TcpStream::Connect(mid_ep, {}, 5000);
				StartQueryMessage start;
				start.query_id = StringUtil::Format("close_db_mid_query_%llu", t);
				start.build_id = LocalBuildId();
				start.position = 0;
				start.workers = {mid_ep_str};
				start.session = std::move(session_manifest);
				start.exchange_credit_bytes = 1024ULL * 1024ULL;
				Exchange ex;
				ex.id = 0;
				ex.kind = ExchangeKind::RANGE;
				ex.types = {LogicalType::BIGINT};
				ex.range_keys.push_back(RangeOrderKey {0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST});
				ex.producers = {0};
				ex.consumers = {1};
				start.exchanges.push_back(ex);
				start.tasks.push_back(StageTask {0, stage_plan});
				WriteMessage(*cs, MessageType::START_QUERY, start, 1);
				Frame ready;
				REQUIRE(cs->ReadFrame(Allocator::DefaultAllocator(), ready, 5000));
				REQUIRE(ready.type == static_cast<uint16_t>(MessageType::QUERY_READY));
				cs->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
				// Wait deterministically for RANGE_SAMPLE so StageRunner has executed DoPrepare and is parked in
				// WAIT_RANGE_SPLITTERS holding a live ClientContext before destroying the host DuckDB.
				Frame sample;
				REQUIRE(cs->ReadFrame(Allocator::DefaultAllocator(), sample, 5000));
				REQUIRE(sample.type == static_cast<uint16_t>(MessageType::RANGE_SAMPLE));

				// Destroy the host DuckDB while StageRunner holds the live ClientContext!
				mid_wdb.reset();
				REQUIRE_FALSE(weak_inst.expired());

				// End the query: WorkerDbReaper drops the last DatabaseInstance ref cleanly off-scheduler!
				WriteMessage(*cs, MessageType::STOP_QUERY, StopQueryMessage {false, true}, 1);
				Frame stopped;
				REQUIRE(cs->ReadFrame(Allocator::DefaultAllocator(), stopped, 5000));
				REQUIRE(stopped.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
				cs->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, 1);
				cs->Close();
				WaitUntil([&]() { return weak_inst.expired(); });
				REQUIRE(weak_inst.expired());
			}
			// Destroying DuckDB mid-query when WorkerQuery ALSO owns a live TLS QuerySecretSession (`spool_session`,
			// holding Connection -> ClientContext -> shared_ptr<DatabaseInstance>) must release spool_session while
			// PinnedDbReaperGuard still pins DatabaseInstance, outside server_state->lock, and destroy DatabaseInstance
			// strictly on WorkerDbReaper without self-deadlock or self-join.
			{
				const auto register_s3_type = [](DuckDB &db) {
					SecretType st;
					st.name = Identifier("s3");
					st.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
					st.default_provider = "config";
					auto &sm = SecretManager::Get(*db.instance);
					sm.RegisterSecretType(st);
					CreateSecretFunction fn;
					fn.secret_type = "s3";
					fn.provider = Identifier("config");
					fn.named_parameters["key_id"] = LogicalType::VARCHAR;
					fn.named_parameters["secret"] = LogicalType::VARCHAR;
					fn.function = [](ClientContext &, CreateSecretInput &input) -> unique_ptr<BaseSecret> {
						auto res = make_uniq<KeyValueSecret>(input.scope, input.type, input.provider, input.name);
						res->TrySetValue("key_id", input);
						res->TrySetValue("secret", input);
						return std::move(res);
					};
					sm.RegisterSecretFunction(std::move(fn), OnCreateConflict::REPLACE_ON_CONFLICT);
				};
				const auto tls_settings = certs.Node();
				auto sp_wdb = make_uniq<DuckDB>(nullptr);
				sp_wdb->LoadStaticExtension<DuckskeinExtension>();
				register_s3_type(*sp_wdb);
				weak_ptr<DatabaseInstance> weak_inst = sp_wdb->instance;
				string sp_ep_str;
				{
					Connection sp_con(*sp_wdb);
					Run(sp_con, "SET threads = 1");
					Run(sp_con, "SET GLOBAL duckskein_tls_cert_path = '" + tls_settings.tls_cert_path + "'");
					Run(sp_con, "SET GLOBAL duckskein_tls_key_path = '" + tls_settings.tls_key_path + "'");
					Run(sp_con, "SET GLOBAL duckskein_tls_ca_path = '" + tls_settings.tls_ca_path + "'");
					sp_ep_str = GetText(sp_con, "CALL duckskein_start_worker('127.0.0.1:0')");
				}
				const auto sp_ep = Endpoint::Parse(sp_ep_str);
				vector<string> secrets;
				{
					DuckDB plan_db(nullptr);
					register_s3_type(plan_db);
					Connection plan_con(plan_db);
					Run(plan_con,
					    "CREATE SECRET s3_reaper (TYPE s3, SCOPE 's3://reaper-spool-bucket/', KEY_ID 'K', SECRET 'S')");
					DistributedPlan empty_plan;
					plan_con.context->RunFunctionInTransaction([&]() {
						secrets = CollectQuerySecrets(*plan_con.context, tls_settings, empty_plan,
						                              "s3://reaper-spool-bucket/");
					});
					REQUIRE_FALSE(secrets.empty());
				}
				auto cs = TcpStream::Connect(sp_ep, tls_settings, 5000);
				StartQueryMessage start;
				start.query_id = "close_db_mid_query_spool_session";
				start.build_id = LocalBuildId();
				start.position = 0;
				start.workers = {sp_ep_str};
				start.spool_directory = "s3://reaper-spool-bucket/";
				start.serialized_secrets = std::move(secrets);
				WriteMessage(*cs, MessageType::START_QUERY, start, 1);
				Frame ready;
				REQUIRE(cs->ReadFrame(Allocator::DefaultAllocator(), ready, 5000));
				REQUIRE(ready.type == static_cast<uint16_t>(MessageType::QUERY_READY));

				sp_wdb.reset();
				REQUIRE_FALSE(weak_inst.expired());

				WriteMessage(*cs, MessageType::STOP_QUERY, StopQueryMessage {false, true}, 1);
				Frame stopped;
				REQUIRE(cs->ReadFrame(Allocator::DefaultAllocator(), stopped, 5000));
				REQUIRE(stopped.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
				cs->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, 1);
				cs->Close();
				WaitUntil([&]() { return weak_inst.expired(); });
				REQUIRE(weak_inst.expired());
			}

			// Start ClusterManager heartbeat against this worker, then let both DBs destroy cleanly.
			{
				DuckDB coord_db(nullptr);
				coord_db.LoadStaticExtension<DuckskeinExtension>();
				Connection ccon(coord_db);
				Run(ccon, "CALL duckskein_create_cluster('hb_teardown')");
				Run(ccon, "CALL duckskein_add_worker('hb_teardown', '" + ep_str + "')");
				auto mgr = ClusterManager::Get(*coord_db.instance);
				mgr->SetHeartbeatInterval(std::chrono::milliseconds(10));
				REQUIRE(Rows(*Run(ccon, "SELECT count(*) FROM duckskein_workers('hb_teardown')")).size() == 1);
			}
		}
	}
}

TEST_CASE("OrderedExchangeSink, StageWakeHandle, OrderedExchangeInput, and WorkerQuery audit regressions "
          "(DSK-EXCHANGE-005, DSK-EXCHANGE-014)",
          "[reactor][mux]") {
	SECTION("StageWakeHandle re-arms after early PreventSinkBlocking (LIMIT + sibling UNION error)") {
		TestCluster cluster(3, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		for (idx_t f = 0; f < 6; f++) {
			Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 1000 AS id FROM range(1000)) TO '%s'", f,
			                              dir.Path(StringUtil::Format("rearm_%llu.parquet", f))));
		}
		Run(coord, "CREATE VIEW rearm_t AS FROM '" + dir.Path("rearm_*.parquet") + "'");
		// Branch 1 finishes immediately via LIMIT 1 (triggering Pipeline::PreventSinkBlocking()), while Branch 2
		// throws a SQL error later — StageRunner must re-arm and propagate the exact error instead of hanging!
		const auto err = cluster.FailDistributed(
		    "(SELECT id FROM rearm_t LIMIT 1) UNION ALL "
		    "(SELECT CASE WHEN id = 5999 THEN error('post_prevent_blocking_boom') ELSE id END FROM rearm_t)");
		REQUIRE_THAT(err, Contains("post_prevent_blocking_boom"));

		// Direct StageWakeHandle API coverage (no-callback, interrupted context, Rearm, Detach).
		DuckDB db(nullptr);
		Connection con(db);
		auto active_res = con.Submit("SELECT 1");
		StageWakeHandle noop_handle;
		GlobalSinkState gs;
		noop_handle.Attach(*con.context, gs);
		noop_handle.Rearm(*con.context);
		noop_handle.Detach();

		auto sig = make_shared_ptr<InterruptDoneSignalState>();
		StageWakeHandle active_handle {InterruptState {weak_ptr<InterruptDoneSignalState>(sig)}};
		active_handle.Attach(*con.context, gs);
		active_handle.Rearm(*con.context);
		con.context->Interrupt();
		active_handle.Rearm(*con.context);
		sig->Await();
		active_handle.Detach();
		active_handle.Attach(*con.context, gs);
		active_handle.Rearm(*con.context);
		active_res->Close();
	}

	SECTION("OrderedExchangeInput multi-reader spilled batch 0 is exclusively owned and spill decode error wakes") {
		DuckDB db(nullptr);
		auto &bm = BufferManager::GetBufferManager(*db.instance);
		const vector<LogicalType> types {LogicalType::BIGINT};

		idx_t credit_p1 = 0;
		vector<ExchangeInput::Producer> producers(2);
		producers[0].grant_credit = [](idx_t) {
		};
		producers[0].close = []() {
		};
		producers[1].grant_credit = [&](idx_t b) {
			credit_p1 += b;
		};
		producers[1].close = []() {
		};

		// 6 threads / 2 producers => readers_per_producer = 3 (>= 2!).
		OrderedExchangeInput input(std::move(producers), /*window_bytes=*/512, /*threads=*/6, nullptr, &bm, types);
		auto make_rows = [&](int64_t base, idx_t count) {
			auto ch = make_uniq<DataChunk>();
			ch->Initialize(bm.GetBufferAllocator(), types);
			auto w = FlatVector::Writer<int64_t>(ch->data[0], count);
			for (idx_t i = 0; i < count; i++) {
				w.WriteValue(base + static_cast<int64_t>(i));
			}
			ch->SetChildCardinality(count);
			ExchangeRows r;
			r.count = count;
			r.bytes = 400;
			r.chunk = std::move(ch);
			return r;
		};

		// Park a reader on unfinished Producer 0 so Producer 1 spills into BufferManager (batch 0 across 2 full
		// chunks).
		auto wake_r0 = make_shared_ptr<WakeFlagTask>();
		InterruptState istate {weak_ptr<Task>(wake_r0)};
		ExchangeReader r0;
		ExchangeRows out_0;
		REQUIRE(input.Pop(r0, out_0, istate) == ExchangePopResult::BLOCKED);
		input.Push(1, make_rows(100, STANDARD_VECTOR_SIZE));
		input.Push(1, make_rows(100 + STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE));
		REQUIRE(credit_p1 >= 800);

		// Two concurrent readers select Producer 1 once Producer 0 is finished & empty.
		ExchangeReader r1a, r1b;
		input.Finish(0);
		ExchangeRows out_a;
		REQUIRE(input.Pop(r1a, out_a, istate) == ExchangePopResult::ROWS);
		REQUIRE(r1a.batch_index == Exchange::GetBatchIndex(1, 2, 0));
		REQUIRE(out_a.count == STANDARD_VECTOR_SIZE);

		// Push a regular batch after r1a froze spill so Producer 1 now has batch 1 too.
		input.Push(1, make_rows(20000, 3));
		input.Finish(1);

		// r1b must NOT receive duplicate batch_index 0 — it gets batch 1 directly!
		ExchangeRows out_b;
		REQUIRE(input.Pop(r1b, out_b, istate) == ExchangePopResult::ROWS);
		REQUIRE(r1b.batch_index == Exchange::GetBatchIndex(1, 2, 1));
		REQUIRE(out_b.count == 3);

		// r1a finishes its exclusively-owned spilled batch 0 cleanly.
		REQUIRE(input.Pop(r1a, out_a, istate) == ExchangePopResult::ROWS);
		REQUIRE(r1a.batch_index == Exchange::GetBatchIndex(1, 2, 0));
		REQUIRE(out_a.count == STANDARD_VECTOR_SIZE);
		REQUIRE(input.Pop(r1a, out_a, istate) == ExchangePopResult::FINISHED);
		REQUIRE(input.Pop(r1b, out_b, istate) == ExchangePopResult::FINISHED);

		// Spill decode error on corrupt wire payload resets `spilling = false` and throws cleanly.
		vector<ExchangeInput::Producer> p2(2);
		p2[0].grant_credit = [](idx_t) {
		};
		p2[0].close = []() {
		};
		p2[1].grant_credit = [](idx_t) {
		};
		p2[1].close = []() {
		};
		OrderedExchangeInput bad_input(std::move(p2), 256, 2, nullptr, &bm, types);
		ExchangeReader bad_r0;
		ExchangeRows bad_out;
		REQUIRE(bad_input.Pop(bad_r0, bad_out, istate) == ExchangePopResult::BLOCKED);
		ExchangeRows corrupt;
		corrupt.count = 1;
		corrupt.bytes = 512;
		corrupt.message = bm.GetBufferAllocator().Allocate(16);
		memset(corrupt.message.get(), 0xFF, 16);
		REQUIRE_THROWS(bad_input.Push(1, std::move(corrupt)));
		// Failed spill marks the exchange failed so subsequent Pop() throws instead of silently truncating rows.
		bad_input.Finish(0);
		bad_input.Finish(1);
		REQUIRE_THROWS(bad_input.Pop(bad_r0, bad_out, istate));

		// Fallback early-credit path when constructed without BufferManager also triggers on demand.
		idx_t fallback_credit = 0;
		vector<ExchangeInput::Producer> p3(2);
		p3[0].grant_credit = [](idx_t) {
		};
		p3[0].close = []() {
		};
		p3[1].grant_credit = [&](idx_t b) {
			fallback_credit += b;
		};
		p3[1].close = []() {
		};
		OrderedExchangeInput fb_input(std::move(p3), 512, 1);
		fb_input.Push(1, make_rows(1, 2));
		REQUIRE(fallback_credit == 0);
		ExchangeReader fb_r0;
		ExchangeRows fb_out;
		REQUIRE(fb_input.Pop(fb_r0, fb_out, istate) == ExchangePopResult::BLOCKED);
		REQUIRE(fallback_credit == 400);
		fb_input.Push(1, make_rows(10, 2));
		REQUIRE(fallback_credit == 800);
		fb_input.Finish(0);
		fb_input.Finish(1);
		REQUIRE(fb_input.Pop(fb_r0, fb_out, istate) == ExchangePopResult::ROWS);
		REQUIRE(fb_input.Pop(fb_r0, fb_out, istate) == ExchangePopResult::ROWS);
		REQUIRE(fb_input.Pop(fb_r0, fb_out, istate) == ExchangePopResult::FINISHED);

		// Normal Finish(1) while Producer 1 is spilling via Pop() must retain all spilled rows (zero data loss),
		// and Pop() on reader.batch == last also triggers higher-producer spill.
		{
			std::atomic<bool> finish_injected {false};
			unique_ptr<OrderedExchangeInput> race_input;
			vector<ExchangeInput::Producer> p4(2);
			p4[0].grant_credit = [](idx_t) {
			};
			p4[0].close = []() {
			};
			p4[1].grant_credit = [&](idx_t) {
				if (!finish_injected.exchange(true)) {
					race_input->Finish(1);
					race_input->Push(0, make_rows(50, 1));
				}
			};
			p4[1].close = []() {
			};
			race_input = make_uniq<OrderedExchangeInput>(std::move(p4), 512, /*threads=*/1, nullptr, &bm, types);
			race_input->Push(0, make_rows(1, 1));
			race_input->Push(1, make_rows(100, 3));
			ExchangeReader rr;
			ExchangeRows rout;
			REQUIRE(race_input->Pop(rr, rout, istate) == ExchangePopResult::ROWS);
			REQUIRE(rout.chunk->GetValue(0, 0).GetValue<int64_t>() == 1);
			// Second Pop on reader.batch == last spills Producer 1; grant_credit injects Push(0) and Finish(1) so
			// Pop consumes Producer 0's new row immediately without parking, and retains Producer 1's spilled rows.
			REQUIRE(race_input->Pop(rr, rout, istate) == ExchangePopResult::ROWS);
			REQUIRE(rout.chunk->GetValue(0, 0).GetValue<int64_t>() == 50);
			race_input->Finish(0);
			REQUIRE(race_input->Pop(rr, rout, istate) == ExchangePopResult::ROWS);
			REQUIRE(rout.count == 3);
			REQUIRE(rout.chunk->GetValue(0, 0).GetValue<int64_t>() == 100);
			REQUIRE(race_input->Pop(rr, rout, istate) == ExchangePopResult::FINISHED);
		}
	}

	SECTION("OrderedExchangeSink handles out-of-order batches, UpdateMinBatchIndex, Combine, Finalize, and IsClosed") {
		DuckDB db(nullptr);
		Connection con(db);
		Run(con, "CREATE TABLE t (x BIGINT)");
		auto &bm = BufferManager::GetBufferManager(*db.instance);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT x FROM t");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			PreparedStatementData prep(StatementType::SELECT_STATEMENT);
			prep.types = {LogicalType::BIGINT};
			prep.names = {"x"};
			prep.physical_plan = std::move(phys);

			// Construct ExchangeOutput with a tiny 1-byte credit window so we can test BLOCKED and IsClosed cleanly!
			auto recv_in = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
			                                                                                         []() {
			                                                                                         }}},
			                                                       1024);
			vector<ExchangeOutput::Consumer> consumers(1);
			consumers[0].input = recv_in;
			consumers[0].producer = 0;
			auto output =
			    make_shared_ptr<ExchangeOutput>(0, std::move(consumers), /*window_bytes=*/64, bm.GetBufferAllocator());

			auto wake = make_shared_ptr<StageWakeHandle>();
			bool finished_cb_ran = false;
			OrderedExchangeSink sink(prep, ResultOrdering::BATCH_INDEX_ORDERED, output, wake,
			                         [&]() { finished_cb_ran = true; });
			REQUIRE(sink.GetName() == "DUCKSKEIN_ORDERED_EXCHANGE_SINK");

			ThreadContext tctx(*con.context);
			ExecutionContext ectx(*con.context, tctx, nullptr);
			auto gstate = sink.GetGlobalSinkState(*con.context);
			auto l0 = sink.GetLocalSinkState(ectx);
			auto l1 = sink.GetLocalSinkState(ectx);

			auto sig = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState istate {weak_ptr<InterruptDoneSignalState>(sig)};
			auto make_chunk = [&](int64_t v) {
				auto ch = make_uniq<DataChunk>();
				ch->Initialize(*con.context, {LogicalType::BIGINT});
				ch->data[0].SetValue(0, Value::BIGINT(v));
				ch->SetChildCardinality(1);
				return ch;
			};

			// Batch 1 arrives out-of-order while min_batch = 0; 3 chunks ensure the 3rd stays buffered in RowBatch
			// and is flushed into out_of_order[1] during Combine()!
			l1->partition_info.batch_index = 1;
			l1->partition_info.min_batch_index = 0;
			auto c1 = make_chunk(10);
			OperatorSinkInput in1 {*gstate, *l1, istate};
			REQUIRE(sink.Sink(ectx, *c1, in1) == SinkResultType::NEED_MORE_INPUT);
			REQUIRE(sink.Sink(ectx, *c1, in1) == SinkResultType::NEED_MORE_INPUT);
			REQUIRE(sink.Sink(ectx, *c1, in1) == SinkResultType::NEED_MORE_INPUT);

			// Combine on l1 flushes buffered chunk into out_of_order[1] and marks batch 1 completed.
			OperatorSinkCombineInput comb1 {*gstate, *l1, istate};
			REQUIRE(sink.Combine(ectx, comb1) == SinkCombineResultType::FINISHED);

			// Batch 0 also buffers a 3rd chunk flushed into ready_to_send by Combine()!
			auto l0_comb = sink.GetLocalSinkState(ectx);
			l0_comb->partition_info.batch_index = 0;
			l0_comb->partition_info.min_batch_index = 0;
			auto c0_extra = make_chunk(4);
			OperatorSinkInput in0_comb {*gstate, *l0_comb, istate};
			REQUIRE(sink.Sink(ectx, *c0_extra, in0_comb) == SinkResultType::NEED_MORE_INPUT);
			output->AddCredit(0, 1024ULL * 1024ULL);
			REQUIRE(sink.Sink(ectx, *c0_extra, in0_comb) == SinkResultType::NEED_MORE_INPUT);
			output->AddCredit(0, 1024ULL * 1024ULL);
			REQUIRE(sink.Sink(ectx, *c0_extra, in0_comb) == SinkResultType::NEED_MORE_INPUT);
			OperatorSinkCombineInput comb0_ready {*gstate, *l0_comb, istate};
			idx_t combine_steps = 0;
			while (sink.Combine(ectx, comb0_ready) == SinkCombineResultType::BLOCKED) {
				REQUIRE(++combine_steps <= 16);
				output->AddCredit(0, 1024ULL * 1024ULL);
			}
			output->AddCredit(0, 1024ULL * 1024ULL);

			// Batch 0 arrives on l0 and finishes NextBatch -> advances min_batch past 0 AND completed 1!
			l0->partition_info.batch_index = 0;
			l0->partition_info.min_batch_index = 0;
			auto c0 = make_chunk(5);
			OperatorSinkInput in0 {*gstate, *l0, istate};
			REQUIRE(sink.Sink(ectx, *c0, in0) == SinkResultType::NEED_MORE_INPUT);

			l0->partition_info.batch_index = 2;
			l0->partition_info.min_batch_index = 0;
			OperatorSinkNextBatchInput nb0 {*gstate, *l0, istate};
			// Output window is 64 bytes so draining c0 + c1 will block on credit until AddCredit!
			const auto nb_res = sink.NextBatch(ectx, nb0);
			if (nb_res == SinkNextBatchType::BLOCKED) {
				output->AddCredit(0, 65536);
				REQUIRE(sink.NextBatch(ectx, nb0) == SinkNextBatchType::READY);
			}

			// UpdateMinBatchIndex drains cleanly and returns READY.
			l0->partition_info.min_batch_index = 2;
			REQUIRE(sink.UpdateMinBatchIndex(ectx, nb0) == SinkNextBatchType::READY);

			// Push a chunk into batch 3 (> min_batch=2), then CloseConsumer ->
			// Sink/NextBatch/UpdateMin/Combine/Finalize all clear cleanly without hanging!
			l0->partition_info.batch_index = 3;
			auto c3 = make_chunk(30);
			REQUIRE(sink.Sink(ectx, *c3, in0) == SinkResultType::NEED_MORE_INPUT);
			output->CloseConsumer(0);
			REQUIRE(sink.UpdateMinBatchIndex(ectx, nb0) == SinkNextBatchType::READY);
			REQUIRE(sink.NextBatch(ectx, nb0) == SinkNextBatchType::READY);
			OperatorSinkCombineInput comb0 {*gstate, *l0, istate};
			REQUIRE(sink.Combine(ectx, comb0) == SinkCombineResultType::FINISHED);
			REQUIRE(sink.Sink(ectx, *c3, in0) == SinkResultType::FINISHED);

			// Finalize calls output->Finish() + on_stage_finished() cleanly.
			Executor exec(*con.context);
			struct DummyEvent : public Event {
				explicit DummyEvent(Executor &e) : Event(e) {
				}
				void Schedule() override {
				}
			};
			DummyEvent ev(exec);
			Pipeline *null_pipe = nullptr;
			OperatorSinkFinalizeInput fin {*gstate, istate};
			REQUIRE(sink.Finalize(*null_pipe, ev, *con.context, fin) == SinkFinalizeType::READY);
			REQUIRE(finished_cb_ran);
			REQUIRE(sink.GetResult(*gstate) != nullptr);

			// Also test SOURCE_ORDERED path on OrderedExchangeSink (BLOCKED on Sink & Combine + UpdateMinBatchIndex).
			auto recv_in2 = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
			                                                                                          []() {
			                                                                                          }}},
			                                                        1024);
			vector<ExchangeOutput::Consumer> c2(1);
			c2[0].input = recv_in2;
			c2[0].producer = 0;
			auto out2 = make_shared_ptr<ExchangeOutput>(1, std::move(c2), /*window_bytes=*/1, bm.GetBufferAllocator());
			OrderedExchangeSink src_sink(prep, ResultOrdering::SOURCE_ORDERED, out2, nullptr, nullptr);
			auto gs2 = src_sink.GetGlobalSinkState(*con.context);
			auto ls2 = src_sink.GetLocalSinkState(ectx);
			OperatorSinkNextBatchInput nb2 {*gs2, *ls2, istate};
			REQUIRE(src_sink.NextBatch(ectx, nb2) == SinkNextBatchType::READY);
			REQUIRE(src_sink.UpdateMinBatchIndex(ectx, nb2) == SinkNextBatchType::READY);
			auto row_ch = make_chunk(42);
			OperatorSinkInput sin2 {*gs2, *ls2, istate};
			REQUIRE(src_sink.Sink(ectx, *row_ch, sin2) == SinkResultType::NEED_MORE_INPUT);
			OperatorSinkCombineInput scomb2 {*gs2, *ls2, istate};
			// If RowBatch flushed on Sink, credit window (1 byte) is already full; otherwise Combine flushes it.
			if (src_sink.Combine(ectx, scomb2) == SinkCombineResultType::FINISHED) {
				REQUIRE(src_sink.Sink(ectx, *row_ch, sin2) == SinkResultType::BLOCKED);
				REQUIRE(src_sink.Combine(ectx, scomb2) == SinkCombineResultType::BLOCKED);
			} else {
				REQUIRE(src_sink.Sink(ectx, *row_ch, sin2) == SinkResultType::BLOCKED);
			}
			out2->AddCredit(0, 1024ULL * 1024ULL);
			REQUIRE(src_sink.Sink(ectx, *row_ch, sin2) == SinkResultType::NEED_MORE_INPUT);
			out2->AddCredit(0, 1024ULL * 1024ULL);
			REQUIRE(src_sink.Combine(ectx, scomb2) == SinkCombineResultType::FINISHED);

			// Test ExchangeSink::NextBatch/UpdateMinBatchIndex and StageCollectSink::UpdateMinBatchIndex.
			{
				Exchange ex;
				ex.id = 7;
				ex.kind = ExchangeKind::GATHER;
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0};
				ex.consumers = {1};
				ExchangeSink esink(prep, ex, out2);
				auto egs = esink.GetGlobalSinkState(*con.context);
				auto els = esink.GetLocalSinkState(ectx);
				OperatorSinkNextBatchInput enb {*egs, *els, istate};
				REQUIRE(esink.NextBatch(ectx, enb) == SinkNextBatchType::READY);
				REQUIRE(esink.UpdateMinBatchIndex(ectx, enb) == SinkNextBatchType::READY);

				StageCollectSink csink(prep, ResultOrdering::UNORDERED, nullptr);
				auto cgs = csink.GetGlobalSinkState(*con.context);
				auto cls = csink.GetLocalSinkState(ectx);
				OperatorSinkNextBatchInput cnb {*cgs, *cls, istate};
				REQUIRE(csink.UpdateMinBatchIndex(ectx, cnb) == SinkNextBatchType::READY);

				// Adaptive ExchangeSink::Finalize when output->IsClosed() with buffered rows cleans up & invokes
				// on_stage_finished cleanly.
				auto recv_ad = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
				                                                                                         []() {
				                                                                                         }}},
				                                                       1024);
				vector<ExchangeOutput::Consumer> cad(1);
				cad[0].input = recv_ad;
				cad[0].producer = 0;
				auto out_ad = make_shared_ptr<ExchangeOutput>(9, std::move(cad), 65536, bm.GetBufferAllocator());
				auto gate = make_shared_ptr<AdaptiveRouteGate>();
				AdaptiveSinkConfig acfg;
				acfg.role = AdaptiveRole::BUILD;
				acfg.route = gate;
				acfg.buffer_budget_bytes = 1024ULL * 1024ULL;
				acfg.send_build_stats = [](const AdaptiveBuildStatsMessage &) {
				};
				Exchange ex_ad;
				ex_ad.id = 9;
				ex_ad.kind = ExchangeKind::REPARTITION;
				ex_ad.hash_columns = {0};
				ex_ad.types = {LogicalType::BIGINT};
				ex_ad.producers = {0};
				ex_ad.consumers = {1};
				bool ad_finished_cb = false;
				ExchangeSink asink(prep, ex_ad, out_ad, acfg, nullptr, [&]() { ad_finished_cb = true; });
				auto ags = asink.GetGlobalSinkState(*con.context);
				auto als = asink.GetLocalSinkState(ectx);
				OperatorSinkInput ain {*ags, *als, istate};
				REQUIRE(asink.Sink(ectx, *row_ch, ain) == SinkResultType::NEED_MORE_INPUT);
				gate->SetDecision(AdaptiveRouteMode::NORMAL, {});
				out_ad->CloseConsumer(0);
				OperatorSinkFinalizeInput afin {*ags, istate};
				REQUIRE(asink.Finalize(*null_pipe, ev, *con.context, afin) == SinkFinalizeType::READY);
				REQUIRE(ad_finished_cb);

				// Also close mid-flush inside adaptive Finalize (after first BLOCKED on credit = 1) to exercise the
				// in-loop output->IsClosed() + on_stage_finished path.
				auto recv_ad2 = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
				                                                                                          []() {
				                                                                                          }}},
				                                                        1024);
				vector<ExchangeOutput::Consumer> cad2(1);
				cad2[0].input = recv_ad2;
				cad2[0].producer = 0;
				auto out_ad2 = make_shared_ptr<ExchangeOutput>(10, std::move(cad2), 1, bm.GetBufferAllocator());
				auto gate2 = make_shared_ptr<AdaptiveRouteGate>();
				AdaptiveSinkConfig acfg2 = acfg;
				acfg2.route = gate2;
				bool ad_finished_cb2 = false;
				ExchangeSink asink2(prep, ex_ad, out_ad2, acfg2, nullptr, [&]() { ad_finished_cb2 = true; });
				auto ags2 = asink2.GetGlobalSinkState(*con.context);
				auto als2 = asink2.GetLocalSinkState(ectx);
				OperatorSinkInput ain2 {*ags2, *als2, istate};
				REQUIRE(asink2.Sink(ectx, *row_ch, ain2) == SinkResultType::NEED_MORE_INPUT);
				REQUIRE(asink2.Sink(ectx, *row_ch, ain2) == SinkResultType::NEED_MORE_INPUT);
				gate2->SetDecision(AdaptiveRouteMode::NORMAL, {});
				OperatorSinkFinalizeInput afin2 {*ags2, istate};
				// First Finalize sends chunk 1 (exhausts window=1), then blocks before chunk 2; closing consumer 0
				// wakes Finalize into the in-loop output->IsClosed() branch.
				REQUIRE(asink2.Finalize(*null_pipe, ev, *con.context, afin2) == SinkFinalizeType::BLOCKED);
				out_ad2->CloseConsumer(0);
				REQUIRE(asink2.Finalize(*null_pipe, ev, *con.context, afin2) == SinkFinalizeType::READY);
				REQUIRE(ad_finished_cb2);
			}
		});

		// OrderedExchangeSink spills out-of-order batches exceeding max_buffered_bytes to ColumnDataCollection without
		// blocking producer threads, drains spilled chunks in exact batch order under credit backpressure, and cleans
		// up cleanly across UpdateMinBatchIndex, Combine, and Finalize.
		{
			DuckDB small_db(nullptr);
			Connection scon(small_db);
			Run(scon, "SET memory_limit = '16MB'");
			Run(scon, "CREATE TABLE tv (s VARCHAR)");
			auto &sbm = BufferManager::GetBufferManager(*small_db.instance);
			scon.context->RunFunctionInTransaction([&]() {
				Parser parser(*scon.context);
				parser.ParseQuery("SELECT s FROM tv");
				Planner planner(*scon.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*scon.context).Plan(std::move(planner.plan));
				PreparedStatementData prep(StatementType::SELECT_STATEMENT);
				prep.types = {LogicalType::VARCHAR};
				prep.names = {"s"};
				prep.physical_plan = std::move(phys);

				auto recv_in = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
				                                                                                         []() {
				                                                                                         }}},
				                                                       1024);
				vector<ExchangeOutput::Consumer> cons(1);
				cons[0].input = recv_in;
				cons[0].producer = 0;
				auto out =
				    make_shared_ptr<ExchangeOutput>(2, std::move(cons), /*window_bytes=*/1, sbm.GetBufferAllocator());

				OrderedExchangeSink osink(prep, ResultOrdering::BATCH_INDEX_ORDERED, out);
				ThreadContext stctx(*scon.context);
				ExecutionContext sectx(*scon.context, stctx, nullptr);
				auto gs = osink.GetGlobalSinkState(*scon.context);
				auto lb2 = osink.GetLocalSinkState(sectx);
				auto lb3 = osink.GetLocalSinkState(sectx);
				auto lb4 = osink.GetLocalSinkState(sectx);
				auto lb5 = osink.GetLocalSinkState(sectx);

				auto sig_h = make_shared_ptr<InterruptDoneSignalState>();
				InterruptState istate_h {weak_ptr<InterruptDoneSignalState>(sig_h)};

				auto make_big_str_chunk = [&](char fill) {
					auto ch = make_uniq<DataChunk>();
					ch->Initialize(*scon.context, {LogicalType::VARCHAR});
					const string payload(600, fill);
					for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
						ch->data[0].SetValue(i, Value(payload));
					}
					ch->SetChildCardinality(STANDARD_VECTOR_SIZE);
					return ch;
				};
				auto make_tag_chunk = [&](const string &tag) {
					auto ch = make_uniq<DataChunk>();
					ch->Initialize(*scon.context, {LogicalType::VARCHAR});
					ch->data[0].SetValue(0, Value(tag));
					ch->SetChildCardinality(1);
					return ch;
				};

				// Batch 2 first chunk fits within the 1 MiB budget (buffered in chunks), second chunk overflows and
				// migrates batch 2's existing chunk + new chunk into a BufferManager-backed ColumnDataCollection.
				auto big2a = make_big_str_chunk('a');
				auto big2b = make_big_str_chunk('b');
				lb2->partition_info.batch_index = 2;
				lb2->partition_info.min_batch_index = 0;
				OperatorSinkInput in2 {*gs, *lb2, istate_h};
				REQUIRE(osink.Sink(sectx, *big2a, in2) == SinkResultType::NEED_MORE_INPUT);
				REQUIRE(osink.Sink(sectx, *big2b, in2) == SinkResultType::NEED_MORE_INPUT);
				OperatorSinkCombineInput cmb2 {*gs, *lb2, istate_h};
				REQUIRE(osink.Combine(sectx, cmb2) == SinkCombineResultType::FINISHED);

				// Batch 3 arrives out-of-order while budget is saturated: must spill without returning BLOCKED.
				auto tag3 = make_tag_chunk("batch3");
				lb3->partition_info.batch_index = 3;
				lb3->partition_info.min_batch_index = 0;
				OperatorSinkInput in3 {*gs, *lb3, istate_h};
				REQUIRE(osink.Sink(sectx, *tag3, in3) == SinkResultType::NEED_MORE_INPUT);
				OperatorSinkCombineInput cmb3 {*gs, *lb3, istate_h};
				REQUIRE(osink.Combine(sectx, cmb3) == SinkCombineResultType::FINISHED);

				// Advancing min_batch from 0 -> 1 leaves batch 2 buffered.
				lb2->partition_info.min_batch_index = 1;
				OperatorSinkNextBatchInput um1 {*gs, *lb2, istate_h};
				REQUIRE(osink.UpdateMinBatchIndex(sectx, um1) == SinkNextBatchType::READY);

				// Advancing min_batch to 2 promotes spilled batch 2 (2 chunks) into ready_to_send; with window_bytes=1,
				// DrainReadyToSend blocks between spilled chunks until credit is replenished.
				lb2->partition_info.min_batch_index = 2;
				OperatorSinkNextBatchInput um2 {*gs, *lb2, istate_h};
				idx_t um_steps = 0;
				while (osink.UpdateMinBatchIndex(sectx, um2) == SinkNextBatchType::BLOCKED) {
					REQUIRE(++um_steps <= 32);
					// Replenish ~1.5 MiB per step (1 chunk is ~1.2 MiB) to exercise mid-spill BLOCKED + push_front.
					out->AddCredit(0, 1500ULL * 1024ULL);
				}
				REQUIRE(um_steps >= 2);
				out->AddCredit(0, 16ULL * 1024ULL * 1024ULL);

				// Batch 4 & 5 use indices 5 & 6 (> min_batch=4 after batches 2 & 3 combined), so they arrive
				// out-of-order and spill; Finalize drains them in exact order.
				auto big4 = make_big_str_chunk('d');
				lb4->partition_info.batch_index = 5;
				lb4->partition_info.min_batch_index = 4;
				OperatorSinkInput in4 {*gs, *lb4, istate_h};
				REQUIRE(osink.Sink(sectx, *big4, in4) == SinkResultType::NEED_MORE_INPUT);
				OperatorSinkCombineInput cmb4 {*gs, *lb4, istate_h};
				REQUIRE(osink.Combine(sectx, cmb4) == SinkCombineResultType::FINISHED);

				auto big5 = make_big_str_chunk('e');
				lb5->partition_info.batch_index = 6;
				lb5->partition_info.min_batch_index = 4;
				OperatorSinkInput in5 {*gs, *lb5, istate_h};
				REQUIRE(osink.Sink(sectx, *big5, in5) == SinkResultType::NEED_MORE_INPUT);
				OperatorSinkCombineInput cmb5 {*gs, *lb5, istate_h};
				REQUIRE(osink.Combine(sectx, cmb5) == SinkCombineResultType::FINISHED);

				Executor exec(*scon.context);
				struct DummyEvent2 : public Event {
					explicit DummyEvent2(Executor &e) : Event(e) {
					}
					void Schedule() override {
					}
				};
				DummyEvent2 ev2(exec);
				Pipeline *null_pipe = nullptr;
				OperatorSinkFinalizeInput fin {*gs, istate_h};
				idx_t fin_steps = 0;
				while (osink.Finalize(*null_pipe, ev2, *scon.context, fin) == SinkFinalizeType::BLOCKED) {
					REQUIRE(++fin_steps <= 32);
					out->AddCredit(0, 64ULL * 1024ULL * 1024ULL);
				}

				// Verify exact ordered delivery across spilled and unspilled batches:
				// batch 2 ('a' * 2048, 'b' * 2048), batch 3 ("batch3"), batch 4 ('d' * 2048), batch 5 ('e' * 2048).
				vector<string> got_all;
				ExchangeReader reader;
				while (true) {
					ExchangeRows rows;
					const auto pr = recv_in->Pop(reader, rows, istate_h);
					if (pr == ExchangePopResult::FINISHED) {
						break;
					}
					REQUIRE(pr == ExchangePopResult::ROWS);
					REQUIRE(rows.chunk != nullptr);
					for (idx_t r = 0; r < rows.chunk->size(); r++) {
						got_all.push_back(rows.chunk->GetValue(0, r).ToString());
					}
				}
				REQUIRE(got_all.size() == 4 * STANDARD_VECTOR_SIZE + 1);
				REQUIRE(got_all[0] == string(600, 'a'));
				REQUIRE(got_all[STANDARD_VECTOR_SIZE - 1] == string(600, 'a'));
				REQUIRE(got_all[STANDARD_VECTOR_SIZE] == string(600, 'b'));
				REQUIRE(got_all[2 * STANDARD_VECTOR_SIZE - 1] == string(600, 'b'));
				REQUIRE(got_all[2 * STANDARD_VECTOR_SIZE] == "batch3");
				REQUIRE(got_all[2 * STANDARD_VECTOR_SIZE + 1] == string(600, 'd'));
				REQUIRE(got_all[3 * STANDARD_VECTOR_SIZE] == string(600, 'd'));
				REQUIRE(got_all[3 * STANDARD_VECTOR_SIZE + 1] == string(600, 'e'));
				REQUIRE(got_all[4 * STANDARD_VECTOR_SIZE] == string(600, 'e'));

				// Also exercise output->IsClosed() firing mid-spill inside DrainReadyToSend (after sending chunk 1 of a
				// 2-chunk spilled batch).
				struct CloseOnFirstPushInput : public UnorderedExchangeInput {
					std::function<void()> on_push;
					CloseOnFirstPushInput(vector<Producer> p, idx_t w, std::function<void()> cb)
					    : UnorderedExchangeInput(std::move(p), w), on_push(std::move(cb)) {
					}
					void Push(idx_t producer, ExchangeRows rows) override {
						UnorderedExchangeInput::Push(producer, std::move(rows));
						if (on_push) {
							auto cb = std::move(on_push);
							cb();
						}
					}
				};
				shared_ptr<ExchangeOutput> out_mid_close;
				auto close_in =
				    make_shared_ptr<CloseOnFirstPushInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
				                                                                             []() {
				                                                                             }}},
				                                           1024, [&]() { out_mid_close->CloseConsumer(0); });
				vector<ExchangeOutput::Consumer> cmc(1);
				cmc[0].input = close_in;
				cmc[0].producer = 0;
				out_mid_close = make_shared_ptr<ExchangeOutput>(3, std::move(cmc), 64ULL * 1024ULL * 1024ULL,
				                                                sbm.GetBufferAllocator());
				OrderedExchangeSink osink_mc(prep, ResultOrdering::BATCH_INDEX_ORDERED, out_mid_close);
				auto gs_mc = osink_mc.GetGlobalSinkState(*scon.context);
				auto lb_mc = osink_mc.GetLocalSinkState(sectx);
				lb_mc->partition_info.batch_index = 2;
				lb_mc->partition_info.min_batch_index = 0;
				OperatorSinkInput in_mc {*gs_mc, *lb_mc, istate_h};
				auto mc_a = make_big_str_chunk('m');
				auto mc_b = make_big_str_chunk('n');
				REQUIRE(osink_mc.Sink(sectx, *mc_a, in_mc) == SinkResultType::NEED_MORE_INPUT);
				REQUIRE(osink_mc.Sink(sectx, *mc_b, in_mc) == SinkResultType::NEED_MORE_INPUT);
				OperatorSinkCombineInput cmb_mc {*gs_mc, *lb_mc, istate_h};
				REQUIRE(osink_mc.Combine(sectx, cmb_mc) == SinkCombineResultType::FINISHED);
				lb_mc->partition_info.min_batch_index = 2;
				OperatorSinkNextBatchInput um_mc {*gs_mc, *lb_mc, istate_h};
				REQUIRE(osink_mc.UpdateMinBatchIndex(sectx, um_mc) == SinkNextBatchType::READY);
				REQUIRE(out_mid_close->IsClosed());
			});
		}
	}

	SECTION("WorkerQuery standalone ServeCoordinator non-connection error & StartCoordinatorStream abort race") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();

		// 1. Standalone ServeCoordinator receives a malformed message (non-CONNECTION exception) -> sends QUERY_FAILED
		// and QUERY_STOPPED cleanly without hanging.
		{
			StartQueryMessage start;
			start.query_id = "standalone_malformed_msg";
			start.build_id = LocalBuildId();
			start.position = 0;
			start.workers = {"127.0.0.1:1"};
			WorkerQuery wq(*db.instance, TransportSettings(), start);

			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto client_fut = std::async(std::launch::async, [&]() -> pair<bool, bool> {
				auto s = TcpStream::Connect(listener.BoundEndpoint(), {}, 5000);
				// Send two corrupt RUNTIME_FILTER payloads so the first triggers QUERY_FAILED and the second exercises
				// ReportError's idempotent early-return when `failed` is already set.
				const data_t bad[4] = {0xFF, 0xFF, 0xFF, 0xFF};
				s->WriteFrame(static_cast<uint16_t>(MessageType::RUNTIME_FILTER), bad, sizeof(bad), 5000, 0);
				s->WriteFrame(static_cast<uint16_t>(MessageType::RUNTIME_FILTER), bad, sizeof(bad), 5000, 0);
				bool saw_failed = false;
				bool saw_stopped = false;
				Frame f;
				while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					if (f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED)) {
						saw_failed = true;
						WriteMessage(*s, MessageType::STOP_QUERY, StopQueryMessage {false, false}, 0);
					} else if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
						saw_stopped = true;
						break;
					}
				}
				return {saw_failed, saw_stopped};
			});
			auto srv_tcp = listener.Accept();
			REQUIRE(srv_tcp != nullptr);
			wq.ServeCoordinator(std::move(srv_tcp));
			const auto res = client_fut.get();
			REQUIRE(res.first);
			REQUIRE(res.second);
		}

		// 1b. Standalone ServeCoordinator receiving clean STOP_QUERY with end_session=true uses SendAndEndSession
		// atomically (QUERY_STOPPED followed by SESSION_END).
		{
			StartQueryMessage start;
			start.query_id = "standalone_clean_end_session";
			start.build_id = LocalBuildId();
			start.position = 0;
			start.workers = {"127.0.0.1:1"};
			WorkerQuery wq(*db.instance, TransportSettings(), start);

			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto client_fut = std::async(std::launch::async, [&]() -> pair<bool, bool> {
				auto s = TcpStream::Connect(listener.BoundEndpoint(), {}, 5000);
				WriteMessage(*s, MessageType::STOP_QUERY, StopQueryMessage {false, /*end_session=*/true}, 0);
				bool saw_stopped = false;
				bool saw_end = false;
				Frame f;
				while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
						saw_stopped = true;
					} else if (f.type == static_cast<uint16_t>(MessageType::SESSION_END)) {
						saw_end = true;
						s->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, 0);
						break;
					}
				}
				return {saw_stopped, saw_end};
			});
			auto srv_tcp = listener.Accept();
			REQUIRE(srv_tcp != nullptr);
			wq.ServeCoordinator(std::move(srv_tcp));
			const auto res = client_fut.get();
			REQUIRE(res.first);
			REQUIRE(res.second);
		}

		// 2. StartCoordinatorStream on an already-aborted WorkerQuery under `SET threads = 1` (0 background
		// TaskScheduler threads) must still register WorkerTaskPump and invoke on_finished without hanging.
		{
			DuckDB t1_db(nullptr);
			t1_db.LoadStaticExtension<DuckskeinExtension>();
			Connection t1_con(t1_db);
			Run(t1_con, "SET threads = 1");
			auto reactor = IoReactor::Get(*t1_db.instance);
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto accept_fut = std::async(std::launch::async, [&]() { return listener.Accept(); });
			auto conn = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                           false, std::chrono::milliseconds(5000), 5000);
			auto handle = conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
			REQUIRE(conn->Start());
			auto peer = accept_fut.get();

			StartQueryMessage start;
			start.query_id = "aborted_before_start_t1";
			start.build_id = LocalBuildId();
			start.position = 0;
			start.workers = {"127.0.0.1:1"};
			auto wq = make_shared_ptr<WorkerQuery>(*t1_db.instance, kPlainTransportSettings, start);
			wq->Abort();
			std::promise<void> done;
			auto done_fut = done.get_future();
			std::once_flag once;
			wq->StartCoordinatorStream(
			    wq, handle, [&](shared_ptr<WorkerQuery>) { std::call_once(once, [&]() { done.set_value(); }); });
			REQUIRE(done_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			conn->RequestClose();
		}

		// 2b. ReplicatedDrainTask catches corrupt wire rows, fails materialized exchange, and reports QUERY_FAILED.
		{
			DuckDB rep_db(nullptr);
			rep_db.LoadStaticExtension<DuckskeinExtension>();
			StartQueryMessage start;
			start.query_id = "replicated_corrupt_wire";
			start.build_id = LocalBuildId();
			start.position = 1;
			start.workers = {"127.0.0.1:1", "127.0.0.1:2"};
			Exchange ex;
			ex.id = 0;
			ex.kind = ExchangeKind::MATERIALIZED;
			ex.replicated = true;
			ex.types = {LogicalType::BIGINT};
			ex.producers = {0};
			ex.consumers = {1};
			ex.reader_counts = {1};
			start.exchanges.push_back(ex);
			auto wq = make_shared_ptr<WorkerQuery>(*rep_db.instance, kPlainTransportSettings, start);

			TcpListener coord_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			TcpListener peer_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			std::promise<void> peer_connected;
			auto peer_conn_fut = peer_connected.get_future();
			auto peer_srv_fut = std::async(std::launch::async, [&]() {
				auto ps = peer_l.Accept();
				if (ps) {
					wq->ServeWorker(0, std::move(ps));
				}
			});
			auto peer_cli_fut = std::async(std::launch::async, [&]() {
				auto s = TcpStream::Connect(peer_l.BoundEndpoint(), {}, 5000);
				peer_connected.set_value();
				MemoryStream ms;
				ms.Write<uint32_t>(0);
				ms.Write<uint32_t>(1);
				const data_t bad[8] = {0xFF, 0xFF, 0xFF, 0xFF, 0xDE, 0xAD, 0xBE, 0xEF};
				ms.WriteData(bad, sizeof(bad));
				s->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), ms.GetData(), ms.GetPosition(), 5000,
				              0);
				Frame f;
				while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
				}
			});
			auto coord_cli_fut = std::async(std::launch::async, [&]() -> bool {
				auto s = TcpStream::Connect(coord_l.BoundEndpoint(), {}, 5000);
				peer_conn_fut.wait();
				Frame ready;
				if (!s->ReadFrame(Allocator::DefaultAllocator(), ready, 5000) ||
				    ready.type != static_cast<uint16_t>(MessageType::QUERY_READY)) {
					return false;
				}
				s->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 0);
				bool saw_failed = false;
				Frame f;
				while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					if (f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED)) {
						saw_failed = true;
						WriteMessage(*s, MessageType::STOP_QUERY, StopQueryMessage {false, false}, 0);
					} else if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
						break;
					}
				}
				return saw_failed;
			});
			auto coord_srv = coord_l.Accept();
			REQUIRE(coord_srv != nullptr);
			wq->ServeCoordinator(std::move(coord_srv));
			REQUIRE(coord_cli_fut.get());
			peer_srv_fut.get();
			peer_cli_fut.get();
		}

		// 3. ReschedulableTask direct state machine coverage: PROCESS_PARTIAL TASK_NOT_FINISHED, wake_pending under
		// PROCESS_PARTIAL, wake_pending in Deschedule(), Execute/Deschedule after DONE, and idempotent Pump::Stop().
		{
			DuckDB rt_db(nullptr);
			auto pump = WorkerTaskPump::Get(*rt_db.instance);
			shared_ptr<ProducerToken> token = TaskScheduler::GetScheduler(*rt_db.instance).CreateProducer();
			class ProbeTask : public ReschedulableTask {
			public:
				using ReschedulableTask::ReschedulableTask;
				vector<TaskExecutionResult> script;
				bool wake_on_step = false;
				idx_t step_idx = 0;

			protected:
				TaskExecutionResult Step(TaskExecutionMode) override {
					if (wake_on_step) {
						wake_on_step = false;
						ScheduleOrWake();
					}
					if (step_idx < script.size()) {
						return script[step_idx++];
					}
					return TaskExecutionResult::TASK_FINISHED;
				}
			};
			auto t = make_shared_ptr<ProbeTask>(*rt_db.instance, token, pump);
			t->script = {TaskExecutionResult::TASK_NOT_FINISHED, TaskExecutionResult::TASK_BLOCKED,
			             TaskExecutionResult::TASK_BLOCKED, TaskExecutionResult::TASK_FINISHED};
			REQUIRE(t->Execute(TaskExecutionMode::PROCESS_PARTIAL) == TaskExecutionResult::TASK_NOT_FINISHED);
			t->wake_on_step = true;
			REQUIRE(t->Execute(TaskExecutionMode::PROCESS_PARTIAL) == TaskExecutionResult::TASK_NOT_FINISHED);
			REQUIRE(t->Execute(TaskExecutionMode::PROCESS_ALL) == TaskExecutionResult::TASK_BLOCKED);
			t->ScheduleOrWake();
			t->Deschedule();
			REQUIRE(t->Execute(TaskExecutionMode::PROCESS_ALL) == TaskExecutionResult::TASK_FINISHED);
			REQUIRE(t->Execute(TaskExecutionMode::PROCESS_ALL) == TaskExecutionResult::TASK_FINISHED);
			t->Deschedule();
			auto t_idle = make_shared_ptr<ProbeTask>(*rt_db.instance, token, pump);
			t_idle->Deschedule();
			REQUIRE(t_idle->TryCancelIfIdle());
			REQUIRE_FALSE(t_idle->TryCancelIfIdle());
			REQUIRE_FALSE(t->TryCancelIfIdle());
			pump->Stop();
			pump->Stop();
		}

		// 3b. WorkerTaskPump strictly pumps registered Worker ProducerTokens under SET threads = 1 and NEVER steals
		// tasks from unregistered Coordinator/local SQL ProducerTokens.
		{
			DuckDB iso_db(nullptr);
			Connection iso_con(iso_db);
			Run(iso_con, "SET threads = 1");
			auto pump = WorkerTaskPump::Get(*iso_db.instance);
			auto &sched = TaskScheduler::GetScheduler(*iso_db.instance);
			auto worker_token = sched.CreateProducer();
			auto coord_token = sched.CreateProducer();
			std::atomic<bool> coord_ran {false};
			std::promise<void> worker_ran_p;
			auto worker_ran_f = worker_ran_p.get_future();
			class FlagTask : public Task {
			public:
				explicit FlagTask(std::function<void()> fn_p) : fn(std::move(fn_p)) {
				}
				TaskExecutionResult Execute(TaskExecutionMode) override {
					fn();
					return TaskExecutionResult::TASK_FINISHED;
				}
				string TaskType() const override {
					return "FlagTask";
				}
				std::function<void()> fn;
			};
			const uint64_t reg_id = pump->RegisterProducer(*worker_token, /*is_stage=*/false);
			REQUIRE(reg_id != 0);
			sched.ScheduleTask(*coord_token, make_shared_ptr<FlagTask>([&]() { coord_ran.store(true); }));
			sched.ScheduleTask(*worker_token, make_shared_ptr<FlagTask>([&]() { worker_ran_p.set_value(); }));
			pump->WakeIfNeeded();
			REQUIRE(worker_ran_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			REQUIRE_FALSE(coord_ran.load());
			// Explicitly drain the unregistered coordinator task on the caller thread to prove it stayed queued.
			shared_ptr<Task> remaining;
			REQUIRE(sched.GetTaskFromProducer(*coord_token, remaining));
			REQUIRE(remaining != nullptr);
			REQUIRE(remaining->Execute(TaskExecutionMode::PROCESS_ALL) == TaskExecutionResult::TASK_FINISHED);
			REQUIRE(coord_ran.load());
			pump->UnregisterProducer(reg_id);
			pump->UnregisterProducer(0);
			// Mid-sweep UnregisterProducer on [Q0, Q1] and [Q0, Q1, Q2] under SET threads = 1 must adjust cursor and
			// re-wake PumpLoop so surviving queued producers are never skipped or stranded.
			{
				auto q0 = sched.CreateProducer();
				auto q1 = sched.CreateProducer();
				auto q2 = sched.CreateProducer();
				const uint64_t id0 = pump->RegisterProducer(*q0, /*is_stage=*/false);
				const uint64_t id1 = pump->RegisterProducer(*q1, /*is_stage=*/false);
				const uint64_t id2 = pump->RegisterProducer(*q2, /*is_stage=*/false);
				std::promise<void> q0_started_p;
				auto q0_started_f = q0_started_p.get_future();
				std::promise<void> q0_release_p;
				auto q0_release_f = q0_release_p.get_future();
				std::promise<void> q1_ran_p;
				auto q1_ran_f = q1_ran_p.get_future();
				sched.ScheduleTask(*q0, make_shared_ptr<FlagTask>([&]() {
					q0_started_p.set_value();
					q0_release_f.wait();
				}));
				pump->WakeIfNeeded();
				REQUIRE(q0_started_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				// Unregister Q0 while PumpLoop is mid-sweep (cursor advanced past Q0), then queue a task on Q1:
				// Q1 shifts from index 1 to index 0 and must still execute promptly without hanging.
				pump->UnregisterProducer(id0);
				sched.ScheduleTask(*q1, make_shared_ptr<FlagTask>([&]() { q1_ran_p.set_value(); }));
				q0_release_p.set_value();
				REQUIRE(q1_ran_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				pump->UnregisterProducer(id1);
				pump->UnregisterProducer(id2);
			}
			// PumpLoop retries Task::Deschedule() on transient throw instead of losing wake_pending or leaking state.
			{
				auto q_retry = sched.CreateProducer();
				const uint64_t id_retry = pump->RegisterProducer(*q_retry, /*is_stage=*/false);
				std::promise<void> desched_ok_p;
				auto desched_ok_f = desched_ok_p.get_future();
				class RetryDescheduleTask : public Task {
				public:
					explicit RetryDescheduleTask(std::promise<void> &done_p) : done(done_p) {
					}
					TaskExecutionResult Execute(TaskExecutionMode) override {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					void Deschedule() override {
						if (++calls == 1) {
							throw std::runtime_error("transient_deschedule_oom");
						}
						done.set_value();
					}
					string TaskType() const override {
						return "RetryDescheduleTask";
					}
					std::atomic<int> calls {0};
					std::promise<void> &done;
				};
				auto rt = make_shared_ptr<RetryDescheduleTask>(desched_ok_p);
				sched.ScheduleTask(*q_retry, rt);
				pump->WakeIfNeeded();
				REQUIRE(desched_ok_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				REQUIRE(rt->calls.load() == 2);
				pump->UnregisterProducer(id_retry);
			}
			// PumpLoop catches Task::Execute() exceptions cleanly and breaks out of Deschedule() retry on Stop().
			{
				auto q_err = sched.CreateProducer();
				const uint64_t id_err = pump->RegisterProducer(*q_err, /*is_stage=*/false);
				std::promise<void> throw_exec_p;
				auto throw_exec_f = throw_exec_p.get_future();
				std::promise<void> desched_enter_p;
				auto desched_enter_f = desched_enter_p.get_future();
				class ThrowExecTask : public Task {
				public:
					explicit ThrowExecTask(std::promise<void> &p) : done(p) {
					}
					TaskExecutionResult Execute(TaskExecutionMode) override {
						done.set_value();
						throw std::runtime_error("exec_boom");
					}
					string TaskType() const override {
						return "ThrowExecTask";
					}
					std::promise<void> &done;
				};
				class AlwaysThrowDescheduleTask : public Task {
				public:
					explicit AlwaysThrowDescheduleTask(std::promise<void> &p) : entered(p) {
					}
					TaskExecutionResult Execute(TaskExecutionMode) override {
						return TaskExecutionResult::TASK_BLOCKED;
					}
					void Deschedule() override {
						if (!notified.exchange(true)) {
							entered.set_value();
						}
						throw std::runtime_error("persistent_deschedule_oom");
					}
					string TaskType() const override {
						return "AlwaysThrowDescheduleTask";
					}
					std::atomic<bool> notified {false};
					std::promise<void> &entered;
				};
				sched.ScheduleTask(*q_err, make_shared_ptr<ThrowExecTask>(throw_exec_p));
				pump->WakeIfNeeded();
				REQUIRE(throw_exec_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				sched.ScheduleTask(*q_err, make_shared_ptr<AlwaysThrowDescheduleTask>(desched_enter_p));
				pump->WakeIfNeeded();
				REQUIRE(desched_enter_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				pump->Stop();
				pump->UnregisterProducer(id_err);
			}
			REQUIRE(pump->RegisterProducer(*worker_token, /*is_stage=*/false) == 0);
		}
		// 3c. Multi-threaded (threads=2 and threads=4) multi-worker stage SQL error stress test verifying StageRunner
		// always unregisters its stage ProducerToken before Poll()/ExecuteTask() destroys active_query->executor.
		{
			TestDirectory err_dir;
			for (const idx_t threads : {idx_t(2), idx_t(4)}) {
				TestCluster err_cluster(2, threads);
				auto &con = err_cluster.Coordinator();
				const auto dir_path = err_dir.Path(StringUtil::Format("err_%llu", threads));
				for (idx_t f = 0; f < 4; f++) {
					Run(con, StringUtil::Format(
					             "COPY (SELECT (i + %llu)::VARCHAR AS s FROM range(500) t(i)) TO '%s_%llu.parquet' "
					             "(FORMAT PARQUET)",
					             f * 1000, dir_path, f));
				}
				Run(con, "SET duckskein_execution = 'force'");
				for (idx_t iter = 0; iter < 15; iter++) {
					const auto res =
					    con.Query("SELECT CAST(s || '_bad' AS BIGINT) FROM read_parquet('" + dir_path + "_*.parquet')");
					REQUIRE(res->HasError());
					REQUIRE_THAT(res->GetError(), Catch::Matchers::Contains("Could not convert"));
				}
			}
		}
		// 3d. QuerySettings bounds validation + WorkerDbReaper::Drop(nullptr) no-op.
		{
			WorkerDbReaper reaper;
			reaper.Drop(nullptr);
			reaper.Stop();

			DuckDB set_db(nullptr);
			set_db.LoadStaticExtension<DuckskeinExtension>();
			Connection set_con(set_db);
			auto &db_cfg = DBConfig::GetConfig(*set_db.instance);
			auto &user_cfg = ClientConfig::GetConfig(*set_con.context).user_settings;
			optional_ptr<const ConfigurationOption> opt;
			const auto credit_idx = db_cfg.TryGetSettingIndex(Identifier("duckskein_exchange_credit_bytes"), opt);
			REQUIRE(credit_idx.IsValid());
			user_cfg.SetUserSetting(credit_idx.GetIndex(), Value::UBIGINT(1));
			REQUIRE_THROWS_WITH(QuerySettings::Read(*set_con.context),
			                    Catch::Matchers::Contains("duckskein_exchange_credit_bytes"));
			user_cfg.SetUserSetting(credit_idx.GetIndex(), Value::UBIGINT(16777216));
			const auto rf_idx = db_cfg.TryGetSettingIndex(Identifier("duckskein_runtime_filter_max_wait_ms"), opt);
			REQUIRE(rf_idx.IsValid());
			user_cfg.SetUserSetting(rf_idx.GetIndex(), Value::UBIGINT(9999999));
			REQUIRE_THROWS_WITH(QuerySettings::Read(*set_con.context),
			                    Catch::Matchers::Contains("duckskein_runtime_filter_max_wait_ms"));

			// PeerMultiplexer::OpenStream throws cleanly when IoReactor is already stopped.
			auto pmux = PeerMultiplexer::Get(*set_db.instance);
			IoReactor::Get(*set_db.instance)->Stop();
			REQUIRE_THROWS_WITH(pmux->OpenStream("127.0.0.1:1", TransportSettings(), Allocator::DefaultAllocator(),
			                                     1000, nullptr, nullptr, /*allow_reuse=*/false),
			                    Catch::Matchers::Contains("shutting down"));
		}
		// 3e. MuxConnection draining_oom cleanly reports connection error when peer disconnects mid-oversized frame.
		{
			DuckDB drain_db(nullptr);
			drain_db.LoadStaticExtension<DuckskeinExtension>();
			Connection drain_con(drain_db);
			Run(drain_con, "SET memory_limit = '2MB'");
			const auto ep = Endpoint::Parse(GetText(drain_con, "CALL duckskein_start_worker('127.0.0.1:0')"));
			auto s = TcpStream::Connect(ep, {}, 5000);
			s->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, 5000, 1);
			Frame hf;
			REQUIRE(s->ReadFrame(Allocator::DefaultAllocator(), hf, 5000));
			REQUIRE(hf.type == static_cast<uint16_t>(MessageType::HELLO_REPLY));
			// Send a v5 frame header claiming a 10 MiB JOIN_QUERY payload, write ~3 MiB so the server enters
			// draining_oom past its 2 MiB memory_limit, then disconnect mid-frame to exercise draining_oom EOF.
			const auto fd = s->NativeFd();
			data_t hdr[TcpStream::FRAME_HEADER_BYTES];
			const vector<data_t> partial(3ULL * 1024ULL * 1024ULL, 0x11);
			TcpStream::EncodeFrameHeader(static_cast<uint16_t>(MessageType::JOIN_QUERY), 7, nullptr, 0, hdr);
			Store<uint32_t>(10U * 1024U * 1024U, hdr + 8);
			REQUIRE(::write(fd, hdr, sizeof(hdr)) == static_cast<ssize_t>(sizeof(hdr)));
			idx_t off = 0;
			while (off < partial.size()) {
				const ssize_t n = ::write(fd, partial.data() + off, partial.size() - off);
				if (n <= 0) {
					break;
				}
				off += static_cast<idx_t>(n);
			}
			s->Close();
		}

		// 4. Standalone ServeCoordinator OOM during ReadFrame (non-connection exception outside message handler) ->
		// sends QUERY_FAILED + QUERY_STOPPED cleanly.
		{
			DuckDB oom_db(nullptr);
			oom_db.LoadStaticExtension<DuckskeinExtension>();
			Connection oom_con(oom_db);
			Run(oom_con, "SET memory_limit = '2MB'");

			StartQueryMessage start;
			start.query_id = "standalone_oom_frame";
			start.build_id = LocalBuildId();
			start.position = 0;
			start.workers = {"127.0.0.1:1"};
			WorkerQuery wq(*oom_db.instance, TransportSettings(), start);

			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto client_fut = std::async(std::launch::async, [&]() -> pair<bool, bool> {
				auto s = TcpStream::Connect(listener.BoundEndpoint(), {}, 5000);
				const vector<data_t> big(12ULL * 1024ULL * 1024ULL, 0x42);
				try {
					s->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), big.data(), big.size(), 5000, 0);
				} catch (const std::exception &) {
				}
				bool saw_failed = false;
				bool saw_stopped = false;
				Frame f;
				try {
					while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
						if (f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED)) {
							saw_failed = true;
						} else if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
							saw_stopped = true;
							break;
						}
					}
				} catch (const std::exception &) {
				}
				return {saw_failed, saw_stopped};
			});
			auto srv_tcp = listener.Accept();
			REQUIRE(srv_tcp != nullptr);
			wq.ServeCoordinator(std::move(srv_tcp));
			const auto res = client_fut.get();
			REQUIRE(res.first);
			REQUIRE(res.second);
		}

		// 5. WorkerQuery::OpenPeerMuxStream catch path (closed PeerMultiplexer) and AttachPeerStream closed handle.
		{
			DuckDB peer_db(nullptr);
			peer_db.LoadStaticExtension<DuckskeinExtension>();
			auto reactor = IoReactor::Get(*peer_db.instance);
			auto mux = PeerMultiplexer::Get(*peer_db.instance);

			StartQueryMessage start;
			start.query_id = "peer_open_catch";
			start.build_id = LocalBuildId();
			start.position = 0;
			start.workers = {"127.0.0.1:1", "127.0.0.1:2"};
			Exchange ex;
			ex.id = 0;
			ex.kind = ExchangeKind::REPARTITION;
			ex.types = {LogicalType::BIGINT};
			ex.producers = {0};
			ex.consumers = {1};
			start.exchanges.push_back(ex);
			auto wq = make_shared_ptr<WorkerQuery>(*peer_db.instance, kPlainTransportSettings, start);

			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto accept_fut = std::async(std::launch::async, [&]() { return listener.Accept(); });
			auto conn = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(listener.BoundEndpoint(), {}),
			                                           false, std::chrono::milliseconds(5000), 5000);
			auto dead_peer = conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
			dead_peer->Close();
			REQUIRE_FALSE(wq->AttachPeerStream(99, dead_peer));
			REQUIRE_FALSE(wq->AttachPeerStream(1, dead_peer));

			mux->CloseAll();
			auto coord_peer = accept_fut.get();
			conn->RequestClose();
			if (coord_peer) {
				coord_peer->Close();
			}

			StartQueryMessage start2 = start;
			start2.query_id = "peer_open_catch_2";
			WorkerQuery wq2(*peer_db.instance, TransportSettings(), start2);
			TcpListener l2(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto c2_fut = std::async(std::launch::async, [&]() -> string {
				auto s = TcpStream::Connect(l2.BoundEndpoint(), {}, 5000);
				s->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 0);
				Frame f;
				string err_msg;
				while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
					if (f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED)) {
						err_msg = DecodeMessage<QueryFailedMessage>(f.payload).error.RawMessage();
						WriteMessage(*s, MessageType::STOP_QUERY, StopQueryMessage {false, false}, 0);
					} else if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
						break;
					}
				}
				return err_msg;
			});
			auto s2_tcp = l2.Accept();
			REQUIRE(s2_tcp != nullptr);
			wq2.ServeCoordinator(std::move(s2_tcp));
			REQUIRE_THAT(c2_fut.get(), Contains("multiplexer is closed"));
		}

		// 6. CoordinatorQuery OpenWorkerMuxStream catch path (closed PeerMultiplexer) & ReplicatedDrainTask error.
		{
			TestCluster cluster(2, 2);
			TestDirectory dir;
			auto &coord = cluster.Coordinator();
			for (idx_t f = 0; f < 4; f++) {
				Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 200 AS id FROM range(200)) TO '%s'", f,
				                              dir.Path(StringUtil::Format("rep_%llu.parquet", f))));
			}
			Run(coord, "CREATE VIEW rep_t AS FROM '" + dir.Path("rep_*.parquet") + "'");
			const auto cte_err = cluster.FailDistributed(
			    "WITH m AS MATERIALIZED ("
			    "  SELECT CASE WHEN id = 500 THEN error('replicated_drain_boom') ELSE id END AS x FROM rep_t"
			    ") SELECT count(*) FROM m a JOIN m b ON a.x = b.x");
			REQUIRE_THAT(cte_err, Contains("replicated_drain_boom"));

			PeerMultiplexer::Get(*cluster.Instance(0).instance)->CloseAll();
			Run(coord, "SET duckskein_execution = 'force'");
			const auto res = coord.Query("SELECT count(*) FROM rep_t");
			REQUIRE(res->HasError());
			REQUIRE_THAT(res->GetError(), Contains("WORKER_UNAVAILABLE"));
		}

		// 7. Targeted edge-path coverage: SaveClusterConfig cleanup, AvailableWorkers fresh probe, IoReactor
		// register+remove & throwing callbacks, ReplicatedDrainTask abort-before-run, SendHello after CloseAll,
		// TcpStream zero-byte/closed-pending/TLS-EOF edges, and OrderedExchangeInput spill-scan failure.
		{
			// 7a. SaveClusterConfig MoveFile failure removes its temp file cleanly.
			TestDirectory cfg_dir;
			const auto dir_target = cfg_dir.Path("target_is_dir");
			DuckDB cfg_db(nullptr);
			cfg_db.LoadStaticExtension<DuckskeinExtension>();
			FileSystem::GetFileSystem(*cfg_db.instance).CreateDirectory(dir_target);
			Connection cfg_con(cfg_db);
			Run(cfg_con, "CALL duckskein_create_cluster('save_fail')");
			REQUIRE_THROWS(SaveClusterConfig(*cfg_con.context, dir_target));

			// 7b. ClusterManager::FindAvailableWorkers populates fresh_available after InvalidateAvailabilityCache.
			{
				TestCluster avail_cluster(2, 1);
				auto mgr = ClusterManager::Get(*avail_cluster.Instance(0).instance);
				mgr->InvalidateAvailabilityCache();
				const auto cluster = mgr->GetCluster("test");
				const auto workers = mgr->FindAvailableWorkers(cluster);
				REQUIRE(workers.size() == 2);
			}

			// 7c. IoReactor: same-batch Register+Remove, throwing OnWakeup, throwing OnReadable/OnTimer, throwing
			// timer.
			{
				IoReactor r(1);
				int pfd[2] = {-1, -1};
				REQUIRE(::pipe(pfd) == 0);
				struct PipeGuard {
					int (&fds)[2];
					~PipeGuard() {
						if (fds[0] >= 0) {
							::close(fds[0]);
						}
						if (fds[1] >= 0) {
							::close(fds[1]);
						}
					}
				} pipe_guard {pfd};

				std::promise<void> entered_p;
				auto entered_f = entered_p.get_future();
				std::promise<void> release_p;
				auto release_f = release_p.get_future();
				std::promise<void> removed_closed_p;
				auto removed_closed_f = removed_closed_p.get_future();
				std::promise<void> wakeup_err_p;
				auto wakeup_err_f = wakeup_err_p.get_future();
				std::promise<void> event_err_p;
				auto event_err_f = event_err_p.get_future();
				std::promise<void> handler_timer_err_p;
				auto handler_timer_err_f = handler_timer_err_p.get_future();
				std::promise<void> timer_done_p;
				auto timer_done_f = timer_done_p.get_future();

				struct BlockingHandler : public ReactorHandler {
					std::promise<void> &entered;
					std::future<void> &release;
					std::atomic<bool> fired {false};
					BlockingHandler(std::promise<void> &e, std::future<void> &r) : entered(e), release(r) {
					}
					int Fd() const override {
						return -1;
					}
					uint32_t DesiredEvents() const override {
						return 0;
					}
					bool OnReadable() override {
						return true;
					}
					bool OnWritable() override {
						return true;
					}
					bool OnWakeup() override {
						if (!fired.exchange(true)) {
							entered.set_value();
							release.wait();
						}
						return true;
					}
					void OnClosed(const ErrorData &) override {
					}
				};
				struct CloseTrapHandler : public ReactorHandler {
					std::promise<void> &closed;
					explicit CloseTrapHandler(std::promise<void> &c) : closed(c) {
					}
					int Fd() const override {
						return -1;
					}
					uint32_t DesiredEvents() const override {
						return 0;
					}
					bool OnReadable() override {
						return true;
					}
					bool OnWritable() override {
						return true;
					}
					void OnClosed(const ErrorData &) override {
						closed.set_value();
						throw std::runtime_error("on_closed_ignored");
					}
				};
				struct ThrowingWakeupHandler : public ReactorHandler {
					std::promise<void> &closed;
					explicit ThrowingWakeupHandler(std::promise<void> &c) : closed(c) {
					}
					int Fd() const override {
						return -1;
					}
					uint32_t DesiredEvents() const override {
						return 0;
					}
					bool OnReadable() override {
						return true;
					}
					bool OnWritable() override {
						return true;
					}
					bool OnWakeup() override {
						throw std::runtime_error("wakeup_boom");
					}
					void OnClosed(const ErrorData &err) override {
						if (err.HasError()) {
							closed.set_value();
						}
					}
				};
				struct ThrowingEventHandler : public ReactorHandler {
					int fd;
					std::promise<void> &closed;
					ThrowingEventHandler(int fd_p, std::promise<void> &c) : fd(fd_p), closed(c) {
					}
					int Fd() const override {
						return fd;
					}
					uint32_t DesiredEvents() const override {
						return REACTOR_READ;
					}
					bool OnReadable() override {
						throw std::runtime_error("readable_boom");
					}
					bool OnWritable() override {
						return true;
					}
					void OnClosed(const ErrorData &err) override {
						if (err.HasError()) {
							closed.set_value();
						}
					}
				};
				struct ThrowingTimerHandler : public ReactorHandler {
					std::promise<void> &closed;
					explicit ThrowingTimerHandler(std::promise<void> &c) : closed(c) {
					}
					int Fd() const override {
						return -1;
					}
					uint32_t DesiredEvents() const override {
						return 0;
					}
					std::chrono::steady_clock::time_point NextDeadline() const override {
						return std::chrono::steady_clock::now() - std::chrono::milliseconds(1);
					}
					bool OnReadable() override {
						return true;
					}
					bool OnWritable() override {
						return true;
					}
					bool OnTimer(std::chrono::steady_clock::time_point) override {
						throw std::runtime_error("handler_timer_boom");
					}
					void OnClosed(const ErrorData &err) override {
						if (err.HasError()) {
							closed.set_value();
						}
					}
				};

				const auto h_block = r.Register(make_shared_ptr<BlockingHandler>(entered_p, release_f));
				r.Notify(h_block);
				REQUIRE(entered_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				const auto h_cancel = r.Register(make_shared_ptr<CloseTrapHandler>(removed_closed_p));
				r.Remove(h_cancel);
				release_p.set_value();
				REQUIRE(removed_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

				const auto h_wthrow = r.Register(make_shared_ptr<ThrowingWakeupHandler>(wakeup_err_p));
				r.Notify(h_wthrow);
				REQUIRE(wakeup_err_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

				const auto h_ethrow = r.Register(make_shared_ptr<ThrowingEventHandler>(pfd[0], event_err_p));
				REQUIRE(h_ethrow != 0);
				const char byte = 'x';
				REQUIRE(::write(pfd[1], &byte, 1) == 1);
				REQUIRE(event_err_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

				const auto h_tthrow = r.Register(make_shared_ptr<ThrowingTimerHandler>(handler_timer_err_p));
				REQUIRE(h_tthrow != 0);
				REQUIRE(handler_timer_err_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

				const auto tid = r.ScheduleTimer(std::chrono::steady_clock::now(), [&]() {
					timer_done_p.set_value();
					throw std::runtime_error("timer_boom");
				});
				REQUIRE(tid != 0);
				REQUIRE(timer_done_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				r.Remove(h_block);
				r.Stop();
			}

			// 7d. ReplicatedDrainTask aborted before RUN_QUERY exits cleanly without hanging.
			{
				DuckDB rep_abort_db(nullptr);
				rep_abort_db.LoadStaticExtension<DuckskeinExtension>();
				auto reactor = IoReactor::Get(*rep_abort_db.instance);
				StartQueryMessage start;
				start.query_id = "replicated_abort_before_run";
				start.build_id = LocalBuildId();
				start.position = 1;
				start.workers = {"127.0.0.1:1", "127.0.0.1:2"};
				Exchange ex;
				ex.id = 0;
				ex.kind = ExchangeKind::MATERIALIZED;
				ex.replicated = true;
				ex.types = {LogicalType::BIGINT};
				ex.producers = {0};
				ex.consumers = {1};
				ex.reader_counts = {1};
				start.exchanges.push_back(ex);
				auto wq = make_shared_ptr<WorkerQuery>(*rep_abort_db.instance, kPlainTransportSettings, start);
				TcpListener l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
				auto acc = std::async(std::launch::async, [&]() { return l.Accept(); });
				auto mc = make_shared_ptr<MuxConnection>(reactor, TcpStream::ConnectAsync(l.BoundEndpoint(), {}), false,
				                                         std::chrono::milliseconds(5000), 5000);
				auto h = mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
				REQUIRE(mc->Start());
				auto srv_s = acc.get();
				std::promise<void> fin_p;
				auto fin_f = fin_p.get_future();
				std::once_flag fin_once;
				REQUIRE(wq->StartCoordinatorStream(
				    wq, h, [&](shared_ptr<WorkerQuery>) { std::call_once(fin_once, [&]() { fin_p.set_value(); }); }));
				// Abort while ReplicatedDrainTask is parked before RUN_QUERY; it wakes on `stopping` and exits cleanly.
				wq->Abort();
				REQUIRE(fin_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				mc->RequestClose();
				if (srv_s) {
					srv_s->Close();
				}
			}

			// 7e. PeerMultiplexer::SendHello after CloseAll & TcpStream zero-byte / closed-pending edges.
			{
				DuckDB pm_db(nullptr);
				pm_db.LoadStaticExtension<DuckskeinExtension>();
				auto pmux = PeerMultiplexer::Get(*pm_db.instance);
				pmux->CloseAll();
				REQUIRE_THROWS_WITH(pmux->SendHello("127.0.0.1:1", TransportSettings(), 1000),
				                    Catch::Matchers::Contains("closing"));

				TcpListener l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
				auto acc = std::async(std::launch::async, [&]() { return l.Accept(); });
				auto cli = TcpStream::ConnectAsync(l.BoundEndpoint(), {});
				auto srv = acc.get();
				idx_t n = 99;
				REQUIRE(cli->TryReadBytes(nullptr, 0, n) == IoStatus::OK);
				REQUIRE(n == 0);
				REQUIRE(cli->TryWriteBytes(nullptr, 0, n) == IoStatus::OK);
				REQUIRE(n == 0);
				cli->Close();
				REQUIRE((cli->TryStepConnect() == IoStatus::OK || cli->TryStepConnect() == IoStatus::CLOSED));
				if (srv) {
					srv->Close();
				}

				// MuxConnection: expired reactor Start(), RequestClose() before Start(), and Retire() while idle.
				{
					TcpListener l_mux(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					auto r_tmp = make_shared_ptr<IoReactor>(1);
					weak_ptr<IoReactor> expired_r = r_tmp;
					r_tmp.reset();
					auto mc_exp =
					    make_shared_ptr<MuxConnection>(expired_r, TcpStream::ConnectAsync(l_mux.BoundEndpoint(), {}),
					                                   false, std::chrono::milliseconds(5000), 5000);
					REQUIRE_FALSE(mc_exp->Start());

					auto r_live = make_shared_ptr<IoReactor>(1);
					std::promise<void> closed1_p;
					auto closed1_f = closed1_p.get_future();
					auto mc_preclose =
					    make_shared_ptr<MuxConnection>(r_live, TcpStream::ConnectAsync(l_mux.BoundEndpoint(), {}),
					                                   false, std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
					                                   [&](const MuxConnection &) { closed1_p.set_value(); });
					mc_preclose->RequestClose();
					REQUIRE(mc_preclose->Start());
					REQUIRE(closed1_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

					std::promise<void> closed2_p;
					auto closed2_f = closed2_p.get_future();
					auto mc_retire =
					    make_shared_ptr<MuxConnection>(r_live, TcpStream::ConnectAsync(l_mux.BoundEndpoint(), {}),
					                                   false, std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
					                                   [&](const MuxConnection &) { closed2_p.set_value(); });
					mc_retire->Retire();
					REQUIRE(mc_retire->Start());
					REQUIRE(closed2_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					r_live->Stop();
				}

				// Peer clean EOF during TLS handshake triggers handshake failure, and closed stream returns CLOSED.
				{
					TestCertificates tls_certs;
					TcpListener tls_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					auto accept_fut = std::async(std::launch::async, [&]() {
						auto s = tls_l.Accept();
						if (s) {
							s->Close();
						}
					});
					auto cli_tls = TcpStream::ConnectAsync(tls_l.BoundEndpoint(), tls_certs.Node());
					accept_fut.get();
					REQUIRE_THROWS([&]() {
						for (int i = 0; i < 100; i++) {
							const auto st = cli_tls->TryStepHandshake();
							if (st == IoStatus::OK || st == IoStatus::CLOSED) {
								break;
							}
							pollfd pfd {cli_tls->NativeFd(), POLLIN | POLLOUT, 0};
							::poll(&pfd, 1, 50);
						}
					}());
					cli_tls->Close();
					REQUIRE(cli_tls->TryStepHandshake() == IoStatus::CLOSED);
					REQUIRE_FALSE(cli_tls->HasPendingTlsRead());
				}
			}

			// 7f. OrderedExchangeInput::Pop throws cleanly when Fail() arrives after partial spill scan.
			{
				DuckDB spill_db(nullptr);
				auto &bm = BufferManager::GetBufferManager(*spill_db.instance);
				vector<ExchangeInput::Producer> prods;
				prods.push_back({[](idx_t) {},
				                 []() {
				                 }});
				prods.push_back({[](idx_t) {},
				                 []() {
				                 }});
				OrderedExchangeInput input(std::move(prods), 1024, /*threads=*/1, nullptr, &bm, {LogicalType::BIGINT});
				auto make_chunk = [&](int64_t val) {
					auto c = make_uniq<DataChunk>();
					c->Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT});
					c->data[0].Append(Value::BIGINT(val));
					c->CheckCardinality(1);
					return c;
				};
				auto wake_f = make_shared_ptr<WakeFlagTask>();
				InterruptState istate_f {weak_ptr<Task>(wake_f)};
				ExchangeReader reader;
				ExchangeRows out;
				REQUIRE(input.Pop(reader, out, istate_f) == ExchangePopResult::BLOCKED);
				for (int64_t v = 0; v < 6; v++) {
					input.Push(1, ExchangeRows {make_chunk(v), AllocatedData(), 1, 256});
				}
				input.Finish(0);
				input.Finish(1);

				REQUIRE(input.Pop(reader, out, istate_f) == ExchangePopResult::ROWS);
				input.Fail(ErrorData(ExceptionType::IO, "spill_fail_mid_scan"));
				REQUIRE_THROWS_WITH(input.Pop(reader, out, istate_f), Catch::Matchers::Contains("spill_fail_mid_scan"));
			}

			// 7g. LoadClusterConfig rolls back already-applied settings if a later SetOptionByName throws.
			{
				TestDirectory rb_dir;
				TestCertificates rb_certs;
				const auto &node_tls = rb_certs.Node();
				const auto rb_path = rb_dir.Path("rollback.json");
				{
					DuckDB writer_db(nullptr);
					auto &fs = FileSystem::GetFileSystem(*writer_db.instance);
					auto handle =
					    fs.OpenFile(rb_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
					string json = StringUtil::Format(
					    R"({"version":1,"tls":{"cert_path":"%s","key_path":"%s","ca_path":"%s","insecure_plaintext":false},"clusters":[]})",
					    node_tls.tls_cert_path, node_tls.tls_key_path, node_tls.tls_ca_path);
					handle->Write(json.data(), json.size());
				}
				DuckDB plain_db(nullptr);
				auto &plain_cfg = DBConfig::GetConfig(*plain_db.instance);
				plain_cfg.AddExtensionOption("duckskein_tls_cert_path", "cert", LogicalType::VARCHAR,
				                             Value("orig.pem"));
				// Registering key_path as BIGINT forces SetOptionByName to throw ConversionException after cert_path
				// succeeded, exercising ApplyClusterSettings rollback cleanly.
				plain_cfg.AddExtensionOption("duckskein_tls_key_path", "key", LogicalType::BIGINT, Value::BIGINT(0));
				REQUIRE_THROWS(LoadClusterConfig(*plain_db.instance, nullptr, rb_path, /*verify_workers=*/false));
				Value restored;
				REQUIRE(bool(plain_db.instance->TryGetCurrentSetting("duckskein_tls_cert_path", restored)));
				REQUIRE(restored.ToString() == "orig.pem");
			}

			// 7h. RangeRouter honors flush-phase credit backpressure, cancellation, and post-finish idempotency.
			{
				DuckDB rr_db(nullptr);
				auto &bm = BufferManager::GetBufferManager(*rr_db.instance);
				ColumnDataCollection coll(bm, {LogicalType::BIGINT});
				ColumnDataAppendState astate;
				coll.InitializeAppend(astate);
				DataChunk c;
				c.Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT});
				c.data[0].Append(Value::BIGINT(1));
				c.data[0].Append(Value::BIGINT(2));
				c.data[0].Append(Value::BIGINT(1000));
				c.data[0].Append(Value::BIGINT(2000));
				c.CheckCardinality(4);
				coll.Append(astate, c);

				vector<RangeOrderKey> keys {{0, OrderType::ASCENDING, OrderByNullType::ORDER_DEFAULT}};
				auto samples = SampleRangeKeys(coll, keys, 2, 1, bm.GetBufferAllocator());
				vector<WeightedRangeSample> ws;
				for (const auto &s : samples) {
					ws.push_back({s, 1.0});
				}
				auto splitters = ComputeRangeSplitters(ws, 2, false);

				vector<ExchangeOutput::Consumer> consumers(2);
				consumers[0].link = make_shared_ptr<Link>(bm.GetBufferAllocator());
				consumers[1].link = make_shared_ptr<Link>(bm.GetBufferAllocator());
				ExchangeOutput out(0, std::move(consumers), /*window_bytes=*/1, bm.GetBufferAllocator(),
				                   /*compress_chunks=*/false);
				RangeRouter router(coll, keys, splitters, false, out, bm.GetBufferAllocator());
				auto rr_sig = make_shared_ptr<InterruptDoneSignalState>();
				InterruptState rr_istate {weak_ptr<InterruptDoneSignalState>(rr_sig)};
				REQUIRE_FALSE(router.Step(rr_istate));
				REQUIRE_THROWS_AS(router.Step(rr_istate, []() { return true; }), InterruptException);
				out.AddCredit(0, 1024ULL * 1024ULL);
				out.AddCredit(1, 1024ULL * 1024ULL);
				REQUIRE(router.Step(rr_istate));
				REQUIRE(router.Step(rr_istate));
			}

			// 7i. IoReactor::Shard::Run() drains leftover pending_add entries cleanly when Stop() races Register().
			{
				IoReactor r2(1);
				std::promise<void> ent_p;
				auto ent_f = ent_p.get_future();
				std::promise<void> rel_p;
				auto rel_f = rel_p.get_future();
				std::promise<void> left_p;
				auto left_f = left_p.get_future();
				struct PauseH : public ReactorHandler {
					std::promise<void> &ent;
					std::future<void> &rel;
					std::atomic<bool> once {false};
					PauseH(std::promise<void> &e, std::future<void> &r) : ent(e), rel(r) {
					}
					int Fd() const override {
						return -1;
					}
					uint32_t DesiredEvents() const override {
						return 0;
					}
					bool OnReadable() override {
						return true;
					}
					bool OnWritable() override {
						return true;
					}
					bool OnWakeup() override {
						if (!once.exchange(true)) {
							ent.set_value();
							rel.wait();
						}
						return true;
					}
					void OnClosed(const ErrorData &) override {
					}
				};
				struct LeftH : public ReactorHandler {
					std::promise<void> &closed;
					explicit LeftH(std::promise<void> &c) : closed(c) {
					}
					int Fd() const override {
						return -1;
					}
					uint32_t DesiredEvents() const override {
						return 0;
					}
					bool OnReadable() override {
						return true;
					}
					bool OnWritable() override {
						return true;
					}
					void OnClosed(const ErrorData &) override {
						closed.set_value();
						throw std::runtime_error("leftover_on_closed_ignored");
					}
				};
				const auto hb = r2.Register(make_shared_ptr<PauseH>(ent_p, rel_f));
				r2.Notify(hb);
				REQUIRE(ent_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
				const auto hl = r2.Register(make_shared_ptr<LeftH>(left_p));
				REQUIRE(hl != 0);
				std::thread stopper([&]() { r2.Stop(); });
				std::promise<void> dummy_p;
				WaitUntil([&]() { return r2.Register(make_shared_ptr<LeftH>(dummy_p)) == 0; });
				rel_p.set_value();
				stopper.join();
				REQUIRE(left_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
			}

			// 7j. MuxConnection/MuxStreamHandle/PeerMultiplexer/TcpStream deterministic protocol & lifecycle edges.
			{
				auto r_edge = make_shared_ptr<IoReactor>(1);
				TcpListener l_edge(Endpoint::Parse("127.0.0.1:0"), TransportSettings());

				// Active stream + Retire() -> stays alive until stream closes, then retires; double Close() &
				// post-close SendFrame/SendOneShotReply/OpenStream are safe no-ops.
				{
					std::promise<void> retired_p;
					auto retired_f = retired_p.get_future();
					auto acc_f = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
					auto mc = make_shared_ptr<MuxConnection>(
					    r_edge, TcpStream::ConnectAsync(l_edge.BoundEndpoint(), {}), /*is_server=*/false,
					    std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
					    [&](const MuxConnection &) { retired_p.set_value(); });
					auto s1 = mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
					REQUIRE(s1 != nullptr);
					REQUIRE(mc->Start());
					auto peer_s = acc_f.get();
					mc->Retire();
					REQUIRE(mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false) == nullptr);
					s1->Close();
					s1->Close();
					REQUIRE(retired_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					REQUIRE(s1->Send(MessageType::HEARTBEAT) == 0);
					mc->SendOneShotReply(1, MessageType::QUERY_STOPPED, nullptr, false);
					if (peer_s) {
						peer_s->Close();
					}
				}

				// Server MuxConnection with null on_new_stream closes cleanly on incoming frame.
				{
					std::promise<void> srv_closed_p;
					auto srv_closed_f = srv_closed_p.get_future();
					auto acc_f = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
					auto cli = TcpStream::Connect(l_edge.BoundEndpoint(), {}, 5000);
					auto srv_stream = acc_f.get();
					auto srv_mc = make_shared_ptr<MuxConnection>(
					    r_edge, std::move(srv_stream), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
					    &Allocator::DefaultAllocator(), nullptr,
					    [&](const MuxConnection &) { srv_closed_p.set_value(); });
					REQUIRE(srv_mc->Start());
					cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
					REQUIRE(srv_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					cli->Close();
					// Closed TcpStream::ReadFrame returns false via WaitUntil closed check.
					Frame dummy_f;
					REQUIRE_FALSE(cli->ReadFrame(Allocator::DefaultAllocator(), dummy_f, 100));
				}

				// Server MuxConnection with null server_allocator closes cleanly on non-empty frame payload.
				{
					std::promise<void> srv_closed_p;
					auto srv_closed_f = srv_closed_p.get_future();
					auto acc_f = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
					auto cli = TcpStream::Connect(l_edge.BoundEndpoint(), {}, 5000);
					auto srv_stream = acc_f.get();
					auto srv_mc = make_shared_ptr<MuxConnection>(
					    r_edge, std::move(srv_stream), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
					    nullptr,
					    [](const shared_ptr<MuxConnection> &, uint64_t, MessageType, AllocatedData) {
						    return shared_ptr<MuxStreamHandle>();
					    },
					    [&](const MuxConnection &) { srv_closed_p.set_value(); });
					REQUIRE(srv_mc->Start());
					const vector<data_t> body(TcpStream::MAX_CONTROL_PAYLOAD_BYTES + 16, 0x11);
					cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), body.data(), body.size(), 5000, 1);
					REQUIRE(srv_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					cli->Close();
				}

				// Server MuxConnection: legacy stream_id == 0 close tears down connection cleanly.
				{
					std::promise<void> srv_closed_p;
					auto srv_closed_f = srv_closed_p.get_future();
					auto acc_f = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
					auto cli = TcpStream::Connect(l_edge.BoundEndpoint(), {}, 5000);
					auto srv_stream = acc_f.get();
					shared_ptr<MuxStreamHandle> legacy_h;
					std::promise<void> got_legacy_p;
					auto got_legacy_f = got_legacy_p.get_future();
					auto srv_mc = make_shared_ptr<MuxConnection>(
					    r_edge, std::move(srv_stream), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
					    &Allocator::DefaultAllocator(),
					    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
						    legacy_h = make_shared_ptr<MuxStreamHandle>(c, sid, Allocator::DefaultAllocator(), 5000,
						                                                nullptr, nullptr, false, 0, true);
						    got_legacy_p.set_value();
						    return legacy_h;
					    },
					    [&](const MuxConnection &) { srv_closed_p.set_value(); });
					REQUIRE(srv_mc->Start());
					cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 0);
					REQUIRE(got_legacy_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					legacy_h->Close();
					REQUIRE(srv_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					cli->Close();
				}

				// Client MuxConnection draining_unknown: partial frame payload -> WANT_READ then peer EOF mid-message.
				{
					std::promise<void> cli_closed_p;
					auto cli_closed_f = cli_closed_p.get_future();
					auto acc_f = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
					auto cli_mc = make_shared_ptr<MuxConnection>(
					    r_edge, TcpStream::ConnectAsync(l_edge.BoundEndpoint(), {}), /*is_server=*/false,
					    std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
					    [&](const MuxConnection &) { cli_closed_p.set_value(); });
					auto live_h = cli_mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
					REQUIRE(cli_mc->Start());
					auto srv_stream = acc_f.get();
					// Server writes a v5 frame for unknown stream_id 99 claiming 4096 bytes + only 64 bytes of payload
					// (triggers client `draining_unknown` + WANT_READ), synchronizes one reactor timer, then closes
					// the socket mid-payload to trigger mid-message CLOSED inside draining_unknown.
					data_t hdr[TcpStream::FRAME_HEADER_BYTES];
					TcpStream::EncodeFrameHeader(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), 99, nullptr, 0,
					                             hdr);
					Store<uint32_t>(4096U, hdr + 8);
					data_t partial[64] = {};
					REQUIRE(::write(srv_stream->NativeFd(), hdr, sizeof(hdr)) == static_cast<ssize_t>(sizeof(hdr)));
					REQUIRE(::write(srv_stream->NativeFd(), partial, sizeof(partial)) ==
					        static_cast<ssize_t>(sizeof(partial)));
					std::promise<void> barrier_p;
					auto barrier_f = barrier_p.get_future();
					const auto btid =
					    r_edge->ScheduleTimer(std::chrono::steady_clock::now() + std::chrono::milliseconds(20),
					                          [&]() { barrier_p.set_value(); });
					REQUIRE(btid != 0);
					REQUIRE(barrier_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					srv_stream->Close();
					REQUIRE(cli_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					live_h->Close();
				}

				// Large TLS frame over tight socket buffers exercises TLS WANT_WRITE/WANT_READ backpressure.
				{
					TestCertificates certs;
					TcpListener tls_l(Endpoint::Parse("127.0.0.1:0"), certs.Node());
					std::promise<idx_t> got_bytes_p;
					auto got_bytes_f = got_bytes_p.get_future();
					auto acc_f = std::async(std::launch::async, [&]() { return tls_l.Accept(); });
					auto cli_stream = TcpStream::ConnectAsync(tls_l.BoundEndpoint(), certs.Node());
					const int small_buf = 16384;
					::setsockopt(cli_stream->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_buf, sizeof(small_buf));
					auto cli_mc = make_shared_ptr<MuxConnection>(r_edge, std::move(cli_stream), /*is_server=*/false,
					                                             std::chrono::milliseconds(5000), 10000);
					auto payload = make_shared_ptr<MemoryStream>(512ULL * 1024ULL);
					const vector<data_t> raw(512ULL * 1024ULL, 0x5A);
					payload->WriteData(raw.data(), raw.size());
					auto cli_h = cli_mc->OpenStream(Allocator::DefaultAllocator(), 10000, nullptr, nullptr, false,
					                                MessageType::START_QUERY, payload, /*send_initial=*/true);
					REQUIRE(cli_mc->Start());
					auto srv_stream = acc_f.get();
					::setsockopt(srv_stream->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_buf, sizeof(small_buf));
					auto srv_mc = make_shared_ptr<MuxConnection>(
					    r_edge, std::move(srv_stream), /*is_server=*/true, std::chrono::milliseconds(5000), 10000,
					    &Allocator::DefaultAllocator(),
					    [&](const shared_ptr<MuxConnection> &, uint64_t, MessageType, AllocatedData data) {
						    got_bytes_p.set_value(data.GetSize());
						    return shared_ptr<MuxStreamHandle>();
					    });
					REQUIRE(srv_mc->Start());
					REQUIRE(got_bytes_f.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
					REQUIRE(got_bytes_f.get() == 512ULL * 1024ULL);
					cli_h->Close();
					cli_mc->RequestClose();
					srv_mc->RequestClose();
				}

				// Closed-port connect exercises TcpStream::Connect ECONNREFUSED and PeerMultiplexer dead-channel path.
				{
					Endpoint dead_ep;
					{
						TcpListener ephemeral(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						dead_ep = ephemeral.BoundEndpoint();
					}
					REQUIRE_THROWS(TcpStream::Connect(dead_ep, {}, 5000));
					DuckDB econn_db(nullptr);
					econn_db.LoadStaticExtension<DuckskeinExtension>();
					auto pm = PeerMultiplexer::Get(*econn_db.instance);
					std::promise<void> failed_p;
					auto failed_f = failed_p.get_future();
					auto st = pm->OpenStream(dead_ep.ToString(), TransportSettings(), Allocator::DefaultAllocator(),
					                         5000, nullptr, [&](const MuxStreamCloseInfo &) { failed_p.set_value(); });
					REQUIRE(failed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					st->Close();
				}

				// MuxConnection::OpenStream enforces max_streams under lock, and DispatchFrame emits SESSION_END (for
				// sid != 0) or closes the connection (for sid == 0) when on_new_stream returns a closed handle.
				{
					auto acc_m = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
					auto mc_lim = make_shared_ptr<MuxConnection>(
					    r_edge, TcpStream::ConnectAsync(l_edge.BoundEndpoint(), {}), /*is_server=*/false,
					    std::chrono::milliseconds(5000), 5000, nullptr, nullptr, nullptr, /*max_streams=*/1);
					auto st_only = mc_lim->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
					REQUIRE(st_only != nullptr);
					REQUIRE(mc_lim->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false) ==
					        nullptr);
					st_only->Close();
					mc_lim->RequestClose();
					if (auto ps = acc_m.get()) {
						ps->Close();
					}

					// sid != 0 rejected closed handle -> server sends SESSION_END without closing connection.
					{
						auto acc_r = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
						auto cli = TcpStream::Connect(l_edge.BoundEndpoint(), {}, 5000);
						auto srv_stream = acc_r.get();
						auto srv_mc = make_shared_ptr<MuxConnection>(
						    r_edge, std::move(srv_stream), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
						    &Allocator::DefaultAllocator(),
						    [](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
							    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, Allocator::DefaultAllocator(), 5000,
							                                              nullptr, nullptr, false, 0, true);
							    h->Close();
							    return h;
						    });
						REQUIRE(srv_mc->Start());
						cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 7);
						Frame reply;
						REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), reply, 5000));
						REQUIRE(reply.type == static_cast<uint16_t>(MessageType::SESSION_END));
						REQUIRE(reply.stream_id == 7);
						cli->Close();
						srv_mc->RequestClose();
					}

					// sid == 0 rejected closed handle -> server closes connection immediately.
					{
						std::promise<void> srv_closed_p;
						auto srv_closed_f = srv_closed_p.get_future();
						auto acc_r0 = std::async(std::launch::async, [&]() { return l_edge.Accept(); });
						auto cli = TcpStream::Connect(l_edge.BoundEndpoint(), {}, 5000);
						auto srv_stream = acc_r0.get();
						auto srv_mc = make_shared_ptr<MuxConnection>(
						    r_edge, std::move(srv_stream), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
						    &Allocator::DefaultAllocator(),
						    [](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
							    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, Allocator::DefaultAllocator(), 5000,
							                                              nullptr, nullptr, false, 0, true);
							    h->Close();
							    return h;
						    },
						    [&](const MuxConnection &) { srv_closed_p.set_value(); });
						REQUIRE(srv_mc->Start());
						cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 0);
						REQUIRE(srv_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						cli->Close();
					}
				}

				r_edge->Stop();
			}

			// 7k. ReplicatedDrainTask > 64-chunk slice yield (CHUNKS_PER_SLICE=64) in multi-worker CTE join.
			{
				TestCluster slice_cluster(2, 2);
				TestDirectory slice_dir;
				auto &scon = slice_cluster.Coordinator();
				for (idx_t f = 0; f < 4; f++) {
					Run(scon, StringUtil::Format("COPY (SELECT range + %llu * 40000 AS id FROM range(40000)) TO '%s'",
					                             f, slice_dir.Path(StringUtil::Format("sl_%llu.parquet", f))));
				}
				Run(scon, "CREATE VIEW sl_t AS FROM '" + slice_dir.Path("sl_*.parquet") + "'");
				slice_cluster.Compare("WITH m AS MATERIALIZED (SELECT id FROM sl_t) "
				                      "SELECT count(*) FROM m a JOIN m b ON a.id = b.id WHERE a.id < 10");
			}

			// 7l. Reactor-mode WorkerQuery OpenPeerMuxStream failure (dead peer & closed multiplexer) and
			// malformed WINDOW_PATCH + already-failed ReadFrame OOM -> single QUERY_FAILED + QUERY_STOPPED.
			{
				Endpoint dead_peer_ep;
				{
					TcpListener tmp_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					dead_peer_ep = tmp_l.BoundEndpoint();
				}
				for (const bool close_mux : {false, true}) {
					DuckDB wdb(nullptr);
					wdb.LoadStaticExtension<DuckskeinExtension>();
					auto reactor = IoReactor::Get(*wdb.instance);
					if (close_mux) {
						PeerMultiplexer::Get(*wdb.instance)->CloseAll();
					}
					StartQueryMessage start;
					start.query_id = close_mux ? "open_peer_closed_mux" : "open_peer_dead_ep";
					start.build_id = LocalBuildId();
					start.position = 0;
					start.workers = {"127.0.0.1:1", dead_peer_ep.ToString()};
					Exchange ex;
					ex.id = 0;
					ex.kind = ExchangeKind::REPARTITION;
					ex.types = {LogicalType::BIGINT};
					ex.producers = {0};
					ex.consumers = {1};
					start.exchanges.push_back(ex);
					auto wq = make_shared_ptr<WorkerQuery>(*wdb.instance, kPlainTransportSettings, start);

					TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					auto acc_f = std::async(std::launch::async, [&]() { return cl.Accept(); });
					auto cli = TcpStream::Connect(cl.BoundEndpoint(), {}, 5000);
					auto srv_s = acc_f.get();
					std::promise<void> fin_p;
					auto fin_f = fin_p.get_future();
					auto srv_mc = make_shared_ptr<MuxConnection>(
					    reactor, std::move(srv_s), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
					    &BufferAllocator::Get(*wdb.instance),
					    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
						    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*wdb.instance), 5000,
						                                              nullptr, nullptr, false, 0, true);
						    if (!wq->StartCoordinatorStream(wq, h,
						                                    [&](shared_ptr<WorkerQuery>) { fin_p.set_value(); })) {
							    return shared_ptr<MuxStreamHandle>();
						    }
						    return h;
					    });
					REQUIRE(srv_mc->Start());
					cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
					Frame ready_f;
					REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), ready_f, 5000));
					REQUIRE(ready_f.type == static_cast<uint16_t>(MessageType::QUERY_READY));
					cli->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
					Frame failed_f;
					REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), failed_f, 5000));
					REQUIRE(failed_f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
					WriteMessage(*cli, MessageType::STOP_QUERY, StopQueryMessage {false, true}, 1);
					Frame stopped_f;
					REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), stopped_f, 5000));
					REQUIRE(stopped_f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
					cli->Close();
					REQUIRE(fin_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					srv_mc->RequestClose();
				}

				// Malformed WINDOW_PATCH sets coord_failed_sent; a subsequent ReadFrame OOM on the same query stream
				// emits QUERY_STOPPED cleanly without duplicating QUERY_FAILED.
				{
					DuckDB wdb(nullptr);
					wdb.LoadStaticExtension<DuckskeinExtension>();
					Connection wcon(wdb);
					Run(wcon, "SET memory_limit = '2MB'");
					auto reactor = IoReactor::Get(*wdb.instance);
					StartQueryMessage start;
					start.query_id = "bad_win_patch_then_oom";
					start.build_id = LocalBuildId();
					start.position = 0;
					start.workers = {"127.0.0.1:1"};
					Exchange ex;
					ex.id = 0;
					ex.kind = ExchangeKind::MATERIALIZED;
					ex.types = {LogicalType::BIGINT};
					ex.producers = {0};
					ex.consumers = {0};
					ex.reader_counts = {1};
					ex.window_patch.enabled = true;
					ex.window_patch.stage_types = {LogicalType::BIGINT};
					ex.window_patch.input_column_count = 0;
					ex.window_patch.ops.push_back(WindowPatchOp {WindowPatchKind::ADD_PREFIX_ROWS, 0, 0, 0});
					start.exchanges.push_back(ex);
					auto wq = make_shared_ptr<WorkerQuery>(*wdb.instance, kPlainTransportSettings, start);

					TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					auto acc_f = std::async(std::launch::async, [&]() { return cl.Accept(); });
					auto cli = TcpStream::Connect(cl.BoundEndpoint(), {}, 5000);
					auto srv_s = acc_f.get();
					std::promise<void> fin_p;
					auto fin_f = fin_p.get_future();
					auto srv_mc = make_shared_ptr<MuxConnection>(
					    reactor, std::move(srv_s), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
					    &BufferAllocator::Get(*wdb.instance),
					    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
						    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*wdb.instance), 5000,
						                                              nullptr, nullptr, false, 0, true);
						    if (!wq->StartCoordinatorStream(wq, h,
						                                    [&](shared_ptr<WorkerQuery>) { fin_p.set_value(); })) {
							    return shared_ptr<MuxStreamHandle>();
						    }
						    return h;
					    });
					REQUIRE(srv_mc->Start());
					cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
					Frame ready_f;
					REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), ready_f, 5000));
					REQUIRE(ready_f.type == static_cast<uint16_t>(MessageType::QUERY_READY));
					// Send a WINDOW_PATCH with prefix_rows > total_rows (triggers Validate error).
					WindowPatchMessage bad_wp;
					bad_wp.stage = 0;
					bad_wp.patch.prefix_rows = 10;
					bad_wp.patch.total_rows = 5;
					WriteMessage(*cli, MessageType::WINDOW_PATCH, bad_wp, 1);
					Frame failed_f;
					REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), failed_f, 5000));
					REQUIRE(failed_f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
					// Follow with an oversized payload exceeding 2MB memory_limit to trigger ReadFrame OOM after
					// coord_failed_sent is already true -> Worker sends QUERY_STOPPED cleanly without duplicate FAILED.
					const vector<data_t> big(4ULL * 1024ULL * 1024ULL, 0x33);
					try {
						cli->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), big.data(), big.size(), 5000, 1);
					} catch (const std::exception &) {
					}
					Frame stopped_f;
					REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), stopped_f, 5000));
					REQUIRE(stopped_f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
					cli->Close();
					REQUIRE(fin_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					srv_mc->RequestClose();
				}

				// 7m. ClusterManager::FindAvailableWorkers uses fresh probe result when invalidated_seq skips caching
				// while replies_epoch is unchanged.
				{
					DuckDB coord_db(nullptr);
					coord_db.LoadStaticExtension<DuckskeinExtension>();
					auto mgr = ClusterManager::Get(*coord_db.instance);
					TcpListener hold_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					const Endpoint held_ep = hold_l.BoundEndpoint();
					const string ep_str = held_ep.ToString();
					std::promise<void> got_hello_p;
					auto got_hello_f = got_hello_p.get_future();
					std::promise<void> reply_go_p;
					auto reply_go_f = reply_go_p.get_future();
					auto server_fut = std::async(std::launch::async, [&]() {
						auto s = hold_l.Accept();
						hold_l.Close();
						Frame hf;
						if (s && s->ReadFrame(Allocator::DefaultAllocator(), hf, 5000)) {
							got_hello_p.set_value();
							reply_go_f.wait();
							HelloReply hr;
							hr.build_id = LocalBuildId();
							WriteMessage(*s, MessageType::HELLO_REPLY, hr, hf.stream_id);
							// Keep accepted socket open until client reads reply.
							Frame drain;
							try {
								s->ReadFrame(Allocator::DefaultAllocator(), drain, 1000);
							} catch (const std::exception &) {
							}
						}
					});
					auto find_fut = std::async(
					    std::launch::async, [&]() { return mgr->FindAvailableWorkers(Cluster {"adhoc", {ep_str}}); });
					REQUIRE(got_hello_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					// Start local Worker on the exact released port so invalidated_seq[ep_str] > probe_seq without
					// changing replies_epoch; AskWorkers skips caching into replies and FindAvailableWorkers uses
					// fresh_available.
					struct ReplyRelease {
						std::promise<void> &p;
						bool released = false;
						~ReplyRelease() {
							if (!released) {
								p.set_value();
							}
						}
					} reply_release {reply_go_p};
					REQUIRE(mgr->StartWorker(ep_str) == ep_str);
					reply_go_p.set_value();
					reply_release.released = true;
					REQUIRE(find_fut.get() == vector<string> {ep_str});
					server_fut.get();
				}

				// 7n. OrderedExchangeInput spill edges: zero-row chunk, Fail/Push/Close during spill, spilling reader
				// wake.
				{
					DuckDB edb(nullptr);
					auto &bm = BufferManager::GetBufferManager(*edb.instance);
					const vector<LogicalType> btypes {LogicalType::BIGINT};
					auto make_rows_n = [&](int64_t val, idx_t cnt, idx_t bytes) {
						auto c = make_uniq<DataChunk>();
						c->Initialize(bm.GetBufferAllocator(), btypes);
						for (idx_t i = 0; i < cnt; i++) {
							c->data[0].Append(Value::BIGINT(val + static_cast<int64_t>(i)));
						}
						c->SetChildCardinality(cnt);
						return ExchangeRows {std::move(c), AllocatedData(), cnt, bytes};
					};
					auto w_task = make_shared_ptr<WakeFlagTask>();
					InterruptState ist {weak_ptr<Task>(w_task)};

					// Case A: zero-row chunk during spill + Push(0) arriving inside Place 2 SpillHigherProducersLocked.
					{
						unique_ptr<OrderedExchangeInput> in;
						std::atomic<bool> injected {false};
						vector<ExchangeInput::Producer> ps(2);
						ps[0].grant_credit = [](idx_t) {
						};
						ps[0].close = []() {
						};
						ps[1].grant_credit = [&](idx_t) {
							if (!injected.exchange(true)) {
								in->Push(0, make_rows_n(42, 1, 64));
							}
						};
						ps[1].close = []() {
						};
						in = make_uniq<OrderedExchangeInput>(std::move(ps), 512, 1, nullptr, &bm, btypes);
						in->Push(1, make_rows_n(0, 0, 300));
						in->Push(1, make_rows_n(10, 1, 300));
						ExchangeReader r;
						ExchangeRows out;
						REQUIRE(in->Pop(r, out, ist) == ExchangePopResult::ROWS);
						REQUIRE(out.chunk->GetValue(0, 0).GetValue<int64_t>() == 42);
						in->Finish(0);
						in->Finish(1);
						REQUIRE(in->Pop(r, out, ist) == ExchangePopResult::ROWS);
						REQUIRE(out.chunk->GetValue(0, 0).GetValue<int64_t>() == 10);
						REQUIRE(in->Pop(r, out, ist) == ExchangePopResult::FINISHED);
					}

					// Case B: Fail() injected during Place 1 and Place 2 SpillHigherProducersLocked throws cleanly.
					for (const bool place1 : {true, false}) {
						unique_ptr<OrderedExchangeInput> in;
						vector<ExchangeInput::Producer> ps(2);
						ps[0].grant_credit = [](idx_t) {
						};
						ps[0].close = []() {
						};
						ps[1].grant_credit = [&](idx_t) {
							in->Fail(ErrorData(IOException("spill_fail_cb")));
						};
						ps[1].close = []() {
						};
						in = make_uniq<OrderedExchangeInput>(std::move(ps), 512, 1, nullptr, &bm, btypes);
						ExchangeReader r;
						ExchangeRows out;
						if (place1) {
							in->Push(0, make_rows_n(1, 1, 64));
							REQUIRE(in->Pop(r, out, ist) == ExchangePopResult::ROWS);
						}
						in->Push(1, make_rows_n(2, 1, 400));
						REQUIRE_THROWS_WITH(in->Pop(r, out, ist), Contains("spill_fail_cb"));
					}

					// Case C: CloseAll() while Producer 1 is spilling discards spilled_local and wakes blocked readers.
					{
						unique_ptr<OrderedExchangeInput> in;
						vector<ExchangeInput::Producer> ps(2);
						ps[0].grant_credit = [](idx_t) {
						};
						ps[0].close = []() {
						};
						ps[1].grant_credit = [](idx_t) {
						};
						ps[1].close = []() {
						};
						in = make_uniq<OrderedExchangeInput>(std::move(ps), 512, 2, nullptr, &bm, btypes);
						// Build a large valid encoded chunk so SpillQueueLocked takes enough time for a concurrent
						// reader or CloseAll() when triggered via a synchronized Push(1) + Pop(1) sequence.
						DataChunk big_c;
						big_c.Initialize(bm.GetBufferAllocator(), btypes);
						for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
							big_c.data[0].Append(Value::BIGINT(static_cast<int64_t>(i)));
						}
						big_c.CheckCardinality(STANDARD_VECTOR_SIZE);
						auto encoded = ChunkCodec::Encode(0, big_c, true, bm.GetBufferAllocator());
						REQUIRE_FALSE(encoded.empty());
						auto make_wire = [&]() {
							const auto &m = encoded[0];
							auto buf = bm.GetBufferAllocator().Allocate(m->GetPosition());
							memcpy(buf.get(), m->GetData(), m->GetPosition());
							return ExchangeRows {nullptr, std::move(buf), STANDARD_VECTOR_SIZE, 400};
						};
						ExchangeReader r0;
						ExchangeRows o0;
						REQUIRE(in->Pop(r0, o0, ist) == ExchangePopResult::BLOCKED);
						for (int k = 0; k < 4; k++) {
							in->Push(1, make_wire());
						}
						in->Finish(0);
						in->Finish(1);
						// Exhaust spilled batch completely, then Fail() right after last chunk triggers re-lock error.
						ExchangeReader r1;
						ExchangeRows o1;
						REQUIRE(in->Pop(r1, o1, ist) == ExchangePopResult::ROWS);
						in->Fail(ErrorData(IOException("post_spill_scan_fail")));
						while (true) {
							try {
								const auto res = in->Pop(r1, o1, ist);
								REQUIRE(res == ExchangePopResult::ROWS);
							} catch (const std::exception &ex) {
								REQUIRE_THAT(ex.what(), Contains("post_spill_scan_fail"));
								break;
							}
						}
						// Corrupt spill while Producer 0 has a parked `last->blocked_reader` wakes batch_reader cleanly
						// and marks the exchange failed.
						{
							vector<ExchangeInput::Producer> ps_b(2);
							for (auto &p : ps_b) {
								p.grant_credit = [](idx_t) {
								};
								p.close = []() {
								};
							}
							OrderedExchangeInput in_b(std::move(ps_b), 256, 2, nullptr, &bm, btypes);
							in_b.Push(0, make_rows_n(7, 1, 64));
							auto w_b = make_shared_ptr<WakeFlagTask>();
							InterruptState ist_b {weak_ptr<Task>(w_b)};
							ExchangeReader rb;
							ExchangeRows ob;
							REQUIRE(in_b.Pop(rb, ob, ist_b) == ExchangePopResult::ROWS);
							REQUIRE(in_b.Pop(rb, ob, ist_b) == ExchangePopResult::BLOCKED);
							ExchangeRows bad_msg;
							bad_msg.count = 1;
							bad_msg.bytes = 512;
							bad_msg.message = bm.GetBufferAllocator().Allocate(16);
							memset(bad_msg.message.get(), 0xFF, 16);
							REQUIRE_THROWS(in_b.Push(1, std::move(bad_msg)));
							REQUIRE(w_b->woken.load() == 1);
						}

						// Synchronized CloseAll() and spilling-reader wakeup while Producer 1 decodes a multi-chunk
						// wire spill outside OrderedExchangeInput::lock.
						for (const bool inject_close : {false, true}) {
							vector<LogicalType> stypes {LogicalType::VARCHAR};
							DataChunk str_chunk;
							str_chunk.Initialize(bm.GetBufferAllocator(), stypes);
							const string payload_str(256, 'z');
							for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
								str_chunk.data[0].SetValue(i, Value(payload_str));
							}
							str_chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
							auto enc_str = ChunkCodec::Encode(0, str_chunk, true, bm.GetBufferAllocator());
							REQUIRE_FALSE(enc_str.empty());

							vector<ExchangeInput::Producer> ps_s(2);
							for (auto &p : ps_s) {
								p.grant_credit = [](idx_t) {
								};
								p.close = []() {
								};
							}
							OrderedExchangeInput in_s(std::move(ps_s), 512, 2, nullptr, &bm, stypes);
							for (int k = 0; k < 24; k++) {
								const auto &m = enc_str[0];
								auto buf = bm.GetBufferAllocator().Allocate(m->GetPosition());
								memcpy(buf.get(), m->GetData(), m->GetPosition());
								in_s.Push(1, ExchangeRows {nullptr, std::move(buf), STANDARD_VECTOR_SIZE, 400});
							}
							// Thread A starts Pop() on Producer 0 -> enters SpillHigherProducersLocked(0) -> unlocks
							// `guard` while decoding 24 compressed string chunks for Producer 1.
							auto w_a = make_shared_ptr<WakeFlagTask>();
							InterruptState ist_a {weak_ptr<Task>(w_a)};
							std::promise<void> started_p;
							auto started_f = started_p.get_future();
							auto fut_a = std::async(std::launch::async, [&]() {
								ExchangeReader ra;
								ExchangeRows oa;
								started_p.set_value();
								return in_s.Pop(ra, oa, ist_a);
							});
							started_f.wait();
							in_s.Finish(0);
							// Poll Pop(r1) until we observe `queue.spilling == true` (BLOCKED) or spill already
							// completed; when BLOCKED is observed, either wake cleanly or CloseAll() mid-spill.
							auto w_b = make_shared_ptr<WakeFlagTask>();
							InterruptState ist_b {weak_ptr<Task>(w_b)};
							ExchangeReader r1;
							ExchangeRows o1;
							const auto res_b = in_s.Pop(r1, o1, ist_b);
							if (inject_close) {
								in_s.CloseAll();
							}
							(void)fut_a.get();
							if (!inject_close) {
								in_s.Finish(1);
								if (res_b == ExchangePopResult::BLOCKED) {
									const auto dl_s = std::chrono::steady_clock::now() + std::chrono::seconds(5);
									while (w_b->woken.load() == 0 && std::chrono::steady_clock::now() < dl_s) {
										std::this_thread::yield();
									}
									REQUIRE(w_b->woken.load() >= 1);
								}
							}
						}
					}
				}

				// 7o. IoReactor guard edges: null handler, post-stop Register, invalid handle Notify/Remove/Cancel,
				// HasPendingRead() fast-path in ComputeWaitMs.
				{
					auto r = make_shared_ptr<IoReactor>(1);
					REQUIRE(r->Register(nullptr) == 0);
					r->Notify(0);
					r->Remove(0);
					r->CancelTimer(0);
					struct PendingReadHandler : public ReactorHandler {
						int fds[2] {-1, -1};
						std::atomic<int> reads {0};
						PendingReadHandler() {
							REQUIRE(::pipe(fds) == 0);
						}
						~PendingReadHandler() override {
							if (fds[0] >= 0) {
								::close(fds[0]);
							}
							if (fds[1] >= 0) {
								::close(fds[1]);
							}
						}
						int Fd() const override {
							return fds[0];
						}
						uint32_t DesiredEvents() const override {
							return REACTOR_READ;
						}
						bool HasPendingRead() const override {
							return reads.load() < 2;
						}
						bool OnReadable() override {
							reads.fetch_add(1);
							return true;
						}
						bool OnWritable() override {
							return true;
						}
						bool OnTimer(std::chrono::steady_clock::time_point) override {
							return true;
						}
						bool OnWakeup() override {
							return true;
						}
						void OnClosed(const ErrorData &) override {
						}
					};
					auto ph = make_shared_ptr<PendingReadHandler>();
					const uint64_t h = r->Register(ph);
					REQUIRE(h != 0);
					const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
					while (ph->reads.load() == 0 && std::chrono::steady_clock::now() < dl) {
						std::this_thread::yield();
					}
					REQUIRE(ph->reads.load() >= 1);
					const auto dl2 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
					while (ph->reads.load() < 2 && std::chrono::steady_clock::now() < dl2) {
						std::this_thread::yield();
					}
					REQUIRE(ph->reads.load() >= 2);
					r->Stop();
					r->Notify(h);
					REQUIRE(r->Register(ph) == 0);
				}

				// 7p. MuxConnection write backpressure (WANT_WRITE), mid-write peer close, Retire(), TLS handshake
				// edges, and idle eviction.
				{
					auto r = make_shared_ptr<IoReactor>(1);
					TcpListener l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					auto acc_f = std::async(std::launch::async, [&]() { return l.Accept(); });
					auto cli_tcp = TcpStream::ConnectAsync(l.BoundEndpoint(), TransportSettings());
					auto srv_tcp = acc_f.get();
					REQUIRE(srv_tcp != nullptr);
					int small_buf = 16384;
					::setsockopt(cli_tcp->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_buf, sizeof(small_buf));
					::setsockopt(srv_tcp->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_buf, sizeof(small_buf));

					std::promise<void> closed_p;
					auto closed_f = closed_p.get_future();
					auto mc = make_shared_ptr<MuxConnection>(r, std::move(cli_tcp), /*is_server=*/false,
					                                         std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
					                                         [&](const MuxConnection &) { closed_p.set_value(); });
					REQUIRE(mc->Start());

					std::promise<void> stream_closed_p;
					auto stream_closed_f = stream_closed_p.get_future();
					auto st = mc->OpenStream(
					    Allocator::DefaultAllocator(), 5000, [](MessageType, AllocatedData) {},
					    [&](const MuxStreamCloseInfo &) { stream_closed_p.set_value(); }, false);
					REQUIRE(st != nullptr);

					// Flood small frames + large frames with tiny SO_SNDBUF/SO_RCVBUF so PumpWrites deterministically
					// hits WANT_WRITE on both header and payload, wait until IsWriting() is true, then close peer.
					const vector<data_t> raw_chunk(2ULL * 1024ULL * 1024ULL, 0x55);
					auto big_payload = make_shared_ptr<MemoryStream>(raw_chunk.size());
					big_payload->WriteData(raw_chunk.data(), raw_chunk.size());
					for (int k = 0; k < 2048; k++) {
						st->Send(MessageType::HEARTBEAT);
					}
					for (int k = 0; k < 6; k++) {
						st->Send(MessageType::EXCHANGE_ROWS, big_payload);
					}
					const auto start_dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
					while (!st->IsWriting() && std::chrono::steady_clock::now() < start_dl) {
						std::this_thread::yield();
					}
					srv_tcp->Close();
					REQUIRE(stream_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					REQUIRE(closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

					// Operations on an already-closed MuxConnection / MuxStreamHandle are safe no-ops.
					mc->SendOneShotReply(1, MessageType::HEARTBEAT);
					REQUIRE(st->Send(MessageType::HEARTBEAT) == 0);
					mc->Retire();

					// Active connection Retire() closes immediately via OnWakeup/PumpWrites once its last stream ends.
					{
						auto acc_r = std::async(std::launch::async, [&]() { return l.Accept(); });
						auto c_ret = TcpStream::ConnectAsync(l.BoundEndpoint(), TransportSettings());
						auto s_ret = acc_r.get();
						std::promise<void> ret_closed_p;
						auto ret_closed_f = ret_closed_p.get_future();
						auto mc_ret = make_shared_ptr<MuxConnection>(
						    r, std::move(c_ret), false, std::chrono::milliseconds(60000), 5000, nullptr, nullptr,
						    [&](const MuxConnection &) { ret_closed_p.set_value(); });
						REQUIRE(mc_ret->Start());
						auto st_ret = mc_ret->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
						REQUIRE(st_ret != nullptr);
						mc_ret->Retire();
						st_ret->Close(/*clean=*/true);
						REQUIRE(ret_closed_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						s_ret->Close();
					}

					// TLS MuxConnection with tiny buffers + mid-handshake close covers TLS WANT_WRITE / CLOSED paths.
					{
						TestCertificates tls_c;
						TcpListener tls_l(Endpoint::Parse("127.0.0.1:0"), tls_c.Node());
						auto acc_t = std::async(std::launch::async, [&]() { return tls_l.Accept(); });
						auto cli_t = TcpStream::ConnectAsync(tls_l.BoundEndpoint(), tls_c.Node());
						auto srv_t = acc_t.get();
						REQUIRE(srv_t != nullptr);
						::setsockopt(cli_t->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_buf, sizeof(small_buf));
						::setsockopt(srv_t->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_buf, sizeof(small_buf));
						std::promise<void> tc_p, ts_p;
						auto tc_f = tc_p.get_future();
						auto ts_f = ts_p.get_future();
						auto mc_c = make_shared_ptr<MuxConnection>(
						    r, std::move(cli_t), false, std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
						    [&](const MuxConnection &) { tc_p.set_value(); });
						auto mc_s = make_shared_ptr<MuxConnection>(
						    r, std::move(srv_t), true, std::chrono::milliseconds(5000), 5000, nullptr,
						    [](const shared_ptr<MuxConnection> &, uint64_t, MessageType, AllocatedData) {
							    return shared_ptr<MuxStreamHandle>();
						    },
						    [&](const MuxConnection &) { ts_p.set_value(); });
						REQUIRE(mc_c->Start());
						REQUIRE(mc_s->Start());
						auto st_t = mc_c->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
						                             MessageType::HELLO, nullptr, /*send_initial=*/true);
						REQUIRE(st_t != nullptr);
						// Flood TLS write with small buffers then close server side.
						st_t->Send(MessageType::EXCHANGE_ROWS, big_payload);
						const auto tls_dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
						while (!st_t->IsWriting() && std::chrono::steady_clock::now() < tls_dl) {
							std::this_thread::yield();
						}
						mc_s->RequestClose();
						REQUIRE(ts_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						REQUIRE(tc_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					}

					// When FD limit permits, verify WorkerServer idle eviction (MAX_IDLE_CONNECTIONS) and
					// PeerMultiplexer idle channel eviction (MAX_ACTIVE_CHANNELS).
					struct rlimit rl {};
					if (::getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur >= 1024) {
						DuckDB ev_db(nullptr);
						ev_db.LoadStaticExtension<DuckskeinExtension>();
						WorkerServer ev_ws(*ev_db.instance, Endpoint::Parse("127.0.0.1:0"));
						const Endpoint ev_ep = ev_ws.BoundEndpoint();
						vector<unique_ptr<TcpStream>> idle_conns;
						idle_conns.reserve(WorkerServer::MAX_IDLE_CONNECTIONS + 2);
						for (idx_t i = 0; i < WorkerServer::MAX_IDLE_CONNECTIONS + 2; i++) {
							auto c = TcpStream::Connect(ev_ep, {}, 5000);
							c->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, 5000, 1);
							Frame hr;
							REQUIRE(c->ReadFrame(Allocator::DefaultAllocator(), hr, 5000));
							idle_conns.push_back(std::move(c));
						}
						idle_conns.clear();
						ev_ws.Stop();

						// Evict an idle PeerMultiplexer channel once MAX_ACTIVE_CHANNELS distinct keys exist.
						auto ev_mux = PeerMultiplexer::Get(*ev_db.instance);
						vector<unique_ptr<TcpStream>> accepted;
						accepted.reserve(PeerMultiplexer::MAX_ACTIVE_CHANNELS + 1);
						for (idx_t i = 0; i < PeerMultiplexer::MAX_ACTIVE_CHANNELS + 1; i++) {
							TcpListener one_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
							auto h = ev_mux->OpenStream(one_l.BoundEndpoint().ToString(), TransportSettings(),
							                            Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
							                            /*allow_reuse=*/false);
							REQUIRE(h != nullptr);
							auto s = one_l.Accept();
							REQUIRE(s != nullptr);
							one_l.Close();
							accepted.push_back(std::move(s));
							h->Close(/*clean=*/true);
						}
						ev_mux->CloseAll();
						accepted.clear();
					}
					r->Stop();
				}

				// 7q. WorkerTaskPump independent control_cursor/stage_cursor fairness & WorkerQuery peer/mux edges.
				{
					DuckDB pdb(nullptr);
					Connection pcon(pdb);
					Run(pcon, "SET threads = 1");
					auto pump = WorkerTaskPump::Get(*pdb.instance);
					auto &sched = TaskScheduler::GetScheduler(*pdb.instance);
					auto tok_ctrl = sched.CreateProducer();
					auto tok_s0 = sched.CreateProducer();
					auto tok_s1 = sched.CreateProducer();
					const uint64_t id_ctrl = pump->RegisterProducer(*tok_ctrl, /*is_stage=*/false);
					const uint64_t id_s0 = pump->RegisterProducer(*tok_s0, /*is_stage=*/true);
					const uint64_t id_s1 = pump->RegisterProducer(*tok_s1, /*is_stage=*/true);

					struct FairTask : public Task {
						int max_runs;
						std::atomic<int> runs {0};
						std::function<void(int)> on_run;
						FairTask(int max_runs_p, std::function<void(int)> fn)
						    : max_runs(max_runs_p), on_run(std::move(fn)) {
						}
						TaskExecutionResult Execute(TaskExecutionMode) override {
							const int n = runs.fetch_add(1) + 1;
							if (on_run) {
								on_run(n);
							}
							return n < max_runs ? TaskExecutionResult::TASK_NOT_FINISHED
							                    : TaskExecutionResult::TASK_FINISHED;
						}
					};
					std::atomic<int> ctrl_runs {0};
					std::atomic<bool> s1_ran_before_s0_done {false};
					auto t_s0_done = make_shared_ptr<std::atomic<bool>>(false);
					auto t_s1 = make_shared_ptr<FairTask>(3, [&](int) {
						if (!t_s0_done->load()) {
							s1_ran_before_s0_done.store(true);
						}
					});
					auto t_s0 = make_shared_ptr<FairTask>(3, [&](int n) {
						if (n == 3) {
							t_s0_done->store(true);
						}
						// Every time S0 runs a slice, re-enqueue a control task on C0: independent cursors must still
						// give S1 fair turns instead of starving S1 until S0 finishes!
						sched.ScheduleTask(*tok_ctrl,
						                   make_shared_ptr<FairTask>(1, [&](int) { ctrl_runs.fetch_add(1); }));
						pump->WakeIfNeeded();
					});
					sched.ScheduleTask(*tok_s0, t_s0);
					sched.ScheduleTask(*tok_s1, t_s1);
					pump->WakeIfNeeded();
					const auto fdl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
					while ((t_s0->runs.load() < 3 || t_s1->runs.load() < 3 || ctrl_runs.load() < 3) &&
					       std::chrono::steady_clock::now() < fdl) {
						std::this_thread::yield();
					}
					REQUIRE(t_s0->runs.load() == 3);
					REQUIRE(t_s1->runs.load() == 3);
					REQUIRE(s1_ran_before_s0_done.load());
					REQUIRE(ctrl_runs.load() >= 3);
					pump->UnregisterProducer(id_ctrl);
					pump->UnregisterProducer(id_s0);
					pump->UnregisterProducer(id_s1);

					// StartCoordinatorStream with a closed PeerMultiplexer fails RUN_QUERY cleanly via QUERY_FAILED,
					// and AttachPeerStream on an aborted query returns false cleanly.
					auto closed_mux = PeerMultiplexer::Get(*pdb.instance);
					closed_mux->CloseAll();
					StartQueryMessage sm;
					sm.query_id = "edge-q";
					sm.build_id = LocalBuildId();
					sm.position = 0;
					sm.workers = {"127.0.0.1:1", "127.0.0.1:2"};
					Exchange ex0;
					ex0.id = 0;
					ex0.kind = ExchangeKind::BROADCAST;
					ex0.types = {LogicalType::BIGINT};
					ex0.producers = {0};
					ex0.consumers = {1};
					ex0.reader_counts = {1};
					sm.exchanges.push_back(ex0);
					auto wq = make_shared_ptr<WorkerQuery>(*pdb.instance, kPlainTransportSettings, sm);
					auto r2 = make_shared_ptr<IoReactor>(1);
					TcpListener l2(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					auto a2 = std::async(std::launch::async, [&]() { return l2.Accept(); });
					auto cli2 = TcpStream::Connect(l2.BoundEndpoint(), {}, 5000);
					auto srv2 = a2.get();
					std::promise<void> fin2_p;
					auto fin2_f = fin2_p.get_future();
					auto mc2 = make_shared_ptr<MuxConnection>(
					    r2, std::move(srv2), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
					    &BufferAllocator::Get(*pdb.instance),
					    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
						    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*pdb.instance), 5000,
						                                              nullptr, nullptr, false, 0, true);
						    if (!wq->StartCoordinatorStream(wq, h,
						                                    [&](shared_ptr<WorkerQuery>) { fin2_p.set_value(); })) {
							    return shared_ptr<MuxStreamHandle>();
						    }
						    return h;
					    });
					REQUIRE(mc2->Start());
					cli2->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
					Frame f_rdy;
					REQUIRE(cli2->ReadFrame(Allocator::DefaultAllocator(), f_rdy, 5000));
					REQUIRE(f_rdy.type == static_cast<uint16_t>(MessageType::QUERY_READY));
					cli2->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
					Frame f_err;
					do {
						REQUIRE(cli2->ReadFrame(Allocator::DefaultAllocator(), f_err, 5000));
					} while (f_err.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
					REQUIRE(f_err.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
					auto h_closed = make_shared_ptr<MuxStreamHandle>(mc2, 2, BufferAllocator::Get(*pdb.instance), 5000,
					                                                 nullptr, nullptr, false, 0, true);
					wq->Abort();
					REQUIRE_FALSE(wq->AttachPeerStream(1, h_closed));
					cli2->Close();
					REQUIRE(fin2_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
					mc2->RequestClose();
					r2->Stop();
				}

				// 7r. OrderedExchangeSink handles zero-row chunks cleanly across Sink/NextBatch/Combine.
				{
					DuckDB sdb(nullptr);
					Connection scon(sdb);
					Run(scon, "CREATE TABLE zt (x BIGINT)");
					auto &bm = BufferManager::GetBufferManager(*sdb.instance);
					scon.context->RunFunctionInTransaction([&]() {
						Parser parser(*scon.context);
						parser.ParseQuery("SELECT x FROM zt");
						Planner planner(*scon.context);
						planner.CreatePlan(std::move(parser.statements[0]));
						auto phys = PhysicalPlanGenerator(*scon.context).Plan(std::move(planner.plan));
						PreparedStatementData prep(StatementType::SELECT_STATEMENT);
						prep.types = {LogicalType::BIGINT};
						prep.names = {"x"};
						prep.physical_plan = std::move(phys);
						auto recv_in =
						    make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
						                                                                              []() {
						                                                                              }}},
						                                            1024);
						vector<ExchangeOutput::Consumer> consumers(1);
						consumers[0].input = recv_in;
						consumers[0].producer = 0;
						auto output =
						    make_shared_ptr<ExchangeOutput>(0, std::move(consumers), 1024, bm.GetBufferAllocator());
						OrderedExchangeSink sink(prep, ResultOrdering::BATCH_INDEX_ORDERED, output);
						auto gs = sink.GetGlobalSinkState(*scon.context);
						ThreadContext tc(*scon.context);
						ExecutionContext ec(*scon.context, tc, nullptr);
						auto ls = sink.GetLocalSinkState(ec);
						ls->partition_info.batch_index = 0;
						ls->partition_info.min_batch_index = 0;
						DataChunk empty_c;
						empty_c.Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT});
						empty_c.SetChildCardinality(0);
						InterruptState ist;
						OperatorSinkInput si {*gs, *ls, ist};
						REQUIRE(sink.Sink(ec, empty_c, si) == SinkResultType::NEED_MORE_INPUT);
						OperatorSinkNextBatchInput nbi {*gs, *ls, ist};
						REQUIRE(sink.NextBatch(ec, nbi) == SinkNextBatchType::READY);
						OperatorSinkCombineInput ci {*gs, *ls, ist};
						REQUIRE(sink.Combine(ec, ci) == SinkCombineResultType::FINISHED);
					});
				}

				// 7s. WorkerQuery peer edges: AttachPeerStream closed/malformed, expired mux, peer SESSION_END on
				// fresh & reused channels, duplicate joined_workers, and PEER_SESSION_END_TIMEOUT_MS clean stop.
				{
					DuckDB wdb(nullptr);
					wdb.LoadStaticExtension<DuckskeinExtension>();
					auto r_p = IoReactor::Get(*wdb.instance);
					TcpListener peer_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
					const string peer_ep = peer_l.BoundEndpoint().ToString();

					auto make_two_worker_msg = [&](string qid) {
						StartQueryMessage sm;
						sm.query_id = std::move(qid);
						sm.build_id = LocalBuildId();
						sm.position = 0;
						sm.workers = {"127.0.0.1:1", peer_ep};
						Exchange ex0;
						ex0.id = 0;
						ex0.kind = ExchangeKind::BROADCAST;
						ex0.types = {LogicalType::BIGINT};
						ex0.producers = {0};
						ex0.consumers = {1};
						ex0.reader_counts = {1};
						sm.exchanges.push_back(ex0);
						return sm;
					};

					// Subcase 1: expired weak_ptr<PeerMultiplexer> throws "multiplexer is closed" on RUN_QUERY.
					{
						WorkerRuntimeServices svc;
						svc.reactor = r_p;
						svc.task_pump = WorkerTaskPump::Get(*wdb.instance);
						svc.metrics = MetricsRegistry::Get(*wdb.instance);
						auto temp_mux = make_shared_ptr<PeerMultiplexer>(*wdb.instance, r_p);
						svc.mux = temp_mux;
						auto sm_exp = make_two_worker_msg("exp-mux");
						sm_exp.workers.push_back("127.0.0.1:2");
						sm_exp.exchanges[0].consumers = {1, 2};
						sm_exp.exchanges[0].reader_counts = {1, 1};
						auto wq = make_shared_ptr<WorkerQuery>(*wdb.instance, kPlainTransportSettings, sm_exp,
						                                       std::move(svc));
						svc.mux.reset();
						temp_mux.reset();
						TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						auto af = std::async(std::launch::async, [&]() { return cl.Accept(); });
						auto cli = TcpStream::Connect(cl.BoundEndpoint(), {}, 5000);
						auto srv = af.get();
						std::promise<void> fp;
						auto ff = fp.get_future();
						auto mc = make_shared_ptr<MuxConnection>(
						    r_p, std::move(srv), true, std::chrono::milliseconds(5000), 5000,
						    &BufferAllocator::Get(*wdb.instance),
						    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
							    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*wdb.instance),
							                                              5000, nullptr, nullptr, false, 0, true);
							    return wq->StartCoordinatorStream(wq, h,
							                                      [&](shared_ptr<WorkerQuery>) { fp.set_value(); })
							               ? h
							               : shared_ptr<MuxStreamHandle>();
						    });
						REQUIRE(mc->Start());
						cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
						Frame f;
						REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
						REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_READY));
						// Live AttachPeerStream with an already-closed handle exercises AttachMux failure cleanup on
						// worker 2 while leaving worker 1 undialed for RUN_QUERY's expired-mux check.
						auto closed_h = make_shared_ptr<MuxStreamHandle>(mc, 99, BufferAllocator::Get(*wdb.instance),
						                                                 5000, nullptr, nullptr, false, 0, true);
						closed_h->Close(/*clean=*/true);
						REQUIRE_FALSE(wq->AttachPeerStream(2, closed_h));
						cli->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
						do {
							REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
						} while (f.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
						REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
						cli->Close();
						REQUIRE(ff.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						mc->RequestClose();
					}

					// Subcase 2: ConnectToWorkersMux with mock peer covering malformed EXCHANGE_ROWS, unexpected
					// SESSION_END on fresh & reused connections, PEER_SESSION_END_TIMEOUT_MS (200ms) clean stop,
					// and abrupt STOP_QUERY(end_session=false) waiting for peer link close.
					for (int mode = 0; mode < 5; mode++) {
						if (mode == 2) {
							// Prime an idle persistent channel in PeerMultiplexer via HELLO so JOIN_QUERY reuses it.
							auto prime_fut = std::async(std::launch::async, [&]() -> bool {
								auto s = peer_l.Accept();
								if (!s) {
									return false;
								}
								Frame hf;
								if (!s->ReadFrame(Allocator::DefaultAllocator(), hf, 5000)) {
									s->Close();
									return false;
								}
								HelloReply hr;
								hr.build_id = LocalBuildId();
								WriteMessage(*s, MessageType::HELLO_REPLY, hr, hf.stream_id);
								Frame jf;
								if (s->ReadFrame(Allocator::DefaultAllocator(), jf, 5000)) {
									// Reply immediate unexpected SESSION_END on reused channel (triggers retry + 2693).
									s->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000,
									              jf.stream_id);
								}
								// Accept fresh retry and also send unexpected SESSION_END.
								auto s2 = peer_l.Accept();
								if (s2 && s2->ReadFrame(Allocator::DefaultAllocator(), jf, 5000)) {
									s2->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000,
									               jf.stream_id);
								}
								s->Close();
								if (s2) {
									s2->Close();
								}
								return true;
							});
							PeerMultiplexer::Get(*wdb.instance)->SendHello(peer_ep, TransportSettings(), 5000);
							auto wq = make_shared_ptr<WorkerQuery>(*wdb.instance, kPlainTransportSettings,
							                                       make_two_worker_msg("peer-reused"));
							TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
							auto af = std::async(std::launch::async, [&]() { return cl.Accept(); });
							auto cli = TcpStream::Connect(cl.BoundEndpoint(), {}, 5000);
							auto srv = af.get();
							std::promise<void> fp;
							auto ff = fp.get_future();
							auto mc = make_shared_ptr<MuxConnection>(
							    r_p, std::move(srv), true, std::chrono::milliseconds(5000), 5000,
							    &BufferAllocator::Get(*wdb.instance),
							    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
								    auto h =
								        make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*wdb.instance),
								                                         5000, nullptr, nullptr, false, 0, true);
								    return wq->StartCoordinatorStream(wq, h,
								                                      [&](shared_ptr<WorkerQuery>) { fp.set_value(); })
								               ? h
								               : shared_ptr<MuxStreamHandle>();
							    });
							REQUIRE(mc->Start());
							cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
							Frame f;
							REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
							cli->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
							do {
								REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
							} while (f.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
							REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
							cli->Close();
							REQUIRE(ff.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							mc->RequestClose();
							REQUIRE(prime_fut.get());
							continue;
						}
						PeerMultiplexer::Get(*wdb.instance)->Invalidate(peer_ep);
						std::promise<void> peer_joined_p;
						auto peer_joined_f = peer_joined_p.get_future();
						std::promise<void> peer_done_p;
						auto peer_done_f = peer_done_p.get_future();
						auto peer_fut = std::async(std::launch::async, [&]() -> bool {
							auto s = peer_l.Accept();
							if (!s) {
								return false;
							}
							Frame jf;
							if (!s->ReadFrame(Allocator::DefaultAllocator(), jf, 5000)) {
								s->Close();
								return false;
							}
							peer_joined_p.set_value();
							if (mode == 0) {
								// Malformed EXCHANGE_ROWS payload -> ReportError inside ConnectToWorkersMux on_message.
								const data_t bad[2] {0xFF, 0xFF};
								s->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), bad, sizeof(bad), 5000,
								              jf.stream_id);
							} else if (mode == 1) {
								// Immediate unexpected SESSION_END on fresh peer stream, keeping socket open until
								// PEER_END_GRACE_MS expires so MuxConnection emits "the peer ended the session
								// unexpectedly" (without peer_ep) -> hits WorkerQuery WORKER_LOST reason wrapper.
								s->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000,
								              jf.stream_id);
								peer_done_f.wait();
							} else {
								// Hold peer stream open without echoing SESSION_END so CoordinatorLifecycleTask hits
								// PEER_SESSION_END_TIMEOUT_MS (200ms) and forcibly closes remaining peers.
								peer_done_f.wait();
							}
							s->Close();
							return true;
						});
						struct PeerGuard {
							TcpListener &l;
							std::promise<void> &done;
							bool signaled = false;
							~PeerGuard() {
								if (!signaled) {
									done.set_value();
									l.Stop();
								}
							}
						} peer_guard {peer_l, peer_done_p};
						auto wq = make_shared_ptr<WorkerQuery>(*wdb.instance, kPlainTransportSettings,
						                                       make_two_worker_msg("peer-m" + std::to_string(mode)));
						TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						auto af = std::async(std::launch::async, [&]() { return cl.Accept(); });
						auto cli = TcpStream::Connect(cl.BoundEndpoint(), {}, 5000);
						auto srv = af.get();
						std::promise<void> fp;
						auto ff = fp.get_future();
						auto mc = make_shared_ptr<MuxConnection>(
						    r_p, std::move(srv), true, std::chrono::milliseconds(5000), 5000,
						    &BufferAllocator::Get(*wdb.instance),
						    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
							    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*wdb.instance),
							                                              5000, nullptr, nullptr, false, 0, true);
							    return wq->StartCoordinatorStream(wq, h,
							                                      [&](shared_ptr<WorkerQuery>) { fp.set_value(); })
							               ? h
							               : shared_ptr<MuxStreamHandle>();
						    });
						REQUIRE(mc->Start());
						cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
						Frame f;
						REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
						cli->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
						if (mode < 2) {
							do {
								REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
							} while (f.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
							REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
							const auto qerr = DecodeMessage<QueryFailedMessage>(f.payload).error.RawMessage();
							INFO("mode=" << mode << " err=" << qerr);
							REQUIRE(peer_joined_f.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
							peer_done_p.set_value();
							peer_guard.signaled = true;
						} else {
							// Wait until JOIN_QUERY is actually received by peer so STOP_QUERY observes a live peer
							// stream (mode 3 hits 200ms PEER_SESSION_END_TIMEOUT_MS; mode 4 exercises abrupt peer
							// close wait when end_session == false).
							REQUIRE(peer_joined_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							StopQueryMessage stop;
							stop.end_session = (mode == 3);
							WriteMessage(*cli, MessageType::STOP_QUERY, stop, 1);
							if (mode == 4) {
								peer_done_p.set_value();
								peer_guard.signaled = true;
							}
							do {
								REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
							} while (f.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
							REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED));
							if (mode == 3) {
								cli->WriteFrame(static_cast<uint16_t>(MessageType::SESSION_END), nullptr, 0, 5000, 1);
								peer_done_p.set_value();
								peer_guard.signaled = true;
							}
						}
						cli->Close();
						REQUIRE(ff.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						mc->RequestClose();
						REQUIRE(peer_fut.get());
					}

					// Subcase 3: AttachPeerStream malformed message (twice -> duplicate ReportError early return) +
					// duplicate joined_workers skip in RUN_QUERY.
					{
						auto sm_att = make_two_worker_msg("peer-att");
						sm_att.workers.push_back("127.0.0.1:2");
						sm_att.exchanges[0].consumers = {1, 2};
						sm_att.exchanges[0].reader_counts = {1, 1};
						auto wq = make_shared_ptr<WorkerQuery>(*wdb.instance, kPlainTransportSettings, sm_att);
						TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						auto af = std::async(std::launch::async, [&]() { return cl.Accept(); });
						auto cli = TcpStream::Connect(cl.BoundEndpoint(), {}, 5000);
						auto srv = af.get();
						std::promise<void> fp;
						auto ff = fp.get_future();
						auto mc = make_shared_ptr<MuxConnection>(
						    r_p, std::move(srv), true, std::chrono::milliseconds(5000), 5000,
						    &BufferAllocator::Get(*wdb.instance),
						    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType t, AllocatedData) {
							    auto h = make_shared_ptr<MuxStreamHandle>(c, sid, BufferAllocator::Get(*wdb.instance),
							                                              5000, nullptr, nullptr, false, 0, true);
							    if (t == MessageType::START_QUERY) {
								    return wq->StartCoordinatorStream(wq, h,
								                                      [&](shared_ptr<WorkerQuery>) { fp.set_value(); })
								               ? h
								               : shared_ptr<MuxStreamHandle>();
							    }
							    const idx_t peer_idx = (sid == 2) ? 1 : 2;
							    return wq->AttachPeerStream(peer_idx, h) ? h : shared_ptr<MuxStreamHandle>();
						    });
						REQUIRE(mc->Start());
						cli->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), nullptr, 0, 5000, 1);
						Frame f;
						REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
						// Open peer streams 2 and 3 BEFORE RUN_QUERY so joined_workers already has 1 & 2,
						// then send malformed EXCHANGE_ROWS on both -> hits AttachPeerStream ReportError twice!
						cli->WriteFrame(static_cast<uint16_t>(MessageType::JOIN_QUERY), nullptr, 0, 5000, 2);
						cli->WriteFrame(static_cast<uint16_t>(MessageType::JOIN_QUERY), nullptr, 0, 5000, 3);
						cli->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, 5000, 1);
						const data_t bad[2] {0xFF, 0xFF};
						cli->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), bad, sizeof(bad), 5000, 2);
						cli->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), bad, sizeof(bad), 5000, 3);
						do {
							REQUIRE(cli->ReadFrame(Allocator::DefaultAllocator(), f, 5000));
						} while (f.type == static_cast<uint16_t>(MessageType::HEARTBEAT));
						REQUIRE(f.type == static_cast<uint16_t>(MessageType::QUERY_FAILED));
						cli->Close();
						REQUIRE(ff.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						mc->RequestClose();
					}
				}

				// 7t. Link pre_mux_dropped, RangeRouter flush BLOCKED/cancel, RouteRangeCollection cancel, and
				// adaptive ExchangeSink::Finalize on closed output.
				{
					// Link::AttachMux drops pre-mux queued frames when stream is closed -> HasWritten returns false.
					{
						auto r_l = make_shared_ptr<IoReactor>(1);
						TcpListener ll(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						auto af = std::async(std::launch::async, [&]() { return ll.Accept(); });
						auto c = TcpStream::ConnectAsync(ll.BoundEndpoint(), {});
						auto s = af.get();
						auto mc = make_shared_ptr<MuxConnection>(r_l, std::move(c), false,
						                                         std::chrono::milliseconds(5000), 5000);
						REQUIRE(mc->Start());
						auto live_st = mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
						REQUIRE(live_st != nullptr);
						// Calling EndSession() on live_st keeps IsClosed() false while making MuxStreamHandle::Send()
						// return 0 inside AttachMux(), setting pre_mux_dropped = true so HasWritten(seq) returns false.
						live_st->EndSession();
						Link lnk(Allocator::DefaultAllocator(), 5000);
						const uint64_t seq = lnk.Send(MessageType::QUERY_READY);
						REQUIRE(seq != 0);
						REQUIRE(lnk.AttachMux(live_st));
						REQUIRE_FALSE(lnk.HasWritten(seq));
						live_st->Close(/*clean=*/true);
						mc->RequestClose();
						s->Close();
						r_l->Stop();
					}

					// RangeRouter flush phase BLOCKED + cancel & RouteRangeCollection cancel.
					{
						DuckDB rdb(nullptr);
						auto &bm = BufferManager::GetBufferManager(*rdb.instance);
						ColumnDataCollection coll(bm, {LogicalType::BIGINT});
						ColumnDataAppendState as;
						coll.InitializeAppend(as);
						DataChunk ch;
						ch.Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT});
						for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
							ch.data[0].SetValue(i, Value::BIGINT((i % 2 == 0) ? 0 : 30));
						}
						ch.SetChildCardinality(STANDARD_VECTOR_SIZE);
						coll.Append(as, ch);

						auto make_out = [&](idx_t win) {
							auto in0 =
							    make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
							                                                                              []() {
							                                                                              }}},
							                                            win);
							auto in1 =
							    make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
							                                                                              []() {
							                                                                              }}},
							                                            win);
							vector<ExchangeOutput::Consumer> cs(2);
							cs[0].input = in0;
							cs[0].producer = 0;
							cs[1].input = in1;
							cs[1].producer = 0;
							return make_shared_ptr<ExchangeOutput>(0, std::move(cs), win, bm.GetBufferAllocator());
						};
						auto keys = vector<RangeOrderKey> {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
						auto sampled = SampleRangeKeys(coll, keys, 2, 1, bm.GetBufferAllocator());
						vector<WeightedRangeSample> ws;
						for (auto &k : sampled) {
							ws.push_back(WeightedRangeSample {std::move(k), 1.0});
						}
						auto split = ComputeRangeSplitters(ws, 2, false);

						// Two chunks: chunk 0 flushes on first Append (rows_sent == 0 -> 2 rows per consumer),
						// chunk 1 (1 row per consumer) stays buffered until the flush loop. Setting window_bytes to
						// just above one DataChunk's allocation lets scan complete and causes flush_consumer == 0 to
						// exhaust credit so flush_consumer == 1 hits !output.CanSend() -> BLOCKED (and then cancel).
						DataChunk ch2;
						ch2.Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT});
						ch2.data[0].SetValue(0, Value::BIGINT(0));
						ch2.data[0].SetValue(1, Value::BIGINT(30));
						ch2.SetChildCardinality(2);
						coll.Append(as, ch2);
						DataChunk probe_batch;
						probe_batch.Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT}, STANDARD_VECTOR_SIZE);
						const idx_t flush_win = probe_batch.GetAllocationSize() + 1;

						auto out_tiny = make_out(/*win=*/flush_win);
						RangeRouter router(coll, keys, split, false, *out_tiny, bm.GetBufferAllocator());
						auto wt = make_shared_ptr<WakeFlagTask>();
						InterruptState ist {weak_ptr<Task>(wt)};
						REQUIRE_FALSE(router.Step(ist, []() { return false; }));
						REQUIRE_THROWS_AS(router.Step(ist, []() { return true; }), InterruptException);

						auto out_ok = make_out(1024 * 1024);
						REQUIRE_THROWS_AS(RouteRangeCollection(coll, keys, split, false, *out_ok,
						                                       bm.GetBufferAllocator(), []() { return true; }),
						                  InterruptException);
					}

					// Adaptive ExchangeSink::Finalize when output is closed before buffer flush completes.
					{
						DuckDB adb(nullptr);
						Connection acon(adb);
						Run(acon, "CREATE TABLE atab (k BIGINT)");
						auto &bm = BufferManager::GetBufferManager(*adb.instance);
						acon.context->RunFunctionInTransaction([&]() {
							Parser parser(*acon.context);
							parser.ParseQuery("SELECT k FROM atab");
							Planner planner(*acon.context);
							planner.CreatePlan(std::move(parser.statements[0]));
							auto phys = PhysicalPlanGenerator(*acon.context).Plan(std::move(planner.plan));
							PreparedStatementData prep(StatementType::SELECT_STATEMENT);
							prep.types = {LogicalType::BIGINT};
							prep.names = {"k"};
							prep.physical_plan = std::move(phys);
							auto in0 =
							    make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
							                                                                              []() {
							                                                                              }}},
							                                            1024);
							vector<ExchangeOutput::Consumer> cs(1);
							cs[0].input = in0;
							cs[0].producer = 0;
							auto out = make_shared_ptr<ExchangeOutput>(0, std::move(cs), 1024, bm.GetBufferAllocator());
							Exchange ex;
							ex.id = 0;
							ex.kind = ExchangeKind::REPARTITION;
							ex.types = {LogicalType::BIGINT};
							ex.hash_columns = {0};
							ex.producers = {0};
							ex.consumers = {0};
							ex.reader_counts = {1};
							AdaptiveSinkConfig acfg;
							acfg.role = AdaptiveRole::BUILD;
							acfg.pair_id = 1;
							acfg.self_consumer = 0;
							acfg.route = make_shared_ptr<AdaptiveRouteGate>();
							acfg.send_build_stats = [](const AdaptiveBuildStatsMessage &) {
							};
							bool fin_cb = false;
							ExchangeSink sink(prep, ex, out, acfg, nullptr, [&]() { fin_cb = true; });
							auto gs = sink.GetGlobalSinkState(*acon.context);
							ThreadContext tc(*acon.context);
							ExecutionContext ec(*acon.context, tc, nullptr);
							auto ls = sink.GetLocalSinkState(ec);
							DataChunk c;
							c.Initialize(bm.GetBufferAllocator(), {LogicalType::BIGINT});
							c.data[0].SetValue(0, Value::BIGINT(1));
							c.SetChildCardinality(1);
							InterruptState ist;
							OperatorSinkInput si {*gs, *ls, ist};
							REQUIRE(sink.Sink(ec, c, si) == SinkResultType::NEED_MORE_INPUT);
							acfg.route->SetDecision(AdaptiveRouteMode::NORMAL, {});
							out->CloseConsumer(0);
							Executor aexec(*acon.context);
							struct DummyEvent3 : public Event {
								explicit DummyEvent3(Executor &e) : Event(e) {
								}
								void Schedule() override {
								}
							};
							DummyEvent3 ev(aexec);
							Pipeline *null_pipe = nullptr;
							OperatorSinkFinalizeInput fi {*gs, ist};
							REQUIRE(sink.Finalize(*null_pipe, ev, *acon.context, fi) == SinkFinalizeType::READY);
							REQUIRE(fin_cb);
						});
					}
				}

				// 7u. Deterministic edge coverage: OrderedExchangeInput post-spill exhaustion, MuxStreamHandle /
				// MuxConnection retire & closed-handshake edges, TcpStream immediate connect error, and
				// SessionSemantics set_local fallback.
				{
					// OrderedExchangeInput: Pop() after last spilled chunk re-locks and observes Fail() / Finish().
					{
						DuckDB sdb(nullptr);
						auto &bm = BufferManager::GetBufferManager(*sdb.instance);
						const vector<LogicalType> btypes {LogicalType::BIGINT};
						for (const bool inject_fail : {false, true}) {
							vector<ExchangeInput::Producer> ps(2);
							for (auto &p : ps) {
								p.grant_credit = [](idx_t) {
								};
								p.close = []() {
								};
							}
							OrderedExchangeInput in(std::move(ps), 64, 2, nullptr, &bm, btypes);
							auto w0 = make_shared_ptr<WakeFlagTask>();
							InterruptState ist0 {weak_ptr<Task>(w0)};
							ExchangeReader r0;
							ExchangeRows o0;
							REQUIRE(in.Pop(r0, o0, ist0) == ExchangePopResult::BLOCKED);
							// Push a 0-row chunk with bytes > window on Producer 1 so SpillQueueLocked creates an
							// empty `queue.spilled`; first Pop(r1) claims `queue.spilled`, observes empty scan,
							// re-locks, and handles Fail() or Finish().
							auto c1 = make_uniq<DataChunk>();
							c1->Initialize(bm.GetBufferAllocator(), btypes);
							c1->SetChildCardinality(0);
							in.Push(1, ExchangeRows {std::move(c1), AllocatedData(), 0, 256});
							in.Finish(0);
							if (inject_fail) {
								in.Fail(ErrorData(IOException("after_last_spilled_chunk")));
							} else {
								in.Finish(1);
							}
							ExchangeReader r1;
							ExchangeRows o1;
							if (inject_fail) {
								REQUIRE_THROWS_WITH(in.Pop(r1, o1, ist0), Contains("after_last_spilled_chunk"));
							} else {
								REQUIRE(in.Pop(r1, o1, ist0) == ExchangePopResult::FINISHED);
							}
						}
					}

					// MuxStreamHandle closed DeliverMessage / duplicate DeliverClosed & MuxConnection idle Retire,
					// one-shot + Retire, and closed ConnectAsync / TLS handshake edges.
					{
						auto r = make_shared_ptr<IoReactor>(1);
						TcpListener l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());

						// 1) Open a stream -> Retire() (not idle, so close_requested stays false) -> Close stream ->
						// Start(): Start() notifies OnWakeup(), which exits cleanly via `retire_when_idle && IsIdle()`.
						{
							auto af = std::async(std::launch::async, [&]() { return l.Accept(); });
							auto c = TcpStream::Connect(l.BoundEndpoint(), {}, 5000);
							auto s = af.get();
							std::promise<void> cp;
							auto cf = cp.get_future();
							auto mc = make_shared_ptr<MuxConnection>(
							    r, std::move(c), false, std::chrono::milliseconds(60000), 5000, nullptr, nullptr,
							    [&](const MuxConnection &) { cp.set_value(); });
							auto st = mc->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
							REQUIRE(st != nullptr);
							mc->Retire();
							st->Close(/*clean=*/true);
							REQUIRE(mc->Start());
							REQUIRE(cf.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							s->Close();
						}

						// 2) Queueing a one-shot reply AND Retire() BEFORE Start() causes PumpWrites() to write the
						// frame and then exit via its `retire_when_idle && IsIdle()` check on the next loop iteration.
						{
							auto af = std::async(std::launch::async, [&]() { return l.Accept(); });
							auto c = TcpStream::Connect(l.BoundEndpoint(), {}, 5000);
							auto s = af.get();
							std::promise<void> cp;
							auto cf = cp.get_future();
							auto mc = make_shared_ptr<MuxConnection>(
							    r, std::move(c), false, std::chrono::milliseconds(60000), 5000, nullptr, nullptr,
							    [&](const MuxConnection &) { cp.set_value(); });
							mc->SendOneShotReply(0, MessageType::HEARTBEAT);
							mc->Retire();
							REQUIRE(mc->Start());
							Frame hf;
							REQUIRE(s->ReadFrame(Allocator::DefaultAllocator(), hf, 5000));
							REQUIRE(cf.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							s->Close();
						}

						// 3) ConnectAsync closed before MuxConnection::Start() hits TryStepConnect()==CLOSED.
						{
							TcpListener l3(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
							auto c = TcpStream::ConnectAsync(l3.BoundEndpoint(), {});
							c->Close();
							std::promise<void> cp;
							auto cf = cp.get_future();
							auto mc = make_shared_ptr<MuxConnection>(
							    r, std::move(c), false, std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
							    [&](const MuxConnection &) { cp.set_value(); });
							REQUIRE(mc->Start());
							REQUIRE(cf.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							l3.Close();
						}

						// 4) TLS ConnectAsync closed right after TCP connect hits TryStepHandshake()==CLOSED.
						{
							TestCertificates tc;
							TcpListener tl(Endpoint::Parse("127.0.0.1:0"), tc.Node());
							auto af = std::async(std::launch::async, [&]() { return tl.Accept(); });
							auto c = TcpStream::ConnectAsync(tl.BoundEndpoint(), tc.Node());
							auto s = af.get();
							while (c->IsConnectPending()) {
								if (c->TryStepConnect() == IoStatus::OK) {
									break;
								}
								std::this_thread::yield();
							}
							REQUIRE(c->NeedsHandshake());
							c->Close();
							REQUIRE(c->TryStepHandshake() == IoStatus::CLOSED);
							std::promise<void> cp;
							auto cf = cp.get_future();
							auto mc = make_shared_ptr<MuxConnection>(
							    r, std::move(c), false, std::chrono::milliseconds(5000), 5000, nullptr, nullptr,
							    [&](const MuxConnection &) { cp.set_value(); });
							REQUIRE(mc->Start());
							REQUIRE(cf.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							if (s) {
								s->Close();
							}

							// Server-side TLS stream closed before MuxConnection::Start() exercises OnReadable()
							// -> AdvanceConnectAndHandshake() -> TryStepHandshake() == CLOSED.
							auto af2 = std::async(std::launch::async, [&]() { return tl.Accept(); });
							auto c2 = TcpStream::ConnectAsync(tl.BoundEndpoint(), tc.Node());
							auto s2 = af2.get();
							REQUIRE(s2 != nullptr);
							s2->Close();
							std::promise<void> sp2;
							auto sf2 = sp2.get_future();
							auto mc_srv = make_shared_ptr<MuxConnection>(
							    r, std::move(s2), /*is_server=*/true, std::chrono::milliseconds(5000), 5000, nullptr,
							    nullptr, [&](const MuxConnection &) { sp2.set_value(); });
							REQUIRE(mc_srv->Start());
							// Trigger readable readiness from client side so OnReadable() runs on mc_srv.
							const data_t dummy_b = 0;
							(void)::send(c2->NativeFd(), &dummy_b, 1, 0);
							REQUIRE(sf2.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							c2->Close();
						}

						// 5) TcpStream::ConnectAsync to port 0 fails synchronously on all platforms.
						REQUIRE_THROWS_AS(TcpStream::ConnectAsync(Endpoint::Parse("127.0.0.1:0"), {}),
						                  ConnectionException);

						// 6) PeerMultiplexer::SendHello rejects unexpected reply frame and ignores duplicate frames.
						{
							DuckDB hdb(nullptr);
							hdb.LoadStaticExtension<DuckskeinExtension>();
							auto hmux = PeerMultiplexer::Get(*hdb.instance);
							TcpListener hl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
							auto hsrv = std::async(std::launch::async, [&]() -> bool {
								auto s = hl.Accept();
								if (!s) {
									return false;
								}
								Frame hf;
								if (!s->ReadFrame(Allocator::DefaultAllocator(), hf, 5000)) {
									s->Close();
									return false;
								}
								// Send two non-HELLO_REPLY frames back-to-back on the HELLO stream.
								s->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0, 5000,
								              hf.stream_id);
								s->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0, 5000,
								              hf.stream_id);
								Frame drain;
								try {
									s->ReadFrame(Allocator::DefaultAllocator(), drain, 1000);
								} catch (const std::exception &) {
								}
								s->Close();
								return true;
							});
							REQUIRE_THROWS_WITH(
							    hmux->SendHello(hl.BoundEndpoint().ToString(), TransportSettings(), 5000),
							    Contains("unexpected reply to HELLO"));
							REQUIRE(hsrv.get());
						}

						r->Stop();
					}

					// Multi-chunk replicated materialized CTE (> CHUNKS_PER_SLICE = 64) used by both partitioned
					// join and scalar subquery exercises ReplicatedDrainTask PROCESS_PARTIAL yielding on
					// TaskScheduler.
					{
						TestDirectory rdir;
						TestCluster rcluster(2);
						auto &rcon = rcluster.Coordinator();
						const string small_p = rdir.Path("small.parquet");
						const string f0 = rdir.Path("fact0.parquet");
						const string f1 = rdir.Path("fact1.parquet");
						Run(rcon, "COPY (SELECT i AS k, i * 2 AS v FROM range(0, 150000) t(i)) TO '" + small_p +
						              "' (FORMAT PARQUET)");
						Run(rcon,
						    "COPY (SELECT i % 150000 AS b FROM range(0, 1000) t(i)) TO '" + f0 + "' (FORMAT PARQUET)");
						Run(rcon, "COPY (SELECT i % 150000 AS b FROM range(1000, 2000) t(i)) TO '" + f1 +
						              "' (FORMAT PARQUET)");
						const string fglob = rdir.Path("fact*.parquet");
						const string rsql = "WITH s AS MATERIALIZED (SELECT k, v FROM read_parquet('" + small_p +
						                    "')) SELECT count(*), CAST(sum(s.v) AS BIGINT), (SELECT max(v) FROM s) "
						                    "FROM read_parquet('" +
						                    fglob + "') fact JOIN s ON fact.b = s.k";
						Run(rcon, "SET duckskein_execution = 'off'");
						const auto expected_rows = Rows(*Run(rcon, rsql));
						Run(rcon, "SET duckskein_execution = 'force'");
						REQUIRE(Rows(*Run(rcon, rsql)) == expected_rows);
					}

					// CoordinatorQuery stream closed with non-CONNECTION OutOfMemoryException from MuxConnection.
					{
						TestDirectory odir;
						DuckDB cdb(nullptr);
						cdb.LoadStaticExtension<DuckskeinExtension>();
						Connection ccon(cdb);
						const string fp0 = odir.Path("o0.parquet");
						const string fp1 = odir.Path("o1.parquet");
						Run(ccon, "COPY (SELECT i AS x FROM range(10) t(i)) TO '" + fp0 + "' (FORMAT PARQUET)");
						Run(ccon, "COPY (SELECT i AS x FROM range(10) t(i)) TO '" + fp1 + "' (FORMAT PARQUET)");
						TcpListener ml(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						const string mep = ml.BoundEndpoint().ToString();
						std::atomic<bool> stop_ml {false};
						auto msrv = std::async(std::launch::async, [&]() {
							while (!stop_ml.load()) {
								auto s = ml.Accept();
								if (!s) {
									break;
								}
								Frame f;
								while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
									if (f.type == static_cast<uint16_t>(MessageType::HELLO)) {
										HelloReply hr;
										hr.build_id = LocalBuildId();
										WriteMessage(*s, MessageType::HELLO_REPLY, hr, f.stream_id);
									} else if (f.type == static_cast<uint16_t>(MessageType::START_QUERY)) {
										// Reply with a 16 MiB payload so Coordinator's tiny memory_limit hits OOM
										// inside MuxConnection::PumpReads() and delivers non-CONNECTION error.
										vector<data_t> huge(16ULL * 1024ULL * 1024ULL, 0x41);
										try {
											s->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), huge.data(),
											              huge.size(), 5000, f.stream_id);
										} catch (const std::exception &) {
										}
										break;
									}
								}
								s->Close();
							}
						});
						struct MlGuard {
							std::atomic<bool> &stop;
							TcpListener &l;
							~MlGuard() {
								stop.store(true);
								l.Stop();
							}
						} ml_guard {stop_ml, ml};
						DuckDB w2_db(nullptr);
						w2_db.LoadStaticExtension<DuckskeinExtension>();
						WorkerServer w2_ws(*w2_db.instance, Endpoint::Parse("127.0.0.1:0"));
						Run(ccon, "CALL duckskein_create_cluster('oom_c')");
						Run(ccon, "CALL duckskein_add_worker('oom_c', '" + mep + "')");
						Run(ccon, "CALL duckskein_add_worker('oom_c', '" + w2_ws.BoundEndpoint().ToString() + "')");
						Run(ccon, "SET duckskein_cluster = 'oom_c'");
						Run(ccon, "SET duckskein_execution = 'force'");
						Run(ccon, "SET memory_limit = '2MB'");
						const auto res =
						    ccon.Query("SELECT sum(x) FROM read_parquet('" + odir.Path("o*.parquet") + "')");
						REQUIRE(res->HasError());
						Run(ccon, "SET memory_limit = '1GB'");
						w2_ws.Stop();
						stop_ml.store(true);
						ml.Stop();
						msrv.get();
					}

					// WorkerTaskPump on_idle_poll callback fires on idle stage producer ticks and is fenced by
					// UnregisterProducer().
					{
						DuckDB pdb(nullptr);
						auto pump = WorkerTaskPump::Get(*pdb.instance);
						auto &scheduler = TaskScheduler::GetScheduler(*pdb.instance);
						auto tok = scheduler.CreateProducer();
						std::mutex pm;
						std::condition_variable pcv;
						idx_t poll_hits = 0;
						const uint64_t reg_id = pump->RegisterProducer(*tok, /*is_stage=*/true, [&]() {
							std::lock_guard<std::mutex> guard(pm);
							poll_hits++;
							pcv.notify_all();
						});
						struct UnregGuard {
							shared_ptr<WorkerTaskPump> &pump;
							uint64_t id;
							~UnregGuard() {
								if (id != 0) {
									pump->UnregisterProducer(id);
								}
							}
						} unreg_guard {pump, reg_id};
						REQUIRE(reg_id != 0);
						pump->WakeIfNeeded();
						{
							std::unique_lock<std::mutex> guard(pm);
							REQUIRE(pcv.wait_for(guard, std::chrono::seconds(2), [&]() { return poll_hits > 0; }));
						}
					}

					// Link::SendAndEndSession and MuxStreamHandle::SendAndEndSession enqueue final frame + SESSION_END
					// atomically, reject oversized payloads, and drop subsequent sends cleanly.
					{
						// 1. Standalone buffered Link path (pre-mux).
						Link standalone(Allocator::DefaultAllocator());
						data_t dummy[1] = {0};
						auto oversized = make_shared_ptr<MemoryStream>(dummy, TcpStream::MAX_FRAME_PAYLOAD_BYTES + 64);
						oversized->SetPosition(TcpStream::MAX_FRAME_PAYLOAD_BYTES + 1);
						REQUIRE_THROWS_WITH(standalone.SendAndEndSession(MessageType::QUERY_STOPPED, oversized),
						                    Catch::Matchers::Contains("MESSAGE_TOO_LARGE"));
						const uint64_t seq = standalone.SendAndEndSession(MessageType::QUERY_STOPPED);
						REQUIRE(seq == 1);
						REQUIRE(standalone.SendAndEndSession(MessageType::QUERY_STOPPED) == 0);
						REQUIRE(standalone.HasPending(MessageType::QUERY_STOPPED));
						REQUIRE(standalone.HasPending(MessageType::SESSION_END));
						standalone.Close();

						// 2. Attached MuxStreamHandle path delivers large backpressured payload + QUERY_STOPPED +
						// SESSION_END in exact order (also exercises socket WANT_WRITE partial writes and idle retire).
						TcpListener sl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						std::promise<void> release_read;
						auto release_read_fut = release_read.get_future();
						std::atomic<bool> release_done {false};
						std::atomic<bool> accepted_ok {false};
						std::atomic<idx_t> big_payload_bytes {0};
						std::atomic<bool> saw_stopped {false};
						std::atomic<bool> saw_session_end {false};
						std::atomic<bool> order_ok {true};
						auto srv_fut = std::async(std::launch::async, [&]() {
							auto s = sl.Accept();
							if (!s) {
								return;
							}
							accepted_ok.store(true);
							// Hold reading until client has queued a multi-MiB frame to exercise non-blocking
							// WANT_WRITE backpressure in MuxConnection::PumpWrites.
							release_read_fut.wait();
							Frame f;
							while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
								if (f.type == static_cast<uint16_t>(MessageType::EXCHANGE_ROWS)) {
									big_payload_bytes.fetch_add(f.payload.GetSize());
								} else if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
									if (saw_session_end.load()) {
										order_ok.store(false);
									}
									saw_stopped.store(true);
								} else if (f.type == static_cast<uint16_t>(MessageType::SESSION_END)) {
									if (!saw_stopped.load()) {
										order_ok.store(false);
									}
									saw_session_end.store(true);
									break;
								}
							}
							s->Close();
						});
						struct ServerCleanupGuard {
							TcpListener &listener;
							std::promise<void> &release;
							std::atomic<bool> &done;
							~ServerCleanupGuard() {
								if (!done.exchange(true)) {
									release.set_value();
								}
								listener.Stop();
							}
						} server_cleanup {sl, release_read, release_done};
						DuckDB mdb(nullptr);
						auto reactor = make_shared_ptr<IoReactor>(1);
						{
							PeerMultiplexer mux(*mdb.instance, reactor);
							Link mux_link(Allocator::DefaultAllocator());
							auto stream = mux.OpenStream(
							    sl.BoundEndpoint().ToString(), TransportSettings(), Allocator::DefaultAllocator(), 5000,
							    [](MessageType, AllocatedData) {}, [](const MuxStreamCloseInfo &) {});
							REQUIRE(mux_link.AttachMux(stream));
							// Queue several 1 MiB frames before server drains so socket send buffer fills (WANT_WRITE).
							constexpr idx_t BIG_SIZE = 1024ULL * 1024ULL;
							vector<data_t> big_buf(BIG_SIZE, 0x5A);
							for (idx_t n = 0; n < 4; n++) {
								auto payload = make_shared_ptr<MemoryStream>(Allocator::DefaultAllocator());
								payload->WriteData(big_buf.data(), big_buf.size());
								REQUIRE(mux_link.Send(MessageType::EXCHANGE_ROWS, std::move(payload)) > 0);
							}
							REQUIRE(mux_link.SendAndEndSession(MessageType::QUERY_STOPPED) > 0);
							REQUIRE(mux_link.SendAndEndSession(MessageType::QUERY_STOPPED) == 0);
							REQUIRE(stream->SendAndEndSession(MessageType::QUERY_STOPPED) == 0);
							if (!release_done.exchange(true)) {
								release_read.set_value();
							}
							mux_link.Flush();
							srv_fut.get();
							REQUIRE(accepted_ok.load());
							REQUIRE(big_payload_bytes.load() == 4 * BIG_SIZE);
							REQUIRE(order_ok.load());
							REQUIRE(saw_stopped.load());
							REQUIRE(saw_session_end.load());
							// Retire an idle connection cleanly via OnWakeup, wait for reactor shard detach, then
							// verify post-close fast-paths with zero concurrency against the shard thread.
							auto conn = stream->Connection();
							stream->Close();
							if (conn) {
								conn->Retire();
								conn->RequestClose();
								WaitUntil([&]() { return reactor->ActiveConnections() == 0; });
								REQUIRE_FALSE(conn->OnReadable());
								REQUIRE_FALSE(conn->OnWritable());
								conn->SendOneShotReply(stream->StreamId(), MessageType::HEARTBEAT);
								auto s2 =
								    conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false);
								REQUIRE(s2 == nullptr);
							}

							// Exercise PeerMultiplexer::OpenStream against a refused port (fast-fail !IsUsable path).
							{
								string refused_ep;
								{
									TcpListener unused_l(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
									refused_ep = unused_l.BoundEndpoint().ToString();
									unused_l.Stop();
								}
								std::promise<void> refused_closed;
								auto refused_fut = refused_closed.get_future();
								auto rs = mux.OpenStream(
								    refused_ep, TransportSettings(), Allocator::DefaultAllocator(), 2000,
								    [](MessageType, AllocatedData) {},
								    [&](const MuxStreamCloseInfo &) { refused_closed.set_value(); });
								REQUIRE(refused_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
								rs->Close();
							}

							// Exercises PeerMultiplexer::CloseAll() -> SendHello closed rejection.
							mux.CloseAll();
							REQUIRE_THROWS_WITH(
							    mux.SendHello(sl.BoundEndpoint().ToString(), TransportSettings(), 500, nullptr),
							    Catch::Matchers::Contains("closing"));
						}
						reactor->Stop();
					}

					// Link closed fast-paths and TcpStream WaitUntil cancel/closed paths.
					{
						Link closed_link(Allocator::DefaultAllocator());
						closed_link.Close();
						REQUIRE_FALSE(closed_link.AttachMux(nullptr));
						REQUIRE(closed_link.Send(MessageType::HEARTBEAT) == 0);

						TcpListener cl(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
						auto cli_ep = cl.BoundEndpoint();
						auto cli_fut = std::async(std::launch::async, [&]() {
							return TcpStream::Connect(cli_ep, TransportSettings(), 2000);
						});
						auto srv = cl.Accept();
						auto cli = cli_fut.get();
						REQUIRE(srv != nullptr);
						REQUIRE(cli != nullptr);
						Frame unused_f;
						// Poll slice until deadline expires (timeout_ms = 60ms).
						REQUIRE_THROWS_AS(cli->ReadFrame(Allocator::DefaultAllocator(), unused_f, 60),
						                  ConnectionException);
						// Closed stream fast-path in TryReadBytes / TryWriteBytes / WaitUntil.
						cli->Close();
						idx_t io_n = 0;
						data_t byte = 0;
						REQUIRE(cli->TryReadBytes(&byte, 1, io_n) == IoStatus::CLOSED);
						REQUIRE(cli->TryWriteBytes(&byte, 1, io_n) == IoStatus::CLOSED);
						REQUIRE(cli->TryReadBytes(&byte, 0, io_n) == IoStatus::OK);
						REQUIRE(cli->TryWriteBytes(&byte, 0, io_n) == IoStatus::OK);
						REQUIRE(cli->TryStepConnect() == IoStatus::OK);
						REQUIRE(cli->TryStepHandshake() == IoStatus::OK);
						// MuxConnection::Start() on a stopped reactor fails cleanly and cleans up streams/fd.
						{
							auto stopped_reactor = make_shared_ptr<IoReactor>(1);
							stopped_reactor->Stop();
							auto mc_fail = make_shared_ptr<MuxConnection>(stopped_reactor, std::move(srv), true,
							                                              std::chrono::milliseconds(500), 500);
							auto st_fail = mc_fail->OpenStream(Allocator::DefaultAllocator(), 500, nullptr, nullptr,
							                                   false, MessageType::HEARTBEAT, nullptr, true);
							REQUIRE(st_fail != nullptr);
							REQUIRE_FALSE(mc_fail->Start());
							REQUIRE(mc_fail->IsClosing());
							// Closed MuxStreamHandle fast paths (Send/SendAndEndSession/EndSession on closed conn).
							st_fail->Close();
							REQUIRE(st_fail->Send(MessageType::HEARTBEAT) == 0);
							REQUIRE(st_fail->SendAndEndSession(MessageType::HEARTBEAT) == 0);
							st_fail->EndSession();
						}
						// Peer closes mid-TLS handshake -> TryStepHandshake throws ConnectionException cleanly.
						{
							TestCertificates certs;
							TransportSettings tls_srv = certs.Node();
							TransportSettings tls_cli = certs.Node();
							TcpListener tl(Endpoint::Parse("127.0.0.1:0"), tls_srv);
							auto tl_ep = tl.BoundEndpoint();
							auto close_srv = std::async(std::launch::async, [&]() {
								auto s = tl.Accept();
								if (s) {
									s->Close();
								}
							});
							auto tcli = TcpStream::ConnectAsync(tl_ep, tls_cli);
							// Step until closed or error.
							bool saw_error = false;
							auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
							while (std::chrono::steady_clock::now() < deadline) {
								try {
									if (tcli->IsConnectPending()) {
										tcli->TryStepConnect();
									} else if (tcli->NeedsHandshake()) {
										auto hs = tcli->TryStepHandshake();
										if (hs == IoStatus::OK || hs == IoStatus::CLOSED) {
											break;
										}
									} else {
										break;
									}
								} catch (const ConnectionException &) {
									saw_error = true;
									break;
								}
								std::this_thread::yield();
							}
							REQUIRE(saw_error);
							tcli->Close();
							REQUIRE(tcli->TryStepHandshake() == IoStatus::CLOSED);
							close_srv.get();
							tl.Stop();
						}
						cl.Stop();
					}

					// OrderedExchangeInput::Pop throws cleanly if Fail() arrives mid-spill scan.
					{
						DuckDB sdb(nullptr);
						auto &bm = BufferManager::GetBufferManager(*sdb.instance);
						const vector<LogicalType> types = {LogicalType::BIGINT};
						vector<ExchangeInput::Producer> prods(2);
						for (idx_t p = 0; p < 2; p++) {
							prods[p].grant_credit = [](idx_t) {
							};
							prods[p].close = []() {
							};
						}
						OrderedExchangeInput input(std::move(prods), 64ULL * 1024ULL, 1, nullptr, &bm, types);
						// Push > STANDARD_VECTOR_SIZE rows to producer 1 so spilled batch 0 spans 2 scan chunks.
						for (idx_t c = 0; c < 2; c++) {
							auto ch = make_uniq<DataChunk>();
							ch->Initialize(Allocator::DefaultAllocator(), types);
							for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
								ch->data[0].Append(Value::BIGINT(static_cast<int64_t>(c * STANDARD_VECTOR_SIZE + r)));
							}
							ch->CheckCardinality(STANDARD_VECTOR_SIZE);
							ExchangeRows er;
							er.count = ch->size();
							er.bytes = ch->size() * sizeof(int64_t);
							er.chunk = std::move(ch);
							input.Push(1, std::move(er));
						}
						ExchangeReader r0;
						ExchangeRows out;
						auto sig = make_shared_ptr<InterruptDoneSignalState>();
						InterruptState dummy_int {weak_ptr<InterruptDoneSignalState>(sig)};
						REQUIRE(input.Pop(r0, out, dummy_int) == ExchangePopResult::BLOCKED);
						input.Finish(0);
						input.Finish(1);
						// First Pop starts scanning producer 1's spilled batch 0; Fail() before next Pop must throw.
						REQUIRE(input.Pop(r0, out, dummy_int) == ExchangePopResult::ROWS);
						REQUIRE(r0.spilled != nullptr);
						input.Fail(ErrorData(InvalidInputException("mid-spill fail")));
						REQUIRE_THROWS_WITH(input.Pop(r0, out, dummy_int), Catch::Matchers::Contains("mid-spill fail"));
					}

					// OrderedExchangeInput::Pop handles a spilled producer batch with 0 rows cleanly.
					{
						DuckDB sdb(nullptr);
						auto &bm = BufferManager::GetBufferManager(*sdb.instance);
						const vector<LogicalType> types = {LogicalType::BIGINT};
						vector<ExchangeInput::Producer> prods(2);
						for (idx_t p = 0; p < 2; p++) {
							prods[p].grant_credit = [](idx_t) {
							};
							prods[p].close = []() {
							};
						}
						OrderedExchangeInput input(std::move(prods), 64ULL * 1024ULL, 1, nullptr, &bm, types);
						auto empty_ch = make_uniq<DataChunk>();
						empty_ch->Initialize(Allocator::DefaultAllocator(), types);
						empty_ch->CheckCardinality(0);
						ExchangeRows er;
						er.count = 0;
						er.bytes = 64ULL * 1024ULL;
						er.chunk = std::move(empty_ch);
						input.Push(1, std::move(er));
						ExchangeReader r0;
						ExchangeRows out;
						auto sig = make_shared_ptr<InterruptDoneSignalState>();
						InterruptState dummy_int {weak_ptr<InterruptDoneSignalState>(sig)};
						REQUIRE(input.Pop(r0, out, dummy_int) == ExchangePopResult::BLOCKED);
						input.Finish(0);
						input.Finish(1);
						REQUIRE(input.Pop(r0, out, dummy_int) == ExchangePopResult::FINISHED);
					}

					// MuxConnection max_streams limit, pre-closed server stream rejection, duplicate-channel
					// retirement, handshake timeout, idle Retire(), and stopped-reactor / closed-stream handling.
					{
						struct ScopeGuard {
							std::function<void()> fn;
							~ScopeGuard() {
								if (fn) {
									fn();
								}
							}
						};

						TransportSettings plain;

						// 1. Server callback returning a pre-closed stream triggers DispatchFrame's reject_created path
						//    and sends one-shot SESSION_END to the client without closing the connection.
						{
							std::mutex srv_lock;
							std::condition_variable srv_cv;
							bool srv_rejected = false;
							shared_ptr<MuxConnection> srv_conn;
							shared_ptr<MuxConnection> cli_conn;
							auto reactor = make_shared_ptr<IoReactor>(1);
							TcpListener ml(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto ep = ml.BoundEndpoint();

							auto accept_fut = std::async(std::launch::async, [&]() -> bool {
								auto s = ml.Accept();
								if (!s) {
									return false;
								}
								auto conn = make_shared_ptr<MuxConnection>(
								    reactor, std::move(s), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
								    &Allocator::DefaultAllocator(),
								    [&](const shared_ptr<MuxConnection> &c, uint64_t sid, MessageType, AllocatedData) {
									    auto h =
									        make_shared_ptr<MuxStreamHandle>(c, sid, Allocator::DefaultAllocator(),
									                                         5000, nullptr, nullptr, false, 0, true);
									    // Pre-close handle before returning so DispatchFrame takes reject_created path.
									    h->Close(/*clean=*/true);
									    {
										    std::lock_guard<std::mutex> g(srv_lock);
										    srv_rejected = true;
									    }
									    srv_cv.notify_all();
									    return h;
								    },
								    nullptr, /*max_streams=*/1);
								if (!conn->Start()) {
									return false;
								}
								{
									std::lock_guard<std::mutex> g(srv_lock);
									srv_conn = std::move(conn);
								}
								srv_cv.notify_all();
								return true;
							});
							ScopeGuard cleanup {[&]() {
								ml.Stop();
								if (accept_fut.valid()) {
									accept_fut.wait();
								}
								if (cli_conn) {
									cli_conn->RequestClose();
								}
								shared_ptr<MuxConnection> sc;
								{
									std::lock_guard<std::mutex> g(srv_lock);
									sc = srv_conn;
								}
								if (sc) {
									sc->RequestClose();
								}
								reactor->Stop();
							}};

							auto cli_tcp = TcpStream::ConnectAsync(ep, plain);
							cli_conn = make_shared_ptr<MuxConnection>(reactor, std::move(cli_tcp), /*is_server=*/false,
							                                          std::chrono::milliseconds(5000), 5000, nullptr,
							                                          nullptr, nullptr, /*max_streams=*/1);
							auto s1 = cli_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
							                               MessageType::HELLO, nullptr, /*send_initial=*/true, 0);
							REQUIRE(s1 != nullptr);
							// max_streams == 1 rejects a second concurrent stream cleanly.
							auto s2 = cli_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
							                               MessageType::HELLO, nullptr, /*send_initial=*/false, 0);
							REQUIRE(s2 == nullptr);
							REQUIRE_FALSE(cli_conn->IsUsable());
							REQUIRE(cli_conn->Start());
							REQUIRE(accept_fut.get());

							// Wait for server rejection and client stream error via one-shot SESSION_END.
							const auto s1_err = s1->WaitClosed();
							REQUIRE(s1_err.HasError());
							{
								std::unique_lock<std::mutex> g(srv_lock);
								REQUIRE(srv_cv.wait_for(g, std::chrono::seconds(5),
								                        [&]() { return srv_rejected && srv_conn != nullptr; }));
							}
							// Closing connection makes SendOneShotReply a no-op and Retire() closes immediately.
							cli_conn->Retire();
							srv_conn->RequestClose();
							cli_conn->RequestClose();

							// Exercise OnClosed() with empty ErrorData on a disposable listener so `ml` is untouched.
							{
								TcpListener empty_ml(Endpoint::Parse("127.0.0.1:0"), plain);
								auto empty_tcp = TcpStream::ConnectAsync(empty_ml.BoundEndpoint(), plain);
								auto closed_conn = make_shared_ptr<MuxConnection>(
								    reactor, std::move(empty_tcp),
								    /*is_server=*/false, std::chrono::milliseconds(5000), 5000);
								closed_conn->OnClosed(ErrorData());
								closed_conn->SendOneShotReply(1, MessageType::SESSION_END);
								REQUIRE_FALSE(closed_conn->IsUsable());
								empty_ml.Stop();
							}
						}

						// 2. PeerMultiplexer duplicate channel retirement (allow_reuse=false while a usable persistent
						//    channel already exists for the same endpoint) + write backpressure (WANT_WRITE).
						{
							DuckDB mdb(nullptr);
							auto reactor = make_shared_ptr<IoReactor>(1);
							auto mux = make_shared_ptr<PeerMultiplexer>(*mdb.instance, reactor,
							                                            std::chrono::milliseconds(5000));
							TcpListener bp_ml(Endpoint::Parse("127.0.0.1:0"), plain);
							const string bp_ep_str = bp_ml.BoundEndpoint().ToString();

							std::atomic<idx_t> received_frames {0};
							std::mutex bp_lock;
							std::condition_variable bp_cv;
							vector<shared_ptr<MuxConnection>> bp_conns;
							shared_ptr<MuxStreamHandle> m1;
							shared_ptr<MuxStreamHandle> m2;
							auto bp_accept = std::async(std::launch::async, [&]() -> bool {
								for (idx_t cidx = 0; cidx < 2; cidx++) {
									auto s = bp_ml.Accept();
									if (!s) {
										return false;
									}
									auto c = make_shared_ptr<MuxConnection>(
									    reactor, std::move(s), /*is_server=*/true, std::chrono::milliseconds(5000),
									    5000, &Allocator::DefaultAllocator(),
									    [&](const shared_ptr<MuxConnection> &mc, uint64_t sid, MessageType,
									        AllocatedData) {
										    {
											    std::lock_guard<std::mutex> g(bp_lock);
											    received_frames.fetch_add(1, std::memory_order_relaxed);
										    }
										    bp_cv.notify_all();
										    return make_shared_ptr<MuxStreamHandle>(
										        mc, sid, Allocator::DefaultAllocator(), 5000,
										        [&](MessageType, AllocatedData) {
											        {
												        std::lock_guard<std::mutex> g(bp_lock);
												        received_frames.fetch_add(1, std::memory_order_relaxed);
											        }
											        bp_cv.notify_all();
										        },
										        nullptr, false, 0, true);
									    });
									if (!c->Start()) {
										return false;
									}
									std::lock_guard<std::mutex> g(bp_lock);
									bp_conns.push_back(std::move(c));
								}
								return true;
							});
							ScopeGuard cleanup {[&]() {
								bp_ml.Stop();
								if (bp_accept.valid()) {
									bp_accept.wait();
								}
								if (m2) {
									m2->Close(/*clean=*/true);
								}
								if (m1) {
									m1->Close(/*clean=*/true);
								}
								{
									std::lock_guard<std::mutex> g(bp_lock);
									for (auto &c : bp_conns) {
										c->RequestClose();
									}
								}
								mux->CloseAll();
								reactor->Stop();
							}};

							m1 =
							    mux->OpenStream(bp_ep_str, plain, Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
							                    /*allow_reuse=*/true, MessageType::EXCHANGE_ROWS, nullptr, true);
							// Second stream with allow_reuse=false dials fresh while channel[ep] is usable -> retires
							// on close.
							m2 =
							    mux->OpenStream(bp_ep_str, plain, Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
							                    /*allow_reuse=*/false, MessageType::EXCHANGE_ROWS, nullptr, true);
							REQUIRE(m1 != nullptr);
							REQUIRE(m2 != nullptr);
							// Burst frames to exercise socket write backpressure (WANT_WRITE) on loopback.
							auto big_payload = make_shared_ptr<MemoryStream>();
							vector<data_t> zeroes(65536, 0x5A);
							big_payload->WriteData(zeroes.data(), zeroes.size());
							for (idx_t f = 0; f < 32; f++) {
								m2->Send(MessageType::EXCHANGE_ROWS, big_payload);
							}
							m2->Flush();
							REQUIRE(bp_accept.get());
							{
								std::unique_lock<std::mutex> g(bp_lock);
								REQUIRE(bp_cv.wait_for(g, std::chrono::seconds(5),
								                       [&]() { return received_frames.load() >= 34; }));
							}
						}

						// 3. Stopped-reactor / invalid-handle guards, PeerMultiplexer CloseAll() ->
						// SendHello/OpenStream
						//    rejection, idle MuxConnection::Retire() via OnWakeup, and TLS handshake timeout (OnTimer).
						{
							auto stopped_reactor = make_shared_ptr<IoReactor>(1);
							REQUIRE(stopped_reactor->Register(nullptr) == 0);
							stopped_reactor->Notify(0);
							stopped_reactor->Remove(0);
							REQUIRE(stopped_reactor->ScheduleTimer(std::chrono::steady_clock::now(), nullptr) == 0);
							stopped_reactor->Stop();
							REQUIRE(stopped_reactor->ScheduleTimer(std::chrono::steady_clock::now(), []() {}) == 0);

							TcpListener sl(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto s_ep = sl.BoundEndpoint();
							ScopeGuard sl_guard {[&]() {
								sl.Stop();
							}};
							auto s_tcp = TcpStream::ConnectAsync(s_ep, plain);
							auto unstarted = make_shared_ptr<MuxConnection>(stopped_reactor, std::move(s_tcp), false,
							                                                std::chrono::milliseconds(5000), 5000);
							REQUIRE_FALSE(unstarted->Start());

							DuckDB cdb(nullptr);
							auto smux = make_shared_ptr<PeerMultiplexer>(*cdb.instance, stopped_reactor,
							                                             std::chrono::milliseconds(5000));
							REQUIRE_THROWS_AS(smux->OpenStream(s_ep.ToString(), plain, Allocator::DefaultAllocator(),
							                                   5000, nullptr, nullptr, true, MessageType::EXCHANGE_ROWS,
							                                   nullptr, false),
							                  ConnectionException);
							smux->CloseAll();
							REQUIRE_THROWS_AS(smux->SendHello(s_ep.ToString(), plain, 5000), ConnectionException);
							REQUIRE_THROWS_AS(smux->OpenStream(s_ep.ToString(), plain, Allocator::DefaultAllocator(),
							                                   5000, nullptr, nullptr, true, MessageType::EXCHANGE_ROWS,
							                                   nullptr, false),
							                  ConnectionException);
						}

						// 4. Idle MuxConnection::Retire() triggers OnWakeup close, and TLS handshake timeout triggers
						//    OnTimer rejection.
						{
							auto reactor = make_shared_ptr<IoReactor>(1);
							TestCertificates certs;
							const auto tls = certs.Node();
							TcpListener raw_l(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto raw_ep = raw_l.BoundEndpoint();
							std::mutex held_lock;
							vector<unique_ptr<TcpStream>> held_peers;
							std::promise<void> idle_closed_prom;
							auto idle_closed_fut = idle_closed_prom.get_future();
							std::promise<void> hs_closed_prom;
							auto hs_closed_fut = hs_closed_prom.get_future();
							auto acc = std::async(std::launch::async, [&]() {
								for (idx_t i = 0; i < 2; i++) {
									auto s = raw_l.Accept();
									if (!s) {
										return;
									}
									std::lock_guard<std::mutex> g(held_lock);
									held_peers.push_back(std::move(s));
								}
							});
							ScopeGuard cleanup {[&]() {
								raw_l.Stop();
								if (acc.valid()) {
									acc.wait();
								}
								{
									std::lock_guard<std::mutex> g(held_lock);
									for (auto &p : held_peers) {
										if (p) {
											p->Close();
										}
									}
								}
								reactor->Stop();
							}};

							// (a) Retire() while a stream is open, then detach stream cleanly -> OnWakeup sees
							//     retire_when_idle && IsIdle() and closes connection without RequestClose().
							auto idle_tcp = TcpStream::Connect(raw_ep, plain, 5000);
							auto idle_conn = make_shared_ptr<MuxConnection>(
							    reactor, std::move(idle_tcp), /*is_server=*/false, std::chrono::milliseconds(5000),
							    5000, nullptr, nullptr, [&](const MuxConnection &) { idle_closed_prom.set_value(); });
							auto idle_stream =
							    idle_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
							                          MessageType::EXCHANGE_ROWS, nullptr, /*send_initial=*/false, 0);
							REQUIRE(idle_stream != nullptr);
							REQUIRE(idle_conn->Start());
							idle_conn->Retire();
							idle_stream->Close(/*clean=*/true);
							REQUIRE(idle_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

							// (b) TLS client against silent plain server hits handshake_timeout_ms in OnTimer.
							auto hs_tcp = TcpStream::ConnectAsync(raw_ep, tls);
							auto hs_conn = make_shared_ptr<MuxConnection>(
							    reactor, std::move(hs_tcp), /*is_server=*/false, std::chrono::milliseconds(5000),
							    /*handshake_timeout_ms=*/25, nullptr, nullptr,
							    [&](const MuxConnection &) { hs_closed_prom.set_value(); });
							auto hs_stream = hs_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
							                                     false, MessageType::HELLO, nullptr, true, 0);
							REQUIRE(hs_conn->Start());
							const auto hs_err = hs_stream->WaitClosed();
							REQUIRE(hs_err.HasError());
							REQUIRE(StringUtil::Contains(hs_err.RawMessage(), "handshake"));
							REQUIRE(hs_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						}

						// 5. RouteRangeCollection cancellation while credit-blocked throws InterruptException cleanly.
						{
							DuckDB rdb(nullptr);
							auto &bm = BufferManager::GetBufferManager(*rdb.instance);
							ColumnDataCollection col(bm, {LogicalType::BIGINT});
							DataChunk c;
							c.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
							c.data[0].SetValue(0, Value::BIGINT(42));
							c.SetChildCardinality(1);
							col.Append(c);

							vector<ExchangeInput::Producer> prods(1);
							prods[0].grant_credit = [](idx_t) {
							};
							prods[0].close = []() {
							};
							auto in = make_shared_ptr<UnorderedExchangeInput>(std::move(prods), 64);
							vector<ExchangeOutput::Consumer> consumers(1);
							consumers[0].input = in;
							consumers[0].producer = 0;
							// Window = 0 bytes so CanSend returns false and RouteRangeCollection hits is_cancelled.
							ExchangeOutput out(0, std::move(consumers), 0, Allocator::DefaultAllocator());
							RangeOrderKey key;
							key.column = 0;
							key.order_type = OrderType::ASCENDING;
							key.null_order = OrderByNullType::NULLS_LAST;
							REQUIRE_THROWS_AS(RouteRangeCollection(col, {key}, {}, false, out,
							                                       Allocator::DefaultAllocator(),
							                                       []() { return true; }),
							                  InterruptException);
						}

						// 6. Adaptive ExchangeSink::Finalize() when consumer closes mid-flush (on_stage_finished
						//    still fires cleanly) and OrderedExchangeSink::Sink() with empty chunk.
						{
							DuckDB edb(nullptr);
							Connection econ(edb);
							auto &ctx = *econ.context;
							ctx.RunFunctionInTransaction([&]() {
								auto plan = make_uniq<PhysicalPlan>(Allocator::Get(ctx));
								auto &root =
								    plan->Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, 1);
								plan->SetRoot(root);
								PreparedStatementData prep(StatementType::SELECT_STATEMENT);
								prep.physical_plan = std::move(plan);
								prep.types = {LogicalType::BIGINT};
								prep.names = {"k"};

								Exchange exch;
								exch.kind = ExchangeKind::GATHER;
								exch.types = {LogicalType::BIGINT};

								vector<ExchangeInput::Producer> prods(1);
								prods[0].grant_credit = [](idx_t) {
								};
								prods[0].close = []() {
								};
								auto in = make_shared_ptr<UnorderedExchangeInput>(std::move(prods), 64ULL * 1024ULL);
								vector<ExchangeOutput::Consumer> consumers(1);
								consumers[0].input = in;
								consumers[0].producer = 0;
								auto out = make_shared_ptr<ExchangeOutput>(0, std::move(consumers), 64ULL * 1024ULL,
								                                           Allocator::Get(ctx));

								AdaptiveSinkConfig acfg;
								acfg.role = AdaptiveRole::BUILD;
								acfg.pair_id = 0;
								acfg.buffer_budget_bytes = 64ULL * 1024ULL * 1024ULL;
								acfg.route = make_shared_ptr<AdaptiveRouteGate>();
								acfg.route->SetDecision(AdaptiveRouteMode::NORMAL, {});

								bool stage_fin_called = false;
								ExchangeSink sink(prep, exch, out, acfg, nullptr, [&]() { stage_fin_called = true; });
								ThreadContext tctx(ctx);
								ExecutionContext ectx(ctx, tctx, nullptr);
								auto gstate = sink.GetGlobalSinkState(ctx);
								auto lstate = sink.GetLocalSinkState(ectx);
								auto sig = make_shared_ptr<InterruptDoneSignalState>();
								InterruptState dummy_int {weak_ptr<InterruptDoneSignalState>(sig)};
								OperatorSinkInput sin {*gstate, *lstate, dummy_int};

								// Buffer 2 full chunks so Finalize() iterates twice in while (!buffer_flushed).
								DataChunk ch;
								ch.Initialize(Allocator::Get(ctx), {LogicalType::BIGINT});
								for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
									ch.data[0].SetValue(r, Value::BIGINT(static_cast<int64_t>(r)));
								}
								ch.SetChildCardinality(STANDARD_VECTOR_SIZE);
								REQUIRE(sink.Sink(ectx, ch, sin) == SinkResultType::NEED_MORE_INPUT);
								REQUIRE(sink.Sink(ectx, ch, sin) == SinkResultType::NEED_MORE_INPUT);

								// Park a wake callback on `in` that closes consumer 0 when chunk 1 arrives, so
								// iteration 2 of Finalize()'s flush loop deterministically observes output->IsClosed().
								struct CloseOnWakeTask final : public Task {
									explicit CloseOnWakeTask(shared_ptr<ExchangeOutput> out_p) : out(std::move(out_p)) {
									}
									TaskExecutionResult Execute(TaskExecutionMode) override {
										return TaskExecutionResult::TASK_FINISHED;
									}
									void Reschedule() override {
										out->CloseConsumer(0);
									}
									shared_ptr<ExchangeOutput> out;
								};
								auto close_task = make_shared_ptr<CloseOnWakeTask>(out);
								InterruptState close_int {weak_ptr<Task>(close_task)};
								ExchangeReader er;
								ExchangeRows dummy_rows;
								REQUIRE(in->Pop(er, dummy_rows, close_int) == ExchangePopResult::BLOCKED);

								Executor exec(ctx);
								auto pipe = make_shared_ptr<Pipeline>(exec);
								PipelineEvent ev(pipe);
								OperatorSinkFinalizeInput fin {*gstate, dummy_int};
								REQUIRE(sink.Finalize(*pipe, ev, ctx, fin) == SinkFinalizeType::READY);
								REQUIRE(out->IsClosed());
								REQUIRE(stage_fin_called);

								// OrderedExchangeSink ignores empty 0-row chunks cleanly.
								vector<ExchangeInput::Producer> oprods(1);
								oprods[0].grant_credit = [](idx_t) {
								};
								oprods[0].close = []() {
								};
								auto oin = make_shared_ptr<UnorderedExchangeInput>(std::move(oprods), 64ULL * 1024ULL);
								vector<ExchangeOutput::Consumer> ocons(1);
								ocons[0].input = oin;
								ocons[0].producer = 0;
								auto oout = make_shared_ptr<ExchangeOutput>(1, std::move(ocons), 64ULL * 1024ULL,
								                                            Allocator::Get(ctx));
								OrderedExchangeSink osink(prep, ResultOrdering::SOURCE_ORDERED, oout);
								auto ogstate = osink.GetGlobalSinkState(ctx);
								auto olstate = osink.GetLocalSinkState(ectx);
								OperatorSinkInput osin {*ogstate, *olstate, dummy_int};
								DataChunk empty_ch;
								empty_ch.Initialize(Allocator::Get(ctx), {LogicalType::BIGINT});
								empty_ch.SetChildCardinality(0);
								REQUIRE(osink.Sink(ectx, empty_ch, osin) == SinkResultType::NEED_MORE_INPUT);
							});
						}
					}

					// OrderedExchangeInput::SpillHigherProducersLocked re-locks guard cleanly when SpillQueueLocked
					// throws on corrupt wire bytes during demand-driven spill.
					{
						DuckDB sdb(nullptr);
						auto &bm = BufferManager::GetBufferManager(*sdb.instance);
						const vector<LogicalType> types = {LogicalType::BIGINT};
						vector<ExchangeInput::Producer> prods(2);
						for (idx_t p = 0; p < 2; p++) {
							prods[p].grant_credit = [](idx_t) {
							};
							prods[p].close = []() {
							};
						}
						OrderedExchangeInput input(std::move(prods), 64ULL * 1024ULL, 1, nullptr, &bm, types);
						ExchangeRows corrupt;
						corrupt.count = 1;
						corrupt.bytes = 64ULL * 1024ULL;
						corrupt.message = Allocator::DefaultAllocator().Allocate(4);
						memset(corrupt.message.get(), 0xFF, 4);
						input.Push(1, std::move(corrupt));
						ExchangeReader r0;
						ExchangeRows out;
						auto sig = make_shared_ptr<InterruptDoneSignalState>();
						InterruptState dummy_int {weak_ptr<InterruptDoneSignalState>(sig)};
						REQUIRE_THROWS_WITH(input.Pop(r0, out, dummy_int), Contains("MALFORMED_ROWS"));
					}

					// ReplicatedDrainTask PROCESS_PARTIAL yielding (>64 chunks), concurrent Coordinator EnsureQuery
					// startup, and CoordinatorQuery::Start failure cleanup when PeerMultiplexer is already closed.
					{
						TestDirectory dir;
						TestCluster cluster(2, 1);
						auto &coord = cluster.Coordinator();
						const string p1 = dir.Path("rep1.parquet");
						const string p2 = dir.Path("rep2.parquet");
						Run(coord,
						    "COPY (SELECT i::BIGINT AS k FROM range(0, 300000) t(i)) TO '" + p1 + "' (FORMAT PARQUET)");
						Run(coord, "COPY (SELECT i::BIGINT AS k FROM range(300000, 600000) t(i)) TO '" + p2 +
						               "' (FORMAT PARQUET)");
						Run(coord, "SET duckskein_execution = 'force'");
						auto rep_res =
						    Run(coord, "WITH m AS MATERIALIZED (SELECT k FROM read_parquet(['" + p1 + "', '" + p2 +
						                   "'])) SELECT count(*) FROM m a JOIN m b ON a.k = b.k "
						                   "WHERE a.k < 100");
						REQUIRE(Rows(*rep_res) == vector<string> {"100"});

						// Multi-pipeline Coordinator UNION ALL exercises concurrent EnsureQuery startup contention,
						// and a 140k-row replicated query with threads=4 exercises ReplicatedDrainTask PROCESS_PARTIAL.
						TestCluster multi_cluster(2, 4);
						auto &mc = multi_cluster.Coordinator();
						Run(mc, "SET duckskein_execution = 'force'");
						auto rep4_res =
						    Run(mc, "WITH m AS MATERIALIZED (SELECT k FROM read_parquet(['" + p1 + "', '" + p2 +
						                "'])) SELECT count(*) FROM m a JOIN m b ON a.k = b.k WHERE a.k < 100");
						REQUIRE(Rows(*rep4_res) == vector<string> {"100"});
						const string union_sql = "SELECT count(*) FROM read_parquet(['" + p1 + "', '" + p2 +
						                         "']) "
						                         "UNION ALL SELECT count(*) FROM read_parquet(['" +
						                         p1 + "', '" + p2 +
						                         "']) "
						                         "UNION ALL SELECT count(*) FROM read_parquet(['" +
						                         p1 + "', '" + p2 +
						                         "']) "
						                         "UNION ALL SELECT count(*) FROM read_parquet(['" +
						                         p1 + "', '" + p2 + "'])";
						auto ures = Run(mc, union_sql);
						REQUIRE(Rows(*ures).size() == 4);

						// Closing PeerMultiplexer before starting a query exercises CoordinatorQuery::Start catch
						// cleanup and CoordinatorState::EnsureQuery teardown on startup failure.
						PeerMultiplexer::Get(*multi_cluster.Instance(0).instance)->CloseAll();
						const auto err = multi_cluster.FailDistributed("SELECT count(*) FROM read_parquet(['" + p1 +
						                                               "', '" + p2 + "'])");
						REQUIRE_FALSE(err.empty());
					}

					// MuxConnection write backpressure (WANT_WRITE), Retire() while write is in flight -> idle close,
					// peer disconnect mid-write, and concurrent Close() during blocked plain/TLS TcpStream I/O.
					{
						struct ScopeGuard {
							std::function<void()> fn;
							~ScopeGuard() {
								if (fn) {
									fn();
								}
							}
						};

						TransportSettings plain;
						// Use 16 KiB socket buffers: still far smaller than the 2-4 MiB bursts below (so backpressure
						// triggers deterministically), while avoiding Linux loopback SWS / 40 ms delayed-ACK stalls.
						int small_snd = 16384;
						int small_rcv = 16384;

						// 1. Paused server triggers WANT_WRITE; Retire() mid-write closes connection once drained.
						{
							auto reactor = make_shared_ptr<IoReactor>(1);
							TcpListener wl(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto w_ep = wl.BoundEndpoint();
							std::promise<void> conn_closed_prom;
							auto conn_closed_fut = conn_closed_prom.get_future();
							unique_ptr<TcpStream> srv_tcp;
							shared_ptr<MuxConnection> wconn;
							shared_ptr<MuxStreamHandle> ws;
							auto acc_thr = std::async(std::launch::async, [&]() { return wl.Accept(); });
							std::future<idx_t> drain_fut;
							ScopeGuard cleanup {[&]() {
								wl.Stop();
								if (acc_thr.valid()) {
									acc_thr.wait();
								}
								if (ws) {
									ws->Close(/*clean=*/true);
								}
								if (wconn) {
									wconn->RequestClose();
								}
								if (srv_tcp) {
									srv_tcp->Close();
								}
								if (drain_fut.valid()) {
									drain_fut.wait();
								}
								reactor->Stop();
							}};

							auto cli_tcp = TcpStream::Connect(w_ep, plain, 5000);
							::setsockopt(cli_tcp->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_snd, sizeof(small_snd));
							const int cli_fd = cli_tcp->NativeFd();
							srv_tcp = acc_thr.get();
							REQUIRE(srv_tcp != nullptr);
							::setsockopt(srv_tcp->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_rcv, sizeof(small_rcv));

							wconn = make_shared_ptr<MuxConnection>(
							    reactor, std::move(cli_tcp), /*is_server=*/false, std::chrono::milliseconds(5000), 5000,
							    nullptr, nullptr, [&](const MuxConnection &) { conn_closed_prom.set_value(); });
							ws = wconn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
							                       MessageType::EXCHANGE_ROWS, nullptr, /*send_initial=*/false, 0);
							REQUIRE(wconn->Start());
							auto chunk_buf = make_shared_ptr<MemoryStream>();
							vector<data_t> fill(16384, 0x33);
							chunk_buf->WriteData(fill.data(), fill.size());
							constexpr idx_t BURST = 128;
							for (idx_t i = 0; i < BURST; i++) {
								ws->Send(MessageType::EXCHANGE_ROWS, chunk_buf);
							}
							{
								auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
								while (std::chrono::steady_clock::now() < dl) {
									pollfd pfd {cli_fd, POLLOUT, 0};
									if (::poll(&pfd, 1, 0) == 0) {
										break;
									}
									std::this_thread::yield();
								}
							}
							wconn->Retire();
							drain_fut = std::async(std::launch::async, [&]() -> idx_t {
								idx_t count = 0;
								Frame f;
								try {
									while (count < BURST &&
									       srv_tcp->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
										count++;
									}
								} catch (const std::exception &) {
								}
								return count;
							});
							ws->Flush();
							REQUIRE(drain_fut.get() == BURST);
							ws->Close(/*clean=*/true);
							REQUIRE(conn_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						}

						// 1b. Unclean Close() of the sole client stream while a frame is mid-write (active_write ==
						//     true) defers connection teardown via retire_when_idle until the in-flight frame drains.
						{
							auto reactor = make_shared_ptr<IoReactor>(1);
							TcpListener wl1b(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto w_ep1b = wl1b.BoundEndpoint();
							std::promise<void> closed1b_prom;
							auto closed1b_fut = closed1b_prom.get_future();
							unique_ptr<TcpStream> srv1b;
							shared_ptr<MuxConnection> wconn1b;
							shared_ptr<MuxStreamHandle> ws1b;
							auto acc1b = std::async(std::launch::async, [&]() { return wl1b.Accept(); });
							std::future<idx_t> drain1b_fut;
							ScopeGuard cleanup1b {[&]() {
								wl1b.Stop();
								if (acc1b.valid()) {
									acc1b.wait();
								}
								if (ws1b) {
									ws1b->Close(/*clean=*/true);
								}
								if (wconn1b) {
									wconn1b->RequestClose();
								}
								if (srv1b) {
									srv1b->Close();
								}
								if (drain1b_fut.valid()) {
									drain1b_fut.wait();
								}
								reactor->Stop();
							}};

							auto cli1b = TcpStream::Connect(w_ep1b, plain, 5000);
							::setsockopt(cli1b->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_snd, sizeof(small_snd));
							const int cli1b_fd = cli1b->NativeFd();
							srv1b = acc1b.get();
							REQUIRE(srv1b != nullptr);
							::setsockopt(srv1b->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_rcv, sizeof(small_rcv));

							wconn1b = make_shared_ptr<MuxConnection>(
							    reactor, std::move(cli1b), /*is_server=*/false, std::chrono::milliseconds(5000), 5000,
							    nullptr, nullptr, [&](const MuxConnection &) { closed1b_prom.set_value(); });
							ws1b = wconn1b->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
							                           MessageType::EXCHANGE_ROWS, nullptr, /*send_initial=*/false, 0);
							REQUIRE(wconn1b->Start());
							auto chunk_buf = make_shared_ptr<MemoryStream>();
							vector<data_t> fill(4ULL * 1024ULL * 1024ULL, 0x34);
							chunk_buf->WriteData(fill.data(), fill.size());
							ws1b->Send(MessageType::EXCHANGE_ROWS, chunk_buf);
							{
								auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
								while (std::chrono::steady_clock::now() < dl) {
									pollfd pfd {cli1b_fd, POLLOUT, 0};
									if (ws1b->IsWriting() && ::poll(&pfd, 1, 0) == 0) {
										break;
									}
									std::this_thread::yield();
								}
							}
							REQUIRE(ws1b->IsWriting());
							ws1b->Close(/*clean=*/false);
							drain1b_fut = std::async(std::launch::async, [&]() -> idx_t {
								idx_t count = 0;
								Frame f;
								try {
									while (srv1b->ReadFrame(Allocator::DefaultAllocator(), f, 10000)) {
										count++;
									}
								} catch (const std::exception &) {
								}
								return count;
							});
							REQUIRE(closed1b_fut.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
							REQUIRE(drain1b_fut.get() == 1);
						}

						// 2. Peer disconnect while write buffer is backpressured triggers PumpWrites CLOSED path.
						{
							auto reactor = make_shared_ptr<IoReactor>(1);
							TcpListener wl(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto w_ep = wl.BoundEndpoint();
							std::promise<void> c2_prom;
							auto c2_fut = c2_prom.get_future();
							unique_ptr<TcpStream> srv2;
							shared_ptr<MuxConnection> wconn2;
							shared_ptr<MuxStreamHandle> ws2;
							auto acc2 = std::async(std::launch::async, [&]() { return wl.Accept(); });
							ScopeGuard cleanup {[&]() {
								wl.Stop();
								if (acc2.valid()) {
									acc2.wait();
								}
								if (ws2) {
									ws2->Close(/*clean=*/true);
								}
								if (wconn2) {
									wconn2->RequestClose();
								}
								if (srv2) {
									srv2->Close();
								}
								reactor->Stop();
							}};

							auto cli2 = TcpStream::Connect(w_ep, plain, 5000);
							::setsockopt(cli2->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_snd, sizeof(small_snd));
							const int cli2_fd = cli2->NativeFd();
							srv2 = acc2.get();
							REQUIRE(srv2 != nullptr);
							::setsockopt(srv2->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_rcv, sizeof(small_rcv));
							wconn2 = make_shared_ptr<MuxConnection>(
							    reactor, std::move(cli2), /*is_server=*/false, std::chrono::milliseconds(5000), 5000,
							    nullptr, nullptr, [&](const MuxConnection &) { c2_prom.set_value(); });
							ws2 = wconn2->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
							                         MessageType::EXCHANGE_ROWS, nullptr, false, 0);
							REQUIRE(wconn2->Start());
							auto chunk_buf = make_shared_ptr<MemoryStream>();
							vector<data_t> fill(16384, 0x33);
							chunk_buf->WriteData(fill.data(), fill.size());
							for (idx_t i = 0; i < 128; i++) {
								ws2->Send(MessageType::EXCHANGE_ROWS, chunk_buf);
							}
							{
								auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
								while (std::chrono::steady_clock::now() < dl) {
									pollfd pfd {cli2_fd, POLLOUT, 0};
									if (::poll(&pfd, 1, 0) == 0) {
										break;
									}
									std::this_thread::yield();
								}
							}
							srv2->Close();
							REQUIRE(c2_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
						}

						// 3. Concurrent Close() during blocked TLS WriteFrame exercises CallTls closed fast-path,
						//    plus closed-stream TryReadBytes / TryWriteBytes / TryStepConnect / TryStepHandshake.
						{
							TestCertificates certs;
							const auto tls = certs.Node();
							TcpListener tl(Endpoint::Parse("127.0.0.1:0"), tls);
							const auto t_ep = tl.BoundEndpoint();
							unique_ptr<TcpStream> tcli;
							unique_ptr<TcpStream> tsrv;
							auto tacc = std::async(std::launch::async, [&]() {
								auto s = tl.Accept();
								if (s) {
									s->AcceptTls(5000);
								}
								return s;
							});
							std::future<bool> writer_fut;
							ScopeGuard cleanup {[&]() {
								tl.Stop();
								if (tcli) {
									tcli->Close();
								}
								if (tsrv) {
									tsrv->Close();
								}
								if (tacc.valid()) {
									tacc.wait();
								}
								if (writer_fut.valid()) {
									writer_fut.wait();
								}
							}};

							tcli = TcpStream::Connect(t_ep, tls, 5000);
							::setsockopt(tcli->NativeFd(), SOL_SOCKET, SO_SNDBUF, &small_snd, sizeof(small_snd));
							tsrv = tacc.get();
							REQUIRE(tsrv != nullptr);
							::setsockopt(tsrv->NativeFd(), SOL_SOCKET, SO_RCVBUF, &small_rcv, sizeof(small_rcv));
							idx_t zero_io = 0;
							REQUIRE(tcli->TryReadBytes(nullptr, 0, zero_io) == IoStatus::OK);
							REQUIRE(tcli->TryWriteBytes(nullptr, 0, zero_io) == IoStatus::OK);
							REQUIRE(tcli->TryStepConnect() == IoStatus::OK);
							REQUIRE(tcli->TryStepHandshake() == IoStatus::OK);

							vector<data_t> big(4ULL * 1024ULL * 1024ULL, 0x42);
							writer_fut = std::async(std::launch::async, [&, payload = std::move(big)]() -> bool {
								try {
									tcli->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), payload.data(),
									                 payload.size(), 5000, 0);
									return true;
								} catch (const std::exception &) {
									return false;
								}
							});
							auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
							while (std::chrono::steady_clock::now() < deadline) {
								pollfd pfd {tcli->NativeFd(), POLLOUT, 0};
								if (::poll(&pfd, 1, 0) == 0) {
									break;
								}
								std::this_thread::yield();
							}
							tcli->Close();
							(void)writer_fut.get();
							data_t byte = 0;
							REQUIRE(tcli->TryReadBytes(&byte, 1, zero_io) == IoStatus::CLOSED);
							REQUIRE(tcli->TryWriteBytes(&byte, 1, zero_io) == IoStatus::CLOSED);
						}

						// 4. Link::SendAndEndSession() queued before AttachMux flushes payload + SESSION_END cleanly.
						{
							auto reactor = make_shared_ptr<IoReactor>(1);
							TcpListener ll(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto l_ep = ll.BoundEndpoint();
							std::promise<pair<MessageType, string>> got_prom;
							auto got_fut = got_prom.get_future();
							std::promise<void> srv_stream_closed_prom;
							auto srv_stream_closed_fut = srv_stream_closed_prom.get_future();
							shared_ptr<MuxConnection> srv_conn;
							shared_ptr<MuxConnection> cli_conn;
							shared_ptr<MuxStreamHandle> cli_stream;
							auto acc = std::async(std::launch::async, [&]() { return ll.Accept(); });
							ScopeGuard cleanup {[&]() {
								ll.Stop();
								if (acc.valid()) {
									acc.wait();
								}
								if (cli_stream) {
									cli_stream->Close(/*clean=*/true);
								}
								if (cli_conn) {
									cli_conn->RequestClose();
								}
								if (srv_conn) {
									srv_conn->RequestClose();
								}
								reactor->Stop();
							}};

							auto cli_tcp = TcpStream::Connect(l_ep, plain, 5000);
							auto srv_tcp = acc.get();
							REQUIRE(srv_tcp != nullptr);
							srv_conn = make_shared_ptr<MuxConnection>(
							    reactor, std::move(srv_tcp), /*is_server=*/true, std::chrono::milliseconds(5000), 5000,
							    &Allocator::DefaultAllocator(),
							    [&](const shared_ptr<MuxConnection> &mc, uint64_t sid, MessageType type,
							        AllocatedData payload) {
								    string body;
								    if (payload.GetSize() > 0) {
									    body.assign(reinterpret_cast<const char *>(payload.get()), payload.GetSize());
								    }
								    got_prom.set_value({type, std::move(body)});
								    auto sh = make_shared_ptr<MuxStreamHandle>(
								        mc, sid, Allocator::DefaultAllocator(), 5000, nullptr,
								        [&](const MuxStreamCloseInfo &) { srv_stream_closed_prom.set_value(); }, false,
								        0, true);
								    sh->EndSession();
								    return sh;
							    });
							REQUIRE(srv_conn->Start());

							cli_conn = make_shared_ptr<MuxConnection>(reactor, std::move(cli_tcp), /*is_server=*/false,
							                                          std::chrono::milliseconds(5000), 5000);
							cli_stream = cli_conn->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr,
							                                  false, MessageType::HEARTBEAT, nullptr, false, 0);
							REQUIRE(cli_conn->Start());

							Link pre_link(Allocator::DefaultAllocator());
							auto payload = make_shared_ptr<MemoryStream>();
							const string marker = "pre-attach-end";
							payload->WriteData(const_data_ptr_cast(marker.data()), marker.size());
							REQUIRE(pre_link.SendAndEndSession(MessageType::QUERY_STOPPED, payload) == 1);
							REQUIRE(pre_link.SendAndEndSession(MessageType::QUERY_STOPPED) == 0);
							REQUIRE(pre_link.AttachMux(cli_stream));
							pre_link.Flush();

							REQUIRE(got_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							const auto got = got_fut.get();
							REQUIRE(got.first == MessageType::QUERY_STOPPED);
							REQUIRE(got.second == marker);
							REQUIRE(srv_stream_closed_fut.wait_for(std::chrono::seconds(5)) ==
							        std::future_status::ready);
							REQUIRE_FALSE(cli_stream->WaitClosed().HasError());
						}

						// 5. MuxConnection retirement paths: (a) TLS client one-shot + Retire() before Start() closes
						//    after handshake in OnReadable -> PumpWrites; (b) idle plain client Retire() takes the
						//    RequestClose() fast-path; (c) server on_new_stream outbox + close_after_write closes.
						{
							TestCertificates certs;
							const auto tls = certs.Node();

							// (5a) TLS client one-shot + Retire() before Start().
							{
								auto reactor = make_shared_ptr<IoReactor>(1);
								TcpListener l5a(Endpoint::Parse("127.0.0.1:0"), tls);
								const auto ep5a = l5a.BoundEndpoint();
								std::promise<void> cli_closed_prom;
								auto cli_closed_fut = cli_closed_prom.get_future();
								shared_ptr<MuxConnection> s5a;
								shared_ptr<MuxConnection> c5a;
								auto acc5a = std::async(std::launch::async, [&]() { return l5a.Accept(); });
								ScopeGuard cleanup5a {[&]() {
									l5a.Stop();
									if (acc5a.valid()) {
										acc5a.wait();
									}
									if (c5a) {
										c5a->RequestClose();
									}
									if (s5a) {
										s5a->RequestClose();
									}
									reactor->Stop();
								}};
								auto c5a_tcp = TcpStream::ConnectAsync(ep5a, tls);
								auto s5a_tcp = acc5a.get();
								REQUIRE(s5a_tcp != nullptr);
								s5a = make_shared_ptr<MuxConnection>(reactor, std::move(s5a_tcp), /*is_server=*/true,
								                                     std::chrono::milliseconds(5000), 5000,
								                                     &Allocator::DefaultAllocator());
								REQUIRE(s5a->Start());
								c5a = make_shared_ptr<MuxConnection>(
								    reactor, std::move(c5a_tcp), /*is_server=*/false, std::chrono::milliseconds(5000),
								    5000, nullptr, nullptr,
								    [&](const MuxConnection &) { cli_closed_prom.set_value(); });
								c5a->SendOneShotReply(1, MessageType::HEARTBEAT);
								c5a->Retire();
								REQUIRE(c5a->Start());
								REQUIRE(cli_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							}

							// (5b) Plain client idle Retire() takes the IsIdle() -> RequestClose() fast-path.
							{
								auto reactor = make_shared_ptr<IoReactor>(1);
								TcpListener l5b(Endpoint::Parse("127.0.0.1:0"), plain);
								const auto ep5b = l5b.BoundEndpoint();
								std::promise<void> srv_got_prom;
								auto srv_got_fut = srv_got_prom.get_future();
								std::promise<void> cli_closed_prom;
								auto cli_closed_fut = cli_closed_prom.get_future();
								shared_ptr<MuxConnection> s5b;
								shared_ptr<MuxConnection> c5b;
								shared_ptr<MuxStreamHandle> st5b;
								auto acc5b = std::async(std::launch::async, [&]() { return l5b.Accept(); });
								ScopeGuard cleanup5b {[&]() {
									l5b.Stop();
									if (acc5b.valid()) {
										acc5b.wait();
									}
									if (st5b) {
										st5b->Close(/*clean=*/true);
									}
									if (c5b) {
										c5b->RequestClose();
									}
									if (s5b) {
										s5b->RequestClose();
									}
									reactor->Stop();
								}};
								auto c5b_tcp = TcpStream::Connect(ep5b, plain, 5000);
								auto s5b_tcp = acc5b.get();
								REQUIRE(s5b_tcp != nullptr);
								s5b = make_shared_ptr<MuxConnection>(
								    reactor, std::move(s5b_tcp), /*is_server=*/true, std::chrono::milliseconds(5000),
								    5000, &Allocator::DefaultAllocator(),
								    [&](const shared_ptr<MuxConnection> &, uint64_t, MessageType, AllocatedData) {
									    srv_got_prom.set_value();
									    return nullptr;
								    });
								REQUIRE(s5b->Start());
								c5b = make_shared_ptr<MuxConnection>(
								    reactor, std::move(c5b_tcp), /*is_server=*/false, std::chrono::milliseconds(5000),
								    5000, nullptr, nullptr,
								    [&](const MuxConnection &) { cli_closed_prom.set_value(); });
								st5b = c5b->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
								                       MessageType::HELLO, nullptr, true, 0);
								REQUIRE(c5b->Start());
								REQUIRE(srv_got_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
								st5b->Close(/*clean=*/true);
								st5b.reset();
								REQUIRE(c5b->IsIdle());
								c5b->Retire();
								REQUIRE(cli_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							}

							// (5c) Server on_new_stream queues stream outbox + close_after_write one-shot reply.
							{
								auto reactor = make_shared_ptr<IoReactor>(1);
								TcpListener l5c(Endpoint::Parse("127.0.0.1:0"), plain);
								const auto ep5c = l5c.BoundEndpoint();
								std::promise<void> srv_closed_prom;
								auto srv_closed_fut = srv_closed_prom.get_future();
								shared_ptr<MuxConnection> s5c;
								shared_ptr<MuxConnection> c5c;
								shared_ptr<MuxStreamHandle> st5c;
								auto acc5c = std::async(std::launch::async, [&]() { return l5c.Accept(); });
								ScopeGuard cleanup5c {[&]() {
									l5c.Stop();
									if (acc5c.valid()) {
										acc5c.wait();
									}
									if (st5c) {
										st5c->Close(/*clean=*/true);
									}
									if (c5c) {
										c5c->RequestClose();
									}
									if (s5c) {
										s5c->RequestClose();
									}
									reactor->Stop();
								}};
								auto c5c_tcp = TcpStream::Connect(ep5c, plain, 5000);
								auto s5c_tcp = acc5c.get();
								REQUIRE(s5c_tcp != nullptr);
								s5c = make_shared_ptr<MuxConnection>(
								    reactor, std::move(s5c_tcp), /*is_server=*/true, std::chrono::milliseconds(5000),
								    5000, &Allocator::DefaultAllocator(),
								    [&](const shared_ptr<MuxConnection> &mc, uint64_t sid, MessageType, AllocatedData) {
									    auto sh =
									        make_shared_ptr<MuxStreamHandle>(mc, sid, Allocator::DefaultAllocator(),
									                                         5000, nullptr, nullptr, false, 0, true);
									    sh->Send(MessageType::HEARTBEAT, nullptr);
									    mc->SendOneShotReply(sid, MessageType::QUERY_STOPPED, nullptr,
									                         /*close_after_write=*/true);
									    return sh;
								    },
								    [&](const MuxConnection &) { srv_closed_prom.set_value(); });
								REQUIRE(s5c->Start());
								c5c = make_shared_ptr<MuxConnection>(reactor, std::move(c5c_tcp), /*is_server=*/false,
								                                     std::chrono::milliseconds(5000), 5000);
								st5c = c5c->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
								                       MessageType::START_QUERY, nullptr, true, 0);
								REQUIRE(c5c->Start());
								REQUIRE(srv_closed_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
							}

							// 6. Plain peer sending TLS close_notify alert during handshake hits SSL_ERROR_ZERO_RETURN.
							{
								auto reactor = make_shared_ptr<IoReactor>(1);
								TcpListener l6(Endpoint::Parse("127.0.0.1:0"), plain);
								const auto ep6 = l6.BoundEndpoint();
								shared_ptr<MuxConnection> c6;
								shared_ptr<MuxStreamHandle> st6;
								auto alert_srv = std::async(std::launch::async, [&]() {
									auto s = l6.Accept();
									if (!s) {
										return;
									}
									// Wait for ClientHello bytes before sending TLS 1.2 warning close_notify alert.
									pollfd pfd {s->NativeFd(), POLLIN, 0};
									if (::poll(&pfd, 1, 2000) <= 0 || (pfd.revents & (POLLHUP | POLLERR))) {
										return;
									}
									const uint8_t alert[7] = {0x15, 0x03, 0x03, 0x00, 0x02, 0x01, 0x00};
#ifdef MSG_NOSIGNAL
									constexpr int send_flags = MSG_NOSIGNAL;
#else
									constexpr int send_flags = 0;
#endif
									(void)::send(s->NativeFd(), alert, sizeof(alert), send_flags);
									// Keep socket open briefly until client closes upon receiving close_notify.
									pollfd pfd2 {s->NativeFd(), POLLIN, 0};
									uint8_t sink_buf[256];
									while (::poll(&pfd2, 1, 2000) > 0 &&
									       ::recv(s->NativeFd(), sink_buf, sizeof(sink_buf), 0) > 0) {
									}
								});
								ScopeGuard cleanup6 {[&]() {
									l6.Stop();
									if (st6) {
										st6->Close(/*clean=*/true);
									}
									if (c6) {
										c6->RequestClose();
									}
									reactor->Stop();
									if (alert_srv.valid()) {
										alert_srv.wait();
									}
								}};
								auto c6_tcp = TcpStream::ConnectAsync(ep6, tls);
								c6 = make_shared_ptr<MuxConnection>(reactor, std::move(c6_tcp), /*is_server=*/false,
								                                    std::chrono::milliseconds(5000), 5000);
								st6 = c6->OpenStream(Allocator::DefaultAllocator(), 5000, nullptr, nullptr, false,
								                     MessageType::HELLO, nullptr, true, 0);
								REQUIRE(c6->Start());
								const auto err6 = st6->WaitClosed();
								REQUIRE(err6.HasError());
								REQUIRE_THAT(err6.RawMessage(), Contains("TLS handshake"));
							}
						}

						// 7. Standalone ServeCoordinator OOM arriving after STOP_QUERY flushes QUERY_STOPPED cleanly
						//    and shuts down its Link without leaking the writer thread or stalling the peer.
						{
							DuckDB oom_db(nullptr);
							oom_db.LoadStaticExtension<DuckskeinExtension>();
							Connection oom_con(oom_db);

							StartQueryMessage start;
							start.query_id = "standalone_oom_after_stop";
							start.build_id = LocalBuildId();
							start.position = 0;
							start.workers = {"127.0.0.1:1"};
							WorkerQuery wq(*oom_db.instance, plain, start);
							Run(oom_con, "SET memory_limit = '100KB'");

							TcpListener l7(Endpoint::Parse("127.0.0.1:0"), plain);
							const auto ep7 = l7.BoundEndpoint();
							std::future<bool> c7_fut;
							ScopeGuard cleanup7 {[&]() {
								l7.Stop();
								wq.Abort();
								if (c7_fut.valid()) {
									c7_fut.wait();
								}
							}};
							c7_fut = std::async(std::launch::async, [&]() -> bool {
								try {
									auto s = TcpStream::Connect(ep7, {}, 5000);
									WriteMessage(*s, MessageType::STOP_QUERY, StopQueryMessage {false, false}, 0);
									const vector<data_t> big(256ULL * 1024ULL, 0x42);
									try {
										s->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), big.data(),
										              big.size(), 5000, 0);
									} catch (const std::exception &) {
									}
									Frame f;
									while (s->ReadFrame(Allocator::DefaultAllocator(), f, 5000)) {
										if (f.type == static_cast<uint16_t>(MessageType::QUERY_STOPPED)) {
											return true;
										}
									}
								} catch (const std::exception &) {
									l7.Stop();
								}
								return false;
							});
							auto s7_tcp = l7.Accept();
							REQUIRE(s7_tcp != nullptr);
							wq.ServeCoordinator(std::move(s7_tcp));
							REQUIRE(c7_fut.get());
						}
					}
				}
			}
		}
	}
}
