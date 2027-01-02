#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein_extension.hpp"

#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <mutex>
#include <thread>
#include <unordered_set>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

using ResultStream = QueryResultStream<ChunkFormat>;

// A cluster with six files, and a query on them that no test waits for
class WorkerFixture {
public:
	explicit WorkerFixture(idx_t workers = 3, const TransportSettings &transport = {})
	    : cluster(workers, 2, transport) {
		for (idx_t file = 0; file < 6; file++) {
			Run(cluster.Coordinator(), StringUtil::Format("COPY (SELECT range AS i FROM range(5000)) TO '%s'",
			                                              directory.Path(StringUtil::Format("%d.parquet", file))));
		}
		Run(cluster.Coordinator(), "CREATE VIEW source AS FROM '" + directory.Path("*.parquet") + "'");
		Run(cluster.Coordinator(), "SET duckskein_exchange_credit_bytes = 1048576");
	}

	// Starts a query with far more rows than there is credit for. It runs until the result is closed.
	unique_ptr<ResultStream> StartEndlessQuery(Connection &connection) {
		Run(connection, "SET duckskein_execution = 'force'");
		auto result = make_uniq<ResultStream>(
		    connection.Submit("SELECT repeat('x', 1000) || u FROM source, unnest(range(1000)) t(u)"));
		REQUIRE(result->Fetch());
		return result;
	}
	// The queries that a Worker runs
	string ActiveQueries(idx_t worker) {
		return GetText(cluster.Coordinator(), "SELECT active_queries FROM duckskein_workers() WHERE endpoint = '" +
		                                          cluster.Endpoint(worker) + "'");
	}
	// Polls `condition` until it returns true, yielding between iterations and failing after `limit`.
	template <class CONDITION>
	void WaitUntil(CONDITION &&condition, std::chrono::seconds limit = std::chrono::seconds(30)) {
		const auto deadline = std::chrono::steady_clock::now() + limit;
		while (!condition()) {
			if (std::chrono::steady_clock::now() >= deadline) {
				FAIL("timed out waiting for condition");
			}
			std::this_thread::yield();
		}
	}
	// Waits until every reachable Worker reports zero active queries.
	void WaitForNoActiveQueries() {
		WaitUntil([&]() {
			return GetText(cluster.Coordinator(),
			               "SELECT count(*) FROM duckskein_workers() WHERE active_queries > 0") == "0";
		});
	}
	void CheckCluster() {
		REQUIRE(Rows(*cluster.RunDistributed("SELECT count(*), sum(i) FROM source")) ==
		        vector<string> {"30000 | 74985000"});
	}

	TestCluster cluster;
	TestDirectory directory;
};

// Reads a result to its end, and returns the error that it ends with.
string DrainResult(ResultStream &result) {
	while (result.Fetch()) {
	}
	return result.HasError() ? result.GetErrorObject().Message() : string();
}

// Talks to a Worker as a Coordinator does.
class ManualCoordinator {
public:
	explicit ManualCoordinator(const string &endpoint)
	    : stream(TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings())) {
	}

	template <class MESSAGE>
	static string Encode(const MESSAGE &message) {
		const auto payload = EncodeMessage(message);
		return string(const_char_ptr_cast(payload->GetData()), payload->GetPosition());
	}
	static StartQueryMessage StartMessage(vector<string> workers) {
		StartQueryMessage start;
		start.query_id = "query";
		start.build_id = LocalBuildId();
		start.workers = std::move(workers);
		return start;
	}

	void Send(MessageType type, const string &payload) {
		stream->WriteFrame(static_cast<uint16_t>(type), const_data_ptr_cast(payload.data()), payload.size(),
		                   Link::DEFAULT_TIMEOUT_MS);
	}
	// Waits for a message, and returns false if the Worker hangs up before.
	bool WaitFor(MessageType type) {
		do {
			if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
				return false;
			}
		} while (static_cast<MessageType>(frame.type) != type);
		return true;
	}
	// Waits until the Worker closes the connection.
	bool HangsUp() {
		try {
			return !WaitFor(MessageType::QUERY_FAILED);
		} catch (const std::exception &) {
			// the network says so earlier than the Worker
			return true;
		}
	}
	// Returns the error that the Worker reports, or an empty string if it hangs up without one.
	string WaitForError() {
		return WaitFor(MessageType::QUERY_FAILED) ? DecodeMessage<QueryFailedMessage>(frame.payload).error.Message()
		                                          : string();
	}

private:
	unique_ptr<TcpStream> stream;
	Frame frame;
};

// Replies like a Worker, but does not run queries. It answers each of them with one message.
class ImitatedWorker {
public:
	using answer_t = std::function<void(TcpStream &, uint64_t)>;

	explicit ImitatedWorker(answer_t answer_p)
	    : answer(std::move(answer_p)), listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings()) {
		thread = std::thread([this]() {
			while (const auto stream = listener.Accept()) {
				{
					std::lock_guard<std::mutex> guard(stream_lock);
					if (stopping) {
						break;
					}
					active_stream = stream.get();
				}
				try {
					Serve(*stream);
				} catch (const std::exception &) {
					// The other side has reset the connection.
				}
				std::lock_guard<std::mutex> guard(stream_lock);
				active_stream = nullptr;
			}
		});
	}
	~ImitatedWorker() {
		{
			std::lock_guard<std::mutex> guard(stream_lock);
			stopping = true;
			if (active_stream) {
				active_stream->Close();
			}
		}
		listener.Stop();
		thread.join();
	}

	string Endpoint() const {
		return listener.BoundEndpoint().ToString();
	}

private:
	void Serve(TcpStream &stream) {
		Frame frame;
		while (stream.ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
			switch (static_cast<MessageType>(frame.type)) {
			case MessageType::HELLO: {
				HelloReply reply;
				reply.build_id = LocalBuildId();
				WriteMessage(stream, MessageType::HELLO_REPLY, reply, frame.stream_id);
				break;
			}
			case MessageType::START_QUERY:
				answer(stream, frame.stream_id);
				break;
			case MessageType::STOP_QUERY:
				stream.WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
				                  Link::DEFAULT_TIMEOUT_MS, frame.stream_id);
				break;
			default:
				break;
			}
		}
	}

	const answer_t answer;
	TcpListener listener;
	std::mutex stream_lock;
	TcpStream *active_stream = nullptr;
	bool stopping = false;
	std::thread thread;
};

string GetError(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	INFO(sql);
	REQUIRE(result->HasError());
	return result->GetError();
}

// Signals once every Worker has finished the build side's initial exchange and entered the slow join, guaranteeing
// all START_QUERY and peer JOIN_QUERY links are established while the probe stage waits on the runtime filter.
struct BuildRunningLatch {
	static std::mutex &Lock() {
		static std::mutex lock;
		return lock;
	}
	static BuildRunningLatch *&Active() {
		static BuildRunningLatch *active = nullptr;
		return active;
	}
	static void Signal(DataChunk &args, ExpressionState &state, Vector &result) {
		if (args.size() > 0) {
			std::lock_guard<std::mutex> guard(Lock());
			if (auto *latch = Active()) {
				if (latch->reached.insert(state.GetContext().db.get()).second) {
					latch->changed.notify_all();
				}
			}
		}
		UnaryExecutor::Execute<int64_t, bool>(args.data[0], result, args.size(), [](int64_t) { return true; });
	}
	static void SignalProbe(DataChunk &args, ExpressionState &, Vector &result) {
		if (args.size() > 0) {
			std::lock_guard<std::mutex> guard(Lock());
			if (auto *latch = Active()) {
				latch->probe_ran = true;
			}
		}
		UnaryExecutor::Execute<int64_t, bool>(args.data[0], result, args.size(), [](int64_t) { return true; });
	}

	explicit BuildRunningLatch(idx_t expected_p) : expected(expected_p) {
		std::lock_guard<std::mutex> guard(Lock());
		Active() = this;
	}
	~BuildRunningLatch() {
		std::lock_guard<std::mutex> guard(Lock());
		Active() = nullptr;
	}

	bool ProbeRan() const {
		std::lock_guard<std::mutex> guard(Lock());
		return probe_ran;
	}

	bool WaitForAll(const BackgroundQuery &query, std::chrono::seconds limit) {
		const auto deadline = std::chrono::steady_clock::now() + limit;
		std::unique_lock<std::mutex> guard(Lock());
		while (reached.size() < expected && query.IsRunning()) {
			if (std::chrono::steady_clock::now() >= deadline) {
				return false;
			}
			changed.wait_for(guard, std::chrono::milliseconds(10),
			                 [&]() { return reached.size() >= expected || !query.IsRunning(); });
		}
		return reached.size() >= expected && query.IsRunning();
	}

	const idx_t expected;
	std::condition_variable changed;
	std::unordered_set<const DatabaseInstance *> reached;
	bool probe_ran = false;
};

} // namespace

TEST_CASE("Several processes of a machine can make a cluster each (DSK-CLUSTER-002)", "[workers]") {
	const auto create = [](DuckDB &db) {
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection connection(db);
		return GetText(connection, "SELECT workers[1] FROM duckskein_create_cluster('test')");
	};
	DuckDB first(nullptr);
	DuckDB second(nullptr);
	const auto first_worker = create(first);
	const auto second_worker = create(second);
	REQUIRE_THAT(first_worker, Catch::Matchers::StartsWith("127.0.0.1:"));
	REQUIRE_THAT(second_worker, Catch::Matchers::StartsWith("127.0.0.1:"));
	REQUIRE(first_worker != second_worker);
}

TEST_CASE("Clusters are made of Workers that reply (DSK-CLUSTER-002, DSK-CLUSTER-004)", "[workers]") {
	TestCluster cluster(2);
	auto &coordinator = cluster.Coordinator();
	Connection other(cluster.Instance(1));

	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_start_worker('127.0.0.1:0')"),
	             Contains("ROLE_ACTIVATION_FAILED: [WORKER_ALREADY_RUNNING]"));
	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_create_cluster('test')"), Contains("CLUSTER_ALREADY_EXISTS"));
	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_create_cluster('')"), Contains("INVALID_CLUSTER_NAME"));
	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_create_cluster(NULL)"), Contains("NULL_ARGUMENT"));
	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_drop_cluster('other')"), Contains("CLUSTER_NOT_FOUND"));
	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_add_worker('test', '" + cluster.Endpoint(1) + "')"),
	             Contains("WORKER_ALREADY_EXISTS"));
	REQUIRE_THAT(GetError(coordinator, "FROM duckskein_workers('other')"), Contains("CLUSTER_NOT_FOUND"));

	SECTION("A Worker that has stopped cannot be added") {
		Run(coordinator, "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(1) + "')");
		REQUIRE_THAT(GetError(coordinator, "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(1) + "')"),
		             Contains("WORKER_NOT_FOUND"));
		REQUIRE(GetText(other, "CALL duckskein_stop_worker()") == "true");
		REQUIRE(GetText(other, "CALL duckskein_stop_worker()") == "false");
		REQUIRE_THAT(GetError(coordinator, "CALL duckskein_add_worker('test', '" + cluster.Endpoint(1) + "')"),
		             Contains("WORKER_UNAVAILABLE"));
		REQUIRE(GetText(coordinator, "SELECT len(workers) FROM duckskein_clusters()") == "1");
	}
	SECTION("Several clusters") {
		Run(coordinator, "CALL duckskein_create_cluster('second')");
		REQUIRE_THAT(GetError(coordinator, "FROM duckskein_workers()"), Contains("CLUSTER_AMBIGUOUS"));
		Run(coordinator, "SET duckskein_cluster = 'second'");
		REQUIRE(GetText(coordinator, "SELECT count(*) FROM duckskein_workers()") == "1");
		Run(coordinator, "CALL duckskein_drop_cluster('second')");
		REQUIRE_THAT(GetError(coordinator, "FROM duckskein_workers()"), Contains("CLUSTER_NOT_FOUND"));
	}
	SECTION("No cluster") {
		Run(coordinator, "CALL duckskein_drop_cluster('test')");
		REQUIRE_THAT(GetError(coordinator, "FROM duckskein_workers()"), Contains("CLUSTER_REQUIRED"));
	}
}

TEST_CASE("Only Workers with the same build take part (DSK-CLUSTER-013)", "[workers]") {
	TestCluster cluster(1);
	auto &coordinator = cluster.Coordinator();
	// replies like the Worker of another version
	TcpListener other(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	auto reply = std::async(std::launch::async, [&]() {
		const auto stream = other.Accept();
		Frame hello;
		stream->ReadFrame(Allocator::DefaultAllocator(), hello, Link::DEFAULT_TIMEOUT_MS);
		HelloReply reply;
		reply.build_id = "another build";
		WriteMessage(*stream, MessageType::HELLO_REPLY, reply, hello.stream_id);
	});
	REQUIRE_THAT(GetError(coordinator, "CALL duckskein_add_worker('test', '" + other.BoundEndpoint().ToString() + "')"),
	             Contains("WORKER_UNAVAILABLE") && Contains("it runs another build than this node"));
	reply.get();
}

TEST_CASE("The extension only runs in the DuckDB that it was built for (DSK-IFACE-004)", "[workers]") {
	REQUIRE_NOTHROW(CheckSourceId("8d78114e90", "8d78114e90"));
	REQUIRE_THROWS_WITH(CheckSourceId("8d78114e90", "0123456789"),
	                    Contains("DuckSkein UNSUPPORTED_DUCKDB_BUILD") && Contains("OTHER_DUCKDB_BUILD"));
}

TEST_CASE("The nodes of a cluster talk over mutual TLS (DSK-CLUSTER-017)", "[workers]") {
	const TestCertificates certificates;
	WorkerFixture fixture(3, certificates.Node());
	// Whoever connects and says nothing does not keep others waiting.
	ManualCoordinator silent(fixture.cluster.Endpoint(1));
	fixture.CheckCluster();
	fixture.cluster.Compare("SELECT i % 100, count(*) FROM source GROUP BY ALL");

	SECTION("A node without a certificate is no part of it") {
		TestCluster stranger(1);
		const auto error = GetError(stranger.Coordinator(),
		                            "CALL duckskein_add_worker('test', '" + fixture.cluster.Endpoint(1) + "')");
		REQUIRE_THAT(error, Contains("WORKER_UNAVAILABLE"));
	}
}

TEST_CASE("A running query can be seen and cancelled (DSK-FAIL-003, DSK-IFACE-005)", "[workers]") {
	WorkerFixture fixture;
	Connection client(fixture.cluster.Instance(0));
	auto &observer = fixture.cluster.Coordinator();
	auto result = fixture.StartEndlessQuery(client);
	REQUIRE(fixture.ActiveQueries(1) == "1");
	REQUIRE(GetText(observer, "SELECT cluster_name, connection_id FROM duckskein_queries()") ==
	        "test | " + std::to_string(client.context->GetConnectionId()));
	const auto query_id = GetText(observer, "SELECT query_id FROM duckskein_queries()");

	SECTION("By its id") {
		REQUIRE(GetText(observer, "CALL duckskein_cancel_query('" + query_id + "')") == "true");
		REQUIRE_THAT(DrainResult(*result), Contains("Interrupted"));
	}
	SECTION("By its connection") {
		client.Interrupt();
		REQUIRE_THAT(DrainResult(*result), Contains("Interrupted"));
	}
	SECTION("By closing the result") {
	}
	result.reset();
	Run(client, "SELECT 1");
	REQUIRE(GetText(observer, "SELECT count(*) FROM duckskein_queries()") == "0");
	REQUIRE(GetText(observer, "CALL duckskein_cancel_query('" + query_id + "')") == "false");
	for (idx_t worker = 0; worker < 3; worker++) {
		REQUIRE(fixture.ActiveQueries(worker) == "0");
	}
	fixture.CheckCluster();
}

TEST_CASE("A Worker finishes its queries before its database closes (DSK-CLUSTER-016)", "[workers]") {
	WorkerFixture fixture;
	auto &coordinator = fixture.cluster.Coordinator();
	Connection client(fixture.cluster.Instance(0));
	auto result = fixture.StartEndlessQuery(client);
	fixture.cluster.Close(2);
	REQUIRE(fixture.ActiveQueries(2) == "1");
	REQUIRE(result->Fetch());
	result.reset();
	Run(client, "SELECT 1");

	// The thread that served the query closes the database when it ends. Wait until the Worker listener is fully
	// gone (build_id IS NULL), not merely replying "the Worker is stopping" while draining.
	fixture.WaitUntil([&]() {
		return GetText(coordinator,
		               "SELECT count(*) FROM duckskein_workers() WHERE NOT available AND build_id IS NULL") == "1";
	});
	REQUIRE(GetText(coordinator, "SELECT count(*) FROM duckskein_workers() WHERE available") == "2");
	REQUIRE(GetText(coordinator, "SELECT problem IS NOT NULL AND build_id IS NULL FROM duckskein_workers() "
	                             "WHERE NOT available") == "true");
	fixture.CheckCluster();
}

TEST_CASE("A database can close as soon as its Worker has started (DSK-CLUSTER-016)", "[workers]") {
	const auto start_and_close = []() {
		DBConfig config;
		config.SetOptionByName("threads", Value::UBIGINT(1));
		DuckDB db(nullptr, &config);
		db.LoadStaticExtension<DuckskeinExtension>();
		const auto result = Connection(db).Query("CALL duckskein_start_worker('127.0.0.1:0')");
		if (result->HasError()) {
			result->ThrowError();
		}
	};
	// More threads than cores, so that some Workers are still starting when their database closes
	vector<std::future<void>> users;
	for (idx_t user = 0; user < 32; user++) {
		users.push_back(std::async(std::launch::async, [&]() {
			for (idx_t i = 0; i < 5; i++) {
				start_and_close();
			}
		}));
	}
	for (auto &user : users) {
		REQUIRE_NOTHROW(user.get());
	}
}

TEST_CASE("A Worker that stops ends its queries (DSK-CLUSTER-005)", "[workers]") {
	WorkerFixture fixture;
	Connection client(fixture.cluster.Instance(0));
	Connection stopping(fixture.cluster.Instance(1));
	auto result = fixture.StartEndlessQuery(client);
	REQUIRE(GetText(stopping, "CALL duckskein_stop_worker(1)") == "true");
	REQUIRE_THAT(DrainResult(*result), Contains("DuckSkein WORKER_LOST"));
	result.reset();
	REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM duckskein_workers() WHERE available") == "2");
	fixture.CheckCluster();

	SECTION("The Coordinator is a Worker as well") {
		REQUIRE(GetText(fixture.cluster.Coordinator(), "CALL duckskein_stop_worker(1000)") == "true");
		REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM duckskein_workers() WHERE available") ==
		        "1");
		fixture.CheckCluster();
	}
	SECTION("Without any Worker") {
		fixture.cluster.Close(2);
		Run(fixture.cluster.Coordinator(), "CALL duckskein_stop_worker()");
		// Worker 2 closes its database once its last connection thread drops its reference.
		fixture.WaitUntil([&]() {
			return GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM duckskein_workers() WHERE available") ==
			       "0";
		});
		REQUIRE_THAT(fixture.cluster.FailDistributed("SELECT sum(i) FROM source"),
		             Contains("DuckSkein NO_AVAILABLE_WORKERS"));
		Run(fixture.cluster.Coordinator(), "SET duckskein_execution = 'on'");
		REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT sum(i) FROM source") == "74985000");
	}
}

TEST_CASE("A Worker outlives the Coordinator that uses it (DSK-FAIL-006)", "[workers]") {
	WorkerFixture fixture(2);
	auto &remote = fixture.cluster.Instance(1);
	Connection client(remote);
	Run(client, "CALL duckskein_create_cluster('back')");
	Run(client, "CALL duckskein_add_worker('back', '" + fixture.cluster.Endpoint(0) + "')");
	Run(client, "CREATE VIEW source AS FROM '" + fixture.directory.Path("*.parquet") + "'");
	auto result = fixture.StartEndlessQuery(client);
	REQUIRE(fixture.ActiveQueries(0) == "1");
	fixture.cluster.Close(1);
	// The connection keeps the database open.
	REQUIRE(result->Fetch());
	result.reset();
	Run(client, "SELECT 1");
	REQUIRE(fixture.ActiveQueries(0) == "0");
}

TEST_CASE("A Worker that stops gives its queries time to end (DSK-CLUSTER-005)", "[workers]") {
	WorkerFixture fixture;
	auto &observer = fixture.cluster.Coordinator();
	Connection client(fixture.cluster.Instance(0));
	auto result = fixture.StartEndlessQuery(client);
	// says nothing, and does not keep the Worker from stopping
	ManualCoordinator silent(fixture.cluster.Endpoint(1));

	Connection stopping(fixture.cluster.Instance(1));
	auto stopped =
	    std::async(std::launch::async, [&]() { return stopping.Query("CALL duckskein_stop_worker(60000)"); });
	const auto problem =
	    "SELECT problem FROM duckskein_workers() WHERE endpoint = '" + fixture.cluster.Endpoint(1) + "'";
	fixture.WaitUntil([&]() { return GetText(observer, problem) == "it is stopping"; });
	ManualCoordinator late(fixture.cluster.Endpoint(1));
	late.Send(MessageType::START_QUERY, late.Encode(late.StartMessage({fixture.cluster.Endpoint(1)})));
	REQUIRE_THAT(late.WaitForError(), Contains("WORKER_UNAVAILABLE") && Contains("it is stopping"));

	SECTION("They end") {
		REQUIRE(result->Fetch());
		result.reset();
		Run(client, "SELECT 1");
		REQUIRE(Rows(*stopped.get()) == vector<string> {"true"});
		REQUIRE(silent.HangsUp());
	}
	SECTION("One of two users does not wait for them") {
		Connection impatient(fixture.cluster.Instance(1));
		impatient.Interrupt();
		REQUIRE_THROWS_WITH(ClusterManager::Get(*impatient.context->db)->StopWorker(*impatient.context, 60000),
		                    Contains("Interrupted"));
		REQUIRE(GetText(observer, problem) == "it is stopping");
		REQUIRE(result->Fetch());
		result.reset();
		Run(client, "SELECT 1");
		REQUIRE(Rows(*stopped.get()) == vector<string> {"true"});
	}
	SECTION("The user does not wait for them") {
		stopping.Interrupt();
		REQUIRE_THAT(stopped.get()->GetError(), Contains("Interrupted"));
		// The Worker goes on.
		REQUIRE(GetText(observer, problem) == "NULL");
		REQUIRE(result->Fetch());
		result.reset();
		fixture.CheckCluster();
	}
}

TEST_CASE("A Worker whose database is not valid any more gets no queries (DSK-CLUSTER-004)", "[workers]") {
	WorkerFixture fixture;
	ValidChecker::Invalidate(*fixture.cluster.Instance(1).instance, "a fatal error");
	const auto problem =
	    "SELECT problem FROM duckskein_workers() WHERE endpoint = '" + fixture.cluster.Endpoint(1) + "'";
	REQUIRE_THAT(GetText(fixture.cluster.Coordinator(), problem), Contains("a fatal error"));
	fixture.CheckCluster();
}

TEST_CASE("The time limit of a statement stops the Workers (DSK-FAIL-005)", "[workers]") {
	WorkerFixture fixture;
	Run(fixture.cluster.Coordinator(), "SET max_execution_time = 100");
	// All the work is on the Workers.
	const auto error = fixture.cluster.FailDistributed(
	    "SELECT sum(hash(i, u, v)) FROM source, unnest(range(100000)) t(u), unnest(range(1000)) s(v)");
	REQUIRE_THAT(error, Contains("Query exceeded maximum execution time"));
	// NULL means that there is no limit, too.
	Run(fixture.cluster.Coordinator(), "SET max_execution_time = NULL");
	fixture.cluster.RunDistributed("SELECT count(*) FROM source");
	Run(fixture.cluster.Coordinator(), "SET max_execution_time = 0");
	fixture.CheckCluster();
}

TEST_CASE("A database without external access has no cluster", "[workers]") {
	WorkerFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	const string sql = "SELECT count(*) FROM source";
	const auto rows = GetText(connection, sql);
	Run(connection, "SET allowed_directories = ['" + fixture.directory.Path() + "']");
	Run(connection, "SET enable_external_access = false");
	REQUIRE_THAT(GetError(connection, "FROM duckskein_workers()"), Contains("Permission Error"));
	REQUIRE_THAT(GetError(connection, "CALL duckskein_add_worker('test', '127.0.0.1:1')"),
	             Contains("Permission Error"));

	// A statement can still read files that are allowed, but only locally.
	REQUIRE(GetText(connection, sql) == rows);
	REQUIRE_THAT(fixture.cluster.FailDistributed(sql), Contains("NO_DISTRIBUTED_PLAN"));
}

TEST_CASE("A Worker refuses messages that it does not understand (DSK-IR-009)", "[workers]") {
	TestCluster cluster(1);
	const auto endpoint = cluster.Endpoint(0);
	const auto ask = [&](MessageType type, const string &payload) {
		ManualCoordinator coordinator(endpoint);
		coordinator.Send(type, payload);
		return coordinator.WaitForError();
	};

	auto start = ManualCoordinator::StartMessage({endpoint});
	const auto complete = ManualCoordinator::Encode(start);
	REQUIRE_THAT(ask(MessageType::START_QUERY, "nonsense"), Contains("MALFORMED_MESSAGE"));
	REQUIRE_THAT(ask(MessageType::START_QUERY, complete + "more"), Contains("MALFORMED_MESSAGE"));
	for (idx_t size = 0; size < complete.size(); size++) {
		REQUIRE_THAT(ask(MessageType::START_QUERY, complete.substr(0, size)), Contains("MALFORMED_MESSAGE"));
	}
	start.build_id = "another build";
	REQUIRE_THAT(ask(MessageType::START_QUERY, ManualCoordinator::Encode(start)), Contains("BUILD_MISMATCH"));

	// It hangs up on whatever does not begin a conversation.
	REQUIRE(ask(MessageType::JOIN_QUERY, "nonsense").empty());
	REQUIRE(ask(MessageType::JOIN_QUERY, ManualCoordinator::Encode(JoinQueryMessage())).empty());
	REQUIRE(ask(MessageType::QUERY_READY, "").empty());
	REQUIRE(ask(static_cast<MessageType>(999), "").empty());
	REQUIRE(GetText(cluster.Coordinator(), "SELECT active_queries FROM duckskein_workers()") == "0");
}

TEST_CASE("A Worker reports what goes wrong while it prepares a query (DSK-START-009, DSK-START-012)", "[workers]") {
	TestCluster cluster(1);
	const auto endpoint = cluster.Endpoint(0);
	ManualCoordinator coordinator(endpoint);

	SECTION("It has the query already") {
		const auto start = ManualCoordinator::Encode(ManualCoordinator::StartMessage({endpoint}));
		coordinator.Send(MessageType::START_QUERY, start);
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_READY));
		ManualCoordinator second(endpoint);
		second.Send(MessageType::START_QUERY, start);
		REQUIRE_THAT(second.WaitForError(), Contains("DUPLICATE_QUERY") && Contains(endpoint));
	}
	SECTION("It cannot connect to another Worker") {
		string closed_endpoint;
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			closed_endpoint = listener.BoundEndpoint().ToString();
		}
		auto start = ManualCoordinator::StartMessage({endpoint, closed_endpoint});
		Exchange exchange;
		exchange.kind = ExchangeKind::REPARTITION;
		exchange.types = {LogicalType::BIGINT};
		exchange.producers = {0, 1};
		exchange.consumers = {0, 1};
		start.exchanges.push_back(std::move(exchange));
		coordinator.Send(MessageType::START_QUERY, coordinator.Encode(start));
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_READY));
		coordinator.Send(MessageType::RUN_QUERY, "");
		REQUIRE_THAT(coordinator.WaitForError(), Contains(closed_endpoint));
	}
	SECTION("The query is cancelled just before it would run") {
		auto start = ManualCoordinator::StartMessage({endpoint, "127.0.0.1:1"});
		Exchange exchange;
		exchange.kind = ExchangeKind::REPARTITION;
		exchange.types = {LogicalType::BIGINT};
		exchange.producers = {0, 1};
		exchange.consumers = {0, 1};
		start.exchanges.push_back(std::move(exchange));
		{
			ManualCoordinator cancelled(endpoint);
			cancelled.Send(MessageType::START_QUERY, cancelled.Encode(start));
			REQUIRE(cancelled.WaitFor(MessageType::QUERY_READY));
			cancelled.Send(MessageType::STOP_QUERY, cancelled.Encode(StopQueryMessage()));
			// The thread that cancels a statement can overtake the one that starts it.
			cancelled.Send(MessageType::RUN_QUERY, "");
			REQUIRE(cancelled.WaitFor(MessageType::QUERY_STOPPED));
		}
		// waits for the end of the query
		REQUIRE(GetText(cluster.Coordinator(), "CALL duckskein_stop_worker(60000)") == "true");
	}
	SECTION("The Coordinator sends rows that it does not expect") {
		coordinator.Send(MessageType::START_QUERY,
		                 ManualCoordinator::Encode(ManualCoordinator::StartMessage({endpoint})));
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_READY));
		coordinator.Send(MessageType::EXCHANGE_ROWS, string(8, '\0'));
		REQUIRE_THAT(coordinator.WaitForError(), Contains("UNEXPECTED_MESSAGE"));
		coordinator.Send(MessageType::STOP_QUERY, coordinator.Encode(StopQueryMessage()));
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_STOPPED));
	}
	SECTION("It has no memory for rows of the Coordinator") {
		coordinator.Send(MessageType::START_QUERY,
		                 ManualCoordinator::Encode(ManualCoordinator::StartMessage({endpoint})));
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_READY));
		Run(cluster.Coordinator(), "SET memory_limit = '100KB'");
		coordinator.Send(MessageType::EXCHANGE_ROWS, string(200000, '\0'));
		REQUIRE_THAT(coordinator.WaitForError(), Contains("Out of Memory"));
		// Otherwise the Coordinator would think that it has lost the Worker.
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_STOPPED));
		REQUIRE(coordinator.HangsUp());
	}
	SECTION("Other Workers see no broken connection before the Coordinator knows about the error") {
		TcpListener peer(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto start = ManualCoordinator::StartMessage({endpoint, peer.BoundEndpoint().ToString()});
		Exchange exchange;
		exchange.kind = ExchangeKind::REPARTITION;
		exchange.types = {LogicalType::BIGINT};
		exchange.producers = {0, 1};
		exchange.consumers = {0, 1};
		start.exchanges.push_back(std::move(exchange));
		coordinator.Send(MessageType::START_QUERY, coordinator.Encode(start));
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_READY));
		coordinator.Send(MessageType::RUN_QUERY, "");
		const auto link = peer.Accept();
		Frame frame;
		REQUIRE(link->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS));
		REQUIRE(static_cast<MessageType>(frame.type) == MessageType::JOIN_QUERY);

		coordinator.Send(MessageType::EXCHANGE_ROWS, "");
		REQUIRE_THAT(coordinator.WaitForError(), Contains("MALFORMED_ROWS"));
		REQUIRE_THROWS_WITH(link->ReadFrame(Allocator::DefaultAllocator(), frame, 100), Contains("no progress"));
		coordinator.Send(MessageType::STOP_QUERY, coordinator.Encode(StopQueryMessage()));
		REQUIRE(coordinator.WaitFor(MessageType::QUERY_STOPPED));
		REQUIRE(!link->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS));
	}
	SECTION("Its plan is damaged") {
		auto start = ManualCoordinator::StartMessage({endpoint});
		Exchange exchange;
		exchange.types = {LogicalType::BIGINT};
		exchange.producers = {0};
		exchange.consumers = {1};
		start.exchanges.push_back(std::move(exchange));
		StageTask task;
		task.plan = "nonsense";
		start.tasks.push_back(std::move(task));
		start.session = SessionSemanticsManifest::CaptureFromContext(*cluster.Coordinator().context);
		coordinator.Send(MessageType::START_QUERY, coordinator.Encode(start));
		REQUIRE_THAT(coordinator.WaitForError(), Contains("Serialization"));
	}
}

TEST_CASE("Queries do not disturb each other (DSK-EXCHANGE-012, DSK-EXCHANGE-013)", "[workers]") {
	WorkerFixture fixture;
	SECTION("One of them fails") {
		Connection first(fixture.cluster.Instance(0));
		Connection second(fixture.cluster.Instance(0));
		auto endless = fixture.StartEndlessQuery(first);
		Run(second, "SET duckskein_execution = 'force'");
		REQUIRE_THAT(GetError(second, "SELECT sum(('x' || i)::INTEGER) FROM source"), Contains("Could not convert"));
		REQUIRE(fixture.ActiveQueries(1) == "1");
		REQUIRE(endless->Fetch());
		fixture.CheckCluster();
		REQUIRE(endless->Fetch());
	}
	SECTION("Many at the same time") {
		const string sql = "SELECT count(*), sum(a.i) FROM source a JOIN (SELECT DISTINCT i FROM source) b USING (i)";
		vector<std::future<vector<string>>> clients;
		for (idx_t client = 0; client < 16; client++) {
			clients.push_back(std::async(std::launch::async, [&]() {
				Connection connection(fixture.cluster.Instance(0));
				vector<string> rows;
				for (idx_t round = 0; round < 3; round++) {
					connection.Query("SET duckskein_execution = 'force'");
					auto result = connection.Query(sql);
					rows.push_back(result->HasError() ? result->GetError() : Rows(*result)[0]);
				}
				return rows;
			}));
		}
		for (auto &client : clients) {
			REQUIRE(client.get() == vector<string>(3, "30000 | 74985000"));
		}
	}
	fixture.WaitForNoActiveQueries();
}

TEST_CASE("Queries return all memory (DSK-EXCHANGE-004)", "[workers]") {
	WorkerFixture fixture;
	const string spool = GENERATE("", "spool");
	if (!spool.empty()) {
		Run(fixture.cluster.Coordinator(), "SET duckskein_exchange_mode = 'object_store'");
		Run(fixture.cluster.Coordinator(),
		    "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path(spool) + "'");
	}
	const auto memory = [&](idx_t worker) {
		Connection connection(fixture.cluster.Instance(worker));
		return GetText(connection, "SELECT sum(memory_usage_bytes) FROM duckdb_memory() WHERE tag = 'ALLOCATOR'");
	};
	const auto run = [&]() {
		fixture.cluster.Compare("SELECT a.i, count(*), max(repeat('x', 1000) || b.i) FROM source a "
		                        "JOIN (SELECT DISTINCT i FROM source) b USING (i) GROUP BY a.i");
		fixture.cluster.FailDistributed("SELECT sum(('x' || i)::INTEGER) FROM source");
	};
	run();
	vector<string> before;
	for (idx_t worker = 0; worker < 3; worker++) {
		before.push_back(memory(worker));
	}
	for (idx_t round = 0; round < 3; round++) {
		run();
	}
	for (idx_t worker = 0; worker < 3; worker++) {
		REQUIRE(memory(worker) == before[worker]);
	}
}

TEST_CASE("A stage that waits for a runtime filter can be stopped (DSK-FILTER-004, DSK-FILTER-011)", "[workers]") {
	WorkerFixture fixture;
	BuildRunningLatch latch(3);
	for (idx_t worker = 0; worker < 3; worker++) {
		ExtensionLoader loader(*fixture.cluster.Instance(worker).instance, "test_workers");
		loader.RegisterFunction(ScalarFunction("test_signal_build_running", {LogicalType::BIGINT}, LogicalType::BOOLEAN,
		                                       BuildRunningLatch::Signal));
		loader.RegisterFunction(ScalarFunction("test_signal_probe_ran", {LogicalType::BIGINT}, LogicalType::BOOLEAN,
		                                       BuildRunningLatch::SignalProbe));
	}
	auto &observer = fixture.cluster.Coordinator();
	Connection client(fixture.cluster.Instance(0));
	Run(client, "SET duckskein_execution = 'force'");
	Run(client, "SET duckskein_query_retry_count = 0");
	// The probe side aggregates in its own stage (which waits for the runtime filter of `b`), while `b` first
	// repartitions `d` across all Workers before signaling `test_signal_build_running` and entering a slow 3-way join.
	const string sql =
	    "SELECT count(*) FROM (SELECT i, count(*) AS c FROM source WHERE test_signal_probe_ran(i) GROUP BY i) p JOIN ("
	    "SELECT d.i FROM (SELECT i FROM source WHERE i % 10 = 3 GROUP BY i "
	    "HAVING test_signal_build_running(count(*))) d "
	    "JOIN source b1 ON (d.i // 10) % 4 = b1.i % 4 "
	    "JOIN source b2 ON (d.i // 10) % 4 = b2.i % 4 "
	    "GROUP BY d.i HAVING sum(hash(d.i, b1.i, b2.i)) > 0) b USING (i)";
	const auto explained = Rows(*Run(client, "EXPLAIN " + sql))[0];
	REQUIRE_THAT(explained, Contains("test_signal_probe_ran"));
	BackgroundQuery joined(client, sql);
	REQUIRE(latch.WaitForAll(joined, std::chrono::seconds(30)));
	REQUIRE(GetText(observer, "SELECT count(*) FROM duckskein_workers() WHERE active_queries = 1") == "3");
	// Stage 0 must still be blocked in WaitForStart waiting for Runtime Filter 0 and have scanned zero rows.
	REQUIRE_FALSE(latch.ProbeRan());
	string expected;
	SECTION("By the user") {
		client.Interrupt();
		expected = "Interrupted";
	}
	SECTION("Because a Worker is lost") {
		Connection remote(fixture.cluster.Instance(2));
		Run(remote, "CALL duckskein_stop_worker()");
		expected = "WORKER_LOST";
	}
	REQUIRE_THAT(joined.WaitForError(), Contains(expected));
	fixture.WaitForNoActiveQueries();
	fixture.CheckCluster();
}

TEST_CASE("A Worker can start again on the same endpoint (DSK-CLUSTER-005, DSK-CLUSTER-012)", "[workers]") {
	WorkerFixture fixture;
	Connection remote(fixture.cluster.Instance(1));
	const auto &endpoint = fixture.cluster.Endpoint(1);
	const string available = "SELECT available FROM duckskein_workers() WHERE endpoint = '" + endpoint + "'";
	REQUIRE(GetText(remote, "CALL duckskein_stop_worker()") == "true");
	REQUIRE(GetText(remote, "CALL duckskein_stop_worker()") == "false");
	REQUIRE(GetText(fixture.cluster.Coordinator(), available) == "false");
	REQUIRE(GetText(remote, "CALL duckskein_start_worker('" + endpoint + "')") == endpoint);
	REQUIRE(GetText(fixture.cluster.Coordinator(), available) == "true");
	fixture.CheckCluster();
	Run(fixture.cluster.Coordinator(), "SET duckskein_execution = 'force'");
	REQUIRE_THAT(Rows(*Run(fixture.cluster.Coordinator(), "EXPLAIN SELECT i FROM source"))[0], Contains("3"));
}

TEST_CASE("Clusters belong to one database (DSK-CLUSTER-003, DSK-CLUSTER-015)", "[workers]") {
	TestCluster cluster(2);
	Connection remote(cluster.Instance(1));
	REQUIRE(GetText(remote, "SELECT count(*) FROM duckskein_clusters()") == "0");
	const auto port = cluster.Endpoint(1).substr(cluster.Endpoint(1).rfind(':'));
	REQUIRE_THAT(GetError(cluster.Coordinator(), "CALL duckskein_add_worker('test', '[::ffff:127.0.0.1]" + port + "')"),
	             Contains("WORKER_ALREADY_EXISTS"));

	// Both add each other at the same time.
	Run(remote, "CALL duckskein_create_cluster('test')");
	Run(cluster.Coordinator(), "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(1) + "')");
	const auto add = [&](idx_t from, idx_t to) {
		return std::async(std::launch::async, [&cluster, from, to]() {
			Connection connection(cluster.Instance(from));
			return connection.Query("CALL duckskein_add_worker('test', '" + cluster.Endpoint(to) + "')");
		});
	};
	auto there = add(0, 1);
	auto back = add(1, 0);
	REQUIRE(!there.get()->HasError());
	REQUIRE(!back.get()->HasError());
	for (idx_t node = 0; node < 2; node++) {
		Connection connection(cluster.Instance(node));
		REQUIRE(GetText(connection, "SELECT count(*) FROM duckskein_workers() WHERE available") == "2");
	}
}

TEST_CASE("Several connections change one cluster at once (DSK-CLUSTER-006)", "[workers]") {
	TestCluster cluster(2);
	Run(cluster.Coordinator(), "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(1) + "')");
	const auto run_everywhere = [&](const string &sql) {
		vector<std::future<string>> clients;
		for (idx_t client = 0; client < 8; client++) {
			clients.push_back(std::async(std::launch::async, [&]() {
				Connection connection(cluster.Instance(0));
				const auto result = connection.Query(sql);
				return result->HasError() ? result->GetError() : string();
			}));
		}
		vector<string> errors;
		for (auto &client : clients) {
			auto error = client.get();
			if (!error.empty()) {
				errors.push_back(std::move(error));
			}
		}
		return errors;
	};

	// One of them succeeds.
	auto errors = run_everywhere("CALL duckskein_add_worker('test', '" + cluster.Endpoint(1) + "')");
	REQUIRE(errors.size() == 7);
	for (const auto &error : errors) {
		REQUIRE_THAT(error, Contains("WORKER_ALREADY_EXISTS"));
	}
	REQUIRE(GetText(cluster.Coordinator(), "SELECT count(*) FROM duckskein_workers() WHERE available") == "2");

	errors = run_everywhere("CALL duckskein_drop_cluster('test')");
	REQUIRE(errors.size() == 7);
	for (const auto &error : errors) {
		REQUIRE_THAT(error, Contains("CLUSTER_NOT_FOUND"));
	}
}

TEST_CASE("Two Coordinators share a Worker (DSK-CLUSTER-010)", "[workers]") {
	QueryFixture fixture;
	auto &cluster = fixture.cluster;
	// The clusters of both have the same name, and Worker 2 is in both.
	Connection second(cluster.Instance(1));
	Run(second, "CALL duckskein_create_cluster('test')");
	Run(second, "CALL duckskein_add_worker('test', '" + cluster.Endpoint(2) + "')");
	Run(second, "SET duckskein_execution = 'force'");
	const auto sum = "SELECT sum(i) FROM read_parquet(" + fixture.Files("fact") + ")";
	const auto expected = Rows(*cluster.RunDistributed(sum));

	std::promise<void> start;
	const auto started = start.get_future().share();
	const auto repeat = [&](Connection &connection) {
		return std::async(std::launch::async, [&]() {
			started.wait();
			for (idx_t i = 0; i < 10; i++) {
				if (Rows(*connection.Query(sum)) != expected) {
					return false;
				}
			}
			return true;
		});
	};
	auto first_results = repeat(cluster.Coordinator());
	auto second_results = repeat(second);
	start.set_value();
	REQUIRE(first_results.get());
	REQUIRE(second_results.get());

	Run(second, "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(2) + "')");
	REQUIRE(GetText(second, "SELECT count(*) FROM duckskein_workers()") == "1");
	REQUIRE(GetText(cluster.Coordinator(), "SELECT count(*) FROM duckskein_workers() WHERE available") == "3");
	REQUIRE(Rows(*cluster.RunDistributed(sum)) == expected);
}

TEST_CASE("Connections that say nothing do not use up a Worker (DSK-CLUSTER-018)", "[workers]") {
	DuckDB db(nullptr);
	SECTION("Only some may wait at the same time") {
		WorkerServer server(*db.instance, Endpoint::Parse("127.0.0.1:0"), /*max_waiting_connections=*/2);
		const auto endpoint = server.BoundEndpoint().ToString();
		// Whoever takes part in a query does not count.
		vector<unique_ptr<ManualCoordinator>> queries;
		for (idx_t i = 0; i < 4; i++) {
			queries.push_back(make_uniq<ManualCoordinator>(endpoint));
			auto start = ManualCoordinator::StartMessage({endpoint});
			start.query_id = std::to_string(i);
			queries.back()->Send(MessageType::START_QUERY, ManualCoordinator::Encode(start));
			REQUIRE(queries.back()->WaitFor(MessageType::QUERY_READY));
		}
		ManualCoordinator first(endpoint);
		{
			ManualCoordinator second(endpoint);
			ManualCoordinator third(endpoint);
			REQUIRE(third.HangsUp());
			// The others are still welcome.
			second.Send(MessageType::HELLO, "");
			REQUIRE(second.WaitFor(MessageType::HELLO_REPLY));
		}
		ManualCoordinator fourth(endpoint);
		fourth.Send(MessageType::HELLO, "");
		REQUIRE(fourth.WaitFor(MessageType::HELLO_REPLY));
		first.Send(MessageType::HELLO, "");
		REQUIRE(first.WaitFor(MessageType::HELLO_REPLY));
	}
	SECTION("They are closed after a while") {
		WorkerServer server(*db.instance, Endpoint::Parse("127.0.0.1:0"), WorkerServer::MAX_WAITING_CONNECTIONS,
		                    /*first_message_timeout_ms=*/50);
		ManualCoordinator silent(server.BoundEndpoint().ToString());
		REQUIRE(silent.HangsUp());
	}
}

TEST_CASE("Only the Worker that is lost is left out of the next queries (DSK-CLUSTER-011, DSK-FAIL-008)", "[workers]") {
	WorkerFixture fixture;
	auto &coordinator = fixture.cluster.Coordinator();
	const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);
	const auto available_workers = [&]() {
		return manager->FindAvailableWorkers(manager->GetCluster(""));
	};
	fixture.CheckCluster();
	const auto all_workers = available_workers();
	REQUIRE(all_workers.size() == 3);

	SECTION("The own Worker of the Coordinator has stopped") {
		REQUIRE(GetText(coordinator, "CALL duckskein_stop_worker()") == "true");
		fixture.CheckCluster();
		REQUIRE(available_workers() == vector<string> {all_workers[1], all_workers[2]});
	}
	SECTION("Another Worker has stopped before a query") {
		Connection remote(fixture.cluster.Instance(1));
		REQUIRE(GetText(remote, "CALL duckskein_stop_worker()") == "true");
		// The last reply of a Worker counts for some time. If that is not over yet, this query fails, but no other one.
		Run(coordinator, "SET duckskein_execution = 'force'");
		const auto result = coordinator.Query("SELECT sum(i) FROM source");
		REQUIRE((!result->HasError() || StringUtil::Contains(result->GetError(), "WORKER_UNAVAILABLE")));
		REQUIRE(available_workers() == vector<string> {all_workers[0], all_workers[2]});
		fixture.CheckCluster();
	}
	SECTION("Another Worker stops during a query") {
		Connection client(fixture.cluster.Instance(0));
		auto result = fixture.StartEndlessQuery(client);
		Connection remote(fixture.cluster.Instance(1));
		REQUIRE(GetText(remote, "CALL duckskein_stop_worker()") == "true");
		REQUIRE_THAT(DrainResult(*result), Contains("WORKER_LOST"));
		result.reset();
		REQUIRE(available_workers() == vector<string> {all_workers[0], all_workers[2]});
		fixture.CheckCluster();
	}
	SECTION("A Worker reports that it has lost another one") {
		ImitatedWorker reporter([](TcpStream &stream, uint64_t sid) {
			WriteMessage(stream, MessageType::QUERY_FAILED,
			             QueryFailedMessage {MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "", "a peer")}, sid);
		});
		Run(coordinator, "CALL duckskein_add_worker('test', '" + reporter.Endpoint() + "')");
		Run(coordinator, "SET duckskein_query_retry_count = 0");
		REQUIRE_THAT(fixture.cluster.FailDistributed("SELECT sum(i) FROM source"), Contains("WORKER_LOST: a peer"));
		REQUIRE(available_workers().size() == 4);
		Run(coordinator, "CALL duckskein_remove_worker('test', '" + reporter.Endpoint() + "')");
		fixture.CheckCluster();
	}
	SECTION("A Worker sends what the Coordinator cannot handle") {
		const auto target_dir = fixture.directory.Path("copy");
		const auto file = target_dir + "/copied.parquet";
		const auto outside_file = fixture.directory.Path("outside.parquet");
		std::filesystem::create_directories(target_dir);
		ImitatedWorker sender([&](TcpStream &stream, uint64_t sid) {
			stream.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), nullptr, 0, Link::DEFAULT_TIMEOUT_MS,
			                  sid);
			WriteMessage(stream, MessageType::FILE_CREATED, FileCreatedMessage {file}, sid);
			WriteMessage(stream, MessageType::FILE_CREATED, FileCreatedMessage {outside_file}, sid);
		});
		Run(coordinator, "COPY (SELECT 1) TO '" + file + "'");
		Run(coordinator, "COPY (SELECT 1) TO '" + outside_file + "'");
		Run(coordinator, "CALL duckskein_add_worker('test', '" + sender.Endpoint() + "')");
		REQUIRE_THAT(fixture.cluster.FailDistributed("COPY (FROM source) TO '" + target_dir +
		                                             "' (FORMAT parquet, PER_THREAD_OUTPUT, APPEND, "
		                                             "FILENAME_PATTERN 'copied_{uuid}')"),
		             Contains("MALFORMED_ROWS"));
		// The Coordinator still hears of the files of the statement inside the target directory and deletes them,
		// while refusing to delete paths outside the COPY target directory.
		REQUIRE(Rows(*coordinator.Query("FROM glob('" + file + "')")).empty());
		REQUIRE(Rows(*coordinator.Query("FROM glob('" + outside_file + "')")).size() == 1);
		REQUIRE(available_workers().size() == 4);
	}
}

TEST_CASE("A forced stop finishes a draining Worker before returning and rejects new clusters (DSK-CLUSTER-016)",
          "[workers]") {
	WorkerFixture fixture;
	auto &worker_db = fixture.cluster.Instance(1);
	const auto endpoint = fixture.cluster.Endpoint(1);
	Connection client(fixture.cluster.Instance(0));
	auto result = fixture.StartEndlessQuery(client);
	REQUIRE(fixture.ActiveQueries(1) == "1");

	Connection drainer(worker_db);
	BackgroundQuery draining(drainer, "CALL duckskein_stop_worker(60000)");
	Connection observer(worker_db);
	// Wait until the Worker enters draining state so duckskein_create_cluster and forced stop race with it.
	fixture.WaitUntil(
	    [&]() {
		    return StringUtil::Contains(
		        GetText(fixture.cluster.Coordinator(),
		                "SELECT problem FROM duckskein_workers() WHERE endpoint = '" + endpoint + "'"),
		        "stopping");
	    },
	    std::chrono::seconds(10));
	REQUIRE_THAT(GetError(observer, "CALL duckskein_create_cluster('while_stopping')"),
	             Contains("WORKER_UNAVAILABLE") && Contains("stopping"));

	// A second connection forces an immediate stop: the running query aborts, the port closes, and restarting on the
	// exact same endpoint immediately succeeds.
	REQUIRE(GetText(observer, "CALL duckskein_stop_worker(0)") == "true");
	REQUIRE_THAT(DrainResult(*result), Contains("WORKER_LOST"));
	result.reset();
	REQUIRE(GetText(observer, "CALL duckskein_stop_worker(0)") == "false");
	REQUIRE(GetText(observer, "CALL duckskein_start_worker('" + endpoint + "')") == endpoint);
	REQUIRE(draining.EndsWithin(std::chrono::seconds(5)));
	REQUIRE(draining.WaitForError().empty());

	// Stop() must release the listening socket before returning so the exact endpoint can be rebound immediately even
	// while the stopped WorkerServer instance is still alive (e.g. held by another draining thread).
	DuckDB standalone_db(nullptr);
	WorkerServer first(*standalone_db.instance, Endpoint::Parse("127.0.0.1:0"));
	const auto bound = first.BoundEndpoint();
	first.Stop();
	REQUIRE_NOTHROW(WorkerServer(*standalone_db.instance, bound));
}
