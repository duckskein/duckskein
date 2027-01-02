#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/materialized_exchange.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/execution/coordinator_stage.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein_extension.hpp"

#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <thread>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

using ResultStream = QueryResultStream<ChunkFormat>;

class OpsFixture {
public:
	explicit OpsFixture(idx_t workers = 3, const TransportSettings &transport = {}) : cluster(workers, 2, transport) {
		for (idx_t file = 0; file < 6; file++) {
			Run(cluster.Coordinator(),
			    StringUtil::Format("COPY (SELECT range AS i, range %% 17 AS k FROM range(%d * 5000, %d * 5000 + 5000)) "
			                       "TO '%s'",
			                       file, file, directory.Path(StringUtil::Format("fact_%d.parquet", file))));
		}
		for (idx_t file = 0; file < 3; file++) {
			Run(cluster.Coordinator(),
			    StringUtil::Format("COPY (SELECT range AS i, range %% 1000 AS k, 'v' || range AS label FROM range(%d * "
			                       "34000, %d * 34000 + 34000)) "
			                       "TO '%s'",
			                       file, file, directory.Path(StringUtil::Format("dim_%d.parquet", file))));
		}
		Run(cluster.Coordinator(), "CREATE VIEW fact AS FROM '" + directory.Path("fact_*.parquet") + "'");
		Run(cluster.Coordinator(), "CREATE VIEW dim AS FROM '" + directory.Path("dim_*.parquet") + "'");
		Run(cluster.Coordinator(), "SET duckskein_exchange_credit_bytes = 1048576");
	}

	unique_ptr<ResultStream> StartEndlessQuery(Connection &connection) {
		Run(connection, "SET duckskein_execution = 'force'");
		auto result = make_uniq<ResultStream>(
		    connection.Submit("SELECT repeat('x', 1000) || u FROM fact, unnest(range(1000)) t(u)"));
		REQUIRE(result->Fetch());
		return result;
	}

	string ActiveQueries(idx_t worker) {
		return GetText(cluster.Coordinator(), "SELECT active_queries FROM duckskein_workers() WHERE endpoint = '" +
		                                          cluster.Endpoint(worker) + "'");
	}

	TestCluster cluster;
	TestDirectory directory;
};

struct MetricValue {
	string type;
	uint64_t value = 0;
};

std::map<string, MetricValue> ReadMetrics(DatabaseInstance &db) {
	std::map<string, MetricValue> metrics;
	for (const auto &entry : MetricsRegistry::Get(db)->Snapshot(db)) {
		metrics[entry.name] = {entry.type, entry.value};
	}
	return metrics;
}

std::map<string, MetricValue> ReadMetrics(Connection &connection) {
	auto result = Run(connection, "SELECT metric_name, metric_type, value FROM duckskein_metrics()");
	REQUIRE(result->GetNames() == vector<Identifier> {"metric_name", "metric_type", "value"});
	std::map<string, MetricValue> metrics;
	string previous_name;
	for (const auto &row : *result) {
		const auto name = row.GetBaseValue(0).ToString();
		const auto type = row.GetBaseValue(1).ToString();
		const auto value = row.GetBaseValue(2).GetValue<uint64_t>();
		// Results must already be sorted alphabetically by metric_name.
		REQUIRE(name > previous_name);
		previous_name = name;
		REQUIRE((type == "counter" || type == "gauge"));
		metrics[name] = {type, value};
	}
	return metrics;
}

string GetError(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	INFO(sql);
	REQUIRE(result->HasError());
	return result->GetError();
}

void WriteTextFile(const string &path, const string &content) {
	std::ofstream out(path, std::ios::binary | std::ios::trunc);
	REQUIRE(out.good());
	out << content;
	out.close();
	REQUIRE(out.good());
}

class ScopedEnvVar {
public:
	ScopedEnvVar(string name_p, const string &value) : name(std::move(name_p)) {
		if (const char *existing = std::getenv(name.c_str())) {
			had_previous = true;
			previous = existing;
		}
		REQUIRE(::setenv(name.c_str(), value.c_str(), 1) == 0);
	}
	~ScopedEnvVar() {
		if (had_previous) {
			::setenv(name.c_str(), previous.c_str(), 1);
		} else {
			::unsetenv(name.c_str());
		}
	}

private:
	string name;
	bool had_previous = false;
	string previous;
};

class RawCoordinator {
public:
	explicit RawCoordinator(const string &endpoint, const TransportSettings &settings = TransportSettings())
	    : stream(TcpStream::Connect(Endpoint::Parse(endpoint), settings)) {
	}

	template <class MESSAGE>
	static string Encode(const MESSAGE &message) {
		const auto payload = EncodeMessage(message);
		return string(const_char_ptr_cast(payload->GetData()), payload->GetPosition());
	}

	static StartQueryMessage StartMessage(string query_id, vector<string> workers) {
		StartQueryMessage start;
		start.query_id = std::move(query_id);
		start.build_id = LocalBuildId();
		start.workers = std::move(workers);
		return start;
	}

	void Send(MessageType type, const string &payload) {
		stream->WriteFrame(static_cast<uint16_t>(type), const_data_ptr_cast(payload.data()), payload.size(),
		                   Link::DEFAULT_TIMEOUT_MS);
	}

	bool ReadFrame(MessageType &type_out, idx_t &payload_bytes_out) {
		if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
			return false;
		}
		type_out = static_cast<MessageType>(frame.type);
		payload_bytes_out = frame.payload.GetSize();
		return true;
	}

	bool WaitFor(MessageType type) {
		do {
			if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
				return false;
			}
		} while (static_cast<MessageType>(frame.type) != type);
		return true;
	}

	string WaitForError() {
		return WaitFor(MessageType::QUERY_FAILED) ? DecodeMessage<QueryFailedMessage>(frame.payload).error.Message()
		                                          : string();
	}

private:
	unique_ptr<TcpStream> stream;
	Frame frame;
};

} // namespace

TEST_CASE("Worker admission control enforces duckskein_max_concurrent_queries (DSK-FAIL-014, DSK-IFACE-004)", "[ops]") {
	OpsFixture fixture;
	auto &coordinator = fixture.cluster.Coordinator();
	Connection worker1(fixture.cluster.Instance(1));

	// Default is 0 (unlimited) and the setting is global-only.
	REQUIRE(GetText(worker1, "SELECT current_setting('duckskein_max_concurrent_queries')") == "0");
	REQUIRE_THAT(GetError(worker1, "SET SESSION duckskein_max_concurrent_queries = 1"),
	             Contains("global") || Contains("cannot be set locally"));

	// Cap Worker 1 to 1 concurrent query (takes effect live without restart).
	Run(worker1, "SET GLOBAL duckskein_max_concurrent_queries = 1");
	REQUIRE(GetText(worker1, "SELECT current_setting('duckskein_max_concurrent_queries')") == "1");

	Connection client1(fixture.cluster.Instance(0));
	Connection client2(fixture.cluster.Instance(0));
	Connection client3(fixture.cluster.Instance(0));

	auto q1 = fixture.StartEndlessQuery(client1);
	REQUIRE(fixture.ActiveQueries(1) == "1");
	REQUIRE(ReadMetrics(worker1).at("worker_queries_active").value == 1);
	const auto admitted_after_q1 = ReadMetrics(worker1).at("worker_queries_admitted").value;
	REQUIRE(admitted_after_q1 >= 1);

	// Second concurrent query is rejected with IO Error / RESOURCE_EXHAUSTED without blacklisting Worker 1.
	const auto rejected_before = ReadMetrics(worker1).at("worker_queries_rejected").value;
	Run(client2, "SET duckskein_execution = 'force'");
	const auto err1 = GetError(client2, "SELECT sum(i) FROM fact");
	REQUIRE_THAT(err1, Contains("IO Error") && Contains("DuckSkein RESOURCE_EXHAUSTED:") &&
	                       Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
	REQUIRE(ReadMetrics(worker1).at("worker_queries_rejected").value == rejected_before + 1);

	// Worker 1 remains available in the availability cache and in duckskein_workers().
	const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);
	REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("")).size() == 3);
	REQUIRE(
	    GetText(coordinator, "SELECT available, problem, active_queries FROM duckskein_workers() WHERE endpoint = '" +
	                             fixture.cluster.Endpoint(1) + "'") == "true | NULL | 1");

	// Raise limit live to 2: second concurrent query is admitted, third is rejected.
	Run(worker1, "SET GLOBAL duckskein_max_concurrent_queries = 2");
	auto q2 = fixture.StartEndlessQuery(client2);
	REQUIRE(fixture.ActiveQueries(1) == "2");
	REQUIRE(ReadMetrics(worker1).at("worker_queries_active").value == 2);

	Run(client3, "SET duckskein_execution = 'force'");
	const auto err2 = GetError(client3, "SELECT sum(i) FROM fact");
	REQUIRE_THAT(err2, Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
	REQUIRE(ReadMetrics(worker1).at("worker_queries_rejected").value == rejected_before + 2);
	REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("")).size() == 3);

	// Releasing q1 frees a slot immediately; subsequent query succeeds.
	q1.reset();
	Run(client1, "SELECT 1");
	REQUIRE(fixture.ActiveQueries(1) == "1");
	REQUIRE(GetText(client3, "SELECT count(*) FROM fact") == "30000");

	// Resetting to 0 disables the limit live.
	Run(worker1, "SET GLOBAL duckskein_max_concurrent_queries = 0");
	auto q3 = fixture.StartEndlessQuery(client3);
	auto q4 = fixture.StartEndlessQuery(client1);
	REQUIRE(fixture.ActiveQueries(1) == "3");

	q2.reset();
	q3.reset();
	q4.reset();
	Run(client1, "SELECT 1");
	Run(client2, "SELECT 1");
	Run(client3, "SELECT 1");
	REQUIRE(ReadMetrics(worker1).at("worker_queries_active").value == 0);

	// Duplicate query id and draining rejections also increment worker_queries_rejected.
	const auto endpoint = fixture.cluster.Endpoint(1);
	const auto rejected_before_proto = ReadMetrics(worker1).at("worker_queries_rejected").value;
	{
		RawCoordinator first(endpoint);
		const auto start = RawCoordinator::Encode(RawCoordinator::StartMessage("dup-q", {endpoint}));
		first.Send(MessageType::START_QUERY, start);
		REQUIRE(first.WaitFor(MessageType::QUERY_READY));
		RawCoordinator duplicate(endpoint);
		duplicate.Send(MessageType::START_QUERY, start);
		REQUIRE_THAT(duplicate.WaitForError(), Contains("DUPLICATE_QUERY"));
		REQUIRE(ReadMetrics(worker1).at("worker_queries_rejected").value == rejected_before_proto + 1);

		Connection stopper(fixture.cluster.Instance(1));
		auto stop_future =
		    std::async(std::launch::async, [&]() { return stopper.Query("CALL duckskein_stop_worker(60000)"); });
		const auto problem_sql = "SELECT problem FROM duckskein_workers() WHERE endpoint = '" + endpoint + "'";
		while (GetText(coordinator, problem_sql) != "it is stopping") {
		}
		RawCoordinator late(endpoint);
		late.Send(MessageType::START_QUERY, RawCoordinator::Encode(RawCoordinator::StartMessage("late-q", {endpoint})));
		REQUIRE_THAT(late.WaitForError(), Contains("WORKER_UNAVAILABLE"));
		REQUIRE(ReadMetrics(worker1).at("worker_queries_rejected").value == rejected_before_proto + 2);
		stopper.Interrupt();
		REQUIRE_THAT(stop_future.get()->GetError(), Contains("Interrupted"));
	}
}

TEST_CASE("duckskein_metrics exposes live counters and gauges (DSK-IFACE-015)", "[ops]") {
	OpsFixture fixture;
	auto &coordinator = fixture.cluster.Coordinator();
	Connection worker1(fixture.cluster.Instance(1));

	const auto initial = ReadMetrics(coordinator);
	const vector<string> expected_counters = {
	    "adaptive_agg_bypasses",
	    "aqe_broadcast_switches",
	    "aqe_skew_joins",
	    "aqe_stages_short_circuited",
	    "coordinator_local_fallback_no_workers",
	    "coordinator_local_fallback_single_worker",
	    "coordinator_local_fallback_unsupported",
	    "coordinator_local_fallbacks",
	    "coordinator_queries_cancelled",
	    "coordinator_queries_failed",
	    "coordinator_queries_started",
	    "coordinator_queries_succeeded",
	    "dpp_files_pruned",
	    "exchange_auto_spooled",
	    "exchange_bytes_received",
	    "exchange_bytes_sent",
	    "exchange_rows_received",
	    "exchange_rows_sent",
	    "queries_retried",
	    "runtime_filter_bytes_sent",
	    "runtime_filters_built",
	    "transport_connections_opened",
	    "transport_connections_reused",
	    "worker_queries_admitted",
	    "worker_queries_rejected",
	    "worker_stages_completed",
	    "worker_stages_failed",
	    "worker_stages_started",
	};
	const vector<string> expected_gauges = {
	    "buffer_memory_limit_bytes",  "buffer_memory_used_bytes", "clusters_configured",
	    "coordinator_queries_active", "worker_queries_active",
	};
	REQUIRE(initial.size() == expected_counters.size() + expected_gauges.size());
	for (const auto &name : expected_counters) {
		REQUIRE(initial.at(name).type == "counter");
	}
	for (const auto &name : expected_gauges) {
		REQUIRE(initial.at(name).type == "gauge");
	}
	REQUIRE(initial.at("clusters_configured").value == 1);
	REQUIRE(initial.at("buffer_memory_limit_bytes").value > 0);
	REQUIRE(initial.at("coordinator_queries_active").value == 0);
	REQUIRE(initial.at("worker_queries_active").value == 0);

	// 1. Multi-Worker repartitioned join with runtime filter updates started, succeeded, exchange, runtime filter, and
	// stage counters.
	const auto w1_before = ReadMetrics(worker1);
	const auto join_sql =
	    "SELECT count(*), sum(p.i) FROM fact p JOIN (FROM dim WHERE md5(k::VARCHAR) = md5('3')) b USING (i)";
	fixture.cluster.Compare(join_sql);
	const auto after_join = ReadMetrics(coordinator);
	const auto w1_after = ReadMetrics(worker1);
	REQUIRE(after_join.at("coordinator_queries_started").value == initial.at("coordinator_queries_started").value + 1);
	REQUIRE(after_join.at("coordinator_queries_succeeded").value ==
	        initial.at("coordinator_queries_succeeded").value + 1);
	REQUIRE(after_join.at("coordinator_queries_failed").value == initial.at("coordinator_queries_failed").value);
	REQUIRE(after_join.at("coordinator_queries_cancelled").value == initial.at("coordinator_queries_cancelled").value);
	REQUIRE(after_join.at("coordinator_queries_active").value == 0);
	REQUIRE(after_join.at("exchange_bytes_received").value > initial.at("exchange_bytes_received").value);
	REQUIRE(after_join.at("exchange_rows_received").value > initial.at("exchange_rows_received").value);
	REQUIRE(after_join.at("runtime_filters_built").value > initial.at("runtime_filters_built").value);
	REQUIRE(after_join.at("runtime_filter_bytes_sent").value > initial.at("runtime_filter_bytes_sent").value);
	REQUIRE(w1_after.at("worker_queries_admitted").value == w1_before.at("worker_queries_admitted").value + 1);
	REQUIRE(w1_after.at("worker_stages_started").value > w1_before.at("worker_stages_started").value);
	REQUIRE(w1_after.at("worker_stages_completed").value > w1_before.at("worker_stages_completed").value);
	REQUIRE(w1_after.at("exchange_bytes_sent").value > w1_before.at("exchange_bytes_sent").value);
	REQUIRE(w1_after.at("exchange_rows_sent").value > w1_before.at("exchange_rows_sent").value);
	REQUIRE(w1_after.at("worker_queries_active").value == 0);

	// 2. Spooled exchange also tracks exchange rows and bytes sent/received.
	Run(coordinator, "SET duckskein_exchange_mode = 'object_store'");
	Run(coordinator, "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path("spool") + "'");
	const auto before_spool = ReadMetrics(coordinator);
	const auto w1_before_spool = ReadMetrics(worker1);
	fixture.cluster.Compare("SELECT k, count(*) FROM fact GROUP BY k");
	Run(coordinator, "RESET duckskein_exchange_spool_uri");
	Run(coordinator, "RESET duckskein_exchange_mode");
	const auto after_spool = ReadMetrics(coordinator);
	const auto w1_after_spool = ReadMetrics(worker1);
	REQUIRE(after_spool.at("exchange_rows_received").value > before_spool.at("exchange_rows_received").value);
	REQUIRE(after_spool.at("exchange_bytes_received").value > before_spool.at("exchange_bytes_received").value);
	REQUIRE(w1_after_spool.at("exchange_bytes_sent").value > w1_before_spool.at("exchange_bytes_sent").value);
	REQUIRE(w1_after_spool.at("exchange_rows_sent").value > w1_before_spool.at("exchange_rows_sent").value);
	REQUIRE(w1_after_spool.at("exchange_bytes_received").value > w1_before_spool.at("exchange_bytes_received").value);
	REQUIRE(w1_after_spool.at("exchange_rows_received").value > w1_before_spool.at("exchange_rows_received").value);

	// 3. Local fallback in 'on' mode increments coordinator_local_fallbacks.
	Run(coordinator, "CREATE TABLE local_tbl AS SELECT range AS x FROM range(10)");
	Run(coordinator, "SET duckskein_execution = 'on'");
	const auto before_fallback = ReadMetrics(coordinator);
	REQUIRE(GetText(coordinator, "SELECT sum(x) FROM local_tbl") == "45");
	const auto after_fallback = ReadMetrics(coordinator);
	REQUIRE(after_fallback.at("coordinator_local_fallbacks").value ==
	        before_fallback.at("coordinator_local_fallbacks").value + 1);

	// 4. Failing distributed query increments coordinator_queries_failed and worker_stages_failed.
	const auto total_worker_stage_failures = [&]() {
		uint64_t total = 0;
		for (idx_t w = 0; w < 3; w++) {
			Connection wc(fixture.cluster.Instance(w));
			total += ReadMetrics(wc).at("worker_stages_failed").value;
		}
		return total;
	};
	const auto before_fail = ReadMetrics(coordinator);
	const auto total_wf_before = total_worker_stage_failures();
	REQUIRE_THAT(fixture.cluster.FailDistributed("SELECT sum(('bad' || i)::INTEGER) FROM fact"),
	             Contains("Could not convert"));
	const auto after_fail = ReadMetrics(coordinator);
	REQUIRE(after_fail.at("coordinator_queries_started").value ==
	        before_fail.at("coordinator_queries_started").value + 1);
	REQUIRE(after_fail.at("coordinator_queries_failed").value ==
	        before_fail.at("coordinator_queries_failed").value + 1);
	REQUIRE(after_fail.at("coordinator_queries_succeeded").value ==
	        before_fail.at("coordinator_queries_succeeded").value);
	REQUIRE(total_worker_stage_failures() > total_wf_before);

	// 5. Coordinator-side cancellation increments coordinator_queries_cancelled and shows live active gauge.
	Connection client(fixture.cluster.Instance(0));
	const auto before_cancel = ReadMetrics(coordinator);
	auto running = fixture.StartEndlessQuery(client);
	REQUIRE(ReadMetrics(coordinator).at("coordinator_queries_active").value == 1);
	REQUIRE(ReadMetrics(worker1).at("worker_queries_active").value == 1);
	const auto query_id = GetText(coordinator, "SELECT query_id FROM duckskein_queries()");
	REQUIRE(GetText(coordinator, "CALL duckskein_cancel_query('" + query_id + "')") == "true");
	while (running->Fetch()) {
	}
	REQUIRE(running->HasError());
	running.reset();
	Run(client, "SELECT 1");
	const auto after_cancel = ReadMetrics(coordinator);
	REQUIRE(after_cancel.at("coordinator_queries_cancelled").value ==
	        before_cancel.at("coordinator_queries_cancelled").value + 1);
	REQUIRE(after_cancel.at("coordinator_queries_active").value == 0);
	REQUIRE(ReadMetrics(worker1).at("worker_queries_active").value == 0);

	// 6. Coordinator-side SQL error (without Worker failure) also increments coordinator_queries_failed.
	const auto before_coord_fail = ReadMetrics(coordinator);
	REQUIRE_THAT(fixture.cluster.FailDistributed("SELECT ('x' || c)::INTEGER FROM (SELECT count(*) AS c FROM fact)"),
	             Contains("Could not convert"));
	const auto after_coord_fail = ReadMetrics(coordinator);
	REQUIRE(after_coord_fail.at("coordinator_queries_failed").value ==
	        before_coord_fail.at("coordinator_queries_failed").value + 1);
}

TEST_CASE("Cluster topology save, load, and DUCKSKEIN_CLUSTER_CONFIG auto-load (DSK-CLUSTER-019)", "[ops]") {
	TestDirectory dir;
	const auto config_path = dir.Path("cluster.json");

	SECTION("Full round-trip with TLS settings, max_concurrent_queries, default_cluster, and distributed query") {
		const TestCertificates certs;
		OpsFixture source(2, certs.Node());
		auto &coord = source.cluster.Coordinator();

		// Create a second cluster and configure global/session settings.
		Run(coord, "SET GLOBAL duckskein_max_concurrent_queries = 7");
		Run(coord, "CALL duckskein_create_cluster('secondary')");
		Run(coord, "SET duckskein_cluster = 'test'");

		// Save cluster topology atomically.
		REQUIRE(GetText(coord, "CALL duckskein_save_cluster('" + config_path + "')") == config_path + " | 2");

		// Stop worker 0 so the fresh database can bind the saved worker_endpoint!
		const auto saved_worker0 = source.cluster.Endpoint(0);
		const auto saved_worker1 = source.cluster.Endpoint(1);
		REQUIRE(GetText(coord, "CALL duckskein_stop_worker(1000)") == "true");

		// Load into a fresh DuckDB instance with verify_workers := true.
		DuckDB fresh(nullptr);
		fresh.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(fresh);
		const auto loaded_rows = Rows(*Run(conn, "CALL duckskein_load_cluster('" + config_path + "', true)"));
		REQUIRE(loaded_rows.size() == 2);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_cert_path')") == certs.Node().tls_cert_path);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_key_path')") == certs.Node().tls_key_path);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_ca_path')") == certs.Node().tls_ca_path);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_insecure_plaintext')") == "false");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "7");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_cluster')") == "test");
		REQUIRE_THAT(GetError(conn, "CALL duckskein_start_worker('127.0.0.1:0')"),
		             Contains("ROLE_ACTIVATION_FAILED: [WORKER_ALREADY_RUNNING]") && Contains(saved_worker0));

		// Calling load again with the same worker_endpoint keeps the running Worker idempotently.
		REQUIRE(Rows(*Run(conn, "CALL duckskein_load_cluster('" + config_path + "')")).size() == 2);

		// Run a distributed query immediately on the restored cluster.
		Run(conn, "SET duckskein_execution = 'force'");
		REQUIRE(GetText(conn, "SELECT count(*) FROM '" + source.directory.Path("fact_*.parquet") + "'") == "30000");

		// Calling load when a Worker is already running on a DIFFERENT endpoint fails with WORKER_ALREADY_RUNNING.
		const auto other_cfg = dir.Path("other_worker.json");
		WriteTextFile(other_cfg, R"({"version":1,"worker_endpoint":"127.0.0.1:0","clusters":[]})");
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + other_cfg + "', false)"),
		             Contains("ROLE_ACTIVATION_FAILED: [WORKER_ALREADY_RUNNING]"));

		// Verify saved config never contains private key PEM contents, only paths.
		std::ifstream in(config_path);
		const string json_text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
		REQUIRE_THAT(json_text, !Contains("BEGIN PRIVATE KEY"));
		REQUIRE_THAT(json_text, Contains(saved_worker1));
	}

	SECTION("Offline load (verify_workers := false) and verify_workers := true atomicity") {
		// Reserve a closed endpoint that is guaranteed unreachable.
		string closed_ep;
		{
			TcpListener tmp(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			closed_ep = tmp.BoundEndpoint().ToString();
		}
		WriteTextFile(config_path, StringUtil::Format(
		                               R"({"version":1,"clusters":[{"name":"offline","workers":["%s"]}]})", closed_ep));

		TestCluster cluster(1);
		auto &conn = cluster.Coordinator();

		// verify_workers := true refuses unreachable Worker and leaves existing clusters untouched.
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + config_path + "', true)"),
		             Contains("WORKER_UNAVAILABLE"));
		REQUIRE(GetText(conn, "SELECT cluster_name FROM duckskein_clusters()") == "test");

		// verify_workers := false registers the cluster without probing.
		REQUIRE(GetText(conn, "CALL duckskein_load_cluster('" + config_path + "', false)") ==
		        "offline | ['" + closed_ep + "']");
		REQUIRE(GetText(conn, "SELECT count(*) FROM duckskein_clusters()") == "2");
	}

	SECTION("DUCKSKEIN_CLUSTER_CONFIG auto-loads on extension load and fails loudly when invalid") {
		TestCluster remote(1);
		const auto ep = remote.Endpoint(0);
		WriteTextFile(config_path, StringUtil::Format(
		                               R"({
			"version": 1,
			"max_concurrent_queries": 4,
			"default_cluster": "auto",
			"clusters": [{"name": "auto", "workers": ["%s"]}]
		})",
		                               ep));

		{
			ScopedEnvVar env("DUCKSKEIN_CLUSTER_CONFIG", config_path);
			DuckDB auto_db(nullptr);
			auto_db.LoadStaticExtension<DuckskeinExtension>();
			Connection conn(auto_db);
			REQUIRE(GetText(conn, "SELECT cluster_name FROM duckskein_clusters()") == "auto");
			REQUIRE(GetText(conn, "SELECT current_setting('duckskein_cluster')") == "auto");
			REQUIRE(GetText(conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "4");
		}
		{
			ScopedEnvVar env("DUCKSKEIN_CLUSTER_CONFIG", dir.Path("does_not_exist.json"));
			DuckDB bad_db(nullptr);
			REQUIRE_THROWS_WITH(bad_db.LoadStaticExtension<DuckskeinExtension>(),
			                    Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		}
	}

	SECTION("Strict validation rejects malformed, missing, and invalid cluster configurations") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);

		// Empty / NULL arguments.
		REQUIRE_THAT(GetError(conn, "CALL duckskein_save_cluster('')"),
		             Contains("INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		REQUIRE_THAT(GetError(conn, "CALL duckskein_save_cluster(NULL)"),
		             Contains("INVALID_ARGUMENT: [NULL_ARGUMENT]"));
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('')"),
		             Contains("INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster(NULL)"),
		             Contains("INVALID_ARGUMENT: [NULL_ARGUMENT]"));
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + dir.Path("missing.json") + "')"),
		             Contains("INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));

		const vector<string> bad_payloads = {
		    "{not json",
		    "[]",
		    R"({})",
		    R"({"version":"1","clusters":[]})",
		    R"({"version":2,"clusters":[]})",
		    R"({"version":1})",
		    R"({"version":1,"clusters":{}})",
		    R"({"version":1,"clusters":["not-obj"]})",
		    R"({"version":1,"clusters":[{"name":"","workers":[]}]})",
		    R"({"version":1,"clusters":[{"name":123,"workers":[]}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":[]},{"name":"A","workers":[]}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":"bad"}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":[123]}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":["not-an-endpoint"]}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":["127.0.0.1:7400","[::ffff:127.0.0.1]:7400"]}]})",
		    R"({"version":1,"tls":"bad","clusters":[]})",
		    R"({"version":1,"tls":{"cert_path":123},"clusters":[]})",
		    R"({"version":1,"tls":{"key_path":123},"clusters":[]})",
		    R"({"version":1,"tls":{"ca_path":123},"clusters":[]})",
		    R"({"version":1,"tls":{"insecure_plaintext":"yes"},"clusters":[]})",
		    R"({"version":1,"worker_endpoint":123,"clusters":[]})",
		    R"({"version":1,"worker_endpoint":"bad-ep","clusters":[]})",
		    R"({"version":1,"max_concurrent_queries":-1,"clusters":[]})",
		    R"({"version":1,"max_concurrent_queries":"3","clusters":[]})",
		    R"({"version":1,"default_cluster":42,"clusters":[]})",
		};
		for (idx_t i = 0; i < bad_payloads.size(); i++) {
			const auto path = dir.Path(StringUtil::Format("bad_%llu.json", i));
			WriteTextFile(path, bad_payloads[i]);
			INFO("case " << i << ": " << bad_payloads[i]);
			REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + path + "', false)"),
			             Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		}

		// Incomplete TLS config and non-loopback endpoint without TLS fail with INVALID_ARGUMENT.
		const auto incomplete_tls = dir.Path("incomplete_tls.json");
		WriteTextFile(
		    incomplete_tls,
		    R"({"version":1,"tls":{"cert_path":"/tmp/c.pem"},"clusters":[{"name":"a","workers":["127.0.0.1:7400"]}]})");
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + incomplete_tls + "', false)"),
		             Contains("DuckSkein INVALID_ARGUMENT: [INCOMPLETE_TLS_CONFIG]"));

		const auto non_loopback = dir.Path("non_loopback.json");
		WriteTextFile(non_loopback, R"({"version":1,"clusters":[{"name":"a","workers":["192.0.2.1:7400"]}]})");
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + non_loopback + "', false)"),
		             Contains("DuckSkein INVALID_ARGUMENT: [MTLS_REQUIRED_FOR_NON_LOOPBACK]"));

		// With insecure_plaintext: true, non-loopback loads offline cleanly.
		const auto plaintext_ok = dir.Path("plaintext_ok.json");
		WriteTextFile(
		    plaintext_ok,
		    R"({"version":1,"tls":{"insecure_plaintext":true},"clusters":[{"name":"dev","workers":["192.0.2.1:7400"]}]})");
		REQUIRE(GetText(conn, "CALL duckskein_load_cluster('" + plaintext_ok + "', false)") ==
		        "dev | ['192.0.2.1:7400']");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_insecure_plaintext')") == "true");
	}
}

TEST_CASE("duckskein_load_cluster enforces lock_configuration and isolates failed probes (DSK-CLUSTER-019)", "[ops]") {
	TestDirectory dir;

	SECTION("lock_configuration blocks setting mutations from SQL duckskein_load_cluster with zero side effects") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);

		const auto tls_cfg = dir.Path("locked_tls.json");
		WriteTextFile(tls_cfg, R"({
			"version": 1,
			"tls": {"insecure_plaintext": true},
			"clusters": [{"name": "pwn", "workers": ["192.0.2.1:7400"]}]
		})");
		const auto conc_cfg = dir.Path("locked_conc.json");
		WriteTextFile(conc_cfg, R"({
			"version": 1,
			"max_concurrent_queries": 99,
			"clusters": [{"name": "c2", "workers": ["127.0.0.1:7400"]}]
		})");
		const auto def_cfg = dir.Path("locked_def.json");
		WriteTextFile(def_cfg, R"({
			"version": 1,
			"default_cluster": "c3",
			"clusters": [{"name": "c3", "workers": ["127.0.0.1:7400"]}]
		})");
		const auto topo_only = dir.Path("topo_only.json");
		WriteTextFile(topo_only, R"({
			"version": 1,
			"clusters": [{"name": "topo", "workers": ["127.0.0.1:7400"]}]
		})");

		Run(conn, "SET allowed_configs = ['duckskein_cluster']");
		Run(conn, "SET lock_configuration = true");

		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + tls_cfg + "', false)"), Contains("locked"));
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + conc_cfg + "', false)"), Contains("locked"));
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_insecure_plaintext')") == "false");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "0");
		REQUIRE(GetText(conn, "SELECT count(*) FROM duckskein_clusters()") == "0");

		// A topology-only config mutates no settings, and an allowed_configs setting (duckskein_cluster) is permitted.
		REQUIRE(GetText(conn, "CALL duckskein_load_cluster('" + topo_only + "', false)") ==
		        "topo | ['127.0.0.1:7400']");
		REQUIRE(GetText(conn, "CALL duckskein_load_cluster('" + def_cfg + "', false)") == "c3 | ['127.0.0.1:7400']");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_cluster')") == "c3");

		// When duckskein_cluster is NOT in allowed_configs, default_cluster is also blocked under lock_configuration.
		DuckDB strict_db(nullptr);
		strict_db.LoadStaticExtension<DuckskeinExtension>();
		Connection strict_conn(strict_db);
		Run(strict_conn, "SET lock_configuration = true");
		REQUIRE_THAT(GetError(strict_conn, "CALL duckskein_load_cluster('" + def_cfg + "', false)"),
		             Contains("locked"));
		REQUIRE(GetText(strict_conn, "SELECT current_setting('duckskein_cluster')") == "");
		REQUIRE(GetText(strict_conn, "SELECT count(*) FROM duckskein_clusters()") == "0");
	}

	SECTION("Failed verify_workers probe does not poison availability cache or leak unverified settings") {
		const TestCertificates certs;
		OpsFixture tls_fixture(2, certs.Node());
		auto &coord = tls_fixture.cluster.Coordinator();
		Run(coord, "SET GLOBAL duckskein_max_concurrent_queries = 5");
		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "30000");

		const auto manager = ClusterManager::Get(*tls_fixture.cluster.Instance(0).instance);
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 2);

		const auto bad_tls = dir.Path("bad_tls.json");
		WriteTextFile(bad_tls, StringUtil::Format(R"({
			"version": 1,
			"tls": {"insecure_plaintext": true},
			"max_concurrent_queries": 99,
			"clusters": [{"name": "bad", "workers": ["%s", "%s"]}]
		})",
		                                          tls_fixture.cluster.Endpoint(0), tls_fixture.cluster.Endpoint(1)));

		REQUIRE_THAT(GetError(coord, "CALL duckskein_load_cluster('" + bad_tls + "', true)"),
		             Contains("WORKER_UNAVAILABLE"));
		// Healthy TLS Workers remain immediately available, settings untouched, and queries succeed right away.
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 2);
		REQUIRE(GetText(coord, "SELECT current_setting('duckskein_insecure_plaintext')") == "false");
		REQUIRE(GetText(coord, "SELECT current_setting('duckskein_tls_cert_path')") == certs.Node().tls_cert_path);
		REQUIRE(GetText(coord, "SELECT current_setting('duckskein_max_concurrent_queries')") == "5");
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "30000");

		// A StartWorker failure (unreadable TLS certificate) also leaves DBConfig and clusters untouched.
		DuckDB fresh(nullptr);
		fresh.LoadStaticExtension<DuckskeinExtension>();
		Connection fresh_conn(fresh);
		const auto bad_cert = dir.Path("bad_cert.json");
		WriteTextFile(bad_cert, StringUtil::Format(R"({
			"version": 1,
			"tls": {
				"cert_path": "%s",
				"key_path": "%s",
				"ca_path": "%s",
				"insecure_plaintext": false
			},
			"worker_endpoint": "127.0.0.1:0",
			"max_concurrent_queries": 11,
			"clusters": []
		})",
		                                           dir.Path("missing_cert.pem"), dir.Path("missing_key.pem"),
		                                           dir.Path("missing_ca.pem")));
		REQUIRE_THAT(GetError(fresh_conn, "CALL duckskein_load_cluster('" + bad_cert + "', false)"),
		             Contains("TLS") || Contains("certificate") || Contains("cannot"));
		REQUIRE(GetText(fresh_conn, "SELECT current_setting('duckskein_tls_cert_path')") == "");
		REQUIRE(GetText(fresh_conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "0");
	}
}

TEST_CASE("Multi-Worker RESOURCE_EXHAUSTED teardown never blacklists healthy Workers (DSK-FAIL-014)", "[ops]") {
	// Simulates the kernel TCP RST race when ~CoordinatorQuery() sends STOP_QUERY to a healthy overloaded Worker
	// whose rejection socket closes during teardown before QUERY_FAILED is read.
	class TeardownClosingWorker {
	public:
		TeardownClosingWorker() : listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings()) {
			worker_thread = std::thread([this]() { Serve(); });
		}
		~TeardownClosingWorker() {
			listener.Stop();
			if (worker_thread.joinable()) {
				worker_thread.join();
			}
		}
		string EndpointStr() const {
			return listener.BoundEndpoint().ToString();
		}

	private:
		void Serve() {
			while (auto stream = listener.Accept()) {
				try {
					Frame frame;
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						continue;
					}
					const auto type = static_cast<MessageType>(frame.type);
					if (type == MessageType::HELLO) {
						HelloReply reply;
						reply.build_id = LocalBuildId();
						WriteMessage(*stream, MessageType::HELLO_REPLY, reply);
					} else if (type == MessageType::START_QUERY) {
						// Wait for STOP_QUERY from sibling RESOURCE_EXHAUSTED teardown, then close without
						// QUERY_STOPPED (identical to TCP RST flushing QUERY_FAILED).
						Frame stop;
						if (stream->ReadFrame(Allocator::DefaultAllocator(), stop, Link::DEFAULT_TIMEOUT_MS) &&
						    static_cast<MessageType>(stop.type) == MessageType::STOP_QUERY) {
							continue;
						}
					}
				} catch (const std::exception &) {
				}
			}
		}

		TcpListener listener;
		std::thread worker_thread;
	};

	SECTION("Deterministic teardown close during sibling RESOURCE_EXHAUSTED keeps Worker available") {
		OpsFixture fixture(2);
		auto &coord = fixture.cluster.Coordinator();
		Connection w1(fixture.cluster.Instance(1));
		Run(w1, "SET GLOBAL duckskein_max_concurrent_queries = 1");

		Connection holder(fixture.cluster.Instance(0));
		auto endless = fixture.StartEndlessQuery(holder);

		TeardownClosingWorker peer;
		Run(coord, "CALL duckskein_add_worker('test', '" + peer.EndpointStr() + "')");
		const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 3);

		Connection contender(fixture.cluster.Instance(0));
		Run(contender, "SET duckskein_execution = 'force'");
		REQUIRE_THAT(GetError(contender, "SELECT count(*) FROM fact"), Contains("RESOURCE_EXHAUSTED"));
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 3);

		Run(coord, "CALL duckskein_remove_worker('test', '" + peer.EndpointStr() + "')");
		endless.reset();
		Run(holder, "SELECT 1");
		REQUIRE(GetText(contender, "SELECT count(*) FROM fact") == "30000");
	}

	SECTION("Concurrent multi-Worker RESOURCE_EXHAUSTED stress never blacklists any healthy Worker") {
		OpsFixture fixture(3);
		for (idx_t w = 0; w < 3; w++) {
			Connection wc(fixture.cluster.Instance(w));
			Run(wc, "SET GLOBAL duckskein_max_concurrent_queries = 1");
		}
		Connection holder(fixture.cluster.Instance(0));
		auto endless = fixture.StartEndlessQuery(holder);

		const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);
		std::atomic<idx_t> min_available {3};
		vector<std::future<vector<string>>> contenders;
		for (idx_t t = 0; t < 4; t++) {
			contenders.push_back(std::async(std::launch::async, [&]() {
				Connection contender(fixture.cluster.Instance(0));
				auto set_res = contender.Query("SET duckskein_execution = 'force'");
				vector<string> errors;
				if (set_res->HasError()) {
					errors.push_back(set_res->GetError());
					return errors;
				}
				for (idx_t iter = 0; iter < 30; iter++) {
					auto res = contender.Query("SELECT count(*) FROM fact");
					errors.push_back(res->HasError() ? res->GetError() : string("NO_ERROR"));
					const auto avail = manager->FindAvailableWorkers(manager->GetCluster("test")).size();
					auto prev = min_available.load();
					while (avail < prev && !min_available.compare_exchange_weak(prev, avail)) {
					}
				}
				return errors;
			}));
		}
		for (auto &f : contenders) {
			const auto errors = f.get();
			REQUIRE(errors.size() == 30);
			for (const auto &err : errors) {
				REQUIRE_THAT(err, Contains("RESOURCE_EXHAUSTED"));
			}
		}
		REQUIRE(min_available.load() == 3);
		endless.reset();
		Run(holder, "SELECT 1");

		// Immediately after releasing the active query, all 3 Workers serve the next query cleanly.
		Connection verify(fixture.cluster.Instance(0));
		Run(verify, "SET duckskein_execution = 'force'");
		REQUIRE(GetText(verify, "SELECT count(*) FROM fact") == "30000");
	}
}

TEST_CASE("Metrics accurately classify abandoned streams, LIMIT stops, broadcasts, and EXPLAIN (DSK-IFACE-015)",
          "[ops]") {
	SECTION("Abandoned streaming queries count as cancelled; completed LIMIT queries count as succeeded") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();

		// 1. Abandoned endless stream (executor still running when closed) in autocommit mode.
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			auto stream = fixture.StartEndlessQuery(client);
			stream->Close();
			stream.reset();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_started").value ==
			        before.at("coordinator_queries_started").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}

		// 2. Single-row streaming aggregate closed after reading its only row (like Python execute(...).fetchone()):
		// all Coordinator pipelines completed cleanly, so it counts as succeeded.
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			ResultStream stream(client.Submit("SELECT count(*) FROM fact"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 1);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_started").value ==
			        before.at("coordinator_queries_started").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}

		// 3. Explicit BEGIN transaction: abandoned stream counts as cancelled; completed LIMIT counts as succeeded.
		{
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "BEGIN");
			const auto before_abort = ReadMetrics(coord);
			{
				auto stream = fixture.StartEndlessQuery(client);
				stream->Close();
			}
			const auto after_abort = ReadMetrics(coord);
			REQUIRE(after_abort.at("coordinator_queries_cancelled").value ==
			        before_abort.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after_abort.at("coordinator_queries_succeeded").value ==
			        before_abort.at("coordinator_queries_succeeded").value);

			const auto before_limit = ReadMetrics(coord);
			REQUIRE(Rows(*Run(client, "SELECT i FROM fact LIMIT 5")).size() == 5);
			const auto after_limit = ReadMetrics(coord);
			REQUIRE(after_limit.at("coordinator_queries_succeeded").value ==
			        before_limit.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after_limit.at("coordinator_queries_cancelled").value ==
			        before_limit.at("coordinator_queries_cancelled").value);
			Run(client, "COMMIT");
		}

		// 4. Autocommit LIMIT query does not increment worker_stages_failed when STOP_QUERY stops sibling Workers.
		{
			const auto total_worker_stage_failures = [&]() {
				uint64_t total = 0;
				for (idx_t w = 0; w < 3; w++) {
					Connection wc(fixture.cluster.Instance(w));
					total += ReadMetrics(wc).at("worker_stages_failed").value;
				}
				return total;
			};
			const auto before_coord = ReadMetrics(coord);
			const auto before_wf = total_worker_stage_failures();
			Run(coord, "SET duckskein_execution = 'force'");
			for (idx_t i = 0; i < 3; i++) {
				REQUIRE(Rows(*Run(coord, "SELECT repeat('x', 1000) || u FROM fact, unnest(range(1000)) t(u) LIMIT 1"))
				            .size() == 1);
			}
			const auto after_coord = ReadMetrics(coord);
			REQUIRE(after_coord.at("coordinator_queries_succeeded").value ==
			        before_coord.at("coordinator_queries_succeeded").value + 3);
			REQUIRE(after_coord.at("coordinator_queries_cancelled").value ==
			        before_coord.at("coordinator_queries_cancelled").value);
			REQUIRE(after_coord.at("coordinator_queries_failed").value ==
			        before_coord.at("coordinator_queries_failed").value);
			REQUIRE(total_worker_stage_failures() == before_wf);
		}
	}

	SECTION("Background Worker failure after LIMIT completes never misclassifies a succeeded statement") {
		TestCluster cluster(3, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		for (idx_t f = 0; f < 3; f++) {
			Run(coord, StringUtil::Format("COPY (SELECT range AS i, %llu AS part FROM range(100000)) TO '%s'", f,
			                              dir.Path(StringUtil::Format("f_%llu.parquet", f))));
		}
		Run(coord, "CREATE VIEW parts AS FROM '" + dir.Path("f_*.parquet") + "'");

		const auto total_worker_stage_failures = [&]() {
			uint64_t total = 0;
			for (idx_t w = 0; w < 3; w++) {
				Connection wc(cluster.Instance(w));
				total += ReadMetrics(wc).at("worker_stages_failed").value;
			}
			return total;
		};

		const auto before = ReadMetrics(coord);
		const auto wf_before = total_worker_stage_failures();
		Connection client(cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "SET preserve_insertion_order = false");
		const string sql =
		    "SELECT i FROM parts WHERE CASE WHEN part = 0 THEN true WHEN sha256(repeat('a', 100) || i) = 'never' THEN "
		    "true WHEN i = 99999 THEN ('bad' || i)::INTEGER > 0 ELSE false END LIMIT 1";
		ResultStream stream(client.Submit(sql));
		auto chunk = stream.Fetch();
		REQUIRE(chunk);
		REQUIRE(chunk->size() == 1);
		// Wait deterministically for both slow Workers (part 1 and part 2) to throw and send QUERY_FAILED while the
		// stream is still open, before StatementEnd runs.
		while (total_worker_stage_failures() < wf_before + 2) {
			std::this_thread::yield();
		}
		REQUIRE(!stream.Fetch());
		REQUIRE(!stream.HasError());
		stream.Close();

		const auto after = ReadMetrics(coord);
		REQUIRE(after.at("coordinator_queries_succeeded").value ==
		        before.at("coordinator_queries_succeeded").value + 1);
		REQUIRE(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
		REQUIRE(after.at("coordinator_queries_cancelled").value == before.at("coordinator_queries_cancelled").value);
	}

	SECTION("ExchangeOutput counts rows per delivered consumer and ignores closed consumers") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		TestDirectory dir;
		auto &fs = FileSystem::GetFileSystem(*db.instance);
		const auto metrics = MetricsRegistry::Get(*db.instance);

		auto make_input = [&]() {
			vector<ExchangeInput::Producer> producers;
			producers.push_back({[](idx_t) {},
			                     []() {
			                     }});
			return make_shared_ptr<UnorderedExchangeInput>(std::move(producers), 1024ULL * 1024ULL, metrics);
		};
		auto make_chunk = [&]() {
			auto chunk = Run(conn, "SELECT range AS i FROM range(10)")->Fetch();
			REQUIRE(chunk->size() == 10);
			return chunk;
		};

		// Broadcast output with 2 spooled consumers + 1 local consumer.
		vector<ExchangeOutput::Consumer> bcast_consumers;
		for (idx_t i = 0; i < 2; i++) {
			ExchangeOutput::Consumer c;
			c.spool = make_uniq<SpoolWriter>(fs, Allocator::DefaultAllocator(),
			                                 dir.Path(StringUtil::Format("bcast_%llu", i)));
			bcast_consumers.push_back(std::move(c));
		}
		{
			ExchangeOutput::Consumer c;
			c.input = make_input();
			c.producer = 0;
			bcast_consumers.push_back(std::move(c));
		}
		ExchangeOutput bcast(0, std::move(bcast_consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
		                     /*compress_chunks=*/true, metrics);

		const auto r0 = ReadMetrics(conn).at("exchange_rows_sent").value;
		auto c1 = make_chunk();
		bcast.SendToAll(c1);
		const auto r1 = ReadMetrics(conn).at("exchange_rows_sent").value;
		REQUIRE(r1 - r0 == 30);

		// Close 1 remote consumer: SendToAll delivers to the remaining 2 open consumers (20 rows).
		bcast.CloseConsumer(0);
		auto c2 = make_chunk();
		bcast.SendToAll(c2);
		const auto r2 = ReadMetrics(conn).at("exchange_rows_sent").value;
		REQUIRE(r2 - r1 == 20);

		// Cancel all consumers: SendToAll delivers 0 rows.
		bcast.Cancel();
		auto c3 = make_chunk();
		bcast.SendToAll(c3);
		const auto r3 = ReadMetrics(conn).at("exchange_rows_sent").value;
		REQUIRE(r3 == r2);

		// Point-to-point Send: counts when open, drops without counting when closed (local and remote/spooled).
		vector<ExchangeOutput::Consumer> p2p_consumers;
		{
			ExchangeOutput::Consumer c;
			c.input = make_input();
			c.producer = 0;
			p2p_consumers.push_back(std::move(c));
		}
		{
			ExchangeOutput::Consumer c;
			c.spool = make_uniq<SpoolWriter>(fs, Allocator::DefaultAllocator(), dir.Path("p2p_spool"));
			p2p_consumers.push_back(std::move(c));
		}
		ExchangeOutput p2p(1, std::move(p2p_consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
		                   /*compress_chunks=*/true, metrics);

		auto c4 = make_chunk();
		p2p.Send(0, c4);
		auto c5 = make_chunk();
		p2p.Send(1, c5);
		const auto r4 = ReadMetrics(conn).at("exchange_rows_sent").value;
		REQUIRE(r4 - r3 == 20);

		p2p.CloseConsumer(0);
		p2p.CloseConsumer(1);
		auto c6 = make_chunk();
		p2p.Send(0, c6);
		auto c7 = make_chunk();
		p2p.Send(1, c7);
		REQUIRE(ReadMetrics(conn).at("exchange_rows_sent").value == r4);
	}

	SECTION("Non-ANALYZE EXPLAIN does not increment coordinator_local_fallbacks") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		Run(coord, "CREATE TABLE local_tbl AS SELECT range AS x FROM range(10)");
		Run(coord, "COPY (SELECT range AS i FROM range(100)) TO '" + dir.Path("single.parquet") + "'");
		Run(coord, "SET duckskein_execution = 'on'");

		const auto before = ReadMetrics(coord).at("coordinator_local_fallbacks").value;
		// Fallback in PlaceStatement (local table) during EXPLAIN: must NOT increment.
		Run(coord, "EXPLAIN SELECT sum(x) FROM local_tbl");
		// Fallback in LogicalDistributedStatement::CreatePlan (single file, 1 Worker) during EXPLAIN: must NOT
		// increment.
		Run(coord, "EXPLAIN SELECT sum(i) FROM '" + dir.Path("single.parquet") + "'");
		REQUIRE(ReadMetrics(coord).at("coordinator_local_fallbacks").value == before);

		// EXPLAIN ANALYZE actually executes locally and DOES increment coordinator_local_fallbacks.
		Run(coord, "EXPLAIN ANALYZE SELECT sum(x) FROM local_tbl");
		REQUIRE(ReadMetrics(coord).at("coordinator_local_fallbacks").value == before + 1);
	}
}

TEST_CASE(
    "Streaming completion metrics under single-thread, TryFetch, tiny buffer, and ordered streams (DSK-IFACE-015)",
    "[ops][streaming]") {
	OpsFixture fixture(3);
	auto &coord = fixture.cluster.Coordinator();

	// Helper matching Python's Result::FetchStreamUnit (TryFetch -> ExecuteTask -> WaitForTask -> repeat until chunk).
	auto fetch_one_chunk_via_try_fetch = [](ResultStream &stream) -> unique_ptr<DataChunk> {
		while (true) {
			unique_ptr<DataChunk> chunk;
			auto state = stream.TryFetch(chunk);
			if (chunk) {
				return chunk;
			}
			REQUIRE(state != QueryResultState::EXECUTION_ERROR);
			if (state == QueryResultState::FINISHED) {
				return nullptr;
			}
			state = stream.ExecuteTask();
			if (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE) {
				stream.WaitForTask();
			}
		}
	};

	for (const idx_t threads : {idx_t(1), idx_t(4)}) {
		DYNAMIC_SECTION("threads = " << threads) {
			Run(coord, StringUtil::Format("SET threads = %llu", threads));

			// 1. Single-row aggregate via TryFetch loop (mirrors Python con.execute(...).fetchone()) -> succeeded.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("SELECT count(*) FROM fact"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_started").value ==
				        before.at("coordinator_queries_started").value + 1);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value + 1);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value);
				REQUIRE(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
			}

			// 2. Single-row aggregate via Fetch() with max_streaming_buffer_size = 1 -> succeeded.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT count(*) FROM fact"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value + 1);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value);
			}

			// 3. Ordered BatchedBufferedData LIMIT 1 via Fetch() and TryFetch() with tiny buffer -> succeeded.
			for (const bool use_try_fetch : {false, true}) {
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = true");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT i FROM fact LIMIT 1"));
				auto chunk = use_try_fetch ? fetch_one_chunk_via_try_fetch(stream) : stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value + 1);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value);
			}

			// 4. Abandoned multi-chunk scan with tiny buffer -> cancelled.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT i FROM fact"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() > 0);
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value + 1);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value);
			}

			// 5. Abandoned multi-pipeline GROUP BY (ExchangeSource reaches EOF, root aggregate scan abandoned) ->
			// cancelled.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT i, count(*) FROM fact GROUP BY i"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() > 0);
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value + 1);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value);
			}

			// 6. Client Interrupt() during streaming query -> cancelled.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				auto running = fixture.StartEndlessQuery(client);
				client.Interrupt();
				while (running->Fetch()) {
				}
				REQUIRE(running->HasError());
				running.reset();
				Run(client, "SELECT 1");
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value + 1);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value);
			}

			// 7. Failing streaming query -> failed.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(
				    client.Submit("SELECT ('bad' || c)::INTEGER FROM (SELECT count(*) AS c FROM fact)"));
				REQUIRE(!stream.Fetch());
				REQUIRE(stream.HasError());
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_failed").value ==
				        before.at("coordinator_queries_failed").value + 1);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value);
			}
		}
	}
	Run(coord, "SET threads = 2");
}

TEST_CASE("Cluster config file reading handles directories, short reads, and worker limits (DSK-CLUSTER-019)",
          "[ops][persistence]") {
	TestDirectory dir;

	SECTION("Directory path is rejected with INVALID_CLUSTER_CONFIG instead of raw IOException") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + dir.Path("") + "', false)"),
		             Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
	}

	SECTION("Short-read and unknown-size filesystems are read completely and enforce size cap") {
		class ShortReadHandle : public FileHandle {
		public:
			ShortReadHandle(FileSystem &fs, string path, string payload_p, idx_t max_chunk_p, bool unknown_size_p)
			    : FileHandle(fs, std::move(path), FileFlags::FILE_FLAGS_READ), payload(std::move(payload_p)),
			      max_chunk(max_chunk_p), unknown_size(unknown_size_p) {
			}
			void Close() override {
			}
			string payload;
			idx_t offset = 0;
			idx_t max_chunk;
			bool unknown_size;
		};

		class ShortReadFileSystem : public FileSystem {
		public:
			unordered_map<string, std::tuple<string, idx_t, bool>> files;

			bool CanHandleFile(const string &fpath) override {
				return StringUtil::StartsWith(fpath, "shortread://");
			}
			string GetName() const override {
				return "ShortReadFileSystem";
			}
			unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
			                                optional_ptr<FileOpener> opener) override {
				const auto it = files.find(path);
				if (it == files.end()) {
					throw IOException("missing virtual file " + path);
				}
				return make_uniq<ShortReadHandle>(*this, path, std::get<0>(it->second), std::get<1>(it->second),
				                                  std::get<2>(it->second));
			}
			int64_t GetFileSize(FileHandle &handle) override {
				auto &sh = handle.Cast<ShortReadHandle>();
				return sh.unknown_size ? -1 : static_cast<int64_t>(sh.payload.size());
			}
			int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
				auto &sh = handle.Cast<ShortReadHandle>();
				if (sh.offset >= sh.payload.size() || nr_bytes <= 0) {
					return 0;
				}
				const auto avail = sh.payload.size() - sh.offset;
				const auto take = MinValue<idx_t>(MinValue<idx_t>(avail, static_cast<idx_t>(nr_bytes)), sh.max_chunk);
				std::memcpy(buffer, sh.payload.data() + sh.offset, take);
				sh.offset += take;
				return static_cast<int64_t>(take);
			}
		};

		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		auto vfs = make_uniq<ShortReadFileSystem>();
		const string valid_json = R"({"version":1,"clusters":[{"name":"chunked","workers":["127.0.0.1:7400"]}]})";
		vfs->files["shortread://known.json"] = {valid_json, 7, false};
		vfs->files["shortread://unknown.json"] = {valid_json, 5, true};
		vfs->files["shortread://huge_known.json"] = {string(16ULL * 1024ULL * 1024ULL + 1, ' '), 65536, false};
		vfs->files["shortread://huge.json"] = {string(16ULL * 1024ULL * 1024ULL + 128, ' '), 65536, true};
		db.GetFileSystem().RegisterSubSystem(std::move(vfs));

		Connection conn(db);
		REQUIRE(GetText(conn, "CALL duckskein_load_cluster('shortread://known.json', false)") ==
		        "chunked | ['127.0.0.1:7400']");
		REQUIRE(GetText(conn, "CALL duckskein_load_cluster('shortread://unknown.json', false)") ==
		        "chunked | ['127.0.0.1:7400']");
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('shortread://huge_known.json', false)"),
		             Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('shortread://huge.json', false)"),
		             Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
	}

	SECTION("Configs with excessive worker counts are rejected cleanly before probing") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);

		string json = R"({"version":1,"clusters":[{"name":"huge","workers":[)";
		for (idx_t i = 0; i < 1025; i++) {
			if (i > 0) {
				json += ",";
			}
			json += StringUtil::Format(R"("127.0.0.1:%llu")", 10000 + i);
		}
		json += R"(]}]})";
		const auto path = dir.Path("too_many_workers.json");
		WriteTextFile(path, json);
		REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + path + "', true)"),
		             Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
	}

	SECTION("VerifyWorkers and AskWorkers bound concurrent probe threads") {
		constexpr idx_t TOTAL_WORKERS = 32;
		constexpr idx_t MAX_CONCURRENCY = 16;

		std::mutex gate_lock;
		std::condition_variable gate_cv;
		idx_t in_flight = 0;
		idx_t peak_in_flight = 0;
		idx_t arrived_total = 0;
		bool release = false;

		struct MockProbeWorker {
			unique_ptr<TcpListener> listener;
			std::thread thread;
			string endpoint;
		};
		struct WorkerCleanup {
			std::mutex &lock;
			std::condition_variable &cv;
			bool &release;
			vector<MockProbeWorker> &workers;
			~WorkerCleanup() {
				{
					std::lock_guard<std::mutex> lk(lock);
					release = true;
				}
				cv.notify_all();
				for (auto &w : workers) {
					if (w.listener) {
						w.listener->Stop();
					}
				}
				for (auto &w : workers) {
					if (w.thread.joinable()) {
						w.thread.join();
					}
				}
			}
		};
		vector<MockProbeWorker> workers;
		WorkerCleanup cleanup_guard {gate_lock, gate_cv, release, workers};
		workers.reserve(TOTAL_WORKERS);
		for (idx_t i = 0; i < TOTAL_WORKERS; i++) {
			MockProbeWorker w;
			w.listener = make_uniq<TcpListener>(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			w.endpoint = w.listener->BoundEndpoint().ToString();
			auto *listener_ptr = w.listener.get();
			w.thread = std::thread([&, listener_ptr]() {
				while (auto stream = listener_ptr->Accept()) {
					try {
						Frame frame;
						if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
							continue;
						}
						if (static_cast<MessageType>(frame.type) == MessageType::HELLO) {
							{
								std::unique_lock<std::mutex> lk(gate_lock);
								in_flight++;
								arrived_total++;
								if (in_flight > peak_in_flight) {
									peak_in_flight = in_flight;
								}
								if (arrived_total >= MAX_CONCURRENCY) {
									release = true;
									gate_cv.notify_all();
								}
								gate_cv.wait(lk, [&]() { return release; });
							}
							HelloReply reply;
							reply.build_id = LocalBuildId();
							WriteMessage(*stream, MessageType::HELLO_REPLY, reply);
							{
								std::lock_guard<std::mutex> lk(gate_lock);
								in_flight--;
							}
						}
					} catch (const std::exception &) {
					}
				}
			});
			workers.push_back(std::move(w));
		}

		string json = R"({"version":1,"clusters":[{"name":"bounded","workers":[)";
		for (idx_t i = 0; i < TOTAL_WORKERS; i++) {
			if (i > 0) {
				json += ",";
			}
			json += "\"" + workers[i].endpoint + "\"";
		}
		json += R"(]}]})";
		const auto path = dir.Path("bounded.json");
		WriteTextFile(path, json);

		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		REQUIRE(Rows(*Run(conn, "CALL duckskein_load_cluster('" + path + "', true)")).size() == 1);
		REQUIRE(peak_in_flight <= MAX_CONCURRENCY);
		REQUIRE(peak_in_flight >= 1);

		// Reset and verify AskWorkers (duckskein_workers()) is also bounded to MAX_CONCURRENCY.
		{
			std::lock_guard<std::mutex> lk(gate_lock);
			peak_in_flight = 0;
			arrived_total = 0;
			release = false;
		}
		REQUIRE(Rows(*Run(conn, "SELECT endpoint, available FROM duckskein_workers('bounded')")).size() ==
		        TOTAL_WORKERS);
		REQUIRE(peak_in_flight <= MAX_CONCURRENCY);
	}
}

TEST_CASE("Streaming completion metrics handle CTE, joins, parallel limit, and union limit (DSK-IFACE-015)",
          "[ops][streaming]") {
	OpsFixture fixture(3);
	auto &coord = fixture.cluster.Coordinator();

	auto fetch_one_chunk_via_try_fetch = [](ResultStream &stream) -> unique_ptr<DataChunk> {
		while (true) {
			unique_ptr<DataChunk> chunk;
			auto state = stream.TryFetch(chunk);
			if (chunk) {
				return chunk;
			}
			REQUIRE(state != QueryResultState::EXECUTION_ERROR);
			if (state == QueryResultState::FINISHED) {
				return nullptr;
			}
			state = stream.ExecuteTask();
			if (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE) {
				stream.WaitForTask();
			}
		}
	};

	auto assert_succeeded = [&](const char *label, const auto &before, const auto &after) {
		INFO(label);
		CHECK(after.at("coordinator_queries_started").value == before.at("coordinator_queries_started").value + 1);
		CHECK(after.at("coordinator_queries_succeeded").value == before.at("coordinator_queries_succeeded").value + 1);
		CHECK(after.at("coordinator_queries_cancelled").value == before.at("coordinator_queries_cancelled").value);
		CHECK(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
	};

	auto assert_cancelled = [&](const char *label, const auto &before, const auto &after) {
		INFO(label);
		CHECK(after.at("coordinator_queries_started").value == before.at("coordinator_queries_started").value + 1);
		CHECK(after.at("coordinator_queries_cancelled").value == before.at("coordinator_queries_cancelled").value + 1);
		CHECK(after.at("coordinator_queries_succeeded").value == before.at("coordinator_queries_succeeded").value);
		CHECK(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
	};

	for (const idx_t threads : {idx_t(1), idx_t(4)}) {
		DYNAMIC_SECTION("threads = " << threads) {
			Run(coord, StringUtil::Format("SET threads = %llu", threads));

			// Path A: Coordinator-side materialized CTE direct consumer (IsExternalInput) — projecting a
			// CONSISTENT_WITHIN_QUERY session function (`in_search_path(...)`) keeps the PhysicalCTE on the Coordinator
			// while Workers still scan `fact`.
			// (1) At threads = 1, the single CTE producer thread drains all Workers before pushing the 1-row chunk into
			// BatchedBufferedData, so closing after one Fetch() succeeds; at threads > 1, a scan CTE can emit batch 0
			// while sibling threads still scan other Workers, so full drain (or LIMIT 1) deterministically completes.
			const string coord_i =
			    "CASE WHEN in_search_path(CASE WHEN i IS NULL THEN '' ELSE '' END, 'main') THEN i ELSE i + 1 END AS i";
			if (threads == 1) {
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("WITH t AS MATERIALIZED (SELECT " + coord_i +
				                                  " FROM fact WHERE i = 0) SELECT i FROM t"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path A CTE scan single Fetch (threads=1)", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("WITH t AS MATERIALIZED (SELECT " + coord_i +
				                                  " FROM fact WHERE i = 0) SELECT i FROM t"));
				idx_t rows = 0;
				while (auto chunk = stream.Fetch()) {
					rows += chunk->size();
				}
				REQUIRE(rows == 1);
				stream.Close();
				assert_succeeded("Path A CTE scan drained Fetch", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("WITH t AS MATERIALIZED (SELECT " + coord_i +
				                                  " FROM fact WHERE i = 0) SELECT i FROM t LIMIT 1"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path A CTE scan LIMIT 1 Fetch", before, ReadMetrics(coord));
			}
			// Worker-distributed materialized CTE (multi-consumer + global ORDER BY) completes cleanly when drained.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("WITH t AS MATERIALIZED (SELECT i FROM fact WHERE i < 50) "
				                                  "SELECT a.i FROM t a JOIN t b ON a.i = b.i ORDER BY a.i"));
				idx_t rows = 0;
				while (auto chunk = stream.Fetch()) {
					rows += chunk->size();
				}
				REQUIRE(rows == 50);
				stream.Close();
				assert_succeeded("Worker-distributed multi-consumer materialized CTE drained", before,
				                 ReadMetrics(coord));
			}
			// (2) Aggregate CTE via TryFetch() and Fetch() (with tiny buffer) finishes all Workers before emitting ->
			// succeeded.
			for (const bool use_try_fetch : {false, true}) {
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit(
				    use_try_fetch ? "WITH t AS MATERIALIZED (SELECT count(*) AS c FROM fact) SELECT c + 1 FROM t"
				                  : "WITH t AS MATERIALIZED (SELECT count(*) AS c FROM fact) SELECT c FROM t"));
				auto chunk = use_try_fetch ? fetch_one_chunk_via_try_fetch(stream) : stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded(use_try_fetch ? "Path A CTE aggregate TryFetch" : "Path A CTE aggregate Fetch", before,
				                 ReadMetrics(coord));
			}
			// (3) Multi-producer UNION ALL CTE direct consumer -> succeeded when drained, cancelled if abandoned.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit(
				    "WITH t AS MATERIALIZED (SELECT count(*) AS c FROM fact UNION ALL SELECT count(*) AS c FROM fact) "
				    "SELECT c FROM t"));
				idx_t rows = 0;
				while (auto chunk = stream.Fetch()) {
					rows += chunk->size();
				}
				REQUIRE(rows == 2);
				stream.Close();
				assert_succeeded("Path A multi-producer CTE drained", before, ReadMetrics(coord));
			}

			// Path B: Non-spilled INNER JOIN and non-flipped LEFT JOIN (empty hash-join spill child pipeline).
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_one AS SELECT 0 AS i");
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit(
				    "SELECT l.i, s.c FROM local_one l INNER JOIN (SELECT 0 AS i, count(*) AS c FROM fact) s "
				    "ON l.i = s.i"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path B INNER JOIN aggregate TryFetch", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_one AS SELECT 0 AS i");
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit(
				    "SELECT s.c, l.i FROM (SELECT 0 AS i, count(*) AS c FROM fact) s LEFT JOIN local_one l "
				    "ON s.i = l.i"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path B non-flipped LEFT JOIN aggregate TryFetch", before, ReadMetrics(coord));
			}
			// Flipped LEFT JOIN (-> RIGHT JOIN): full Fetch() and LIMIT 1 TryFetch() (with Projection above
			// StreamingLimit) succeed, while abandoning an unmatched build row before the build-side scan runs MUST
			// count as cancelled.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_one AS SELECT 0 AS i");
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("SELECT l.i, f.i FROM local_one l LEFT JOIN fact f ON l.i = f.i"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path B flipped LEFT JOIN Fetch", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_one AS SELECT 0 AS i");
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(
				    client.Submit("SELECT l.i, f.i FROM local_one l LEFT JOIN fact f ON l.i = f.i LIMIT 1"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path B flipped LEFT JOIN LIMIT 1 TryFetch", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_two AS SELECT * FROM (VALUES (0), (999999)) t(i)");
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT l.i, f.i FROM local_two l LEFT JOIN fact f ON l.i = f.i"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_cancelled("Path B flipped LEFT JOIN abandoned unmatched row", before, ReadMetrics(coord));
			}

			// Path C: Coordinator-side materialized CTE buffered consumer + LIMIT 1 with preserve_insertion_order =
			// false.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				ResultStream stream(
				    client.Submit("WITH t AS MATERIALIZED (SELECT " + coord_i + " FROM fact) SELECT i FROM t LIMIT 1"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path C CTE buffered + LIMIT 1", before, ReadMetrics(coord));
			}

			// Path D1: Parallel PhysicalStreamingLimit over GROUP BY.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("SELECT i, count(*) FROM fact GROUP BY i LIMIT 1"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path D1 parallel GROUP BY LIMIT 1", before, ReadMetrics(coord));
			}

			// Path D2: Ordered UNION ALL + LIMIT 1 (second branch pipeline never runs).
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = true");
				ResultStream stream(client.Submit("(SELECT i FROM fact) UNION ALL (SELECT i FROM fact) LIMIT 1"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Path D2 ordered UNION ALL LIMIT 1", before, ReadMetrics(coord));
			}

			// TOP_N (ORDER BY ... LIMIT 1) and batch LIMIT (WHERE ... LIMIT 1) via TryFetch().
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(client.Submit("SELECT i FROM fact ORDER BY i LIMIT 1"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("TOP_N LIMIT 1 TryFetch", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = true");
				ResultStream stream(client.Submit("SELECT i FROM fact WHERE i >= 0 LIMIT 1"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_succeeded("Batch LIMIT 1 TryFetch", before, ReadMetrics(coord));
			}

			// Multi-chunk StreamingLimit(2500) with tiny buffer: abandoning after 1 chunk -> cancelled;
			// draining all 2500 rows -> succeeded.
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT i FROM fact LIMIT 2500"));
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				REQUIRE(chunk->size() < 2500);
				stream.Close();
				assert_cancelled("Multi-chunk LIMIT 2500 abandoned", before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit("SELECT i FROM fact LIMIT 2500"));
				idx_t total_rows = 0;
				while (total_rows < 2500) {
					auto chunk = stream.Fetch();
					REQUIRE(chunk);
					total_rows += chunk->size();
				}
				REQUIRE(total_rows == 2500);
				stream.Close();
				assert_succeeded("Multi-chunk LIMIT 2500 drained", before, ReadMetrics(coord));
			}

			// Unordered UNION ALL combining a fast branch with a Coordinator INNER JOIN branch must never race
			// IsEmptyHashJoinSpillPipeline() against the join build's Finalize().
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_join_rhs AS SELECT range AS i FROM range(5000)");
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				ResultStream stream(client.Submit(
				    "(SELECT 1 AS c) UNION ALL "
				    "(SELECT l.i AS c FROM local_join_rhs l INNER JOIN (SELECT 0 AS i, count(*) AS c FROM fact) s "
				    "ON l.i = s.i)"));
				idx_t rows = 0;
				while (auto chunk = stream.Fetch()) {
					rows += chunk->size();
				}
				REQUIRE(rows == 2);
				stream.Close();
				assert_succeeded("Unordered UNION ALL fast constant branch + Coordinator INNER JOIN", before,
				                 ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_join_rhs AS SELECT range AS i FROM range(5000)");
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				Run(client, "SET max_streaming_buffer_size = '1B'");
				ResultStream stream(client.Submit(
				    "(SELECT 1 AS c) UNION ALL "
				    "(SELECT l.i AS c FROM local_join_rhs l INNER JOIN (SELECT 0 AS i, count(*) AS c FROM fact) s "
				    "ON l.i = s.i)"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 1);
				stream.Close();
				assert_cancelled("Unordered UNION ALL fast branch abandoned before Coordinator INNER JOIN completes",
				                 before, ReadMetrics(coord));
			}
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_join_rhs AS SELECT range AS i FROM range(5000)");
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				ResultStream stream(client.Submit(
				    "(SELECT count(*) AS c FROM fact) UNION ALL "
				    "(SELECT l.i AS c FROM local_join_rhs l INNER JOIN (SELECT 0 AS i, count(*) AS c FROM fact) s "
				    "ON l.i = s.i)"));
				idx_t rows = 0;
				while (auto chunk = stream.Fetch()) {
					rows += chunk->size();
				}
				REQUIRE(rows == 2);
				stream.Close();
				assert_succeeded("Unordered UNION ALL distributed branch + Coordinator INNER JOIN", before,
				                 ReadMetrics(coord));
			}
			{
				// Unordered UNION ALL with a genuinely spilling Coordinator LEFT JOIN (sink.external = 1 via
				// debug_force_external + ~45 MiB build side > 32 MiB probe_side_requirement) must never probe
				// GetProgress() concurrently with the spill pipeline's PrepareExternalFinalize(), and must classify
				// both full drain (succeeded) and early abandon (cancelled) accurately.
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CALL enable_logging('PhysicalOperator', level = 'debug', storage = 'memory')");
				Run(client, "SET duckskein_execution = 'force'");
				Run(client, "SET preserve_insertion_order = false");
				Run(client, "SET debug_force_external = true");
				ResultStream stream(client.Submit(
				    "(SELECT i AS c FROM fact WHERE i = 0) UNION ALL "
				    "(SELECT length(coalesce(b.pad, '') || l.i::VARCHAR) AS c FROM range(20000) l(i) LEFT JOIN "
				    "(SELECT range AS i, (range::VARCHAR || repeat('x', 9000)) AS pad FROM range(5000)) b "
				    "ON l.i = b.i)"));
				idx_t rows = 0;
				while (auto chunk = stream.Fetch()) {
					rows += chunk->size();
				}
				REQUIRE(rows == 20001);
				stream.Close();
				const auto ext_logs = Run(client, "SELECT count(*) FROM duckdb_logs WHERE message LIKE '%external=1%'");
				const auto ext_chunk = ext_logs->Fetch();
				REQUIRE(ext_chunk);
				REQUIRE(ext_chunk->GetValue(0, 0).GetValue<int64_t>() >= 1);
				Run(client, "CALL disable_logging()");
				assert_succeeded("Unordered UNION ALL distributed branch + spilling Coordinator LEFT JOIN", before,
				                 ReadMetrics(coord));

				// Abandoning after 1 chunk on the same spilling join must stay cancelled (empty_spill stayed false).
				const auto before_abandon = ReadMetrics(coord);
				ResultStream abandon_stream(client.Submit(
				    "(SELECT i AS c FROM fact WHERE i = 0) UNION ALL "
				    "(SELECT length(coalesce(b.pad, '') || l.i::VARCHAR) AS c FROM range(20000) l(i) LEFT JOIN "
				    "(SELECT range AS i, (range::VARCHAR || repeat('x', 9000)) AS pad FROM range(5000)) b "
				    "ON l.i = b.i)"));
				auto first_chunk = fetch_one_chunk_via_try_fetch(abandon_stream);
				REQUIRE(first_chunk);
				REQUIRE(first_chunk->size() > 0);
				abandon_stream.Close();
				assert_cancelled("Unordered UNION ALL distributed branch + spilling Coordinator LEFT JOIN abandoned",
				                 before_abandon, ReadMetrics(coord));
			}
		}
	}
	Run(coord, "SET threads = 2");
}

TEST_CASE("DUCKSKEIN_CLUSTER_CONFIG startup auto-load merges env overrides before validation and binding "
          "(DSK-CLUSTER-019)",
          "[ops][persistence]") {
	TestDirectory dir;
	const TestCertificates certs;
	const auto node_tls = certs.Node();

	SECTION("Env mTLS overrides replace foreign/empty JSON certs and beat JSON insecure_plaintext before bind") {
		const auto cfg_path = dir.Path("foreign_and_plain.json");
		WriteTextFile(cfg_path, R"({
			"version": 1,
			"tls": {
				"cert_path": "/nonexistent/other-host.pem",
				"key_path": "/nonexistent/other-host.key",
				"ca_path": "/nonexistent/other-host-ca.pem",
				"insecure_plaintext": true
			},
			"worker_endpoint": "127.0.0.1:0",
			"max_concurrent_queries": 99,
			"clusters": [{"name": "c", "workers": ["192.0.2.1:7400"]}]
		})");

		DuckDB db(nullptr);
		{
			ScopedEnvVar env_cfg("DUCKSKEIN_CLUSTER_CONFIG", cfg_path);
			ScopedEnvVar env_cert("DUCKSKEIN_TLS_CERT_PATH", node_tls.tls_cert_path);
			ScopedEnvVar env_key("DUCKSKEIN_TLS_KEY_PATH", node_tls.tls_key_path);
			ScopedEnvVar env_ca("DUCKSKEIN_TLS_CA_PATH", node_tls.tls_ca_path);
			ScopedEnvVar env_plain("DUCKSKEIN_INSECURE_PLAINTEXT", "false");
			ScopedEnvVar env_max_q("DUCKSKEIN_MAX_CONCURRENT_QUERIES", "7");
			db.LoadStaticExtension<DuckskeinExtension>();
		}
		Connection conn(db);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_cert_path')") == node_tls.tls_cert_path);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_key_path')") == node_tls.tls_key_path);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_ca_path')") == node_tls.tls_ca_path);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_insecure_plaintext')") == "false");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "7");

		const auto bound_ep = ClusterManager::Get(*db.instance)->WorkerEndpoint();
		REQUIRE(!bound_ep.empty());

		// Plaintext client MUST be rejected while mTLS client MUST succeed on the directly bound Worker.
		DuckDB plain_client_db(nullptr);
		plain_client_db.LoadStaticExtension<DuckskeinExtension>();
		Connection plain_conn(plain_client_db);
		Run(plain_conn, "CALL duckskein_start_worker('127.0.0.1:0')");
		Run(plain_conn, "CALL duckskein_create_cluster('probe')");
		REQUIRE_THAT(GetError(plain_conn, "CALL duckskein_add_worker('probe', '" + bound_ep + "')"),
		             Contains("WORKER_UNAVAILABLE"));

		DuckDB tls_client_db(nullptr);
		tls_client_db.LoadStaticExtension<DuckskeinExtension>();
		Connection tls_conn(tls_client_db);
		Run(tls_conn, "SET GLOBAL duckskein_tls_cert_path = '" + node_tls.tls_cert_path + "'");
		Run(tls_conn, "SET GLOBAL duckskein_tls_key_path = '" + node_tls.tls_key_path + "'");
		Run(tls_conn, "SET GLOBAL duckskein_tls_ca_path = '" + node_tls.tls_ca_path + "'");
		Run(tls_conn, "CALL duckskein_start_worker('127.0.0.1:0')");
		Run(tls_conn, "CALL duckskein_create_cluster('probe')");
		REQUIRE_NOTHROW(Run(tls_conn, "CALL duckskein_add_worker('probe', '" + bound_ep + "')"));
		Run(conn, "CALL duckskein_stop_worker(1000)");
	}

	SECTION("Env DUCKSKEIN_INSECURE_PLAINTEXT=true clears JSON TLS paths so plaintext takes effect") {
		const auto cfg_path = dir.Path("valid_tls.json");
		WriteTextFile(cfg_path,
		              StringUtil::Format(R"({
			"version": 1,
			"tls": {
				"cert_path": "%s",
				"key_path": "%s",
				"ca_path": "%s",
				"insecure_plaintext": false
			},
			"worker_endpoint": "127.0.0.1:0",
			"clusters": [{"name": "dev", "workers": ["192.0.2.1:7400"]}]
		})",
		                                 node_tls.tls_cert_path, node_tls.tls_key_path, node_tls.tls_ca_path));

		DuckDB db(nullptr);
		{
			ScopedEnvVar env_cfg("DUCKSKEIN_CLUSTER_CONFIG", cfg_path);
			ScopedEnvVar env_plain("DUCKSKEIN_INSECURE_PLAINTEXT", "true");
			db.LoadStaticExtension<DuckskeinExtension>();
		}
		Connection conn(db);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_insecure_plaintext')") == "true");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_cert_path')") == "");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_key_path')") == "");
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_tls_ca_path')") == "");

		const auto bound_ep = ClusterManager::Get(*db.instance)->WorkerEndpoint();
		REQUIRE(!bound_ep.empty());

		// Plaintext client MUST succeed now that JSON certs were cleared by the plaintext override.
		DuckDB plain_client_db(nullptr);
		plain_client_db.LoadStaticExtension<DuckskeinExtension>();
		Connection plain_conn(plain_client_db);
		Run(plain_conn, "CALL duckskein_start_worker('127.0.0.1:0')");
		Run(plain_conn, "CALL duckskein_create_cluster('probe')");
		REQUIRE_NOTHROW(Run(plain_conn, "CALL duckskein_add_worker('probe', '" + bound_ep + "')"));
		Run(conn, "CALL duckskein_stop_worker(1000)");
	}

	SECTION("Invalid startup override env vars fail with INVALID_CLUSTER_CONFIG and SQL load ignores env overrides") {
		const auto cfg_path = dir.Path("minimal.json");
		WriteTextFile(cfg_path, R"({"version":1,"max_concurrent_queries":3,"clusters":[]})");

		{
			ScopedEnvVar env_cfg("DUCKSKEIN_CLUSTER_CONFIG", cfg_path);
			ScopedEnvVar env_plain("DUCKSKEIN_INSECURE_PLAINTEXT", "maybe");
			DuckDB db(nullptr);
			REQUIRE_THROWS_WITH(db.LoadStaticExtension<DuckskeinExtension>(),
			                    Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		}
		{
			ScopedEnvVar env_cfg("DUCKSKEIN_CLUSTER_CONFIG", cfg_path);
			ScopedEnvVar env_max_q("DUCKSKEIN_MAX_CONCURRENT_QUERIES", "-5");
			DuckDB db(nullptr);
			REQUIRE_THROWS_WITH(db.LoadStaticExtension<DuckskeinExtension>(),
			                    Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		}
		{
			ScopedEnvVar env_cfg("DUCKSKEIN_CLUSTER_CONFIG", cfg_path);
			ScopedEnvVar env_max_q("DUCKSKEIN_MAX_CONCURRENT_QUERIES", "99999999999999999999999999999");
			DuckDB db(nullptr);
			REQUIRE_THROWS_WITH(db.LoadStaticExtension<DuckskeinExtension>(),
			                    Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		}
		{
			// SQL CALL duckskein_load_cluster() MUST ignore env overrides (only startup auto-load reads them).
			ScopedEnvVar env_max_q("DUCKSKEIN_MAX_CONCURRENT_QUERIES", "99");
			DuckDB db(nullptr);
			db.LoadStaticExtension<DuckskeinExtension>();
			Connection conn(db);
			Run(conn, "CALL duckskein_load_cluster('" + cfg_path + "', false)");
			REQUIRE(GetText(conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "3");
		}
	}
}

TEST_CASE("CoordinatorStage broadcast join hitting Worker admission limit reports RESOURCE_EXHAUSTED without "
          "blacklisting (DSK-FAIL-014)",
          "[ops][admission]") {
	OpsFixture fixture(3);
	auto &coord = fixture.cluster.Coordinator();
	Connection w1(fixture.cluster.Instance(1));
	Run(w1, "SET GLOBAL duckskein_max_concurrent_queries = 1");

	Connection holder(fixture.cluster.Instance(0));
	auto endless = fixture.StartEndlessQuery(holder);
	REQUIRE(fixture.ActiveQueries(1) == "1");

	Connection contender(fixture.cluster.Instance(0));
	Run(contender, "CREATE TEMP TABLE local_bcast AS SELECT range AS i, repeat('v', 512) AS pad FROM range(3000)");
	Run(contender, "SET duckskein_execution = 'force'");

	// Verify the broadcast join plan broadcasts local_bcast from the Coordinator (Exchange 0) to Workers (Exchange 1).
	const string bcast_sql = "SELECT count(*) FROM dim d JOIN local_bcast b ON d.i = b.i AND length(b.pad) > 0";
	const string empty_sql = "SELECT count(*) FROM dim d JOIN local_bcast b ON d.i = b.i AND hash(b.i) = 0";
	const auto explain = GetText(contender, "EXPLAIN " + bcast_sql);
	REQUIRE_THAT(explain, Contains("Exchange: 0") && Contains("Exchange: 1") && Contains("local_bcast"));
	const auto empty_explain = GetText(contender, "EXPLAIN " + empty_sql);
	REQUIRE_THAT(empty_explain, Contains("Exchange: 0") && Contains("Exchange: 1") && Contains("local_bcast"));

	const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);
	for (idx_t iter = 0; iter < 15; iter++) {
		const auto err = GetError(contender, bcast_sql);
		INFO("non-empty broadcast iter=" << iter << " err=" << err);
		REQUIRE_THAT(err, Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
		REQUIRE_THAT(err, !Contains("WORKER_LOST"));
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 3);
	}
	for (idx_t iter = 0; iter < 5; iter++) {
		const auto err = GetError(contender, empty_sql);
		INFO("empty broadcast iter=" << iter << " err=" << err);
		REQUIRE_THAT(err, Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
		REQUIRE_THAT(err, !Contains("WORKER_LOST"));
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 3);
	}

	endless.reset();
	Run(holder, "SELECT 1");
	REQUIRE(GetText(contender, bcast_sql) == "3000");

	// Deterministic delayed-rejection peer: waits until the sibling real Worker admits START_QUERY before rejecting
	// with RESOURCE_EXHAUSTED and closing its socket. Because CoordinatorStage waits for QUERY_READY before sending
	// EXCHANGE_ROWS, no unread bytes remain in the peer's receive buffer (preventing kernel TCP RST / WORKER_LOST).
	{
		std::atomic<bool> saw_unexpected_frame {false};
		TcpListener mock_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto mock_ep = mock_listener.BoundEndpoint().ToString();
		std::thread mock_thread([&]() {
			while (auto stream = mock_listener.Accept()) {
				try {
					Frame frame;
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						continue;
					}
					const auto type = static_cast<MessageType>(frame.type);
					if (type == MessageType::HELLO) {
						HelloReply reply;
						reply.build_id = LocalBuildId();
						WriteMessage(*stream, MessageType::HELLO_REPLY, reply);
					} else if (type == MessageType::START_QUERY) {
						// Wait until real Worker 0 has admitted the query (so CoordinatorStage has had time to run),
						// then reject with RESOURCE_EXHAUSTED and immediately close without reading more frames.
						while (ClusterManager::Get(*fixture.cluster.Instance(0).instance)->ActiveWorkerQueries() == 0) {
							std::this_thread::yield();
						}
						Frame extra;
						try {
							if (stream->ReadFrame(Allocator::DefaultAllocator(), extra, /*timeout_ms=*/20)) {
								saw_unexpected_frame.store(true);
							}
						} catch (const ConnectionException &) {
							// Expected: no premature EXCHANGE_ROWS arrived before QUERY_READY.
						}
						const auto err = MakeDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED,
						                                    "MAX_CONCURRENT_QUERIES_EXCEEDED", "busy");
						WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {err});
					}
				} catch (const std::exception &) {
				}
			}
		});
		struct ListenerGuard {
			TcpListener &listener;
			std::thread &thread;
			~ListenerGuard() {
				listener.Stop();
				if (thread.joinable()) {
					thread.join();
				}
			}
		} mock_guard {mock_listener, mock_thread};

		Run(coord, "CALL duckskein_add_worker('test', '" + mock_ep + "')");
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 4);
		const auto err = GetError(contender, bcast_sql);
		REQUIRE_THAT(err, Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
		REQUIRE_THAT(err, !Contains("WORKER_LOST"));
		REQUIRE(!saw_unexpected_frame.load());
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 4);
		Run(coord, "CALL duckskein_remove_worker('test', '" + mock_ep + "')");
	}
}

TEST_CASE("CoordinatorStage ready gate and FinishStage send zero frames when Worker fails before QUERY_READY "
          "(DSK-FAIL-014)",
          "[ops][admission]") {
	std::mutex gate_lock;
	std::condition_variable gate_cv;
	bool start_received = false;
	bool send_failure = false;
	bool send_ready = false;
	bool done_reading = false;
	vector<MessageType> received_after_start;

	TcpListener mock_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	const auto mock_ep = mock_listener.BoundEndpoint().ToString();
	std::thread mock_thread([&]() {
		while (auto stream = mock_listener.Accept()) {
			try {
				Frame frame;
				if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
					continue;
				}
				if (static_cast<MessageType>(frame.type) != MessageType::START_QUERY) {
					continue;
				}
				bool reject = false;
				{
					std::unique_lock<std::mutex> lk(gate_lock);
					start_received = true;
					gate_cv.notify_all();
					gate_cv.wait(lk, [&]() { return send_failure || send_ready; });
					reject = send_failure;
				}
				if (reject) {
					const auto err = MakeDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED,
					                                    "MAX_CONCURRENT_QUERIES_EXCEEDED", "busy");
					WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {err});
				} else {
					stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
					                   Link::DEFAULT_TIMEOUT_MS);
				}
				while (stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
					const auto msg_type = static_cast<MessageType>(frame.type);
					{
						std::lock_guard<std::mutex> lk(gate_lock);
						received_after_start.push_back(msg_type);
					}
					if (msg_type == MessageType::STOP_QUERY) {
						stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
						                   Link::DEFAULT_TIMEOUT_MS);
						break;
					}
				}
				{
					std::lock_guard<std::mutex> lk(gate_lock);
					done_reading = true;
				}
				gate_cv.notify_all();
			} catch (const std::exception &) {
			}
		}
	});
	struct ListenerGuard {
		std::mutex &lock;
		std::condition_variable &cv;
		bool &send_failure;
		TcpListener &listener;
		std::thread &thread;
		~ListenerGuard() {
			{
				std::lock_guard<std::mutex> lk(lock);
				send_failure = true;
			}
			cv.notify_all();
			listener.Stop();
			if (thread.joinable()) {
				thread.join();
			}
		}
	} guard {gate_lock, gate_cv, send_failure, mock_listener, mock_thread};

	DuckDB db(nullptr);
	db.LoadStaticExtension<DuckskeinExtension>();
	Connection conn(db);
	ResultStream active_stmt(conn.Submit("SELECT 1"));

	auto plan = make_shared_ptr<DistributedPlan>();
	plan->cluster_name = "unit";
	plan->workers = {mock_ep};
	Stage stage;
	stage.id = 0;
	stage.participants = {plan->Coordinator()};
	plan->stages.push_back(std::move(stage));
	Exchange exchange;
	exchange.id = 0;
	exchange.producers = {plan->Coordinator()};
	exchange.consumers = {0};
	exchange.types = {LogicalType::BIGINT};
	plan->exchanges.push_back(std::move(exchange));

	auto &ctx = *conn.context;
	auto state = CoordinatorState::Get(ctx);
	auto query = state->GetQuery(ctx, plan);

	{
		std::unique_lock<std::mutex> lk(gate_lock);
		gate_cv.wait(lk, [&]() { return start_received; });
	}

	PhysicalPlan phys_plan(Allocator::DefaultAllocator());
	auto &dummy_rest = phys_plan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, 1);
	auto &dummy_root = phys_plan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::BIGINT}, 1);
	vector<CoordinatorStageInput> stage_inputs {{dummy_root, 0}};
	auto &coord_stage =
	    phys_plan.Make<CoordinatorStage>(dummy_rest, std::move(stage_inputs), plan).Cast<CoordinatorStage>();
	const auto &stage_sink = coord_stage.GetChildren()[1].get();

	auto gstate = stage_sink.GetGlobalSinkState(ctx);
	ThreadContext thread_ctx(ctx);
	ExecutionContext exec_ctx(ctx, thread_ctx, nullptr);
	auto lstate = stage_sink.GetLocalSinkState(exec_ctx);

	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
	chunk.data[0].SetValue(0, Value::BIGINT(42));
	chunk.SetChildCardinality(1);

	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	InterruptState waiter(signal);

	// Before QUERY_READY, WaitUntilReady returns BLOCKED, Sink/Combine block, and FinishStage sends nothing.
	REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::BLOCKED);
	OperatorSinkInput sink_input {*gstate, *lstate, waiter};
	REQUIRE(stage_sink.Sink(exec_ctx, chunk, sink_input) == SinkResultType::BLOCKED);
	OperatorSinkCombineInput combine_input {*gstate, *lstate, waiter};
	REQUIRE(stage_sink.Combine(exec_ctx, combine_input) == SinkCombineResultType::BLOCKED);
	query->FinishStage(0);
	REQUIRE(query->GetOutput(0)->BytesSent() == 0);

	// Worker rejects with RESOURCE_EXHAUSTED before QUERY_READY.
	{
		std::lock_guard<std::mutex> lk(gate_lock);
		send_failure = true;
	}
	gate_cv.notify_all();
	signal->Await();

	// After failure, WaitUntilReady returns FAILED, Sink/Combine return FINISHED without sending, and FinishStage
	// sends nothing.
	REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::FAILED);
	REQUIRE(stage_sink.Sink(exec_ctx, chunk, sink_input) == SinkResultType::FINISHED);
	REQUIRE(stage_sink.Combine(exec_ctx, combine_input) == SinkCombineResultType::FINISHED);
	query->FinishStage(0);
	REQUIRE(query->GetOutput(0)->BytesSent() == 0);

	gstate.reset();
	query.reset();
	state->StatementEnd(ctx, nullptr);
	active_stmt.Close();

	{
		std::unique_lock<std::mutex> lk(gate_lock);
		gate_cv.wait(lk, [&]() { return done_reading; });
		for (const auto msg : received_after_start) {
			REQUIRE(msg != MessageType::EXCHANGE_ROWS);
			REQUIRE(msg != MessageType::EXCHANGE_END);
		}
	}

	// Second query on the same mock Worker: QUERY_READY transitions WaitUntilReady to READY and allows Sink/Combine/
	// FinishStage to send EXCHANGE_ROWS and EXCHANGE_END.
	{
		std::lock_guard<std::mutex> lk(gate_lock);
		start_received = false;
		send_failure = false;
		send_ready = false;
		done_reading = false;
		received_after_start.clear();
	}
	ResultStream active_ready(conn.Submit("SELECT 1"));
	auto ready_query = state->GetQuery(ctx, plan);
	{
		std::unique_lock<std::mutex> lk(gate_lock);
		gate_cv.wait(lk, [&]() { return start_received; });
	}
	auto ready_signal = make_shared_ptr<InterruptDoneSignalState>();
	InterruptState ready_waiter(ready_signal);
	REQUIRE(ready_query->WaitUntilReady(ready_waiter) == CoordinatorQuery::ReadyState::BLOCKED);
	{
		std::lock_guard<std::mutex> lk(gate_lock);
		send_ready = true;
	}
	gate_cv.notify_all();
	ready_signal->Await();
	REQUIRE(ready_query->WaitUntilReady(ready_waiter) == CoordinatorQuery::ReadyState::READY);

	auto ready_gstate = stage_sink.GetGlobalSinkState(ctx);
	auto ready_lstate = stage_sink.GetLocalSinkState(exec_ctx);
	OperatorSinkInput ready_sink_input {*ready_gstate, *ready_lstate, ready_waiter};
	OperatorSinkCombineInput ready_combine_input {*ready_gstate, *ready_lstate, ready_waiter};
	REQUIRE(stage_sink.Sink(exec_ctx, chunk, ready_sink_input) == SinkResultType::NEED_MORE_INPUT);
	REQUIRE(stage_sink.Combine(exec_ctx, ready_combine_input) == SinkCombineResultType::FINISHED);
	ready_query->FinishStage(0);
	const auto bytes_after_finish = ready_query->GetOutput(0)->BytesSent();
	REQUIRE(bytes_after_finish > 0);

	// When all consumers close while the query is still READY, Combine returns FINISHED without sending.
	ready_query->GetOutput(0)->CloseConsumer(0);
	auto closed_lstate = stage_sink.GetLocalSinkState(exec_ctx);
	OperatorSinkCombineInput closed_combine_input {*ready_gstate, *closed_lstate, ready_waiter};
	REQUIRE(stage_sink.Combine(exec_ctx, closed_combine_input) == SinkCombineResultType::FINISHED);
	REQUIRE(ready_query->GetOutput(0)->BytesSent() == bytes_after_finish);

	ready_gstate.reset();
	ready_query.reset();
	state->StatementEnd(ctx, nullptr);
	active_ready.Close();

	{
		std::unique_lock<std::mutex> lk(gate_lock);
		gate_cv.wait(lk, [&]() { return done_reading; });
		REQUIRE(std::find(received_after_start.begin(), received_after_start.end(), MessageType::EXCHANGE_ROWS) !=
		        received_after_start.end());
		REQUIRE(std::find(received_after_start.begin(), received_after_start.end(), MessageType::EXCHANGE_END) !=
		        received_after_start.end());
	}
}

TEST_CASE("Runtime filter frames wait for QUERY_READY and do not blacklist rejecting Workers (DSK-FAIL-014)",
          "[ops][admission]") {
	SECTION("Coordinator RIGHT JOIN runtime filter waits for QUERY_READY on delayed-rejection and overloaded Workers") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();
		const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);

		Connection contender(fixture.cluster.Instance(0));
		Run(contender, "CREATE TEMP TABLE local_keys AS SELECT range AS i FROM range(200)");
		Run(contender, "SET duckskein_execution = 'force'");

		const string rf_sql = "SELECT count(*) FROM fact f RIGHT JOIN (SELECT i FROM local_keys WHERE i < 100) s "
		                      "ON f.i = s.i";
		const auto explain = GetText(contender, "EXPLAIN " + rf_sql);
		REQUIRE_THAT(explain, Contains("Exchange: 0") && Contains("RIGHT") && Contains("local_keys"));

		// Verify the query runs cleanly on the healthy cluster and builds a Coordinator-side runtime filter.
		{
			const auto before = ReadMetrics(coord);
			REQUIRE(GetText(contender, rf_sql) == "100");
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("runtime_filters_built").value == before.at("runtime_filters_built").value + 1);
			REQUIRE(after.at("runtime_filter_bytes_sent").value > before.at("runtime_filter_bytes_sent").value);
		}

		// Delayed-rejection mock Worker: waits until real Worker 0 admits START_QUERY (giving the Coordinator's local
		// build pipeline time to build the runtime filter), checks that zero frames arrive before QUERY_READY, then
		// rejects with RESOURCE_EXHAUSTED and closes immediately.
		{
			std::atomic<bool> saw_unexpected_frame {false};
			std::atomic<uint16_t> unexpected_type {0};
			TcpListener mock_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			const auto mock_ep = mock_listener.BoundEndpoint().ToString();
			std::thread mock_thread([&]() {
				while (auto stream = mock_listener.Accept()) {
					try {
						Frame frame;
						if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
							continue;
						}
						const auto type = static_cast<MessageType>(frame.type);
						if (type == MessageType::HELLO) {
							HelloReply reply;
							reply.build_id = LocalBuildId();
							WriteMessage(*stream, MessageType::HELLO_REPLY, reply);
						} else if (type == MessageType::START_QUERY) {
							while (ClusterManager::Get(*fixture.cluster.Instance(0).instance)->ActiveWorkerQueries() ==
							       0) {
								std::this_thread::yield();
							}
							Frame extra;
							try {
								if (stream->ReadFrame(Allocator::DefaultAllocator(), extra, /*timeout_ms=*/50)) {
									unexpected_type.store(extra.type);
									saw_unexpected_frame.store(true);
								}
							} catch (const ConnectionException &) {
								// Expected: no premature RUNTIME_FILTER arrived before QUERY_READY.
							}
							const auto err = MakeDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED,
							                                    "MAX_CONCURRENT_QUERIES_EXCEEDED", "busy");
							WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {err});
						}
					} catch (const std::exception &) {
					}
				}
			});
			struct ListenerGuard {
				TcpListener &listener;
				std::thread &thread;
				~ListenerGuard() {
					listener.Stop();
					if (thread.joinable()) {
						thread.join();
					}
				}
			} mock_guard {mock_listener, mock_thread};

			Run(coord, "CALL duckskein_add_worker('test', '" + mock_ep + "')");
			REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 4);
			const auto before = ReadMetrics(coord);
			const auto err = GetError(contender, rf_sql);
			const auto after = ReadMetrics(coord);
			INFO("err=" << err << " unexpected_type=" << unexpected_type.load());
			REQUIRE_THAT(err,
			             Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
			REQUIRE_THAT(err, !Contains("WORKER_LOST"));
			REQUIRE(!saw_unexpected_frame.load());
			REQUIRE(after.at("runtime_filters_built").value == before.at("runtime_filters_built").value);
			REQUIRE(after.at("runtime_filter_bytes_sent").value == before.at("runtime_filter_bytes_sent").value);
			REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 4);
			Run(coord, "CALL duckskein_remove_worker('test', '" + mock_ep + "')");
		}

		// Live 3-Worker admission test: Worker 1 at limit 1 holding a slow query must reject the RIGHT JOIN
		// runtime-filter query with RESOURCE_EXHAUSTED, never WORKER_LOST, and keep all 3 Workers available.
		Connection w1(fixture.cluster.Instance(1));
		Run(w1, "SET GLOBAL duckskein_max_concurrent_queries = 1");
		Connection holder(fixture.cluster.Instance(0));
		auto endless = fixture.StartEndlessQuery(holder);
		REQUIRE(fixture.ActiveQueries(1) == "1");

		for (idx_t iter = 0; iter < 15; iter++) {
			const auto err = GetError(contender, rf_sql);
			INFO("live right join runtime filter iter=" << iter << " err=" << err);
			REQUIRE_THAT(err,
			             Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
			REQUIRE_THAT(err, !Contains("WORKER_LOST"));
			REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 3);
		}

		endless.reset();
		Run(holder, "SELECT 1");
		REQUIRE(GetText(contender, rf_sql) == "100");
	}

	SECTION("CoordinatorQuery AddFilterKeys queues before QUERY_READY, drops on failure, and flushes on QUERY_READY") {
		std::mutex gate_lock;
		std::condition_variable gate_cv;
		bool start_received = false;
		bool send_failure = false;
		bool send_ready = false;
		bool send_late_ready_after_failure = false;
		bool done_reading = false;
		vector<MessageType> received_after_start;

		TcpListener mock_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto mock_ep = mock_listener.BoundEndpoint().ToString();
		std::thread mock_thread([&]() {
			while (auto stream = mock_listener.Accept()) {
				try {
					Frame frame;
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						continue;
					}
					if (static_cast<MessageType>(frame.type) != MessageType::START_QUERY) {
						continue;
					}
					bool reject = false;
					bool late_ready = false;
					{
						std::unique_lock<std::mutex> lk(gate_lock);
						start_received = true;
						gate_cv.notify_all();
						gate_cv.wait(lk, [&]() { return send_failure || send_ready; });
						reject = send_failure;
						late_ready = send_late_ready_after_failure;
					}
					if (reject) {
						const auto err = MakeDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED,
						                                    "MAX_CONCURRENT_QUERIES_EXCEEDED", "busy");
						WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {err});
						if (late_ready) {
							stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
							                   Link::DEFAULT_TIMEOUT_MS);
						}
					} else {
						stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
						                   Link::DEFAULT_TIMEOUT_MS);
					}
					while (stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						const auto msg_type = static_cast<MessageType>(frame.type);
						{
							std::lock_guard<std::mutex> lk(gate_lock);
							received_after_start.push_back(msg_type);
						}
						if (msg_type == MessageType::STOP_QUERY) {
							stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
							                   Link::DEFAULT_TIMEOUT_MS);
							break;
						}
					}
					{
						std::lock_guard<std::mutex> lk(gate_lock);
						done_reading = true;
					}
					gate_cv.notify_all();
				} catch (const std::exception &) {
				}
			}
		});
		struct ListenerGuard {
			std::mutex &lock;
			std::condition_variable &cv;
			bool &send_failure;
			TcpListener &listener;
			std::thread &thread;
			~ListenerGuard() {
				{
					std::lock_guard<std::mutex> lk(lock);
					send_failure = true;
				}
				cv.notify_all();
				listener.Stop();
				if (thread.joinable()) {
					thread.join();
				}
			}
		} guard {gate_lock, gate_cv, send_failure, mock_listener, mock_thread};

		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		Connection metrics_conn(db);
		auto &ctx = *conn.context;
		auto state = CoordinatorState::Get(ctx);

		auto plan = make_shared_ptr<DistributedPlan>();
		plan->cluster_name = "unit";
		plan->workers = {mock_ep};
		Stage stage;
		stage.id = 0;
		stage.participants = {0};
		stage.plans = {""};
		plan->stages.push_back(std::move(stage));
		Exchange exchange;
		exchange.id = 0;
		exchange.producers = {0};
		exchange.consumers = {plan->Coordinator()};
		exchange.types = {LogicalType::BIGINT};
		plan->exchanges.push_back(std::move(exchange));
		for (uint32_t fid = 0; fid < 2; fid++) {
			RuntimeFilter rf;
			rf.id = fid;
			rf.targets.push_back({0, optional_idx(), 0});
			plan->filters.push_back(std::move(rf));
		}

		auto make_filter = [](int64_t key) {
			auto f = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::BIGINT, 1);
			f->AddBounds(Value::BIGINT(key), Value::BIGINT(key));
			return f;
		};

		// Query 1: AddFilterKeys before QUERY_READY queues without sending or recording metrics; rejecting before
		// QUERY_READY discards pending_filters, ignores a late QUERY_READY, and drops post-failure AddFilterKeys.
		{
			const auto before = ReadMetrics(metrics_conn);
			ResultStream active_stmt(conn.Submit("SELECT 1"));
			auto query = state->GetQuery(ctx, plan);
			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return start_received; });
			}
			auto signal = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState waiter(signal);
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::BLOCKED);

			query->AddFilterKeys(plan->Coordinator(), RuntimeFilterMessage {0, make_filter(7)});
			{
				const auto mid = ReadMetrics(metrics_conn);
				REQUIRE(mid.at("runtime_filters_built").value == before.at("runtime_filters_built").value);
				REQUIRE(mid.at("runtime_filter_bytes_sent").value == before.at("runtime_filter_bytes_sent").value);
			}

			{
				std::lock_guard<std::mutex> lk(gate_lock);
				send_late_ready_after_failure = true;
				send_failure = true;
			}
			gate_cv.notify_all();
			signal->Await();
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::FAILED);

			// Post-failure AddFilterKeys must drop cleanly without sending or incrementing metrics.
			query->AddFilterKeys(plan->Coordinator(), RuntimeFilterMessage {1, make_filter(9)});

			query.reset();
			state->StatementEnd(ctx, nullptr);
			active_stmt.Close();

			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return done_reading; });
				for (const auto msg : received_after_start) {
					REQUIRE(msg != MessageType::RUNTIME_FILTER);
					REQUIRE(msg != MessageType::RUN_QUERY);
				}
			}
			const auto after = ReadMetrics(metrics_conn);
			REQUIRE(after.at("runtime_filters_built").value == before.at("runtime_filters_built").value);
			REQUIRE(after.at("runtime_filter_bytes_sent").value == before.at("runtime_filter_bytes_sent").value);
		}

		// Query 2: AddFilterKeys before QUERY_READY flushes right after RUN_QUERY once QUERY_READY arrives, and a
		// subsequent AddFilterKeys after QUERY_READY sends immediately.
		{
			{
				std::lock_guard<std::mutex> lk(gate_lock);
				start_received = false;
				send_failure = false;
				send_ready = false;
				send_late_ready_after_failure = false;
				done_reading = false;
				received_after_start.clear();
			}
			const auto before = ReadMetrics(metrics_conn);
			ResultStream active_stmt(conn.Submit("SELECT 1"));
			auto query = state->GetQuery(ctx, plan);
			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return start_received; });
			}
			auto signal = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState waiter(signal);
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::BLOCKED);

			query->AddFilterKeys(plan->Coordinator(), RuntimeFilterMessage {0, make_filter(11)});
			{
				const auto mid = ReadMetrics(metrics_conn);
				REQUIRE(mid.at("runtime_filters_built").value == before.at("runtime_filters_built").value);
			}

			{
				std::lock_guard<std::mutex> lk(gate_lock);
				send_ready = true;
			}
			gate_cv.notify_all();
			signal->Await();
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::READY);

			const auto after_flush = ReadMetrics(metrics_conn);
			REQUIRE(after_flush.at("runtime_filters_built").value == before.at("runtime_filters_built").value + 1);
			REQUIRE(after_flush.at("runtime_filter_bytes_sent").value > before.at("runtime_filter_bytes_sent").value);

			// Second filter after QUERY_READY sends immediately and updates metrics.
			query->AddFilterKeys(plan->Coordinator(), RuntimeFilterMessage {1, make_filter(13)});
			const auto after_second = ReadMetrics(metrics_conn);
			REQUIRE(after_second.at("runtime_filters_built").value == before.at("runtime_filters_built").value + 2);
			REQUIRE(after_second.at("runtime_filter_bytes_sent").value >
			        after_flush.at("runtime_filter_bytes_sent").value);

			query.reset();
			state->StatementEnd(ctx, nullptr);
			active_stmt.Close();

			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return done_reading; });
				REQUIRE(received_after_start.size() >= 3);
				REQUIRE(received_after_start[0] == MessageType::RUN_QUERY);
				REQUIRE(received_after_start[1] == MessageType::RUNTIME_FILTER);
				REQUIRE(received_after_start[2] == MessageType::RUNTIME_FILTER);
			}
		}
	}
}

TEST_CASE("Exchange close frames wait for QUERY_READY and do not blacklist rejecting Workers (DSK-FAIL-014)",
          "[ops][admission]") {
	SECTION("Coordinator UNION ALL failure with UnorderedExchangeInput sends zero EXCHANGE_CLOSE before QUERY_READY") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();
		const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);

		Connection contender(fixture.cluster.Instance(0));
		Run(contender, "SET preserve_insertion_order = false");
		Run(contender, "SET duckskein_execution = 'force'");
		Run(contender, "SET threads = 4");

		const string union_sql = "SELECT ('x' || range)::INTEGER FROM range(1) UNION ALL SELECT i FROM fact";

		// Delayed-rejection mock Worker: accepts START_QUERY, waits briefly to observe any premature EXCHANGE_CLOSE
		// frame sent while the Coordinator's local UNION ALL branch fails, then rejects with RESOURCE_EXHAUSTED (or
		// acknowledges STOP_QUERY if teardown already began). Must observe zero EXCHANGE_CLOSE frames and remain
		// available.
		std::atomic<bool> saw_exchange_close {false};
		std::atomic<idx_t> starts_seen {0};
		TcpListener mock_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto mock_ep = mock_listener.BoundEndpoint().ToString();
		std::thread mock_thread([&]() {
			while (auto stream = mock_listener.Accept()) {
				try {
					Frame frame;
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						continue;
					}
					const auto type = static_cast<MessageType>(frame.type);
					if (type == MessageType::HELLO) {
						HelloReply reply;
						reply.build_id = LocalBuildId();
						WriteMessage(*stream, MessageType::HELLO_REPLY, reply);
					} else if (type == MessageType::START_QUERY) {
						starts_seen.fetch_add(1);
						bool saw_stop = false;
						while (true) {
							Frame extra;
							try {
								if (!stream->ReadFrame(Allocator::DefaultAllocator(), extra, /*timeout_ms=*/50)) {
									break;
								}
							} catch (const ConnectionException &) {
								break;
							}
							const auto extra_type = static_cast<MessageType>(extra.type);
							if (extra_type == MessageType::EXCHANGE_CLOSE) {
								saw_exchange_close.store(true);
							} else if (extra_type == MessageType::STOP_QUERY) {
								saw_stop = true;
								stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
								                   Link::DEFAULT_TIMEOUT_MS);
								break;
							}
						}
						if (!saw_stop) {
							const auto err = MakeDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED,
							                                    "MAX_CONCURRENT_QUERIES_EXCEEDED", "busy");
							WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {err});
						}
					}
				} catch (const std::exception &) {
				}
			}
		});
		struct ListenerGuard {
			TcpListener &listener;
			std::thread &thread;
			~ListenerGuard() {
				listener.Stop();
				if (thread.joinable()) {
					thread.join();
				}
			}
		} mock_guard {mock_listener, mock_thread};

		Run(coord, "CALL duckskein_add_worker('test', '" + mock_ep + "')");
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 4);

		for (idx_t iter = 0; iter < 5; iter++) {
			const auto err = GetError(contender, union_sql);
			INFO("iter=" << iter << " err=" << err);
			REQUIRE_THAT(err, !Contains("WORKER_LOST"));
			REQUIRE(!saw_exchange_close.load());
			REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("test")).size() == 4);
		}
		REQUIRE(starts_seen.load() > 0);
		Run(coord, "CALL duckskein_remove_worker('test', '" + mock_ep + "')");
	}

	SECTION("CoordinatorQuery gates UnorderedExchangeInput::Close before QUERY_READY and flushes on QUERY_READY") {
		std::mutex gate_lock;
		std::condition_variable gate_cv;
		bool start_received = false;
		bool send_failure = false;
		bool send_ready = false;
		bool done_reading = false;
		vector<pair<MessageType, uint32_t>> received_after_start;

		TcpListener mock_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto mock_ep = mock_listener.BoundEndpoint().ToString();
		std::thread mock_thread([&]() {
			while (auto stream = mock_listener.Accept()) {
				try {
					Frame frame;
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						continue;
					}
					if (static_cast<MessageType>(frame.type) != MessageType::START_QUERY) {
						continue;
					}
					bool reject = false;
					{
						std::unique_lock<std::mutex> lk(gate_lock);
						start_received = true;
						gate_cv.notify_all();
						gate_cv.wait(lk, [&]() { return send_failure || send_ready; });
						reject = send_failure;
					}
					if (reject) {
						const auto err = MakeDuckSkeinError(DuckSkeinErrorClass::RESOURCE_EXHAUSTED,
						                                    "MAX_CONCURRENT_QUERIES_EXCEEDED", "busy");
						WriteMessage(*stream, MessageType::QUERY_FAILED, QueryFailedMessage {err});
					} else {
						stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
						                   Link::DEFAULT_TIMEOUT_MS);
					}
					while (stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						const auto msg_type = static_cast<MessageType>(frame.type);
						uint32_t ex_id = NumericLimits<uint32_t>::Maximum();
						if (msg_type == MessageType::EXCHANGE_CLOSE && frame.payload.GetSize() == sizeof(uint32_t)) {
							ex_id = Load<uint32_t>(frame.payload.get());
						}
						{
							std::lock_guard<std::mutex> lk(gate_lock);
							received_after_start.emplace_back(msg_type, ex_id);
						}
						if (msg_type == MessageType::STOP_QUERY) {
							stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_STOPPED), nullptr, 0,
							                   Link::DEFAULT_TIMEOUT_MS);
							break;
						}
					}
					{
						std::lock_guard<std::mutex> lk(gate_lock);
						done_reading = true;
					}
					gate_cv.notify_all();
				} catch (const std::exception &) {
				}
			}
		});
		struct ListenerGuard {
			std::mutex &lock;
			std::condition_variable &cv;
			bool &send_failure;
			TcpListener &listener;
			std::thread &thread;
			~ListenerGuard() {
				{
					std::lock_guard<std::mutex> lk(lock);
					send_failure = true;
				}
				cv.notify_all();
				listener.Stop();
				if (thread.joinable()) {
					thread.join();
				}
			}
		} guard {gate_lock, gate_cv, send_failure, mock_listener, mock_thread};

		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		Connection metrics_conn(db);
		auto &ctx = *conn.context;
		auto state = CoordinatorState::Get(ctx);

		auto plan = make_shared_ptr<DistributedPlan>();
		plan->cluster_name = "unit";
		plan->workers = {mock_ep};
		for (uint32_t id = 0; id < 2; id++) {
			Stage stage;
			stage.id = id;
			stage.participants = {0};
			stage.plans = {""};
			plan->stages.push_back(std::move(stage));
			Exchange exchange;
			exchange.id = id;
			exchange.producers = {0};
			exchange.consumers = {plan->Coordinator()};
			exchange.ordered = false;
			exchange.types = {LogicalType::BIGINT};
			plan->exchanges.push_back(std::move(exchange));
		}

		// Query 1: closing UnorderedExchangeInput before QUERY_READY sends zero EXCHANGE_CLOSE frames when the Worker
		// rejects with RESOURCE_EXHAUSTED.
		{
			ResultStream active_stmt(conn.Submit("SELECT 1"));
			auto query = state->GetQuery(ctx, plan);
			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return start_received; });
			}
			auto signal = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState waiter(signal);
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::BLOCKED);

			auto opened = query->OpenInput(0);
			ExchangeReader reader;
			opened.input->Close(reader);

			{
				std::lock_guard<std::mutex> lk(gate_lock);
				send_failure = true;
			}
			gate_cv.notify_all();
			signal->Await();
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::FAILED);

			// Post-failure SendExchangeClose must drop silently without emitting a frame.
			query->SendExchangeClose(0, 1);

			opened.input.reset();
			query.reset();
			state->StatementEnd(ctx, nullptr);
			active_stmt.Close();

			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return done_reading; });
				for (const auto &entry : received_after_start) {
					REQUIRE(entry.first != MessageType::EXCHANGE_CLOSE);
					REQUIRE(entry.first != MessageType::RUN_QUERY);
				}
			}
		}

		// Query 2: closing exchange 0 before QUERY_READY queues pending_closes and flushes right after RUN_QUERY once
		// QUERY_READY arrives; closing exchange 1 after QUERY_READY sends EXCHANGE_CLOSE immediately.
		{
			{
				std::lock_guard<std::mutex> lk(gate_lock);
				start_received = false;
				send_failure = false;
				send_ready = false;
				done_reading = false;
				received_after_start.clear();
			}
			ResultStream active_stmt(conn.Submit("SELECT 1"));
			auto query = state->GetQuery(ctx, plan);
			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return start_received; });
			}
			auto signal = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState waiter(signal);
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::BLOCKED);

			auto open0 = query->OpenInput(0);
			auto open1 = query->OpenInput(1);
			ExchangeReader reader0;
			open0.input->Close(reader0);

			{
				std::lock_guard<std::mutex> lk(gate_lock);
				send_ready = true;
			}
			gate_cv.notify_all();
			signal->Await();
			REQUIRE(query->WaitUntilReady(waiter) == CoordinatorQuery::ReadyState::READY);

			ExchangeReader reader1;
			open1.input->Close(reader1);

			open0.input.reset();
			open1.input.reset();
			query.reset();
			state->StatementEnd(ctx, nullptr);
			active_stmt.Close();

			{
				std::unique_lock<std::mutex> lk(gate_lock);
				gate_cv.wait(lk, [&]() { return done_reading; });
				REQUIRE(received_after_start.size() >= 3);
				REQUIRE(received_after_start[0].first == MessageType::RUN_QUERY);
				REQUIRE(received_after_start[1].first == MessageType::EXCHANGE_CLOSE);
				REQUIRE(received_after_start[1].second == 0);
				REQUIRE(received_after_start[2].first == MessageType::EXCHANGE_CLOSE);
				REQUIRE(received_after_start[2].second == 1);
			}
		}
	}
}

TEST_CASE("Streaming completion metrics handle large TopN, GROUPING SETS, CTE hash join, and undecided race "
          "(DSK-IFACE-015)",
          "[ops][streaming]") {
	auto fetch_one_chunk_via_try_fetch = [](ResultStream &stream) -> unique_ptr<DataChunk> {
		while (true) {
			unique_ptr<DataChunk> chunk;
			auto state = stream.TryFetch(chunk);
			if (chunk) {
				return chunk;
			}
			REQUIRE(state != QueryResultState::EXECUTION_ERROR);
			if (state == QueryResultState::FINISHED) {
				return nullptr;
			}
			state = stream.ExecuteTask();
			if (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE) {
				stream.WaitForTask();
			}
		}
	};

	SECTION("Parallel BATCH_INDEX_ORDERED TopN abandoned after first batch counts as cancelled") {
		TestCluster cluster(3, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		for (idx_t f = 0; f < 3; f++) {
			Run(coord, StringUtil::Format("COPY (SELECT range AS i FROM range(%llu, %llu)) TO '%s'", f * 100000ULL,
			                              (f + 1) * 100000ULL, dir.Path(StringUtil::Format("big_%llu.parquet", f))));
		}
		Run(coord, "CREATE VIEW big AS FROM '" + dir.Path("big_*.parquet") + "'");
		Run(coord, "SET threads = 2");

		// PhysicalTopN TUPLES_PER_BATCH is 122880; LIMIT 250000 schedules 2 parallel batch-ordered tasks.
		// Using unnest(range(1000)) with (i % 1000) = 0 keeps actual rows at 300,000 while estimated cardinality
		// exceeds the TopN optimizer's 0.7% threshold (~35.7M), ensuring a real PhysicalTopN operator.
		// With a large streaming buffer, batch 1+2 buffer in BatchedBufferedData::buffer without blocking sinks.
		// Abandoning after reading only the first batch must count as cancelled, never succeeded.
		const string topn_sql = "SELECT b.i * 1000 + r.range AS id FROM big b CROSS JOIN range(1000) r "
		                        "WHERE (b.i % 1000) = 0 ORDER BY id LIMIT 250000";
		{
			const auto before = ReadMetrics(coord);
			Connection client(cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = true");
			Run(client, "SET max_streaming_buffer_size = '64MB'");
			REQUIRE_THAT(GetText(client, "EXPLAIN " + topn_sql), Contains("Top N"));
			ResultStream stream(client.Submit(topn_sql));
			idx_t fetched = 0;
			while (fetched < 122880) {
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				fetched += chunk->size();
			}
			REQUIRE(fetched < 250000);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_started").value ==
			        before.at("coordinator_queries_started").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}
		// Draining all 250000 rows counts as succeeded.
		{
			const auto before = ReadMetrics(coord);
			Connection client(cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = true");
			Run(client, "SET max_streaming_buffer_size = '64MB'");
			ResultStream stream(client.Submit(topn_sql));
			idx_t fetched = 0;
			while (auto chunk = stream.Fetch()) {
				fetched += chunk->size();
			}
			REQUIRE(fetched == 250000);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
	}

	SECTION("Two-stage GROUPING SETS at threads = 4 classifies succeeded and cancelled cleanly") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "SET threads = 4");
		const string gs_sql =
		    "SELECT i % 64 AS a, k, count(*) AS c FROM fact GROUP BY GROUPING SETS ((i % 64, k), (i % 64), (k), ())";

		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			ResultStream stream(client.Submit(gs_sql));
			idx_t rows = 0;
			while (auto chunk = stream.Fetch()) {
				rows += chunk->size();
			}
			REQUIRE(rows > 0);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET max_streaming_buffer_size = '1B'");
			ResultStream stream(client.Submit(gs_sql));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() > 0);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}
		// Streaming Coordinator-side CTE direct fanout over GROUPING SETS at threads = 4 also records exact metrics.
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			ResultStream stream(
			    client.Submit("WITH g AS MATERIALIZED (SELECT * FROM (" + gs_sql +
			                  ") s WHERE in_search_path(CASE WHEN c IS NULL THEN '' ELSE '' END, 'main')) "
			                  "SELECT * FROM g"));
			idx_t rows = 0;
			while (auto chunk = stream.Fetch()) {
				rows += chunk->size();
			}
			REQUIRE(rows > 0);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
		Run(coord, "SET threads = 2");
	}

	SECTION("Streaming LIMIT 4096 with tiny buffer and threads = 2 has zero false cancellations") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "SET threads = 2");

		const auto before = ReadMetrics(coord);
		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "SET preserve_insertion_order = false");
		Run(client, "SET max_streaming_buffer_size = '1B'");

		constexpr idx_t ITERATIONS = 30;
		for (idx_t iter = 0; iter < ITERATIONS; iter++) {
			ResultStream stream(client.Submit("SELECT i FROM fact LIMIT 4096"));
			idx_t total_rows = 0;
			while (total_rows < 4096) {
				auto chunk = stream.Fetch();
				REQUIRE(chunk);
				total_rows += chunk->size();
			}
			REQUIRE(total_rows == 4096);
			stream.Close();
		}
		const auto after = ReadMetrics(coord);
		REQUIRE(after.at("coordinator_queries_started").value ==
		        before.at("coordinator_queries_started").value + ITERATIONS);
		REQUIRE(after.at("coordinator_queries_succeeded").value ==
		        before.at("coordinator_queries_succeeded").value + ITERATIONS);
		REQUIRE(after.at("coordinator_queries_cancelled").value == before.at("coordinator_queries_cancelled").value);
	}

	SECTION("Streaming CTE over non-spilled hash join detects empty spill pipeline") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();

		for (const idx_t threads : {idx_t(1), idx_t(4)}) {
			DYNAMIC_SECTION("threads = " << threads) {
				Run(coord, StringUtil::Format("SET threads = %llu", threads));

				{
					const auto before = ReadMetrics(coord);
					Connection client(fixture.cluster.Instance(0));
					Run(client, "CREATE TEMP TABLE local_t AS SELECT 0 AS i");
					Run(client, "SET duckskein_execution = 'force'");
					ResultStream stream(
					    client.Submit("WITH c AS MATERIALIZED (SELECT l.i, s.c FROM local_t l INNER JOIN "
					                  "(SELECT 0 AS i, count(*) AS c FROM fact) s ON l.i = s.i) SELECT * FROM c"));
					auto chunk = fetch_one_chunk_via_try_fetch(stream);
					REQUIRE(chunk);
					REQUIRE(chunk->size() == 1);
					stream.Close();
					const auto after = ReadMetrics(coord);
					REQUIRE(after.at("coordinator_queries_succeeded").value ==
					        before.at("coordinator_queries_succeeded").value + 1);
					REQUIRE(after.at("coordinator_queries_cancelled").value ==
					        before.at("coordinator_queries_cancelled").value);
				}
				// Non-flipped LEFT JOIN (distributed aggregate probe JOIN local_t build) inside MATERIALIZED CTE:
				// closing immediately after reading the final row (no trailing EOF fetch) completes cleanly.
				{
					const auto before = ReadMetrics(coord);
					Connection client(fixture.cluster.Instance(0));
					Run(client, "CREATE TEMP TABLE local_t AS SELECT 0 AS i");
					Run(client, "SET duckskein_execution = 'force'");
					ResultStream stream(
					    client.Submit("WITH c AS MATERIALIZED (SELECT s.i, s.c, l.i AS li FROM "
					                  "(SELECT 0 AS i, count(*) AS c FROM fact) s LEFT JOIN local_t l ON s.i = l.i) "
					                  "SELECT * FROM c"));
					auto chunk = fetch_one_chunk_via_try_fetch(stream);
					REQUIRE(chunk);
					REQUIRE(chunk->size() == 1);
					stream.Close();
					const auto after = ReadMetrics(coord);
					REQUIRE(after.at("coordinator_queries_succeeded").value ==
					        before.at("coordinator_queries_succeeded").value + 1);
					REQUIRE(after.at("coordinator_queries_cancelled").value ==
					        before.at("coordinator_queries_cancelled").value);
				}
				// Multi-chunk INNER JOIN inside CTE abandoned after 1 chunk still counts as cancelled.
				{
					const auto before = ReadMetrics(coord);
					Connection client(fixture.cluster.Instance(0));
					Run(client, "CREATE TEMP TABLE local_many AS SELECT 0 AS i FROM range(5000)");
					Run(client, "SET duckskein_execution = 'force'");
					Run(client, "SET max_streaming_buffer_size = '1B'");
					ResultStream stream(
					    client.Submit("WITH c AS MATERIALIZED (SELECT l.i, s.c FROM local_many l INNER JOIN "
					                  "(SELECT 0 AS i, count(*) AS c FROM fact) s ON l.i = s.i) SELECT * FROM c"));
					auto chunk = fetch_one_chunk_via_try_fetch(stream);
					REQUIRE(chunk);
					REQUIRE(chunk->size() < 5000);
					stream.Close();
					const auto after = ReadMetrics(coord);
					REQUIRE(after.at("coordinator_queries_cancelled").value ==
					        before.at("coordinator_queries_cancelled").value + 1);
					REQUIRE(after.at("coordinator_queries_succeeded").value ==
					        before.at("coordinator_queries_succeeded").value);
				}
				// Flipped LEFT JOIN inside CTE with an unmatched build row still counts as cancelled when abandoned.
				{
					const auto before = ReadMetrics(coord);
					Connection client(fixture.cluster.Instance(0));
					Run(client, "CREATE TEMP TABLE local_two AS SELECT * FROM (VALUES (0), (999999)) t(i)");
					Run(client, "SET duckskein_execution = 'force'");
					Run(client, "SET max_streaming_buffer_size = '1B'");
					ResultStream stream(client.Submit(
					    "WITH c AS MATERIALIZED (SELECT l.i, f.i AS fi FROM local_two l LEFT JOIN fact f ON l.i = f.i) "
					    "SELECT * FROM c"));
					auto chunk = fetch_one_chunk_via_try_fetch(stream);
					REQUIRE(chunk);
					REQUIRE(chunk->size() == 1);
					stream.Close();
					const auto after = ReadMetrics(coord);
					REQUIRE(after.at("coordinator_queries_cancelled").value ==
					        before.at("coordinator_queries_cancelled").value + 1);
					REQUIRE(after.at("coordinator_queries_succeeded").value ==
					        before.at("coordinator_queries_succeeded").value);
				}
				// Single-producer Coordinator-side buffered CTE closed before fetching any row or abandoned after 1
				// chunk counts as cancelled.
				{
					const auto before = ReadMetrics(coord);
					Connection client(fixture.cluster.Instance(0));
					Run(client, "SET duckskein_execution = 'force'");
					Run(client, "SET preserve_insertion_order = false");
					Run(client, "SET max_streaming_buffer_size = '1B'");
					ResultStream stream(client.Submit("WITH c AS MATERIALIZED (SELECT CASE WHEN in_search_path(CASE "
					                                  "WHEN i IS NULL THEN '' ELSE '' END, "
					                                  "'main') THEN i ELSE i + 1 END AS i FROM fact) SELECT i FROM c"));
					auto chunk = fetch_one_chunk_via_try_fetch(stream);
					REQUIRE(chunk);
					REQUIRE(chunk->size() > 0);
					stream.Close();
					const auto after = ReadMetrics(coord);
					REQUIRE(after.at("coordinator_queries_cancelled").value ==
					        before.at("coordinator_queries_cancelled").value + 1);
					REQUIRE(after.at("coordinator_queries_succeeded").value ==
					        before.at("coordinator_queries_succeeded").value);
				}
			}
		}
		// Unordered parallel UNION ALL with an eagerly initialized table scan exercises concurrent parallel-pool
		// pipeline tracking, and a 0-row filtered batch-ordered scan exercises UpdateMinBatchIndex().
		Run(coord, "SET threads = 4");
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = false");
			ResultStream stream(client.Submit("SELECT i FROM fact UNION ALL SELECT range AS i FROM range(500)"));
			idx_t rows = 0;
			while (auto chunk = stream.Fetch()) {
				rows += chunk->size();
			}
			REQUIRE(rows == 30500);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = true");
			ResultStream stream(client.Submit("SELECT i FROM fact WHERE i < 0"));
			REQUIRE(stream.Fetch() == nullptr);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = true");
			ResultStream stream(client.Submit(
			    "WITH c AS MATERIALIZED (SELECT CASE WHEN in_search_path(CASE WHEN i IS NULL THEN '' ELSE '' END, "
			    "'main') THEN i ELSE i + 1 END AS i FROM fact WHERE (i % 1000) = 0) SELECT i FROM c"));
			idx_t rows = 0;
			while (auto chunk = stream.Fetch()) {
				rows += chunk->size();
			}
			REQUIRE(rows == 30);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = false");
			Run(client, "SET max_streaming_buffer_size = '1B'");
			ResultStream stream(
			    client.Submit("WITH c AS MATERIALIZED (SELECT i % 5000 AS k, count(*) AS c FROM fact GROUP BY 1 "
			                  "HAVING in_search_path(CASE WHEN count(*) IS NULL THEN '' ELSE '' END, 'main')) "
			                  "SELECT k, c FROM c"));
			auto chunk = fetch_one_chunk_via_try_fetch(stream);
			REQUIRE(chunk);
			REQUIRE(chunk->size() < 5000);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}
		Run(coord, "SET threads = 2");
	}

	SECTION("Buffered CTE hash join abandoned mid-probe always counts as cancelled") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();

		// Abandoned 100k-row buffered CTE (deterministic): threads = 1, 100,000-row probe table, 64MB streaming buffer.
		// Fetching 32 chunks (65,536 rows < 100,000) stalls P_probe at PIPELINE_BROADCAST_HIGH_WATERMARK_CHUNKS while
		// MP_build has already completed (completed + 2 == total). Closing mid-probe must count as cancelled.
		Run(coord, "SET threads = 1");
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "CREATE TEMP TABLE local_big AS SELECT 0 AS i FROM range(100000)");
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET max_streaming_buffer_size = '64MB'");
			ResultStream stream(
			    client.Submit("WITH c AS MATERIALIZED (SELECT l.i, s.c FROM local_big l INNER JOIN "
			                  "(SELECT 0 AS i, count(*) AS c FROM fact) s ON l.i = s.i) SELECT * FROM c"));
			idx_t rows = 0;
			for (idx_t c = 0; c < 32; c++) {
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				rows += chunk->size();
			}
			REQUIRE(rows == 65536);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_started").value ==
			        before.at("coordinator_queries_started").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}

		// Completed small buffered CTE: reading all 10 rows of a small INNER JOIN inside MATERIALIZED CTE without a
		// trailing EOF fetch still counts as succeeded at both threads = 1 and threads = 4.
		for (const idx_t threads : {idx_t(1), idx_t(4)}) {
			Run(coord, StringUtil::Format("SET threads = %llu", threads));
			{
				const auto before = ReadMetrics(coord);
				Connection client(fixture.cluster.Instance(0));
				Run(client, "CREATE TEMP TABLE local_ten AS SELECT 0 AS i FROM range(10)");
				Run(client, "SET duckskein_execution = 'force'");
				ResultStream stream(
				    client.Submit("WITH c AS MATERIALIZED (SELECT l.i, s.c FROM local_ten l INNER JOIN "
				                  "(SELECT 0 AS i, count(*) AS c FROM fact) s ON l.i = s.i) SELECT * FROM c"));
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				REQUIRE(chunk->size() == 10);
				stream.Close();
				const auto after = ReadMetrics(coord);
				REQUIRE(after.at("coordinator_queries_succeeded").value ==
				        before.at("coordinator_queries_succeeded").value + 1);
				REQUIRE(after.at("coordinator_queries_cancelled").value ==
				        before.at("coordinator_queries_cancelled").value);
			}
		}

		// Parallel abandoned buffered CTE: threads = 4, tiny streaming buffer, distributed ExchangeSource probe JOIN
		// local build inside MATERIALIZED CTE. Fetching 1 chunk and closing must always count as cancelled.
		Run(coord, "SET threads = 4");
		for (idx_t iter = 0; iter < 5; iter++) {
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "CREATE TEMP TABLE local_t AS SELECT 0 AS i");
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET max_streaming_buffer_size = '1B'");
			ResultStream stream(client.Submit("WITH c AS MATERIALIZED (SELECT f.i, l.i AS li FROM fact f INNER JOIN "
			                                  "local_t l ON (f.i * 0) = l.i) SELECT * FROM c"));
			auto chunk = fetch_one_chunk_via_try_fetch(stream);
			REQUIRE(chunk);
			REQUIRE(chunk->size() > 0);
			REQUIRE(chunk->size() < 30000);
			stream.Close();
			const auto after = ReadMetrics(coord);
			INFO("Parallel abandoned buffered CTE iter=" << iter);
			REQUIRE(after.at("coordinator_queries_started").value ==
			        before.at("coordinator_queries_started").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}

		// Single-producer Coordinator-side buffered CTE (threads = 1, preserve_insertion_order = true ->
		// SOURCE_ORDERED) over an 11,000-row (6-chunk) sorted GROUP BY whose producer finishes all 6 chunks (< 32
		// high watermark) and runs PhysicalCTE::Finalize() before chunk 5 is consumed: abandoning after 5 chunks hits
		// the FINISHED-producer partial-read rejection (cancelled), while reading all 11,000 rows without a trailing
		// EOF fetch hits the FINISHED-producer completion path (succeeded). `HAVING in_search_path(...)` keeps the
		// sorted CTE on the Coordinator while Workers still run the distributed scan and partial aggregate.
		Run(coord, "SET threads = 1");
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = true");
			Run(client, "SET max_streaming_buffer_size = '1B'");
			ResultStream stream(client.Submit(
			    "WITH c AS MATERIALIZED (SELECT i % 11000 AS k, count(*) AS cnt FROM fact GROUP BY 1 "
			    "HAVING in_search_path(CASE WHEN count(*) IS NULL THEN '' ELSE '' END, 'main') ORDER BY 1) "
			    "SELECT k, cnt FROM c"));
			idx_t rows = 0;
			for (idx_t c = 0; c < 5; c++) {
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				rows += chunk->size();
			}
			REQUIRE(rows < 11000);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}
		{
			const auto before = ReadMetrics(coord);
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET preserve_insertion_order = true");
			Run(client, "SET max_streaming_buffer_size = '1B'");
			ResultStream stream(client.Submit(
			    "WITH c AS MATERIALIZED (SELECT i % 11000 AS k, count(*) AS cnt FROM fact GROUP BY 1 "
			    "HAVING in_search_path(CASE WHEN count(*) IS NULL THEN '' ELSE '' END, 'main') ORDER BY 1) "
			    "SELECT k, cnt FROM c"));
			idx_t rows = 0;
			while (rows < 11000) {
				auto chunk = fetch_one_chunk_via_try_fetch(stream);
				REQUIRE(chunk);
				rows += chunk->size();
			}
			REQUIRE(rows == 11000);
			stream.Close();
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value);
		}
		Run(coord, "SET threads = 2");
	}
}

TEST_CASE("Cluster config save/load honors session filesystem, non-seekable writes, draining state, strict JSON keys, "
          "and lock_configuration re-check (DSK-CLUSTER-019)",
          "[ops][persistence]") {
	TestDirectory dir;

	SECTION("SaveClusterConfig uses session FileSystem (home_directory) and sequential non-seekable Write") {
		TestCluster cluster(1);
		auto &conn = cluster.Coordinator();
		const auto session_home = dir.Path("session_home");
		FileSystem::GetFileSystem(*cluster.Instance(0).instance).CreateDirectory(session_home);
		Run(conn, "SET home_directory = '" + session_home + "'");
		REQUIRE(GetText(conn, "CALL duckskein_save_cluster('~/cluster.json')") == "~/cluster.json | 1");
		REQUIRE(FileSystem::GetFileSystem(*cluster.Instance(0).instance).FileExists(session_home + "/cluster.json"));
		REQUIRE(Rows(*Run(conn, "CALL duckskein_load_cluster('~/cluster.json', false)")).size() == 1);

		// Non-seekable FileSystem that forbids positional Write(..., location) and performs short sequential writes.
		class NonSeekHandle : public FileHandle {
		public:
			NonSeekHandle(FileSystem &fs, string path, FileOpenFlags flags, string &backing_p, idx_t max_write_p)
			    : FileHandle(fs, std::move(path), flags), backing(backing_p), max_write(max_write_p) {
			}
			bool CanSeek() override {
				return false;
			}
			void Close() override {
			}
			string &backing;
			idx_t read_offset = 0;
			idx_t max_write;
		};

		class NonSeekFileSystem : public FileSystem {
		public:
			unordered_map<string, string> files;

			bool CanHandleFile(const string &fpath) override {
				return StringUtil::StartsWith(fpath, "nonseek://");
			}
			string GetName() const override {
				return "NonSeekFileSystem";
			}
			bool CanSeek() override {
				return false;
			}
			unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
			                                optional_ptr<FileOpener>) override {
				if (flags.OpenForWriting()) {
					files[path].clear();
					return make_uniq<NonSeekHandle>(*this, path, flags, files[path], 13);
				}
				auto it = files.find(path);
				if (it == files.end()) {
					throw IOException("missing virtual file " + path);
				}
				return make_uniq<NonSeekHandle>(*this, path, flags, it->second, 13);
			}
			void Write(FileHandle &, void *, int64_t, idx_t) override {
				throw NotImplementedException("positional Write(location) is not supported on non-seekable filesystem");
			}
			int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
				auto &nh = handle.Cast<NonSeekHandle>();
				const auto take = MinValue<idx_t>(static_cast<idx_t>(nr_bytes), nh.max_write);
				nh.backing.append(static_cast<const char *>(buffer), take);
				return static_cast<int64_t>(take);
			}
			int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
				auto &nh = handle.Cast<NonSeekHandle>();
				if (nh.read_offset >= nh.backing.size() || nr_bytes <= 0) {
					return 0;
				}
				const auto take = MinValue<idx_t>(nh.backing.size() - nh.read_offset, static_cast<idx_t>(nr_bytes));
				std::memcpy(buffer, nh.backing.data() + nh.read_offset, take);
				nh.read_offset += take;
				return static_cast<int64_t>(take);
			}
			int64_t GetFileSize(FileHandle &handle) override {
				return static_cast<int64_t>(handle.Cast<NonSeekHandle>().backing.size());
			}
		};

		auto vfs = make_uniq<NonSeekFileSystem>();
		auto *vfs_ptr = vfs.get();
		cluster.Instance(0).GetFileSystem().RegisterSubSystem(std::move(vfs));
		REQUIRE(GetText(conn, "CALL duckskein_save_cluster('nonseek://cluster.json')") == "nonseek://cluster.json | 1");
		REQUIRE(!vfs_ptr->files["nonseek://cluster.json"].empty());
		REQUIRE(Rows(*Run(conn, "CALL duckskein_load_cluster('nonseek://cluster.json', false)")).size() == 1);
	}

	SECTION("LoadClusterConfig and SaveClusterConfig reject a draining local Worker with WORKER_UNAVAILABLE") {
		OpsFixture fixture(2);
		auto &coord = fixture.cluster.Coordinator();
		const auto local_ep = fixture.cluster.Endpoint(0);
		const auto cfg_path = dir.Path("draining_cfg.json");
		WriteTextFile(cfg_path, StringUtil::Format(R"({
			"version": 1,
			"worker_endpoint": "%s",
			"clusters": [{"name": "reloaded", "workers": ["%s"]}]
		})",
		                                           local_ep, local_ep));

		Connection holder(fixture.cluster.Instance(0));
		auto endless = fixture.StartEndlessQuery(holder);
		REQUIRE(fixture.ActiveQueries(0) == "1");

		Connection stopper(fixture.cluster.Instance(0));
		auto stop_future =
		    std::async(std::launch::async, [&]() { return stopper.Query("CALL duckskein_stop_worker(60000)"); });
		struct StopperGuard {
			Connection &stopper;
			std::future<unique_ptr<QueryResult>> &future;
			bool done = false;
			~StopperGuard() {
				if (!done) {
					stopper.Interrupt();
					if (future.valid()) {
						future.wait();
					}
				}
			}
		} stopper_guard {stopper, stop_future};
		const auto problem_sql = "SELECT problem FROM duckskein_workers() WHERE endpoint = '" + local_ep + "'";
		while (GetText(coord, problem_sql) != "it is stopping") {
			std::this_thread::yield();
		}

		REQUIRE_THAT(GetError(coord, "CALL duckskein_load_cluster('" + cfg_path + "', false)"),
		             Contains("DuckSkein WORKER_UNAVAILABLE:") && Contains("stopping"));
		REQUIRE(GetText(coord, "SELECT cluster_name FROM duckskein_clusters()") == "test");

		const auto save_out = dir.Path("should_not_exist.json");
		REQUIRE_THAT(GetError(coord, "CALL duckskein_save_cluster('" + save_out + "')"),
		             Contains("DuckSkein WORKER_UNAVAILABLE:") && Contains("stopping"));
		REQUIRE(!FileSystem::GetFileSystem(*fixture.cluster.Instance(0).instance).FileExists(save_out));

		stopper.Interrupt();
		stopper_guard.done = true;
		REQUIRE_THAT(stop_future.get()->GetError(), Contains("Interrupted"));
		endless.reset();
		Run(holder, "SELECT 1");
	}

	SECTION("ParseClusterConfig rejects duplicate JSON keys and port-0 worker endpoints") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);

		const vector<string> bad_payloads = {
		    R"({"version":1,"version":1,"clusters":[]})",
		    R"({"version":1,"worker_endpoint":"127.0.0.1:7400","worker_endpoint":"127.0.0.1:7401","clusters":[]})",
		    R"({"version":1,"tls":{"insecure_plaintext":false,"insecure_plaintext":true},"clusters":[]})",
		    R"({"version":1,"clusters":[{"name":"a","name":"b","workers":[]}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":["127.0.0.1:0"]}]})",
		    R"({"version":1,"clusters":[{"name":"a","workers":["[::1]:0"]}]})",
		};
		for (idx_t i = 0; i < bad_payloads.size(); i++) {
			const auto path = dir.Path(StringUtil::Format("dup_or_port0_%llu.json", i));
			WriteTextFile(path, bad_payloads[i]);
			INFO("case " << i << ": " << bad_payloads[i]);
			REQUIRE_THAT(GetError(conn, "CALL duckskein_load_cluster('" + path + "', false)"),
			             Contains("DuckSkein INVALID_ARGUMENT: [INVALID_CLUSTER_CONFIG]"));
		}
	}

	SECTION("LoadClusterConfig re-checks lock_configuration after VerifyWorkers with zero side effects") {
		std::mutex gate_lock;
		std::condition_variable gate_cv;
		bool probe_arrived = false;
		bool release_probe = false;
		bool load_done = false;

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto mock_ep = listener.BoundEndpoint().ToString();
		std::thread mock_worker([&]() {
			while (auto stream = listener.Accept()) {
				try {
					Frame frame;
					if (!stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
						continue;
					}
					if (static_cast<MessageType>(frame.type) == MessageType::HELLO) {
						{
							std::unique_lock<std::mutex> lk(gate_lock);
							probe_arrived = true;
							gate_cv.notify_all();
							gate_cv.wait(lk, [&]() { return release_probe; });
						}
						HelloReply reply;
						reply.build_id = LocalBuildId();
						WriteMessage(*stream, MessageType::HELLO_REPLY, reply);
					}
				} catch (const std::exception &) {
				}
			}
		});

		struct MockCleanup {
			std::mutex &lock;
			std::condition_variable &cv;
			bool &release;
			TcpListener &listener;
			std::thread &thread;
			~MockCleanup() {
				{
					std::lock_guard<std::mutex> lk(lock);
					release = true;
				}
				cv.notify_all();
				listener.Stop();
				if (thread.joinable()) {
					thread.join();
				}
			}
		} mock_cleanup {gate_lock, gate_cv, release_probe, listener, mock_worker};

		const auto cfg_path = dir.Path("toctou_lock.json");
		WriteTextFile(cfg_path, StringUtil::Format(R"({
			"version": 1,
			"tls": {"insecure_plaintext": true},
			"worker_endpoint": "127.0.0.1:0",
			"max_concurrent_queries": 77,
			"clusters": [{"name": "raced", "workers": ["%s"]}]
		})",
		                                           mock_ep));

		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection loader_conn(db);
		Connection locker_conn(db);

		auto load_future = std::async(std::launch::async, [&]() {
			auto res = loader_conn.Query("CALL duckskein_load_cluster('" + cfg_path + "', true)");
			{
				std::lock_guard<std::mutex> lk(gate_lock);
				load_done = true;
			}
			gate_cv.notify_all();
			return res;
		});

		{
			std::unique_lock<std::mutex> lk(gate_lock);
			gate_cv.wait(lk, [&]() { return probe_arrived || load_done; });
		}
		REQUIRE(probe_arrived);
		Run(locker_conn, "SET lock_configuration = true");
		{
			std::lock_guard<std::mutex> lk(gate_lock);
			release_probe = true;
		}
		gate_cv.notify_all();

		auto load_res = load_future.get();
		listener.Stop();
		mock_worker.join();

		REQUIRE(load_res->HasError());
		REQUIRE_THAT(load_res->GetError(), Contains("locked"));
		REQUIRE(GetText(locker_conn, "SELECT current_setting('duckskein_insecure_plaintext')") == "false");
		REQUIRE(GetText(locker_conn, "SELECT current_setting('duckskein_max_concurrent_queries')") == "0");
		REQUIRE(GetText(locker_conn, "SELECT count(*) FROM duckskein_clusters()") == "0");
		REQUIRE(ClusterManager::Get(*db.instance)->WorkerEndpoint().empty());
	}
}

TEST_CASE("Streaming completion under CoordinatorStage and RANGE wait failure accounting (DSK-IFACE-015)",
          "[ops][streaming]") {
	auto fetch_one_chunk_via_try_fetch = [](ResultStream &stream) -> unique_ptr<DataChunk> {
		while (true) {
			unique_ptr<DataChunk> chunk;
			auto state = stream.TryFetch(chunk);
			if (chunk) {
				return chunk;
			}
			REQUIRE(state != QueryResultState::EXECUTION_ERROR);
			if (state == QueryResultState::FINISHED) {
				return nullptr;
			}
			state = stream.ExecuteTask();
			if (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE) {
				stream.WaitForTask();
			}
		}
	};

	auto encode_simple_plan = [](Connection &conn, const string &sql) {
		conn.BeginTransaction();
		auto plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
		auto encoded = EncodePlan(*conn.context, plan->Root());
		conn.Rollback();
		return encoded;
	};

	SECTION("Streaming LIMIT 1 under root CoordinatorStage wrapping PhysicalCTE counts as succeeded") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "SET threads = 1");

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "SET preserve_insertion_order = true");
		Run(client, "CREATE TEMP TABLE local_bcast AS SELECT range AS i FROM range(10)");

		const string sql = "WITH w AS MATERIALIZED (SELECT d.i FROM dim d JOIN local_bcast b ON d.i = b.i), "
		                   "c AS MATERIALIZED (SELECT count(*) AS cnt FROM w) "
		                   "(SELECT cnt AS x FROM c UNION ALL SELECT i AS x FROM w) LIMIT 1";
		{
			client.BeginTransaction();
			auto exec_plan = PhysicalPlanGenerator(*client.context).Plan(client.ExtractPlan(sql));
			const auto *coord_stage = dynamic_cast<const CoordinatorStage *>(&exec_plan->Root());
			REQUIRE(coord_stage != nullptr);
			REQUIRE(coord_stage->GetName() == "DUCKSKEIN_COORDINATOR_STAGE");
			REQUIRE(coord_stage->children.size() == 1);
			REQUIRE(coord_stage->children[0].get().type == PhysicalOperatorType::CTE);
			const auto plan_text = exec_plan->Root().ToString();
			REQUIRE_THAT(plan_text, Contains("Duckskein Coordinator Stage") && Contains("CTE"));
			REQUIRE(plan_text.find("Duckskein Coordinator Stage") < plan_text.find("CTE"));
			client.Rollback();
			CoordinatorState::Get(*client.context)->StatementEnd(*client.context, nullptr);
		}

		const auto before = ReadMetrics(coord);
		ResultStream stream(client.Submit(sql));
		auto chunk = fetch_one_chunk_via_try_fetch(stream);
		REQUIRE(chunk);
		REQUIRE(chunk->size() == 1);
		stream.Close();

		const auto after = ReadMetrics(coord);
		REQUIRE(after.at("coordinator_queries_started").value == before.at("coordinator_queries_started").value + 1);
		REQUIRE(after.at("coordinator_queries_succeeded").value ==
		        before.at("coordinator_queries_succeeded").value + 1);
		REQUIRE(after.at("coordinator_queries_cancelled").value == before.at("coordinator_queries_cancelled").value);
		REQUIRE(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);

		// Abandoning a LIMIT 5 query under the same root CoordinatorStage after reading 1 row still counts as
		// cancelled.
		Run(client, "SET max_streaming_buffer_size = '1B'");
		const string limit5_sql = "WITH w AS MATERIALIZED (SELECT d.i FROM dim d JOIN local_bcast b ON d.i = b.i), "
		                          "c AS MATERIALIZED (SELECT count(*) AS cnt FROM w) "
		                          "(SELECT cnt AS x FROM c UNION ALL SELECT i AS x FROM w) LIMIT 5";
		const auto before_cancel = ReadMetrics(coord);
		ResultStream cancel_stream(client.Submit(limit5_sql));
		auto partial = fetch_one_chunk_via_try_fetch(cancel_stream);
		REQUIRE(partial);
		REQUIRE(partial->size() < 5);
		cancel_stream.Close();

		const auto after_cancel = ReadMetrics(coord);
		REQUIRE(after_cancel.at("coordinator_queries_cancelled").value ==
		        before_cancel.at("coordinator_queries_cancelled").value + 1);
		REQUIRE(after_cancel.at("coordinator_queries_succeeded").value ==
		        before_cancel.at("coordinator_queries_succeeded").value);

		Run(coord, "SET threads = 2");
	}

	SECTION("Parked RANGE stage woken by peer disconnect does not increment worker_stages_failed") {
		TestCluster cluster(1);
		auto &worker_db = *cluster.Instance(0).instance;
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);

		TcpListener mock_peer(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto w1_ep = mock_peer.BoundEndpoint().ToString();

		auto start = RawCoordinator::StartMessage("range-peer-close", {w0_ep, w1_ep});
		start.position = 0;
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_conn.context);
		Exchange range_ex;
		range_ex.id = 0;
		range_ex.kind = ExchangeKind::RANGE;
		range_ex.types = {LogicalType::BIGINT};
		range_ex.producers = {0};
		range_ex.consumers = {0, 1};
		range_ex.range_keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		range_ex.preserve_peers = true;
		start.exchanges.push_back(std::move(range_ex));
		start.tasks.push_back(
		    {0, encode_simple_plan(worker_conn, "SELECT i FROM (VALUES (1::BIGINT), (2::BIGINT), (3::BIGINT)) t(i)")});

		const idx_t baseline_conns = ConnectionManager::Get(worker_db).GetConnectionCount();
		const auto before = ReadMetrics(worker_conn);

		RawCoordinator raw(w0_ep);
		raw.Send(MessageType::START_QUERY, RawCoordinator::Encode(start));
		REQUIRE(raw.WaitFor(MessageType::QUERY_READY));
		raw.Send(MessageType::RUN_QUERY, "");

		auto peer_link = mock_peer.Accept();
		REQUIRE(peer_link != nullptr);
		Frame peer_frame;
		REQUIRE(peer_link->ReadFrame(Allocator::DefaultAllocator(), peer_frame, Link::DEFAULT_TIMEOUT_MS));
		REQUIRE(static_cast<MessageType>(peer_frame.type) == MessageType::JOIN_QUERY);

		// RANGE_SAMPLE proves Stage 0 finished execution and is parked at the RANGE_SPLITTERS wait.
		REQUIRE(raw.WaitFor(MessageType::RANGE_SAMPLE));

		// Close peer w1 before STOP_QUERY so Worker 0's ServeWorker(1) calls ReportError(WORKER_LOST) and wakes
		// Stage 0 with InterruptException while stopping is still false.
		peer_link.reset();
		REQUIRE_THAT(raw.WaitForError(), Contains("WORKER_LOST"));
		while (ConnectionManager::Get(worker_db).GetConnectionCount() > baseline_conns) {
			std::this_thread::yield();
		}

		raw.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		REQUIRE(raw.WaitFor(MessageType::QUERY_STOPPED));

		const auto after = ReadMetrics(worker_conn);
		REQUIRE(after.at("worker_stages_started").value == before.at("worker_stages_started").value + 1);
		REQUIRE(after.at("worker_stages_completed").value == before.at("worker_stages_completed").value);
		REQUIRE(after.at("worker_stages_failed").value == before.at("worker_stages_failed").value);
	}

	SECTION("Genuine stage failure with sibling parked RANGE stage increments worker_stages_failed by 1") {
		TestCluster cluster(1);
		auto &worker_db = *cluster.Instance(0).instance;
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);

		auto start = RawCoordinator::StartMessage("range-sibling-fail", {w0_ep});
		start.position = 0;
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_conn.context);

		Exchange range_ex;
		range_ex.id = 0;
		range_ex.kind = ExchangeKind::RANGE;
		range_ex.types = {LogicalType::BIGINT};
		range_ex.producers = {0};
		range_ex.consumers = {0, 1};
		range_ex.range_keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		range_ex.preserve_peers = true;
		start.exchanges.push_back(std::move(range_ex));

		Exchange gather_ex;
		gather_ex.id = 1;
		gather_ex.kind = ExchangeKind::GATHER;
		gather_ex.types = {LogicalType::INTEGER};
		gather_ex.producers = {0};
		gather_ex.consumers = {1};
		start.exchanges.push_back(std::move(gather_ex));

		// Gate Stage 1 on a runtime filter so Stage 0 is guaranteed to be parked at RANGE_SPLITTERS before Stage 1
		// executes and throws a genuine SQL error.
		RuntimeFilter gate_filter;
		gate_filter.id = 0;
		gate_filter.targets.push_back({1, optional_idx(), 0});
		start.filters.push_back(std::move(gate_filter));

		start.tasks.push_back(
		    {0, encode_simple_plan(worker_conn, "SELECT i FROM (VALUES (1::BIGINT), (2::BIGINT), (3::BIGINT)) t(i)")});
		start.tasks.push_back(
		    {1, encode_simple_plan(worker_conn, "SELECT ('bad' || i)::INTEGER FROM (VALUES (1::BIGINT)) t(i)")});

		const idx_t baseline_conns = ConnectionManager::Get(worker_db).GetConnectionCount();
		const auto before = ReadMetrics(worker_conn);

		RawCoordinator raw(w0_ep);
		raw.Send(MessageType::START_QUERY, RawCoordinator::Encode(start));
		REQUIRE(raw.WaitFor(MessageType::QUERY_READY));
		raw.Send(MessageType::RUN_QUERY, "");
		REQUIRE(raw.WaitFor(MessageType::RANGE_SAMPLE));

		auto keys = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::INTEGER, 1);
		keys->AddBounds(Value::INTEGER(0), Value::INTEGER(10));
		keys->Shrink(1);
		raw.Send(MessageType::RUNTIME_FILTER, RawCoordinator::Encode(RuntimeFilterMessage {0, std::move(keys)}));

		REQUIRE_THAT(raw.WaitForError(), Contains("Could not convert"));
		while (ConnectionManager::Get(worker_db).GetConnectionCount() > baseline_conns) {
			std::this_thread::yield();
		}

		raw.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		REQUIRE(raw.WaitFor(MessageType::QUERY_STOPPED));

		const auto after = ReadMetrics(worker_conn);
		REQUIRE(after.at("worker_stages_started").value == before.at("worker_stages_started").value + 2);
		REQUIRE(after.at("worker_stages_completed").value == before.at("worker_stages_completed").value);
		REQUIRE(after.at("worker_stages_failed").value == before.at("worker_stages_failed").value + 1);
	}

	SECTION("Genuine non-interrupt stage error after peer disconnect still increments worker_stages_failed") {
		TestCluster cluster(1);
		auto &worker_db = *cluster.Instance(0).instance;
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);

		TcpListener mock_peer(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		const auto w1_ep = mock_peer.BoundEndpoint().ToString();

		auto start = RawCoordinator::StartMessage("range-non-interrupt-after-failed", {w0_ep, w1_ep});
		start.position = 0;
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_conn.context);

		Exchange range_ex;
		range_ex.id = 0;
		range_ex.kind = ExchangeKind::RANGE;
		range_ex.types = {LogicalType::BIGINT};
		range_ex.producers = {0};
		range_ex.consumers = {0, 1};
		range_ex.range_keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		range_ex.preserve_peers = true;
		start.exchanges.push_back(std::move(range_ex));

		Exchange gather_ex;
		gather_ex.id = 1;
		gather_ex.kind = ExchangeKind::GATHER;
		gather_ex.types = {LogicalType::INTEGER};
		gather_ex.producers = {0};
		gather_ex.consumers = {2};
		start.exchanges.push_back(std::move(gather_ex));

		RuntimeFilter gate_filter;
		gate_filter.id = 0;
		gate_filter.targets.push_back({1, optional_idx(), 0});
		start.filters.push_back(std::move(gate_filter));

		start.tasks.push_back(
		    {0, encode_simple_plan(worker_conn, "SELECT i FROM (VALUES (1::BIGINT), (2::BIGINT), (3::BIGINT)) t(i)")});
		start.tasks.push_back(
		    {1, encode_simple_plan(worker_conn, "SELECT ('bad' || i)::INTEGER FROM (VALUES (1::BIGINT)) t(i)")});

		const idx_t baseline_conns = ConnectionManager::Get(worker_db).GetConnectionCount();
		const auto before = ReadMetrics(worker_conn);

		RawCoordinator raw(w0_ep);
		raw.Send(MessageType::START_QUERY, RawCoordinator::Encode(start));
		REQUIRE(raw.WaitFor(MessageType::QUERY_READY));
		raw.Send(MessageType::RUN_QUERY, "");

		auto peer_link = mock_peer.Accept();
		REQUIRE(peer_link != nullptr);
		Frame peer_frame;
		REQUIRE(peer_link->ReadFrame(Allocator::DefaultAllocator(), peer_frame, Link::DEFAULT_TIMEOUT_MS));
		REQUIRE(static_cast<MessageType>(peer_frame.type) == MessageType::JOIN_QUERY);
		REQUIRE(raw.WaitFor(MessageType::RANGE_SAMPLE));

		// Disconnect peer w1 first so failed becomes true and Stage 0 aborts with InterruptException.
		peer_link.reset();
		REQUIRE_THAT(raw.WaitForError(), Contains("WORKER_LOST"));
		while (ConnectionManager::Get(worker_db).GetConnectionCount() > baseline_conns + 1) {
			std::this_thread::yield();
		}

		// Now unblock Stage 1 while failed == true and stopping == false; its ConversionException is a genuine stage
		// failure and must still increment worker_stages_failed by 1.
		auto keys = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::INTEGER, 1);
		keys->AddBounds(Value::INTEGER(0), Value::INTEGER(10));
		keys->Shrink(1);
		raw.Send(MessageType::RUNTIME_FILTER, RawCoordinator::Encode(RuntimeFilterMessage {0, std::move(keys)}));
		while (ConnectionManager::Get(worker_db).GetConnectionCount() > baseline_conns) {
			std::this_thread::yield();
		}

		raw.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		REQUIRE(raw.WaitFor(MessageType::QUERY_STOPPED));

		const auto after = ReadMetrics(worker_conn);
		REQUIRE(after.at("worker_stages_started").value == before.at("worker_stages_started").value + 2);
		REQUIRE(after.at("worker_stages_completed").value == before.at("worker_stages_completed").value);
		REQUIRE(after.at("worker_stages_failed").value == before.at("worker_stages_failed").value + 1);
	}
}

TEST_CASE("Worker admission pre-checks, streaming write lifecycle, exchange accounting, and cancelled stage completion "
          "(DSK-FAIL-014, DSK-IFACE-015, DSK-WRITE-021, DSK-EXCHANGE-004, DSK-EXCHANGE-020)",
          "[ops]") {
	auto register_s3_secret_type = [](DuckDB &db) {
		SecretType secret_type;
		secret_type.name = Identifier("s3");
		secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
		secret_type.default_provider = "config";
		auto &sm = SecretManager::Get(*db.instance);
		sm.RegisterSecretType(secret_type);

		CreateSecretFunction create_fn;
		create_fn.secret_type = "s3";
		create_fn.provider = Identifier("config");
		create_fn.named_parameters["key_id"] = LogicalType::VARCHAR;
		create_fn.named_parameters["secret"] = LogicalType::VARCHAR;
		create_fn.function = [](ClientContext &, CreateSecretInput &input) -> unique_ptr<BaseSecret> {
			auto result = make_uniq<KeyValueSecret>(input.scope, input.type, input.provider, input.name);
			result->TrySetValue("key_id", input);
			result->TrySetValue("secret", input);
			result->redact_keys.insert("secret");
			return std::move(result);
		};
		sm.RegisterSecretFunction(std::move(create_fn), OnCreateConflict::REPLACE_ON_CONFLICT);
	};

	class MappedRemoteSpoolFS : public FileSystem {
	public:
		MappedRemoteSpoolFS(string prefix_p, string local_root_p)
		    : prefix(std::move(prefix_p)), local_root(std::move(local_root_p)) {
		}
		bool CanHandleFile(const string &fpath) override {
			return StringUtil::StartsWith(fpath, prefix);
		}
		string GetName() const override {
			return "MappedRemoteSpoolFS";
		}
		bool IsLocalFileSystem() const override {
			return false;
		}
		unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
		                                optional_ptr<FileOpener> opener = nullptr) override {
			const auto local = ToLocal(path);
			if (flags.OpenForWriting()) {
				std::filesystem::create_directories(std::filesystem::path(local).parent_path());
			}
			return local_fs.OpenFile(local, flags, opener);
		}
		bool FileExists(const string &filename, optional_ptr<FileOpener>) override {
			return local_fs.FileExists(ToLocal(filename));
		}
		bool DirectoryExists(const string &directory, optional_ptr<FileOpener>) override {
			return local_fs.DirectoryExists(ToLocal(directory));
		}
		void CreateDirectory(const string &directory, optional_ptr<FileOpener>) override {
			local_fs.CreateDirectoriesRecursive(ToLocal(directory));
		}
		bool CreateDirectoryExtended(const string &directory, const CreateDirectoryOptions &,
		                             optional_ptr<FileOpener>) override {
			const auto local = ToLocal(directory);
			const bool existed = local_fs.DirectoryExists(local);
			local_fs.CreateDirectoriesRecursive(local);
			return !existed;
		}
		void RemoveDirectory(const string &directory, optional_ptr<FileOpener>) override {
			local_fs.RemoveDirectory(ToLocal(directory));
		}

	private:
		string ToLocal(const string &remote) const {
			string rel = remote.substr(prefix.size());
			while (!rel.empty() && rel.front() == '/') {
				rel.erase(rel.begin());
			}
			return rel.empty() ? local_root : local_root + "/" + rel;
		}
		string prefix;
		string local_root;
		LocalFileSystem local_fs;
	};

	auto list_files = [](const string &dir_path) {
		vector<string> files;
		if (!std::filesystem::exists(dir_path)) {
			return files;
		}
		for (const auto &entry : std::filesystem::recursive_directory_iterator(dir_path)) {
			if (entry.is_regular_file()) {
				files.push_back(entry.path().filename().string());
			}
		}
		std::sort(files.begin(), files.end());
		return files;
	};

	auto encode_simple_plan = [](Connection &conn, const string &sql) {
		conn.BeginTransaction();
		auto plan = PhysicalPlanGenerator(*conn.context).Plan(conn.ExtractPlan(sql));
		auto encoded = EncodePlan(*conn.context, plan->Root());
		conn.Rollback();
		return encoded;
	};

	SECTION("Invalidated Worker database with mTLS remote spool and secret returns WORKER_UNAVAILABLE") {
		TestCertificates certs;
		TestDirectory spool_backing;
		OpsFixture fixture(3, certs.Node());
		const string remote_prefix = "s3://remote-spool/";
		for (idx_t i = 0; i < 3; i++) {
			register_s3_secret_type(fixture.cluster.Instance(i));
			FileSystem::GetFileSystem(*fixture.cluster.Instance(i).instance)
			    .RegisterSubSystem(make_uniq<MappedRemoteSpoolFS>(remote_prefix, spool_backing.Path()));
		}
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "CREATE SECRET s3_spool (TYPE s3, SCOPE 's3://remote-spool/', KEY_ID 'k1', SECRET 's1')");
		Run(coord, "SET duckskein_execution = 'force'");
		Run(coord, "SET duckskein_query_retry_count = 0");
		Run(coord, "SET duckskein_exchange_mode = 'object_store'");
		Run(coord, "SET duckskein_exchange_spool_uri = 's3://remote-spool/run'");
		// Warm up availability cache so Worker 1 is selected for the upcoming distributed query.
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "30000");

		auto &worker1_db = *fixture.cluster.Instance(1).instance;
		const auto rejected_before = ReadMetrics(worker1_db).at("worker_queries_rejected").value;
		ValidChecker::Invalidate(worker1_db, "simulated fatal db error");

		// GROUP BY forces a spooled repartition exchange carrying remote spool_directory + serialized_secrets.
		const auto err = GetError(coord, "SELECT k, count(*) FROM fact GROUP BY k");
		REQUIRE_THAT(err, Contains("DuckSkein WORKER_UNAVAILABLE:") && Contains("simulated fatal db error"));
		REQUIRE(ReadMetrics(worker1_db).at("worker_queries_rejected").value == rejected_before + 1);

		const auto manager = ClusterManager::Get(*fixture.cluster.Instance(0).instance);
		REQUIRE(manager->FindAvailableWorkers(manager->GetCluster("")).size() == 2);
		REQUIRE_THAT(GetText(coord, "SELECT available, problem FROM duckskein_workers() WHERE endpoint = '" +
		                                fixture.cluster.Endpoint(1) + "'"),
		             Contains("false") && Contains("simulated fatal db error"));
	}

	SECTION("Full or duplicate Worker with remote spool and malformed secret rejects before WorkerQuery") {
		TestCertificates certs;
		TestCluster cluster(1, 2, certs.Node());
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);
		Run(worker_conn, "SET GLOBAL duckskein_max_concurrent_queries = 1");

		RawCoordinator holder(w0_ep, certs.Node());
		auto hold_msg = RawCoordinator::StartMessage("hold-slot", {w0_ep});
		holder.Send(MessageType::START_QUERY, RawCoordinator::Encode(hold_msg));
		REQUIRE(holder.WaitFor(MessageType::QUERY_READY));

		const auto rejected_before = ReadMetrics(worker_conn).at("worker_queries_rejected").value;
		{
			RawCoordinator full_client(w0_ep, certs.Node());
			auto rejected_msg = RawCoordinator::StartMessage("rejected-over-limit", {w0_ep});
			rejected_msg.spool_directory = "s3://remote-spool/q2";
			rejected_msg.serialized_secrets = {"not-a-valid-secret-payload"};
			full_client.Send(MessageType::START_QUERY, RawCoordinator::Encode(rejected_msg));
			REQUIRE_THAT(full_client.WaitForError(),
			             Contains("DuckSkein RESOURCE_EXHAUSTED:") && Contains("[MAX_CONCURRENT_QUERIES_EXCEEDED]"));
			REQUIRE(ReadMetrics(worker_conn).at("worker_queries_rejected").value == rejected_before + 1);
		}
		// Raise limit and verify duplicate query ID with remote spool + malformed secret returns DUPLICATE_QUERY.
		Run(worker_conn, "SET GLOBAL duckskein_max_concurrent_queries = 2");
		{
			RawCoordinator dup_client(w0_ep, certs.Node());
			auto dup_msg = RawCoordinator::StartMessage("hold-slot", {w0_ep});
			dup_msg.spool_directory = "s3://remote-spool/q3";
			dup_msg.serialized_secrets = {"not-a-valid-secret-payload"};
			dup_client.Send(MessageType::START_QUERY, RawCoordinator::Encode(dup_msg));
			REQUIRE_THAT(dup_client.WaitForError(), Contains("DUPLICATE_QUERY"));
			REQUIRE(ReadMetrics(worker_conn).at("worker_queries_rejected").value == rejected_before + 2);
		}
		holder.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		REQUIRE(holder.WaitFor(MessageType::QUERY_STOPPED));
	}

	SECTION("Explicit-transaction abandoned streaming OVERWRITE COPY before fetch discards files and keeps old files") {
		OpsFixture fixture(3);
		TestDirectory out_dir;
		auto &coord = fixture.cluster.Coordinator();

		const auto target = out_dir.Path("tx_overwrite_abandoned");
		std::filesystem::create_directories(target);
		const auto old_file = target + "/old.parquet";
		Run(coord, "COPY (SELECT -1::BIGINT AS i) TO '" + old_file + "' (FORMAT parquet)");
		REQUIRE(std::filesystem::exists(old_file));

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "BEGIN");
		const auto before = ReadMetrics(coord);

		ResultStream stream(client.Submit("COPY (SELECT i FROM fact) TO '" + target +
		                                  "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)"));
		while (true) {
			auto state = stream.Poll();
			if (state == QueryResultState::READY) {
				break;
			}
			REQUIRE(state != QueryResultState::EXECUTION_ERROR);
			REQUIRE(state != QueryResultState::FINISHED);
			state = stream.ExecuteTask();
			if (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE) {
				stream.WaitForTask();
			}
		}
		// Close without Fetch(): has_unread is true -> interrupted must discard active_copies and preserve old.parquet.
		stream.Close();

		const auto after = ReadMetrics(coord);
		REQUIRE(after.at("coordinator_queries_started").value == before.at("coordinator_queries_started").value + 1);
		REQUIRE(after.at("coordinator_queries_cancelled").value ==
		        before.at("coordinator_queries_cancelled").value + 1);
		REQUIRE(after.at("coordinator_queries_succeeded").value == before.at("coordinator_queries_succeeded").value);
		REQUIRE(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
		REQUIRE(std::filesystem::exists(old_file));
		REQUIRE(list_files(target) == vector<string> {"old.parquet"});
		Run(client, "ROLLBACK");
	}

	SECTION("Explicit-transaction abandoned streaming OVERWRITE COPY after first fetch discards files and records "
	        "cancelled") {
		OpsFixture fixture(3);
		TestDirectory out_dir;
		auto &coord = fixture.cluster.Coordinator();

		const auto target = out_dir.Path("tx_overwrite_after_fetch");
		std::filesystem::create_directories(target);
		const auto old_file = target + "/old.parquet";
		Run(coord, "COPY (SELECT -1::BIGINT AS i) TO '" + old_file + "' (FORMAT parquet)");
		REQUIRE(std::filesystem::exists(old_file));

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "BEGIN");
		const auto before = ReadMetrics(coord);

		ResultStream stream(client.Submit("COPY (SELECT i FROM fact) TO '" + target +
		                                  "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)"));
		auto chunk = stream.Fetch();
		REQUIRE(chunk);
		REQUIRE(chunk->size() == 1);
		// Close without trailing EOF Fetch(): must discard new files, keep old.parquet, invalidate tx, and record
		// cancelled rather than succeeded.
		stream.Close();

		const auto after = ReadMetrics(coord);
		REQUIRE(after.at("coordinator_queries_started").value == before.at("coordinator_queries_started").value + 1);
		REQUIRE(after.at("coordinator_queries_cancelled").value ==
		        before.at("coordinator_queries_cancelled").value + 1);
		REQUIRE(after.at("coordinator_queries_succeeded").value == before.at("coordinator_queries_succeeded").value);
		REQUIRE(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
		REQUIRE(std::filesystem::exists(old_file));
		REQUIRE(list_files(target) == vector<string> {"old.parquet"});
		REQUIRE_THAT(GetError(client, "SELECT 1"), Contains("aborted"));
		Run(client, "ROLLBACK");
		REQUIRE(list_files(target) == vector<string> {"old.parquet"});

		// Consuming explicit-tx streaming OVERWRITE COPY through EOF Fetch() commits and records succeeded.
		Run(client, "BEGIN");
		const auto before_ok = ReadMetrics(coord);
		ResultStream ok_stream(client.Submit("COPY (SELECT i FROM fact) TO '" + target +
		                                     "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)"));
		idx_t count_rows = 0;
		while (auto c = ok_stream.Fetch()) {
			count_rows += c->size();
		}
		REQUIRE(count_rows == 1);
		ok_stream.Close();
		const auto after_ok = ReadMetrics(coord);
		REQUIRE(after_ok.at("coordinator_queries_succeeded").value ==
		        before_ok.at("coordinator_queries_succeeded").value + 1);
		REQUIRE(after_ok.at("coordinator_queries_cancelled").value ==
		        before_ok.at("coordinator_queries_cancelled").value);
		REQUIRE_FALSE(std::filesystem::exists(old_file));
		REQUIRE(!list_files(target).empty());
		Run(client, "COMMIT");
	}

	SECTION("Explicit-transaction abandoned streaming RETURN_STATS COPY after first fetch discards files and records "
	        "cancelled") {
		OpsFixture fixture(3);
		TestDirectory out_dir;
		auto &coord = fixture.cluster.Coordinator();

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");

		// 1. Two EOF-fetched streaming RETURN_STATS COPYs inside BEGIN ... COMMIT succeed and preserve all files.
		const auto committed_dir1 = out_dir.Path("tx_stats_ok_1");
		const auto committed_dir2 = out_dir.Path("tx_stats_ok_2");
		Run(client, "BEGIN");
		const auto before_commit = ReadMetrics(coord);
		for (const auto &dir : vector<string> {committed_dir1, committed_dir2}) {
			ResultStream ok_stream(client.Submit("COPY (SELECT i FROM fact) TO '" + dir +
			                                     "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)"));
			idx_t stats_rows = 0;
			while (auto c = ok_stream.Fetch()) {
				stats_rows += c->size();
			}
			REQUIRE(stats_rows > 0);
			ok_stream.Close();
		}
		Run(client, "COMMIT");
		const auto after_commit = ReadMetrics(coord);
		REQUIRE(after_commit.at("coordinator_queries_succeeded").value ==
		        before_commit.at("coordinator_queries_succeeded").value + 2);
		REQUIRE(after_commit.at("coordinator_queries_cancelled").value ==
		        before_commit.at("coordinator_queries_cancelled").value);
		REQUIRE(!list_files(committed_dir1).empty());
		REQUIRE(!list_files(committed_dir2).empty());

		// 2. Abandoning a 1-chunk RETURN_STATS COPY via Fetch(); Close(); inside BEGIN discards uncommitted files,
		// invalidates the transaction, and records coordinator_queries_cancelled (not succeeded).
		const auto prior_dir = out_dir.Path("tx_stats_prior");
		const auto abandoned_dir = out_dir.Path("tx_stats_abandoned");
		Run(client, "BEGIN");
		{
			ResultStream prior_stream(client.Submit("COPY (SELECT i FROM fact) TO '" + prior_dir +
			                                        "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)"));
			while (prior_stream.Fetch()) {
			}
			prior_stream.Close();
			REQUIRE(!list_files(prior_dir).empty());
		}
		const auto before_abandon = ReadMetrics(coord);
		{
			ResultStream abandon_stream(client.Submit("COPY (SELECT i FROM fact) TO '" + abandoned_dir +
			                                          "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)"));
			auto chunk = abandon_stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() > 0);
			abandon_stream.Close();
		}
		const auto after_abandon = ReadMetrics(coord);
		REQUIRE(after_abandon.at("coordinator_queries_cancelled").value ==
		        before_abandon.at("coordinator_queries_cancelled").value + 1);
		REQUIRE(after_abandon.at("coordinator_queries_succeeded").value ==
		        before_abandon.at("coordinator_queries_succeeded").value);
		REQUIRE(after_abandon.at("coordinator_queries_failed").value ==
		        before_abandon.at("coordinator_queries_failed").value);
		REQUIRE(list_files(abandoned_dir).empty());
		REQUIRE(list_files(prior_dir).empty());
		REQUIRE_THAT(GetError(client, "SELECT 1"), Contains("aborted"));
		Run(client, "ROLLBACK");

		// 3. A failed COPY inside BEGIN records coordinator_queries_failed (not cancelled) and discards its files.
		const auto fail_dir = out_dir.Path("tx_copy_fail");
		Run(client, "BEGIN");
		const auto before_fail = ReadMetrics(coord);
		const auto copy_err = GetError(client, "COPY (SELECT ('bad' || i)::INTEGER AS x FROM fact) TO '" + fail_dir +
		                                           "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)");
		REQUIRE_THAT(copy_err, Contains("Conversion Error"));
		const auto after_fail = ReadMetrics(coord);
		REQUIRE(after_fail.at("coordinator_queries_failed").value ==
		        before_fail.at("coordinator_queries_failed").value + 1);
		REQUIRE(after_fail.at("coordinator_queries_cancelled").value ==
		        before_fail.at("coordinator_queries_cancelled").value);
		REQUIRE(list_files(fail_dir).empty());
		Run(client, "ROLLBACK");

		// 4. Read-only SELECT stream inside BEGIN closed after popping its final row still succeeds and keeps tx valid.
		Run(client, "BEGIN");
		const auto before_ro = ReadMetrics(coord);
		{
			ResultStream ro_stream(client.Submit("SELECT count(*) FROM fact"));
			auto chunk = ro_stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 1);
			ro_stream.Close();
		}
		const auto after_ro = ReadMetrics(coord);
		REQUIRE(after_ro.at("coordinator_queries_succeeded").value ==
		        before_ro.at("coordinator_queries_succeeded").value + 1);
		REQUIRE(after_ro.at("coordinator_queries_cancelled").value ==
		        before_ro.at("coordinator_queries_cancelled").value);
		Run(client, "COMMIT");
	}

	SECTION("Autocommit abandoned streaming COPY, INSERT, and CTAS after first fetch record cancelled") {
		OpsFixture fixture(3);
		TestDirectory out_dir;
		auto &coord = fixture.cluster.Coordinator();

		// 1. Autocommit streaming COPY closed after popping 1-row Count without trailing EOF Fetch().
		{
			const auto target = out_dir.Path("autocommit_copy_abandoned");
			std::filesystem::create_directories(target);
			const auto old_file = target + "/old.parquet";
			Run(coord, "COPY (SELECT -1::BIGINT AS i) TO '" + old_file + "' (FORMAT parquet)");

			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			const auto before = ReadMetrics(coord);

			ResultStream stream(client.Submit("COPY (SELECT i FROM fact) TO '" + target +
			                                  "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 1);
			stream.Close();

			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
			REQUIRE(after.at("coordinator_queries_failed").value == before.at("coordinator_queries_failed").value);
			REQUIRE(std::filesystem::exists(old_file));
			REQUIRE(list_files(target) == vector<string> {"old.parquet"});

			// Consuming COPY through EOF Fetch() commits and records succeeded.
			const auto before_ok = ReadMetrics(coord);
			ResultStream ok_stream(client.Submit("COPY (SELECT i FROM fact) TO '" + target +
			                                     "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)"));
			idx_t count_rows = 0;
			while (auto c = ok_stream.Fetch()) {
				count_rows += c->size();
			}
			REQUIRE(count_rows == 1);
			ok_stream.Close();
			const auto after_ok = ReadMetrics(coord);
			REQUIRE(after_ok.at("coordinator_queries_succeeded").value ==
			        before_ok.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after_ok.at("coordinator_queries_cancelled").value ==
			        before_ok.at("coordinator_queries_cancelled").value);
			REQUIRE_FALSE(std::filesystem::exists(old_file));
			REQUIRE(!list_files(target).empty());
		}

		// 2. Autocommit streaming INSERT closed after popping 1-row Count without trailing EOF Fetch().
		{
			Run(coord, "CREATE TABLE dst_insert(i BIGINT)");
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			const auto before = ReadMetrics(coord);

			ResultStream stream(client.Submit("INSERT INTO dst_insert SELECT i FROM fact"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 1);
			stream.Close();

			REQUIRE(GetText(coord, "SELECT count(*) FROM dst_insert") == "0");
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);

			// Consuming INSERT through EOF Fetch() commits and records succeeded.
			const auto before_ok = ReadMetrics(coord);
			ResultStream ok_stream(client.Submit("INSERT INTO dst_insert SELECT i FROM fact"));
			while (ok_stream.Fetch()) {
			}
			ok_stream.Close();
			REQUIRE(GetText(coord, "SELECT count(*) FROM dst_insert") == "30000");
			const auto after_ok = ReadMetrics(coord);
			REQUIRE(after_ok.at("coordinator_queries_succeeded").value ==
			        before_ok.at("coordinator_queries_succeeded").value + 1);
			REQUIRE(after_ok.at("coordinator_queries_cancelled").value ==
			        before_ok.at("coordinator_queries_cancelled").value);
		}

		// 3. Autocommit streaming CTAS closed after popping 1-row Count without trailing EOF Fetch().
		{
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			const auto before = ReadMetrics(coord);

			ResultStream stream(client.Submit("CREATE TABLE ctas_abandoned AS SELECT i FROM fact"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 1);
			stream.Close();

			REQUIRE_THAT(GetError(coord, "SELECT count(*) FROM ctas_abandoned"), Contains("does not exist"));
			const auto after = ReadMetrics(coord);
			REQUIRE(after.at("coordinator_queries_cancelled").value ==
			        before.at("coordinator_queries_cancelled").value + 1);
			REQUIRE(after.at("coordinator_queries_succeeded").value ==
			        before.at("coordinator_queries_succeeded").value);
		}
	}

	SECTION("Explicit-transaction abandoned streaming INSERT after first fetch records cancelled") {
		OpsFixture fixture(3);
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "CREATE TABLE tx_dst(i BIGINT)");

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "BEGIN");
		const auto before = ReadMetrics(coord);

		ResultStream stream(client.Submit("INSERT INTO tx_dst SELECT i FROM fact"));
		auto chunk = stream.Fetch();
		REQUIRE(chunk);
		REQUIRE(chunk->size() == 1);
		stream.Close();

		const auto after = ReadMetrics(coord);
		REQUIRE(after.at("coordinator_queries_cancelled").value ==
		        before.at("coordinator_queries_cancelled").value + 1);
		REQUIRE(after.at("coordinator_queries_succeeded").value == before.at("coordinator_queries_succeeded").value);
		REQUIRE_THAT(GetError(client, "SELECT 1"), Contains("aborted"));
		Run(client, "ROLLBACK");
		REQUIRE(GetText(coord, "SELECT count(*) FROM tx_dst") == "0");
	}

	SECTION("ExchangeOutput Send and SendToAll count zero rows and bytes on closed Link") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		const auto metrics = MetricsRegistry::Get(*db.instance);
		TestDirectory dir;
		auto &fs = FileSystem::GetFileSystem(*db.instance);

		auto make_chunk = [&]() {
			auto chunk = Run(conn, "SELECT range AS i FROM range(10)")->Fetch();
			REQUIRE(chunk->size() == 10);
			return chunk;
		};

		// Point-to-point Send to an already-closed Link.
		{
			auto closed_link = make_shared_ptr<Link>(Allocator::DefaultAllocator());
			closed_link->Close();
			vector<ExchangeOutput::Consumer> consumers(1);
			consumers[0].link = closed_link;
			ExchangeOutput out(0, std::move(consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
			                   /*compress_chunks=*/true, metrics);

			const auto before = ReadMetrics(conn);
			auto chunk = make_chunk();
			out.Send(0, chunk);
			const auto after = ReadMetrics(conn);
			REQUIRE(out.BytesSent() == 0);
			REQUIRE(out.RowsSent() == vector<idx_t> {0});
			REQUIRE(out.IsClosed());
			REQUIRE(after.at("exchange_bytes_sent").value == before.at("exchange_bytes_sent").value);
			REQUIRE(after.at("exchange_rows_sent").value == before.at("exchange_rows_sent").value);
		}

		// Broadcast SendToAll with 2 already-closed Links.
		{
			vector<ExchangeOutput::Consumer> consumers(2);
			for (idx_t i = 0; i < 2; i++) {
				auto link = make_shared_ptr<Link>(Allocator::DefaultAllocator());
				link->Close();
				consumers[i].link = std::move(link);
			}
			ExchangeOutput out(1, std::move(consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
			                   /*compress_chunks=*/true, metrics);

			const auto before = ReadMetrics(conn);
			auto chunk = make_chunk();
			out.SendToAll(chunk);
			const auto after = ReadMetrics(conn);
			REQUIRE(out.BytesSent() == 0);
			REQUIRE(out.RowsSent() == vector<idx_t> {0, 0});
			REQUIRE(out.IsClosed());
			REQUIRE(after.at("exchange_bytes_sent").value == before.at("exchange_bytes_sent").value);
			REQUIRE(after.at("exchange_rows_sent").value == before.at("exchange_rows_sent").value);
		}

		// Mixed SendToAll: 1 closed Link + 1 open spooled consumer counts only the open consumer.
		{
			auto closed_link = make_shared_ptr<Link>(Allocator::DefaultAllocator());
			closed_link->Close();
			vector<ExchangeOutput::Consumer> consumers(2);
			consumers[0].spool = make_uniq<SpoolWriter>(fs, Allocator::DefaultAllocator(), dir.Path("mixed_spool"));
			consumers[1].link = closed_link;
			ExchangeOutput out(2, std::move(consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
			                   /*compress_chunks=*/true, metrics);

			const auto before = ReadMetrics(conn);
			auto chunk = make_chunk();
			out.SendToAll(chunk);
			const auto after = ReadMetrics(conn);
			REQUIRE(out.BytesSent() > 0);
			REQUIRE(out.RowsSent()[0] == 10);
			REQUIRE(after.at("exchange_rows_sent").value == before.at("exchange_rows_sent").value + 10);
			REQUIRE(after.at("exchange_bytes_sent").value == before.at("exchange_bytes_sent").value + out.BytesSent());
		}
	}

	SECTION("Multi-frame >64 MiB split counts exact delivered rows when consumer closes between frames") {
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		const auto metrics = MetricsRegistry::Get(*db.instance);

		class SinkHandle : public FileHandle {
		public:
			SinkHandle(FileSystem &fs, string path, FileOpenFlags flags) : FileHandle(fs, std::move(path), flags) {
			}
			void Close() override {
			}
		};

		class CloseOnFirstWriteFS : public FileSystem {
		public:
			std::function<void()> on_first_write;
			idx_t write_calls = 0;

			string GetName() const override {
				return "CloseOnFirstWriteFS";
			}
			unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
			                                optional_ptr<FileOpener>) override {
				return make_uniq<SinkHandle>(*this, path, flags);
			}
			int64_t Write(FileHandle &, void *, int64_t nr_bytes) override {
				write_calls++;
				if (write_calls == 1 && on_first_write) {
					on_first_write();
				}
				return nr_bytes;
			}
		};

		// Build a 2-row ~80 MiB BLOB chunk with pseudo-random bytes so ChunkCodec::Encode splits it into 2 frames
		// (1 row each) even with spool compression enabled.
		constexpr idx_t ROW_BYTES = 40ULL * 1024ULL * 1024ULL;
		auto make_huge_two_row_chunk = [&]() {
			auto chunk = make_uniq<DataChunk>();
			chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BLOB}, 2);
			uint64_t state = 0x123456789ABCDEF0ULL;
			string payload(ROW_BYTES, '\0');
			for (idx_t row = 0; row < 2; row++) {
				uint64_t *words = reinterpret_cast<uint64_t *>(&payload[0]);
				for (idx_t w = 0; w < ROW_BYTES / sizeof(uint64_t); w++) {
					state ^= state >> 12;
					state ^= state << 25;
					state ^= state >> 27;
					words[w] = state * 2685821657736338717ULL;
				}
				chunk->data[0].Append(Value::BLOB_RAW(payload));
			}
			chunk->CheckCardinality(2);
			return chunk;
		};

		auto sample_chunk = make_huge_two_row_chunk();
		const auto encoded_frames =
		    ChunkCodec::Encode(0, *sample_chunk, /*compressed=*/true, Allocator::DefaultAllocator());
		REQUIRE(encoded_frames.size() == 2);
		const idx_t frame0_bytes = encoded_frames[0]->GetPosition();
		REQUIRE(ChunkCodec::DecodeRowCount(encoded_frames[0]->GetData(), frame0_bytes) == 1);

		// Point-to-point Send: consumer 0 closes during frame 0's block write; frame 1 is skipped.
		{
			CloseOnFirstWriteFS mock_fs;
			vector<ExchangeOutput::Consumer> consumers(1);
			consumers[0].spool = make_uniq<SpoolWriter>(mock_fs, Allocator::DefaultAllocator(), "mock://p2p_split");
			ExchangeOutput out(0, std::move(consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
			                   /*compress_chunks=*/true, metrics);
			mock_fs.on_first_write = [&]() {
				out.CloseConsumer(0);
			};

			const auto before = ReadMetrics(conn);
			auto chunk = make_huge_two_row_chunk();
			out.Send(0, chunk);
			const auto after = ReadMetrics(conn);
			REQUIRE(mock_fs.write_calls == 1);
			REQUIRE(out.BytesSent() == frame0_bytes);
			REQUIRE(out.RowsSent() == vector<idx_t> {1});
			REQUIRE(after.at("exchange_bytes_sent").value == before.at("exchange_bytes_sent").value + frame0_bytes);
			REQUIRE(after.at("exchange_rows_sent").value == before.at("exchange_rows_sent").value + 1);
		}

		// Broadcast SendToAll: consumer 0 closes during frame 0's block write; frame 1 is skipped.
		{
			CloseOnFirstWriteFS mock_fs;
			vector<ExchangeOutput::Consumer> consumers(1);
			consumers[0].spool = make_uniq<SpoolWriter>(mock_fs, Allocator::DefaultAllocator(), "mock://bcast_split");
			ExchangeOutput out(1, std::move(consumers), 1024ULL * 1024ULL, Allocator::DefaultAllocator(),
			                   /*compress_chunks=*/true, metrics);
			mock_fs.on_first_write = [&]() {
				out.CloseConsumer(0);
			};

			const auto before = ReadMetrics(conn);
			auto chunk = make_huge_two_row_chunk();
			out.SendToAll(chunk);
			const auto after = ReadMetrics(conn);
			REQUIRE(mock_fs.write_calls == 1);
			REQUIRE(out.BytesSent() == frame0_bytes);
			REQUIRE(out.RowsSent() == vector<idx_t> {1});
			REQUIRE(after.at("exchange_bytes_sent").value == before.at("exchange_bytes_sent").value + frame0_bytes);
			REQUIRE(after.at("exchange_rows_sent").value == before.at("exchange_rows_sent").value + 1);
		}
	}

	SECTION("Ordered GATHER stage parked on credit cancelled via STOP_QUERY does not complete") {
		TestCluster cluster(1);
		TestDirectory data_dir;
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);
		const auto parquet_path = data_dir.Path("ordered_rows.parquet");
		Run(worker_conn, "COPY (SELECT range::BIGINT AS i, repeat('x', 1000) || range::VARCHAR AS s FROM range(6000)) "
		                 "TO '" +
		                     parquet_path + "' (FORMAT parquet)");

		auto start = RawCoordinator::StartMessage("ordered-credit-stop", {w0_ep});
		start.position = 0;
		start.exchange_credit_bytes = 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so repetitive padding exceeds the 1 MiB credit window deterministically.
		start.exchange_compression = false;
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_conn.context);

		Exchange gather_ex;
		gather_ex.id = 0;
		gather_ex.kind = ExchangeKind::GATHER;
		gather_ex.ordered = true;
		gather_ex.fixed_order = true;
		gather_ex.types = {LogicalType::VARCHAR};
		gather_ex.producers = {0};
		gather_ex.consumers = {1};
		start.exchanges.push_back(std::move(gather_ex));
		// ORDER BY materializes all 6000 rows (~6 MiB) before SendInOrder pops chunk 0 (> 2 MiB > 1 MiB credit
		// window), so chunk 1 immediately parks in SendInOrder waiting for credit.
		start.tasks.push_back(
		    {0, encode_simple_plan(worker_conn, "SELECT s FROM read_parquet('" + parquet_path + "') ORDER BY i")});

		const auto before = ReadMetrics(worker_conn);
		RawCoordinator raw(w0_ep);
		raw.Send(MessageType::START_QUERY, RawCoordinator::Encode(start));
		REQUIRE(raw.WaitFor(MessageType::QUERY_READY));
		raw.Send(MessageType::RUN_QUERY, "");

		idx_t received_row_bytes = 0;
		while (received_row_bytes < 1024ULL * 1024ULL) {
			MessageType mtype;
			idx_t payload_bytes = 0;
			REQUIRE(raw.ReadFrame(mtype, payload_bytes));
			REQUIRE(mtype != MessageType::STAGE_FINISHED);
			REQUIRE(mtype != MessageType::QUERY_FAILED);
			if (mtype == MessageType::EXCHANGE_ROWS) {
				received_row_bytes += payload_bytes;
			}
		}

		raw.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		bool saw_stage_finished = false;
		while (true) {
			MessageType mtype;
			idx_t payload_bytes = 0;
			REQUIRE(raw.ReadFrame(mtype, payload_bytes));
			if (mtype == MessageType::STAGE_FINISHED) {
				saw_stage_finished = true;
			}
			if (mtype == MessageType::QUERY_STOPPED) {
				break;
			}
		}
		REQUIRE_FALSE(saw_stage_finished);

		const auto after = ReadMetrics(worker_conn);
		REQUIRE(after.at("worker_stages_started").value == before.at("worker_stages_started").value + 1);
		REQUIRE(after.at("worker_stages_completed").value == before.at("worker_stages_completed").value);
		REQUIRE(after.at("worker_stages_failed").value == before.at("worker_stages_failed").value);
	}

	SECTION("RANGE stage parked on credit cancelled via STOP_QUERY does not complete") {
		TestCluster cluster(1);
		TestDirectory data_dir;
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);
		const auto parquet_path = data_dir.Path("range_rows.parquet");
		Run(worker_conn, "COPY (SELECT range::BIGINT AS i, repeat('y', 1000) AS s FROM range(6000)) TO '" +
		                     parquet_path + "' (FORMAT parquet)");

		auto start = RawCoordinator::StartMessage("range-credit-stop", {w0_ep});
		start.position = 0;
		start.exchange_credit_bytes = 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so repetitive padding exceeds the 1 MiB credit window deterministically.
		start.exchange_compression = false;
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_conn.context);

		Exchange range_ex;
		range_ex.id = 0;
		range_ex.kind = ExchangeKind::RANGE;
		range_ex.types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		range_ex.producers = {0};
		range_ex.consumers = {1};
		range_ex.range_keys = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		range_ex.preserve_peers = true;
		start.exchanges.push_back(std::move(range_ex));
		start.tasks.push_back(
		    {0, encode_simple_plan(worker_conn, "SELECT i, s FROM read_parquet('" + parquet_path + "')")});

		const auto before = ReadMetrics(worker_conn);
		RawCoordinator raw(w0_ep);
		raw.Send(MessageType::START_QUERY, RawCoordinator::Encode(start));
		REQUIRE(raw.WaitFor(MessageType::QUERY_READY));
		raw.Send(MessageType::RUN_QUERY, "");
		REQUIRE(raw.WaitFor(MessageType::RANGE_SAMPLE));
		raw.Send(MessageType::RANGE_SPLITTERS, RawCoordinator::Encode(RangeSplittersMessage {0, {}}));

		idx_t received_row_bytes = 0;
		while (received_row_bytes < 1024ULL * 1024ULL) {
			MessageType mtype;
			idx_t payload_bytes = 0;
			REQUIRE(raw.ReadFrame(mtype, payload_bytes));
			REQUIRE(mtype != MessageType::STAGE_FINISHED);
			REQUIRE(mtype != MessageType::QUERY_FAILED);
			if (mtype == MessageType::EXCHANGE_ROWS) {
				received_row_bytes += payload_bytes;
			}
		}

		raw.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		bool saw_stage_finished = false;
		while (true) {
			MessageType mtype;
			idx_t payload_bytes = 0;
			REQUIRE(raw.ReadFrame(mtype, payload_bytes));
			if (mtype == MessageType::STAGE_FINISHED) {
				saw_stage_finished = true;
			}
			if (mtype == MessageType::QUERY_STOPPED) {
				break;
			}
		}
		REQUIRE_FALSE(saw_stage_finished);

		const auto after = ReadMetrics(worker_conn);
		REQUIRE(after.at("worker_stages_started").value == before.at("worker_stages_started").value + 1);
		REQUIRE(after.at("worker_stages_completed").value == before.at("worker_stages_completed").value);
		REQUIRE(after.at("worker_stages_failed").value == before.at("worker_stages_failed").value);
	}

	SECTION("MATERIALIZED window-patch stage cancelled via STOP_QUERY during ApplyWindowPatch does not complete") {
		TestCluster cluster(1);
		TestDirectory data_dir;
		Connection worker_conn(cluster.Instance(0));
		const auto w0_ep = cluster.Endpoint(0);
		constexpr idx_t ROW_COUNT = 2000000;
		const auto parquet_path = data_dir.Path("window_patch_rows.parquet");
		Run(worker_conn, "COPY (SELECT range::BIGINT AS i FROM range(" + std::to_string(ROW_COUNT) + ")) TO '" +
		                     parquet_path + "' (FORMAT parquet)");

		auto start = RawCoordinator::StartMessage("materialized-window-patch-stop", {w0_ep});
		start.position = 0;
		start.exchange_credit_bytes = 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so repetitive padding exceeds the 1 MiB credit window deterministically.
		start.exchange_compression = false;
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_conn.context);

		Exchange patch_ex;
		patch_ex.id = 0;
		patch_ex.kind = ExchangeKind::MATERIALIZED;
		patch_ex.types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT,
		                  LogicalType::BIGINT};
		patch_ex.producers = {0};
		patch_ex.consumers = {0};
		patch_ex.reader_counts = {1};
		patch_ex.window_patch.enabled = true;
		patch_ex.window_patch.input_column_count = 1;
		patch_ex.window_patch.stage_types = patch_ex.types;
		patch_ex.window_patch.ops = {{WindowPatchKind::ADD_PREFIX_ROWS, 1, 0, 0},
		                             {WindowPatchKind::ADD_PREFIX_ROWS, 2, 0, 0},
		                             {WindowPatchKind::ADD_PREFIX_ROWS, 3, 0, 0},
		                             {WindowPatchKind::ADD_PREFIX_ROWS, 4, 0, 0}};
		start.exchanges.push_back(std::move(patch_ex));
		start.tasks.push_back(
		    {0, encode_simple_plan(worker_conn, "SELECT i, i AS a, i AS b, i AS c, i AS d FROM read_parquet('" +
		                                            parquet_path + "')")});

		const auto before = ReadMetrics(worker_conn);
		auto &bm = BufferManager::GetBufferManager(*cluster.Instance(0).instance);
		RawCoordinator raw(w0_ep);
		raw.Send(MessageType::START_QUERY, RawCoordinator::Encode(start));
		REQUIRE(raw.WaitFor(MessageType::QUERY_READY));
		raw.Send(MessageType::RUN_QUERY, "");
		REQUIRE(raw.WaitFor(MessageType::WINDOW_SUMMARY));

		// Wait until ApplyWindowPatch allocates its first BufferManager output block, guaranteeing ExecuteStage has
		// exited the WINDOW_PATCH wait and is inside ApplyWindowPatch before STOP_QUERY arrives.
		const idx_t mem_before = bm.GetUsedMemory();
		WindowPatchData patch;
		patch.total_rows = ROW_COUNT + 1;
		patch.prefix_rows = 1;
		raw.Send(MessageType::WINDOW_PATCH, RawCoordinator::Encode(WindowPatchMessage {0, std::move(patch)}));
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		while (bm.GetUsedMemory() <= mem_before && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		REQUIRE(bm.GetUsedMemory() > mem_before);

		raw.Send(MessageType::STOP_QUERY, RawCoordinator::Encode(StopQueryMessage()));
		bool saw_stage_finished = false;
		while (true) {
			MessageType mtype;
			idx_t payload_bytes = 0;
			REQUIRE(raw.ReadFrame(mtype, payload_bytes));
			if (mtype == MessageType::STAGE_FINISHED) {
				saw_stage_finished = true;
			}
			if (mtype == MessageType::QUERY_STOPPED) {
				break;
			}
		}
		REQUIRE_FALSE(saw_stage_finished);

		const auto after = ReadMetrics(worker_conn);
		REQUIRE(after.at("worker_stages_started").value == before.at("worker_stages_started").value + 1);
		REQUIRE(after.at("worker_stages_completed").value == before.at("worker_stages_completed").value);
		REQUIRE(after.at("worker_stages_failed").value == before.at("worker_stages_failed").value);
	}

	SECTION("MaterializedExchange::Publish returns false after Fail and true normally or with zero readers") {
		DuckDB db(nullptr);
		Connection conn(db);
		const auto make_collection = [&]() {
			auto coll = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(),
			                                            vector<LogicalType> {LogicalType::BIGINT});
			auto result = Run(conn, "SELECT range::BIGINT FROM range(10)");
			while (auto chunk = result->Fetch()) {
				coll->Append(*chunk);
			}
			return coll;
		};

		// Normal publish with expected_readers > 0 returns true and retains collection until readers close.
		{
			auto ex = make_shared_ptr<MaterializedExchange>(1);
			REQUIRE(ex->Publish(make_collection()));
			REQUIRE(ex->HasCollection());
			auto reader = ex->OpenReader();
			reader->Close();
			REQUIRE_FALSE(ex->HasCollection());
		}

		// Publish with expected_readers == 0 returns true and drops collection immediately.
		{
			auto ex = make_shared_ptr<MaterializedExchange>(0);
			REQUIRE(ex->Publish(make_collection()));
			REQUIRE_FALSE(ex->HasCollection());
		}

		// Publish after Fail returns false and drops collection immediately (with readers > 0 and == 0).
		for (const idx_t expected_readers : vector<idx_t> {1, 0}) {
			auto ex = make_shared_ptr<MaterializedExchange>(expected_readers);
			ex->Fail(ErrorData(InterruptException()));
			REQUIRE_FALSE(ex->Publish(make_collection()));
			REQUIRE_FALSE(ex->HasCollection());
		}
	}
}
