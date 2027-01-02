#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/cluster/cluster_config.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/endpoint.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein_extension.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <thread>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

using ResultStream = QueryResultStream<ChunkFormat>;

string ErrorOf(const std::function<void()> &fn) {
	try {
		fn();
	} catch (const std::exception &ex) {
		return ErrorData(ex).RawMessage();
	}
	return string();
}

string GetQueryError(Connection &conn, const string &sql) {
	const auto res = conn.Query(sql);
	REQUIRE(res->HasError());
	return res->GetError();
}

unordered_map<string, uint64_t> ReadMetricValues(DatabaseInstance &db) {
	unordered_map<string, uint64_t> out;
	for (const auto &entry : MetricsRegistry::Get(db)->Snapshot(db)) {
		out[entry.name] = entry.value;
	}
	return out;
}

void ApplyTransportSettings(Connection &conn, const TransportSettings &transport) {
	Run(conn, "SET GLOBAL duckskein_tls_cert_path = '" + transport.tls_cert_path + "'");
	Run(conn, "SET GLOBAL duckskein_tls_key_path = '" + transport.tls_key_path + "'");
	Run(conn, "SET GLOBAL duckskein_tls_ca_path = '" + transport.tls_ca_path + "'");
	Run(conn, string("SET GLOBAL duckskein_insecure_plaintext = ") + (transport.insecure_plaintext ? "true" : "false"));
}

// Deterministic latch UDF used to pause a specific Worker on a specific retry attempt before any row is emitted.
struct MidStageBarrier {
	static std::mutex registry_lock;
	static unordered_map<DatabaseInstance *, MidStageBarrier *> by_db;

	std::mutex lock;
	std::condition_variable cv;
	DatabaseInstance *coord_db = nullptr;
	DatabaseInstance *worker_db = nullptr;
	uint64_t expected_retries = 0;
	bool entered = false;
	bool released = false;

	MidStageBarrier(DatabaseInstance &coord_db_p, uint64_t expected_retries_p)
	    : coord_db(&coord_db_p), expected_retries(expected_retries_p) {
	}
	~MidStageBarrier() {
		Release();
		if (worker_db) {
			std::lock_guard<std::mutex> guard(registry_lock);
			if (by_db.count(worker_db) && by_db[worker_db] == this) {
				by_db.erase(worker_db);
			}
		}
	}

	bool WaitUntilEntered(std::chrono::seconds timeout = std::chrono::seconds(30)) {
		std::unique_lock<std::mutex> guard(lock);
		return cv.wait_for(guard, timeout, [this]() { return entered; });
	}

	void Release() {
		{
			std::lock_guard<std::mutex> guard(lock);
			released = true;
		}
		cv.notify_all();
	}

	static void PauseFunction(DataChunk &args, ExpressionState &state, Vector &result) {
		auto &ctx = state.GetContext();
		MidStageBarrier *barrier = nullptr;
		{
			std::lock_guard<std::mutex> guard(registry_lock);
			auto it = by_db.find(ctx.db.get());
			if (it != by_db.end()) {
				barrier = it->second;
			}
		}
		if (barrier) {
			uint64_t retried = 0;
			for (const auto &m : MetricsRegistry::Get(*barrier->coord_db)->Snapshot(*barrier->coord_db)) {
				if (string(m.name) == "queries_retried") {
					retried = m.value;
					break;
				}
			}
			if (retried == barrier->expected_retries) {
				{
					std::lock_guard<std::mutex> guard(barrier->lock);
					barrier->entered = true;
				}
				barrier->cv.notify_all();
				std::unique_lock<std::mutex> guard(barrier->lock);
				while (!barrier->released && !ctx.IsInterrupted()) {
					barrier->cv.wait_for(guard, std::chrono::milliseconds(10));
				}
				if (ctx.IsInterrupted()) {
					throw InterruptException();
				}
			}
		}
		result.Reference(args.data[0]);
	}

	static void RegisterOnWorkers(TestCluster &cluster, idx_t worker_count, const string &fn_name,
	                              unordered_map<idx_t, MidStageBarrier *> barriers_by_worker) {
		for (idx_t w = 0; w < worker_count; w++) {
			auto *wdb = cluster.Instance(w).instance.get();
			if (barriers_by_worker.count(w)) {
				auto *barrier = barriers_by_worker.at(w);
				barrier->worker_db = wdb;
				std::lock_guard<std::mutex> guard(registry_lock);
				by_db[wdb] = barrier;
			}
			ExtensionLoader loader(*cluster.Instance(w).instance, fn_name + "_ext_" + to_string(w));
			loader.RegisterFunction(
			    ScalarFunction(Identifier(fn_name), {LogicalType::BIGINT}, LogicalType::BIGINT, PauseFunction));
		}
	}
};

std::mutex MidStageBarrier::registry_lock;
unordered_map<DatabaseInstance *, MidStageBarrier *> MidStageBarrier::by_db;

struct RetryFixture {
	explicit RetryFixture(idx_t workers = 3, idx_t threads = 2) : cluster(workers, threads) {
		auto &coord = cluster.Coordinator();
		for (idx_t file = 0; file < 6; file++) {
			Run(coord, StringUtil::Format("COPY (SELECT range + %llu * 1000 AS i, (range %% 17) AS k, "
			                              "'v_' || (range %% 50) AS payload FROM range(1000)) TO '%s'",
			                              file, dir.Path(StringUtil::Format("fact_%llu.parquet", file))));
		}
		for (idx_t file = 0; file < 3; file++) {
			Run(coord, StringUtil::Format("COPY (SELECT range AS k, range * 10 AS weight FROM range(17)) TO '%s'",
			                              dir.Path(StringUtil::Format("dim_%llu.parquet", file))));
		}
		Run(coord, "CREATE VIEW fact AS FROM '" + dir.Path("fact_*.parquet") + "'");
		Run(coord, "CREATE VIEW dim AS FROM '" + dir.Path("dim_*.parquet") + "'");
	}

	vector<string> LocalRows(const string &sql) {
		Connection local(cluster.Instance(0));
		Run(local, "SET duckskein_execution = 'off'");
		return Rows(*Run(local, sql));
	}

	TestCluster cluster;
	TestDirectory dir;
};

} // namespace

TEST_CASE("Endpoints validate RFC 1123 DNS hostnames, wildcards, and loopback rules", "[dns][network]") {
	// Valid IP literals.
	const auto ipv4 = Endpoint::Parse("127.0.0.1:7400");
	REQUIRE(ipv4.ToString() == "127.0.0.1:7400");
	REQUIRE(ipv4.IsIpLiteral());
	REQUIRE_FALSE(ipv4.IsDnsHostname());
	REQUIRE_FALSE(ipv4.IsWildcard());
	REQUIRE(ipv4.IsLoopback());

	const auto ipv6 = Endpoint::Parse("[::1]:7400");
	REQUIRE(ipv6.ToString() == "[::1]:7400");
	REQUIRE(ipv6.IsIpLiteral());
	REQUIRE_FALSE(ipv6.IsDnsHostname());
	REQUIRE_FALSE(ipv6.IsWildcard());
	REQUIRE(ipv6.IsLoopback());

	// Valid DNS hostnames with case canonicalization and optional single trailing dot.
	const auto local_dns = Endpoint::Parse("LocalHost.:7400");
	REQUIRE(local_dns.ToString() == "localhost:7400");
	REQUIRE(local_dns.IsDnsHostname());
	REQUIRE_FALSE(local_dns.IsIpLiteral());
	REQUIRE_FALSE(local_dns.IsWildcard());
	REQUIRE(local_dns.IsLoopback());

	const auto fqdn = Endpoint::Parse("Worker-0.DuckSkein.SVC.Cluster.Local.:7400");
	REQUIRE(fqdn.ToString() == "worker-0.duckskein.svc.cluster.local:7400");
	REQUIRE(fqdn.IsDnsHostname());
	REQUIRE_FALSE(fqdn.IsIpLiteral());
	REQUIRE_FALSE(fqdn.IsWildcard());
	REQUIRE_FALSE(fqdn.IsLoopback());

	REQUIRE(Endpoint::Parse("a:1").ToString() == "a:1");
	REQUIRE(Endpoint::Parse("123.worker:7400").ToString() == "123.worker:7400");
	REQUIRE(Endpoint::Parse("sub.localhost:7400").IsLoopback() == false);

	// Exact RFC 1123 length boundaries: 63-char label and 253-char FQDN.
	const string label63(63, 'a');
	const string label64(64, 'a');
	REQUIRE(Endpoint::Parse(label63 + ":7400").ToString() == label63 + ":7400");
	REQUIRE_THAT(ErrorOf([&]() { Endpoint::Parse(label64 + ":7400"); }), Contains("INVALID_ENDPOINT"));

	const string fqdn253 = string(63, 'a') + "." + string(63, 'b') + "." + string(63, 'c') + "." + string(61, 'd');
	REQUIRE(fqdn253.size() == 253);
	REQUIRE(Endpoint::Parse(fqdn253 + ":7400").ToString() == fqdn253 + ":7400");
	REQUIRE(Endpoint::Parse(fqdn253 + ".:7400").ToString() == fqdn253 + ":7400");
	const string fqdn254 = fqdn253 + "e";
	REQUIRE(fqdn254.size() == 254);
	REQUIRE_THAT(ErrorOf([&]() { Endpoint::Parse(fqdn254 + ":7400"); }), Contains("INVALID_ENDPOINT"));

	// Embedded NUL and malformed/disallowed DNS and wildcard strings in Endpoint::Parse().
	const string with_nul("localhost\0:7400", 15);
	REQUIRE_THAT(ErrorOf([&]() { Endpoint::Parse(with_nul); }), Contains("INVALID_ENDPOINT"));
	for (const string bad : {"",
	                         "0.0.0.0:7400",
	                         "0.0.0.0:0",
	                         "[::]:7400",
	                         "[::]:0",
	                         "[::ffff:0.0.0.0]:7400",
	                         "worker_0:7400",
	                         "-worker:7400",
	                         "worker-:7400",
	                         "a.-b:7400",
	                         "a.b-:7400",
	                         ".:7400",
	                         "..:7400",
	                         ".example.com:7400",
	                         "a..b.com:7400",
	                         "a.b..:7400",
	                         "host name:7400",
	                         "host\tname:7400",
	                         "host\x01:7400",
	                         "12345:7400",
	                         "127.0.0.1.:7400",
	                         "1.2.3.999:7400",
	                         "worker.123:7400",
	                         "[localhost]:7400",
	                         "[::1:7400",
	                         "::1]:7400",
	                         "localhost",
	                         "localhost:",
	                         "localhost:65536",
	                         "localhost:-1",
	                         "localhost:abc",
	                         ":7400"}) {
		INFO(bad);
		REQUIRE_THAT(ErrorOf([&]() { Endpoint::Parse(bad); }), Contains("INVALID_ENDPOINT"));
	}

	// Endpoint::ParseBind accepts wildcard bind addresses and marks them non-loopback.
	const auto bind_v4 = Endpoint::ParseBind("0.0.0.0:0");
	REQUIRE(bind_v4.ToString() == "0.0.0.0:0");
	REQUIRE(bind_v4.IsWildcard());
	REQUIRE(bind_v4.IsIpLiteral());
	REQUIRE_FALSE(bind_v4.IsLoopback());

	const auto bind_v6 = Endpoint::ParseBind("[::]:7400");
	REQUIRE(bind_v6.ToString() == "[::]:7400");
	REQUIRE(bind_v6.IsWildcard());
	REQUIRE(bind_v6.IsIpLiteral());
	REQUIRE_FALSE(bind_v6.IsLoopback());

	const auto bind_mapped = Endpoint::ParseBind("[::ffff:0.0.0.0]:0");
	REQUIRE(bind_mapped.ToString() == "0.0.0.0:0");
	REQUIRE(bind_mapped.IsWildcard());
	REQUIRE_FALSE(bind_mapped.IsLoopback());

	// Non-loopback DNS hostnames and wildcards MUST require TLS unless insecure_plaintext is enabled.
	TransportSettings plaintext_off;
	REQUIRE_FALSE(UsesTls(local_dns, plaintext_off));
	for (const auto &ep : {fqdn, Endpoint::Parse("sub.localhost:7400"), bind_v4, bind_v6}) {
		INFO(ep.ToString());
		REQUIRE_THAT(ErrorOf([&]() { UsesTls(ep, plaintext_off); }), Contains("MTLS_REQUIRED_FOR_NON_LOOPBACK"));
	}
	TransportSettings plaintext_on;
	plaintext_on.insecure_plaintext = true;
	REQUIRE_FALSE(UsesTls(fqdn, plaintext_on));
	REQUIRE_FALSE(UsesTls(bind_v4, plaintext_on));
	REQUIRE_FALSE(UsesTls(bind_v6, plaintext_on));

	// ConnectAsync / TcpListener negative guards.
	REQUIRE_THAT(ErrorOf([&]() { TcpStream::ConnectAsync(Endpoint::Parse("localhost:0"), plaintext_off); }),
	             Contains("invalid port 0"));
	REQUIRE_THAT(ErrorOf([&]() { TcpStream::ConnectAsync(Endpoint::ParseBind("0.0.0.0:7400"), plaintext_on); }),
	             Contains("wildcard"));
	REQUIRE_THAT(ErrorOf([&]() { TcpStream::ConnectAsync(Endpoint::Parse("nonexistent.invalid:7400"), plaintext_on); }),
	             Contains("cannot resolve"));
	REQUIRE_THAT(ErrorOf([&]() { TcpListener listener(Endpoint::Parse("nonexistent.invalid:0"), plaintext_on); }),
	             Contains("LISTEN_FAILED") && Contains("cannot resolve"));
}

TEST_CASE("Workers separate bind and advertise endpoints and support DNS clusters", "[dns][workers]") {
	// 1-arg wildcard bind is always rejected (even with insecure_plaintext = true).
	{
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		Run(conn, "SET GLOBAL duckskein_insecure_plaintext = true");
		REQUIRE_THAT(GetQueryError(conn, "CALL duckskein_start_worker('0.0.0.0:0')"), Contains("INVALID_ENDPOINT"));
		REQUIRE_THAT(GetQueryError(conn, "CALL duckskein_start_worker('[::]:0')"), Contains("INVALID_ENDPOINT"));
		REQUIRE_THAT(GetQueryError(conn, "CALL duckskein_start_worker('127.0.0.1:0', '0.0.0.0:0')"),
		             Contains("INVALID_ENDPOINT"));
		REQUIRE_THAT(ErrorOf([&]() {
			             TransportSettings t;
			             t.insecure_plaintext = true;
			             WorkerServer srv(*db.instance, Endpoint::ParseBind("0.0.0.0:0"),
			                              Endpoint::ParseBind("0.0.0.0:0"), t);
		             }),
		             Contains("INVALID_ENDPOINT"));
	}

	// Wildcard bind or non-loopback DNS advertise without TLS or insecure_plaintext is rejected.
	{
		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		REQUIRE_THAT(GetQueryError(conn, "CALL duckskein_start_worker('0.0.0.0:0', '127.0.0.1:0')"),
		             Contains("MTLS_REQUIRED_FOR_NON_LOOPBACK"));
		REQUIRE_THAT(GetQueryError(conn, "CALL duckskein_start_worker('127.0.0.1:0', 'worker-0.example.com:0')"),
		             Contains("MTLS_REQUIRED_FOR_NON_LOOPBACK"));
	}

	// End-to-end 3-Worker cluster mixing 0.0.0.0->127.0.0.1, [::]->[::1], and 127.0.0.1->localhost (DNS + multi-addr).
	{
		TestDirectory dir;
		vector<unique_ptr<DuckDB>> nodes;
		for (idx_t i = 0; i < 3; i++) {
			DBConfig cfg;
			cfg.options.maximum_threads = 2;
			nodes.push_back(make_uniq<DuckDB>(nullptr, &cfg));
			nodes.back()->LoadStaticExtension<DuckskeinExtension>();
			Connection c(*nodes.back());
			Run(c, "SET GLOBAL duckskein_insecure_plaintext = true");
		}
		Connection c0(*nodes[0]);
		Connection c1(*nodes[1]);
		Connection c2(*nodes[2]);

		const string adv0 = GetText(c0, "CALL duckskein_start_worker('0.0.0.0:0', '127.0.0.1:0')");
		const string adv1 = GetText(c1, "CALL duckskein_start_worker('[::]:0', '[::1]:0')");
		const string adv2 = GetText(c2, "CALL duckskein_start_worker('127.0.0.1:0', 'LOCALHOST.:0')");

		const auto ep0 = Endpoint::Parse(adv0);
		const auto ep1 = Endpoint::Parse(adv1);
		const auto ep2 = Endpoint::Parse(adv2);
		REQUIRE(ep0.host == "127.0.0.1");
		REQUIRE(ep0.port != 0);
		REQUIRE(ep1.host == "::1");
		REQUIRE(ep1.port != 0);
		REQUIRE(ep2.host == "localhost");
		REQUIRE(ep2.port != 0);

		const auto state0 = ClusterManager::Get(*nodes[0]->instance)->GetLocalWorkerState();
		REQUIRE(state0.endpoint == adv0);
		REQUIRE(state0.bind_endpoint == "0.0.0.0:" + to_string(ep0.port));

		// Verify HELLO reply carries advertise_endpoint over direct TcpStream (including DNS localhost fallback).
		{
			auto stream = TcpStream::Connect(ep2, TransportSettings(), 5000);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, 5000);
			Frame frame;
			REQUIRE(stream->ReadFrame(Allocator::DefaultAllocator(), frame, 5000));
			REQUIRE(static_cast<MessageType>(frame.type) == MessageType::HELLO_REPLY);
			const auto reply = DecodeMessage<HelloReply>(frame.payload);
			REQUIRE(reply.advertise_endpoint == adv2);
		}

		// Create cluster on node 0, add Workers using canonicalized endpoints (including uppercase DNS with trailing
		// dot).
		Run(c0, "CALL duckskein_create_cluster('mixed')");
		Run(c0, "CALL duckskein_add_worker('mixed', '" + adv1 + "')");
		Run(c0, "CALL duckskein_add_worker('mixed', 'LOCALHOST.:" + to_string(ep2.port) + "')");

		const auto worker_rows =
		    Rows(*Run(c0, "SELECT endpoint, available FROM duckskein_workers() ORDER BY endpoint"));
		REQUIRE(worker_rows.size() == 3);
		for (const auto &row : worker_rows) {
			REQUIRE_THAT(row, Contains("true"));
		}

		// Run distributed query across all 3 Workers and compare with single-node local DuckDB oracle.
		for (idx_t f = 0; f < 6; f++) {
			Run(c0,
			    StringUtil::Format("COPY (SELECT range + %llu * 500 AS i, range %% 11 AS k FROM range(500)) TO '%s'", f,
			                       dir.Path(StringUtil::Format("p_%llu.parquet", f))));
		}
		Run(c0, "CREATE VIEW src AS FROM '" + dir.Path("p_*.parquet") + "'");
		const string sql = "SELECT k, count(*) AS cnt, sum(i) AS s FROM src GROUP BY k ORDER BY k";
		Run(c0, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*Run(c0, sql));
		Run(c0, "SET duckskein_execution = 'force'");
		const auto actual = Rows(*Run(c0, sql));
		REQUIRE(actual == expected);
		REQUIRE(GetText(c0, "SELECT workers_used FROM duckskein_last_placement()") == "3");

		// Save cluster config (captures worker_bind_endpoint when bind != advertise) and verify reload behavior.
		const string cfg_path = dir.Path("cluster.json");
		Run(c0, "CALL duckskein_save_cluster('" + cfg_path + "')");
		{
			std::ifstream in(cfg_path);
			const string json((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
			REQUIRE_THAT(json, Contains("\"worker_endpoint\"") && Contains(adv0) &&
			                       Contains("\"worker_bind_endpoint\"") && Contains("0.0.0.0:" + to_string(ep0.port)) &&
			                       Contains(adv2));
		}
		// Idempotent reload on node 0 succeeds because bind_endpoint and advertise_endpoint match.
		Run(c0, "CALL duckskein_load_cluster('" + cfg_path + "')");

		// Reload on node 0 with a mismatched worker_bind_endpoint fails with WORKER_ALREADY_RUNNING.
		const string mismatch_path = dir.Path("mismatch.json");
		{
			std::ofstream out(mismatch_path);
			out << "{\n"
			       "  \"version\": 1,\n"
			       "  \"tls\": {\"insecure_plaintext\": true},\n"
			       "  \"worker_endpoint\": \""
			    << adv0
			    << "\",\n"
			       "  \"worker_bind_endpoint\": \"127.0.0.1:"
			    << ep0.port
			    << "\",\n"
			       "  \"clusters\": [{\"name\": \"mixed\", \"workers\": [\""
			    << adv0 << "\", \"" << adv1 << "\", \"" << adv2 << "\"]}]\n}\n";
		}
		REQUIRE_THAT(GetQueryError(c0, "CALL duckskein_load_cluster('" + mismatch_path + "')"),
		             Contains("WORKER_ALREADY_RUNNING"));

		// Cluster config rejecting worker_bind_endpoint without worker_endpoint or invalid bind endpoint.
		const string orphan_bind_path = dir.Path("orphan_bind.json");
		{
			std::ofstream out(orphan_bind_path);
			out << "{\"version\": 1, \"worker_bind_endpoint\": \"0.0.0.0:0\", \"clusters\": []}\n";
		}
		REQUIRE_THAT(GetQueryError(c0, "CALL duckskein_load_cluster('" + orphan_bind_path + "')"),
		             Contains("INVALID_CLUSTER_CONFIG"));

		const string bad_bind_path = dir.Path("bad_bind.json");
		{
			std::ofstream out(bad_bind_path);
			out << "{\"version\": 1, \"worker_endpoint\": \"127.0.0.1:7400\", "
			       "\"worker_bind_endpoint\": \"bad_host:7400\", \"clusters\": []}\n";
		}
		REQUIRE_THAT(GetQueryError(c0, "CALL duckskein_load_cluster('" + bad_bind_path + "')"),
		             Contains("INVALID_CLUSTER_CONFIG"));

		// Loading config with worker_bind_endpoint on a fresh instance starts the split bind/advertise Worker.
		const string fresh_cfg = dir.Path("fresh.json");
		{
			std::ofstream out(fresh_cfg);
			out << "{\n"
			       "  \"version\": 1,\n"
			       "  \"tls\": {\"insecure_plaintext\": true},\n"
			       "  \"worker_endpoint\": \"localhost:0\",\n"
			       "  \"worker_bind_endpoint\": \"0.0.0.0:0\",\n"
			       "  \"clusters\": [{\"name\": \"c1\", \"workers\": [\""
			    << adv1 << "\", \"" << adv2 << "\"]}]\n}\n";
		}
		DuckDB fresh(nullptr);
		fresh.LoadStaticExtension<DuckskeinExtension>();
		Connection cf(fresh);
		Run(cf, "CALL duckskein_load_cluster('" + fresh_cfg + "')");
		const auto fresh_state = ClusterManager::Get(*fresh.instance)->GetLocalWorkerState();
		REQUIRE(StringUtil::StartsWith(fresh_state.endpoint, "localhost:"));
		REQUIRE(StringUtil::StartsWith(fresh_state.bind_endpoint, "0.0.0.0:"));
	}

	// Explicit non-zero advertise port is preserved (not overwritten by ephemeral bound port) and 1-arg DNS bind works.
	{
		DuckDB db1(nullptr);
		db1.LoadStaticExtension<DuckskeinExtension>();
		Connection c1(db1);
		const string adv = GetText(c1, "CALL duckskein_start_worker('127.0.0.1:0', 'localhost:17499')");
		REQUIRE(adv == "localhost:17499");
		const auto st = ClusterManager::Get(*db1.instance)->GetLocalWorkerState();
		REQUIRE(st.endpoint == "localhost:17499");
		REQUIRE(StringUtil::StartsWith(st.bind_endpoint, "127.0.0.1:"));

		auto stream = TcpStream::Connect(Endpoint::Parse(st.bind_endpoint), TransportSettings(), 5000);
		stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, 5000);
		Frame frame;
		REQUIRE(stream->ReadFrame(Allocator::DefaultAllocator(), frame, 5000));
		REQUIRE(DecodeMessage<HelloReply>(frame.payload).advertise_endpoint == "localhost:17499");

		DuckDB db2(nullptr);
		db2.LoadStaticExtension<DuckskeinExtension>();
		Connection c2(db2);
		const string single_dns = GetText(c2, "CALL duckskein_start_worker('localhost:0')");
		REQUIRE(StringUtil::StartsWith(single_dns, "localhost:"));
		REQUIRE(Endpoint::Parse(single_dns).port != 0);
	}
}

TEST_CASE("Mutual TLS enforces SNI and strict DNS SAN verification", "[dns][tls]") {
	// Matching DNS SAN succeeds over both direct TcpStream and PeerMultiplexer distributed queries.
	{
		TestCertificates dns_certs = TestCertificates::ForDns("localhost");
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), dns_certs.Node());
		const uint16_t port = listener.BoundEndpoint().port;
		auto accepted = std::async(std::launch::async, [&]() {
			auto srv = listener.Accept();
			REQUIRE(srv != nullptr);
			srv->AcceptTls(5000);
			return srv;
		});
		auto client = TcpStream::Connect(Endpoint::Parse("localhost:" + to_string(port)), dns_certs.Node(), 5000);
		auto server = accepted.get();
		client->WriteFrame(1, const_data_ptr_cast("ok"), 2, 5000);
		Frame frame;
		REQUIRE(server->ReadFrame(Allocator::DefaultAllocator(), frame, 5000));
		REQUIRE(frame.payload.GetSize() == 2);
		listener.Stop();
	}

	// Mismatched DNS SAN fails TLS verification on both direct TcpStream and PeerMultiplexer.
	{
		TestCertificates wrong_certs = TestCertificates::ForDns("other.example.com");
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), wrong_certs.Node());
		const uint16_t port = listener.BoundEndpoint().port;
		auto accepted = std::async(std::launch::async, [&]() {
			auto srv = listener.Accept();
			if (srv) {
				ErrorOf([&]() { srv->AcceptTls(5000); });
			}
		});
		const string err = ErrorOf(
		    [&]() { TcpStream::Connect(Endpoint::Parse("localhost:" + to_string(port)), wrong_certs.Node(), 5000); });
		REQUIRE_FALSE(err.empty());
		accepted.get();
		listener.Stop();

		// Same rejection through PeerMultiplexer (duckskein_add_worker).
		DuckDB srv_db(nullptr);
		srv_db.LoadStaticExtension<DuckskeinExtension>();
		Connection srv_conn(srv_db);
		ApplyTransportSettings(srv_conn, wrong_certs.Node());
		const string srv_ep = GetText(srv_conn, "CALL duckskein_start_worker('127.0.0.1:0', 'localhost:0')");

		DuckDB cli_db(nullptr);
		cli_db.LoadStaticExtension<DuckskeinExtension>();
		Connection cli_conn(cli_db);
		ApplyTransportSettings(cli_conn, wrong_certs.Node());
		Run(cli_conn, "CALL duckskein_start_worker('127.0.0.1:0', 'localhost:0')");
		Run(cli_conn, "CALL duckskein_create_cluster('tls_bad')");
		REQUIRE_THAT(GetQueryError(cli_conn, "CALL duckskein_add_worker('tls_bad', '" + srv_ep + "')"),
		             Contains("WORKER_UNAVAILABLE"));
	}

	// CN-only certificate with NO SAN fails verification (proves X509_CHECK_FLAG_NEVER_CHECK_SUBJECT).
	{
		TestCertificates cn_only = TestCertificates::ForSan("", "localhost");
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), cn_only.Node());
		const uint16_t port = listener.BoundEndpoint().port;
		auto accepted = std::async(std::launch::async, [&]() {
			auto srv = listener.Accept();
			if (srv) {
				ErrorOf([&]() { srv->AcceptTls(5000); });
			}
		});
		const string err = ErrorOf(
		    [&]() { TcpStream::Connect(Endpoint::Parse("localhost:" + to_string(port)), cn_only.Node(), 5000); });
		REQUIRE_FALSE(err.empty());
		accepted.get();
		listener.Stop();
	}

	// End-to-end 2-Worker mTLS cluster binding wildcard 0.0.0.0 and advertising localhost with DNS SAN cert.
	{
		TestCertificates dns_certs = TestCertificates::ForDns("localhost");
		TestDirectory dir;
		vector<unique_ptr<DuckDB>> nodes;
		vector<string> eps;
		for (idx_t i = 0; i < 2; i++) {
			DBConfig cfg;
			cfg.options.maximum_threads = 2;
			nodes.push_back(make_uniq<DuckDB>(nullptr, &cfg));
			nodes.back()->LoadStaticExtension<DuckskeinExtension>();
			Connection c(*nodes.back());
			ApplyTransportSettings(c, dns_certs.Node());
			eps.push_back(GetText(c, "CALL duckskein_start_worker('0.0.0.0:0', 'localhost:0')"));
			REQUIRE(StringUtil::StartsWith(eps.back(), "localhost:"));
		}
		Connection c0(*nodes[0]);
		Run(c0, "CALL duckskein_create_cluster('mtls_dns')");
		Run(c0, "CALL duckskein_add_worker('mtls_dns', '" + eps[1] + "')");
		for (idx_t f = 0; f < 4; f++) {
			Run(c0, StringUtil::Format("COPY (SELECT range + %llu * 100 AS i FROM range(100)) TO '%s'", f,
			                           dir.Path(StringUtil::Format("m_%llu.parquet", f))));
		}
		Run(c0, "CREATE VIEW mt AS FROM '" + dir.Path("m_*.parquet") + "'");
		Run(c0, "SET duckskein_execution = 'force'");
		REQUIRE(GetText(c0, "SELECT count(*) FROM mt") == "400");
		REQUIRE(GetText(c0, "SELECT sum(i) FROM mt") == "79800");
	}
}

TEST_CASE("duckskein_query_retry_count validates bounds and defaults", "[retry][settings]") {
	DuckDB db(nullptr);
	db.LoadStaticExtension<DuckskeinExtension>();
	Connection conn(db);

	REQUIRE(GetText(conn, "SELECT current_setting('duckskein_query_retry_count')") == "1");
	REQUIRE(GetText(conn, "SELECT value FROM duckskein_metrics() WHERE metric_name = 'queries_retried'") == "0");

	for (const string valid : {"0", "1", "3", "5"}) {
		Run(conn, "SET duckskein_query_retry_count = " + valid);
		REQUIRE(GetText(conn, "SELECT current_setting('duckskein_query_retry_count')") == valid);
	}
	REQUIRE_THAT(GetQueryError(conn, "SET duckskein_query_retry_count = NULL"), Contains("INVALID_SETTING_VALUE"));
	REQUIRE_THAT(GetQueryError(conn, "SET duckskein_query_retry_count = 6"), Contains("INVALID_SETTING_VALUE"));
	REQUIRE_THAT(GetQueryError(conn, "SET duckskein_query_retry_count = 100"), Contains("INVALID_SETTING_VALUE"));
	REQUIRE_FALSE(GetQueryError(conn, "SET duckskein_query_retry_count = -1").empty());
}

TEST_CASE("Pre-first-row failover retry transparently recovers from Worker failure", "[retry]") {
	SECTION("3-Worker cluster retries on remaining 2 Workers when a cached Worker dies before attempt 1") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT f.k, count(*) AS cnt, sum(f.i + d.weight) AS s FROM fact f JOIN dim d ON f.k = d.k "
		                   "GROUP BY f.k ORDER BY f.k";
		const auto expected = fixture.LocalRows(sql);

		// Warm up availability cache so all 3 Workers appear available before Worker 2 stops.
		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(Rows(*Run(coord, sql)) == expected);

		// Stop Worker 2 while it is still cached as available.
		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto metrics_before = ReadMetricValues(coord_db);
		const auto mem_before = BufferManager::GetBufferManager(coord_db).GetUsedMemory();

		for (const bool preserve_order : {true, false}) {
			Run(coord, string("SET preserve_insertion_order = ") + (preserve_order ? "true" : "false"));
			REQUIRE(Rows(*Run(coord, sql)) == expected);
		}

		const auto metrics_after = ReadMetricValues(coord_db);
		REQUIRE(metrics_after.at("queries_retried") == metrics_before.at("queries_retried") + 1);
		REQUIRE(metrics_after.at("coordinator_queries_started") ==
		        metrics_before.at("coordinator_queries_started") + 2);
		REQUIRE(metrics_after.at("coordinator_queries_succeeded") ==
		        metrics_before.at("coordinator_queries_succeeded") + 2);
		REQUIRE(metrics_after.at("coordinator_queries_failed") == metrics_before.at("coordinator_queries_failed"));
		REQUIRE(metrics_after.at("coordinator_queries_active") == 0);
		REQUIRE(GetText(coord, "SELECT execution_mode FROM duckskein_last_placement()") == "distributed");
		REQUIRE(GetText(coord, "SELECT workers_used FROM duckskein_last_placement()") == "2");
		REQUIRE(BufferManager::GetBufferManager(coord_db).GetUsedMemory() <= mem_before + 65536);
	}

	SECTION("3-Worker cluster retries transparently when a Worker dies mid-stage before first row") {
		RetryFixture fixture(3, 2);
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		MidStageBarrier barrier(coord_db, before.at("queries_retried"));
		MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, "test_retry_pause", {{2, &barrier}});
		const string sql = "SELECT k, sum(test_retry_pause(i)) AS s FROM fact GROUP BY k ORDER BY k";
		const string oracle_sql = "SELECT k, sum(i) AS s FROM fact GROUP BY k ORDER BY k";
		const auto expected = fixture.LocalRows(oracle_sql);

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		auto future_res = std::async(std::launch::async, [&]() { return client.Query(sql); });

		REQUIRE(barrier.WaitUntilEntered());
		// Kill Worker 2 while attempt 1 is blocked before emitting any row.
		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");
		barrier.Release();

		auto res = future_res.get();
		REQUIRE(!res->HasError());
		REQUIRE(Rows(*res) == expected);

		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
		REQUIRE(after.at("coordinator_queries_succeeded") == before.at("coordinator_queries_succeeded") + 1);
		REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed"));
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}

	SECTION("Multi-retry recovers across two sequential Worker failures") {
		RetryFixture fixture(4, 2);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT count(*), sum(i) FROM fact";
		const auto expected = fixture.LocalRows(sql);

		Run(coord, "SET duckskein_execution = 'force'");
		Run(coord, "SET duckskein_query_retry_count = 2");
		REQUIRE(Rows(*Run(coord, sql)) == expected);

		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		// Worker 3 blocks strictly on attempt 1 (queries_retried == before); Worker 2 blocks strictly on attempt 2
		// (queries_retried == before + 1); Workers 0 and 1 run freely on attempt 3.
		MidStageBarrier barrier_w3(coord_db, before.at("queries_retried"));
		MidStageBarrier barrier_w2(coord_db, before.at("queries_retried") + 1);
		MidStageBarrier::RegisterOnWorkers(fixture.cluster, 4, "test_multi_pause",
		                                   {{3, &barrier_w3}, {2, &barrier_w2}});

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "SET duckskein_query_retry_count = 2");
		const string pause_sql = "SELECT count(*), sum(test_multi_pause(i)) FROM fact";
		auto fut = std::async(std::launch::async, [&]() { return client.Query(pause_sql); });

		REQUIRE(barrier_w3.WaitUntilEntered());
		{
			Connection w3(fixture.cluster.Instance(3));
			REQUIRE(GetText(w3, "CALL duckskein_stop_worker()") == "true");
		}
		barrier_w3.Release();

		REQUIRE(barrier_w2.WaitUntilEntered());
		{
			Connection w2(fixture.cluster.Instance(2));
			REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");
		}
		barrier_w2.Release();

		auto res = fut.get();
		REQUIRE(!res->HasError());
		REQUIRE(Rows(*res) == expected);

		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 2);
		REQUIRE(after.at("coordinator_queries_succeeded") == before.at("coordinator_queries_succeeded") + 1);
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}

	SECTION("2-Worker cluster under execution='on' retries and falls back cleanly to local execution") {
		RetryFixture fixture(2, 2);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT k, count(*), sum(i) FROM fact GROUP BY k ORDER BY k";
		const auto expected = fixture.LocalRows(sql);

		Run(coord, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*Run(coord, sql)) == expected);

		// Stop Worker 1 so only 1 healthy Worker remains.
		Connection w1(fixture.cluster.Instance(1));
		REQUIRE(GetText(w1, "CALL duckskein_stop_worker()") == "true");

		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		REQUIRE(Rows(*Run(coord, sql)) == expected);
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
		REQUIRE(after.at("coordinator_local_fallback_single_worker") ==
		        before.at("coordinator_local_fallback_single_worker") + 1);
		REQUIRE(after.at("coordinator_queries_succeeded") == before.at("coordinator_queries_succeeded") + 1);
		REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed"));
		REQUIRE(after.at("coordinator_queries_active") == 0);
		REQUIRE(GetText(coord, "SELECT execution_mode FROM duckskein_last_placement()") == "local");
	}

	SECTION("2-Worker cluster under execution='on' falls back locally when all Workers stop") {
		RetryFixture fixture(2, 2);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT count(*), sum(i) FROM fact";
		const auto expected = fixture.LocalRows(sql);

		Run(coord, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*Run(coord, sql)) == expected);

		Connection w1(fixture.cluster.Instance(1));
		REQUIRE(GetText(w1, "CALL duckskein_stop_worker()") == "true");
		REQUIRE(GetText(coord, "CALL duckskein_stop_worker()") == "true");

		// Restore cached availability briefly by running while stale? No: StopWorker cleared own cache, so use
		// a cluster where neither is the Coordinator's own Worker? Instead start both fresh, warm cache on 3rd node.
		// Actually StopWorker on node 1 leaves node 0 cached, and StopWorker on node 0 clears node 0 -> initial
		// placement sees 0 workers directly. Test 0-remaining AFTER attempt 1 via 2 remote Workers on a 3rd
		// Coordinator.
		DuckDB coord_only(nullptr);
		coord_only.LoadStaticExtension<DuckskeinExtension>();
		Connection cc(coord_only);
		TestCluster workers(2, 2);
		Run(cc, "CALL duckskein_start_worker('127.0.0.1:0')");
		Run(cc, "CALL duckskein_create_cluster('remote2')");
		Run(cc, "CALL duckskein_remove_worker('remote2', '" +
		            ClusterManager::Get(*coord_only.instance)->WorkerEndpoint() + "')");
		Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(0) + "')");
		Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(1) + "')");
		Run(cc, "CREATE VIEW fact AS FROM '" + fixture.dir.Path("fact_*.parquet") + "'");
		Run(cc, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*Run(cc, sql)) == expected);

		Connection rw0(workers.Instance(0));
		Connection rw1(workers.Instance(1));
		REQUIRE(GetText(rw0, "CALL duckskein_stop_worker()") == "true");
		REQUIRE(GetText(rw1, "CALL duckskein_stop_worker()") == "true");

		const auto before = ReadMetricValues(*coord_only.instance);
		REQUIRE(Rows(*Run(cc, sql)) == expected);
		const auto after = ReadMetricValues(*coord_only.instance);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
		REQUIRE(after.at("coordinator_local_fallback_no_workers") ==
		        before.at("coordinator_local_fallback_no_workers") + 1);
		REQUIRE(after.at("coordinator_queries_succeeded") == before.at("coordinator_queries_succeeded") + 1);
		REQUIRE(GetText(cc, "SELECT execution_mode FROM duckskein_last_placement()") == "local");
	}

	SECTION("2-Worker cluster under execution='force' throws NO_AVAILABLE_WORKERS cleanly without looping") {
		RetryFixture fixture(2, 2);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT count(*), sum(i) FROM fact";

		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(Rows(*Run(coord, sql)) == fixture.LocalRows(sql));

		Connection w1(fixture.cluster.Instance(1));
		REQUIRE(GetText(w1, "CALL duckskein_stop_worker()") == "true");

		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		REQUIRE_THAT(GetQueryError(coord, sql), Contains("NO_AVAILABLE_WORKERS"));
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}

	SECTION("duckskein_query_retry_count = 0 disables retry and fails immediately") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT count(*), sum(i) FROM fact";

		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(Rows(*Run(coord, sql)) == fixture.LocalRows(sql));

		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

		Run(coord, "SET duckskein_query_retry_count = 0");
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		const string err = GetQueryError(coord, sql);
		REQUIRE((StringUtil::Contains(err, "WORKER_UNAVAILABLE") || StringUtil::Contains(err, "WORKER_LOST")));
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
	}

	SECTION("Single-threaded (threads = 1) failover retry succeeds cleanly") {
		RetryFixture fixture(3, 1);
		auto &coord = fixture.cluster.Coordinator();
		const string sql = "SELECT k, count(*), sum(i) FROM fact GROUP BY k ORDER BY k";
		const auto expected = fixture.LocalRows(sql);

		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(Rows(*Run(coord, sql)) == expected);

		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		REQUIRE(Rows(*Run(coord, sql)) == expected);
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
		REQUIRE(after.at("coordinator_queries_succeeded") == before.at("coordinator_queries_succeeded") + 1);
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}
}

TEST_CASE("Failover retry strictly enforces safety boundaries", "[retry]") {
	SECTION("Post-first-row Worker crash NEVER retries") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "SET duckskein_execution = 'force'");
		Run(coord, "SET duckskein_exchange_credit_bytes = 1048576");
		Run(coord, "SET max_streaming_buffer_size = '1B'");

		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);

		// Stream a large query, fetch the first chunk, then kill Worker 2.
		ResultStream stream(coord.Submit("SELECT repeat('x', 500) || u FROM fact, unnest(range(200)) t(u)"));
		auto first_chunk = stream.Fetch();
		REQUIRE(first_chunk);
		REQUIRE(first_chunk->size() > 0);

		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

		while (stream.Fetch()) {
		}
		REQUIRE(stream.HasError());
		REQUIRE_THAT(stream.GetErrorObject().Message(), Contains("WORKER_LOST"));
		stream.Close();

		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}

	SECTION("SQL and data errors NEVER retry on Worker or Coordinator") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		Run(coord, "SET duckskein_execution = 'force'");

		const auto before = ReadMetricValues(coord_db);
		// Worker-side cast error.
		REQUIRE_THAT(GetQueryError(coord, "SELECT sum(('bad_' || i)::INTEGER) FROM fact"),
		             Contains("Could not convert"));
		// Coordinator-side cast error after distributed aggregate.
		REQUIRE_THAT(GetQueryError(coord, "SELECT ('bad_' || count(*))::INTEGER FROM fact"),
		             Contains("Could not convert"));
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 2);
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}

	SECTION("COPY write queries NEVER retry and clean up partial files on Worker failure") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");

		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

		const string out_dir = fixture.dir.Path("copy_out");
		const auto before = ReadMetricValues(coord_db);
		const string err =
		    GetQueryError(coord, "COPY (SELECT * FROM fact) TO '" + out_dir + "' (FORMAT parquet, PER_THREAD_OUTPUT)");
		REQUIRE((StringUtil::Contains(err, "WORKER_UNAVAILABLE") || StringUtil::Contains(err, "WORKER_LOST")));
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		REQUIRE_FALSE(std::filesystem::exists(out_dir));
	}

	SECTION("Volatile/side-effecting queries (nextval) NEVER retry") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		Run(coord, "CREATE SEQUENCE retry_seq");
		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");

		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

		const auto before = ReadMetricValues(coord_db);
		const string err = GetQueryError(coord, "SELECT count(*), nextval('retry_seq') FROM fact");
		REQUIRE((StringUtil::Contains(err, "WORKER_UNAVAILABLE") || StringUtil::Contains(err, "WORKER_LOST")));
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
	}

	SECTION("EXPLAIN and EXPLAIN ANALYZE remain unaffected by retry wrapping") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		Run(coord, "SET duckskein_execution = 'force'");
		const auto explained = GetPlan(*Run(coord, "EXPLAIN SELECT count(*) FROM fact"));
		REQUIRE_THAT(explained, Contains("Duckskein Exchange"));
		REQUIRE_FALSE(StringUtil::Contains(explained, "Duckskein Distributed Retry"));

		const auto analyzed = GetPlan(*Run(coord, "EXPLAIN ANALYZE SELECT count(*) FROM fact"));
		REQUIRE_THAT(analyzed, Contains("Exchange: 0") && Contains("Stage 0:"));
	}

	SECTION("User cancellation during an active retryable query aborts cleanly with zero leaks") {
		RetryFixture fixture(3, 2);
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		MidStageBarrier barrier(coord_db, before.at("queries_retried"));
		MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, "test_cancel_pause", {{2, &barrier}});
		const auto mem_before = BufferManager::GetBufferManager(coord_db).GetUsedMemory();

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		auto fut = std::async(std::launch::async,
		                      [&]() { return client.Query("SELECT sum(test_cancel_pause(i)) FROM fact"); });
		REQUIRE(barrier.WaitUntilEntered());
		client.Interrupt();
		barrier.Release();

		auto res = fut.get();
		REQUIRE(res->HasError());
		REQUIRE_THAT(res->GetError(), Contains("Interrupted"));

		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled") + 1);
		REQUIRE(after.at("coordinator_queries_active") == 0);
		REQUIRE(BufferManager::GetBufferManager(coord_db).GetUsedMemory() <= mem_before + 65536);
	}

	SECTION("IsRetryableWorkerError and QuerySettings::Read validate retry settings and error classes") {
		REQUIRE_FALSE(IsRetryableWorkerError(ErrorData()));
		REQUIRE(IsRetryableWorkerError(ErrorData(ConnectionException("connection reset"))));
		REQUIRE_FALSE(IsRetryableWorkerError(ErrorData(InvalidInputException("bad input"))));

		DuckDB db(nullptr);
		db.LoadStaticExtension<DuckskeinExtension>();
		Connection conn(db);
		ExtensionOption opt;
		REQUIRE(DBConfig::GetConfig(*db.instance)
		            .user_settings.TryGetExtensionOption(Identifier("duckskein_query_retry_count"), opt));
		const auto idx = opt.setting_index.GetIndex();
		conn.context->config.user_settings.SetUserSetting(idx, Value::UBIGINT(99));
		REQUIRE_THAT(ErrorOf([&]() { (void)QuerySettings::Read(*conn.context); }), Contains("INVALID_SETTING_VALUE"));
		conn.context->config.user_settings.SetUserSetting(idx, Value::UBIGINT(1));
		REQUIRE(QuerySettings::Read(*conn.context).query_retry_count == 1);
	}

	SECTION("Materialized CTE exchange failure mid-stage retries transparently") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const string plain_sql = "WITH m AS MATERIALIZED (SELECT k, sum(i) AS s FROM fact GROUP BY k) "
		                         "SELECT a.k, a.s + b.s FROM m a JOIN m b ON a.k = b.k ORDER BY a.k";
		const auto expected = fixture.LocalRows(plain_sql);

		const auto before = ReadMetricValues(coord_db);
		MidStageBarrier barrier(coord_db, before.at("queries_retried"));
		MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, "test_mat_pause", {{2, &barrier}});

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		const string paused_sql = "WITH m AS MATERIALIZED (SELECT k, sum(test_mat_pause(i)) AS s FROM fact GROUP BY k) "
		                          "SELECT a.k, a.s + b.s FROM m a JOIN m b ON a.k = b.k ORDER BY a.k";
		auto fut = std::async(std::launch::async, [&]() { return client.Query(paused_sql); });
		REQUIRE(barrier.WaitUntilEntered());

		Connection w2(fixture.cluster.Instance(2));
		REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");
		barrier.Release();

		auto res = fut.get();
		REQUIRE(!res->HasError());
		REQUIRE(Rows(*res) == expected);

		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
		REQUIRE(after.at("coordinator_queries_active") == 0);

		// Coordinator-consumed materialized CTE exchange also suppresses transient Worker error during retry.
		{
			RetryFixture mat_fixture(3, 2);
			auto &mat_db = *mat_fixture.cluster.Instance(0).instance;
			const string mat_plain = "WITH m AS MATERIALIZED (SELECT k, sum(i) AS s FROM fact GROUP BY k) "
			                         "SELECT sum(s) AS v FROM m UNION ALL SELECT count(*) AS v FROM m ORDER BY v";
			const auto mat_expected = mat_fixture.LocalRows(mat_plain);
			const auto mat_before = ReadMetricValues(mat_db);
			MidStageBarrier mat_barrier(mat_db, mat_before.at("queries_retried"));
			MidStageBarrier::RegisterOnWorkers(mat_fixture.cluster, 3, "test_mat_coord_pause", {{2, &mat_barrier}});

			Connection mat_client(mat_fixture.cluster.Instance(0));
			Run(mat_client, "SET duckskein_execution = 'force'");
			const string mat_paused =
			    "WITH m AS MATERIALIZED (SELECT k, sum(test_mat_coord_pause(i)) AS s FROM fact GROUP BY k) "
			    "SELECT sum(s) AS v FROM m UNION ALL SELECT count(*) AS v FROM m ORDER BY v";
			auto mat_fut = std::async(std::launch::async, [&]() { return mat_client.Query(mat_paused); });
			REQUIRE(mat_barrier.WaitUntilEntered());

			Connection mat_w2(mat_fixture.cluster.Instance(2));
			REQUIRE(GetText(mat_w2, "CALL duckskein_stop_worker()") == "true");
			mat_barrier.Release();

			auto mat_res = mat_fut.get();
			REQUIRE(!mat_res->HasError());
			REQUIRE(Rows(*mat_res) == mat_expected);
			const auto mat_after = ReadMetricValues(mat_db);
			REQUIRE(mat_after.at("queries_retried") == mat_before.at("queries_retried") + 1);
		}
	}

	SECTION("Local fallback handles streaming early close and local SQL errors cleanly") {
		// Streaming early close after failover to local fallback records cancellation cleanly.
		{
			RetryFixture fixture(2, 2);
			auto &coord = fixture.cluster.Coordinator();
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			Run(coord, "SET duckskein_execution = 'on'");
			Run(coord, "SET max_streaming_buffer_size = '1B'");
			REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");

			Connection w1(fixture.cluster.Instance(1));
			REQUIRE(GetText(w1, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(coord_db);
			ResultStream stream(coord.Submit("SELECT repeat('x', 500) || u FROM fact, unnest(range(200)) t(u)"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() > 0);
			stream.Close();

			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
			REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled") + 1);
			REQUIRE(after.at("coordinator_queries_active") == 0);
		}
		// Streaming LIMIT local fallback closed immediately after fetching its exact limit records success cleanly.
		{
			RetryFixture fixture(2, 2);
			auto &coord = fixture.cluster.Coordinator();
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			Run(coord, "SET duckskein_execution = 'on'");
			Run(coord, "SET max_streaming_buffer_size = '1B'");
			REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");

			Connection w1(fixture.cluster.Instance(1));
			REQUIRE(GetText(w1, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(coord_db);
			ResultStream stream(coord.Submit("SELECT i FROM fact LIMIT 2048"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 2048);
			stream.Close();

			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
			REQUIRE(after.at("coordinator_queries_succeeded") == before.at("coordinator_queries_succeeded") + 1);
			REQUIRE(after.at("coordinator_queries_active") == 0);
		}
		// Local fallback hitting a SQL error records failure cleanly.
		{
			RetryFixture fixture(2, 2);
			DuckDB coord_only(nullptr);
			coord_only.LoadStaticExtension<DuckskeinExtension>();
			Connection cc(coord_only);
			TestCluster workers(2, 2);
			Run(cc, "CALL duckskein_start_worker('127.0.0.1:0')");
			Run(cc, "CALL duckskein_create_cluster('remote2')");
			Run(cc, "CALL duckskein_remove_worker('remote2', '" +
			            ClusterManager::Get(*coord_only.instance)->WorkerEndpoint() + "')");
			Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(0) + "')");
			Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(1) + "')");
			Run(cc, "CREATE VIEW fact AS FROM '" + fixture.dir.Path("fact_*.parquet") + "'");
			Run(cc, "SET duckskein_execution = 'on'");
			REQUIRE(GetText(cc, "SELECT count(*) FROM fact") == "6000");

			Connection rw0(workers.Instance(0));
			Connection rw1(workers.Instance(1));
			REQUIRE(GetText(rw0, "CALL duckskein_stop_worker()") == "true");
			REQUIRE(GetText(rw1, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(*coord_only.instance);
			REQUIRE_THAT(GetQueryError(cc, "SELECT ('bad_' || count(*))::INTEGER FROM fact"),
			             Contains("Could not convert"));
			const auto after = ReadMetricValues(*coord_only.instance);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
			REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
			REQUIRE(after.at("coordinator_queries_active") == 0);
		}
	}

	SECTION("Retry probe skips multiple dead Workers and handles concurrent cluster drop") {
		// 4-Worker cluster with a 2-file scan: stop one active Worker and one idle Worker so AskWorkers detects the
		// idle dead Worker during retry probing while transparently succeeding on the 2 remaining healthy Workers.
		{
			RetryFixture fixture(4, 2);
			auto &coord = fixture.cluster.Coordinator();
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			Run(coord, "CREATE VIEW two_files AS FROM read_parquet(['" + fixture.dir.Path("fact_0.parquet") + "', '" +
			               fixture.dir.Path("fact_1.parquet") + "'])");
			const string sql = "SELECT count(*), sum(i) FROM two_files";
			const auto expected =
			    fixture.LocalRows("SELECT count(*), sum(i) FROM read_parquet(['" + fixture.dir.Path("fact_0.parquet") +
			                      "', '" + fixture.dir.Path("fact_1.parquet") + "'])");
			Run(coord, "SET duckskein_execution = 'force'");
			REQUIRE(Rows(*Run(coord, sql)) == expected);

			Connection w2(fixture.cluster.Instance(2));
			Connection w3(fixture.cluster.Instance(3));
			REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");
			REQUIRE(GetText(w3, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(coord_db);
			REQUIRE(Rows(*Run(coord, sql)) == expected);
			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
			REQUIRE(GetText(coord, "SELECT workers_used FROM duckskein_last_placement()") == "2");
		}
		// 3-Worker cluster where 2 Workers stop before attempt 1: AskWorkers detects the second dead Worker.
		{
			RetryFixture fixture(3, 2);
			auto &coord = fixture.cluster.Coordinator();
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			const string sql = "SELECT count(*), sum(i) FROM fact";
			const auto expected = fixture.LocalRows(sql);
			Run(coord, "SET duckskein_execution = 'on'");
			REQUIRE(Rows(*Run(coord, sql)) == expected);

			Connection w1(fixture.cluster.Instance(1));
			Connection w2(fixture.cluster.Instance(2));
			REQUIRE(GetText(w1, "CALL duckskein_stop_worker()") == "true");
			REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(coord_db);
			REQUIRE(Rows(*Run(coord, sql)) == expected);
			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
			REQUIRE(GetText(coord, "SELECT execution_mode FROM duckskein_last_placement()") == "local");
		}
		// Cluster dropped while attempt 1 is in-flight: retry catches GetCluster error and falls back locally.
		{
			RetryFixture fixture(3, 2);
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			const string sql = "SELECT count(*), sum(i) FROM fact";
			const auto expected = fixture.LocalRows(sql);
			const auto before = ReadMetricValues(coord_db);
			MidStageBarrier barrier(coord_db, before.at("queries_retried"));
			MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, "test_drop_pause", {{2, &barrier}});

			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'on'");
			auto fut = std::async(std::launch::async,
			                      [&]() { return client.Query("SELECT count(*), sum(test_drop_pause(i)) FROM fact"); });
			REQUIRE(barrier.WaitUntilEntered());

			Connection admin(fixture.cluster.Instance(0));
			Run(admin, "CALL duckskein_drop_cluster('test')");
			Connection w2(fixture.cluster.Instance(2));
			REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");
			barrier.Release();

			auto res = fut.get();
			REQUIRE(!res->HasError());
			REQUIRE(Rows(*res) == expected);
			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
			REQUIRE(after.at("coordinator_queries_active") == 0);
		}
	}

	SECTION("Streaming DistributedResultSink with retry disabled and batch-ordered/UNION ALL retryable plans") {
		RetryFixture fixture(3, 4);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		Run(coord, "SET duckskein_execution = 'force'");

		// Batch-ordered selective filter exercises RetryAttemptSink::UpdateMinBatchIndex and multi-pipeline UNION ALL.
		Run(coord, "SET preserve_insertion_order = true");
		const string filtered_sql = "SELECT i FROM fact WHERE i % 5000 = 0 ORDER BY i";
		REQUIRE(Rows(*Run(coord, filtered_sql)) == fixture.LocalRows(filtered_sql));
		const string union_sql =
		    "SELECT count(*) FROM (SELECT i FROM fact WHERE k = 0 UNION ALL SELECT i FROM fact WHERE k = 1)";
		REQUIRE(Rows(*Run(coord, union_sql)) == fixture.LocalRows(union_sql));

		// With retry disabled, streaming queries exercise DistributedResultSink's blocked sink and CTE completion
		// check.
		Run(coord, "SET duckskein_query_retry_count = 0");
		Run(coord, "SET max_streaming_buffer_size = '1B'");
		{
			const auto before = ReadMetricValues(coord_db);
			ResultStream stream(coord.Submit("SELECT repeat('x', 500) || u FROM fact, unnest(range(200)) t(u)"));
			auto c1 = stream.Fetch();
			auto c2 = stream.Fetch();
			REQUIRE(c1);
			REQUIRE(c2);
			stream.Close();
			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled") + 1);
		}
		{
			ResultStream stream(
			    coord.Submit("WITH c AS MATERIALIZED (SELECT i FROM fact) SELECT i FROM c UNION ALL SELECT i FROM c"));
			auto c1 = stream.Fetch();
			REQUIRE(c1);
			stream.Close();
		}
		{
			ResultStream stream(coord.Submit("WITH c AS MATERIALIZED (SELECT i FROM fact) SELECT i FROM c ORDER BY i"));
			auto c1 = stream.Fetch();
			REQUIRE(c1);
			stream.Close();
		}
	}

	SECTION("Single-threaded max_execution_time deadline aborts retryable query cleanly") {
		RetryFixture fixture(3, 1);
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto before = ReadMetricValues(coord_db);
		MidStageBarrier barrier(coord_db, before.at("queries_retried"));
		MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, "test_deadline_pause", {{2, &barrier}});

		Connection client(fixture.cluster.Instance(0));
		Run(client, "SET duckskein_execution = 'force'");
		Run(client, "SET max_execution_time = 50");
		auto fut = std::async(std::launch::async,
		                      [&]() { return client.Query("SELECT sum(test_deadline_pause(i)) FROM fact"); });
		REQUIRE(barrier.WaitUntilEntered());

		auto res = fut.get();
		barrier.Release();
		REQUIRE(res->HasError());
		const auto after = ReadMetricValues(coord_db);
		REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		REQUIRE(after.at("coordinator_queries_active") == 0);
	}

	SECTION("Volatile table filters, duckskein_* table functions, prepared plans, and custom collectors") {
		RetryFixture fixture(3, 2);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		Run(coord, "SET duckskein_execution = 'force'");

		// Consecutive prepared statements without running the first replace pending_retry_spec cleanly.
		auto p1 = coord.Prepare("SELECT count(*) FROM fact");
		REQUIRE(!p1->HasError());
		auto p2 = coord.Prepare("SELECT sum(i) FROM fact");
		REQUIRE(!p2->HasError());
		auto p2_res = p2->Execute();
		REQUIRE(!p2_res->HasError());

		// Pre-installed custom get_result_collector is preserved cleanly without clobbering.
		auto &config = ClientConfig::GetConfig(*coord.context);
		bool custom_called = false;
		config.get_result_collector = [&custom_called](ClientContext &ctx, PreparedStatementData &data) {
			custom_called = true;
			return PhysicalResultCollector::GetResultCollector(ctx, data);
		};
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");
		REQUIRE(custom_called);
		config.get_result_collector = nullptr;

		// Volatile table filters and duckskein_* table functions must NEVER retry on Worker failure.
		const vector<string> non_retryable_queries = {
		    "SELECT count(*) FROM fact WHERE i > (random() * 100)::BIGINT",
		    "SELECT count(*) FROM fact WHERE i + k > (random() * 100)::BIGINT",
		    "SELECT count(*) FROM fact, duckskein_workers()",
		};
		for (const auto &non_retry_sql : non_retryable_queries) {
			RetryFixture nr_fixture(3, 2);
			auto &nr_coord = nr_fixture.cluster.Coordinator();
			auto &nr_db = *nr_fixture.cluster.Instance(0).instance;
			Run(nr_coord, "SET duckskein_execution = 'force'");
			REQUIRE(GetText(nr_coord, "SELECT count(*) FROM fact") == "6000");

			Connection nr_w2(nr_fixture.cluster.Instance(2));
			REQUIRE(GetText(nr_w2, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(nr_db);
			const string err = GetQueryError(nr_coord, non_retry_sql);
			REQUIRE((StringUtil::Contains(err, "WORKER_UNAVAILABLE") || StringUtil::Contains(err, "WORKER_LOST") ||
			         StringUtil::Contains(err, "UNSUPPORTED_STATEMENT")));
			const auto after = ReadMetricValues(nr_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
		}
	}

	SECTION("Recursive CTEs (including recurring tables) and unseeded SAMPLE NEVER retry") {
		// Standard WITH RECURSIVE, WITH RECURSIVE USING KEY (recurring.t), and unseeded USING SAMPLE must not retry.
		const vector<string> non_retryable_queries = {
		    "WITH RECURSIVE t(n) AS (SELECT count(*) FROM fact UNION ALL SELECT n + 1 FROM t WHERE n < 6002) "
		    "SELECT count(*) FROM t",
		    "WITH RECURSIVE t USING KEY (k) AS ("
		    "SELECT k, sum(i) AS s FROM fact GROUP BY k "
		    "UNION SELECT k, s + 1 FROM recurring.t WHERE s < 0) "
		    "SELECT count(*) FROM t",
		    "SELECT count(*) FROM fact USING SAMPLE 50%",
		    "SELECT count(*) FROM (SELECT * FROM fact) USING SAMPLE 50%",
		};
		for (const auto &sql : non_retryable_queries) {
			RetryFixture fixture(3, 2);
			auto &coord = fixture.cluster.Coordinator();
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			Run(coord, "SET duckskein_execution = 'force'");
			REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");

			Connection w2(fixture.cluster.Instance(2));
			REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");

			const auto before = ReadMetricValues(coord_db);
			const string err = GetQueryError(coord, sql);
			REQUIRE((StringUtil::Contains(err, "WORKER_UNAVAILABLE") || StringUtil::Contains(err, "WORKER_LOST")));
			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
			REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
			REQUIRE(after.at("coordinator_queries_active") == 0);
		}
	}

	SECTION("Coordinator-side SQL errors never mask as InterruptException or misrecord as cancelled") {
		const vector<string> coord_sql_errors = {
		    // Root projection cast error.
		    "SELECT ('bad_' || count(*))::INTEGER FROM fact",
		    // Coordinator ORDER BY child pipeline cast error.
		    "SELECT k, sum(i) FROM fact GROUP BY k ORDER BY ('bad_' || k)::INTEGER",
		    // Coordinator HASH_JOIN build child pipeline cast error before RetryAttemptGlobalSinkState initializes.
		    "SELECT count(*) FROM fact f JOIN (SELECT ('bad_' || range)::INTEGER AS x FROM range(10)) d ON f.k = d.x",
		};
		for (const idx_t threads : {idx_t(1), idx_t(4)}) {
			// 1. Distributed Coordinator stage SQL errors under threads = 1 and threads = 4.
			{
				RetryFixture fixture(3, threads);
				auto &coord = fixture.cluster.Coordinator();
				auto &coord_db = *fixture.cluster.Instance(0).instance;
				Run(coord, "SET duckskein_execution = 'force'");
				for (const auto &sql : coord_sql_errors) {
					const auto before = ReadMetricValues(coord_db);
					const string err = GetQueryError(coord, sql);
					REQUIRE_THAT(err, Contains("Could not convert"));
					REQUIRE_FALSE(StringUtil::Contains(err, "Interrupted"));
					const auto after = ReadMetricValues(coord_db);
					REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
					REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
					REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled"));
					REQUIRE(after.at("coordinator_queries_active") == 0);
				}
			}
			// 2. Local-fallback SQL errors under threads = 1 and threads = 4 (both sides depend on Workers in
			//    attempt 1 so attempt 1 fails on dead Workers before local fallback executes the failing operator).
			const vector<string> fallback_sql_errors = {
			    "SELECT ('bad_' || count(*))::INTEGER FROM fact",
			    "SELECT k, sum(i) FROM fact GROUP BY k ORDER BY ('bad_' || k)::INTEGER",
			    "SELECT count(*) FROM fact f JOIN (SELECT ('bad_' || k)::INTEGER AS x FROM fact GROUP BY k) d "
			    "ON f.k = d.x",
			};
			{
				RetryFixture fixture(2, threads);
				for (const auto &sql : fallback_sql_errors) {
					DBConfig cfg;
					cfg.options.maximum_threads = threads;
					DuckDB coord_only(nullptr, &cfg);
					coord_only.LoadStaticExtension<DuckskeinExtension>();
					Connection cc(coord_only);
					TestCluster workers(2, threads);
					Run(cc, "CALL duckskein_start_worker('127.0.0.1:0')");
					Run(cc, "CALL duckskein_create_cluster('remote2')");
					Run(cc, "CALL duckskein_remove_worker('remote2', '" +
					            ClusterManager::Get(*coord_only.instance)->WorkerEndpoint() + "')");
					Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(0) + "')");
					Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(1) + "')");
					Run(cc, "CREATE VIEW fact AS FROM '" + fixture.dir.Path("fact_*.parquet") + "'");
					Run(cc, "SET duckskein_execution = 'on'");
					REQUIRE(GetText(cc, "SELECT count(*) FROM fact") == "6000");

					Connection rw0(workers.Instance(0));
					Connection rw1(workers.Instance(1));
					REQUIRE(GetText(rw0, "CALL duckskein_stop_worker()") == "true");
					REQUIRE(GetText(rw1, "CALL duckskein_stop_worker()") == "true");

					const auto before = ReadMetricValues(*coord_only.instance);
					const string err = GetQueryError(cc, sql);
					REQUIRE_THAT(err, Contains("Could not convert"));
					REQUIRE_FALSE(StringUtil::Contains(err, "Interrupted"));
					const auto after = ReadMetricValues(*coord_only.instance);
					REQUIRE(after.at("queries_retried") == before.at("queries_retried") + 1);
					REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
					REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled"));
					REQUIRE(after.at("coordinator_queries_active") == 0);
				}
				// Racing Coordinator-side SQL error + dead Workers must still surface the real SQL error (never
				// InterruptException) and record coordinator_queries_failed (never cancelled).
				{
					DBConfig cfg;
					cfg.options.maximum_threads = threads;
					DuckDB coord_only(nullptr, &cfg);
					coord_only.LoadStaticExtension<DuckskeinExtension>();
					Connection cc(coord_only);
					TestCluster workers(2, threads);
					Run(cc, "CALL duckskein_start_worker('127.0.0.1:0')");
					Run(cc, "CALL duckskein_create_cluster('remote2')");
					Run(cc, "CALL duckskein_remove_worker('remote2', '" +
					            ClusterManager::Get(*coord_only.instance)->WorkerEndpoint() + "')");
					Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(0) + "')");
					Run(cc, "CALL duckskein_add_worker('remote2', '" + workers.Endpoint(1) + "')");
					Run(cc, "CREATE VIEW fact AS FROM '" + fixture.dir.Path("fact_*.parquet") + "'");
					Run(cc, "SET duckskein_execution = 'on'");
					REQUIRE(GetText(cc, "SELECT count(*) FROM fact") == "6000");

					Connection rw0(workers.Instance(0));
					Connection rw1(workers.Instance(1));
					REQUIRE(GetText(rw0, "CALL duckskein_stop_worker()") == "true");
					REQUIRE(GetText(rw1, "CALL duckskein_stop_worker()") == "true");

					const auto before = ReadMetricValues(*coord_only.instance);
					const string err = GetQueryError(
					    cc,
					    "SELECT count(*) FROM fact f JOIN (SELECT ('bad_' || range)::INTEGER AS x FROM range(10)) d "
					    "ON f.k = d.x");
					REQUIRE_THAT(err, Contains("Could not convert"));
					REQUIRE_FALSE(StringUtil::Contains(err, "Interrupted"));
					const auto after = ReadMetricValues(*coord_only.instance);
					REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
					REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled"));
					REQUIRE(after.at("coordinator_queries_active") == 0);
				}
			}
		}

		// Deterministic multi-threaded test: Worker 2 dies and triggers retry_triggered = true STRICTLY BEFORE the
		// Coordinator-side cast error throws; RetryErrorRelayTask must still push the real ConversionException first
		// (never InterruptException), incrementing coordinator_queries_failed with coordinator_queries_cancelled == 0.
		{
			RetryFixture fixture(3, 4);
			auto &coord_db = *fixture.cluster.Instance(0).instance;
			const auto before = ReadMetricValues(coord_db);
			MidStageBarrier worker_barrier(coord_db, before.at("queries_retried"));
			MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, "test_retry_race_worker", {{2, &worker_barrier}});

			// Coordinator-side deterministic latch UDF held until Worker 2's channel closes (after retry_triggered).
			struct CoordCastLatch {
				std::mutex lock;
				std::condition_variable cv;
				bool entered = false;
				bool released = false;

				void Release() {
					{
						std::lock_guard<std::mutex> guard(lock);
						released = true;
					}
					cv.notify_all();
				}
			};
			auto cast_latch = make_shared_ptr<CoordCastLatch>();
			{
				ExtensionLoader loader(coord_db, "duckskein_test_cast_latch");
				ScalarFunction fn("test_delayed_bad_str", {LogicalType::BIGINT}, LogicalType::VARCHAR,
				                  [cast_latch](DataChunk &args, ExpressionState &, Vector &result) {
					                  {
						                  std::unique_lock<std::mutex> guard(cast_latch->lock);
						                  cast_latch->entered = true;
						                  cast_latch->cv.notify_all();
						                  cast_latch->cv.wait(guard, [&]() { return cast_latch->released; });
					                  }
					                  result.SetVectorType(VectorType::FLAT_VECTOR);
					                  auto out = FlatVector::GetDataMutable<string_t>(result);
					                  for (idx_t row = 0; row < args.size(); row++) {
						                  out[row] = StringVector::AddString(result, "bad_cast");
					                  }
				                  });
				loader.RegisterFunction(std::move(fn));
			}

			Connection client(fixture.cluster.Instance(0));
			// Use 2 distinct rows so StatisticsPropagation cannot constant-fold `r` at optimization time.
			Run(client, "CREATE TEMP TABLE local_one AS SELECT range::BIGINT AS r FROM range(2)");
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET duckskein_runtime_filter_max_wait_ms = 0");
			auto fut = std::async(std::launch::async, [&]() {
				return client.Query(
				    "SELECT sum(f.s) FROM (SELECT k, sum(test_retry_race_worker(i)) AS s FROM fact GROUP BY k) f "
				    "JOIN (SELECT test_delayed_bad_str(r)::INTEGER AS x FROM local_one) d ON f.k = d.x");
			});
			// Declared AFTER `fut` so C++ reverse destruction order releases the latch before `~future()` joins.
			struct LatchReleaseGuard {
				shared_ptr<CoordCastLatch> latch;
				~LatchReleaseGuard() {
					if (latch) {
						latch->Release();
					}
				}
			} latch_guard {cast_latch};
			REQUIRE(worker_barrier.WaitUntilEntered());
			{
				std::unique_lock<std::mutex> guard(cast_latch->lock);
				REQUIRE(
				    cast_latch->cv.wait_for(guard, std::chrono::seconds(30), [&]() { return cast_latch->entered; }));
			}

			auto mux = PeerMultiplexer::Get(coord_db);
			const idx_t channels_before_stop = mux->ChannelCount();
			REQUIRE(channels_before_stop >= 2);
			Connection w2(fixture.cluster.Instance(2));
			REQUIRE(GetText(w2, "CALL duckskein_stop_worker()") == "true");
			worker_barrier.Release();

			// Wait until Worker 2's connection has closed on the Coordinator reactor (OnClosed runs DeliverClosed ->
			// OnCoordinatorFailure -> retry_triggered = true strictly before on_conn_closed decrements ChannelCount()).
			const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
			while (mux->ChannelCount() >= channels_before_stop && std::chrono::steady_clock::now() < deadline) {
				std::this_thread::yield();
			}
			REQUIRE(mux->ChannelCount() < channels_before_stop);

			// Now release the Coordinator-side cast error strictly AFTER retry_triggered = true.
			cast_latch->Release();

			auto res = fut.get();
			REQUIRE(res->HasError());
			REQUIRE_THAT(res->GetError(), Contains("Could not convert"));
			REQUIRE_FALSE(StringUtil::Contains(res->GetError(), "Interrupted"));
			const auto after = ReadMetricValues(coord_db);
			REQUIRE(after.at("queries_retried") == before.at("queries_retried"));
			REQUIRE(after.at("coordinator_queries_failed") == before.at("coordinator_queries_failed") + 1);
			REQUIRE(after.at("coordinator_queries_cancelled") == before.at("coordinator_queries_cancelled"));
			REQUIRE(after.at("coordinator_queries_active") == 0);
		}
	}

	SECTION("Multi-threaded teardown fencing handles early close, interrupts, and deadlines without UAF or leaks") {
		RetryFixture fixture(3, 4);
		auto &coord = fixture.cluster.Coordinator();
		auto &coord_db = *fixture.cluster.Instance(0).instance;
		const auto mem_before = BufferManager::GetBufferManager(coord_db).GetUsedMemory();
		Run(coord, "SET duckskein_execution = 'force'");
		Run(coord, "SET max_streaming_buffer_size = '1B'");

		// 1. Repeated streaming early-close cycles under threads = 4.
		for (idx_t iter = 0; iter < 10; iter++) {
			ResultStream stream(coord.Submit("SELECT repeat('x', 500) || u FROM fact, unnest(range(200)) t(u)"));
			auto chunk = stream.Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() > 0);
			stream.Close();
		}

		// 2. Repeated concurrent client.Interrupt() + Worker failure races under threads = 4.
		for (idx_t iter = 0; iter < 6; iter++) {
			const auto before = ReadMetricValues(coord_db);
			MidStageBarrier barrier(coord_db, before.at("queries_retried"));
			const string fn = "test_fence_int_" + to_string(iter);
			MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, fn, {{2, &barrier}});
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			auto fut =
			    std::async(std::launch::async, [&]() { return client.Query("SELECT sum(" + fn + "(i)) FROM fact"); });
			REQUIRE(barrier.WaitUntilEntered());
			client.Interrupt();
			barrier.Release();
			auto res = fut.get();
			REQUIRE(res->HasError());
		}

		// 3. Repeated max_execution_time deadlines racing with WorkerTaskPump::on_idle_poll under threads = 4.
		for (idx_t iter = 0; iter < 4; iter++) {
			const auto before = ReadMetricValues(coord_db);
			MidStageBarrier barrier(coord_db, before.at("queries_retried"));
			const string fn = "test_fence_dl_" + to_string(iter);
			MidStageBarrier::RegisterOnWorkers(fixture.cluster, 3, fn, {{2, &barrier}});
			Connection client(fixture.cluster.Instance(0));
			Run(client, "SET duckskein_execution = 'force'");
			Run(client, "SET max_execution_time = 25");
			auto fut =
			    std::async(std::launch::async, [&]() { return client.Query("SELECT sum(" + fn + "(i)) FROM fact"); });
			REQUIRE(barrier.WaitUntilEntered());
			auto res = fut.get();
			barrier.Release();
			REQUIRE(res->HasError());
		}

		// 4. Normal completion + zero leaked reservations after teardown stress.
		REQUIRE(GetText(coord, "SELECT count(*) FROM fact") == "6000");
		const auto final_metrics = ReadMetricValues(coord_db);
		REQUIRE(final_metrics.at("coordinator_queries_active") == 0);
		REQUIRE(BufferManager::GetBufferManager(coord_db).GetUsedMemory() <= mem_before + 65536);
	}
}

TEST_CASE("PeerMultiplexer offloads DNS resolution off IoReactor shard threads", "[dns][reactor][network]") {
	// Start a live Worker for localhost HELLO and an echo TcpListener on 127.0.0.1 for concurrent same-shard frames.
	DuckDB worker_db(nullptr);
	worker_db.LoadStaticExtension<DuckskeinExtension>();
	Connection worker_conn(worker_db);
	const string worker_ep = GetText(worker_conn, "CALL duckskein_start_worker('127.0.0.1:0', 'localhost:0')");
	REQUIRE(StringUtil::StartsWith(worker_ep, "localhost:"));

	TcpListener echo_listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	const string echo_ep = echo_listener.BoundEndpoint().ToString();
	auto echo_server = std::async(std::launch::async, [&]() {
		auto srv = echo_listener.Accept();
		if (!srv) {
			return;
		}
		Frame frame;
		while (srv->ReadFrame(Allocator::DefaultAllocator(), frame, 5000)) {
			srv->WriteFrame(frame.type, frame.payload.get(), frame.payload.GetSize(), 5000, frame.stream_id);
		}
	});

	// Use a 1-shard IoReactor so all connections share the exact same reactor thread.
	DuckDB client_db(nullptr);
	client_db.LoadStaticExtension<DuckskeinExtension>();
	auto reactor = make_shared_ptr<IoReactor>(1);
	PeerMultiplexer mux(*client_db.instance, reactor);
	auto &alloc = BufferAllocator::Get(*client_db.instance);

	// Synchronous ValidateConnect still enforces TLS policy immediately for non-loopback DNS without blocking.
	REQUIRE_THAT(ErrorOf([&]() {
		             mux.OpenStream("worker-0.example.com:7400", TransportSettings(), alloc, 5000, nullptr, nullptr);
	             }),
	             Contains("MTLS_REQUIRED_FOR_NON_LOOPBACK"));

	TransportSettings insecure;
	insecure.insecure_plaintext = true;

	std::mutex test_lock;
	std::condition_variable test_cv;
	bool opened_from_reactor = false;
	bool opened_on_reactor_thread = false;
	idx_t echo_replies = 0;
	idx_t hello_replies = 0;
	shared_ptr<MuxStreamHandle> dns_stream_1;
	shared_ptr<MuxStreamHandle> dns_stream_2;
	shared_ptr<MuxStreamHandle> bad_dns_stream;

	auto ip_stream = mux.OpenStream(
	    echo_ep, TransportSettings(), alloc, 5000,
	    [&](MessageType, AllocatedData) {
		    bool trigger_dns = false;
		    {
			    std::lock_guard<std::mutex> guard(test_lock);
			    echo_replies++;
			    if (!opened_from_reactor) {
				    opened_from_reactor = true;
				    opened_on_reactor_thread = reactor->IsOnReactorThread();
				    trigger_dns = true;
			    }
		    }
		    if (trigger_dns) {
			    // Open DNS streams (both resolvable and unresolvable) directly from inside the reactor shard callback.
			    auto on_hello = [&](MessageType type, AllocatedData) {
				    if (type == MessageType::HELLO_REPLY) {
					    std::lock_guard<std::mutex> guard(test_lock);
					    hello_replies++;
					    test_cv.notify_all();
				    }
			    };
			    auto s1 = mux.OpenStream(worker_ep, TransportSettings(), alloc, 5000, on_hello, nullptr,
			                             /*allow_reuse=*/true, MessageType::HELLO, nullptr, /*send_initial=*/true);
			    // Second concurrent DNS OpenStream coalesces onto the same pending-DNS channel.
			    auto s2 = mux.OpenStream(worker_ep, TransportSettings(), alloc, 5000, on_hello, nullptr,
			                             /*allow_reuse=*/true, MessageType::HELLO, nullptr, /*send_initial=*/true);
			    auto bad = mux.OpenStream("nonexistent.invalid:7400", insecure, alloc, 5000, nullptr, nullptr,
			                              /*allow_reuse=*/false, MessageType::HELLO, nullptr, /*send_initial=*/true);
			    std::lock_guard<std::mutex> guard(test_lock);
			    dns_stream_1 = std::move(s1);
			    dns_stream_2 = std::move(s2);
			    bad_dns_stream = std::move(bad);
		    }
		    test_cv.notify_all();
	    },
	    nullptr, /*allow_reuse=*/false);

	// Send first ping to invoke the reactor callback and kick off off-reactor DNS resolution, then immediately pump
	// 20 more ping-pong frames on the same single-shard IoReactor while DNS resolves asynchronously.
	constexpr idx_t TOTAL_PINGS = 21;
	for (idx_t i = 0; i < TOTAL_PINGS; i++) {
		auto payload = make_shared_ptr<MemoryStream>();
		payload->WriteData(const_data_ptr_cast("ping"), 4);
		ip_stream->Send(MessageType::EXCHANGE_ROWS, std::move(payload));
		std::unique_lock<std::mutex> guard(test_lock);
		REQUIRE(test_cv.wait_for(guard, std::chrono::seconds(10), [&]() { return echo_replies >= i + 1; }));
	}

	{
		std::unique_lock<std::mutex> guard(test_lock);
		REQUIRE(opened_on_reactor_thread);
		REQUIRE(test_cv.wait_for(guard, std::chrono::seconds(10), [&]() { return hello_replies == 2; }));
		REQUIRE(dns_stream_1->Connection().get() == dns_stream_2->Connection().get());
	}

	// Unresolvable DNS stream fails asynchronously via OnClosed (either EAI_NONAME or reactor connect timeout).
	const auto bad_err = bad_dns_stream->WaitClosed();
	REQUIRE(bad_err.HasError());
	REQUIRE((StringUtil::Contains(bad_err.RawMessage(), "cannot resolve") ||
	         StringUtil::Contains(bad_err.RawMessage(), "did not finish within")));

	// Closing PeerMultiplexer while a DNS dial is in-flight drains AsyncDnsPool cleanly without hangs or FD leaks.
	auto pending_close_stream =
	    mux.OpenStream("nonexistent-close.invalid:7400", insecure, alloc, 5000, nullptr, nullptr,
	                   /*allow_reuse=*/false, MessageType::HELLO, nullptr, /*send_initial=*/true);
	dns_stream_1->Close(/*clean=*/true);
	dns_stream_2->Close(/*clean=*/true);
	ip_stream->Close(/*clean=*/true);
	mux.CloseAll();
	REQUIRE(pending_close_stream->WaitClosed().HasError());
	reactor->Stop();

	echo_listener.Stop();
	echo_server.get();
}
