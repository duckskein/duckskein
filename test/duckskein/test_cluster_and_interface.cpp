#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/tree_renderer/base_tree_renderer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/interface/explain_snapshot.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "duckskein_extension.hpp"

#include <atomic>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

struct ScopedTempDir {
	std::filesystem::path dir;

	explicit ScopedTempDir(const string &prefix) {
		static std::atomic<uint64_t> seq {0};
		const auto id = seq.fetch_add(1) + 1;
		dir = std::filesystem::temp_directory_path() / (prefix + "_" + std::to_string(id));
		std::filesystem::remove_all(dir);
		std::filesystem::create_directories(dir);
	}

	~ScopedTempDir() {
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
	}

	string WriteFile(const string &name, const string &contents) const {
		const auto path = dir / name;
		std::ofstream out(path, std::ios::binary);
		out << contents;
		out.close();
		return path.string();
	}
};

struct DuckSkeinTestDb {
	DuckDB db;
	Connection con;

	DuckSkeinTestDb() : db(nullptr), con(db) {
		ExtensionLoader loader(*db.instance, "duckskein");
		DuckskeinExtension ext;
		REQUIRE(ext.Name() == "duckskein");
		(void)ext.Version();
		ext.Load(loader);
	}

	shared_ptr<DuckSkeinDatabaseState> State() {
		return GetDatabaseState(*db.instance);
	}
};

unique_ptr<QueryResult> QueryOk(Connection &con, const string &sql) {
	auto res = con.Query(sql);
	INFO("SQL: " << sql);
	if (res->HasError()) {
		INFO("Error: " << res->GetError());
	}
	REQUIRE(!res->HasError());
	return res;
}

Value Cell(QueryResult &res, idx_t col, idx_t row) {
	return res.Collection().GetValue(col, row);
}

void QueryExpectError(Connection &con, const string &sql, const string &expected_substr) {
	auto res = con.Query(sql);
	INFO("SQL: " << sql);
	REQUIRE(res->HasError());
	INFO("Actual error: " << res->GetError());
	REQUIRE(res->GetError().find(expected_substr) != string::npos);
}

template <class FN>
void ExpectThrowsContaining(FN &&fn, const string &expected_substr) {
	bool threw = false;
	try {
		fn();
	} catch (const std::exception &ex) {
		threw = true;
		const string msg = ex.what();
		INFO("Actual exception: " << msg);
		REQUIRE(msg.find(expected_substr) != string::npos);
	}
	REQUIRE(threw);
}

bool IsLowerHex64(const string &s) {
	if (s.size() != 64) {
		return false;
	}
	for (char c : s) {
		const bool ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
		if (!ok) {
			return false;
		}
	}
	return true;
}

idx_t CountTopLevelJsonFields(const JSONValue &root) {
	idx_t count = 0;
	root.IterateObject([&](const string &, JSONValue) { count++; });
	return count;
}

} // namespace

TEST_CASE("DuckSkein endpoint parsing, normalization, and loopback detection", "[duckskein][cluster]") {
	// Validates DSK-CLUSTER-015.
	SECTION("Valid IPv4, IPv6, IPv4-mapped IPv6, and loopback detection") {
		auto ep1 = ParseAndNormalizeEndpoint("127.0.0.1:7400");
		REQUIRE(ep1.host == "127.0.0.1");
		REQUIRE(ep1.port == 7400);
		REQUIRE(ep1.canonical == "127.0.0.1:7400");
		REQUIRE(!ep1.is_ipv6);
		REQUIRE(ep1.is_loopback);

		auto ep_lo_slash8 = ParseAndNormalizeEndpoint("127.255.0.1:8080");
		REQUIRE(ep_lo_slash8.canonical == "127.255.0.1:8080");
		REQUIRE(ep_lo_slash8.is_loopback);

		auto ep_zero_pad = ParseAndNormalizeEndpoint("010.000.000.002:07400");
		REQUIRE(ep_zero_pad.host == "10.0.0.2");
		REQUIRE(ep_zero_pad.port == 7400);
		REQUIRE(ep_zero_pad.canonical == "10.0.0.2:7400");
		REQUIRE(!ep_zero_pad.is_ipv6);
		REQUIRE(!ep_zero_pad.is_loopback);

		auto ep_v6_lo = ParseAndNormalizeEndpoint("[::1]:7400");
		REQUIRE(ep_v6_lo.host == "::1");
		REQUIRE(ep_v6_lo.canonical == "[::1]:7400");
		REQUIRE(ep_v6_lo.is_ipv6);
		REQUIRE(ep_v6_lo.is_loopback);

		auto ep_v6_lo_expanded = ParseAndNormalizeEndpoint("[0:0:0:0:0:0:0:1]:7400");
		REQUIRE(ep_v6_lo_expanded.canonical == "[::1]:7400");
		REQUIRE(ep_v6_lo_expanded.is_loopback);

		auto ep_v6_norm = ParseAndNormalizeEndpoint("[2001:0DB8:0000:0000:0000:0000:0000:0001]:7400");
		REQUIRE(ep_v6_norm.host == "2001:db8::1");
		REQUIRE(ep_v6_norm.canonical == "[2001:db8::1]:7400");
		REQUIRE(ep_v6_norm.is_ipv6);
		REQUIRE(!ep_v6_norm.is_loopback);

		auto ep_v6_single_zero = ParseAndNormalizeEndpoint("[2001:db8:0:1:2:3:4:5]:65535");
		REQUIRE(ep_v6_single_zero.canonical == "[2001:db8:0:1:2:3:4:5]:65535");
		REQUIRE(ep_v6_single_zero.port == 65535);

		auto ep_v6_longest_run = ParseAndNormalizeEndpoint("[2001:0:1:0:0:0:0:1]:7400");
		REQUIRE(ep_v6_longest_run.canonical == "[2001:0:1::1]:7400");

		auto ep_v6_trailing = ParseAndNormalizeEndpoint("[fe80::]:7400");
		REQUIRE(ep_v6_trailing.canonical == "[fe80::]:7400");

		auto ep_v6_embedded_v4 = ParseAndNormalizeEndpoint("[2001:db8::10.0.0.2]:7400");
		REQUIRE(ep_v6_embedded_v4.canonical == "[2001:db8::a00:2]:7400");
		REQUIRE(ep_v6_embedded_v4.is_ipv6);

		auto ep_mapped = ParseAndNormalizeEndpoint("[::ffff:10.0.0.2]:7400");
		REQUIRE(ep_mapped.host == "10.0.0.2");
		REQUIRE(ep_mapped.canonical == "10.0.0.2:7400");
		REQUIRE(!ep_mapped.is_ipv6);
		REQUIRE(!ep_mapped.is_loopback);

		auto ep_mapped_lo = ParseAndNormalizeEndpoint("[::ffff:127.0.0.1]:7400");
		REQUIRE(ep_mapped_lo.canonical == "127.0.0.1:7400");
		REQUIRE(!ep_mapped_lo.is_ipv6);
		REQUIRE(ep_mapped_lo.is_loopback);
	}

	SECTION("Malformed endpoints, hostnames, wildcards, and out-of-range ports are rejected") {
		const vector<string> invalid_inputs = {
		    "",
		    "localhost:7400",
		    "worker.internal:7400",
		    "127.0.0.1",
		    "127.0.0.1:",
		    "127.0.0.1:0",
		    "127.0.0.1:65536",
		    "127.0.0.1:abc",
		    "127.0.0.1:999999999999999",
		    "256.0.0.1:7400",
		    "1.2.3:7400",
		    "1.2.3.4.5:7400",
		    "1..2.3:7400",
		    "1.2.3.:7400",
		    "1.a.2.3:7400",
		    "0.0.0.0:7400",
		    "[::]:7400",
		    "[::ffff:0.0.0.0]:7400",
		    "[::1",
		    "[::1]7400",
		    "[]:7400",
		    "::1:7400",
		    "[:1]:7400",
		    "[1:]:7400",
		    "[2001::1::2]:7400",
		    "[1:2:3:4:5:6:7:8:9]:7400",
		    "[::1:2:3:4:5:6:7:8]:7400",
		    "[12345::1]:7400",
		    "[2001:db8::g]:7400",
		    "[::ffff:10.0.0.1:2]:7400",
		    "[::ffff:999.0.0.1]:7400",
		    "[1:::2]:7400",
		};
		for (const auto &bad : invalid_inputs) {
			INFO("Testing invalid endpoint: " << bad);
			ExpectThrowsContaining([&]() { (void)ParseAndNormalizeEndpoint(bad); }, "DuckSkein INVALID_ARGUMENT:");
		}
	}
}

TEST_CASE("DuckSkein default non-loopback mTLS transport security policy", "[duckskein][cluster]") {
	// Validates DSK-CLUSTER-017.
	REQUIRE(string(TlsModeToString(TlsMode::MTLS)) == "MTLS");
	REQUIRE(string(TlsModeToString(TlsMode::PLAINTEXT_LOOPBACK)) == "PLAINTEXT_LOOPBACK");
	REQUIRE(string(TlsModeToString(TlsMode::INSECURE_PLAINTEXT)) == "INSECURE_PLAINTEXT");

	const auto lo_v4 = ParseAndNormalizeEndpoint("127.0.0.1:7400");
	const auto lo_v6 = ParseAndNormalizeEndpoint("[::1]:7400");
	const auto remote_v4 = ParseAndNormalizeEndpoint("10.0.0.2:7400");
	const auto remote_v6 = ParseAndNormalizeEndpoint("[2001:db8::2]:7400");

	GlobalWorkerSettings default_settings;
	REQUIRE(ValidateTransportSecurity(lo_v4, default_settings, true) == TlsMode::PLAINTEXT_LOOPBACK);
	REQUIRE(ValidateTransportSecurity(lo_v6, default_settings, false) == TlsMode::PLAINTEXT_LOOPBACK);

	ExpectThrowsContaining([&]() { (void)ValidateTransportSecurity(remote_v4, default_settings, true); },
	                       "DuckSkein ROLE_ACTIVATION_FAILED: [MTLS_REQUIRED_FOR_NON_LOOPBACK]");
	ExpectThrowsContaining([&]() { (void)ValidateTransportSecurity(remote_v6, default_settings, false); },
	                       "DuckSkein WORKER_UNAVAILABLE: [MTLS_REQUIRED_FOR_NON_LOOPBACK]");

	GlobalWorkerSettings insecure_settings;
	insecure_settings.insecure_plaintext = true;
	REQUIRE(ValidateTransportSecurity(remote_v4, insecure_settings, true) == TlsMode::INSECURE_PLAINTEXT);
	REQUIRE(ValidateTransportSecurity(remote_v6, insecure_settings, false) == TlsMode::INSECURE_PLAINTEXT);

	GlobalWorkerSettings partial_tls;
	partial_tls.tls_cert_path = "/tmp/cert.pem";
	ExpectThrowsContaining([&]() { (void)ValidateTransportSecurity(lo_v4, partial_tls, true); },
	                       "DuckSkein INVALID_ARGUMENT: [INCOMPLETE_TLS_CONFIG]");

	ScopedTempDir tmp("duckskein_tls_test");
	const string cert_path =
	    tmp.WriteFile("node.crt", "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n");
	const string key_path = tmp.WriteFile("node.key", "-----BEGIN PRIVATE KEY-----\nTEST\n-----END PRIVATE KEY-----\n");
	const string ca_path = tmp.WriteFile("ca.crt", "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n");

	GlobalWorkerSettings missing_file_tls;
	missing_file_tls.tls_cert_path = cert_path;
	missing_file_tls.tls_key_path = key_path;
	missing_file_tls.tls_ca_path = (tmp.dir / "does_not_exist.crt").string();
	ExpectThrowsContaining([&]() { (void)ValidateTransportSecurity(remote_v4, missing_file_tls, true); },
	                       "DuckSkein INVALID_ARGUMENT: [UNREADABLE_TLS_FILE]");

	GlobalWorkerSettings dir_as_tls;
	dir_as_tls.tls_cert_path = tmp.dir.string();
	dir_as_tls.tls_key_path = key_path;
	dir_as_tls.tls_ca_path = ca_path;
	ExpectThrowsContaining([&]() { (void)ValidateTransportSecurity(remote_v4, dir_as_tls, true); },
	                       "DuckSkein INVALID_ARGUMENT: [UNREADABLE_TLS_FILE]");

	GlobalWorkerSettings valid_tls;
	valid_tls.tls_cert_path = cert_path;
	valid_tls.tls_key_path = key_path;
	valid_tls.tls_ca_path = ca_path;
	REQUIRE(ValidateTransportSecurity(remote_v4, valid_tls, true) == TlsMode::MTLS);
	REQUIRE(ValidateTransportSecurity(remote_v6, valid_tls, false) == TlsMode::MTLS);
	REQUIRE(ValidateTransportSecurity(lo_v4, valid_tls, true) == TlsMode::MTLS);
}

TEST_CASE("DuckSkein LocalClusterManager lifecycle, selection truth table, and cluster check", "[duckskein][cluster]") {
	// Validates DSK-CLUSTER-001 through DSK-CLUSTER-017.
	REQUIRE(string(WorkerServiceStateToString(WorkerServiceState::STOPPED)) == "STOPPED");
	REQUIRE(string(WorkerServiceStateToString(WorkerServiceState::STARTING)) == "STARTING");
	REQUIRE(string(WorkerServiceStateToString(WorkerServiceState::READY)) == "READY");
	REQUIRE(string(WorkerServiceStateToString(WorkerServiceState::DRAINING)) == "DRAINING");
	REQUIRE(string(WorkerAvailabilityToString(WorkerAvailability::AVAILABLE)) == "AVAILABLE");
	REQUIRE(string(WorkerAvailabilityToString(WorkerAvailability::UNAVAILABLE)) == "UNAVAILABLE");
	REQUIRE(string(WorkerAvailabilityToString(WorkerAvailability::UNKNOWN)) == "UNKNOWN");
	REQUIRE(string(ClusterSelectionSourceToString(ClusterSelectionSource::NATIVE_LOCAL)) == "NATIVE_LOCAL");
	REQUIRE(string(ClusterSelectionSourceToString(ClusterSelectionSource::EXPLICIT)) == "EXPLICIT");
	REQUIRE(string(ClusterSelectionSourceToString(ClusterSelectionSource::INFERRED_UNIQUE)) == "INFERRED_UNIQUE");

	LocalClusterManager mgr;
	GlobalWorkerSettings settings;

	SECTION("Worker start, idempotency, rebinding rules, draining, and session rotation") {
		REQUIRE(mgr.GetWorkerStatus().worker_state == WorkerServiceState::STOPPED);
		auto stop_noop = mgr.StopWorker(true, 0);
		REQUIRE(stop_noop.worker_state == WorkerServiceState::STOPPED);

		auto started = mgr.StartWorker("", settings);
		REQUIRE(started.worker_state == WorkerServiceState::READY);
		REQUIRE(started.endpoint == "127.0.0.1:7400");
		REQUIRE(!started.worker_session_id.empty());

		// Repeated start on same canonical endpoint is idempotent and keeps session ID.
		auto started_again = mgr.StartWorker("127.0.0.1:7400", settings);
		REQUIRE(started_again.worker_session_id == started.worker_session_id);

		// Different endpoint while active with no clusters -> ROLE_ALREADY_ACTIVE.
		ExpectThrowsContaining([&]() { (void)mgr.StartWorker("127.0.0.1:7401", settings); },
		                       "DuckSkein ROLE_ACTIVATION_FAILED: [ROLE_ALREADY_ACTIVE]");

		// Draining blocks StartWorker with ROLE_BUSY until active queries drop to zero.
		mgr.AcquireActiveWorkerQuery();
		auto draining = mgr.StopWorker(true, 0);
		REQUIRE(draining.worker_state == WorkerServiceState::DRAINING);
		REQUIRE(draining.active_query_count == 1);
		ExpectThrowsContaining([&]() { (void)mgr.StartWorker("", settings); },
		                       "DuckSkein ROLE_ACTIVATION_FAILED: [ROLE_BUSY]");

		// Bounded wait expires while query is still active and preserves DRAINING.
		auto still_draining = mgr.StopWorker(true, 10);
		REQUIRE(still_draining.worker_state == WorkerServiceState::DRAINING);

		mgr.ReleaseActiveWorkerQuery();
		REQUIRE(mgr.GetWorkerStatus().worker_state == WorkerServiceState::STOPPED);

		// Restart generates a fresh worker_session_id (DSK-CLUSTER-012).
		auto restarted = mgr.StartWorker("", settings);
		REQUIRE(restarted.worker_state == WorkerServiceState::READY);
		REQUIRE(restarted.worker_session_id != started.worker_session_id);

		// drain := false cancels active queries immediately.
		mgr.AcquireActiveWorkerQuery();
		auto forced_stop = mgr.StopWorker(false, 0);
		REQUIRE(forced_stop.worker_state == WorkerServiceState::STOPPED);
		REQUIRE(forced_stop.active_query_count == 0);

		// Rebinding while clusters reference local endpoint -> NODE_ENDPOINT_ALREADY_BOUND.
		(void)mgr.CreateCluster("alpha", settings, false);
		ExpectThrowsContaining([&]() { (void)mgr.StartWorker("127.0.0.1:7409", settings); },
		                       "DuckSkein ROLE_ACTIVATION_FAILED: [NODE_ENDPOINT_ALREADY_BOUND]");
		(void)mgr.StopWorker(false, 0);
		ExpectThrowsContaining([&]() { (void)mgr.StartWorker("127.0.0.1:7409", settings); },
		                       "DuckSkein ROLE_ACTIVATION_FAILED: [NODE_ENDPOINT_ALREADY_BOUND]");
	}

	SECTION("Cluster selection 6-row truth table, availability filtering, and cache TTL") {
		// Row 1: off -> NATIVE_LOCAL regardless of cluster name or count.
		auto sel_off = mgr.SelectCluster(ExecutionMode::OFF, "missing", settings);
		REQUIRE(sel_off.selection_source == ClusterSelectionSource::NATIVE_LOCAL);
		REQUIRE(sel_off.cluster_name.empty());

		// Row 5: auto + omitted + 0 clusters -> NATIVE_LOCAL.
		auto sel_auto_0 = mgr.SelectCluster(ExecutionMode::AUTO, "", settings);
		REQUIRE(sel_auto_0.selection_source == ClusterSelectionSource::NATIVE_LOCAL);

		// Row 6: force + omitted + 0 clusters -> CLUSTER_REQUIRED.
		ExpectThrowsContaining([&]() { (void)mgr.SelectCluster(ExecutionMode::FORCE, "", settings); },
		                       "DuckSkein CLUSTER_REQUIRED:");

		// Row 2: explicit missing -> CLUSTER_NOT_FOUND.
		ExpectThrowsContaining([&]() { (void)mgr.SelectCluster(ExecutionMode::AUTO, "nope", settings); },
		                       "DuckSkein CLUSTER_NOT_FOUND:");

		// 1 cluster -> Row 3: INFERRED_UNIQUE.
		(void)mgr.CreateCluster("c1", settings, false);
		auto sel_inferred = mgr.SelectCluster(ExecutionMode::FORCE, "", settings, false);
		REQUIRE(sel_inferred.selection_source == ClusterSelectionSource::INFERRED_UNIQUE);
		REQUIRE(sel_inferred.cluster_name == "c1");
		REQUIRE(sel_inferred.available_workers.size() == 1);
		REQUIRE(sel_inferred.available_workers[0].is_local);

		// Cached UNKNOWN state after ClearHealthCache when probe_if_missing == false (DSK-CLUSTER-007).
		mgr.ClearHealthCache();
		auto unknown_rows = mgr.ListWorkers("c1", settings, /*probe_if_missing=*/false);
		REQUIRE(unknown_rows.size() == 1);
		REQUIRE(unknown_rows[0].status == WorkerAvailability::UNKNOWN);
		REQUIRE(!unknown_rows[0].has_checked_at);
		REQUIRE(!unknown_rows[0].has_active_query_count);

		// 2 clusters -> Row 4: CLUSTER_AMBIGUOUS when omitted, EXPLICIT when specified.
		(void)mgr.CreateCluster("c2", settings, false);
		ExpectThrowsContaining([&]() { (void)mgr.SelectCluster(ExecutionMode::AUTO, "", settings); },
		                       "DuckSkein CLUSTER_AMBIGUOUS:");
		ExpectThrowsContaining([&]() { (void)mgr.ListWorkers("", settings); }, "DuckSkein CLUSTER_AMBIGUOUS:");
		ExpectThrowsContaining([&]() { (void)mgr.RunClusterCheck("", settings); }, "DuckSkein CLUSTER_AMBIGUOUS:");

		auto sel_explicit = mgr.SelectCluster(ExecutionMode::AUTO, "c2", settings, true);
		REQUIRE(sel_explicit.selection_source == ClusterSelectionSource::EXPLICIT);
		REQUIRE(sel_explicit.cluster_name == "c2");

		// Stopping local worker leaves 0 available workers -> NO_AVAILABLE_WORKERS.
		(void)mgr.StopWorker(false, 0);
		mgr.SetProbeCacheTtlMs(0);
		ExpectThrowsContaining([&]() { (void)mgr.SelectCluster(ExecutionMode::AUTO, "c1", settings, true); },
		                       "DuckSkein NO_AVAILABLE_WORKERS:");
	}

	SECTION("RunClusterCheck surfaces every preflight status without mutating configuration") {
		REQUIRE(mgr.RunClusterCheck("", settings).empty());
		REQUIRE(mgr.ListWorkers("", settings).empty());

		ScopedTempDir tmp("duckskein_check_test");
		GlobalWorkerSettings tls_settings;
		tls_settings.tls_cert_path = tmp.WriteFile("c.pem", "CERT");
		tls_settings.tls_key_path = tmp.WriteFile("k.pem", "KEY");
		tls_settings.tls_ca_path = tmp.WriteFile("ca.pem", "CA");

		(void)mgr.CreateCluster("prod", tls_settings, false);

		const string local_build = mgr.GetCoreBuildId();
		const string local_profile = mgr.GetExecutionProfileId();
		std::map<string, WorkerProbeResult> fake_peers;

		auto make_healthy = [&](const string &ep) {
			WorkerProbeResult r;
			r.reachable = true;
			r.advertised_endpoint = ep;
			r.worker_session_id = "ws-remote-" + ep;
			r.protocol_version = "1";
			r.core_build_id = local_build;
			r.execution_profile_id = local_profile;
			r.active_query_count = 2;
			r.rtt_ms = 1.25;
			r.catalog_parity = true;
			r.detail = "Healthy";
			return r;
		};

		fake_peers["10.0.0.2:7400"] = make_healthy("10.0.0.2:7400");
		fake_peers["10.0.0.3:7400"] = make_healthy("10.0.0.3:7400");
		fake_peers["10.0.0.4:7400"] = make_healthy("10.0.0.4:7400");
		fake_peers["10.0.0.5:7400"] = make_healthy("10.0.0.5:7400");
		fake_peers["10.0.0.6:7400"] = make_healthy("10.0.0.6:7400");

		mgr.SetProbeFunction([&](const NormalizedEndpoint &ep, const GlobalWorkerSettings &) {
			auto it = fake_peers.find(ep.canonical);
			if (it != fake_peers.end()) {
				return it->second;
			}
			WorkerProbeResult missing;
			missing.reachable = false;
			missing.detail = "Connection refused";
			return missing;
		});

		for (const auto &ep : {"10.0.0.2:7400", "10.0.0.3:7400", "10.0.0.4:7400", "10.0.0.5:7400", "10.0.0.6:7400"}) {
			(void)mgr.AddWorker("prod", ep, tls_settings, false);
		}

		// Now mutate peer states to trigger every mismatch category in RunClusterCheck & SelectCluster.
		fake_peers["10.0.0.3:7400"].reachable = false;
		fake_peers["10.0.0.3:7400"].detail = "Timed out";
		fake_peers["10.0.0.4:7400"].advertised_endpoint = "bad-endpoint";
		fake_peers["10.0.0.5:7400"].core_build_id = "deadbeef00:other-patch";
		fake_peers["10.0.0.6:7400"].execution_profile_id = "other-profile";

		// Check with valid mTLS.
		auto check_rows = mgr.RunClusterCheck("prod", tls_settings);
		REQUIRE(check_rows.size() == 6);
		REQUIRE(check_rows[0].status == "OK");
		REQUIRE(check_rows[0].tls_mode == "MTLS");
		REQUIRE(check_rows[1].status == "OK");
		REQUIRE(check_rows[1].catalog_parity);
		REQUIRE(check_rows[2].status == "UNREACHABLE");
		REQUIRE(check_rows[3].status == "ENDPOINT_MISMATCH");
		REQUIRE(check_rows[4].status == "BUILD_MISMATCH");
		REQUIRE(check_rows[5].status == "PROFILE_MISMATCH");

		// Also test CATALOG_MISMATCH.
		fake_peers["10.0.0.2:7400"].catalog_parity = false;
		fake_peers["10.0.0.2:7400"].detail = "Missing iceberg extension";
		auto cat_rows = mgr.RunClusterCheck("prod", tls_settings);
		REQUIRE(cat_rows[1].status == "CATALOG_MISMATCH");
		REQUIRE(!cat_rows[1].catalog_parity);

		// Also test TLS_ERROR when mTLS is cleared on non-loopback cluster.
		auto tls_err_rows = mgr.RunClusterCheck("prod", settings);
		REQUIRE(tls_err_rows[0].status == "OK");
		REQUIRE(tls_err_rows[0].tls_mode == "PLAINTEXT_LOOPBACK");
		REQUIRE(tls_err_rows[1].status == "TLS_ERROR");
		REQUIRE(tls_err_rows[1].detail.find("MTLS_REQUIRED_FOR_NON_LOOPBACK") != string::npos);

		// Verify SelectCluster excludes unhealthy peers without mutating configured cluster size.
		auto sel = mgr.SelectCluster(ExecutionMode::AUTO, "prod", tls_settings, true);
		REQUIRE(sel.configured_endpoints.size() == 6);
		REQUIRE(sel.available_workers.size() == 3);
		REQUIRE(sel.excluded_workers.size() == 3);
		REQUIRE(mgr.ListClusters()[0].worker_count == 6);

		// Also verify SelectCluster excludes non-loopback peers when mTLS is unconfigured.
		auto sel_no_tls = mgr.SelectCluster(ExecutionMode::AUTO, "prod", settings, true);
		REQUIRE(sel_no_tls.available_workers.size() == 1);
		REQUIRE(sel_no_tls.excluded_workers.size() == 5);
	}
}

TEST_CASE("DuckSkein SQL public surface: 23 settings, 7 CALLs, and 6 table functions", "[duckskein][interface]") {
	// Validates DSK-IFACE-001 and DSK-IFACE-004.
	DuckSkeinTestDb env;
	auto &con = env.con;

	// Re-registering interface on the same DatabaseInstance is idempotent.
	ExtensionLoader second_loader(*env.db.instance, "duckskein");
	RegisterDuckSkeinInterface(second_loader);

	SECTION("Exact 23 settings with exact defaults in duckdb_settings()") {
		auto res = QueryOk(
		    con, "SELECT name, value, input_type FROM duckdb_settings() WHERE name LIKE 'duckskein_%' ORDER BY name");
		const std::map<string, pair<string, string>> expected = {
		    {"duckskein_background_ndv_sketch", {"true", "BOOLEAN"}},
		    {"duckskein_cluster", {"", "VARCHAR"}},
		    {"duckskein_exchange_credit_bytes", {"67108864", "UBIGINT"}},
		    {"duckskein_exchange_mode", {"direct", "VARCHAR"}},
		    {"duckskein_exchange_spool_uri", {"", "VARCHAR"}},
		    {"duckskein_execution", {"auto", "VARCHAR"}},
		    {"duckskein_insecure_plaintext", {"false", "BOOLEAN"}},
		    {"duckskein_max_query_duration", {"3600000", "UBIGINT"}},
		    {"duckskein_owner_loss_timeout", {"10000", "UBIGINT"}},
		    {"duckskein_partitions_per_worker", {"0", "UBIGINT"}},
		    {"duckskein_planning_sample_budget_ms", {"200", "UBIGINT"}},
		    {"duckskein_planning_sample_rows", {"65536", "UBIGINT"}},
		    {"duckskein_query_retries", {"1", "UBIGINT"}},
		    {"duckskein_race_delay_ms", {"1000", "UBIGINT"}},
		    {"duckskein_race_max_rows", {"50000000", "UBIGINT"}},
		    {"duckskein_race_min_rows", {"100000", "UBIGINT"}},
		    {"duckskein_recursive_assumed_rounds", {"8", "UBIGINT"}},
		    {"duckskein_recursive_cte_mode", {"auto", "VARCHAR"}},
		    {"duckskein_spool_directory", {"", "VARCHAR"}},
		    {"duckskein_tls_ca_path", {"", "VARCHAR"}},
		    {"duckskein_tls_cert_path", {"", "VARCHAR"}},
		    {"duckskein_tls_key_path", {"", "VARCHAR"}},
		    {"duckskein_worker_max_active_queries", {"0", "UBIGINT"}},
		};
		REQUIRE(res->RowCount() == 23);
		for (idx_t i = 0; i < res->RowCount(); i++) {
			const string name = Cell(*res, 0, i).ToString();
			const string val = Cell(*res, 1, i).ToString();
			const string type = Cell(*res, 2, i).ToString();
			auto it = expected.find(name);
			INFO("Setting: " << name);
			REQUIRE(it != expected.end());
			REQUIRE(val == it->second.first);
			REQUIRE(type == it->second.second);
		}
	}

	SECTION("Exact 13 registered public functions (7 CALLs + 6 table functions)") {
		auto res = QueryOk(
		    con,
		    "SELECT DISTINCT function_name FROM duckdb_functions() WHERE function_name LIKE 'duckskein_%' ORDER BY 1");
		const std::set<string> expected = {
		    "duckskein_add_worker",
		    "duckskein_cancel_query",
		    "duckskein_cluster_check",
		    "duckskein_clusters",
		    "duckskein_create_cluster",
		    "duckskein_drop_cluster",
		    "duckskein_last_write_outcome",
		    "duckskein_queries",
		    "duckskein_remove_worker",
		    "duckskein_resolve_write",
		    "duckskein_start_worker",
		    "duckskein_stop_worker",
		    "duckskein_workers",
		};
		REQUIRE(res->RowCount() == expected.size());
		std::set<string> actual;
		for (idx_t i = 0; i < res->RowCount(); i++) {
			actual.insert(Cell(*res, 0, i).ToString());
		}
		REQUIRE(actual == expected);
	}

	SECTION("Valid setting updates and strict invalid/out-of-range rejections") {
		QueryOk(con, "SET duckskein_execution = 'FORCE'");
		QueryOk(con, "SET duckskein_cluster = 'analytics'");
		QueryOk(con, "SET duckskein_max_query_duration = 120000");
		QueryOk(con, "SET duckskein_owner_loss_timeout = 5000");
		QueryOk(con, "SET duckskein_planning_sample_rows = 1024");
		QueryOk(con, "SET duckskein_planning_sample_budget_ms = 50");
		QueryOk(con, "SET duckskein_partitions_per_worker = 4");
		QueryOk(con, "SET duckskein_recursive_cte_mode = 'ROUNDS'");
		QueryOk(con, "SET duckskein_recursive_assumed_rounds = 16");
		QueryOk(con, "SET duckskein_exchange_credit_bytes = 2097152");
		QueryOk(con, "SET duckskein_exchange_spool_uri = 's3://bucket/prefix'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");
		QueryOk(con, "SET duckskein_race_delay_ms = 250");
		QueryOk(con, "SET duckskein_race_max_rows = 80000000");
		QueryOk(con, "SET duckskein_race_min_rows = 200000");
		QueryOk(con, "SET duckskein_query_retries = 2");
		QueryOk(con, "SET duckskein_background_ndv_sketch = false");
		QueryOk(con, "SET duckskein_worker_max_active_queries = 8");
		QueryOk(con, "SET duckskein_spool_directory = '/tmp/duckskein_spool'");
		QueryOk(con, "SET duckskein_tls_cert_path = '/tmp/cert.pem'");
		QueryOk(con, "SET duckskein_tls_key_path = '/tmp/key.pem'");
		QueryOk(con, "SET duckskein_tls_ca_path = '/tmp/ca.pem'");
		QueryOk(con, "SET duckskein_insecure_plaintext = true");

		const auto frozen = ReadFrozenQuerySettings(*con.context);
		REQUIRE(frozen.execution == ExecutionMode::FORCE);
		REQUIRE(frozen.cluster == "analytics");
		REQUIRE(frozen.max_query_duration_ms == 120000);
		REQUIRE(frozen.owner_loss_timeout_ms == 5000);
		REQUIRE(frozen.planning_sample_rows == 1024);
		REQUIRE(frozen.planning_sample_budget_ms == 50);
		REQUIRE(frozen.partitions_per_worker == 4);
		REQUIRE(frozen.recursive_cte_mode == RecursiveCTEMode::ROUNDS);
		REQUIRE(frozen.recursive_assumed_rounds == 16);
		REQUIRE(frozen.exchange_credit_bytes == 2097152);
		REQUIRE(frozen.exchange_mode == ExchangeTransportMode::OBJECT_STORE);
		REQUIRE(frozen.exchange_spool_uri == "s3://bucket/prefix");
		REQUIRE(frozen.race_delay_ms == 250);
		REQUIRE(frozen.race_min_rows == 200000);
		REQUIRE(frozen.race_max_rows == 80000000);
		REQUIRE(frozen.query_retries == 2);
		REQUIRE(!frozen.background_ndv_sketch);
		REQUIRE_NOTHROW(frozen.Validate());

		const auto worker_cfg = ReadGlobalWorkerSettings(*con.context);
		REQUIRE(worker_cfg.worker_max_active_queries == 8);
		REQUIRE(worker_cfg.spool_directory == "/tmp/duckskein_spool");
		REQUIRE(worker_cfg.tls_cert_path == "/tmp/cert.pem");
		REQUIRE(worker_cfg.tls_key_path == "/tmp/key.pem");
		REQUIRE(worker_cfg.tls_ca_path == "/tmp/ca.pem");
		REQUIRE(worker_cfg.insecure_plaintext);

		// Clearing spool URI while exchange_mode = 'object_store' must fail.
		QueryExpectError(con, "SET duckskein_exchange_spool_uri = ''",
		                 "DuckSkein INVALID_ARGUMENT: [MISSING_EXCHANGE_SPOOL_URI]");
		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");
		QueryOk(con, "SET duckskein_exchange_spool_uri = ''");

		// Enabling object_store without spool URI must fail.
		QueryExpectError(con, "SET duckskein_exchange_mode = 'object_store'",
		                 "DuckSkein INVALID_ARGUMENT: [MISSING_EXCHANGE_SPOOL_URI]");

		// All other invalid/out-of-range/NULL values must fail with DuckSkein INVALID_ARGUMENT.
		QueryExpectError(con, "SET duckskein_execution = 'invalid'", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_execution = NULL", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_cluster = NULL", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_max_query_duration = 0", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_max_query_duration = NULL", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_owner_loss_timeout = 2999", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_recursive_cte_mode = 'invalid'", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_recursive_assumed_rounds = 0", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_recursive_assumed_rounds = 10001", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_exchange_credit_bytes = 1048575", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_exchange_credit_bytes = 1073741825", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_exchange_mode = 'grpc'", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_race_min_rows = 90000000", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_race_max_rows = 100000", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_tls_cert_path = '   '", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_tls_cert_path = NULL", "DuckSkein INVALID_ARGUMENT:");
		QueryExpectError(con, "SET duckskein_insecure_plaintext = NULL", "DuckSkein INVALID_ARGUMENT:");
	}
}

TEST_CASE("DuckSkein SQL CALL procedures, table functions, and DatabaseInstance isolation",
          "[duckskein][interface][cluster]") {
	// Validates DSK-IFACE-005 and DSK-CLUSTER-001..017 via SQL.
	DuckSkeinTestDb env;
	auto &con = env.con;
	auto state = env.State();

	// Empty state immediately after load (DSK-CLUSTER-001).
	REQUIRE(QueryOk(con, "SELECT * FROM duckskein_clusters()")->RowCount() == 0);
	REQUIRE(QueryOk(con, "SELECT * FROM duckskein_workers()")->RowCount() == 0);
	REQUIRE(QueryOk(con, "SELECT * FROM duckskein_cluster_check()")->RowCount() == 0);
	REQUIRE(QueryOk(con, "SELECT * FROM duckskein_queries()")->RowCount() == 0);
	REQUIRE(QueryOk(con, "SELECT * FROM duckskein_last_write_outcome()")->RowCount() == 0);

	// Non-loopback start fails without mTLS (DSK-CLUSTER-017).
	QueryExpectError(con, "CALL duckskein_start_worker(endpoint := '10.0.0.1:7400')",
	                 "DuckSkein ROLE_ACTIVATION_FAILED: [MTLS_REQUIRED_FOR_NON_LOOPBACK]");

	// Loopback start succeeds with plaintext.
	auto start_res = QueryOk(con, "CALL duckskein_start_worker()");
	REQUIRE(start_res->RowCount() == 1);
	REQUIRE(Cell(*start_res, 0, 0).ToString() == "READY");
	REQUIRE(Cell(*start_res, 1, 0).ToString() == "127.0.0.1:7400");
	REQUIRE(Cell(*start_res, 2, 0).GetValue<uint64_t>() == 0);

	// Create cluster and verify duplicate / blank name errors.
	auto create_res = QueryOk(con, "CALL duckskein_create_cluster('analytics')");
	REQUIRE(create_res->RowCount() == 1);
	REQUIRE(Cell(*create_res, 0, 0).ToString() == "analytics");
	REQUIRE(Cell(*create_res, 1, 0).ToString() == "127.0.0.1:7400");
	REQUIRE(Cell(*create_res, 2, 0).GetValue<uint64_t>() == 1);
	REQUIRE(Cell(*create_res, 3, 0).ToString() == "CREATE_CLUSTER");

	QueryExpectError(con, "CALL duckskein_create_cluster('ANALYTICS')", "DuckSkein CLUSTER_ALREADY_EXISTS:");
	QueryExpectError(con, "CALL duckskein_create_cluster('   ')", "DuckSkein INVALID_ARGUMENT:");

	// Install simulated remote peers.
	const string build_id = state->GetClusterManager().GetCoreBuildId();
	const string profile_id = state->GetClusterManager().GetExecutionProfileId();
	state->GetClusterManager().SetProbeFunction(
	    [&](const NormalizedEndpoint &ep, const GlobalWorkerSettings &) -> WorkerProbeResult {
		    WorkerProbeResult r;
		    if (ep.canonical == "10.0.0.2:7400") {
			    r.reachable = true;
			    r.advertised_endpoint = "10.0.0.2:7400";
			    r.worker_session_id = "ws-remote-2";
			    r.protocol_version = "1";
			    r.core_build_id = build_id;
			    r.execution_profile_id = profile_id;
			    r.active_query_count = 3;
			    r.rtt_ms = 0.8;
			    r.catalog_parity = true;
			    r.detail = "Ready";
		    } else if (ep.canonical == "10.0.0.3:7400") {
			    r.reachable = true;
			    r.advertised_endpoint = "10.0.0.99:7400";
			    r.core_build_id = build_id;
			    r.execution_profile_id = profile_id;
		    } else if (ep.canonical == "10.0.0.4:7400") {
			    r.reachable = true;
			    r.advertised_endpoint = "10.0.0.4:7400";
			    r.core_build_id = build_id;
			    r.execution_profile_id = "mismatched-profile";
		    } else {
			    r.reachable = false;
			    r.detail = "Connection refused";
		    }
		    return r;
	    });

	// Outbound add to non-loopback fails without mTLS.
	QueryExpectError(con, "CALL duckskein_add_worker('analytics', '10.0.0.2:7400')",
	                 "DuckSkein WORKER_UNAVAILABLE: [MTLS_REQUIRED_FOR_NON_LOOPBACK]");

	// Configure valid mTLS files and add healthy remote worker.
	ScopedTempDir tmp("duckskein_sql_tls");
	const string cert_p = tmp.WriteFile("cert.pem", "CERT");
	const string key_p = tmp.WriteFile("key.pem", "KEY");
	const string ca_p = tmp.WriteFile("ca.pem", "CA");
	QueryOk(con, "SET duckskein_tls_cert_path = '" + cert_p + "'");
	QueryOk(con, "SET duckskein_tls_key_path = '" + key_p + "'");
	QueryOk(con, "SET duckskein_tls_ca_path = '" + ca_p + "'");

	auto add_res = QueryOk(con, "CALL duckskein_add_worker('analytics', '10.0.0.2:7400')");
	REQUIRE(Cell(*add_res, 2, 0).GetValue<uint64_t>() == 2);
	REQUIRE(Cell(*add_res, 3, 0).ToString() == "ADD_WORKER");

	// Duplicate detection across normalized IPv4-mapped IPv6 form (DSK-CLUSTER-015).
	QueryExpectError(con, "CALL duckskein_add_worker('analytics', '[::ffff:10.0.0.2]:7400')",
	                 "DuckSkein WORKER_ALREADY_EXISTS:");
	QueryExpectError(con, "CALL duckskein_add_worker('missing', '10.0.0.2:7400')", "DuckSkein CLUSTER_NOT_FOUND:");
	QueryExpectError(con, "CALL duckskein_add_worker('analytics', '10.0.0.9:7400')", "DuckSkein WORKER_UNAVAILABLE:");
	QueryExpectError(con, "CALL duckskein_add_worker('analytics', '10.0.0.3:7400')",
	                 "DuckSkein WORKER_UNAVAILABLE: [ENDPOINT_MISMATCH]");
	QueryExpectError(con, "CALL duckskein_add_worker('analytics', '10.0.0.4:7400')",
	                 "DuckSkein EXECUTION_PROFILE_MISMATCH:");

	// Table functions inspect clusters, workers, and live preflight checks.
	auto clusters_res = QueryOk(con, "SELECT * FROM duckskein_clusters()");
	REQUIRE(clusters_res->RowCount() == 1);
	REQUIRE(Cell(*clusters_res, 0, 0).ToString() == "analytics");
	REQUIRE(Cell(*clusters_res, 1, 0).GetValue<uint64_t>() == 2);
	REQUIRE(Cell(*clusters_res, 2, 0).ToString() == "127.0.0.1:7400");

	QueryOk(con, "SET duckskein_cluster = 'analytics'");
	auto workers_res = QueryOk(con, "SELECT * FROM duckskein_workers()");
	REQUIRE(workers_res->RowCount() == 2);
	REQUIRE(Cell(*workers_res, 1, 0).ToString() == "127.0.0.1:7400");
	REQUIRE(Cell(*workers_res, 2, 0).GetValue<bool>());
	REQUIRE(Cell(*workers_res, 3, 0).ToString() == "AVAILABLE");
	REQUIRE(Cell(*workers_res, 1, 1).ToString() == "10.0.0.2:7400");
	REQUIRE(!Cell(*workers_res, 2, 1).GetValue<bool>());
	REQUIRE(Cell(*workers_res, 3, 1).ToString() == "AVAILABLE");
	REQUIRE(Cell(*workers_res, 7, 1).GetValue<uint64_t>() == 3);

	auto check_res = QueryOk(con, "SELECT * FROM duckskein_cluster_check('analytics')");
	REQUIRE(check_res->RowCount() == 2);
	REQUIRE(check_res->ColumnCount() == 9);
	REQUIRE(Cell(*check_res, 2, 0).ToString() == "OK");
	REQUIRE(Cell(*check_res, 5, 0).ToString() == "MTLS");
	REQUIRE(Cell(*check_res, 2, 1).ToString() == "OK");
	REQUIRE(Cell(*check_res, 5, 1).ToString() == "MTLS");
	REQUIRE(Cell(*check_res, 7, 1).GetValue<bool>());

	// Explicit transaction rejections for all cluster/service mutation CALLs (each in a fresh tx since DuckDB
	// transitions an explicit transaction to aborted state after any statement error).
	const vector<string> tx_forbidden_calls = {
	    "CALL duckskein_start_worker()",
	    "CALL duckskein_stop_worker()",
	    "CALL duckskein_create_cluster('tx_c')",
	    "CALL duckskein_add_worker('analytics', '10.0.0.8:7400')",
	    "CALL duckskein_remove_worker('analytics', '10.0.0.2:7400')",
	    "CALL duckskein_drop_cluster('analytics')",
	};
	for (const auto &stmt : tx_forbidden_calls) {
		QueryOk(con, "BEGIN TRANSACTION");
		QueryExpectError(con, stmt, "DuckSkein INVALID_ARGUMENT:");
		QueryOk(con, "ROLLBACK");
	}

	// NULL argument validation on CALLs and table functions.
	QueryExpectError(con, "CALL duckskein_start_worker(endpoint := NULL)", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "CALL duckskein_stop_worker(drain := NULL)", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "CALL duckskein_stop_worker(wait_ms := NULL)", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "CALL duckskein_create_cluster(NULL)", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "SELECT * FROM duckskein_workers(NULL)", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "SELECT * FROM duckskein_cluster_check(NULL)", "DuckSkein INVALID_ARGUMENT:");

	// Remove worker error cases and happy path.
	QueryExpectError(con, "CALL duckskein_remove_worker('analytics', '127.0.0.1:7400')",
	                 "DuckSkein LOCAL_WORKER_REQUIRED:");
	QueryExpectError(con, "CALL duckskein_remove_worker('analytics', '10.0.0.99:7400')", "DuckSkein WORKER_NOT_FOUND:");
	QueryExpectError(con, "CALL duckskein_remove_worker('missing', '10.0.0.2:7400')", "DuckSkein CLUSTER_NOT_FOUND:");
	auto rm_res = QueryOk(con, "CALL duckskein_remove_worker('analytics', '10.0.0.2:7400')");
	REQUIRE(Cell(*rm_res, 2, 0).GetValue<uint64_t>() == 1);
	REQUIRE(Cell(*rm_res, 3, 0).ToString() == "REMOVE_WORKER");

	// Drop cluster does not stop local Worker.
	QueryExpectError(con, "CALL duckskein_drop_cluster('missing')", "DuckSkein CLUSTER_NOT_FOUND:");
	auto drop_res = QueryOk(con, "CALL duckskein_drop_cluster('analytics')");
	REQUIRE(Cell(*drop_res, 0, 0).ToString() == "analytics");
	REQUIRE(Cell(*drop_res, 1, 0).IsNull());
	REQUIRE(Cell(*drop_res, 2, 0).GetValue<uint64_t>() == 0);
	REQUIRE(Cell(*drop_res, 3, 0).ToString() == "DROP_CLUSTER");
	REQUIRE(state->GetClusterManager().GetWorkerStatus().worker_state == WorkerServiceState::READY);

	auto stop_res = QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 0)");
	REQUIRE(Cell(*stop_res, 0, 0).ToString() == "STOPPED");

	// Query tracking & cancellation (DSK-IFACE-005).
	ExpectThrowsContaining([&]() { state->RegisterQuery(QueryRegistryEntry {}); }, "DuckSkein INVALID_ARGUMENT:");
	bool cancel_fired = false;
	QueryRegistryEntry coord_q;
	coord_q.query_id = "q-coord-1";
	coord_q.role = "COORDINATOR";
	coord_q.has_connection_id = true;
	coord_q.connection_id = 42;
	coord_q.decision = "REMOTE";
	coord_q.cluster_name = "analytics";
	coord_q.worker_positions = "0,1";
	coord_q.state = "RUNNING";
	coord_q.started_at = Timestamp::GetCurrentTimestamp();
	coord_q.deadline = Timestamp::FromEpochMs(Timestamp::GetCurrentTimestamp().value / 1000 + 60000);
	coord_q.bytes_exchanged = 4096;
	coord_q.tasks_live = 4;
	coord_q.cancel_callback = [&]() {
		cancel_fired = true;
	};
	state->RegisterQuery(coord_q);

	QueryRegistryEntry worker_q;
	worker_q.query_id = "q-worker-2";
	worker_q.role = "WORKER";
	worker_q.has_connection_id = false;
	worker_q.decision = "REMOTE";
	worker_q.cluster_name = "";
	worker_q.worker_positions = "1";
	worker_q.state = "RUNNING";
	worker_q.started_at = Timestamp::GetCurrentTimestamp();
	worker_q.deadline = coord_q.deadline;
	worker_q.bytes_exchanged = 1024;
	worker_q.tasks_live = 2;
	state->RegisterQuery(worker_q);

	state->UpdateQuery("q-coord-1", 8192, 3, "RUNNING", "transient warning");
	state->UpdateQuery("q-nonexistent", 0, 0, "RUNNING");

	auto q_res = QueryOk(con, "SELECT * FROM duckskein_queries()");
	REQUIRE(q_res->RowCount() == 2);
	REQUIRE(q_res->ColumnCount() == 12);
	REQUIRE(Cell(*q_res, 0, 0).ToString() == "q-coord-1");
	REQUIRE(Cell(*q_res, 2, 0).GetValue<uint64_t>() == 42);
	REQUIRE(Cell(*q_res, 9, 0).GetValue<uint64_t>() == 8192);
	REQUIRE(Cell(*q_res, 11, 0).ToString() == "transient warning");
	REQUIRE(Cell(*q_res, 0, 1).ToString() == "q-worker-2");
	REQUIRE(Cell(*q_res, 2, 1).IsNull());
	REQUIRE(Cell(*q_res, 4, 1).IsNull());
	REQUIRE(Cell(*q_res, 11, 1).IsNull());

	auto cancel_res = QueryOk(con, "CALL duckskein_cancel_query('q-coord-1')");
	REQUIRE(cancel_fired);
	REQUIRE(Cell(*cancel_res, 0, 0).ToString() == "q-coord-1");
	REQUIRE(Cell(*cancel_res, 1, 0).GetValue<bool>());

	state->UnregisterQuery("q-coord-1");
	QueryExpectError(con, "CALL duckskein_cancel_query('q-coord-1')", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "CALL duckskein_cancel_query('')", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con, "CALL duckskein_cancel_query(NULL)", "DuckSkein INVALID_ARGUMENT:");

	// Write outcome tracking and cross-connection resolution.
	ExpectThrowsContaining([&]() { state->RecordWriteOutcome(*con.context, WriteOutcomeRow {}); },
	                       "DuckSkein INVALID_ARGUMENT:");
	state->RecordWriteOutcome(*con.context, {"wr-001", "warehouse.main.orders", "COMMITTED", true, ""});

	auto last_w = QueryOk(con, "SELECT * FROM duckskein_last_write_outcome()");
	REQUIRE(last_w->RowCount() == 1);
	REQUIRE(Cell(*last_w, 0, 0).ToString() == "wr-001");
	REQUIRE(Cell(*last_w, 1, 0).ToString() == "warehouse.main.orders");
	REQUIRE(Cell(*last_w, 2, 0).ToString() == "COMMITTED");
	REQUIRE(Cell(*last_w, 3, 0).GetValue<bool>());
	REQUIRE(Cell(*last_w, 4, 0).IsNull());

	Connection con2(env.db);
	REQUIRE(QueryOk(con2, "SELECT * FROM duckskein_last_write_outcome()")->RowCount() == 0);
	auto resolved_local = QueryOk(con2, "SELECT * FROM duckskein_resolve_write('wr-001')");
	REQUIRE(resolved_local->RowCount() == 1);
	REQUIRE(Cell(*resolved_local, 2, 0).ToString() == "COMMITTED");

	state->SetWriteResolver([](const string &id, WriteOutcomeRow &out) {
		if (id == "wr-provider-unknown") {
			out = {id, "lake.t", "UNKNOWN", false, "Provider temporarily unreachable"};
			return true;
		}
		return false;
	});
	auto resolved_prov = QueryOk(con2, "SELECT * FROM duckskein_resolve_write('wr-provider-unknown')");
	REQUIRE(Cell(*resolved_prov, 2, 0).ToString() == "UNKNOWN");
	REQUIRE(!Cell(*resolved_prov, 3, 0).GetValue<bool>());
	REQUIRE(Cell(*resolved_prov, 4, 0).ToString() == "Provider temporarily unreachable");

	QueryExpectError(con2, "SELECT * FROM duckskein_resolve_write('wr-missing')", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con2, "SELECT * FROM duckskein_resolve_write('')", "DuckSkein INVALID_ARGUMENT:");
	QueryExpectError(con2, "SELECT * FROM duckskein_resolve_write(NULL)", "DuckSkein INVALID_ARGUMENT:");

	// Clear dummy placeholder TLS paths from the earlier mock-probe check before starting a real loopback listener.
	QueryOk(env.con, "SET duckskein_tls_cert_path = ''");
	QueryOk(env.con, "SET duckskein_tls_key_path = ''");
	QueryOk(env.con, "SET duckskein_tls_ca_path = ''");

	// Two DuckDB instances must remain completely isolated.
	DuckSkeinTestDb env2;
	(void)QueryOk(env.con, "CALL duckskein_create_cluster('only_in_db1')");
	REQUIRE(QueryOk(env2.con, "SELECT * FROM duckskein_clusters()")->RowCount() == 0);
	REQUIRE(QueryOk(env2.con, "SELECT * FROM duckskein_queries()")->RowCount() == 0);
}

TEST_CASE("DuckSkein EXPLAIN formats, EXPLAIN ANALYZE overlay, and built-in EXPLAIN parity",
          "[duckskein][interface][explain]") {
	// Validates DSK-IFACE-002, DSK-IFACE-003, and DSK-IFACE-010.
	SECTION("Built-in EXPLAIN formats remain byte-identical with DuckSkein registered") {
		DuckDB baseline_db(nullptr);
		Connection baseline_con(baseline_db);
		DuckSkeinTestDb dsk;

		const string setup = "CREATE TABLE t AS SELECT i, i % 4 AS g, i * 2 AS v FROM range(40) r(i)";
		QueryOk(baseline_con, setup);
		QueryOk(dsk.con, setup);

		for (const string &sql :
		     {"EXPLAIN SELECT g, sum(v) FROM t GROUP BY g", "EXPLAIN (FORMAT text) SELECT count(*) FROM t",
		      "EXPLAIN (FORMAT json) SELECT i, v FROM t WHERE i < 10 ORDER BY i"}) {
			auto b = QueryOk(baseline_con, sql);
			auto d = QueryOk(dsk.con, sql);
			REQUIRE(b->RowCount() == d->RowCount());
			for (idx_t r = 0; r < b->RowCount(); r++) {
				REQUIRE(Cell(*b, 0, r).ToString() == Cell(*d, 0, r).ToString());
				REQUIRE(Cell(*b, 1, r).ToString() == Cell(*d, 1, r).ToString());
			}
		}
	}

	SECTION("Static EXPLAIN, EXPLAIN ANALYZE, continuous profiling guard, and local operators") {
		DuckSkeinTestDb dsk;
		auto &con = dsk.con;

		// Continuous profiling with DuckSkein formats is rejected (design doc 12 section 8.3).
		QueryExpectError(con, "SET enable_profiling = 'duckskein'",
		                 "DuckSkein INVALID_ARGUMENT: [CONTINUOUS_PROFILING_UNSUPPORTED]");
		QueryExpectError(con, "SET enable_profiling = 'duckskein_json'",
		                 "DuckSkein INVALID_ARGUMENT: [CONTINUOUS_PROFILING_UNSUPPORTED]");

		QueryOk(con, "CREATE TABLE items (id INTEGER, grp VARCHAR, val INTEGER)");
		QueryOk(con, "INSERT INTO items SELECT i, 'g_' || (i % 5), i * 10 FROM range(50) r(i)");

		// 0 clusters -> decision_reason = NO_CLUSTER_CONFIGURED.
		auto ex_json = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT grp, sum(val) FROM items GROUP BY grp");
		REQUIRE(ex_json->RowCount() == 1);
		REQUIRE(Cell(*ex_json, 0, 0).ToString() == "physical_plan");
		const string json_payload = Cell(*ex_json, 1, 0).ToString();

		JSONParseError err;
		auto doc = JSONDocument::TryParse(json_payload.data(), json_payload.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(doc != nullptr);
		auto root = doc->GetRoot();
		REQUIRE(root.IsObject());
		REQUIRE(CountTopLevelJsonFields(root) <= 40);
		REQUIRE(root.GetMember("schema_version").GetUnsignedInteger() == 1);
		REQUIRE(root.GetMember("decision").GetString() == "LOCAL");
		REQUIRE(root.GetMember("decision_reason").GetString() == "NO_CLUSTER_CONFIGURED");
		REQUIRE(root.GetMember("plan").GetMember("sample_rows").GetUnsignedInteger() == 0);
		REQUIRE(IsLowerHex64(root.GetMember("snapshot_digest").GetString()));
		REQUIRE(!root.GetMember("cluster").IsValid());

		// Static EXPLAIN text format (sum(val) avoids count(*) metadata folding so UNGROUPED_AGGREGATE is present).
		auto ex_text = QueryOk(con, "EXPLAIN (FORMAT duckskein) SELECT sum(val) FROM items");
		REQUIRE(ex_text->RowCount() == 1);
		REQUIRE(Cell(*ex_text, 0, 0).ToString() == "physical_plan");
		const string text_payload = Cell(*ex_text, 1, 0).ToString();
		REQUIRE(text_payload.find("DuckSkein Plan") != string::npos);
		REQUIRE(text_payload.find("UNGROUPED") != string::npos);

		// Perfect hash group by and static EXPLAIN of INSERT (zero write side effects!).
		auto ex_ph = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT id % 4 AS k, sum(val) FROM items GROUP BY k");
		REQUIRE(ex_ph->RowCount() == 1);
		auto ex_ins = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) INSERT INTO items VALUES (999, 'x', 1)");
		REQUIRE(ex_ins->RowCount() == 1);
		auto ins_cnt = QueryOk(con, "SELECT count(*) FROM items WHERE id = 999");
		REQUIRE(Cell(*ins_cnt, 0, 0).GetValue<int64_t>() == 0);
		const string ins_json = Cell(*ex_ins, 1, 0).ToString();
		auto ins_doc = JSONDocument::TryParse(ins_json.data(), ins_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(ins_doc->GetRoot().GetMember("write_target").GetMember("commit_mode").GetString() ==
		        "NATIVE_LOCAL_COMMIT");

		// Cluster configured -> cluster projection appears in static EXPLAIN.
		QueryOk(con, "CALL duckskein_create_cluster('local_c')");
		auto ex_with_c = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT count(*) FROM items");
		const string with_c_json = Cell(*ex_with_c, 1, 0).ToString();
		auto with_c_doc = JSONDocument::TryParse(with_c_json.data(), with_c_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(with_c_doc->GetRoot().GetMember("cluster").GetMember("name").GetString() == "local_c");
		REQUIRE(with_c_doc->GetRoot().GetMember("cluster").GetMember("available_worker_count").GetUnsignedInteger() ==
		        1);

		// Stopping the local worker leaves it excluded in the static EXPLAIN cluster projection.
		QueryOk(con, "CALL duckskein_stop_worker()");
		auto ex_excl = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT count(*) FROM items");
		const string excl_json = Cell(*ex_excl, 1, 0).ToString();
		auto excl_doc = JSONDocument::TryParse(excl_json.data(), excl_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(excl_doc->GetRoot().GetMember("cluster").GetMember("available_worker_count").GetUnsignedInteger() == 0);
		QueryOk(con, "CALL duckskein_start_worker()");

		// execution = 'off' -> decision_reason = EXECUTION_OFF and no fabricated cluster object.
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto ex_off = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT 1");
		const string off_json = Cell(*ex_off, 1, 0).ToString();
		auto off_doc = JSONDocument::TryParse(off_json.data(), off_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(off_doc->GetRoot().GetMember("decision_reason").GetString() == "EXECUTION_OFF");
		REQUIRE(!off_doc->GetRoot().GetMember("cluster").IsValid());

		// disabled_optimizers = 'join_order' -> OPTIMIZER_DISABLED_BY_SESSION.
		QueryOk(con, "SET duckskein_execution = 'auto'");
		QueryOk(con, "SET disabled_optimizers = 'join_order'");
		auto ex_dis = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT 1");
		const string dis_json = Cell(*ex_dis, 1, 0).ToString();
		auto dis_doc = JSONDocument::TryParse(dis_json.data(), dis_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(dis_doc->GetRoot().GetMember("decision_reason").GetString() == "OPTIMIZER_DISABLED_BY_SESSION");
		QueryOk(con, "RESET disabled_optimizers");

		// EXPLAIN ANALYZE in both duckskein_json and duckskein text formats.
		auto an_json =
		    QueryOk(con, "EXPLAIN (ANALYZE, FORMAT duckskein_json) SELECT grp, sum(val) FROM items GROUP BY grp");
		REQUIRE(an_json->RowCount() == 1);
		REQUIRE(Cell(*an_json, 0, 0).ToString() == "analyzed_plan");
		const string an_payload = Cell(*an_json, 1, 0).ToString();
		auto an_doc = JSONDocument::TryParse(an_payload.data(), an_payload.size(), err);
		REQUIRE(!err.HasError());
		auto an_root = an_doc->GetRoot();
		REQUIRE(CountTopLevelJsonFields(an_root) <= 40);
		REQUIRE(an_root.GetMember("overlay_kind").GetString() == "ANALYZE_SUCCESS");
		REQUIRE(!an_root.GetMember("runtime_replan").GetBoolean());
		REQUIRE(an_root.GetMember("terminal_class").GetString() == "SUCCEEDED");
		REQUIRE(IsLowerHex64(an_root.GetMember("snapshot_digest").GetString()));
		REQUIRE(IsLowerHex64(an_root.GetMember("overlay_digest").GetString()));

		auto an_text = QueryOk(con, "EXPLAIN (ANALYZE, FORMAT duckskein) SELECT count(*) FROM items");
		REQUIRE(an_text->RowCount() == 1);
		REQUIRE(Cell(*an_text, 0, 0).ToString() == "analyzed_plan");
		REQUIRE(Cell(*an_text, 1, 0).ToString().find("Runtime Profile Overlay") != string::npos);

		// Pluggable explain snapshot hook on DuckSkeinDatabaseState.
		bool hook_called = false;
		dsk.State()->SetExplainSnapshotHook(
		    [&](ClientContext &, const PhysicalPlanFinalizedInfo &, DuckSkeinExplainSnapshot &snap) {
			    hook_called = true;
			    snap.provisional = true;
		    });
		auto hook_res = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT 42");
		REQUIRE(hook_called);
		const string hook_json = Cell(*hook_res, 1, 0).ToString();
		auto hook_doc = JSONDocument::TryParse(hook_json.data(), hook_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(hook_doc->GetRoot().GetMember("provisional").GetBoolean());

		// Guard rails when renderer is invoked directly without a sealed EXPLAIN snapshot.
		Connection fresh_con(dsk.db);
		DuckSkeinExplainRenderer direct_renderer(*fresh_con.context, DuckSkeinExplainFormat::JSON);
		StringTreeRenderer sink;
		RenderTree dummy_tree(1, 1);
		ExpectThrowsContaining([&]() { direct_renderer.ToStreamInternal(dummy_tree, sink); },
		                       "DuckSkein INVALID_ARGUMENT: [MISSING_EXPLAIN_SNAPSHOT]");
		ExpectThrowsContaining([&]() { direct_renderer.RenderProfiler(QueryProfiler::Get(*fresh_con.context), sink); },
		                       "DuckSkein INVALID_ARGUMENT: [CONTINUOUS_PROFILING_UNSUPPORTED]");
	}

	SECTION("Full distributed snapshot and runtime overlay rendering, escaping, and cross-references") {
		DuckSkeinExplainSnapshot snap;
		snap.schema_version = 1;
		snap.query_semantic_fingerprint = ComputeSha256Hex("TEST", "semantic");
		snap.decision = "HYBRID";
		snap.decision_reason = "COST_WINNER";
		snap.provisional = true;
		snap.compute_build = {"8d78114e90", "patchset-12"};
		snap.execution_profile_id = "profile-abc";
		snap.has_cluster = true;
		snap.cluster = {"analytics", 4, 3, {"10.0.0.4:7400:UNREACHABLE"}};
		snap.frozen_environment_digest = ComputeSha256Hex("TEST", "env");
		snap.plan = {"GREEDY", 2, 16, 4096, 12};

		ReadViewExplainInfo rv1;
		rv1.source = "warehouse.main.\"orders\"";
		rv1.read_view_version = "snap-100";
		rv1.schema_fingerprint = "schema-fp-1";
		rv1.source_placement = "WORKER_NATIVE";
		rv1.storage_layout = {"BUCKET(customer_id, 16)", true, "CO_LOCATED"};
		rv1.has_scan = true;
		rv1.scan.has_split_count = true;
		rv1.scan.split_count = 32;
		rv1.scan.split_assignment_mode = "BYTES_BIN_PACK";
		rv1.scan.assignment_by_position = {{0, 16, 1048576}, {1, 16, 1048576}};
		rv1.statistics_source = "ANALYZE_CATALOG";
		rv1.statistics_confidence = "HIGH";
		rv1.has_statistics_read_view_match = true;
		rv1.statistics_read_view_match = true;
		rv1.has_sampled_rows = true;
		rv1.sampled_rows = 4096;
		snap.read_views.push_back(rv1);

		ReadViewExplainInfo rv2;
		rv2.source = "local_dim\t\\path\b\f\r\n\x01";
		rv2.source_placement = "COORDINATOR_ONLY";
		rv2.storage_layout = {"UNKNOWN", false, "UNSPECIFIED"};
		rv2.has_scan = false;
		snap.read_views.push_back(rv2);

		FragmentExplainInfo f0;
		f0.fragment_id = "frag_0";
		f0.placement = "COORDINATOR";
		f0.physical_root_id = "HASH_GROUP_BY_0";
		f0.physical_outline = "HASH_GROUP_BY\n  EXCHANGE_SOURCE";
		f0.has_aggregate = true;
		f0.aggregate = {"HASH", "STATE_PARTIAL_FINAL", "sum_state", 8192, "LOW_NDV"};
		f0.estimated_rows = 1000;
		f0.estimated_bytes = 64000;
		snap.fragments.push_back(f0);

		FragmentExplainInfo f1;
		f1.fragment_id = "frag_1";
		f1.placement = "WORKER_POSITION(0..1)";
		f1.has_cohort_width = true;
		f1.cohort_width = 2;
		f1.physical_root_id = "EXCHANGE_SINK_1";
		f1.physical_outline = "EXCHANGE_SINK\n  TABLE_SCAN";
		f1.estimated_rows = 100000;
		f1.estimated_bytes = 8000000;
		snap.fragments.push_back(f1);

		FragmentExplainInfo f2;
		f2.fragment_id = "frag_2";
		f2.placement = "WORKER_POSITION(0..1)";
		f2.has_cohort_width = true;
		f2.cohort_width = 2;
		f2.physical_root_id = "HASH_JOIN_2";
		f2.physical_outline = "HASH_JOIN";
		snap.fragments.push_back(f2);

		snap.worker_positions.push_back({0, "10.0.0.2:7400", {"frag_1", "frag_2"}, "ppd-0", "epgd-0"});
		snap.worker_positions.push_back({1, "10.0.0.3:7400", {"frag_1", "frag_2"}, "ppd-1", "epgd-1"});

		snap.exchanges.push_back(
		    {"xchg_0", "frag_1", "frag_2", "HASH(customer_id)", 8, "DIRECT_STREAM", "", false, 4096000, {0.25, false}});
		snap.exchanges.push_back({"xchg_1",
		                          "frag_2",
		                          "frag_0",
		                          "GATHER",
		                          1,
		                          "SHARED_SPOOL",
		                          "single-point merge",
		                          true,
		                          64000,
		                          {std::numeric_limits<double>::quiet_NaN(), true}});

		snap.global_order.push_back({"ORDER_BY_0", "MERGE_GATHER", 1000, "SMALL_TOP_N"});
		snap.correlated_subqueries.push_back({"subq_0", "DELIM_JOIN", "BROADCAST", "HASH"});
		snap.has_recursive_statement = true;
		snap.recursive_statement = {"RECURSIVE_ROUNDS", 8, "UNION", "seed_0", "round_0", "final_0"};
		snap.filters.push_back({"flt_0", "MIN_MAX_BLOOM", "frag_2", "PROBE", {{"frag_1", "WAIT_UP_TO"}}});
		snap.candidates.push_back({"HYBRID", 120.0, 0.1, ""});
		snap.candidates.push_back({"LOCAL", 950.5, 0.0, "DOMINATED"});
		snap.has_write_target = true;
		snap.write_target = {"warehouse.main.summary", "WORKER_POSITION(0..1)", "PARQUET_PARTITIONED",
		                     "PROVIDER_ATOMIC_COMMIT_WITH_RECEIPT"};

		SealExplainSnapshot(snap);
		REQUIRE(IsLowerHex64(snap.snapshot_digest));

		DuckSkeinRuntimeProfileOverlay overlay;
		overlay.overlay_kind = "ANALYZE_SUCCESS";
		overlay.worker_targets = {{0, "10.0.0.2:7400", "STARTED"}, {1, "10.0.0.3:7400", "STARTED"}};
		overlay.fragments_actual = {{"frag_0", 1000, 64000, 0.12, 0, 0.0},
		                            {"frag_1", 100000, 8000000, 1.45, 1024, 0.05}};
		overlay.exchanges_actual = {{"xchg_0", 4096000, 3.5, 600000}, {"xchg_1", 64000, 0.0, 64000}};
		overlay.filters_actual = {{"flt_0", "PUBLISHED", {"ACTIVE"}, 100000, 25000}};
		overlay.has_recursive_rounds = true;
		overlay.recursive_rounds = {2, {{0, 500, 4000, 1.5}, {1, 100, 800, 0.7}}};
		overlay.profile_completeness = {{"COORDINATOR", "COMPLETE"}, {"worker-0", "COMPLETE"}};
		overlay.has_cancel_drain_ms = true;
		overlay.cancel_drain_ms = 0;
		overlay.terminal_class = "SUCCEEDED";
		overlay.has_write = true;
		overlay.write.write_request_id = "wr-analyze-99";
		SealRuntimeOverlay(overlay, snap.snapshot_digest);
		REQUIRE(IsLowerHex64(overlay.overlay_digest));
		REQUIRE(!overlay.runtime_replan);

		const string full_json = RenderDuckSkeinJson(snap, &overlay);
		JSONParseError err;
		auto doc = JSONDocument::TryParse(full_json.data(), full_json.size(), err);
		INFO("JSON error: " << err.message);
		REQUIRE(!err.HasError());
		auto root = doc->GetRoot();
		REQUIRE(CountTopLevelJsonFields(root) <= 40);
		REQUIRE(root.GetMember("snapshot_digest").GetString() == snap.snapshot_digest);
		REQUIRE(root.GetMember("overlay_digest").GetString() == overlay.overlay_digest);
		REQUIRE(root.GetMember("write").GetMember("write_request_id").GetString() == "wr-analyze-99");
		REQUIRE(!root.GetMember("runtime_replan").GetBoolean());

		const string full_text = RenderDuckSkeinText(snap, &overlay);
		REQUIRE(full_text.find("frag_0") != string::npos);
		REQUIRE(full_text.find("frag_1") != string::npos);
		REQUIRE(full_text.find("Streaming Groups:") != string::npos);
		REQUIRE(full_text.find("xchg_0") != string::npos);
		REQUIRE(full_text.find("flt_0") != string::npos);
		REQUIRE(full_text.find("RECURSIVE_ROUNDS") != string::npos);
		REQUIRE(full_text.find("PROVIDER_ATOMIC_COMMIT_WITH_RECEIPT") != string::npos);
		REQUIRE(full_text.find("wr-analyze-99") != string::npos);
		REQUIRE(full_text.find(overlay.overlay_digest) != string::npos);

		// End-to-end delivery through pending_custom_snapshot + pending_custom_overlay on EXPLAIN ANALYZE.
		DuckSkeinTestDb dsk;
		auto explain_state =
		    dsk.con.context->registered_state->GetOrCreate<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
		explain_state->pending_custom_snapshot = make_shared_ptr<const DuckSkeinExplainSnapshot>(snap);
		explain_state->pending_custom_overlay = make_shared_ptr<const DuckSkeinRuntimeProfileOverlay>(overlay);
		auto custom_res = QueryOk(dsk.con, "EXPLAIN (ANALYZE, FORMAT duckskein_json) SELECT 1");
		REQUIRE(custom_res->RowCount() == 1);
		const string custom_json = Cell(*custom_res, 1, 0).ToString();
		auto custom_doc = JSONDocument::TryParse(custom_json.data(), custom_json.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(custom_doc->GetRoot().GetMember("decision").GetString() == "HYBRID");
		REQUIRE(custom_doc->GetRoot().GetMember("overlay_digest").GetString() == overlay.overlay_digest);
	}
}
