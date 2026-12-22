#include "catch.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/datetime.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/timestamp_base.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/partition_info.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/crc32c.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/config.hpp"
#include "duckskein/error.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"
#include "duckskein/execution/exchange_hub.hpp"
#include "duckskein/filter/runtime_filter.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/network/worker_rpc.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdexcept>
#include <sys/resource.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

#ifdef DUCKSKEIN_HAS_OPENSSL
#include <openssl/ec.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#endif

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// Absolute deadline `ms` milliseconds from now, for deadline-based waits.
std::chrono::steady_clock::time_point DeadlineAfterMs(uint32_t ms) {
	return std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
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
		INFO("Expected substring: " << expected_substr);
		REQUIRE(msg.find(expected_substr) != string::npos);
	}
	REQUIRE(threw);
}

NormalizedEndpoint MakeLoopbackEphemeral(bool is_ipv6) {
	NormalizedEndpoint ep;
	ep.host = is_ipv6 ? "::1" : "127.0.0.1";
	ep.port = 0;
	ep.canonical = is_ipv6 ? "[::1]:0" : "127.0.0.1:0";
	ep.is_ipv6 = is_ipv6;
	ep.is_loopback = true;
	return ep;
}

void WriteLeU16(data_t *dst, uint16_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
}

void WriteLeU32(data_t *dst, uint32_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
	dst[2] = static_cast<data_t>((val >> 16U) & 0xFFU);
	dst[3] = static_cast<data_t>((val >> 24U) & 0xFFU);
}

vector<data_t> MakeU32Bytes(uint32_t val) {
	vector<data_t> out(4);
	WriteLeU32(out.data(), val);
	return out;
}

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

	string FilePath(const string &name) const {
		return (dir / name).string();
	}

	string WriteTextFile(const string &name, const string &contents) const {
		const auto path = FilePath(name);
		std::ofstream out(path, std::ios::binary);
		out << contents;
		out.close();
		return path;
	}
};

#ifdef DUCKSKEIN_HAS_OPENSSL

struct EvpPkeyCtxDeleter {
	void operator()(EVP_PKEY_CTX *p) const noexcept {
		EVP_PKEY_CTX_free(p);
	}
};

struct EvpPkeyDeleter {
	void operator()(EVP_PKEY *p) const noexcept {
		EVP_PKEY_free(p);
	}
};

struct X509CertDeleter {
	void operator()(X509 *p) const noexcept {
		X509_free(p);
	}
};

struct X509NameDeleter {
	void operator()(X509_NAME *p) const noexcept {
		X509_NAME_free(p);
	}
};

struct FileCloser {
	void operator()(FILE *fp) const noexcept {
		if (fp != nullptr) {
			std::fclose(fp);
		}
	}
};

using EvpPkeyCtxPtr = std::unique_ptr<EVP_PKEY_CTX, EvpPkeyCtxDeleter>;
using EvpPkeyPtr = std::unique_ptr<EVP_PKEY, EvpPkeyDeleter>;
using X509CertPtr = std::unique_ptr<X509, X509CertDeleter>;
using X509NamePtr = std::unique_ptr<X509_NAME, X509NameDeleter>;
using FilePtr = std::unique_ptr<FILE, FileCloser>;

EvpPkeyPtr GenerateEcP256Key() {
	EvpPkeyCtxPtr pctx(EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr));
	REQUIRE(pctx != nullptr);
	REQUIRE(EVP_PKEY_paramgen_init(pctx.get()) == 1);
	REQUIRE(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pctx.get(), NID_X9_62_prime256v1) == 1);
	EVP_PKEY *raw_params = nullptr;
	REQUIRE(EVP_PKEY_paramgen(pctx.get(), &raw_params) == 1);
	EvpPkeyPtr params(raw_params);

	EvpPkeyCtxPtr kctx(EVP_PKEY_CTX_new(params.get(), nullptr));
	REQUIRE(kctx != nullptr);
	REQUIRE(EVP_PKEY_keygen_init(kctx.get()) == 1);
	EVP_PKEY *raw_key = nullptr;
	REQUIRE(EVP_PKEY_keygen(kctx.get(), &raw_key) == 1);
	return EvpPkeyPtr(raw_key);
}

EvpPkeyPtr GenerateEd25519Key() {
	EvpPkeyCtxPtr kctx(EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr));
	REQUIRE(kctx != nullptr);
	REQUIRE(EVP_PKEY_keygen_init(kctx.get()) == 1);
	EVP_PKEY *raw_key = nullptr;
	REQUIRE(EVP_PKEY_keygen(kctx.get(), &raw_key) == 1);
	return EvpPkeyPtr(raw_key);
}

void AddX509Extension(X509 *cert, X509V3_CTX *ctx, int nid, const char *value) {
	X509_EXTENSION *ext = X509V3_EXT_conf_nid(nullptr, ctx, nid, value);
	REQUIRE(ext != nullptr);
	REQUIRE(X509_add_ext(cert, ext, -1) == 1);
	X509_EXTENSION_free(ext);
}

struct GeneratedCert {
	EvpPkeyPtr key;
	X509CertPtr cert;
	X509NamePtr subject;
};

GeneratedCert CreateSignedCert(const string &common_name, long serial, bool is_ca, bool is_server,
                               const GeneratedCert *issuer, const char *san_override = nullptr) {
	GeneratedCert out;
	out.key = GenerateEcP256Key();
	out.cert.reset(X509_new());
	REQUIRE(out.cert != nullptr);

	REQUIRE(X509_set_version(out.cert.get(), 2) == 1);
	REQUIRE(ASN1_INTEGER_set(X509_get_serialNumber(out.cert.get()), serial) == 1);
	REQUIRE(X509_gmtime_adj(X509_getm_notBefore(out.cert.get()), -60) != nullptr);
	REQUIRE(X509_gmtime_adj(X509_getm_notAfter(out.cert.get()), 3600) != nullptr);
	REQUIRE(X509_set_pubkey(out.cert.get(), out.key.get()) == 1);

	out.subject.reset(X509_NAME_new());
	REQUIRE(out.subject != nullptr);
	REQUIRE(X509_NAME_add_entry_by_txt(out.subject.get(), "CN", MBSTRING_ASC,
	                                   reinterpret_cast<const unsigned char *>(common_name.c_str()), -1, -1, 0) == 1);
	REQUIRE(X509_set_subject_name(out.cert.get(), out.subject.get()) == 1);

	X509_NAME *issuer_name = (issuer != nullptr) ? issuer->subject.get() : out.subject.get();
	REQUIRE(X509_set_issuer_name(out.cert.get(), issuer_name) == 1);

	X509V3_CTX ext_ctx {};
	X509V3_set_ctx_nodb(&ext_ctx);
	X509V3_set_ctx(&ext_ctx, (issuer != nullptr) ? issuer->cert.get() : out.cert.get(), out.cert.get(), nullptr,
	               nullptr, 0);

	if (is_ca) {
		AddX509Extension(out.cert.get(), &ext_ctx, NID_basic_constraints, "critical,CA:TRUE");
		AddX509Extension(out.cert.get(), &ext_ctx, NID_key_usage, "critical,keyCertSign,cRLSign");
		AddX509Extension(out.cert.get(), &ext_ctx, NID_subject_key_identifier, "hash");
	} else {
		AddX509Extension(out.cert.get(), &ext_ctx, NID_basic_constraints, "critical,CA:FALSE");
		AddX509Extension(out.cert.get(), &ext_ctx, NID_key_usage, "critical,digitalSignature");
		AddX509Extension(out.cert.get(), &ext_ctx, NID_ext_key_usage, is_server ? "serverAuth" : "clientAuth");
		if (san_override != nullptr) {
			if (san_override[0] != '\0') {
				AddX509Extension(out.cert.get(), &ext_ctx, NID_subject_alt_name, san_override);
			}
		} else if (is_server) {
			AddX509Extension(out.cert.get(), &ext_ctx, NID_subject_alt_name, "IP:127.0.0.1,IP:::1");
		}
	}

	EVP_PKEY *signing_key = (issuer != nullptr) ? issuer->key.get() : out.key.get();
	REQUIRE(X509_sign(out.cert.get(), signing_key, EVP_sha256()) > 0);
	return out;
}

void WriteCertPem(const string &path, X509 *cert) {
	FilePtr fp(std::fopen(path.c_str(), "wb"));
	REQUIRE(fp != nullptr);
	REQUIRE(PEM_write_X509(fp.get(), cert) == 1);
}

void WriteKeyPem(const string &path, EVP_PKEY *key) {
	FilePtr fp(std::fopen(path.c_str(), "wb"));
	REQUIRE(fp != nullptr);
	REQUIRE(PEM_write_PrivateKey(fp.get(), key, nullptr, nullptr, 0, nullptr, nullptr) == 1);
}

struct TestMtlsPki {
	ScopedTempDir dir;
	string ca_cert_path;
	string server_cert_path;
	string server_key_path;
	string client_cert_path;
	string client_key_path;
	string rogue_ca_cert_path;
	string rogue_client_cert_path;
	string rogue_client_key_path;

	TestMtlsPki() : dir("duckskein_mtls_pki") {
		auto ca = CreateSignedCert("DuckSkein-Test-CA", 1, /*is_ca=*/true, /*is_server=*/false, nullptr);
		auto server = CreateSignedCert("127.0.0.1", 2, /*is_ca=*/false, /*is_server=*/true, &ca);
		auto client = CreateSignedCert("duckskein-client", 3, /*is_ca=*/false, /*is_server=*/false, &ca);
		auto rogue_ca = CreateSignedCert("DuckSkein-Rogue-CA", 10, /*is_ca=*/true, /*is_server=*/false, nullptr);
		auto rogue_client = CreateSignedCert("rogue-client", 11, /*is_ca=*/false, /*is_server=*/false, &rogue_ca);

		ca_cert_path = dir.FilePath("ca.pem");
		server_cert_path = dir.FilePath("server.pem");
		server_key_path = dir.FilePath("server.key");
		client_cert_path = dir.FilePath("client.pem");
		client_key_path = dir.FilePath("client.key");
		rogue_ca_cert_path = dir.FilePath("rogue_ca.pem");
		rogue_client_cert_path = dir.FilePath("rogue_client.pem");
		rogue_client_key_path = dir.FilePath("rogue_client.key");

		WriteCertPem(ca_cert_path, ca.cert.get());
		WriteCertPem(server_cert_path, server.cert.get());
		WriteKeyPem(server_key_path, server.key.get());
		WriteCertPem(client_cert_path, client.cert.get());
		WriteKeyPem(client_key_path, client.key.get());
		WriteCertPem(rogue_ca_cert_path, rogue_ca.cert.get());
		WriteCertPem(rogue_client_cert_path, rogue_client.cert.get());
		WriteKeyPem(rogue_client_key_path, rogue_client.key.get());
	}

	GlobalWorkerSettings ServerSettings() const {
		GlobalWorkerSettings s;
		s.tls_cert_path = server_cert_path;
		s.tls_key_path = server_key_path;
		s.tls_ca_path = ca_cert_path;
		return s;
	}

	GlobalWorkerSettings ValidClientSettings() const {
		GlobalWorkerSettings s;
		s.tls_cert_path = client_cert_path;
		s.tls_key_path = client_key_path;
		s.tls_ca_path = ca_cert_path;
		return s;
	}

	GlobalWorkerSettings RogueClientSettings() const {
		GlobalWorkerSettings s;
		s.tls_cert_path = rogue_client_cert_path;
		s.tls_key_path = rogue_client_key_path;
		s.tls_ca_path = ca_cert_path;
		return s;
	}

	GlobalWorkerSettings WrongCaClientSettings() const {
		GlobalWorkerSettings s;
		s.tls_cert_path = client_cert_path;
		s.tls_key_path = client_key_path;
		s.tls_ca_path = rogue_ca_cert_path;
		return s;
	}
};

#endif // DUCKSKEIN_HAS_OPENSSL

struct ConnectedPair {
	unique_ptr<TcpListener> listener;
	unique_ptr<TcpStream> client;
	unique_ptr<TcpStream> server;
};

ConnectedPair EstablishLoopbackPair(bool is_ipv6, const GlobalWorkerSettings &server_settings,
                                    const GlobalWorkerSettings &client_settings) {
	TlsMode listener_tls = TlsMode::PLAINTEXT_LOOPBACK;
	auto listener = TcpListener::Bind(MakeLoopbackEphemeral(is_ipv6), server_settings, listener_tls);
	auto bound = listener->BoundEndpoint();

	std::future<unique_ptr<TcpStream>> accept_fut =
	    std::async(std::launch::async, [&listener]() { return listener->Accept(); });

	TlsMode client_tls = TlsMode::PLAINTEXT_LOOPBACK;
	auto client = TcpClient::Connect(bound, client_settings, 5000, &client_tls);
	auto server = accept_fut.get();
	REQUIRE(server != nullptr);
	REQUIRE(client != nullptr);
	REQUIRE(client_tls == listener_tls);

	ConnectedPair pair;
	pair.listener = std::move(listener);
	pair.client = std::move(client);
	pair.server = std::move(server);
	return pair;
}

} // namespace

TEST_CASE("Worker RPC binary wire codecs round-trip and reject malformed inputs", "[duckskein][network][cluster]") {
	// 1. HelloRequest
	{
		HelloRequest req;
		req.caller_core_build_id = "v2.0.1:patchset-abc";
		req.caller_execution_profile_id = "prof-1234";
		const auto bytes = EncodeHelloRequest(req);
		const auto decoded = DecodeHelloRequest(bytes);
		REQUIRE(decoded.caller_core_build_id == req.caller_core_build_id);
		REQUIRE(decoded.caller_execution_profile_id == req.caller_execution_profile_id);

		auto truncated = bytes;
		truncated.pop_back();
		ExpectThrowsContaining([&]() { (void)DecodeHelloRequest(truncated); }, "TRUNCATED_RPC_PAYLOAD");

		auto trailing = bytes;
		trailing.push_back(0x42);
		ExpectThrowsContaining([&]() { (void)DecodeHelloRequest(trailing); }, "CORRUPT_RPC_PAYLOAD");
	}

	// 2. HelloResponse (WorkerProbeResult)
	{
		WorkerProbeResult resp;
		resp.reachable = true;
		resp.advertised_endpoint = "127.0.0.1:7401";
		resp.worker_session_id = "sess-99";
		resp.protocol_version = "1";
		resp.core_build_id = "core-build-1";
		resp.execution_profile_id = "exec-prof-1";
		resp.active_query_count = 7;
		resp.rtt_ms = 1.625;
		resp.catalog_parity = false;
		resp.detail = "healthy";
		const auto bytes = EncodeHelloResponse(resp);
		const auto decoded = DecodeHelloResponse(bytes);
		REQUIRE(decoded.reachable == resp.reachable);
		REQUIRE(decoded.advertised_endpoint == resp.advertised_endpoint);
		REQUIRE(decoded.worker_session_id == resp.worker_session_id);
		REQUIRE(decoded.protocol_version == resp.protocol_version);
		REQUIRE(decoded.core_build_id == resp.core_build_id);
		REQUIRE(decoded.execution_profile_id == resp.execution_profile_id);
		REQUIRE(decoded.active_query_count == resp.active_query_count);
		REQUIRE(decoded.rtt_ms == Approx(resp.rtt_ms));
		REQUIRE(decoded.catalog_parity == resp.catalog_parity);
		REQUIRE(decoded.detail == resp.detail);

		auto bad_bool = bytes;
		bad_bool[0] = 2;
		ExpectThrowsContaining([&]() { (void)DecodeHelloResponse(bad_bool); }, "CORRUPT_RPC_PAYLOAD");
	}

	// 3. PrepareExchangeRequest
	{
		PrepareExchangeRequest req;
		req.query_id = "q-prep-1";
		req.exchange_id = 12;
		req.partition_id = 3;
		req.expected_producers = 8;
		req.credit_limit_bytes = 32ULL * 1024ULL * 1024ULL;
		const auto bytes = EncodePrepareExchangeRequest(req);
		const auto decoded = DecodePrepareExchangeRequest(bytes);
		REQUIRE(decoded.query_id == req.query_id);
		REQUIRE(decoded.exchange_id == req.exchange_id);
		REQUIRE(decoded.partition_id == req.partition_id);
		REQUIRE(decoded.expected_producers == req.expected_producers);
		REQUIRE(decoded.credit_limit_bytes == req.credit_limit_bytes);

		ExpectThrowsContaining([&]() { (void)DecodePrepareExchangeRequest({}); }, "TRUNCATED_RPC_PAYLOAD");
	}

	// 4. StartStageRequest across all StageOutputRoutingKind values + invalid enum + oversized vector bounds
	{
		const vector<StageOutputRoutingKind> kinds = {
		    StageOutputRoutingKind::GATHER, StageOutputRoutingKind::HASH_REPARTITION, StageOutputRoutingKind::BROADCAST,
		    StageOutputRoutingKind::SHARED_SPOOL};
		for (auto kind : kinds) {
			StartStageRequest req;
			req.query_id = "q-stage";
			req.worker_session_id = "ws-42";
			req.stage_id = 5;
			req.worker_position = 2;
			req.plan_envelope_bytes = {0x00, 0x01, 0xFE, 0xFF};
			req.output_routing.kind = kind;
			req.output_routing.exchange_id = 9;
			req.output_routing.producer_partition = 1;
			req.output_routing.hash_key_columns = {0, 3, 7};
			req.output_routing.target_endpoints = {"127.0.0.1:7400", "[::1]:7401"};
			req.output_routing.spool_uri = "/tmp/duckskein_spool";
			req.output_routing.compress_chunks = true;
			req.force_saturation = false;
			req.build_filters = {BuildRuntimeFilterSpec {101, 0, 0, 0, 256, 512},
			                     BuildRuntimeFilterSpec {102, 2, 1, 65536, 2048, 1024}};
			req.probe_filters = {ProbeRuntimeFilterSpec {101, 1, 2500, true, 0, 2, true},
			                     ProbeRuntimeFilterSpec {102, 3, 5000, false, -1, 0, false}};

			const auto bytes = EncodeStartStageRequest(req);
			const auto decoded = DecodeStartStageRequest(bytes);
			REQUIRE(decoded.query_id == req.query_id);
			REQUIRE(decoded.worker_session_id == req.worker_session_id);
			REQUIRE(decoded.stage_id == req.stage_id);
			REQUIRE(decoded.worker_position == req.worker_position);
			REQUIRE(decoded.plan_envelope_bytes == req.plan_envelope_bytes);
			REQUIRE(decoded.output_routing.kind == kind);
			REQUIRE(decoded.output_routing.exchange_id == req.output_routing.exchange_id);
			REQUIRE(decoded.output_routing.producer_partition == req.output_routing.producer_partition);
			REQUIRE(decoded.output_routing.hash_key_columns == req.output_routing.hash_key_columns);
			REQUIRE(decoded.output_routing.target_endpoints == req.output_routing.target_endpoints);
			REQUIRE(decoded.output_routing.spool_uri == req.output_routing.spool_uri);
			REQUIRE(decoded.output_routing.compress_chunks == req.output_routing.compress_chunks);
			REQUIRE(decoded.force_saturation == req.force_saturation);
			REQUIRE(decoded.build_filters.size() == 2);
			REQUIRE(decoded.build_filters[0].filter_id == 101);
			REQUIRE(decoded.build_filters[0].key_column_idx == 0);
			REQUIRE(decoded.build_filters[0].filter_kind == 0);
			REQUIRE(decoded.build_filters[0].max_bloom_entries == 0);
			REQUIRE(decoded.build_filters[0].bloom_num_blocks == 256);
			REQUIRE(decoded.build_filters[0].in_set_limit == 512);
			REQUIRE(decoded.build_filters[1].filter_id == 102);
			REQUIRE(decoded.build_filters[1].key_column_idx == 2);
			REQUIRE(decoded.build_filters[1].filter_kind == 1);
			REQUIRE(decoded.build_filters[1].max_bloom_entries == 65536);
			REQUIRE(decoded.build_filters[1].bloom_num_blocks == 2048);
			REQUIRE(decoded.build_filters[1].in_set_limit == 1024);
			REQUIRE(decoded.probe_filters.size() == 2);
			REQUIRE(decoded.probe_filters[0].filter_id == 101);
			REQUIRE(decoded.probe_filters[0].key_column_idx == 1);
			REQUIRE(decoded.probe_filters[0].wait_timeout_ms == 2500);
			REQUIRE(decoded.probe_filters[0].allow_scan_pushdown);
			REQUIRE(decoded.probe_filters[0].target_scan_ordinal == 0);
			REQUIRE(decoded.probe_filters[0].target_scan_col_idx == 2);
			REQUIRE(decoded.probe_filters[0].enable_adaptive_bypass);
			REQUIRE(decoded.probe_filters[1].filter_id == 102);
			REQUIRE(decoded.probe_filters[1].key_column_idx == 3);
			REQUIRE(decoded.probe_filters[1].wait_timeout_ms == 5000);
			REQUIRE(!decoded.probe_filters[1].allow_scan_pushdown);
			REQUIRE(decoded.probe_filters[1].target_scan_ordinal == -1);
			REQUIRE(decoded.probe_filters[1].target_scan_col_idx == 0);
			REQUIRE(!decoded.probe_filters[1].enable_adaptive_bypass);
		}

		// Corrupt StageOutputRoutingKind enum byte.
		StartStageRequest base;
		base.query_id = "q";
		base.worker_session_id = "s";
		base.plan_envelope_bytes = {0xAB};
		auto bad_enum = EncodeStartStageRequest(base);
		// Offset: 4+1 ("q") + 4+1 ("s") + 4 (stage_id) + 4 (worker_position) + 4+1 (plan_envelope_bytes) = 23.
		REQUIRE(bad_enum.size() > 23);
		bad_enum[23] = 99;
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(bad_enum); }, "CORRUPT_RPC_PAYLOAD");

		// Oversized hash_key_columns vector count (writer & reader).
		StartStageRequest too_many_u32;
		too_many_u32.output_routing.hash_key_columns.resize(65537, 0);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageRequest(too_many_u32); }, "RPC_FIELD_TOO_LARGE");

		// Craft a compact payload claiming 70000 hash_key_columns to hit WireReader::ReadU32Vector limit.
		StartStageRequest empty_req;
		auto crafted = EncodeStartStageRequest(empty_req);
		// Offset to hash_key_columns count: 4+0 + 4+0 + 4 + 4 + 4+0 + 1 + 4 + 4 = 29.
		WriteLeU32(crafted.data() + 29, 70000U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted); }, "RPC_FIELD_TOO_LARGE");

		// Craft a compact payload claiming 70000 target_endpoints to hit WireReader::ReadStringVector limit.
		auto crafted_str_vec = EncodeStartStageRequest(empty_req);
		// Offset to target_endpoints count: 29 + 4 = 33.
		WriteLeU32(crafted_str_vec.data() + 33, 70000U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted_str_vec); }, "RPC_FIELD_TOO_LARGE");

		// Craft a compact payload claiming 1000 target_endpoints (under count limit, but 1000*4 exceeds payload bytes)
		// to exercise WireReader::ReadStringVector's RequireBytes guard before out.reserve(count).
		auto crafted_str_vec_trunc = EncodeStartStageRequest(empty_req);
		WriteLeU32(crafted_str_vec_trunc.data() + 33, 1000U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted_str_vec_trunc); },
		                       "TRUNCATED_RPC_PAYLOAD");

		// Runtime filter spec bounds and kind validation on StartStageRequest (writer & reader).
		StartStageRequest too_many_build_filters;
		too_many_build_filters.build_filters.resize(1025);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageRequest(too_many_build_filters); }, "RPC_FIELD_TOO_LARGE");

		StartStageRequest too_many_probe_filters;
		too_many_probe_filters.probe_filters.resize(1025);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageRequest(too_many_probe_filters); }, "RPC_FIELD_TOO_LARGE");

		StartStageRequest bad_build_kind;
		bad_build_kind.build_filters.push_back(BuildRuntimeFilterSpec {1, 0, 2, 16});
		ExpectThrowsContaining([&]() { (void)EncodeStartStageRequest(bad_build_kind); }, "CORRUPT_RPC_PAYLOAD");

		// Craft oversized build_filters & probe_filters counts on wire.
		// Offset to build_filters count on empty_req: 33 + 4 (target_endpoints) + 4 (spool_uri) + 1 + 1 = 43.
		auto crafted_build_cnt = EncodeStartStageRequest(empty_req);
		WriteLeU32(crafted_build_cnt.data() + 43, 1025U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted_build_cnt); }, "RPC_FIELD_TOO_LARGE");

		auto crafted_build_trunc = EncodeStartStageRequest(empty_req);
		WriteLeU32(crafted_build_trunc.data() + 43, 2U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted_build_trunc); }, "TRUNCATED_RPC_PAYLOAD");

		// Offset to probe_filters count on empty_req: 43 + 4 = 47.
		auto crafted_probe_cnt = EncodeStartStageRequest(empty_req);
		WriteLeU32(crafted_probe_cnt.data() + 47, 1025U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted_probe_cnt); }, "RPC_FIELD_TOO_LARGE");

		auto crafted_probe_trunc = EncodeStartStageRequest(empty_req);
		WriteLeU32(crafted_probe_trunc.data() + 47, 2U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(crafted_probe_trunc); }, "TRUNCATED_RPC_PAYLOAD");

		// Mutate filter_kind byte of build_filters[0] on wire.
		StartStageRequest one_build_filter;
		one_build_filter.build_filters.push_back(BuildRuntimeFilterSpec {7, 1, 1, 100});
		auto bad_wire_build_kind = EncodeStartStageRequest(one_build_filter);
		// Offset to build_filters[0].filter_kind: 43 + 4 (count) + 4 (filter_id) + 4 (key_col) = 55.
		REQUIRE(bad_wire_build_kind.size() > 55);
		bad_wire_build_kind[55] = 7;
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(bad_wire_build_kind); }, "CORRUPT_RPC_PAYLOAD");

		// Invalid target_scan_ordinal (< -1) rejected on both encode and decode.
		StartStageRequest bad_ordinal_req;
		bad_ordinal_req.probe_filters.push_back(ProbeRuntimeFilterSpec {1, 0, 1000, true, -2, 0, true});
		ExpectThrowsContaining([&]() { (void)EncodeStartStageRequest(bad_ordinal_req); }, "CORRUPT_RPC_PAYLOAD");

		StartStageRequest valid_probe_req;
		valid_probe_req.probe_filters.push_back(ProbeRuntimeFilterSpec {1, 0, 1000, true, 0, 0, true});
		auto bad_wire_ordinal = EncodeStartStageRequest(valid_probe_req);
		// Offset to probe_filters[0].target_scan_ordinal: 43 + 4 (build_cnt) + 4 (probe_cnt) + 4 + 4 + 4 + 1 = 64.
		WriteLeU32(bad_wire_ordinal.data() + 64, static_cast<uint32_t>(static_cast<int32_t>(-5)));
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(bad_wire_ordinal); }, "CORRUPT_RPC_PAYLOAD");
	}

	// 5. StartStageResponse (with extended filter_contributions & filter_apply_stats + bounds/malformed checks)
	{
		StartStageResponse resp;
		resp.ok = true;
		resp.actual_pipeline_graph_digest = "deadbeef";
		resp.rows_produced = 123456;
		resp.bytes_sent = 987654;
		resp.optimizer_invocations = 0;
		resp.error_message = "";

		RuntimeFilterContributionWire c1;
		c1.filter_id = 10;
		c1.producer_partition = 1;
		c1.empty = false;
		c1.overflowed = false;
		c1.min_val = std::numeric_limits<int64_t>::min();
		c1.max_val = std::numeric_limits<int64_t>::max();
		c1.keys = {std::numeric_limits<int64_t>::min(), -42, 0, 42, std::numeric_limits<int64_t>::max()};
		c1.has_bounds = true;
		c1.is_string_key = false;
		c1.distinct_count = 5;

		SplitBlockBloomFilter sample_bf;
		sample_bf.Initialize(64);
		sample_bf.InsertHash64(RuntimeFilterHashBytes("alpha", 5));

		RuntimeFilterContributionWire c2;
		c2.filter_id = 11;
		c2.producer_partition = 2;
		c2.empty = false;
		c2.overflowed = false;
		c2.has_bounds = false;
		c2.is_string_key = true;
		c2.distinct_count = 42;
		c2.bloom_bytes = sample_bf.SerializeBytes();
		c2.string_keys = {"alpha", "beta"};
		resp.filter_contributions = {c1, c2};

		resp.filter_apply_stats = {RuntimeFilterApplyStats {10, 10000, 250, true, true, false},
		                           RuntimeFilterApplyStats {11, 10000, 10000, false, false, true}};

		const auto bytes = EncodeStartStageResponse(resp);
		const auto decoded = DecodeStartStageResponse(bytes);
		REQUIRE(decoded.ok == resp.ok);
		REQUIRE(decoded.actual_pipeline_graph_digest == resp.actual_pipeline_graph_digest);
		REQUIRE(decoded.rows_produced == resp.rows_produced);
		REQUIRE(decoded.bytes_sent == resp.bytes_sent);
		REQUIRE(decoded.optimizer_invocations == resp.optimizer_invocations);
		REQUIRE(decoded.error_message == resp.error_message);
		REQUIRE(decoded.filter_contributions.size() == 2);
		REQUIRE(decoded.filter_contributions[0].filter_id == 10);
		REQUIRE(decoded.filter_contributions[0].producer_partition == 1);
		REQUIRE(!decoded.filter_contributions[0].empty);
		REQUIRE(!decoded.filter_contributions[0].overflowed);
		REQUIRE(decoded.filter_contributions[0].min_val == c1.min_val);
		REQUIRE(decoded.filter_contributions[0].max_val == c1.max_val);
		REQUIRE(decoded.filter_contributions[0].keys == c1.keys);
		REQUIRE(decoded.filter_contributions[0].has_bounds);
		REQUIRE(!decoded.filter_contributions[0].is_string_key);
		REQUIRE(decoded.filter_contributions[0].distinct_count == 5);
		REQUIRE(decoded.filter_contributions[0].bloom_bytes.empty());
		REQUIRE(decoded.filter_contributions[0].string_keys.empty());
		REQUIRE(decoded.filter_contributions[1].filter_id == 11);
		REQUIRE(!decoded.filter_contributions[1].empty);
		REQUIRE(!decoded.filter_contributions[1].has_bounds);
		REQUIRE(decoded.filter_contributions[1].is_string_key);
		REQUIRE(decoded.filter_contributions[1].distinct_count == 42);
		REQUIRE(decoded.filter_contributions[1].bloom_bytes == c2.bloom_bytes);
		REQUIRE(decoded.filter_contributions[1].string_keys == c2.string_keys);
		REQUIRE(decoded.filter_apply_stats.size() == 2);
		REQUIRE(decoded.filter_apply_stats[0].filter_id == 10);
		REQUIRE(decoded.filter_apply_stats[0].rows_before == 10000);
		REQUIRE(decoded.filter_apply_stats[0].rows_after == 250);
		REQUIRE(decoded.filter_apply_stats[0].applied);
		REQUIRE(decoded.filter_apply_stats[0].scan_pushed);
		REQUIRE(!decoded.filter_apply_stats[0].bypassed);
		REQUIRE(decoded.filter_apply_stats[1].filter_id == 11);
		REQUIRE(!decoded.filter_apply_stats[1].applied);
		REQUIRE(!decoded.filter_apply_stats[1].scan_pushed);
		REQUIRE(decoded.filter_apply_stats[1].bypassed);

		// Bounds & corruption checks on StartStageResponse filter arrays.
		StartStageResponse too_many_contribs;
		too_many_contribs.filter_contributions.resize(1025);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(too_many_contribs); }, "RPC_FIELD_TOO_LARGE");

		StartStageResponse too_many_stats;
		too_many_stats.filter_apply_stats.resize(1025);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(too_many_stats); }, "RPC_FIELD_TOO_LARGE");

		StartStageResponse too_many_keys;
		too_many_keys.filter_contributions.push_back(RuntimeFilterContributionWire {});
		too_many_keys.filter_contributions[0].keys.resize(1048577, 1);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(too_many_keys); }, "RPC_FIELD_TOO_LARGE");

		StartStageResponse huge_bloom_contrib;
		huge_bloom_contrib.filter_contributions.push_back(RuntimeFilterContributionWire {});
		huge_bloom_contrib.filter_contributions[0].bloom_bytes.resize(256U * 1024U + 1U, 0);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(huge_bloom_contrib); }, "RPC_FIELD_TOO_LARGE");

		StartStageResponse too_many_str_keys;
		too_many_str_keys.filter_contributions.push_back(RuntimeFilterContributionWire {});
		too_many_str_keys.filter_contributions[0].string_keys.resize(4097, "x");
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(too_many_str_keys); }, "RPC_FIELD_TOO_LARGE");

		StartStageResponse huge_str_key;
		huge_str_key.filter_contributions.push_back(RuntimeFilterContributionWire {});
		huge_str_key.filter_contributions[0].string_keys.push_back(string(4097, 'a'));
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(huge_str_key); }, "RPC_FIELD_TOO_LARGE");

		// Offset on empty StartStageResponse: 1 (ok) + 4 (digest) + 8 + 8 + 8 + 4 (err) = 33.
		StartStageResponse empty_resp;
		auto crafted_contrib_cnt = EncodeStartStageResponse(empty_resp);
		WriteLeU32(crafted_contrib_cnt.data() + 33, 1025U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(crafted_contrib_cnt); }, "RPC_FIELD_TOO_LARGE");

		auto crafted_contrib_trunc = EncodeStartStageResponse(empty_resp);
		WriteLeU32(crafted_contrib_trunc.data() + 33, 1U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(crafted_contrib_trunc); },
		                       "TRUNCATED_RPC_PAYLOAD");

		auto crafted_stats_cnt = EncodeStartStageResponse(empty_resp);
		WriteLeU32(crafted_stats_cnt.data() + 37, 1025U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(crafted_stats_cnt); }, "RPC_FIELD_TOO_LARGE");

		auto crafted_stats_trunc = EncodeStartStageResponse(empty_resp);
		WriteLeU32(crafted_stats_trunc.data() + 37, 1U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(crafted_stats_trunc); }, "TRUNCATED_RPC_PAYLOAD");

		auto trailing_resp = bytes;
		trailing_resp.push_back(0x01);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(trailing_resp); }, "CORRUPT_RPC_PAYLOAD");
	}

	// 6. ExchangeDataRequest + oversized byte vector bound
	{
		ExchangeDataRequest req;
		req.query_id = "q-data";
		req.exchange_id = 4;
		req.partition_id = 1;
		req.producer_partition = 2;
		req.chunk_frame_bytes = {10, 20, 30, 40, 50};
		const auto bytes = EncodeExchangeDataRequest(req);
		const auto decoded = DecodeExchangeDataRequest(bytes);
		REQUIRE(decoded.query_id == req.query_id);
		REQUIRE(decoded.exchange_id == req.exchange_id);
		REQUIRE(decoded.partition_id == req.partition_id);
		REQUIRE(decoded.producer_partition == req.producer_partition);
		REQUIRE(decoded.chunk_frame_bytes == req.chunk_frame_bytes);

		auto crafted_big_bytes = bytes;
		// Offset to chunk_frame_bytes length: 4 + 6 + 4 + 4 + 4 = 22.
		WriteLeU32(crafted_big_bytes.data() + 22, static_cast<uint32_t>(DEFAULT_MAX_RPC_PAYLOAD_BYTES + 1));
		ExpectThrowsContaining([&]() { (void)DecodeExchangeDataRequest(crafted_big_bytes); }, "RPC_FIELD_TOO_LARGE");
	}

	// 7. ExchangeEosRequest
	{
		ExchangeEosRequest req {"q-eos", 7, 2, 3};
		const auto decoded = DecodeExchangeEosRequest(EncodeExchangeEosRequest(req));
		REQUIRE(decoded.query_id == req.query_id);
		REQUIRE(decoded.exchange_id == req.exchange_id);
		REQUIRE(decoded.partition_id == req.partition_id);
		REQUIRE(decoded.producer_partition == req.producer_partition);
	}

	// 8. ExchangeErrorRequest
	{
		ExchangeErrorRequest req {"q-err", 8, 1, "producer OOM"};
		const auto decoded = DecodeExchangeErrorRequest(EncodeExchangeErrorRequest(req));
		REQUIRE(decoded.query_id == req.query_id);
		REQUIRE(decoded.exchange_id == req.exchange_id);
		REQUIRE(decoded.partition_id == req.partition_id);
		REQUIRE(decoded.reason == req.reason);
	}

	// 9. CancelQueryRequest
	{
		CancelQueryRequest req {"q-cancel", "user interrupt"};
		const auto decoded = DecodeCancelQueryRequest(EncodeCancelQueryRequest(req));
		REQUIRE(decoded.query_id == req.query_id);
		REQUIRE(decoded.reason == req.reason);
	}

	// 10. HeartbeatRequest & HeartbeatResponse
	{
		HeartbeatRequest req {"q-hb", 1700000123456ULL};
		const auto decoded_req = DecodeHeartbeatRequest(EncodeHeartbeatRequest(req));
		REQUIRE(decoded_req.query_id == req.query_id);
		REQUIRE(decoded_req.coordinator_time_ms == req.coordinator_time_ms);

		HeartbeatResponse resp {true, 42};
		const auto decoded_resp = DecodeHeartbeatResponse(EncodeHeartbeatResponse(resp));
		REQUIRE(decoded_resp.ok == resp.ok);
		REQUIRE(decoded_resp.worker_active_queries == resp.worker_active_queries);
	}

	// 10b. CleanupQueryRequest & CleanupQueryResponse
	{
		CleanupQueryRequest req {"q-cleanup-42"};
		const auto req_bytes = EncodeCleanupQueryRequest(req);
		const auto decoded_req = DecodeCleanupQueryRequest(req_bytes);
		REQUIRE(decoded_req.query_id == req.query_id);

		auto trunc_req = req_bytes;
		trunc_req.pop_back();
		ExpectThrowsContaining([&]() { (void)DecodeCleanupQueryRequest(trunc_req); }, "TRUNCATED_RPC_PAYLOAD");

		auto trailing_req = req_bytes;
		trailing_req.push_back(0x01);
		ExpectThrowsContaining([&]() { (void)DecodeCleanupQueryRequest(trailing_req); }, "CORRUPT_RPC_PAYLOAD");

		CleanupQueryResponse resp_ok {true};
		REQUIRE(DecodeCleanupQueryResponse(EncodeCleanupQueryResponse(resp_ok)).ok);
		CleanupQueryResponse resp_false {false};
		REQUIRE_FALSE(DecodeCleanupQueryResponse(EncodeCleanupQueryResponse(resp_false)).ok);

		ExpectThrowsContaining([&]() { (void)DecodeCleanupQueryResponse({}); }, "TRUNCATED_RPC_PAYLOAD");
		ExpectThrowsContaining([&]() { (void)DecodeCleanupQueryResponse(vector<data_t> {2}); }, "CORRUPT_RPC_PAYLOAD");
		ExpectThrowsContaining([&]() { (void)DecodeCleanupQueryResponse(vector<data_t> {1, 0}); },
		                       "CORRUPT_RPC_PAYLOAD");
	}

	// 11. ErrorPayload + oversized string length check
	{
		const string msg = "DuckSkein EXCHANGE_FAILED: simulated failure";
		REQUIRE(DecodeErrorPayload(EncodeErrorPayload(msg)) == msg);
		ExpectThrowsContaining([&]() { (void)DecodeErrorPayload(MakeU32Bytes(32U * 1024U * 1024U)); },
		                       "RPC_FIELD_TOO_LARGE");
	}

	// 12. PublishRuntimeFilterRequest (round-trip across all modes + malformed/bounds checks)
	{
		// BLOOM_SET with negative/extremal bounds, exact keys, SplitBlockBloomFilter payload, and string keys.
		SplitBlockBloomFilter pub_bf;
		pub_bf.Initialize(64);
		pub_bf.InsertHash64(RuntimeFilterHashInt64(777));

		PublishRuntimeFilterRequest bloom_req;
		bloom_req.query_id = "q-rf-1";
		bloom_req.filter_id = 42;
		bloom_req.filter_kind = 1;
		bloom_req.disabled = false;
		bloom_req.complete_empty = false;
		bloom_req.has_bounds = true;
		bloom_req.min_val = std::numeric_limits<int64_t>::min();
		bloom_req.max_val = std::numeric_limits<int64_t>::max();
		bloom_req.bloom_keys = {std::numeric_limits<int64_t>::min(), -100, 0, 777, std::numeric_limits<int64_t>::max()};
		bloom_req.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		bloom_req.bloom_bytes = pub_bf.SerializeBytes();
		bloom_req.string_keys = {"us-east", "eu-west"};

		const auto bloom_bytes = EncodePublishRuntimeFilterRequest(bloom_req);
		const auto decoded_bloom = DecodePublishRuntimeFilterRequest(bloom_bytes);
		REQUIRE(decoded_bloom.query_id == bloom_req.query_id);
		REQUIRE(decoded_bloom.filter_id == bloom_req.filter_id);
		REQUIRE(decoded_bloom.filter_kind == 1);
		REQUIRE(!decoded_bloom.disabled);
		REQUIRE(!decoded_bloom.complete_empty);
		REQUIRE(decoded_bloom.has_bounds);
		REQUIRE(decoded_bloom.min_val == bloom_req.min_val);
		REQUIRE(decoded_bloom.max_val == bloom_req.max_val);
		REQUIRE(decoded_bloom.bloom_keys == bloom_req.bloom_keys);
		REQUIRE(decoded_bloom.effective_mode == static_cast<uint8_t>(AdaptiveFilterMode::SPLIT_BLOCK_BLOOM));
		REQUIRE(decoded_bloom.bloom_bytes == bloom_req.bloom_bytes);
		REQUIRE(decoded_bloom.string_keys == bloom_req.string_keys);

		// MIN_MAX mode, complete_empty mode, and disabled mode.
		PublishRuntimeFilterRequest minmax_req;
		minmax_req.query_id = "q-rf-2";
		minmax_req.filter_id = 7;
		minmax_req.filter_kind = 0;
		minmax_req.has_bounds = true;
		minmax_req.min_val = -50;
		minmax_req.max_val = 500;
		const auto decoded_minmax = DecodePublishRuntimeFilterRequest(EncodePublishRuntimeFilterRequest(minmax_req));
		REQUIRE(decoded_minmax.filter_kind == 0);
		REQUIRE(decoded_minmax.min_val == -50);
		REQUIRE(decoded_minmax.max_val == 500);
		REQUIRE(decoded_minmax.bloom_keys.empty());

		PublishRuntimeFilterRequest empty_rf;
		empty_rf.query_id = "q-rf-3";
		empty_rf.filter_id = 8;
		empty_rf.filter_kind = 1;
		empty_rf.complete_empty = true;
		const auto decoded_empty = DecodePublishRuntimeFilterRequest(EncodePublishRuntimeFilterRequest(empty_rf));
		REQUIRE(decoded_empty.complete_empty);
		REQUIRE(!decoded_empty.disabled);
		REQUIRE(!decoded_empty.has_bounds);

		PublishRuntimeFilterRequest disabled_rf;
		disabled_rf.query_id = "q-rf-4";
		disabled_rf.filter_id = 9;
		disabled_rf.disabled = true;
		const auto decoded_disabled = DecodePublishRuntimeFilterRequest(EncodePublishRuntimeFilterRequest(disabled_rf));
		REQUIRE(decoded_disabled.disabled);

		// Invalid filter_kind on Encode & Decode.
		PublishRuntimeFilterRequest bad_kind = bloom_req;
		bad_kind.filter_kind = 2;
		ExpectThrowsContaining([&]() { (void)EncodePublishRuntimeFilterRequest(bad_kind); }, "CORRUPT_RPC_PAYLOAD");

		// Offset on empty query_id payload: 4 (query_id len=0) + 4 (filter_id) = 8 (filter_kind),
		// 9 (disabled), 10 (complete_empty), 11 (has_bounds), 12..27 (min/max), 28..31 (bloom_keys count),
		// 32 (effective_mode), 33..36 (bloom_bytes len), 37..40 (string_keys count).
		PublishRuntimeFilterRequest compact_rf;
		const auto compact_bytes = EncodePublishRuntimeFilterRequest(compact_rf);
		REQUIRE(compact_bytes.size() == 41);

		auto wire_bad_kind = compact_bytes;
		wire_bad_kind[8] = 5;
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_bad_kind); },
		                       "CORRUPT_RPC_PAYLOAD");

		for (idx_t bool_offset : vector<idx_t> {9, 10, 11}) {
			auto wire_bad_bool = compact_bytes;
			wire_bad_bool[bool_offset] = 2;
			ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_bad_bool); },
			                       "CORRUPT_RPC_PAYLOAD");
		}

		// Invalid effective_mode (> 4) on Encode & Decode.
		PublishRuntimeFilterRequest bad_mode = bloom_req;
		bad_mode.effective_mode = 5;
		ExpectThrowsContaining([&]() { (void)EncodePublishRuntimeFilterRequest(bad_mode); }, "CORRUPT_RPC_PAYLOAD");

		auto wire_bad_mode = compact_bytes;
		wire_bad_mode[32] = 9;
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_bad_mode); },
		                       "CORRUPT_RPC_PAYLOAD");

		// Oversized bloom_keys, bloom_bytes, string_keys count, and string_keys element length.
		PublishRuntimeFilterRequest huge_keys;
		huge_keys.bloom_keys.resize(1048577, 1);
		ExpectThrowsContaining([&]() { (void)EncodePublishRuntimeFilterRequest(huge_keys); }, "RPC_FIELD_TOO_LARGE");

		auto wire_huge_keys = compact_bytes;
		WriteLeU32(wire_huge_keys.data() + 28, 1048577U);
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_huge_keys); },
		                       "RPC_FIELD_TOO_LARGE");

		PublishRuntimeFilterRequest huge_bloom;
		huge_bloom.bloom_bytes.resize(256U * 1024U + 1U, 0);
		ExpectThrowsContaining([&]() { (void)EncodePublishRuntimeFilterRequest(huge_bloom); }, "RPC_FIELD_TOO_LARGE");

		auto wire_huge_bloom = compact_bytes;
		WriteLeU32(wire_huge_bloom.data() + 33, 256U * 1024U + 1U);
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_huge_bloom); },
		                       "RPC_FIELD_TOO_LARGE");

		PublishRuntimeFilterRequest huge_str_vec;
		huge_str_vec.string_keys.resize(4097, "s");
		ExpectThrowsContaining([&]() { (void)EncodePublishRuntimeFilterRequest(huge_str_vec); }, "RPC_FIELD_TOO_LARGE");

		auto wire_huge_str_vec = compact_bytes;
		WriteLeU32(wire_huge_str_vec.data() + 37, 4097U);
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_huge_str_vec); },
		                       "RPC_FIELD_TOO_LARGE");

		PublishRuntimeFilterRequest huge_str_elem;
		huge_str_elem.string_keys.push_back(string(4097, 'z'));
		ExpectThrowsContaining([&]() { (void)EncodePublishRuntimeFilterRequest(huge_str_elem); },
		                       "RPC_FIELD_TOO_LARGE");

		// Craft valid string_keys count = 1 with single string length = 4097 to exercise reader element limit.
		PublishRuntimeFilterRequest one_str_req;
		one_str_req.string_keys.push_back("a");
		auto wire_huge_str_elem = EncodePublishRuntimeFilterRequest(one_str_req);
		// Offset to string_keys[0] length: 37 + 4 (string_keys count) = 41.
		WriteLeU32(wire_huge_str_elem.data() + 41, 4097U);
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_huge_str_elem); },
		                       "RPC_FIELD_TOO_LARGE");

		// Truncated bloom_keys body (claims 4 keys, 0 bytes follow).
		auto wire_trunc_keys = compact_bytes;
		WriteLeU32(wire_trunc_keys.data() + 28, 4U);
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(wire_trunc_keys); },
		                       "TRUNCATED_RPC_PAYLOAD");

		// Truncated payload & trailing byte checks.
		auto trunc_rf = bloom_bytes;
		trunc_rf.pop_back();
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(trunc_rf); }, "TRUNCATED_RPC_PAYLOAD");

		auto trailing_rf = bloom_bytes;
		trailing_rf.push_back(0xFF);
		ExpectThrowsContaining([&]() { (void)DecodePublishRuntimeFilterRequest(trailing_rf); }, "CORRUPT_RPC_PAYLOAD");
	}
}

TEST_CASE("POSIX TCP IPv4/IPv6 transport, RPC framing, error detection, and Stop() wakeup",
          "[duckskein][network][cluster]") {
	GlobalWorkerSettings loopback_settings;

	// IPv4 loopback ephemeral bind + large payload + move semantics + EOF + framing corruption checks.
	{
		auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, loopback_settings, loopback_settings);
		const auto &bound = pair.listener->BoundEndpoint();
		REQUIRE(!bound.is_ipv6);
		REQUIRE(bound.is_loopback);
		REQUIRE(bound.port > 0);
		REQUIRE(bound.canonical == "127.0.0.1:" + std::to_string(bound.port));
		REQUIRE(pair.listener->ActiveTlsMode() == TlsMode::PLAINTEXT_LOOPBACK);
		REQUIRE(!pair.listener->IsStopped());
		REQUIRE(pair.client->IsOpen());
		REQUIRE(!pair.client->IsTls());
		REQUIRE(pair.client->PeerEndpoint() == bound.canonical);
		REQUIRE(!pair.server->PeerEndpoint().empty());

		// Binding a second listener to the exact same already-bound IPv4 port must fail with BIND_FAILED.
		TlsMode dup_tls = TlsMode::PLAINTEXT_LOOPBACK;
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(bound, loopback_settings, dup_tls); }, "BIND_FAILED");

		// Exercise move constructor / move assignment and moved-from guards.
		TcpStream moved_client(std::move(*pair.client));
		REQUIRE(!pair.client->IsOpen());
		REQUIRE(!pair.client->IsTls());
		REQUIRE(pair.client->PeerEndpoint().empty());
		pair.client->Close();
		RpcFrame dummy_frame;
		REQUIRE(!pair.client->RecvRpcFrame(dummy_frame));
		data_t scratch[4] = {};
		ExpectThrowsContaining([&]() { pair.client->ReadExact(scratch, 4); }, "STREAM_CLOSED");
		ExpectThrowsContaining([&]() { pair.client->WriteExact(scratch, 4); }, "STREAM_CLOSED");

		// Zero-length ReadExact/WriteExact are no-ops on an open stream.
		moved_client.WriteExact(scratch, 0);
		moved_client.ReadExact(scratch, 0);

		// Reject > 8-bit flags on SendRpcFrame.
		ExpectThrowsContaining([&]() { moved_client.SendRpcFrame(1, 0x0100, {}); }, "INVALID_RPC_FLAGS");

		// Empty payload + 128 KiB multi-segment payload round-trip.
		moved_client.SendRpcFrame(7, 0x5A, {});
		RpcFrame empty_recv;
		REQUIRE(pair.server->RecvRpcFrame(empty_recv));
		REQUIRE(empty_recv.msg_type == 7);
		REQUIRE(empty_recv.flags == 0x5A);
		REQUIRE(empty_recv.payload.empty());

		vector<data_t> large_payload(128 * 1024);
		for (idx_t i = 0; i < large_payload.size(); i++) {
			large_payload[i] = static_cast<data_t>((i * 31 + 7) & 0xFFU);
		}
		std::future<void> send_fut =
		    std::async(std::launch::async, [&]() { moved_client.SendRpcFrame(99, 3, large_payload); });
		RpcFrame large_recv;
		REQUIRE(pair.server->RecvRpcFrame(large_recv));
		send_fut.get();
		REQUIRE(large_recv.msg_type == 99);
		REQUIRE(large_recv.flags == 3);
		REQUIRE(large_recv.payload == large_payload);

		// Read timeout on idle socket (no sleep in test; kernel poll() drives timeout).
		RpcFrame timeout_frame;
		ExpectThrowsContaining([&]() { (void)pair.server->RecvRpcFrame(timeout_frame, 1024, 30); }, "IO_TIMEOUT");

		// Clean EOF before header returns false.
		moved_client.Close();
		REQUIRE(!moved_client.IsOpen());
		// Calling Close() twice is idempotent; I/O on closed stream fails cleanly.
		moved_client.Close();
		ExpectThrowsContaining([&]() { moved_client.ReadExact(scratch, 1); }, "STREAM_CLOSED");
		ExpectThrowsContaining([&]() { moved_client.WriteExact(scratch, 1); }, "STREAM_CLOSED");
		REQUIRE(!moved_client.RecvRpcFrame(timeout_frame));

		RpcFrame eof_frame;
		REQUIRE(!pair.server->RecvRpcFrame(eof_frame));
	}

	// Corrupted RPC frame header/CRC/limit/truncation tests.
	{
		auto test_raw_header = [&](const vector<data_t> &raw_bytes, uint64_t max_payload, const string &expected_err) {
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, loopback_settings, loopback_settings);
			pair.client->WriteExact(raw_bytes.data(), raw_bytes.size());
			pair.client->Close();
			RpcFrame frame;
			ExpectThrowsContaining([&]() { (void)pair.server->RecvRpcFrame(frame, max_payload, 5000); }, expected_err);
		};

		// Bad magic.
		vector<data_t> bad_magic(RPC_FRAME_HEADER_BYTES, 0);
		WriteLeU32(bad_magic.data(), 0xDEADBEEFU);
		test_raw_header(bad_magic, 1024, "CORRUPT_RPC_FRAME");

		// Bad version.
		vector<data_t> bad_ver(RPC_FRAME_HEADER_BYTES, 0);
		WriteLeU32(bad_ver.data(), RPC_FRAME_MAGIC);
		bad_ver[4] = 99;
		test_raw_header(bad_ver, 1024, "CORRUPT_RPC_FRAME");

		// Payload exceeds max_payload_bytes.
		vector<data_t> too_large(RPC_FRAME_HEADER_BYTES, 0);
		WriteLeU32(too_large.data(), RPC_FRAME_MAGIC);
		too_large[4] = static_cast<data_t>(RPC_FRAME_VERSION);
		WriteLeU32(too_large.data() + 8, 2048);
		test_raw_header(too_large, 64, "RPC_PAYLOAD_TOO_LARGE");

		// Bad CRC32C.
		vector<data_t> bad_crc(RPC_FRAME_HEADER_BYTES + 4, 0);
		WriteLeU32(bad_crc.data(), RPC_FRAME_MAGIC);
		bad_crc[4] = static_cast<data_t>(RPC_FRAME_VERSION);
		WriteLeU16(bad_crc.data() + 6, 1);
		WriteLeU32(bad_crc.data() + 8, 4);
		bad_crc[16] = 1;
		bad_crc[17] = 2;
		bad_crc[18] = 3;
		bad_crc[19] = 4;
		WriteLeU32(bad_crc.data() + 12, Crc32c(bad_crc.data() + 16, 4) ^ 0xFFFFFFFFU);
		test_raw_header(bad_crc, 1024, "CORRUPT_RPC_FRAME");

		// Truncated header (5 bytes then EOF).
		vector<data_t> trunc_hdr = {1, 2, 3, 4, 5};
		test_raw_header(trunc_hdr, 1024, "UNEXPECTED_EOF");

		// Truncated payload (claims 16 bytes, sends 4 then EOF).
		vector<data_t> trunc_payload(RPC_FRAME_HEADER_BYTES + 4, 0);
		WriteLeU32(trunc_payload.data(), RPC_FRAME_MAGIC);
		trunc_payload[4] = static_cast<data_t>(RPC_FRAME_VERSION);
		WriteLeU32(trunc_payload.data() + 8, 16);
		test_raw_header(trunc_payload, 1024, "UNEXPECTED_EOF");
	}

	// TcpListener::Stop() wakes a blocked Accept() cleanly via self-pipe and is idempotent.
	{
		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), loopback_settings, tls_mode);
		const auto dead_port_ep = listener->BoundEndpoint();

		std::promise<void> started;
		auto started_fut = started.get_future();
		std::future<unique_ptr<TcpStream>> accept_fut = std::async(std::launch::async, [&]() {
			started.set_value();
			return listener->Accept();
		});
		started_fut.wait();
		listener->Stop();
		listener->Stop();
		REQUIRE(listener->IsStopped());
		REQUIRE(accept_fut.get() == nullptr);
		REQUIRE(listener->Accept() == nullptr);

		// Connecting to the now-closed port must fail with WORKER_UNAVAILABLE.
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(dead_port_ep, loopback_settings, 2000); },
		                       "CONNECT_FAILED");
	}

	// Invalid IP literals and non-loopback plaintext policy enforcement.
	{
		NormalizedEndpoint bad_v4 {"not-an-ip", 7400, "not-an-ip:7400", false, true};
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(bad_v4, loopback_settings, mode); }, "INVALID_ENDPOINT");

		NormalizedEndpoint bad_v6 {"not-v6", 7400, "[not-v6]:7400", true, true};
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(bad_v6, loopback_settings, 1000); },
		                       "INVALID_ENDPOINT");

		const auto non_loopback = ParseAndNormalizeEndpoint("192.0.2.10:7400");
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(non_loopback, loopback_settings, mode); },
		                       "MTLS_REQUIRED_FOR_NON_LOOPBACK");
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(non_loopback, loopback_settings, 1000); },
		                       "MTLS_REQUIRED_FOR_NON_LOOPBACK");
	}

	// IPv6 loopback ([::1]:0) bind, connect, and frame round-trip.
	{
		auto pair = EstablishLoopbackPair(/*is_ipv6=*/true, loopback_settings, loopback_settings);
		const auto &bound = pair.listener->BoundEndpoint();
		REQUIRE(bound.is_ipv6);
		REQUIRE(bound.is_loopback);
		REQUIRE(bound.port > 0);
		REQUIRE(bound.canonical == "[::1]:" + std::to_string(bound.port));
		REQUIRE(!pair.server->PeerEndpoint().empty());

		const vector<data_t> payload = {0xDE, 0xAD, 0xBE, 0xEF};
		pair.client->SendRpcFrame(42, 1, payload);
		RpcFrame received;
		REQUIRE(pair.server->RecvRpcFrame(received));
		REQUIRE(received.msg_type == 42);
		REQUIRE(received.flags == 1);
		REQUIRE(received.payload == payload);
	}
}

TEST_CASE("OpenSSL mTLS transport enforces mutual authentication and isolates bad clients",
          "[duckskein][network][cluster]") {
#ifdef DUCKSKEIN_HAS_OPENSSL
	REQUIRE(TcpClient::HasOpenSslSupport());
	TestMtlsPki pki;

	// 1. Valid mTLS handshake, bidirectional framing (including large multi-record payload), and clean TLS EOF.
	{
		auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
		REQUIRE(pair.listener->ActiveTlsMode() == TlsMode::MTLS);
		REQUIRE(pair.client->IsTls());
		REQUIRE(pair.server->IsTls());

		vector<data_t> payload(128 * 1024);
		for (idx_t i = 0; i < payload.size(); i++) {
			payload[i] = static_cast<data_t>((i * 17 + 3) & 0xFFU);
		}
		std::future<void> send_fut =
		    std::async(std::launch::async, [&]() { pair.client->SendRpcFrame(55, 2, payload); });
		RpcFrame server_recv;
		REQUIRE(pair.server->RecvRpcFrame(server_recv));
		send_fut.get();
		REQUIRE(server_recv.msg_type == 55);
		REQUIRE(server_recv.flags == 2);
		REQUIRE(server_recv.payload == payload);

		pair.server->SendRpcFrame(56, 0, {1, 2, 3});
		RpcFrame client_recv;
		REQUIRE(pair.client->RecvRpcFrame(client_recv));
		REQUIRE(client_recv.msg_type == 56);
		REQUIRE(client_recv.payload == vector<data_t> {1, 2, 3});

		// Clean SSL_shutdown -> RecvRpcFrame returns false (clean EOF).
		pair.client->Close();
		RpcFrame eof_frame;
		REQUIRE(!pair.server->RecvRpcFrame(eof_frame));
	}

	// 2. Rogue-CA client AND plaintext client are rejected cleanly, and the SAME mTLS listener continues serving valid
	// mTLS clients afterward.
	{
		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), pki.ServerSettings(), tls_mode);
		REQUIRE(tls_mode == TlsMode::MTLS);
		const auto bound = listener->BoundEndpoint();

		std::future<unique_ptr<TcpStream>> accept_valid_fut =
		    std::async(std::launch::async, [&listener]() { return listener->Accept(); });

		// Attempt A: Rogue-CA client cert. Under TLS 1.3 SSL_connect may complete client-side before the server alert
		// arrives, so either Connect() or the subsequent RPC exchange must fail while server Accept() never returns
		// a stream for the rogue peer.
		bool rogue_rejected = false;
		try {
			auto rogue_stream = TcpClient::Connect(bound, pki.RogueClientSettings(), 5000);
			rogue_stream->SendRpcFrame(1, 0, {0x01});
			RpcFrame dummy;
			const bool got = rogue_stream->RecvRpcFrame(dummy, 1024, 5000);
			if (!got) {
				rogue_rejected = true;
			}
		} catch (const std::exception &) {
			rogue_rejected = true;
		}
		REQUIRE(rogue_rejected);

		// Attempt B: Plaintext client sends non-TLS bytes to mTLS listener and closes.
		{
			GlobalWorkerSettings plain_settings;
			auto plain_client = TcpClient::Connect(bound, plain_settings, 5000);
			const char garbage[] = "GET / HTTP/1.1\r\n\r\n";
			plain_client->WriteExact(garbage, sizeof(garbage) - 1);
			plain_client->Close();
		}

		// Attempt C: Client trusting Rogue CA rejects valid server certificate during SSL_connect.
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(bound, pki.WrongCaClientSettings(), 5000); },
		                       "TLS_HANDSHAKE_FAILED");

		// Attempt D: Valid mTLS client succeeds on the very same listener!
		auto valid_client = TcpClient::Connect(bound, pki.ValidClientSettings(), 5000);
		auto accepted_server = accept_valid_fut.get();
		REQUIRE(accepted_server != nullptr);
		REQUIRE(accepted_server->IsTls());
		REQUIRE(valid_client->IsTls());

		valid_client->SendRpcFrame(77, 0, {9, 8, 7});
		RpcFrame ok_frame;
		REQUIRE(accepted_server->RecvRpcFrame(ok_frame));
		REQUIRE(ok_frame.msg_type == 77);
		REQUIRE(ok_frame.payload == vector<data_t> {9, 8, 7});
		listener->Stop();
	}

	// 3. Invalid/corrupted/mismatched PEM files fail Bind() and Connect() cleanly.
	{
		const auto bad_pem = pki.dir.WriteTextFile("bad.pem", "not valid pem content");
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		const auto ep = MakeLoopbackEphemeral(/*is_ipv6=*/false);

		auto bad_cert = pki.ServerSettings();
		bad_cert.tls_cert_path = bad_pem;
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(ep, bad_cert, mode); }, "TLS_INIT_FAILED");
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(ep, bad_cert, 1000); }, "TLS_HANDSHAKE_FAILED");

		auto bad_key = pki.ServerSettings();
		bad_key.tls_key_path = bad_pem;
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(ep, bad_key, mode); }, "TLS_INIT_FAILED");

		auto mismatch_key = pki.ServerSettings();
		mismatch_key.tls_key_path = pki.client_key_path;
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(ep, mismatch_key, mode); }, "TLS_INIT_FAILED");

		auto bad_ca = pki.ServerSettings();
		bad_ca.tls_ca_path = bad_pem;
		ExpectThrowsContaining([&]() { (void)TcpListener::Bind(ep, bad_ca, mode); }, "TLS_INIT_FAILED");
	}
#else
	REQUIRE(!TcpClient::HasOpenSslSupport());
	ScopedTempDir dir("duckskein_no_openssl");
	GlobalWorkerSettings tls_settings;
	tls_settings.tls_cert_path = dir.WriteTextFile("c.pem", "x");
	tls_settings.tls_key_path = dir.WriteTextFile("k.pem", "x");
	tls_settings.tls_ca_path = dir.WriteTextFile("a.pem", "x");
	TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
	const auto ep = MakeLoopbackEphemeral(/*is_ipv6=*/false);
	ExpectThrowsContaining([&]() { (void)TcpListener::Bind(ep, tls_settings, mode); }, "OPENSSL_UNAVAILABLE");
	ExpectThrowsContaining([&]() { (void)TcpClient::Connect(ep, tls_settings, 1000); }, "OPENSSL_UNAVAILABLE");
#endif
}

TEST_CASE("WorkerRpcServer, WorkerRpcClient, and PersistentExchangeSender over TCP and mTLS",
          "[duckskein][network][cluster]") {
	// Reject null listener.
	ExpectThrowsContaining([&]() { WorkerRpcServer srv(nullptr, WorkerRpcHandlers {}); }, "NULL_LISTENER");

	auto run_full_rpc_suite = [](const GlobalWorkerSettings &server_settings,
	                             const GlobalWorkerSettings &client_settings, TlsMode expected_tls) {
		std::mutex rec_mutex;
		PrepareExchangeRequest recorded_prepare;
		StartStageRequest recorded_stage;
		CancelQueryRequest recorded_cancel;
		CleanupQueryRequest recorded_cleanup;
		PublishRuntimeFilterRequest recorded_publish;
		vector<ExchangeDataRequest> recorded_data;
		vector<ExchangeEosRequest> recorded_eos;
		vector<ExchangeErrorRequest> recorded_err;
		std::atomic<bool> fail_next_heartbeat {false};
		std::atomic<bool> saw_worker_thread_in_handler {false};
		WorkerRpcServer *server_ptr = nullptr;

		WorkerRpcHandlers handlers;
		handlers.on_hello = [](const HelloRequest &req) {
			WorkerProbeResult r;
			r.reachable = true;
			r.advertised_endpoint = "127.0.0.1:7400";
			r.worker_session_id = "worker-sess-1";
			r.protocol_version = "1";
			r.core_build_id = req.caller_core_build_id;
			r.execution_profile_id = req.caller_execution_profile_id;
			r.active_query_count = 3;
			r.catalog_parity = true;
			r.detail = "ok";
			return r;
		};
		handlers.on_prepare_exchange = [&](const PrepareExchangeRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_prepare = req;
		};
		handlers.on_start_stage = [&](const StartStageRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_stage = req;
			StartStageResponse resp;
			resp.ok = true;
			resp.actual_pipeline_graph_digest = "digest-xyz";
			resp.rows_produced = 500;
			resp.bytes_sent = 4096;
			resp.optimizer_invocations = 0;
			RuntimeFilterContributionWire contrib;
			contrib.filter_id = 77;
			contrib.producer_partition = req.output_routing.producer_partition;
			contrib.empty = false;
			contrib.min_val = 10;
			contrib.max_val = 30;
			contrib.keys = {10, 20, 30};
			resp.filter_contributions.push_back(std::move(contrib));
			resp.filter_apply_stats.push_back(RuntimeFilterApplyStats {77, 1000, 120, true});
			return resp;
		};
		handlers.on_exchange_data = [&](const ExchangeDataRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_data.push_back(req);
			// one frame per result, in the order of the enum
			return static_cast<ExchangePushResult>(req.producer_partition);
		};
		handlers.on_exchange_eos = [&](const ExchangeEosRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_eos.push_back(req);
		};
		handlers.on_exchange_error = [&](const ExchangeErrorRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_err.push_back(req);
		};
		handlers.on_cancel_query = [&](const CancelQueryRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_cancel = req;
		};
		handlers.on_heartbeat = [&](const HeartbeatRequest &req) {
			if (server_ptr != nullptr && server_ptr->IsCurrentThreadConnectionWorker()) {
				saw_worker_thread_in_handler.store(true, std::memory_order_release);
			}
			if (fail_next_heartbeat.load()) {
				throw std::runtime_error("simulated heartbeat handler failure");
			}
			HeartbeatResponse resp;
			resp.ok = (req.coordinator_time_ms > 0);
			resp.worker_active_queries = 2;
			return resp;
		};
		handlers.on_publish_runtime_filter = [&](const PublishRuntimeFilterRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_publish = req;
		};
		handlers.on_cleanup_query = [&](const CleanupQueryRequest &req) {
			std::lock_guard<std::mutex> lk(rec_mutex);
			recorded_cleanup = req;
			return CleanupQueryResponse {true};
		};

		TlsMode actual_tls = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), server_settings, actual_tls);
		REQUIRE(actual_tls == expected_tls);

		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server_ptr = &server;
		REQUIRE_FALSE(server.IsCurrentThreadConnectionWorker());
		REQUIRE(server.ActiveTlsMode() == expected_tls);
		server.Start();
		server.Start(); // Idempotent.

		const auto &ep = server.BoundEndpoint();

		// 1. Hello
		HelloRequest hello_req {"core-v2.0.1", "profile-abc"};
		const auto probe = WorkerRpcClient::Hello(ep, client_settings, hello_req);
		REQUIRE(probe.reachable);
		REQUIRE(probe.worker_session_id == "worker-sess-1");
		REQUIRE(probe.core_build_id == "core-v2.0.1");
		REQUIRE(probe.execution_profile_id == "profile-abc");
		REQUIRE(probe.active_query_count == 3);
		REQUIRE(probe.rtt_ms >= 0.0);

		// 2. PrepareExchange
		PrepareExchangeRequest prep_req {"q-1", 10, 2, 4, 16ULL * 1024ULL * 1024ULL};
		WorkerRpcClient::PrepareExchange(ep, client_settings, prep_req);
		{
			std::lock_guard<std::mutex> lk(rec_mutex);
			REQUIRE(recorded_prepare.query_id == "q-1");
			REQUIRE(recorded_prepare.exchange_id == 10);
			REQUIRE(recorded_prepare.partition_id == 2);
			REQUIRE(recorded_prepare.expected_producers == 4);
		}

		// 3. StartStageTask
		StartStageRequest stage_req;
		stage_req.query_id = "q-1";
		stage_req.worker_session_id = "worker-sess-1";
		stage_req.stage_id = 1;
		stage_req.worker_position = 0;
		stage_req.plan_envelope_bytes = {1, 2, 3, 4, 5};
		stage_req.output_routing.kind = StageOutputRoutingKind::HASH_REPARTITION;
		stage_req.output_routing.exchange_id = 10;
		stage_req.output_routing.producer_partition = 0;
		stage_req.output_routing.hash_key_columns = {0, 1};
		stage_req.output_routing.target_endpoints = {ep.canonical};
		stage_req.output_routing.compress_chunks = true;
		stage_req.force_saturation = true;
		stage_req.build_filters.push_back(BuildRuntimeFilterSpec {77, 0, 1, 1024});
		stage_req.probe_filters.push_back(ProbeRuntimeFilterSpec {88, 1, 3000});

		const auto stage_resp = WorkerRpcClient::StartStageTask(ep, client_settings, stage_req);
		REQUIRE(stage_resp.ok);
		REQUIRE(stage_resp.actual_pipeline_graph_digest == "digest-xyz");
		REQUIRE(stage_resp.rows_produced == 500);
		REQUIRE(stage_resp.bytes_sent == 4096);
		REQUIRE(stage_resp.optimizer_invocations == 0);
		REQUIRE(stage_resp.filter_contributions.size() == 1);
		REQUIRE(stage_resp.filter_contributions[0].filter_id == 77);
		REQUIRE(stage_resp.filter_contributions[0].keys == vector<int64_t> {10, 20, 30});
		REQUIRE(stage_resp.filter_apply_stats.size() == 1);
		REQUIRE(stage_resp.filter_apply_stats[0].rows_before == 1000);
		REQUIRE(stage_resp.filter_apply_stats[0].rows_after == 120);
		REQUIRE(stage_resp.filter_apply_stats[0].applied);
		{
			std::lock_guard<std::mutex> lk(rec_mutex);
			REQUIRE(recorded_stage.plan_envelope_bytes == stage_req.plan_envelope_bytes);
			REQUIRE(recorded_stage.output_routing.kind == StageOutputRoutingKind::HASH_REPARTITION);
			REQUIRE(recorded_stage.build_filters.size() == 1);
			REQUIRE(recorded_stage.build_filters[0].filter_id == 77);
			REQUIRE(recorded_stage.probe_filters.size() == 1);
			REQUIRE(recorded_stage.probe_filters[0].filter_id == 88);
		}

		// 3b. PublishRuntimeFilter
		PublishRuntimeFilterRequest pub_req;
		pub_req.query_id = "q-1";
		pub_req.filter_id = 77;
		pub_req.filter_kind = 1;
		pub_req.disabled = false;
		pub_req.complete_empty = false;
		pub_req.has_bounds = true;
		pub_req.min_val = 10;
		pub_req.max_val = 30;
		pub_req.bloom_keys = {10, 20, 30};
		WorkerRpcClient::PublishRuntimeFilter(ep, client_settings, pub_req);
		{
			std::lock_guard<std::mutex> lk(rec_mutex);
			REQUIRE(recorded_publish.query_id == "q-1");
			REQUIRE(recorded_publish.filter_id == 77);
			REQUIRE(recorded_publish.filter_kind == 1);
			REQUIRE(!recorded_publish.disabled);
			REQUIRE(!recorded_publish.complete_empty);
			REQUIRE(recorded_publish.has_bounds);
			REQUIRE(recorded_publish.min_val == 10);
			REQUIRE(recorded_publish.max_val == 30);
			REQUIRE(recorded_publish.bloom_keys == vector<int64_t> {10, 20, 30});
		}

		// 4. CancelQuery & CleanupQuery
		WorkerRpcClient::CancelQuery(ep, client_settings, CancelQueryRequest {"q-1", "timeout"});
		{
			std::lock_guard<std::mutex> lk(rec_mutex);
			REQUIRE(recorded_cancel.query_id == "q-1");
			REQUIRE(recorded_cancel.reason == "timeout");
		}
		const auto cleanup_resp = WorkerRpcClient::CleanupQuery(ep, client_settings, CleanupQueryRequest {"q-1"});
		REQUIRE(cleanup_resp.ok);
		{
			std::lock_guard<std::mutex> lk(rec_mutex);
			REQUIRE(recorded_cleanup.query_id == "q-1");
		}

		// 5. Heartbeat + handler exception -> ERROR_RESP
		const auto hb_resp = WorkerRpcClient::Heartbeat(ep, client_settings, HeartbeatRequest {"q-1", 12345});
		REQUIRE(hb_resp.ok);
		REQUIRE(hb_resp.worker_active_queries == 2);
		REQUIRE(saw_worker_thread_in_handler.load(std::memory_order_acquire));

		fail_next_heartbeat.store(true);
		ExpectThrowsContaining(
		    [&]() { (void)WorkerRpcClient::Heartbeat(ep, client_settings, HeartbeatRequest {"q-1", 12345}); },
		    "simulated heartbeat handler failure");
		fail_next_heartbeat.store(false);

		// 6. PersistentExchangeSender streaming multiple data frames + EOS + Error over persistent connection.
		PersistentExchangeSender sender(client_settings, 5000);
		for (uint32_t seq = 0; seq < 3; seq++) {
			ExchangeDataRequest data_req;
			data_req.query_id = "q-1";
			data_req.exchange_id = 10;
			data_req.partition_id = 0;
			data_req.producer_partition = seq;
			data_req.chunk_frame_bytes = {static_cast<data_t>(seq), 0xAA, 0xBB, 0xCC};
			REQUIRE(sender.SendData(ep.canonical, data_req) == static_cast<ExchangePushResult>(seq));
		}
		ExpectThrowsContaining([&]() { (void)DecodeExchangePushResult({3}); }, "INVALID_PUSH_RESULT");
		sender.SendEos(ep.canonical, ExchangeEosRequest {"q-1", 10, 0, 0});
		sender.SendError(ep.canonical, ExchangeErrorRequest {"q-1", 10, 0, "downstream abort"});

		{
			std::lock_guard<std::mutex> lk(rec_mutex);
			REQUIRE(recorded_data.size() == 3);
			REQUIRE(recorded_data[0].producer_partition == 0);
			REQUIRE(recorded_data[2].producer_partition == 2);
			REQUIRE(recorded_eos.size() == 1);
			REQUIRE(recorded_err.size() == 1);
			REQUIRE(recorded_err[0].reason == "downstream abort");
		}

		// Reconnect cleanly after CloseAll().
		sender.CloseAll();
		sender.SendEos(ep.canonical, ExchangeEosRequest {"q-1", 10, 0, 1});
		REQUIRE(server.HandledRequests() >= 12);

		// Leave `sender` holding an open persistent connection while stopping `server` to prove instant Stop().
		server.Stop();
		sender.CloseAll();
	};

	// Plaintext loopback TCP suite.
	GlobalWorkerSettings plain_settings;
	run_full_rpc_suite(plain_settings, plain_settings, TlsMode::PLAINTEXT_LOOPBACK);

#ifdef DUCKSKEIN_HAS_OPENSSL
	// Real OpenSSL mTLS suite.
	TestMtlsPki pki;
	run_full_rpc_suite(pki.ServerSettings(), pki.ValidClientSettings(), TlsMode::MTLS);
#endif

	// Error edge cases: missing handlers, unknown opcode, unexpected response opcode, and premature server EOF.
	{
		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain_settings, tls_mode);
		WorkerRpcServer empty_server(std::move(listener), WorkerRpcHandlers {});
		empty_server.Start();
		const auto &ep = empty_server.BoundEndpoint();

		ExpectThrowsContaining([&]() { (void)WorkerRpcClient::Hello(ep, plain_settings, HelloRequest {}); },
		                       "UNHANDLED_RPC");
		ExpectThrowsContaining(
		    [&]() { WorkerRpcClient::PrepareExchange(ep, plain_settings, PrepareExchangeRequest {}); },
		    "UNHANDLED_RPC");
		ExpectThrowsContaining(
		    [&]() { (void)WorkerRpcClient::StartStageTask(ep, plain_settings, StartStageRequest {}); },
		    "UNHANDLED_RPC");
		ExpectThrowsContaining([&]() { WorkerRpcClient::CancelQuery(ep, plain_settings, CancelQueryRequest {}); },
		                       "UNHANDLED_RPC");
		ExpectThrowsContaining([&]() { (void)WorkerRpcClient::Heartbeat(ep, plain_settings, HeartbeatRequest {}); },
		                       "UNHANDLED_RPC");
		ExpectThrowsContaining(
		    [&]() { WorkerRpcClient::PublishRuntimeFilter(ep, plain_settings, PublishRuntimeFilterRequest {}); },
		    "UNHANDLED_RPC");
		// CLEANUP_QUERY without a custom handler defaults cleanly to CleanupQueryResponse{true}.
		REQUIRE(WorkerRpcClient::CleanupQuery(ep, plain_settings, CleanupQueryRequest {"q-default-cleanup"}).ok);

		PersistentExchangeSender sender(plain_settings, 5000);
		ExpectThrowsContaining([&]() { sender.SendData(ep.canonical, ExchangeDataRequest {}); }, "UNHANDLED_RPC");
		ExpectThrowsContaining([&]() { sender.SendEos(ep.canonical, ExchangeEosRequest {}); }, "UNHANDLED_RPC");
		ExpectThrowsContaining([&]() { sender.SendError(ep.canonical, ExchangeErrorRequest {}); }, "UNHANDLED_RPC");
		sender.CloseAll();

		// Send unknown RPC opcode directly over raw TcpStream.
		auto raw_stream = TcpClient::Connect(ep, plain_settings, 5000);
		raw_stream->SendRpcFrame(0x1234, 0, {});
		RpcFrame err_resp;
		REQUIRE(raw_stream->RecvRpcFrame(err_resp));
		REQUIRE(err_resp.msg_type == static_cast<uint16_t>(RpcMessageType::ERROR_RESP));
		REQUIRE(DecodeErrorPayload(err_resp.payload).find("UNKNOWN_RPC_TYPE") != string::npos);
		raw_stream->Close();

		empty_server.Stop();
	}

	// Unexpected response opcode and server premature EOF on client side.
	{
		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain_settings, tls_mode);
		const auto bound = listener->BoundEndpoint();

		// Case 1: Server sends wrong opcode (HEARTBEAT_RESP in reply to HELLO_REQ).
		std::future<void> wrong_op_srv = std::async(std::launch::async, [&]() {
			auto s = listener->Accept();
			REQUIRE(s != nullptr);
			RpcFrame req;
			REQUIRE(s->RecvRpcFrame(req));
			s->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0, {});
			s->Close();
		});
		ExpectThrowsContaining([&]() { (void)WorkerRpcClient::Hello(bound, plain_settings, HelloRequest {}); },
		                       "UNEXPECTED_RPC_RESPONSE");
		wrong_op_srv.get();

		// Case 2: Server closes immediately without replying.
		std::future<void> eof_srv = std::async(std::launch::async, [&]() {
			auto s = listener->Accept();
			REQUIRE(s != nullptr);
			RpcFrame req;
			REQUIRE(s->RecvRpcFrame(req));
			s->Close();
		});
		ExpectThrowsContaining([&]() { (void)WorkerRpcClient::Hello(bound, plain_settings, HelloRequest {}); },
		                       "UNEXPECTED_EOF");
		eof_srv.get();
		listener->Stop();
	}
}

TEST_CASE("QueryExchangeHub Runtime Filter storage, wait, cancel, extraction, and pruning",
          "[duckskein][execution][filter][cluster]") {
	// 1. PublishedRuntimeFilter::Matches across all states, bounds, empty, and kinds (DSK-RF-001/002/003).
	{
		PublishedRuntimeFilter not_ready;
		not_ready.state = FilterPublishState::NOT_READY;
		not_ready.complete_empty = true;
		not_ready.has_bounds = true;
		not_ready.min_val = 10;
		not_ready.max_val = 20;
		REQUIRE(not_ready.Matches(-999));
		REQUIRE(not_ready.Matches(15));

		PublishedRuntimeFilter disabled = not_ready;
		disabled.state = FilterPublishState::DISABLED;
		REQUIRE(disabled.Matches(-999));
		REQUIRE(disabled.Matches(999));

		PublishedRuntimeFilter complete_empty;
		complete_empty.state = FilterPublishState::PUBLISHED;
		complete_empty.complete_empty = true;
		REQUIRE(!complete_empty.Matches(0));
		REQUIRE(!complete_empty.Matches(42));

		PublishedRuntimeFilter minmax;
		minmax.state = FilterPublishState::PUBLISHED;
		minmax.kind = RuntimeFilterKind::MIN_MAX;
		minmax.has_bounds = true;
		minmax.min_val = -10;
		minmax.max_val = 25;
		REQUIRE(!minmax.Matches(-11));
		REQUIRE(minmax.Matches(-10));
		REQUIRE(minmax.Matches(0));
		REQUIRE(minmax.Matches(25));
		REQUIRE(!minmax.Matches(26));

		PublishedRuntimeFilter minmax_unbounded;
		minmax_unbounded.state = FilterPublishState::PUBLISHED;
		minmax_unbounded.kind = RuntimeFilterKind::MIN_MAX;
		minmax_unbounded.has_bounds = false;
		REQUIRE(minmax_unbounded.Matches(std::numeric_limits<int64_t>::min()));
		REQUIRE(minmax_unbounded.Matches(std::numeric_limits<int64_t>::max()));

		PublishedRuntimeFilter bloom;
		bloom.state = FilterPublishState::PUBLISHED;
		bloom.kind = RuntimeFilterKind::BLOOM_SET;
		bloom.has_bounds = true;
		bloom.min_val = 10;
		bloom.max_val = 30;
		bloom.bloom_keys = {10, 20, 30};
		REQUIRE(!bloom.Matches(9));
		REQUIRE(bloom.Matches(10));
		REQUIRE(!bloom.Matches(15));
		REQUIRE(bloom.Matches(20));
		REQUIRE(bloom.Matches(30));
		REQUIRE(!bloom.Matches(31));
	}

	// 2. QueryExchangeHub PublishRuntimeFilter, WaitForRuntimeFilter, CancelQuery, and CleanupQuery.
	{
		QueryExchangeHub hub;

		// Input validation on PublishRuntimeFilter.
		PublishRuntimeFilterRequest bad_empty_qid;
		ExpectThrowsContaining([&]() { hub.PublishRuntimeFilter(bad_empty_qid); }, "EMPTY_QUERY_ID");

		PublishRuntimeFilterRequest bad_kind;
		bad_kind.query_id = "q_valid";
		bad_kind.filter_kind = 2;
		ExpectThrowsContaining([&]() { hub.PublishRuntimeFilter(bad_kind); }, "INVALID_RUNTIME_FILTER_KIND");

		// Immediate NO_WAIT miss and short timeout miss both return nullptr (PASS_ALL).
		REQUIRE(hub.WaitForRuntimeFilter("q_miss", 1, DeadlineAfterMs(0)) == nullptr);
		REQUIRE(hub.WaitForRuntimeFilter("q_miss", 1, DeadlineAfterMs(15)) == nullptr);

		// A sub-millisecond budget must be waited out in full, not truncated to zero.
		const auto sub_ms_deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(900);
		REQUIRE(hub.WaitForRuntimeFilter("q_miss", 1, sub_ms_deadline) == nullptr);
		REQUIRE(std::chrono::steady_clock::now() >= sub_ms_deadline);

		// Publish BLOOM_SET, DISABLED, and complete_empty filters across distinct queries and IDs.
		PublishRuntimeFilterRequest pub_bloom;
		pub_bloom.query_id = "q_a";
		pub_bloom.filter_id = 1;
		pub_bloom.filter_kind = 1;
		pub_bloom.has_bounds = true;
		pub_bloom.min_val = 100;
		pub_bloom.max_val = 300;
		pub_bloom.bloom_keys = {100, 200, 300};
		hub.PublishRuntimeFilter(pub_bloom);

		PublishRuntimeFilterRequest pub_disabled;
		pub_disabled.query_id = "q_a";
		pub_disabled.filter_id = 2;
		pub_disabled.filter_kind = 1;
		pub_disabled.disabled = true;
		pub_disabled.bloom_keys = {1, 2, 3};
		hub.PublishRuntimeFilter(pub_disabled);

		PublishRuntimeFilterRequest pub_empty;
		pub_empty.query_id = "q_b";
		pub_empty.filter_id = 1;
		pub_empty.filter_kind = 1;
		pub_empty.complete_empty = true;
		hub.PublishRuntimeFilter(pub_empty);

		auto got_bloom = hub.WaitForRuntimeFilter("q_a", 1, DeadlineAfterMs(0));
		REQUIRE(got_bloom != nullptr);
		REQUIRE(got_bloom->state == FilterPublishState::PUBLISHED);
		REQUIRE(got_bloom->kind == RuntimeFilterKind::BLOOM_SET);
		REQUIRE(got_bloom->Matches(200));
		REQUIRE(!got_bloom->Matches(250));

		auto got_disabled = hub.WaitForRuntimeFilter("q_a", 2, DeadlineAfterMs(0));
		REQUIRE(got_disabled != nullptr);
		REQUIRE(got_disabled->state == FilterPublishState::DISABLED);
		REQUIRE(got_disabled->bloom_keys.empty());
		REQUIRE(got_disabled->Matches(99999));

		auto got_empty = hub.WaitForRuntimeFilter("q_b", 1, DeadlineAfterMs(0));
		REQUIRE(got_empty != nullptr);
		REQUIRE(got_empty->state == FilterPublishState::PUBLISHED);
		REQUIRE(got_empty->complete_empty);
		REQUIRE(!got_empty->Matches(0));

		// Concurrent wait woken by PublishRuntimeFilter (latch-synchronized, zero sleeps).
		constexpr idx_t WAITER_COUNT = 4;
		vector<std::promise<void>> started_promises(WAITER_COUNT);
		vector<std::future<shared_ptr<const PublishedRuntimeFilter>>> wait_futures;
		wait_futures.reserve(WAITER_COUNT);
		for (idx_t i = 0; i < WAITER_COUNT; i++) {
			wait_futures.push_back(std::async(std::launch::async, [&hub, &started_promises, i]() {
				started_promises[i].set_value();
				return hub.WaitForRuntimeFilter("q_async_pub", 7, DeadlineAfterMs(5000));
			}));
		}
		for (auto &p : started_promises) {
			p.get_future().wait();
		}
		PublishRuntimeFilterRequest async_pub;
		async_pub.query_id = "q_async_pub";
		async_pub.filter_id = 7;
		async_pub.filter_kind = 0;
		async_pub.has_bounds = true;
		async_pub.min_val = 5;
		async_pub.max_val = 15;
		hub.PublishRuntimeFilter(async_pub);
		for (auto &f : wait_futures) {
			auto res = f.get();
			REQUIRE(res != nullptr);
			REQUIRE(res->state == FilterPublishState::PUBLISHED);
			REQUIRE(res->Matches(10));
			REQUIRE(!res->Matches(20));
		}

		// Concurrent wait woken immediately by CancelQuery -> returns nullptr without hanging.
		std::promise<void> cancel_waiter_started;
		auto cancel_waiter_fut = std::async(std::launch::async, [&]() {
			cancel_waiter_started.set_value();
			return hub.WaitForRuntimeFilter("q_cancel_rf", 9, DeadlineAfterMs(5000));
		});
		cancel_waiter_started.get_future().wait();
		hub.CancelQuery("q_cancel_rf", "query cancelled");
		REQUIRE(cancel_waiter_fut.get() == nullptr);
		// Already-cancelled query returns nullptr immediately even if timeout_ms > 0.
		REQUIRE(hub.WaitForRuntimeFilter("q_cancel_rf", 9, DeadlineAfterMs(5000)) == nullptr);

		// CleanupQuery removes only the target query's filters and cancelled state.
		hub.CleanupQuery("q_a");
		hub.CleanupQuery("q_cancel_rf");
		REQUIRE(hub.WaitForRuntimeFilter("q_a", 1, DeadlineAfterMs(0)) == nullptr);
		REQUIRE(hub.WaitForRuntimeFilter("q_a", 2, DeadlineAfterMs(0)) == nullptr);
		REQUIRE(hub.WaitForRuntimeFilter("q_b", 1, DeadlineAfterMs(0)) != nullptr);
		// After cleanup, q_cancel_rf is no longer marked cancelled and can accept a new filter.
		PublishRuntimeFilterRequest reused_pub;
		reused_pub.query_id = "q_cancel_rf";
		reused_pub.filter_id = 9;
		reused_pub.filter_kind = 0;
		reused_pub.has_bounds = true;
		reused_pub.min_val = 1;
		reused_pub.max_val = 2;
		hub.PublishRuntimeFilter(reused_pub);
		REQUIRE(hub.WaitForRuntimeFilter("q_cancel_rf", 9, DeadlineAfterMs(0)) != nullptr);
	}

	// 3. ExtractRuntimeFilterContribution across all supported integer/date types, NULLs, overflow, and unsupported.
	{
		// Out-of-range key_column_idx throws.
		DataChunk one_col;
		one_col.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 2);
		one_col.SetChildCardinality(0);
		RuntimeFilterContributionWire bad_col_contrib;
		unordered_set<int64_t> bad_col_seen;
		ExpectThrowsContaining(
		    [&]() { ExtractRuntimeFilterContribution(one_col, 1, 16, bad_col_contrib, bad_col_seen); },
		    "FILTER_KEY_OUT_OF_RANGE");

		// Empty (0-row) chunk on valid type leaves contribution untouched.
		ExtractRuntimeFilterContribution(one_col, 0, 16, bad_col_contrib, bad_col_seen);
		REQUIRE(bad_col_contrib.empty);
		REQUIRE(!bad_col_contrib.overflowed);
		REQUIRE(bad_col_contrib.keys.empty());

		// Helper verifying both ExtractRuntimeFilterContribution and ApplyRuntimeFilterToChunk for a given numeric
		// type.
		auto verify_typed_roundtrip = [](const LogicalType &type, const vector<int64_t> &raw_vals,
		                                 const vector<bool> &is_null, int64_t expected_min, int64_t expected_max,
		                                 const vector<int64_t> &filter_keep_keys,
		                                 const vector<int64_t> &expected_surviving_keys) {
			const idx_t n = raw_vals.size();
			DataChunk chunk;
			chunk.Initialize(Allocator::DefaultAllocator(), {type, LogicalType::VARCHAR}, n);
			for (idx_t r = 0; r < n; r++) {
				if (is_null[r]) {
					FlatVector::SetNull(chunk.data[0], r, true);
				} else {
					switch (type.id()) {
					case LogicalTypeId::TINYINT:
						FlatVector::GetDataMutable<int8_t>(chunk.data[0])[r] = static_cast<int8_t>(raw_vals[r]);
						break;
					case LogicalTypeId::SMALLINT:
						FlatVector::GetDataMutable<int16_t>(chunk.data[0])[r] = static_cast<int16_t>(raw_vals[r]);
						break;
					case LogicalTypeId::INTEGER:
						FlatVector::GetDataMutable<int32_t>(chunk.data[0])[r] = static_cast<int32_t>(raw_vals[r]);
						break;
					case LogicalTypeId::BIGINT:
						FlatVector::GetDataMutable<int64_t>(chunk.data[0])[r] = raw_vals[r];
						break;
					case LogicalTypeId::UTINYINT:
						FlatVector::GetDataMutable<uint8_t>(chunk.data[0])[r] = static_cast<uint8_t>(raw_vals[r]);
						break;
					case LogicalTypeId::USMALLINT:
						FlatVector::GetDataMutable<uint16_t>(chunk.data[0])[r] = static_cast<uint16_t>(raw_vals[r]);
						break;
					case LogicalTypeId::UINTEGER:
						FlatVector::GetDataMutable<uint32_t>(chunk.data[0])[r] = static_cast<uint32_t>(raw_vals[r]);
						break;
					case LogicalTypeId::DATE:
						FlatVector::GetDataMutable<date_t>(chunk.data[0])[r] =
						    date_t(static_cast<int32_t>(raw_vals[r]));
						break;
					default:
						FAIL("Unexpected test type");
					}
				}
				FlatVector::GetDataMutable<string_t>(chunk.data[1])[r] =
				    StringVector::AddString(chunk.data[1], "row_" + std::to_string(r));
			}
			chunk.SetChildCardinality(n);

			RuntimeFilterContributionWire contrib;
			unordered_set<int64_t> seen;
			ExtractRuntimeFilterContribution(chunk, 0, 1024, contrib, seen);
			REQUIRE(!contrib.empty);
			REQUIRE(!contrib.overflowed);
			REQUIRE(contrib.min_val == expected_min);
			REQUIRE(contrib.max_val == expected_max);
			REQUIRE(contrib.keys.size() == seen.size());

			PublishedRuntimeFilter filter;
			filter.state = FilterPublishState::PUBLISHED;
			filter.kind = RuntimeFilterKind::BLOOM_SET;
			filter.has_bounds = true;
			filter.min_val = *std::min_element(filter_keep_keys.begin(), filter_keep_keys.end());
			filter.max_val = *std::max_element(filter_keep_keys.begin(), filter_keep_keys.end());
			for (int64_t k : filter_keep_keys) {
				filter.bloom_keys.insert(k);
			}

			DataChunk out_chunk;
			const idx_t surviving = ApplyRuntimeFilterToChunk(chunk, 0, filter, out_chunk);
			REQUIRE(surviving == expected_surviving_keys.size());
			REQUIRE(out_chunk.size() == surviving);
			for (idx_t i = 0; i < surviving; i++) {
				const auto val = out_chunk.GetValue(0, i);
				REQUIRE(!val.IsNull());
				const int64_t actual = (type.id() == LogicalTypeId::DATE)
				                           ? static_cast<int64_t>(val.GetValue<date_t>().days)
				                           : val.GetValue<int64_t>();
				REQUIRE(actual == expected_surviving_keys[i]);
			}
		};

		verify_typed_roundtrip(LogicalType::TINYINT, {-128, 0, 127, -128, 5}, {false, true, false, false, false}, -128,
		                       127, {-128, 5}, {-128, -128, 5});
		verify_typed_roundtrip(LogicalType::SMALLINT, {-30000, 100, 30000}, {false, false, true}, -30000, 100, {100},
		                       {100});
		verify_typed_roundtrip(LogicalType::INTEGER, {-100000, 42, 100000}, {false, false, false}, -100000, 100000,
		                       {-100000, 100000}, {-100000, 100000});
		verify_typed_roundtrip(
		    LogicalType::BIGINT, {std::numeric_limits<int64_t>::min(), 0, std::numeric_limits<int64_t>::max()},
		    {false, true, false}, std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max(),
		    {std::numeric_limits<int64_t>::max()}, {std::numeric_limits<int64_t>::max()});
		verify_typed_roundtrip(LogicalType::UTINYINT, {0, 200, 255}, {false, false, false}, 0, 255, {0, 255}, {0, 255});
		verify_typed_roundtrip(LogicalType::USMALLINT, {10, 65535, 10}, {false, false, false}, 10, 65535, {65535},
		                       {65535});
		verify_typed_roundtrip(LogicalType::UINTEGER, {1, 4294967295LL, 99}, {false, false, true}, 1, 4294967295LL,
		                       {4294967295LL}, {4294967295LL});
		verify_typed_roundtrip(LogicalType::DATE, {-365, 0, 19700, 20000}, {false, true, false, false}, -365, 20000,
		                       {-365, 19700}, {-365, 19700});

		// All-NULL chunk keeps empty = true; MIN_MAX mode (max_bloom_entries == 0) tracks bounds only.
		DataChunk null_chunk;
		null_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT}, 3);
		for (idx_t r = 0; r < 3; r++) {
			FlatVector::SetNull(null_chunk.data[0], r, true);
		}
		null_chunk.SetChildCardinality(3);
		RuntimeFilterContributionWire null_contrib;
		unordered_set<int64_t> null_seen;
		ExtractRuntimeFilterContribution(null_chunk, 0, 10, null_contrib, null_seen);
		REQUIRE(null_contrib.empty);
		REQUIRE(!null_contrib.overflowed);
		REQUIRE(null_contrib.keys.empty());

		// Deduplication + bloom overflow transition preserves exact min/max across subsequent rows and chunks.
		DataChunk ov_chunk1;
		ov_chunk1.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT}, 5);
		auto *ov1 = FlatVector::GetDataMutable<int64_t>(ov_chunk1.data[0]);
		ov1[0] = 20;
		ov1[1] = 20; // duplicate: must not count against max_bloom_entries
		ov1[2] = 10;
		ov1[3] = 30; // 3rd distinct key -> exceeds max_bloom_entries = 2
		ov1[4] = -5; // post-overflow row still updates min_val
		ov_chunk1.SetChildCardinality(5);

		RuntimeFilterContributionWire ov_contrib;
		unordered_set<int64_t> ov_seen;
		ExtractRuntimeFilterContribution(ov_chunk1, 0, 2, ov_contrib, ov_seen);
		REQUIRE(!ov_contrib.empty);
		REQUIRE(ov_contrib.overflowed);
		REQUIRE(ov_contrib.keys.empty());
		REQUIRE(ov_seen.empty());
		REQUIRE(ov_contrib.min_val == -5);
		REQUIRE(ov_contrib.max_val == 30);

		// MIN_MAX extraction (max_bloom_entries == 0) tracks bounds without overflow or keys.
		RuntimeFilterContributionWire mm_contrib;
		unordered_set<int64_t> mm_seen;
		ExtractRuntimeFilterContribution(ov_chunk1, 0, 0, mm_contrib, mm_seen);
		REQUIRE(!mm_contrib.empty);
		REQUIRE(!mm_contrib.overflowed);
		REQUIRE(mm_contrib.keys.empty());
		REQUIRE(mm_contrib.min_val == -5);
		REQUIRE(mm_contrib.max_val == 30);

		// Unsupported column type (VARCHAR) marks overflowed=true and clears existing keys (even on 0-row chunk).
		DataChunk str_chunk;
		str_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 2);
		FlatVector::GetDataMutable<string_t>(str_chunk.data[0])[0] = StringVector::AddString(str_chunk.data[0], "abc");
		FlatVector::GetDataMutable<string_t>(str_chunk.data[0])[1] = StringVector::AddString(str_chunk.data[0], "def");
		str_chunk.SetChildCardinality(2);
		RuntimeFilterContributionWire str_contrib;
		str_contrib.keys = {1, 2};
		unordered_set<int64_t> str_seen = {1, 2};
		ExtractRuntimeFilterContribution(str_chunk, 0, 100, str_contrib, str_seen);
		REQUIRE(str_contrib.overflowed);
		REQUIRE(str_contrib.keys.empty());
		REQUIRE(str_seen.empty());

		// Constant vector and Dictionary (sliced) vector extraction & pruning.
		DataChunk const_chunk;
		const_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 4);
		const_chunk.data[0].Reference(Value::INTEGER(42), count_t(4));
		const_chunk.SetChildCardinality(4);
		RuntimeFilterContributionWire const_contrib;
		unordered_set<int64_t> const_seen;
		ExtractRuntimeFilterContribution(const_chunk, 0, 10, const_contrib, const_seen);
		REQUIRE(!const_contrib.empty);
		REQUIRE(const_contrib.min_val == 42);
		REQUIRE(const_contrib.max_val == 42);
		REQUIRE(const_contrib.keys == vector<int64_t> {42});

		DataChunk sliced_chunk;
		sliced_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 4);
		auto *sdata = FlatVector::GetDataMutable<int32_t>(sliced_chunk.data[0]);
		sdata[0] = 1;
		sdata[1] = 2;
		sdata[2] = 3;
		sdata[3] = 4;
		sliced_chunk.SetChildCardinality(4);
		SelectionVector dict_sel(2);
		dict_sel.set_index(0, 3);
		dict_sel.set_index(1, 1);
		sliced_chunk.Slice(dict_sel, 2);

		PublishedRuntimeFilter slice_filter;
		slice_filter.state = FilterPublishState::PUBLISHED;
		slice_filter.kind = RuntimeFilterKind::BLOOM_SET;
		slice_filter.bloom_keys = {4};
		DataChunk slice_out;
		REQUIRE(ApplyRuntimeFilterToChunk(sliced_chunk, 0, slice_filter, slice_out) == 1);
		REQUIRE(slice_out.GetValue(0, 0).GetValue<int32_t>() == 4);
	}

	// 4. ApplyRuntimeFilterToChunk edge cases: out-of-range, empty input, NOT_READY/DISABLED, complete_empty,
	// 0 surviving, 100% surviving, reused out_chunk, and unsupported type fail-open.
	{
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER, LogicalType::BIGINT}, 4);
		auto *k = FlatVector::GetDataMutable<int32_t>(chunk.data[0]);
		auto *v = FlatVector::GetDataMutable<int64_t>(chunk.data[1]);
		for (idx_t r = 0; r < 4; r++) {
			k[r] = static_cast<int32_t>(r * 10);
			v[r] = static_cast<int64_t>(r * 100);
		}
		chunk.SetChildCardinality(4);

		PublishedRuntimeFilter active_filter;
		active_filter.state = FilterPublishState::PUBLISHED;
		active_filter.kind = RuntimeFilterKind::MIN_MAX;
		active_filter.has_bounds = true;
		active_filter.min_val = 0;
		active_filter.max_val = 100;

		DataChunk out_chunk;
		ExpectThrowsContaining([&]() { (void)ApplyRuntimeFilterToChunk(chunk, 2, active_filter, out_chunk); },
		                       "FILTER_KEY_OUT_OF_RANGE");

		// 100% surviving rows fast-copy path (initializes uninitialized out_chunk).
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, active_filter, out_chunk) == 4);
		REQUIRE(out_chunk.size() == 4);
		REQUIRE(out_chunk.GetValue(0, 3).GetValue<int32_t>() == 30);
		REQUIRE(out_chunk.GetValue(1, 3).GetValue<int64_t>() == 300);

		// Reuse already-initialized out_chunk with NOT_READY and DISABLED (PASS_ALL).
		PublishedRuntimeFilter disabled_filter;
		disabled_filter.state = FilterPublishState::DISABLED;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, disabled_filter, out_chunk) == 4);
		REQUIRE(out_chunk.size() == 4);

		// complete_empty prunes all rows and resets out_chunk.
		PublishedRuntimeFilter empty_filter;
		empty_filter.state = FilterPublishState::PUBLISHED;
		empty_filter.complete_empty = true;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, empty_filter, out_chunk) == 0);
		REQUIRE(out_chunk.size() == 0);

		// 0 surviving rows from non-empty range mismatch.
		PublishedRuntimeFilter disjoint_filter;
		disjoint_filter.state = FilterPublishState::PUBLISHED;
		disjoint_filter.kind = RuntimeFilterKind::MIN_MAX;
		disjoint_filter.has_bounds = true;
		disjoint_filter.min_val = 500;
		disjoint_filter.max_val = 600;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, disjoint_filter, out_chunk) == 0);
		REQUIRE(out_chunk.size() == 0);

		// Empty input chunk (0 rows).
		DataChunk empty_in;
		empty_in.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER, LogicalType::BIGINT}, 4);
		empty_in.SetChildCardinality(0);
		REQUIRE(ApplyRuntimeFilterToChunk(empty_in, 0, active_filter, out_chunk) == 0);
		REQUIRE(out_chunk.size() == 0);

		// Unsupported key type (VARCHAR) fails open and copies all rows even when out_chunk had a different schema.
		DataChunk str_in;
		str_in.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 2);
		FlatVector::GetDataMutable<string_t>(str_in.data[0])[0] = StringVector::AddString(str_in.data[0], "hello");
		FlatVector::GetDataMutable<string_t>(str_in.data[0])[1] = StringVector::AddString(str_in.data[0], "world");
		str_in.SetChildCardinality(2);
		REQUIRE(ApplyRuntimeFilterToChunk(str_in, 0, disjoint_filter, out_chunk) == 2);
		REQUIRE(out_chunk.size() == 2);
		REQUIRE(out_chunk.GetValue(0, 0).ToString() == "hello");
		REQUIRE(out_chunk.GetValue(0, 1).ToString() == "world");

		// Same column count (1) but different column type (VARCHAR -> INTEGER) triggers out_chunk reinitialization.
		DataChunk int_in;
		int_in.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 2);
		FlatVector::GetDataMutable<int32_t>(int_in.data[0])[0] = 10;
		FlatVector::GetDataMutable<int32_t>(int_in.data[0])[1] = 20;
		int_in.SetChildCardinality(2);
		REQUIRE(ApplyRuntimeFilterToChunk(int_in, 0, active_filter, out_chunk) == 2);
		REQUIRE(out_chunk.size() == 2);
		REQUIRE(out_chunk.GetValue(0, 1).GetValue<int32_t>() == 20);
	}
}

TEST_CASE("Universal-type adaptive Runtime Filter accumulation, promotion, and chunk pruning",
          "[duckskein][execution][filter][cluster]") {
	// 1. Type support and min/max capability classification.
	{
		for (const auto &t : vector<LogicalType> {
		         LogicalType::TINYINT, LogicalType::SMALLINT, LogicalType::INTEGER, LogicalType::BIGINT,
		         LogicalType::UTINYINT, LogicalType::USMALLINT, LogicalType::UINTEGER, LogicalType::DATE,
		         LogicalType::TIME, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_S, LogicalType::TIMESTAMP_MS,
		         LogicalType::TIMESTAMP_NS, LogicalType::TIMESTAMP_TZ, LogicalType::DECIMAL(4, 2),
		         LogicalType::DECIMAL(9, 2), LogicalType::DECIMAL(18, 4)}) {
			INFO("Checking min/max-capable type: " << t.ToString());
			REQUIRE(IsRuntimeFilterTypeSupported(t));
			REQUIRE(RuntimeFilterTypeSupportsMinMax(t));
		}

		for (const auto &t : vector<LogicalType> {LogicalType::UBIGINT, LogicalType::HUGEINT,
		                                          LogicalType::DECIMAL(30, 2), LogicalType::VARCHAR}) {
			INFO("Checking bloom-only type: " << t.ToString());
			REQUIRE(IsRuntimeFilterTypeSupported(t));
			REQUIRE_FALSE(RuntimeFilterTypeSupportsMinMax(t));
		}

		// Non-binary collated VARCHAR and unsupported types are rejected safely.
		REQUIRE_FALSE(IsRuntimeFilterTypeSupported(LogicalType::VARCHAR_COLLATION("NOCASE")));
		REQUIRE_FALSE(IsRuntimeFilterTypeSupported(LogicalType::FLOAT));
		REQUIRE_FALSE(IsRuntimeFilterTypeSupported(LogicalType::DOUBLE));
		REQUIRE_FALSE(IsRuntimeFilterTypeSupported(LogicalType::BOOLEAN));
		REQUIRE_FALSE(IsRuntimeFilterTypeSupported(LogicalType::BLOB));
	}

	// 2. End-to-end adaptive accumulation -> merger -> QueryExchangeHub -> chunk pruning across universal types.
	auto build_and_publish = [](QueryExchangeHub &hub, const string &qid, uint32_t fid, const DataChunk &build_chunk,
	                            idx_t col_idx, uint32_t in_set_limit = 1024, uint64_t max_bloom_ndv = 500000,
	                            uint32_t bloom_blocks = 256) {
		RuntimeFilterBuildAccumulator acc;
		acc.spec.filter_id = fid;
		acc.spec.key_column_idx = static_cast<uint32_t>(col_idx);
		acc.spec.filter_kind = 1;
		acc.spec.in_set_limit = in_set_limit;
		acc.spec.max_bloom_entries = max_bloom_ndv;
		acc.spec.bloom_num_blocks = bloom_blocks;
		acc.contrib.filter_id = fid;
		acc.contrib.producer_partition = 0;

		AccumulateRuntimeFilterChunk(build_chunk, col_idx, acc);
		FinalizeRuntimeFilterAccumulator(acc);

		const bool supports_mm = RuntimeFilterTypeSupportsMinMax(build_chunk.data[col_idx].GetType());
		AdaptiveRuntimeFilterMerger merger(1, bloom_blocks, in_set_limit, max_bloom_ndv, supports_mm);
		AdaptiveFilterContribution mc;
		mc.producer_partition = 0;
		mc.empty = acc.contrib.empty;
		mc.has_bounds = acc.contrib.has_bounds;
		mc.min_val = acc.contrib.min_val;
		mc.max_val = acc.contrib.max_val;
		mc.distinct_count = acc.contrib.distinct_count;
		mc.is_string_key = acc.contrib.is_string_key;
		mc.exact_int_keys = acc.contrib.keys;
		mc.exact_string_keys = acc.contrib.string_keys;
		mc.bloom_bytes = acc.contrib.bloom_bytes;
		mc.saturated = acc.contrib.overflowed;
		merger.SubmitWorkerContribution(mc);

		PublishRuntimeFilterRequest pub;
		pub.query_id = qid;
		pub.filter_id = fid;
		pub.filter_kind = 1;
		pub.effective_mode = static_cast<uint8_t>(merger.GetEffectiveMode());
		pub.disabled = (merger.GetState() == FilterPublishState::DISABLED);
		pub.complete_empty = (merger.GetEffectiveMode() == AdaptiveFilterMode::COMPLETE_EMPTY);
		pub.has_bounds = merger.GetMinMaxBounds(pub.min_val, pub.max_val);
		pub.bloom_keys = merger.GetExactIntKeys();
		pub.string_keys = merger.GetExactStringKeys();
		pub.bloom_bytes = merger.GetBloomBytes();
		hub.PublishRuntimeFilter(pub);
		auto published = hub.WaitForRuntimeFilter(qid, fid, DeadlineAfterMs(0));
		REQUIRE(published != nullptr);
		return published;
	};

	QueryExchangeHub hub;

	// 2a. UBIGINT (including values > INT64_MAX) via SplitBlockBloomFilter.
	{
		const uint64_t hi1 = static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 10ULL;
		const uint64_t hi2 = std::numeric_limits<uint64_t>::max();
		DataChunk build;
		build.Initialize(Allocator::DefaultAllocator(), {LogicalType::UBIGINT}, 3);
		FlatVector::GetDataMutable<uint64_t>(build.data[0])[0] = hi1;
		FlatVector::GetDataMutable<uint64_t>(build.data[0])[1] = hi2;
		FlatVector::SetNull(build.data[0], 2, true);
		build.SetChildCardinality(3);

		auto rf = build_and_publish(hub, "q_u64", 1, build, 0);
		REQUIRE(rf->effective_mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		REQUIRE(rf->MatchesUInt64(hi1));
		REQUIRE(rf->MatchesUInt64(hi2));

		DataChunk probe;
		probe.Initialize(Allocator::DefaultAllocator(), {LogicalType::UBIGINT}, 5);
		FlatVector::GetDataMutable<uint64_t>(probe.data[0])[0] = hi1;
		FlatVector::GetDataMutable<uint64_t>(probe.data[0])[1] = 42ULL;
		FlatVector::GetDataMutable<uint64_t>(probe.data[0])[2] = hi2;
		FlatVector::GetDataMutable<uint64_t>(probe.data[0])[3] = hi1 + 1ULL;
		FlatVector::SetNull(probe.data[0], 4, true);
		probe.SetChildCardinality(5);

		DataChunk out;
		const idx_t kept = ApplyRuntimeFilterToChunk(probe, 0, *rf, out);
		REQUIRE(kept == 2);
		REQUIRE(out.GetValue(0, 0).GetValue<uint64_t>() == hi1);
		REQUIRE(out.GetValue(0, 1).GetValue<uint64_t>() == hi2);
	}

	// 2b. HUGEINT & DECIMAL(30, 2) (INT128) via SplitBlockBloomFilter.
	{
		const hugeint_t big_pos(123456789LL, 987654321ULL);
		const hugeint_t big_neg(-987654321LL, 123456789ULL);
		for (const auto &t : vector<LogicalType> {LogicalType::HUGEINT, LogicalType::DECIMAL(30, 2)}) {
			DataChunk build;
			build.Initialize(Allocator::DefaultAllocator(), {t}, 3);
			FlatVector::GetDataMutable<hugeint_t>(build.data[0])[0] = big_pos;
			FlatVector::GetDataMutable<hugeint_t>(build.data[0])[1] = big_neg;
			FlatVector::SetNull(build.data[0], 2, true);
			build.SetChildCardinality(3);

			auto rf = build_and_publish(hub, "q_i128_" + t.ToString(), 2, build, 0);
			REQUIRE(rf->effective_mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
			REQUIRE(rf->MatchesHugeint(big_pos));
			REQUIRE(rf->MatchesHugeint(big_neg));

			DataChunk probe;
			probe.Initialize(Allocator::DefaultAllocator(), {t}, 4);
			FlatVector::GetDataMutable<hugeint_t>(probe.data[0])[0] = big_neg;
			FlatVector::GetDataMutable<hugeint_t>(probe.data[0])[1] = hugeint_t(1, 1);
			FlatVector::GetDataMutable<hugeint_t>(probe.data[0])[2] = big_pos;
			FlatVector::SetNull(probe.data[0], 3, true);
			probe.SetChildCardinality(4);

			DataChunk out;
			const idx_t kept = ApplyRuntimeFilterToChunk(probe, 0, *rf, out);
			REQUIRE(kept == 2);
		}
	}

	// 2c. Temporal types (TIME, TIMESTAMP, TIMESTAMP_S, TIMESTAMP_MS, TIMESTAMP_NS, TIMESTAMP_TZ) and
	//     DECIMAL(4,2) [INT16], DECIMAL(9,2) [INT32], DECIMAL(18,2) [INT64].
	{
		auto verify_i64_backed = [&](const LogicalType &t, const string &qid) {
			DataChunk build;
			build.Initialize(Allocator::DefaultAllocator(), {t}, 3);
			if (t.id() == LogicalTypeId::DECIMAL && t.InternalType() == PhysicalType::INT16) {
				FlatVector::GetDataMutable<int16_t>(build.data[0])[0] = 100;
				FlatVector::GetDataMutable<int16_t>(build.data[0])[1] = 300;
			} else if (t.id() == LogicalTypeId::DECIMAL && t.InternalType() == PhysicalType::INT32) {
				FlatVector::GetDataMutable<int32_t>(build.data[0])[0] = 100;
				FlatVector::GetDataMutable<int32_t>(build.data[0])[1] = 300;
			} else {
				FlatVector::GetDataMutable<int64_t>(build.data[0])[0] = 100;
				FlatVector::GetDataMutable<int64_t>(build.data[0])[1] = 300;
			}
			FlatVector::SetNull(build.data[0], 2, true);
			build.SetChildCardinality(3);

			auto rf = build_and_publish(hub, qid, 3, build, 0);
			REQUIRE(rf->effective_mode == AdaptiveFilterMode::EXACT_IN_SET);
			REQUIRE(rf->has_bounds);
			REQUIRE(rf->min_val == 100);
			REQUIRE(rf->max_val == 300);

			DataChunk probe;
			probe.Initialize(Allocator::DefaultAllocator(), {t}, 4);
			if (t.id() == LogicalTypeId::DECIMAL && t.InternalType() == PhysicalType::INT16) {
				FlatVector::GetDataMutable<int16_t>(probe.data[0])[0] = 100;
				FlatVector::GetDataMutable<int16_t>(probe.data[0])[1] = 200;
				FlatVector::GetDataMutable<int16_t>(probe.data[0])[2] = 300;
			} else if (t.id() == LogicalTypeId::DECIMAL && t.InternalType() == PhysicalType::INT32) {
				FlatVector::GetDataMutable<int32_t>(probe.data[0])[0] = 100;
				FlatVector::GetDataMutable<int32_t>(probe.data[0])[1] = 200;
				FlatVector::GetDataMutable<int32_t>(probe.data[0])[2] = 300;
			} else {
				FlatVector::GetDataMutable<int64_t>(probe.data[0])[0] = 100;
				FlatVector::GetDataMutable<int64_t>(probe.data[0])[1] = 200;
				FlatVector::GetDataMutable<int64_t>(probe.data[0])[2] = 300;
			}
			FlatVector::SetNull(probe.data[0], 3, true);
			probe.SetChildCardinality(4);

			DataChunk out;
			REQUIRE(ApplyRuntimeFilterToChunk(probe, 0, *rf, out) == 2);
		};

		verify_i64_backed(LogicalType::TIME, "q_time");
		verify_i64_backed(LogicalType::TIMESTAMP, "q_ts");
		verify_i64_backed(LogicalType::TIMESTAMP_S, "q_tss");
		verify_i64_backed(LogicalType::TIMESTAMP_MS, "q_tsms");
		verify_i64_backed(LogicalType::TIMESTAMP_NS, "q_tsns");
		verify_i64_backed(LogicalType::TIMESTAMP_TZ, "q_tstz");
		verify_i64_backed(LogicalType::DECIMAL(4, 2), "q_dec16");
		verify_i64_backed(LogicalType::DECIMAL(9, 2), "q_dec32");
		verify_i64_backed(LogicalType::DECIMAL(18, 2), "q_dec64");
	}

	// 2d. VARCHAR EXACT_IN_SET, local promotion to SPLIT_BLOCK_BLOOM, long (>4096B) string promotion, CONSTANT & DICT.
	{
		DataChunk str_build;
		str_build.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 4);
		FlatVector::GetDataMutable<string_t>(str_build.data[0])[0] =
		    StringVector::AddString(str_build.data[0], "alpha");
		FlatVector::GetDataMutable<string_t>(str_build.data[0])[1] =
		    StringVector::AddString(str_build.data[0], "gamma");
		FlatVector::GetDataMutable<string_t>(str_build.data[0])[2] =
		    StringVector::AddString(str_build.data[0], "alpha");
		FlatVector::SetNull(str_build.data[0], 3, true);
		str_build.SetChildCardinality(4);

		// EXACT_IN_SET mode (2 distinct <= limit 16).
		auto rf_exact = build_and_publish(hub, "q_str_exact", 10, str_build, 0, /*in_set_limit=*/16);
		REQUIRE(rf_exact->effective_mode == AdaptiveFilterMode::EXACT_IN_SET);
		REQUIRE(rf_exact->string_keys.size() == 2);

		DataChunk str_probe;
		str_probe.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 4);
		FlatVector::GetDataMutable<string_t>(str_probe.data[0])[0] =
		    StringVector::AddString(str_probe.data[0], "alpha");
		FlatVector::GetDataMutable<string_t>(str_probe.data[0])[1] = StringVector::AddString(str_probe.data[0], "beta");
		FlatVector::GetDataMutable<string_t>(str_probe.data[0])[2] =
		    StringVector::AddString(str_probe.data[0], "gamma");
		FlatVector::SetNull(str_probe.data[0], 3, true);
		str_probe.SetChildCardinality(4);

		DataChunk out;
		REQUIRE(ApplyRuntimeFilterToChunk(str_probe, 0, *rf_exact, out) == 2);
		REQUIRE(out.GetValue(0, 0).ToString() == "alpha");
		REQUIRE(out.GetValue(0, 1).ToString() == "gamma");

		// Local promotion to SPLIT_BLOCK_BLOOM when distinct strings exceed in_set_limit = 1.
		auto rf_bloom = build_and_publish(hub, "q_str_bloom", 11, str_build, 0, /*in_set_limit=*/1);
		REQUIRE(rf_bloom->effective_mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		REQUIRE(rf_bloom->string_keys.empty());
		REQUIRE(rf_bloom->bloom_filter.IsInitialized());
		REQUIRE(ApplyRuntimeFilterToChunk(str_probe, 0, *rf_bloom, out) == 2);

		// Oversized (> 4096 bytes) string promotes directly to SplitBlockBloomFilter so wire limits stay satisfied.
		const string long_key(5000, 'L');
		DataChunk long_build;
		long_build.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 1);
		FlatVector::GetDataMutable<string_t>(long_build.data[0])[0] =
		    StringVector::AddString(long_build.data[0], long_key);
		long_build.SetChildCardinality(1);
		auto rf_long = build_and_publish(hub, "q_str_long", 12, long_build, 0, /*in_set_limit=*/1024);
		REQUIRE(rf_long->effective_mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		REQUIRE(rf_long->MatchesString(string_t(long_key)));

		// CONSTANT vector and DICTIONARY (sliced) vector pruning on VARCHAR.
		DataChunk const_str;
		const_str.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 3);
		const_str.data[0].Reference(Value("gamma"), count_t(3));
		const_str.SetChildCardinality(3);
		REQUIRE(ApplyRuntimeFilterToChunk(const_str, 0, *rf_bloom, out) == 3);

		SelectionVector dict_sel(2);
		dict_sel.set_index(0, 1); // "beta"
		dict_sel.set_index(1, 2); // "gamma"
		str_probe.Slice(dict_sel, 2);
		REQUIRE(ApplyRuntimeFilterToChunk(str_probe, 0, *rf_exact, out) == 1);
		REQUIRE(out.GetValue(0, 0).ToString() == "gamma");
	}

	// 2e. Local integer saturation preserves min/max bounds for MIN_MAX degradation; invalid Hub publications throw.
	{
		DataChunk big_int;
		big_int.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 20);
		auto *ptr = FlatVector::GetDataMutable<int32_t>(big_int.data[0]);
		for (idx_t i = 0; i < 20; i++) {
			ptr[i] = static_cast<int32_t>(100 + i * 5);
		}
		big_int.SetChildCardinality(20);

		auto rf_degraded = build_and_publish(hub, "q_sat_mm", 20, big_int, 0, /*in_set_limit=*/4, /*max_bloom_ndv=*/10);
		REQUIRE(rf_degraded->state == FilterPublishState::PUBLISHED);
		REQUIRE(rf_degraded->effective_mode == AdaptiveFilterMode::MIN_MAX);
		REQUIRE(rf_degraded->has_bounds);
		REQUIRE(rf_degraded->min_val == 100);
		REQUIRE(rf_degraded->max_val == 195);

		PublishRuntimeFilterRequest bad_mode_pub;
		bad_mode_pub.query_id = "q_bad";
		bad_mode_pub.effective_mode = 99;
		ExpectThrowsContaining([&]() { hub.PublishRuntimeFilter(bad_mode_pub); }, "INVALID_RUNTIME_FILTER_MODE");

		PublishRuntimeFilterRequest bad_bloom_pub;
		bad_bloom_pub.query_id = "q_bad";
		bad_bloom_pub.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		bad_bloom_pub.bloom_bytes = {0x01, 0x02, 0x03};
		ExpectThrowsContaining([&]() { hub.PublishRuntimeFilter(bad_bloom_pub); }, "INVALID_BLOOM_FILTER");
	}
}

TEST_CASE("TryPushRuntimeFilterToTableScan Parquet row-group pushdown and fail-open guards",
          "[duckskein][execution][filter][cluster]") {
	ScopedTempDir temp_dir("duckskein_rf_scan_pushdown");
	const string parquet_path = temp_dir.FilePath("fact.parquet");

	DuckDB db(nullptr);
	Connection con(db);
	{
		auto res = con.Query("COPY ("
		                     "SELECT i::INTEGER AS k, "
		                     "       (i * 10)::BIGINT AS v, "
		                     "       ('cat_' || (i % 20)::VARCHAR) AS s, "
		                     "       (DATE '2024-01-01' + CAST(i AS INTEGER)) AS d, "
		                     "       CAST(i AS DECIMAL(10, 2)) AS dec_val, "
		                     "       (i * 0.5)::DOUBLE AS dbl "
		                     "FROM range(5000) t(i)"
		                     ") TO '" +
		                     parquet_path + "' (FORMAT PARQUET, ROW_GROUP_SIZE 1000)");
		REQUIRE(res != nullptr);
		INFO(res->GetError());
		REQUIRE_FALSE(res->HasError());
	}

	// Capture reference DATE raw days for k=500 and k=599 directly from DuckDB.
	int32_t date_500_days = 0;
	int32_t date_599_days = 0;
	{
		auto d_res = con.Query("SELECT (DATE '2024-01-01' + 500)::DATE, (DATE '2024-01-01' + 599)::DATE");
		REQUIRE_FALSE(d_res->HasError());
		auto c = d_res->FetchRaw();
		REQUIRE(c != nullptr);
		date_500_days = c->GetValue(0, 0).GetValue<date_t>().days;
		date_599_days = c->GetValue(1, 0).GetValue<date_t>().days;
	}

	auto find_first_table_scan = [](PhysicalOperator &root) -> optional_ptr<PhysicalTableScan> {
		std::function<optional_ptr<PhysicalTableScan>(PhysicalOperator &)> dfs =
		    [&](PhysicalOperator &op) -> optional_ptr<PhysicalTableScan> {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				auto found = dfs(child.get());
				if (found) {
					return found;
				}
			}
			return nullptr;
		};
		return dfs(root);
	};

	auto run_scan_with_pushed_filter = [&](const string &sql, idx_t scan_col_idx, const PublishedRuntimeFilter &filter,
	                                       bool expected_pushed, vector<int64_t> *out_col0_ints = nullptr) -> idx_t {
		vector<LogicalType> expected_types;
		vector<string> expected_names;
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery(sql);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			expected_types = planner.types;
			expected_names.reserve(planner.names.size());
			for (const auto &ident : planner.names) {
				expected_names.push_back(ident.GetIdentifierName());
			}
		});

		bool actually_pushed = false;
		PhysicalPlanStartRequest start_req;
		start_req.metadata.query_label = "test_rf_scan_pushdown";
		start_req.metadata.statement_type = StatementType::SELECT_STATEMENT;
		start_req.metadata.types = expected_types;
		start_req.metadata.names = expected_names;
		start_req.metadata.collector_mode = PhysicalPlanCollectorMode::DEFAULT_UNORDERED;
		start_req.plan_factory = [&](ClientContext &ctx) -> unique_ptr<PhysicalPlan> {
			Parser parser(ctx);
			parser.ParseQuery(sql);
			Planner planner(ctx);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, ctx);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			PhysicalPlanGenerator generator(ctx);
			auto phys = generator.Plan(std::move(logical));
			auto scan = find_first_table_scan(phys->Root());
			REQUIRE(scan != nullptr);
			const idx_t filters_before = scan->table_filters ? scan->table_filters->FilterCount() : 0;
			actually_pushed = TryPushRuntimeFilterToTableScan(*scan, scan_col_idx, filter);
			if (!actually_pushed) {
				const idx_t filters_after = scan->table_filters ? scan->table_filters->FilterCount() : 0;
				REQUIRE(filters_after == filters_before);
			}
			return phys;
		};

		auto res = con.context->SubmitPhysicalPlan(std::move(start_req));
		REQUIRE(res != nullptr);
		INFO(res->GetError());
		REQUIRE_FALSE(res->HasError());
		REQUIRE(actually_pushed == expected_pushed);

		idx_t total_rows = 0;
		while (auto chunk = res->FetchRaw()) {
			if (chunk->size() == 0) {
				break;
			}
			total_rows += chunk->size();
			if (out_col0_ints != nullptr) {
				for (idx_t r = 0; r < chunk->size(); r++) {
					out_col0_ints->push_back(chunk->GetValue(0, r).GetValue<int64_t>());
				}
			}
		}
		return total_rows;
	};

	const string scan_all_sql = "SELECT k, v, s, d, dec_val, dbl FROM read_parquet('" + parquet_path + "')";

	// 1. COMPLETE_EMPTY -> always-false filter returns 0 rows.
	{
		PublishedRuntimeFilter empty_rf;
		empty_rf.state = FilterPublishState::PUBLISHED;
		empty_rf.complete_empty = true;
		empty_rf.effective_mode = AdaptiveFilterMode::COMPLETE_EMPTY;
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 0, empty_rf, true) == 0);
	}

	// 2. EXACT_IN_SET on INTEGER -> exact 3 matching rows across 5 Parquet row groups.
	{
		PublishedRuntimeFilter in_rf;
		in_rf.state = FilterPublishState::PUBLISHED;
		in_rf.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		in_rf.has_bounds = true;
		in_rf.min_val = 100;
		in_rf.max_val = 4999;
		in_rf.bloom_keys = {100, 2500, 4999};
		vector<int64_t> rows;
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 0, in_rf, true, &rows) == 3);
		std::sort(rows.begin(), rows.end());
		REQUIRE(rows == vector<int64_t> {100, 2500, 4999});
	}

	// 3. EXACT_IN_SET on VARCHAR -> exact 500 matching rows (2 of 20 modulo categories).
	{
		PublishedRuntimeFilter str_in_rf;
		str_in_rf.state = FilterPublishState::PUBLISHED;
		str_in_rf.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		str_in_rf.string_keys = {"cat_3", "cat_7"};
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 2, str_in_rf, true) == 500);
	}

	// 4. SPLIT_BLOCK_BLOOM / MIN_MAX bounds pushdown on INTEGER, DATE, and DECIMAL(10, 2).
	{
		SplitBlockBloomFilter bf;
		bf.Initialize(64);
		bf.InsertHash64(RuntimeFilterHashInt64(2050));
		PublishedRuntimeFilter bloom_mm_rf;
		bloom_mm_rf.state = FilterPublishState::PUBLISHED;
		bloom_mm_rf.effective_mode = AdaptiveFilterMode::SPLIT_BLOCK_BLOOM;
		bloom_mm_rf.has_bounds = true;
		bloom_mm_rf.min_val = 2000;
		bloom_mm_rf.max_val = 2099;
		bloom_mm_rf.bloom_filter = bf;
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 0, bloom_mm_rf, true) == 100);

		PublishedRuntimeFilter date_rf;
		date_rf.state = FilterPublishState::PUBLISHED;
		date_rf.effective_mode = AdaptiveFilterMode::MIN_MAX;
		date_rf.has_bounds = true;
		date_rf.min_val = date_500_days;
		date_rf.max_val = date_599_days;
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 3, date_rf, true) == 100);

		PublishedRuntimeFilter dec_rf;
		dec_rf.state = FilterPublishState::PUBLISHED;
		dec_rf.effective_mode = AdaptiveFilterMode::MIN_MAX;
		dec_rf.has_bounds = true;
		dec_rf.min_val = 30000; // 300.00 in DECIMAL(10, 2)
		dec_rf.max_val = 34900; // 349.00 in DECIMAL(10, 2)
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 4, dec_rf, true) == 50);
	}

	// 5. Reordered projection (v, k) maps scan output col 1 -> column k cleanly.
	{
		const string proj_sql = "SELECT v, k FROM read_parquet('" + parquet_path + "')";
		PublishedRuntimeFilter mm_rf;
		mm_rf.state = FilterPublishState::PUBLISHED;
		mm_rf.effective_mode = AdaptiveFilterMode::MIN_MAX;
		mm_rf.has_bounds = true;
		mm_rf.min_val = 10;
		mm_rf.max_val = 19;
		REQUIRE(run_scan_with_pushed_filter(proj_sql, 1, mm_rf, true) == 10);
	}

	// 6. Fail-open guards: DISABLED, out-of-range col, unsupported DOUBLE, VARCHAR Bloom, virtual column, exchange
	// scan.
	{
		PublishedRuntimeFilter dis_rf;
		dis_rf.state = FilterPublishState::DISABLED;
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 0, dis_rf, false) == 5000);

		PublishedRuntimeFilter mm_rf;
		mm_rf.state = FilterPublishState::PUBLISHED;
		mm_rf.effective_mode = AdaptiveFilterMode::MIN_MAX;
		mm_rf.has_bounds = true;
		mm_rf.min_val = 0;
		mm_rf.max_val = 10;
		// Out-of-range column index fails open.
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 99, mm_rf, false) == 5000);
		// Unsupported DOUBLE column fails open.
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 5, mm_rf, false) == 5000);

		// VARCHAR SplitBlockBloomFilter has no ZoneMap min/max -> fails open cleanly.
		SplitBlockBloomFilter str_bf;
		str_bf.Initialize(64);
		str_bf.InsertHash64(RuntimeFilterHashBytes("cat_1", 5));
		PublishedRuntimeFilter str_bloom_rf;
		str_bloom_rf.state = FilterPublishState::PUBLISHED;
		str_bloom_rf.effective_mode = AdaptiveFilterMode::SPLIT_BLOCK_BLOOM;
		str_bloom_rf.bloom_filter = str_bf;
		REQUIRE(run_scan_with_pushed_filter(scan_all_sql, 2, str_bloom_rf, false) == 5000);

		// Virtual column (rowid on base table) fails open cleanly without mutating table_filters.
		auto ct_res = con.Query("CREATE TABLE rf_virt_tbl AS SELECT i::INTEGER AS k FROM range(10) t(i)");
		REQUIRE(ct_res != nullptr);
		REQUIRE_FALSE(ct_res->HasError());
		REQUIRE(run_scan_with_pushed_filter("SELECT rowid, k FROM rf_virt_tbl", 0, mm_rf, false) == 10);

		// Exchange source scan (filter_pushdown = false) fails open without mutating table_filters.
		auto ex_fn = CreateExchangeSourceTableFunction();
		PhysicalPlan dummy_plan(Allocator::DefaultAllocator());
		auto ex_bind = make_uniq<ExchangeSourceBindData>();
		ex_bind->query_id = "q_ex";
		ex_bind->column_names = {"k"};
		ex_bind->column_types = {LogicalType::INTEGER};
		auto &ex_scan = dummy_plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::INTEGER}, BoundTableFunction(ex_fn), std::move(ex_bind),
		    vector<LogicalType> {LogicalType::INTEGER}, vector<ColumnIndex> {ColumnIndex(0)}, vector<idx_t> {},
		    vector<string> {"k"}, nullptr, 1, ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(ex_scan.Cast<PhysicalTableScan>(), 0, mm_rf));
		REQUIRE(ex_scan.Cast<PhysicalTableScan>().table_filters == nullptr);
	}
}

TEST_CASE("WorkerConnectionPool socket reuse, stale retry, and WorkerRpcServer dead thread reaping",
          "[duckskein][network][cluster]") {
	WorkerRpcClient::ClearConnectionPool();
	REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 0);

	GlobalWorkerSettings plain_settings;

	// 1. 120+ concurrent & sequential RPCs + PersistentExchangeSender reuse pooled sockets with bounded idle FDs.
	{
		std::atomic<uint64_t> hb_count {0};
		std::atomic<uint64_t> data_count {0};
		std::atomic<uint64_t> eos_count {0};

		WorkerRpcHandlers handlers;
		handlers.on_heartbeat = [&](const HeartbeatRequest &) {
			hb_count.fetch_add(1, std::memory_order_relaxed);
			return HeartbeatResponse {true, 1};
		};
		handlers.on_exchange_data = [&](const ExchangeDataRequest &) {
			data_count.fetch_add(1, std::memory_order_relaxed);
			return ExchangePushResult::ACCEPTED;
		};
		handlers.on_exchange_eos = [&](const ExchangeEosRequest &) {
			eos_count.fetch_add(1, std::memory_order_relaxed);
		};

		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain_settings, tls_mode);
		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server.Start();
		const auto ep = server.BoundEndpoint();

		const auto before = WorkerRpcClient::GetConnectionPoolStats();

		// 60 sequential Heartbeats should reuse 1 single socket (59 pool hits!).
		for (int i = 0; i < 60; i++) {
			auto resp = WorkerRpcClient::Heartbeat(ep, plain_settings, HeartbeatRequest {"q_pool", 1});
			REQUIRE(resp.ok);
		}
		const auto after_seq = WorkerRpcClient::GetConnectionPoolStats();
		REQUIRE(after_seq.hits - before.hits >= 59ULL);
		REQUIRE(after_seq.idle_connections == 1);

		// 8 concurrent threads x 10 iterations (Heartbeats + PersistentExchangeSender data/EOS/CloseAll).
		constexpr int THREADS = 8;
		constexpr int ITERS = 10;
		vector<std::thread> workers;
		workers.reserve(THREADS);
		for (int t = 0; t < THREADS; t++) {
			workers.emplace_back([&, t]() {
				for (int iter = 0; iter < ITERS; iter++) {
					auto r = WorkerRpcClient::Heartbeat(ep, plain_settings, HeartbeatRequest {"q_conc", 1});
					REQUIRE(r.ok);

					PersistentExchangeSender sender(plain_settings, 5000);
					ExchangeDataRequest dreq;
					dreq.query_id = "q_conc";
					dreq.exchange_id = static_cast<uint32_t>(t);
					dreq.partition_id = 0;
					dreq.producer_partition = static_cast<uint32_t>(iter);
					dreq.chunk_frame_bytes = {1, 2, 3, 4};
					sender.SendData(ep.canonical, dreq);
					sender.SendEos(ep.canonical, ExchangeEosRequest {"q_conc", static_cast<uint32_t>(t), 0,
					                                                 static_cast<uint32_t>(iter)});
					sender.CloseAll();
				}
			});
		}
		for (auto &w : workers) {
			w.join();
		}

		REQUIRE(hb_count.load() == static_cast<uint64_t>(60 + THREADS * ITERS));
		REQUIRE(data_count.load() == static_cast<uint64_t>(THREADS * ITERS));
		REQUIRE(eos_count.load() == static_cast<uint64_t>(THREADS * ITERS));

		const auto after_conc = WorkerRpcClient::GetConnectionPoolStats();
		REQUIRE(after_conc.hits - before.hits >= 150ULL);
		// Per-endpoint pool cap (8) keeps idle FDs strictly bounded.
		REQUIRE(after_conc.idle_connections <= 8);
		REQUIRE(server.TrackedConnectionThreadCount() <= 16);

		// Stopping the server evicts its endpoint from WorkerConnectionPool immediately.
		server.Stop();
		REQUIRE(server.TrackedConnectionThreadCount() == 0);
		REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 0);
	}

	// 2. Stale pooled socket closed by peer is discarded and transparently retried once on a fresh connection.
	{
		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain_settings, tls_mode);
		const auto ep = listener->BoundEndpoint();

		std::promise<void> first_conn_closed;
		std::promise<void> allow_second_close;
		auto allow_second_close_fut = allow_second_close.get_future();

		std::future<void> srv_fut = std::async(std::launch::async, [&]() {
			// Connection 1: answer one Heartbeat and close immediately to simulate a stale idle socket.
			auto s1 = listener->Accept();
			REQUIRE(s1 != nullptr);
			RpcFrame f1;
			REQUIRE(s1->RecvRpcFrame(f1));
			s1->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
			                 EncodeHeartbeatResponse(HeartbeatResponse {true, 11}));
			s1->Close();
			first_conn_closed.set_value();

			// Connection 2: serves the transparent retry after client detects EOF on s1.
			auto s2 = listener->Accept();
			REQUIRE(s2 != nullptr);
			RpcFrame f2;
			REQUIRE(s2->RecvRpcFrame(f2));
			s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
			                 EncodeHeartbeatResponse(HeartbeatResponse {true, 22}));
			allow_second_close_fut.wait();
			s2->Close();
		});

		const auto r1 = WorkerRpcClient::Heartbeat(ep, plain_settings, HeartbeatRequest {"q_stale", 1});
		REQUIRE(r1.ok);
		REQUIRE(r1.worker_active_queries == 11);
		first_conn_closed.get_future().wait();

		const auto r2 = WorkerRpcClient::Heartbeat(ep, plain_settings, HeartbeatRequest {"q_stale", 2});
		REQUIRE(r2.ok);
		REQUIRE(r2.worker_active_queries == 22);

		allow_second_close.set_value();
		srv_fut.get();
		listener->Stop();
		WorkerRpcClient::ClearConnectionPool();
	}

	// 3. WorkerRpcServer continuously reaps finished connection threads across short-lived connections.
	{
		WorkerRpcHandlers handlers;
		handlers.on_heartbeat = [](const HeartbeatRequest &) {
			return HeartbeatResponse {true, 0};
		};
		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain_settings, tls_mode);
		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server.Start();
		const auto ep = server.BoundEndpoint();

		constexpr int SHORT_LIVED_CONNS = 40;
		for (int i = 0; i < SHORT_LIVED_CONNS; i++) {
			auto raw = TcpClient::Connect(ep, plain_settings, 5000);
			raw->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_REQ), 0,
			                  EncodeHeartbeatRequest(HeartbeatRequest {"q_reap", 1}));
			RpcFrame resp;
			REQUIRE(raw->RecvRpcFrame(resp));
			REQUIRE(resp.msg_type == static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP));
			raw->Close();
		}

		// Finished connection threads are joined on subsequent accepts rather than accumulating forever.
		REQUIRE(server.TrackedConnectionThreadCount() < static_cast<idx_t>(SHORT_LIVED_CONNS));
		server.Stop();
		REQUIRE(server.TrackedConnectionThreadCount() == 0);
	}

	WorkerRpcClient::ClearConnectionPool();
	REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 0);
}

namespace {

volatile sig_atomic_t g_test_sigusr1_count = 0;

void DuckSkeinNetworkTestSigUsr1Handler(int) {
	g_test_sigusr1_count = g_test_sigusr1_count + 1;
}

struct ScopedSigUsr1Handler {
	struct sigaction prev {};
	bool installed = false;

	ScopedSigUsr1Handler() {
		struct sigaction sa {};
		sa.sa_handler = DuckSkeinNetworkTestSigUsr1Handler;
		sigemptyset(&sa.sa_mask);
		// Omit SA_RESTART so blocking poll() calls observe EINTR and verify retry invariance.
		sa.sa_flags = 0;
		if (::sigaction(SIGUSR1, &sa, &prev) == 0) {
			installed = true;
		}
	}

	~ScopedSigUsr1Handler() {
		if (installed) {
			::sigaction(SIGUSR1, &prev, nullptr);
		}
	}
};

void RaiseSoftFdLimitForPoolTest() {
	struct rlimit rl {};
	if (::getrlimit(RLIMIT_NOFILE, &rl) != 0) {
		return;
	}
	const rlim_t target = 4096;
	if (rl.rlim_cur >= target) {
		return;
	}
	rlim_t desired = target;
	if (rl.rlim_max != RLIM_INFINITY && desired > rl.rlim_max) {
		desired = rl.rlim_max;
	}
	if (desired > rl.rlim_cur) {
		rl.rlim_cur = desired;
		(void)::setrlimit(RLIMIT_NOFILE, &rl);
	}
}

struct ScopedTemporaryFdLimit {
	struct rlimit saved {};
	bool active = false;

	explicit ScopedTemporaryFdLimit(rlim_t temp_soft_limit) {
		if (::getrlimit(RLIMIT_NOFILE, &saved) == 0) {
			struct rlimit next = saved;
			next.rlim_cur = temp_soft_limit;
			if (::setrlimit(RLIMIT_NOFILE, &next) == 0) {
				active = true;
			}
		}
	}

	~ScopedTemporaryFdLimit() {
		if (active) {
			(void)::setrlimit(RLIMIT_NOFILE, &saved);
		}
	}
};

int ProbeNextAvailableFd() {
	const int fd = ::open("/dev/null", O_RDONLY);
	if (fd >= 0) {
		::close(fd);
	}
	return fd;
}

} // namespace

TEST_CASE("ExchangeSource bind codec validation, schema mismatch guards, and zero-row frames",
          "[duckskein][execution][cluster]") {
	auto fn = CreateExchangeSourceTableFunction();
	BoundTableFunction bfn(fn);
	REQUIRE(fn.HasSerializationCallbacks());

	// 1. SerializeExchangeSourceBindData rejects null bind_data.
	{
		MemoryStream mem;
		BinarySerializer ser(mem);
		ser.Begin();
		ExpectThrowsContaining([&]() { fn.GetSerializeCallback()(ser, optional_ptr<FunctionData>(nullptr), bfn); },
		                       "cannot serialize null bind_data");
	}

	// 2. DeserializeExchangeSourceBindData round-trip and validation rejections.
	auto serialize_and_deserialize = [&](ExchangeSourceBindData &bd) -> unique_ptr<FunctionData> {
		MemoryStream mem;
		BinarySerializer ser(mem);
		ser.Begin();
		fn.GetSerializeCallback()(ser, optional_ptr<FunctionData>(&bd), bfn);
		ser.End();
		mem.Rewind();
		BinaryDeserializer deser(mem);
		deser.Begin();
		auto restored = fn.GetDeserializeCallback()(deser, bfn);
		deser.End();
		return restored;
	};

	{
		ExchangeSourceBindData valid_bd;
		valid_bd.query_id = "q_codec_ok";
		valid_bd.exchange_id = 3;
		valid_bd.partition_id = 1;
		valid_bd.column_names = {"k", "v"};
		valid_bd.column_types = {LogicalType::INTEGER, LogicalType::VARCHAR};
		valid_bd.use_shared_spool = true;
		valid_bd.spool_uri = "/tmp/duckskein_spool";
		valid_bd.producer_count = 4;
		auto restored = serialize_and_deserialize(valid_bd);
		REQUIRE(restored != nullptr);
		REQUIRE(valid_bd.Equals(*restored));

		// Empty query_id rejected on deserialize.
		ExchangeSourceBindData empty_qid = valid_bd;
		empty_qid.query_id = "";
		ExpectThrowsContaining([&]() { (void)serialize_and_deserialize(empty_qid); }, "deserialized empty query_id");

		// Mismatched column_names / column_types sizes rejected on deserialize.
		ExchangeSourceBindData bad_cols = valid_bd;
		bad_cols.column_names = {"only_one"};
		ExpectThrowsContaining([&]() { (void)serialize_and_deserialize(bad_cols); },
		                       "column_names and column_types size mismatch");

		// Shared spool mode with empty spool_uri rejected on deserialize.
		ExchangeSourceBindData bad_spool = valid_bd;
		bad_spool.use_shared_spool = true;
		bad_spool.spool_uri = "";
		ExpectThrowsContaining([&]() { (void)serialize_and_deserialize(bad_spool); },
		                       "shared spool mode requires non-empty spool_uri");
	}

	// 3. ExchangeSourceGetPartitionData(null global_state) and ExchangeSourceInitGlobal(null bind_data).
	DuckDB db(nullptr);
	Connection con(db);
	{
		const auto part_info = OperatorPartitionInfo::BatchIndex();
		TableFunctionGetPartitionInput null_part_in(nullptr, nullptr, nullptr, part_info);
		const auto part_data = fn.get_partition_data(*con.context, null_part_in);
		REQUIRE(part_data.batch_index == 0);

		vector<column_t> cols;
		vector<idx_t> proj;
		TableFunctionInitInput null_bind_in(optional_ptr<const FunctionData>(nullptr), cols, proj, nullptr);
		ExpectThrowsContaining([&]() { (void)fn.init_global(*con.context, null_bind_in); },
		                       "MISSING_EXCHANGE_BIND_DATA");
	}

	// 4. ExchangeSourceScan skips zero-row frames and rejects column-count & column-type mismatches.
	auto hub = QueryExchangeHub::Get(*db.instance);
	{
		const string qid = "q_scan_zero_and_valid";
		hub->PrepareChannel(qid, 1, 0, 1, 1024ULL * 1024ULL);

		DataChunk zero_chunk;
		zero_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 2);
		zero_chunk.SetChildCardinality(0);
		hub->PushFrame(qid, 1, 0, 0, DataChunkWireCodec::EncodeChunk(zero_chunk, 1, 0, 0, optional_idx(), false));

		DataChunk valid_chunk;
		valid_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 2);
		FlatVector::GetDataMutable<int32_t>(valid_chunk.data[0])[0] = 11;
		FlatVector::GetDataMutable<int32_t>(valid_chunk.data[0])[1] = 22;
		valid_chunk.SetChildCardinality(2);
		hub->PushFrame(qid, 1, 0, 0, DataChunkWireCodec::EncodeChunk(valid_chunk, 1, 0, 1, optional_idx(), false));
		hub->MarkProducerEos(qid, 1, 0, 0);

		ExchangeSourceBindData bd;
		bd.query_id = qid;
		bd.exchange_id = 1;
		bd.partition_id = 0;
		bd.column_names = {"x"};
		bd.column_types = {LogicalType::INTEGER};
		bd.producer_count = 1;

		vector<idx_t> proj;
		TableFunctionInitInput init_in(optional_ptr<const FunctionData>(&bd), vector<column_t> {0}, proj, nullptr);
		auto gstate = fn.init_global(*con.context, init_in);
		REQUIRE(gstate != nullptr);

		const auto part_info = OperatorPartitionInfo::BatchIndex();
		TableFunctionGetPartitionInput pre_part_in(optional_ptr<const FunctionData>(&bd), nullptr,
		                                           optional_ptr<GlobalTableFunctionState>(gstate.get()), part_info);
		REQUIRE(fn.get_partition_data(*con.context, pre_part_in).batch_index == 0);

		TableFunctionInput scan_in(optional_ptr<const FunctionData>(&bd), nullptr,
		                           optional_ptr<GlobalTableFunctionState>(gstate.get()));
		DataChunk out;
		out.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 4);
		fn.function(*con.context, scan_in, out);
		REQUIRE(scan_in.async_result.GetResultType() == AsyncResultType::HAVE_MORE_OUTPUT);
		REQUIRE(out.size() == 2);
		REQUIRE(out.GetValue(0, 0).GetValue<int32_t>() == 11);
		REQUIRE(out.GetValue(0, 1).GetValue<int32_t>() == 22);
		REQUIRE(fn.get_partition_data(*con.context, pre_part_in).batch_index == 0);

		fn.function(*con.context, scan_in, out);
		REQUIRE(scan_in.async_result.GetResultType() == AsyncResultType::FINISHED);
		REQUIRE(out.size() == 0);
		hub->CleanupQuery(qid);
	}

	// Column count mismatch throws SCHEMA_COLUMN_COUNT_MISMATCH.
	{
		const string qid = "q_schema_cnt_err";
		hub->PrepareChannel(qid, 2, 0, 1, 1024ULL * 1024ULL);

		DataChunk two_col;
		two_col.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER, LogicalType::INTEGER}, 1);
		FlatVector::GetDataMutable<int32_t>(two_col.data[0])[0] = 1;
		FlatVector::GetDataMutable<int32_t>(two_col.data[1])[0] = 2;
		two_col.SetChildCardinality(1);
		hub->PushFrame(qid, 2, 0, 0, DataChunkWireCodec::EncodeChunk(two_col, 2, 0, 0, optional_idx(), false));
		hub->MarkProducerEos(qid, 2, 0, 0);

		ExchangeSourceBindData bd;
		bd.query_id = qid;
		bd.exchange_id = 2;
		bd.partition_id = 0;
		bd.column_names = {"x"};
		bd.column_types = {LogicalType::INTEGER};

		vector<idx_t> proj;
		TableFunctionInitInput init_in(optional_ptr<const FunctionData>(&bd), vector<column_t> {0}, proj, nullptr);
		auto gstate = fn.init_global(*con.context, init_in);
		TableFunctionInput scan_in(optional_ptr<const FunctionData>(&bd), nullptr,
		                           optional_ptr<GlobalTableFunctionState>(gstate.get()));
		DataChunk out;
		out.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 4);
		ExpectThrowsContaining([&]() { fn.function(*con.context, scan_in, out); }, "SCHEMA_COLUMN_COUNT_MISMATCH");
		hub->CleanupQuery(qid);
	}

	// Column type mismatch throws SCHEMA_TYPE_MISMATCH.
	{
		const string qid = "q_schema_type_err";
		hub->PrepareChannel(qid, 3, 0, 1, 1024ULL * 1024ULL);

		DataChunk str_col;
		str_col.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 1);
		FlatVector::GetDataMutable<string_t>(str_col.data[0])[0] = StringVector::AddString(str_col.data[0], "oops");
		str_col.SetChildCardinality(1);
		hub->PushFrame(qid, 3, 0, 0, DataChunkWireCodec::EncodeChunk(str_col, 3, 0, 0, optional_idx(), false));
		hub->MarkProducerEos(qid, 3, 0, 0);

		ExchangeSourceBindData bd;
		bd.query_id = qid;
		bd.exchange_id = 3;
		bd.partition_id = 0;
		bd.column_names = {"x"};
		bd.column_types = {LogicalType::INTEGER};

		vector<idx_t> proj;
		TableFunctionInitInput init_in(optional_ptr<const FunctionData>(&bd), vector<column_t> {0}, proj, nullptr);
		auto gstate = fn.init_global(*con.context, init_in);
		TableFunctionInput scan_in(optional_ptr<const FunctionData>(&bd), nullptr,
		                           optional_ptr<GlobalTableFunctionState>(gstate.get()));
		DataChunk out;
		out.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 4);
		ExpectThrowsContaining([&]() { fn.function(*con.context, scan_in, out); }, "SCHEMA_TYPE_MISMATCH");
		hub->CleanupQuery(qid);
	}
}

TEST_CASE("Adaptive Runtime Filter accumulator saturation, PublishedRuntimeFilter edge cases, and full-type pushdown",
          "[duckskein][execution][filter][cluster]") {
	// 1. PublishedRuntimeFilter legacy mode resolution and Matches/MatchesUInt64/MatchesHugeint/MatchesString edges.
	{
		// Legacy caller setting bloom_filter without effective_mode resolves to SPLIT_BLOCK_BLOOM.
		PublishedRuntimeFilter legacy_bf;
		legacy_bf.state = FilterPublishState::PUBLISHED;
		legacy_bf.effective_mode = AdaptiveFilterMode::DISABLED;
		legacy_bf.bloom_filter.Initialize(64);
		legacy_bf.bloom_filter.InsertHash64(RuntimeFilterHashInt64(55));
		REQUIRE(legacy_bf.ResolveEffectiveMode() == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		REQUIRE(legacy_bf.Matches(55));

		// EXACT_IN_SET string-only filter applied to numeric key fails open (Matches returns true).
		PublishedRuntimeFilter str_only_in;
		str_only_in.state = FilterPublishState::PUBLISHED;
		str_only_in.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		str_only_in.string_keys = {"only_str"};
		REQUIRE(str_only_in.Matches(12345));
		REQUIRE(str_only_in.MatchesUInt64(12345ULL));
		REQUIRE(str_only_in.MatchesHugeint(hugeint_t(0, 12345)));

		// EXACT_IN_SET numeric-only filter applied to string key fails open (MatchesString returns true).
		PublishedRuntimeFilter int_only_in;
		int_only_in.state = FilterPublishState::PUBLISHED;
		int_only_in.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		int_only_in.bloom_keys = {42};
		REQUIRE(int_only_in.MatchesString(string_t("anything")));
		REQUIRE(int_only_in.MatchesUInt64(42ULL));
		REQUIRE_FALSE(int_only_in.MatchesUInt64(99ULL));
		REQUIRE_FALSE(int_only_in.MatchesUInt64(static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1ULL));
		REQUIRE(int_only_in.MatchesHugeint(hugeint_t(0, 42)));
		REQUIRE_FALSE(int_only_in.MatchesHugeint(hugeint_t(0, 99)));
		REQUIRE_FALSE(int_only_in.MatchesHugeint(hugeint_t(100, 0)));

		// Empty EXACT_IN_SET (both key sets empty) rejects uint64 and hugeint.
		PublishedRuntimeFilter empty_in;
		empty_in.state = FilterPublishState::PUBLISHED;
		empty_in.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		REQUIRE_FALSE(empty_in.MatchesUInt64(1ULL));
		REQUIRE_FALSE(empty_in.MatchesHugeint(hugeint_t(0, 1)));

		// DISABLED, MIN_MAX, and COMPLETE_EMPTY on MatchesUInt64 / MatchesHugeint / MatchesString.
		PublishedRuntimeFilter dis;
		dis.state = FilterPublishState::DISABLED;
		REQUIRE(dis.MatchesUInt64(7ULL));
		REQUIRE(dis.MatchesHugeint(hugeint_t(0, 7)));
		REQUIRE(dis.MatchesString(string_t("abc")));

		PublishedRuntimeFilter mm;
		mm.state = FilterPublishState::PUBLISHED;
		mm.effective_mode = AdaptiveFilterMode::MIN_MAX;
		mm.has_bounds = true;
		mm.min_val = 1;
		mm.max_val = 10;
		REQUIRE(mm.MatchesUInt64(999ULL));
		REQUIRE(mm.MatchesHugeint(hugeint_t(5, 5)));
		REQUIRE(mm.MatchesString(string_t("xyz")));

		PublishedRuntimeFilter ce;
		ce.state = FilterPublishState::PUBLISHED;
		ce.complete_empty = true;
		ce.effective_mode = AdaptiveFilterMode::COMPLETE_EMPTY;
		REQUIRE_FALSE(ce.MatchesUInt64(1ULL));
		REQUIRE_FALSE(ce.MatchesHugeint(hugeint_t(0, 1)));
		REQUIRE_FALSE(ce.MatchesString(string_t("abc")));

		// ApplyRuntimeFilterToChunk fail-open paths: unsupported type, cross-type EXACT_IN_SET mismatches.
		DataChunk dbl_chunk;
		dbl_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::DOUBLE}, 2);
		FlatVector::GetDataMutable<double>(dbl_chunk.data[0])[0] = 1.5;
		FlatVector::GetDataMutable<double>(dbl_chunk.data[0])[1] = 2.5;
		dbl_chunk.SetChildCardinality(2);
		DataChunk out;
		REQUIRE(ApplyRuntimeFilterToChunk(dbl_chunk, 0, int_only_in, out) == 2);

		DataChunk str_chunk;
		str_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 2);
		FlatVector::GetDataMutable<string_t>(str_chunk.data[0])[0] = StringVector::AddString(str_chunk.data[0], "a");
		FlatVector::GetDataMutable<string_t>(str_chunk.data[0])[1] = StringVector::AddString(str_chunk.data[0], "b");
		str_chunk.SetChildCardinality(2);
		REQUIRE(ApplyRuntimeFilterToChunk(str_chunk, 0, int_only_in, out) == 2);

		DataChunk int_chunk;
		int_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 2);
		FlatVector::GetDataMutable<int32_t>(int_chunk.data[0])[0] = 10;
		FlatVector::GetDataMutable<int32_t>(int_chunk.data[0])[1] = 20;
		int_chunk.SetChildCardinality(2);
		REQUIRE(ApplyRuntimeFilterToChunk(int_chunk, 0, str_only_in, out) == 2);
	}

	// 2. QueryExchangeHub::PublishRuntimeFilter SPLIT_BLOCK_BLOOM with empty bloom_bytes degrades to MIN_MAX /
	// DISABLED.
	{
		QueryExchangeHub hub;
		PublishRuntimeFilterRequest no_bloom_with_bounds;
		no_bloom_with_bounds.query_id = "q_degrade";
		no_bloom_with_bounds.filter_id = 1;
		no_bloom_with_bounds.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		no_bloom_with_bounds.has_bounds = true;
		no_bloom_with_bounds.min_val = 5;
		no_bloom_with_bounds.max_val = 15;
		hub.PublishRuntimeFilter(no_bloom_with_bounds);
		auto f1 = hub.WaitForRuntimeFilter("q_degrade", 1, DeadlineAfterMs(0));
		REQUIRE(f1 != nullptr);
		REQUIRE(f1->state == FilterPublishState::PUBLISHED);
		REQUIRE(f1->effective_mode == AdaptiveFilterMode::MIN_MAX);
		REQUIRE(f1->Matches(10));
		REQUIRE_FALSE(f1->Matches(20));

		PublishRuntimeFilterRequest no_bloom_no_bounds;
		no_bloom_no_bounds.query_id = "q_degrade";
		no_bloom_no_bounds.filter_id = 2;
		no_bloom_no_bounds.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		no_bloom_no_bounds.has_bounds = false;
		hub.PublishRuntimeFilter(no_bloom_no_bounds);
		auto f2 = hub.WaitForRuntimeFilter("q_degrade", 2, DeadlineAfterMs(0));
		REQUIRE(f2 != nullptr);
		REQUIRE(f2->state == FilterPublishState::DISABLED);
		REQUIRE(f2->effective_mode == AdaptiveFilterMode::DISABLED);
	}

	// 3. AccumulateRuntimeFilterChunk & FinalizeRuntimeFilterAccumulator across all integer types, 0-row chunks,
	//    unsupported types, MIN_MAX mode, pre-bloom/post-bloom overflow, and fill-ratio saturation.
	{
		// Out-of-range key_col_idx throws FILTER_KEY_OUT_OF_RANGE.
		DataChunk one_int;
		one_int.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 1);
		one_int.SetChildCardinality(0);
		RuntimeFilterBuildAccumulator bad_acc;
		ExpectThrowsContaining([&]() { AccumulateRuntimeFilterChunk(one_int, 2, bad_acc); }, "FILTER_KEY_OUT_OF_RANGE");

		// 0-row INTEGER chunk is a clean no-op.
		AccumulateRuntimeFilterChunk(one_int, 0, bad_acc);
		REQUIRE(bad_acc.contrib.empty);

		// Unsupported type (DOUBLE) clears accumulator and marks overflowed.
		DataChunk dbl_chunk;
		dbl_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::DOUBLE}, 1);
		FlatVector::GetDataMutable<double>(dbl_chunk.data[0])[0] = 3.14;
		dbl_chunk.SetChildCardinality(1);
		RuntimeFilterBuildAccumulator unsup_acc;
		unsup_acc.contrib.keys = {1, 2};
		unsup_acc.seen_int_keys = {1, 2};
		unsup_acc.local_bloom.Initialize(64);
		unsup_acc.promoted_to_bloom = true;
		AccumulateRuntimeFilterChunk(dbl_chunk, 0, unsup_acc);
		REQUIRE(unsup_acc.contrib.overflowed);
		REQUIRE_FALSE(unsup_acc.contrib.has_bounds);
		REQUIRE(unsup_acc.contrib.keys.empty());
		REQUIRE_FALSE(unsup_acc.promoted_to_bloom);

		// Cover TINYINT, SMALLINT, UTINYINT, USMALLINT, UINTEGER in AccumulateRuntimeFilterChunk.
		auto verify_small_int_acc = [](const LogicalType &t) {
			DataChunk c;
			c.Initialize(Allocator::DefaultAllocator(), {t}, 2);
			switch (t.id()) {
			case LogicalTypeId::TINYINT:
				FlatVector::GetDataMutable<int8_t>(c.data[0])[0] = -10;
				FlatVector::GetDataMutable<int8_t>(c.data[0])[1] = 20;
				break;
			case LogicalTypeId::SMALLINT:
				FlatVector::GetDataMutable<int16_t>(c.data[0])[0] = -10;
				FlatVector::GetDataMutable<int16_t>(c.data[0])[1] = 20;
				break;
			case LogicalTypeId::UTINYINT:
				FlatVector::GetDataMutable<uint8_t>(c.data[0])[0] = 10;
				FlatVector::GetDataMutable<uint8_t>(c.data[0])[1] = 20;
				break;
			case LogicalTypeId::USMALLINT:
				FlatVector::GetDataMutable<uint16_t>(c.data[0])[0] = 10;
				FlatVector::GetDataMutable<uint16_t>(c.data[0])[1] = 20;
				break;
			case LogicalTypeId::UINTEGER:
				FlatVector::GetDataMutable<uint32_t>(c.data[0])[0] = 10;
				FlatVector::GetDataMutable<uint32_t>(c.data[0])[1] = 20;
				break;
			default:
				FAIL("Unexpected type");
			}
			c.SetChildCardinality(2);
			RuntimeFilterBuildAccumulator acc;
			acc.spec.filter_kind = 1;
			acc.spec.in_set_limit = 64;
			acc.spec.max_bloom_entries = 1024;
			AccumulateRuntimeFilterChunk(c, 0, acc);
			FinalizeRuntimeFilterAccumulator(acc);
			REQUIRE_FALSE(acc.contrib.empty);
			REQUIRE(acc.contrib.has_bounds);
			REQUIRE(acc.contrib.keys.size() == 2);
		};
		verify_small_int_acc(LogicalType::TINYINT);
		verify_small_int_acc(LogicalType::SMALLINT);
		verify_small_int_acc(LogicalType::UTINYINT);
		verify_small_int_acc(LogicalType::USMALLINT);
		verify_small_int_acc(LogicalType::UINTEGER);

		// MIN_MAX-only (filter_kind == 0) integer accumulator clears keys in FinalizeRuntimeFilterAccumulator.
		{
			DataChunk c;
			c.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 2);
			FlatVector::GetDataMutable<int32_t>(c.data[0])[0] = 5;
			FlatVector::GetDataMutable<int32_t>(c.data[0])[1] = 15;
			c.SetChildCardinality(2);
			RuntimeFilterBuildAccumulator mm_acc;
			mm_acc.spec.filter_kind = 0;
			AccumulateRuntimeFilterChunk(c, 0, mm_acc);
			FinalizeRuntimeFilterAccumulator(mm_acc);
			REQUIRE_FALSE(mm_acc.contrib.empty);
			REQUIRE(mm_acc.contrib.has_bounds);
			REQUIRE(mm_acc.contrib.min_val == 5);
			REQUIRE(mm_acc.contrib.max_val == 15);
			REQUIRE(mm_acc.contrib.keys.empty());
		}

		// AccumulateInt64LikeKeys: pre-bloom distinct > max_bloom_ndv (in_set_limit > max_bloom_entries).
		{
			DataChunk c;
			c.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 6);
			for (idx_t i = 0; i < 6; i++) {
				FlatVector::GetDataMutable<int32_t>(c.data[0])[i] = static_cast<int32_t>(i + 1);
			}
			c.SetChildCardinality(6);
			RuntimeFilterBuildAccumulator acc;
			acc.spec.filter_kind = 1;
			acc.spec.in_set_limit = 10;
			acc.spec.max_bloom_entries = 4;
			AccumulateRuntimeFilterChunk(c, 0, acc);
			REQUIRE(acc.contrib.overflowed);
			REQUIRE_FALSE(acc.promoted_to_bloom);
			REQUIRE(acc.contrib.min_val == 1);
			REQUIRE(acc.contrib.max_val == 6);
		}

		// AccumulateInt64LikeKeys: immediate bloom fill-ratio saturation on promotion (5001 keys into 64 blocks).
		{
			RuntimeFilterBuildAccumulator acc;
			acc.spec.filter_kind = 1;
			acc.spec.bloom_num_blocks = 64;
			acc.spec.in_set_limit = 5000;
			acc.spec.max_bloom_entries = 50000;
			DataChunk c;
			c.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 1024);
			for (int32_t base = 0; base < 5001; base += 1024) {
				const idx_t cnt = static_cast<idx_t>(std::min<int32_t>(1024, 5001 - base));
				for (idx_t i = 0; i < cnt; i++) {
					FlatVector::GetDataMutable<int32_t>(c.data[0])[i] = base + static_cast<int32_t>(i);
				}
				c.SetChildCardinality(cnt);
				AccumulateRuntimeFilterChunk(c, 0, acc);
			}
			REQUIRE(acc.contrib.overflowed);
			REQUIRE_FALSE(acc.promoted_to_bloom);
			REQUIRE(acc.contrib.min_val == 0);
			REQUIRE(acc.contrib.max_val == 5000);
		}

		// FinalizeRuntimeFilterAccumulator: detects fill-ratio > MAX_BLOOM_FILL_RATIO between 1024-key checks.
		{
			RuntimeFilterBuildAccumulator acc;
			acc.spec.filter_kind = 1;
			acc.spec.bloom_num_blocks = 64;
			acc.spec.in_set_limit = 4;
			acc.spec.max_bloom_entries = 50000;
			DataChunk c;
			c.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 32);
			int32_t next_key = 1;
			while (!acc.contrib.overflowed &&
			       !(acc.promoted_to_bloom &&
			         acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO)) {
				for (idx_t i = 0; i < 32; i++) {
					FlatVector::GetDataMutable<int32_t>(c.data[0])[i] = next_key++;
				}
				c.SetChildCardinality(32);
				AccumulateRuntimeFilterChunk(c, 0, acc);
				REQUIRE(next_key < 10000);
			}
			REQUIRE_FALSE(acc.contrib.overflowed);
			REQUIRE(acc.promoted_to_bloom);
			FinalizeRuntimeFilterAccumulator(acc);
			REQUIRE(acc.contrib.overflowed);
			REQUIRE_FALSE(acc.promoted_to_bloom);
			REQUIRE(acc.contrib.bloom_bytes.empty());
		}

		// AccumulateUInt64Keys: 0-row, filter_kind == 0, overflow on max_bloom_ndv, and already-overflowed break.
		{
			DataChunk u_zero;
			u_zero.Initialize(Allocator::DefaultAllocator(), {LogicalType::UBIGINT}, 2);
			u_zero.SetChildCardinality(0);
			RuntimeFilterBuildAccumulator u_acc;
			u_acc.spec.filter_kind = 1;
			AccumulateRuntimeFilterChunk(u_zero, 0, u_acc);
			REQUIRE(u_acc.contrib.empty);

			DataChunk u_vals;
			u_vals.Initialize(Allocator::DefaultAllocator(), {LogicalType::UBIGINT}, 5);
			for (idx_t i = 0; i < 5; i++) {
				FlatVector::GetDataMutable<uint64_t>(u_vals.data[0])[i] = 1000ULL + i;
			}
			u_vals.SetChildCardinality(5);

			RuntimeFilterBuildAccumulator u_mm;
			u_mm.spec.filter_kind = 0;
			AccumulateRuntimeFilterChunk(u_vals, 0, u_mm);
			REQUIRE(u_mm.contrib.overflowed);

			RuntimeFilterBuildAccumulator u_ov;
			u_ov.spec.filter_kind = 1;
			u_ov.spec.bloom_num_blocks = 64;
			u_ov.spec.max_bloom_entries = 3;
			AccumulateRuntimeFilterChunk(u_vals, 0, u_ov);
			REQUIRE(u_ov.contrib.overflowed);
			REQUIRE_FALSE(u_ov.promoted_to_bloom);
			// Second chunk hits immediate already-overflowed break.
			AccumulateRuntimeFilterChunk(u_vals, 0, u_ov);
			REQUIRE(u_ov.contrib.overflowed);
		}

		// AccumulateHugeintKeys: 0-row, filter_kind == 0, overflow on max_bloom_ndv, and already-overflowed break.
		{
			DataChunk h_zero;
			h_zero.Initialize(Allocator::DefaultAllocator(), {LogicalType::HUGEINT}, 2);
			h_zero.SetChildCardinality(0);
			RuntimeFilterBuildAccumulator h_acc;
			h_acc.spec.filter_kind = 1;
			AccumulateRuntimeFilterChunk(h_zero, 0, h_acc);
			REQUIRE(h_acc.contrib.empty);

			DataChunk h_vals;
			h_vals.Initialize(Allocator::DefaultAllocator(), {LogicalType::HUGEINT}, 5);
			for (idx_t i = 0; i < 5; i++) {
				FlatVector::GetDataMutable<hugeint_t>(h_vals.data[0])[i] = hugeint_t(10, i + 1);
			}
			h_vals.SetChildCardinality(5);

			RuntimeFilterBuildAccumulator h_mm;
			h_mm.spec.filter_kind = 0;
			AccumulateRuntimeFilterChunk(h_vals, 0, h_mm);
			REQUIRE(h_mm.contrib.overflowed);

			RuntimeFilterBuildAccumulator h_ov;
			h_ov.spec.filter_kind = 1;
			h_ov.spec.bloom_num_blocks = 64;
			h_ov.spec.max_bloom_entries = 3;
			AccumulateRuntimeFilterChunk(h_vals, 0, h_ov);
			REQUIRE(h_ov.contrib.overflowed);
			REQUIRE_FALSE(h_ov.promoted_to_bloom);
			AccumulateRuntimeFilterChunk(h_vals, 0, h_ov);
			REQUIRE(h_ov.contrib.overflowed);
		}

		// AccumulateStringKeys: 0-row, filter_kind == 0, pre-bloom overflow, already-overflowed break,
		// post-bloom overflow, and immediate fill-ratio saturation on promotion.
		{
			DataChunk s_zero;
			s_zero.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 2);
			s_zero.SetChildCardinality(0);
			RuntimeFilterBuildAccumulator s_empty;
			s_empty.spec.filter_kind = 1;
			AccumulateRuntimeFilterChunk(s_zero, 0, s_empty);
			REQUIRE(s_empty.contrib.empty);
			REQUIRE(s_empty.contrib.is_string_key);

			DataChunk s_vals;
			s_vals.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 6);
			for (idx_t i = 0; i < 6; i++) {
				FlatVector::GetDataMutable<string_t>(s_vals.data[0])[i] =
				    StringVector::AddString(s_vals.data[0], "str_" + std::to_string(i));
			}
			s_vals.SetChildCardinality(6);

			RuntimeFilterBuildAccumulator s_mm;
			s_mm.spec.filter_kind = 0;
			AccumulateRuntimeFilterChunk(s_vals, 0, s_mm);
			REQUIRE(s_mm.contrib.overflowed);

			// Pre-bloom overflow (in_set_limit > max_bloom_entries).
			RuntimeFilterBuildAccumulator s_pre_ov;
			s_pre_ov.spec.filter_kind = 1;
			s_pre_ov.spec.in_set_limit = 10;
			s_pre_ov.spec.max_bloom_entries = 3;
			AccumulateRuntimeFilterChunk(s_vals, 0, s_pre_ov);
			REQUIRE(s_pre_ov.contrib.overflowed);
			REQUIRE(s_pre_ov.contrib.string_keys.empty());
			// Second chunk hits immediate already-overflowed break.
			AccumulateRuntimeFilterChunk(s_vals, 0, s_pre_ov);
			REQUIRE(s_pre_ov.contrib.overflowed);

			// Post-bloom overflow (promotes at in_set_limit = 2, then exceeds max_bloom_entries = 4).
			RuntimeFilterBuildAccumulator s_post_ov;
			s_post_ov.spec.filter_kind = 1;
			s_post_ov.spec.bloom_num_blocks = 64;
			s_post_ov.spec.in_set_limit = 2;
			s_post_ov.spec.max_bloom_entries = 4;
			AccumulateRuntimeFilterChunk(s_vals, 0, s_post_ov);
			REQUIRE(s_post_ov.contrib.overflowed);
			REQUIRE_FALSE(s_post_ov.promoted_to_bloom);

			// Immediate bloom fill-ratio saturation on promotion (4097 distinct strings into 64 blocks).
			RuntimeFilterBuildAccumulator s_fill_ov;
			s_fill_ov.spec.filter_kind = 1;
			s_fill_ov.spec.bloom_num_blocks = 64;
			s_fill_ov.spec.in_set_limit = 4096;
			s_fill_ov.spec.max_bloom_entries = 50000;
			for (idx_t base = 0; base < 4097; base += 512) {
				const idx_t cnt = std::min<idx_t>(512, 4097 - base);
				DataChunk batch;
				batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, cnt);
				for (idx_t i = 0; i < cnt; i++) {
					FlatVector::GetDataMutable<string_t>(batch.data[0])[i] =
					    StringVector::AddString(batch.data[0], "k_" + std::to_string(base + i));
				}
				batch.SetChildCardinality(cnt);
				AccumulateRuntimeFilterChunk(batch, 0, s_fill_ov);
			}
			REQUIRE(s_fill_ov.contrib.overflowed);
			REQUIRE_FALSE(s_fill_ov.promoted_to_bloom);
		}
	}

	// 4. TryPushRuntimeFilterToTableScan across ALL 17 min/max-capable types (valid + out-of-range),
	//    projection_pushdown false/true, projection_ids mapping, supports_pushdown_type guard, and IN overflow/limit.
	{
		const vector<LogicalType> all_mm_types = {
		    LogicalType::TINYINT,       LogicalType::SMALLINT,      LogicalType::INTEGER,
		    LogicalType::BIGINT,        LogicalType::UTINYINT,      LogicalType::USMALLINT,
		    LogicalType::UINTEGER,      LogicalType::DATE,          LogicalType::TIME,
		    LogicalType::TIMESTAMP,     LogicalType::TIMESTAMP_S,   LogicalType::TIMESTAMP_MS,
		    LogicalType::TIMESTAMP_NS,  LogicalType::TIMESTAMP_TZ,  LogicalType::DECIMAL(4, 2),
		    LogicalType::DECIMAL(9, 2), LogicalType::DECIMAL(18, 2)};
		vector<ColumnIndex> all_col_ids;
		vector<string> all_names;
		for (idx_t i = 0; i < all_mm_types.size(); i++) {
			all_col_ids.emplace_back(i);
			all_names.push_back("c" + std::to_string(i));
		}

		auto scan_fn = CreateExchangeSourceTableFunction();
		scan_fn.filter_pushdown = true;
		scan_fn.projection_pushdown = true;

		PhysicalPlan dummy_plan(Allocator::DefaultAllocator());
		auto &scan_op = dummy_plan.Make<PhysicalTableScan>(
		    all_mm_types, BoundTableFunction(scan_fn), make_uniq<ExchangeSourceBindData>(), all_mm_types, all_col_ids,
		    vector<idx_t> {}, all_names, nullptr, 100, ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		auto &scan = scan_op.Cast<PhysicalTableScan>();

		PublishedRuntimeFilter valid_mm;
		valid_mm.state = FilterPublishState::PUBLISHED;
		valid_mm.effective_mode = AdaptiveFilterMode::MIN_MAX;
		valid_mm.has_bounds = true;
		valid_mm.min_val = 10;
		valid_mm.max_val = 50;

		for (idx_t c = 0; c < all_mm_types.size(); c++) {
			INFO("Pushing valid MIN_MAX for type " << all_mm_types[c].ToString());
			REQUIRE(TryPushRuntimeFilterToTableScan(scan, c, valid_mm));
		}

		// Out-of-range bounds fail open for every bounded narrow numeric/date/decimal type.
		PublishedRuntimeFilter huge_mm = valid_mm;
		huge_mm.min_val = -100000000000LL;
		huge_mm.max_val = 100000000000LL;
		for (idx_t c : vector<idx_t> {0, 1, 2, 4, 5, 6, 7, 14, 15}) {
			INFO("Testing out-of-range fail-open for type " << all_mm_types[c].ToString());
			REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(scan, c, huge_mm));
		}

		// EXACT_IN_SET numeric key conversion overflow fails open cleanly (all_converted = false).
		PublishedRuntimeFilter overflow_in;
		overflow_in.state = FilterPublishState::PUBLISHED;
		overflow_in.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		overflow_in.has_bounds = false;
		overflow_in.bloom_keys = {1, 500}; // 500 overflows TINYINT
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(scan, 0, overflow_in));

		// EXACT_IN_SET > 512 keys skips IN expression (still pushes bounds if present, fails open if unbounded).
		PublishedRuntimeFilter big_in;
		big_in.state = FilterPublishState::PUBLISHED;
		big_in.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		big_in.has_bounds = false;
		for (int64_t k = 0; k < 520; k++) {
			big_in.bloom_keys.insert(k);
		}
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(scan, 2, big_in));

		// projection_pushdown == false scans scan.column_ids for matching primary index (hit + miss).
		auto no_proj_fn = CreateExchangeSourceTableFunction();
		no_proj_fn.filter_pushdown = true;
		no_proj_fn.projection_pushdown = false;
		auto &no_proj_op = dummy_plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT}, BoundTableFunction(no_proj_fn),
		    make_uniq<ExchangeSourceBindData>(), vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT},
		    vector<ColumnIndex> {ColumnIndex(1)}, vector<idx_t> {}, vector<string> {"a", "b"}, nullptr, 10,
		    ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		auto &no_proj_scan = no_proj_op.Cast<PhysicalTableScan>();
		REQUIRE(TryPushRuntimeFilterToTableScan(no_proj_scan, 1, valid_mm));
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(no_proj_scan, 0, valid_mm));

		// projection_pushdown == true with scan_output_col_idx >= projection_ids.size() fails open.
		auto &proj_oob_op = dummy_plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::BIGINT, LogicalType::INTEGER}, BoundTableFunction(scan_fn),
		    make_uniq<ExchangeSourceBindData>(), vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT},
		    vector<ColumnIndex> {ColumnIndex(0), ColumnIndex(1)}, vector<idx_t> {1}, vector<string> {"a", "b"}, nullptr,
		    10, ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		auto &proj_oob_scan = proj_oob_op.Cast<PhysicalTableScan>();
		REQUIRE(TryPushRuntimeFilterToTableScan(proj_oob_scan, 0, valid_mm));
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(proj_oob_scan, 1, valid_mm));

		// base_col_id >= returned_types.size() fails open.
		auto &bad_base_op = dummy_plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::INTEGER}, BoundTableFunction(scan_fn),
		    make_uniq<ExchangeSourceBindData>(), vector<LogicalType> {LogicalType::INTEGER},
		    vector<ColumnIndex> {ColumnIndex(5)}, vector<idx_t> {}, vector<string> {"a"}, nullptr, 10,
		    ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(bad_base_op.Cast<PhysicalTableScan>(), 0, valid_mm));

		// supports_pushdown_type returning false fails open.
		auto no_type_fn = CreateExchangeSourceTableFunction();
		no_type_fn.filter_pushdown = true;
		no_type_fn.projection_pushdown = true;
		no_type_fn.supports_pushdown_type = [](const FunctionData &, idx_t) -> bool {
			return false;
		};
		auto &no_type_op = dummy_plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::INTEGER}, BoundTableFunction(no_type_fn),
		    make_uniq<ExchangeSourceBindData>(), vector<LogicalType> {LogicalType::INTEGER},
		    vector<ColumnIndex> {ColumnIndex(0)}, vector<idx_t> {}, vector<string> {"a"}, nullptr, 10,
		    ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(no_type_op.Cast<PhysicalTableScan>(), 0, valid_mm));
	}
}

TEST_CASE("WorkerRpc retry failures, PersistentExchangeSender retry/errors, corrupt frames, and pool global LRU",
          "[duckskein][network][cluster]") {
	RaiseSoftFdLimitForPoolTest();
	WorkerRpcClient::ClearConnectionPool();
	GlobalWorkerSettings plain;

	// 1. Pooled RPC retry path failures (SendRpcAndExpect EOF, ERROR_RESP, unexpected opcode + catch cleanup).
	{
		enum class RetryOutcome : uint8_t { CLOSE_EOF = 0, SEND_ERROR = 1, SEND_WRONG_OPCODE = 2 };
		auto run_retry_failure = [&](RetryOutcome outcome, const string &expected_substr) {
			WorkerRpcClient::ClearConnectionPool();
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
			const auto ep = listener->BoundEndpoint();

			std::promise<void> first_closed;
			auto srv_fut = std::async(std::launch::async, [&]() -> bool {
				auto s1 = listener->Accept();
				if (!s1) {
					first_closed.set_value();
					return false;
				}
				RpcFrame f1;
				if (!s1->RecvRpcFrame(f1)) {
					s1->Close();
					first_closed.set_value();
					return false;
				}
				s1->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
				                 EncodeHeartbeatResponse(HeartbeatResponse {true, 1}));
				s1->Close();
				first_closed.set_value();

				auto s2 = listener->Accept();
				if (!s2) {
					return false;
				}
				RpcFrame f2;
				if (!s2->RecvRpcFrame(f2)) {
					s2->Close();
					return false;
				}
				if (outcome == RetryOutcome::SEND_ERROR) {
					s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::ERROR_RESP), 0,
					                 EncodeErrorPayload("retry remote error"));
				} else if (outcome == RetryOutcome::SEND_WRONG_OPCODE) {
					s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HELLO_RESP), 0, {});
				}
				s2->Close();
				return true;
			});

			const auto r1 = WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_rf", 1});
			REQUIRE(r1.ok);
			first_closed.get_future().wait();

			ExpectThrowsContaining([&]() { (void)WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_rf", 2}); },
			                       expected_substr);
			REQUIRE(srv_fut.get());
			listener->Stop();
			WorkerRpcClient::ClearConnectionPool();
		};

		run_retry_failure(RetryOutcome::CLOSE_EOF, "UNEXPECTED_EOF");
		run_retry_failure(RetryOutcome::SEND_ERROR, "retry remote error");
		run_retry_failure(RetryOutcome::SEND_WRONG_OPCODE, "UNEXPECTED_RPC_RESPONSE");
	}

	// 2. PersistentExchangeSender EOF, unexpected opcode, transparent retry success (SendEos), and retry failure
	//    (SendError).
	{
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
		const auto ep = listener->BoundEndpoint();

		// 2a. SendData receives premature EOF (no retry since allow_recv_retry = false).
		{
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener->Accept();
				if (!s) {
					return false;
				}
				RpcFrame req;
				const bool ok = s->RecvRpcFrame(req);
				s->Close();
				return ok;
			});
			PersistentExchangeSender sender(plain, 5000);
			ExchangeDataRequest dreq {"q_pe_eof", 1, 0, 0, {1, 2, 3}};
			ExpectThrowsContaining([&]() { sender.SendData(ep.canonical, dreq); }, "UNEXPECTED_EOF");
			REQUIRE(srv.get());
		}

		// 2b. SendData receives wrong response opcode.
		{
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s = listener->Accept();
				if (!s) {
					return false;
				}
				RpcFrame req;
				if (!s->RecvRpcFrame(req)) {
					s->Close();
					return false;
				}
				s->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0, {});
				s->Close();
				return true;
			});
			PersistentExchangeSender sender(plain, 5000);
			ExchangeDataRequest dreq {"q_pe_op", 1, 0, 0, {1, 2, 3}};
			ExpectThrowsContaining([&]() { sender.SendData(ep.canonical, dreq); }, "UNEXPECTED_RPC_RESPONSE");
			REQUIRE(srv.get());
		}

		// 2c. SendEos acquires stale pooled socket -> transparently retries on fresh connection and succeeds.
		{
			WorkerRpcClient::ClearConnectionPool();
			std::promise<void> first_closed;
			std::promise<void> allow_second_close;
			auto allow_close_fut = allow_second_close.get_future();
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s1 = listener->Accept();
				if (!s1) {
					first_closed.set_value();
					return false;
				}
				RpcFrame f1;
				if (!s1->RecvRpcFrame(f1)) {
					s1->Close();
					first_closed.set_value();
					return false;
				}
				s1->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
				                 EncodeHeartbeatResponse(HeartbeatResponse {true, 1}));
				s1->Close();
				first_closed.set_value();

				auto s2 = listener->Accept();
				if (!s2) {
					return false;
				}
				RpcFrame f2;
				if (!s2->RecvRpcFrame(f2) || f2.msg_type != static_cast<uint16_t>(RpcMessageType::EXCHANGE_EOS_REQ)) {
					s2->Close();
					return false;
				}
				s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::EXCHANGE_EOS_RESP), 0, {});
				allow_close_fut.wait();
				s2->Close();
				return true;
			});

			REQUIRE(WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_pe_ok", 1}).ok);
			first_closed.get_future().wait();

			PersistentExchangeSender sender(plain, 5000);
			sender.SendEos(ep.canonical, ExchangeEosRequest {"q_pe_ok", 1, 0, 0});
			sender.CloseAll();
			allow_second_close.set_value();
			REQUIRE(srv.get());
			WorkerRpcClient::ClearConnectionPool();
		}

		// 2d. SendError acquires stale pooled socket -> retry fails and closes fresh stream cleanly.
		{
			WorkerRpcClient::ClearConnectionPool();
			std::promise<void> first_closed;
			auto srv = std::async(std::launch::async, [&]() -> bool {
				auto s1 = listener->Accept();
				if (!s1) {
					first_closed.set_value();
					return false;
				}
				RpcFrame f1;
				if (!s1->RecvRpcFrame(f1)) {
					s1->Close();
					first_closed.set_value();
					return false;
				}
				s1->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
				                 EncodeHeartbeatResponse(HeartbeatResponse {true, 1}));
				s1->Close();
				first_closed.set_value();

				auto s2 = listener->Accept();
				if (!s2) {
					return false;
				}
				RpcFrame f2;
				if (!s2->RecvRpcFrame(f2)) {
					s2->Close();
					return false;
				}
				s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::ERROR_RESP), 0,
				                 EncodeErrorPayload("sender retry boom"));
				s2->Close();
				return true;
			});

			REQUIRE(WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_pe_fail", 1}).ok);
			first_closed.get_future().wait();

			PersistentExchangeSender sender(plain, 5000);
			ExpectThrowsContaining(
			    [&]() { sender.SendError(ep.canonical, ExchangeErrorRequest {"q_pe_fail", 1, 0, "abort"}); },
			    "sender retry boom");
			REQUIRE(srv.get());
			WorkerRpcClient::ClearConnectionPool();
		}

		listener->Stop();
	}

	// 3. WorkerRpcServer::HandleConnection catches corrupt inbound RPC frame and broken pipe while sending ERROR_RESP.
	{
		std::promise<void> handler_entered;
		std::promise<void> allow_throw;
		auto allow_throw_fut = allow_throw.get_future();

		WorkerRpcHandlers handlers;
		handlers.on_heartbeat = [&](const HeartbeatRequest &) -> HeartbeatResponse {
			handler_entered.set_value();
			allow_throw_fut.wait();
			// Large payload exceeds loopback kernel send buffer so writing ERROR_RESP to closed peer fails cleanly.
			throw std::runtime_error(string(2 * 1024 * 1024, 'E'));
		};

		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server.Start();
		const auto ep = server.BoundEndpoint();

		// 3a. Corrupt RPC frame magic causes server connection handler to catch and close stream cleanly.
		{
			auto raw = TcpClient::Connect(ep, plain, 5000);
			vector<data_t> bad_hdr(RPC_FRAME_HEADER_BYTES, 0);
			WriteLeU32(bad_hdr.data(), 0xBAD0BEEFU);
			raw->WriteExact(bad_hdr.data(), bad_hdr.size(), 5000);
			RpcFrame dummy;
			REQUIRE_FALSE(raw->RecvRpcFrame(dummy, 1024, 5000));
			raw->Close();
		}

		// 3b. Client disconnects before server sends oversized ERROR_RESP.
		{
			auto raw = TcpClient::Connect(ep, plain, 5000);
			raw->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_REQ), 0,
			                  EncodeHeartbeatRequest(HeartbeatRequest {"q_bp", 1}), 5000);
			handler_entered.get_future().wait();
			raw->Close();
			allow_throw.set_value();
		}

		server.Stop();
		REQUIRE(server.TrackedConnectionThreadCount() == 0);
	}

	// 4. WorkerConnectionPool global idle cap (64) LRU eviction across distinct endpoints (empty + non-empty buckets).
	{
		WorkerRpcClient::ClearConnectionPool();
		const auto stats_before = WorkerRpcClient::GetConnectionPoolStats();

		auto populate_endpoint = [&](idx_t concurrent_conns) {
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
			const auto ep = listener->BoundEndpoint();

			auto srv = std::async(std::launch::async, [&]() -> bool {
				vector<unique_ptr<TcpStream>> accepted;
				accepted.reserve(concurrent_conns);
				for (idx_t i = 0; i < concurrent_conns; i++) {
					auto s = listener->Accept();
					if (!s) {
						return false;
					}
					RpcFrame f;
					if (!s->RecvRpcFrame(f)) {
						s->Close();
						return false;
					}
					accepted.push_back(std::move(s));
				}
				for (auto &s : accepted) {
					s->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
					                EncodeHeartbeatResponse(HeartbeatResponse {true, 1}));
					s->Close();
				}
				return true;
			});

			std::atomic<idx_t> ok_clients {0};
			vector<std::thread> clients;
			clients.reserve(concurrent_conns);
			for (idx_t i = 0; i < concurrent_conns; i++) {
				clients.emplace_back([&]() {
					const auto r = WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_lru", 1});
					if (r.ok) {
						ok_clients.fetch_add(1, std::memory_order_relaxed);
					}
				});
			}
			for (auto &t : clients) {
				t.join();
			}
			REQUIRE(srv.get());
			REQUIRE(ok_clients.load() == concurrent_conns);
			listener->Stop();
		};

		// Fill pool to exact global cap (64): bucket 0 has 1 entry (oldest), bucket 1 has 2 entries, buckets 2..62
		// have 1 entry each.
		populate_endpoint(1);
		populate_endpoint(2);
		for (idx_t i = 0; i < 61; i++) {
			populate_endpoint(1);
		}
		REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 64);

		// 65th connection evicts bucket 0's sole entry and erases bucket 0; 66th evicts one entry from bucket 1.
		populate_endpoint(1);
		populate_endpoint(1);
		const auto stats_after = WorkerRpcClient::GetConnectionPoolStats();
		REQUIRE(stats_after.idle_connections == 64);
		REQUIRE(stats_after.evictions >= stats_before.evictions + 2ULL);

		WorkerRpcClient::ClearConnectionPool();
		REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 0);
	}
}

TEST_CASE("TcpTransport timeouts, write backpressure, concurrent Close, mTLS edges, EINTR, and EMFILE handling",
          "[duckskein][network][cluster]") {
	RaiseSoftFdLimitForPoolTest();
	WorkerRpcClient::ClearConnectionPool();
	GlobalWorkerSettings plain;

	// 1. Move assignment, 0ms immediate poll timeout, synchronous port-0 connect failure, and 0ms CONNECT_TIMEOUT.
	{
		auto p1 = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
		auto p2 = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
		TcpStream moved_a = std::move(*p1.client);
		TcpStream moved_b = std::move(*p2.client);
		moved_a = std::move(moved_b);
		REQUIRE(moved_a.IsOpen());
		REQUIRE_FALSE(moved_b.IsOpen());

		// 0ms timeout exercises PollFdWithWakeup immediate deadline expiry.
		RpcFrame frame;
		ExpectThrowsContaining([&]() { (void)p2.server->RecvRpcFrame(frame, 1024, /*timeout_ms=*/0); }, "IO_TIMEOUT");

		// Connecting to port 0 fails synchronously in ::connect() (errno != EINPROGRESS).
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(MakeLoopbackEphemeral(false), plain, 1000); },
		                       "CONNECT_FAILED");

		// 0ms connect timeout to closed loopback port triggers CONNECT_TIMEOUT via PollFdWithWakeup.
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto tmp_listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
		const auto dead_ep = tmp_listener->BoundEndpoint();
		tmp_listener->Stop();
		ExpectThrowsContaining([&]() { (void)TcpClient::Connect(dead_ep, plain, /*connect_timeout_ms=*/0); },
		                       "CONNECT_TIMEOUT");
	}

	// 2. Plaintext write backpressure (EAGAIN + POLLOUT), IO_TIMEOUT, and concurrent Close() waking blocked & active
	//    WriteExact / ReadExact loops.
	{
		vector<data_t> large_buf(16 * 1024 * 1024, 0x5A);

		// 2a. Non-reading peer -> write fills socket buffer -> EAGAIN + POLLOUT -> IO_TIMEOUT.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			ExpectThrowsContaining(
			    [&]() { pair.client->WriteExact(large_buf.data(), 4 * 1024 * 1024, /*timeout_ms=*/25); }, "IO_TIMEOUT");
		}

		// 2b. Blocked WriteExact woken via wakeup pipe by concurrent Close() -> STREAM_CLOSED + io_done_cv notify.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			std::promise<void> first_bytes_seen;
			auto reader_fut = std::async(std::launch::async, [&]() {
				data_t sentinel[4] = {};
				try {
					pair.server->ReadExact(sentinel, 4, 5000);
				} catch (const std::exception &) {
				}
				first_bytes_seen.set_value();
			});

			auto writer_fut = std::async(std::launch::async, [&]() -> string {
				try {
					pair.client->WriteExact(large_buf.data(), 4 * 1024 * 1024, 5000);
					return "";
				} catch (const std::exception &ex) {
					return ex.what();
				}
			});

			first_bytes_seen.get_future().wait();
			reader_fut.get();
			pair.client->Close();
			const string werr = writer_fut.get();
			INFO("Blocked WriteExact Close error: " << werr);
			REQUIRE(werr.find("STREAM_CLOSED") != string::npos);
		}

		// 2c. Active streaming WriteExact interrupted by Close() inside the write loop.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			std::promise<void> streaming_active;
			// the reader stops until the close, or the writer could finish before it
			std::promise<void> closed;
			bool signaled = false;
			auto drainer_fut = std::async(std::launch::async, [&]() {
				vector<data_t> scratch(4096);
				idx_t drained = 0;
				try {
					while (drained < large_buf.size()) {
						pair.server->ReadExact(scratch.data(), scratch.size(), 5000);
						drained += scratch.size();
						if (!signaled && drained >= 256 * 1024) {
							signaled = true;
							streaming_active.set_value();
							closed.get_future().wait();
						}
					}
				} catch (const std::exception &) {
				}
				if (!signaled) {
					signaled = true;
					streaming_active.set_value();
				}
			});

			auto writer_fut = std::async(std::launch::async, [&]() -> string {
				try {
					pair.client->WriteExact(large_buf.data(), large_buf.size(), 5000);
					return "";
				} catch (const std::exception &ex) {
					return ex.what();
				}
			});

			streaming_active.get_future().wait();
			pair.client->Close();
			closed.set_value();
			const string werr = writer_fut.get();
			drainer_fut.get();
			INFO("Active WriteExact Close error: " << werr);
			REQUIRE(werr.find("STREAM_CLOSED") != string::npos);
		}

		// 2d. Active streaming ReadExact interrupted by Close() inside the read loop.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			std::promise<void> reading_active;
			bool signaled = false;
			auto feeder_fut = std::async(std::launch::async, [&]() {
				vector<data_t> chunk(4096, 0x3C);
				idx_t sent = 0;
				try {
					while (sent < large_buf.size()) {
						pair.client->WriteExact(chunk.data(), chunk.size(), 5000);
						sent += chunk.size();
						if (!signaled && sent >= 2 * 1024 * 1024) {
							signaled = true;
							reading_active.set_value();
						}
					}
				} catch (const std::exception &) {
				}
				if (!signaled) {
					signaled = true;
					reading_active.set_value();
				}
			});

			vector<data_t> recv_buf(large_buf.size());
			auto reader_fut = std::async(std::launch::async, [&]() -> string {
				try {
					pair.server->ReadExact(recv_buf.data(), recv_buf.size(), 5000);
					return "";
				} catch (const std::exception &ex) {
					return ex.what();
				}
			});

			reading_active.get_future().wait();
			pair.server->Close();
			const string rerr = reader_fut.get();
			feeder_fut.get();
			INFO("Active ReadExact Close error: " << rerr);
			REQUIRE(rerr.find("STREAM_CLOSED") != string::npos);
		}
		// 2e. Concurrent RecvRpcFrame + Close() at zero bytes returns false cleanly without throwing.
		for (int iter = 0; iter < 8; iter++) {
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			std::promise<void> started;
			auto started_fut = started.get_future();
			auto recv_fut = std::async(std::launch::async, [&]() -> bool {
				started.set_value();
				RpcFrame f;
				return pair.server->RecvRpcFrame(f, 1024, 5000);
			});
			started_fut.wait();
			pair.server->Close();
			REQUIRE_FALSE(recv_fut.get());
		}
	}

	// 3. SIGUSR1 EINTR retry invariance in PollFdWithWakeup & TcpListener::Accept + ReadExact WAKEUP STREAM_CLOSED.
	{
		ScopedSigUsr1Handler sig_guard;
		REQUIRE(sig_guard.installed);

		// 3a. PollFdWithWakeup retries on EINTR and ReadExact throws STREAM_CLOSED on WAKEUP.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			vector<data_t> first_payload(8, 0);
			string wakeup_close_err;

			std::thread reader([&]() {
				const data_t ack1 = 0x11;
				pair.server->WriteExact(&ack1, 1, 5000);
				pair.server->ReadExact(first_payload.data(), first_payload.size(), 5000);

				const data_t ack2 = 0x22;
				pair.server->WriteExact(&ack2, 1, 5000);
				data_t tail[8] = {};
				try {
					pair.server->ReadExact(tail, sizeof(tail), 5000);
				} catch (const std::exception &ex) {
					wakeup_close_err = ex.what();
				}
			});

			data_t got1 = 0;
			pair.client->ReadExact(&got1, 1, 5000);
			REQUIRE(got1 == 0x11);
			::pthread_kill(reader.native_handle(), SIGUSR1);
			std::this_thread::yield();
			::pthread_kill(reader.native_handle(), SIGUSR1);

			const vector<data_t> expected = {1, 2, 3, 4, 5, 6, 7, 8};
			pair.client->WriteExact(expected.data(), expected.size(), 5000);

			data_t got2 = 0;
			pair.client->ReadExact(&got2, 1, 5000);
			REQUIRE(got2 == 0x22);
			pair.server->Close();

			reader.join();
			REQUIRE(first_payload == expected);
			REQUIRE(wakeup_close_err.find("STREAM_CLOSED") != string::npos);
		}

		// 3b. TcpListener::Accept retries cleanly on EINTR and continues accepting connections.
		{
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
			const auto ep = listener->BoundEndpoint();
			bool acceptor_ok = false;

			std::thread acceptor([&]() {
				auto s1 = listener->Accept();
				if (!s1) {
					return;
				}
				const data_t ack = 0x33;
				s1->WriteExact(&ack, 1, 5000);
				s1->Close();

				auto s2 = listener->Accept();
				if (!s2) {
					return;
				}
				RpcFrame f;
				if (!s2->RecvRpcFrame(f, 1024, 5000)) {
					s2->Close();
					return;
				}
				s2->SendRpcFrame(f.msg_type, f.flags, f.payload, 5000);
				s2->Close();
				acceptor_ok = true;
			});

			auto c1 = TcpClient::Connect(ep, plain, 5000);
			data_t got = 0;
			c1->ReadExact(&got, 1, 5000);
			REQUIRE(got == 0x33);
			c1->Close();

			::pthread_kill(acceptor.native_handle(), SIGUSR1);
			std::this_thread::yield();
			::pthread_kill(acceptor.native_handle(), SIGUSR1);

			auto c2 = TcpClient::Connect(ep, plain, 5000);
			c2->SendRpcFrame(12, 0, {0xCA, 0xFE}, 5000);
			RpcFrame echo;
			REQUIRE(c2->RecvRpcFrame(echo, 1024, 5000));
			REQUIRE(echo.msg_type == 12);
			REQUIRE(echo.payload == vector<data_t> {0xCA, 0xFE});
			c2->Close();

			acceptor.join();
			REQUIRE(acceptor_ok);
			listener->Stop();
		}
	}

	// 4. Concurrent TcpListener::Accept threads exercise non-blocking EAGAIN retry path cleanly.
	{
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
		const auto ep = listener->BoundEndpoint();

		constexpr idx_t ACCEPTORS = 4;
		vector<std::promise<void>> started(ACCEPTORS);
		std::atomic<idx_t> accepted_count {0};
		vector<std::thread> threads;
		threads.reserve(ACCEPTORS);
		for (idx_t i = 0; i < ACCEPTORS; i++) {
			threads.emplace_back([&, i]() {
				started[i].set_value();
				while (auto s = listener->Accept()) {
					accepted_count.fetch_add(1, std::memory_order_relaxed);
					RpcFrame f;
					if (s->RecvRpcFrame(f, 1024, 5000)) {
						s->SendRpcFrame(f.msg_type, 0, f.payload, 5000);
					}
					s->Close();
				}
			});
		}
		for (auto &p : started) {
			p.get_future().wait();
		}

		for (int c = 0; c < 3; c++) {
			auto cli = TcpClient::Connect(ep, plain, 5000);
			cli->SendRpcFrame(1, 0, {static_cast<data_t>(c)}, 5000);
			RpcFrame resp;
			REQUIRE(cli->RecvRpcFrame(resp, 1024, 5000));
			cli->Close();
		}

		listener->Stop();
		for (auto &t : threads) {
			t.join();
		}
		REQUIRE(accepted_count.load() == 3);
	}

#ifdef DUCKSKEIN_HAS_OPENSSL
	// 5. OpenSSL mTLS edge cases: cross-algorithm cert/key check, handshake timeout & Stop wakeup,
	//    unexpected TLS EOF, SSL_ERROR_WANT_WRITE backpressure, and SSL_ERROR_SYSCALL empty error queue.
	{
		TestMtlsPki pki;

		// 5a. Cross-algorithm mismatch (EC P-256 cert + Ed25519 key) hits SSL_CTX_check_private_key.
		{
			auto ed_key = GenerateEd25519Key();
			const auto ed_key_path = pki.dir.FilePath("ed25519.key");
			WriteKeyPem(ed_key_path, ed_key.get());

			auto cross_alg = pki.ServerSettings();
			cross_alg.tls_key_path = ed_key_path;
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			ExpectThrowsContaining([&]() { (void)TcpListener::Bind(MakeLoopbackEphemeral(false), cross_alg, mode); },
			                       "TLS_INIT_FAILED");
		}

		// 5b. Client TLS handshake timeout against silent plaintext server.
		{
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto plain_listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
			const auto ep = plain_listener->BoundEndpoint();
			std::promise<void> release_server;
			auto release_fut = release_server.get_future();
			auto srv = std::async(std::launch::async, [&]() {
				auto s = plain_listener->Accept();
				release_fut.wait();
				if (s) {
					s->Close();
				}
			});

			ExpectThrowsContaining([&]() { (void)TcpClient::Connect(ep, pki.ValidClientSettings(), 25); },
			                       "TLS_HANDSHAKE_FAILED");
			release_server.set_value();
			srv.get();
			plain_listener->Stop();
		}

		// 5c. Server TLS handshake interrupted cleanly by TcpListener::Stop().
		{
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto tls_listener = TcpListener::Bind(MakeLoopbackEphemeral(false), pki.ServerSettings(), mode);
			const auto ep = tls_listener->BoundEndpoint();
			auto accept_fut = std::async(std::launch::async, [&]() -> bool {
				auto s1 = tls_listener->Accept();
				if (!s1) {
					return false;
				}
				const data_t ack = 0x77;
				s1->WriteExact(&ack, 1, 5000);
				s1->Close();
				// Second Accept() blocks inside RunSslHandshake on the partial plaintext ClientHello until Stop().
				return tls_listener->Accept() == nullptr;
			});

			auto valid_first = TcpClient::Connect(ep, pki.ValidClientSettings(), 5000);
			data_t ack = 0;
			valid_first->ReadExact(&ack, 1, 5000);
			REQUIRE(ack == 0x77);
			valid_first->Close();

			auto silent_client = TcpClient::Connect(ep, plain, 5000);
			// Send first 5 bytes of a TLS record header claiming a 256-byte ClientHello so SSL_accept blocks waiting
			// for the remainder.
			const data_t partial_hello[5] = {0x16, 0x03, 0x01, 0x01, 0x00};
			silent_client->WriteExact(partial_hello, sizeof(partial_hello), 5000);
			const data_t drip_byte = 0x01;
			silent_client->WriteExact(&drip_byte, 1, 5000);

			tls_listener->Stop();
			REQUIRE(accept_fut.get());
			silent_client->Close();
		}

		// 5d. Unexpected TLS EOF mid-header and on ReadExact.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
			const data_t partial[5] = {1, 2, 3, 4, 5};
			pair.client->WriteExact(partial, sizeof(partial), 5000);
			pair.client->Close();
			RpcFrame frame;
			ExpectThrowsContaining([&]() { (void)pair.server->RecvRpcFrame(frame, 1024, 5000); }, "UNEXPECTED_EOF");
		}
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
			pair.client->Close();
			data_t buf[4] = {};
			ExpectThrowsContaining([&]() { pair.server->ReadExact(buf, sizeof(buf), 5000); }, "UNEXPECTED_EOF");
		}

		// 5e. mTLS write backpressure (SSL_ERROR_WANT_WRITE -> POLLOUT -> IO_TIMEOUT).
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
			vector<data_t> big(4 * 1024 * 1024, 0x77);
			ExpectThrowsContaining([&]() { pair.client->WriteExact(big.data(), big.size(), /*timeout_ms=*/25); },
			                       "IO_TIMEOUT");
		}

		// 5f. mTLS write after peer abrupt close with unread data triggers TCP RST -> SSL_ERROR_SYSCALL -> IO_ERROR.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
			const vector<data_t> unread(1024, 0xAA);
			pair.client->WriteExact(unread.data(), unread.size(), 5000);
			pair.server->Close();
			vector<data_t> big(2 * 1024 * 1024, 0xBB);
			ExpectThrowsContaining([&]() { pair.client->WriteExact(big.data(), big.size(), 5000); }, "IO_ERROR");
		}
	}
#endif

	// 6. Single-threaded FD exhaustion (EMFILE) error propagation & resource cleanup in Bind, Connect, Pipe, Accept.
	{
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto emfile_listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
		const auto emfile_ep = emfile_listener->BoundEndpoint();
		// Queue one completed TCP connection in the kernel listen backlog before lowering soft RLIMIT_NOFILE.
		auto queued_client = TcpClient::Connect(emfile_ep, plain, 5000);

		const int next_fd = ProbeNextAvailableFd();
		REQUIRE(next_fd >= 0);

		string bind_socket_err;
		string connect_socket_err;
		string accept_emfile_err;
		{
			ScopedTemporaryFdLimit limit_zero(static_cast<rlim_t>(next_fd));
			if (limit_zero.active) {
				try {
					TlsMode m = TlsMode::PLAINTEXT_LOOPBACK;
					(void)TcpListener::Bind(MakeLoopbackEphemeral(false), plain, m);
				} catch (const std::exception &ex) {
					bind_socket_err = ex.what();
				}
				try {
					(void)TcpClient::Connect(emfile_ep, plain, 1000);
				} catch (const std::exception &ex) {
					connect_socket_err = ex.what();
				}
				try {
					(void)emfile_listener->Accept();
				} catch (const std::exception &ex) {
					accept_emfile_err = ex.what();
				}
			}
		}

		string pipe_create_err;
		{
			// Leave exactly 1 FD slot so ::socket() succeeds and CreateWakeupPipe(::pipe) fails with EMFILE.
			ScopedTemporaryFdLimit limit_one(static_cast<rlim_t>(next_fd + 1));
			if (limit_one.active) {
				try {
					TlsMode m = TlsMode::PLAINTEXT_LOOPBACK;
					(void)TcpListener::Bind(MakeLoopbackEphemeral(false), plain, m);
				} catch (const std::exception &ex) {
					pipe_create_err = ex.what();
				}
			}
		}

		queued_client->Close();
		emfile_listener->Stop();

		REQUIRE(bind_socket_err.find("SOCKET_CREATE_FAILED") != string::npos);
		REQUIRE(connect_socket_err.find("CONNECT_FAILED") != string::npos);
		REQUIRE(accept_emfile_err.find("ACCEPT_EMFILE") != string::npos);
		REQUIRE(pipe_create_err.find("PIPE_CREATE_FAILED") != string::npos);
	}
}

namespace {

// Deterministic custom Task whose Reschedule() callback synchronously re-enters MultiProducerExchangeChannel.
class ReentrantConsumerTask : public Task {
public:
	explicit ReentrantConsumerTask(std::function<void()> on_reschedule_p) : on_reschedule(std::move(on_reschedule_p)) {
	}

	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}

	void Reschedule() override {
		reschedule_count.fetch_add(1, std::memory_order_acq_rel);
		if (on_reschedule) {
			on_reschedule();
		}
	}

	std::function<void()> on_reschedule;
	std::atomic<uint64_t> reschedule_count {0};
};

void WaitUntilPeerDead(const TcpStream &stream) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (stream.IsPeerAlive() && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::yield();
	}
}

} // namespace

TEST_CASE("Worker drain handoff, IsPeerAlive pool eviction, retry race, AcceptLoop resilience, "
          "QueryExchangeHub cancel/RF guards, and PushFrameBlocking lock order",
          "[duckskein][network][execution][cluster]") {
	RaiseSoftFdLimitForPoolTest();
	WorkerRpcClient::ClearConnectionPool();
	GlobalWorkerSettings plain;

	// 1. C-1-1: LocalClusterManager drain-waiter handoff + real WorkerRpcServer without self-join crash.
	{
		std::atomic<uint64_t> stop_hook_calls {0};
		std::mutex hook_mu;
		std::thread::id stop_hook_tid;
		unique_ptr<WorkerRpcServer> rpc_server;
		LocalClusterManager mgr;

		std::promise<void> handler_entered;
		auto handler_entered_fut = handler_entered.get_future();
		std::atomic<bool> handler_saw_worker_thread {false};

		mgr.SetServiceLifecycleHooks(
		    [&](const NormalizedEndpoint &ep, const GlobalWorkerSettings &settings, TlsMode, const string &) {
			    WorkerRpcHandlers handlers;
			    handlers.on_heartbeat = [&](const HeartbeatRequest &) {
				    handler_saw_worker_thread.store(rpc_server && rpc_server->IsCurrentThreadConnectionWorker(),
				                                    std::memory_order_release);
				    mgr.AcquireActiveWorkerQuery();
				    handler_entered.set_value();
				    // Wait deterministically until StopWorker enters DRAINING (active_drain_waiters == 1).
				    while (mgr.GetWorkerStatus().worker_state != WorkerServiceState::DRAINING) {
					    std::this_thread::yield();
				    }
				    // Releasing on the RPC connection thread must defer service_stop_hook to StopWorker.
				    mgr.ReleaseActiveWorkerQuery();
				    return HeartbeatResponse {true, 0};
			    };
			    TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			    auto listener = TcpListener::Bind(ep, settings, mode);
			    rpc_server = make_uniq<WorkerRpcServer>(std::move(listener), std::move(handlers));
			    rpc_server->Start();
		    },
		    [&]() {
			    {
				    std::lock_guard<std::mutex> lk(hook_mu);
				    stop_hook_tid = std::this_thread::get_id();
			    }
			    stop_hook_calls.fetch_add(1, std::memory_order_acq_rel);
			    if (rpc_server) {
				    rpc_server->Stop();
				    rpc_server.reset();
			    }
		    });

		// Start listener on ephemeral loopback port.
		TlsMode probe_mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto tmp_bind = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, probe_mode);
		const string ep_str = tmp_bind->BoundEndpoint().canonical;
		tmp_bind->Stop();
		tmp_bind.reset();

		const auto started = mgr.StartWorker(ep_str, plain);
		REQUIRE(started.worker_state == WorkerServiceState::READY);
		const auto bound_ep = ParseAndNormalizeEndpoint(started.endpoint);

		// Launch RPC on a client thread; RPC handler acquires an active query and waits for DRAINING.
		auto rpc_fut = std::async(std::launch::async, [&]() {
			return WorkerRpcClient::Heartbeat(bound_ep, plain, HeartbeatRequest {"q_drain", 1}, 5000);
		});
		handler_entered_fut.wait();

		const std::thread::id caller_tid = std::this_thread::get_id();
		const auto stopped = mgr.StopWorker(/*drain=*/true, /*wait_ms=*/5000);
		REQUIRE(stopped.worker_state == WorkerServiceState::STOPPED);
		REQUIRE(stopped.active_query_count == 0);
		REQUIRE(stop_hook_calls.load(std::memory_order_acquire) == 1);
		{
			std::lock_guard<std::mutex> lk(hook_mu);
			REQUIRE(stop_hook_tid == caller_tid);
		}
		REQUIRE(handler_saw_worker_thread.load(std::memory_order_acquire));
		// RPC response may complete before or race with server Stop(); wait for client thread cleanly.
		try {
			(void)rpc_fut.get();
		} catch (const std::exception &) {
		}
		WorkerRpcClient::ClearConnectionPool();

		// Also verify wait_ms == 0 path (active_drain_waiters == 0): ReleaseActiveWorkerQuery invokes stop hook once.
		std::atomic<uint64_t> async_stop_calls {0};
		LocalClusterManager mgr_nowait;
		mgr_nowait.SetServiceLifecycleHooks(nullptr,
		                                    [&]() { async_stop_calls.fetch_add(1, std::memory_order_acq_rel); });
		REQUIRE(mgr_nowait.StartWorker("127.0.0.1:7499", plain).worker_state == WorkerServiceState::READY);
		mgr_nowait.AcquireActiveWorkerQuery();
		const auto draining = mgr_nowait.StopWorker(/*drain=*/true, /*wait_ms=*/0);
		REQUIRE(draining.worker_state == WorkerServiceState::DRAINING);
		REQUIRE(async_stop_calls.load(std::memory_order_acquire) == 0);
		mgr_nowait.ReleaseActiveWorkerQuery();
		REQUIRE(mgr_nowait.GetWorkerStatus().worker_state == WorkerServiceState::STOPPED);
		REQUIRE(async_stop_calls.load(std::memory_order_acquire) == 1);
	}

	// 2. C-1-6: TcpStream::IsPeerAlive across live, unread-data, moved-from, locally closed, peer-FIN, peer-RST, and
	//    mTLS; plus proactive pool eviction allowing non-idempotent StartStageTask to succeed after peer close.
	{
		// 2a. Direct TcpStream::IsPeerAlive checks.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			REQUIRE(pair.client->IsPeerAlive());
			REQUIRE(pair.server->IsPeerAlive());

			// Unread byte from live peer: IsPeerAlive() returns true AND MSG_PEEK does not consume the byte.
			const data_t marker = 0x5A;
			pair.server->WriteExact(&marker, 1, 5000);
			REQUIRE(pair.client->IsPeerAlive());
			data_t read_back = 0;
			pair.client->ReadExact(&read_back, 1, 5000);
			REQUIRE(read_back == marker);

			// Clean peer close (FIN): IsPeerAlive() detects EOF/HUP and returns false.
			pair.server->Close();
			WaitUntilPeerDead(*pair.client);
			REQUIRE_FALSE(pair.client->IsPeerAlive());

			// Locally closed and moved-from streams return false.
			pair.client->Close();
			REQUIRE_FALSE(pair.client->IsPeerAlive());
			TcpStream moved_out(std::move(*pair.client));
			REQUIRE_FALSE(pair.client->IsPeerAlive());
			REQUIRE_FALSE(moved_out.IsPeerAlive());
		}

		// Abrupt peer close with unread data (TCP RST): IsPeerAlive() returns false.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			const vector<data_t> unread(1024, 0xCC);
			pair.client->WriteExact(unread.data(), unread.size(), 5000);
			pair.server->Close();
			WaitUntilPeerDead(*pair.client);
			REQUIRE_FALSE(pair.client->IsPeerAlive());
		}

#ifdef DUCKSKEIN_HAS_OPENSSL
		// mTLS stream IsPeerAlive() transitions from true to false on peer close.
		{
			TestMtlsPki pki;
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
			REQUIRE(pair.client->IsPeerAlive());
			pair.server->Close();
			WaitUntilPeerDead(*pair.client);
			REQUIRE_FALSE(pair.client->IsPeerAlive());
		}
#endif

		// 2b. Proactive eviction in WorkerConnectionPool::Acquire: non-idempotent StartStageTask succeeds even after
		//     peer closed the idle pooled socket (before C-1-6 this threw UNEXPECTED_EOF!).
		{
			WorkerRpcClient::ClearConnectionPool();
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
			const auto ep = listener->BoundEndpoint();

			std::promise<void> first_closed;
			std::promise<void> allow_s2_close;
			auto allow_s2_fut = allow_s2_close.get_future();
			auto srv_fut = std::async(std::launch::async, [&]() -> bool {
				auto s1 = listener->Accept();
				if (!s1) {
					first_closed.set_value();
					return false;
				}
				RpcFrame f1;
				if (!s1->RecvRpcFrame(f1)) {
					s1->Close();
					first_closed.set_value();
					return false;
				}
				s1->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
				                 EncodeHeartbeatResponse(HeartbeatResponse {true, 1}));
				s1->Close();
				first_closed.set_value();

				auto s2 = listener->Accept();
				if (!s2) {
					return false;
				}
				RpcFrame f2;
				if (!s2->RecvRpcFrame(f2) || f2.msg_type != static_cast<uint16_t>(RpcMessageType::START_STAGE_REQ)) {
					s2->Close();
					return false;
				}
				StartStageResponse sresp;
				sresp.ok = true;
				sresp.rows_produced = 77;
				s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::START_STAGE_RESP), 0,
				                 EncodeStartStageResponse(sresp));
				allow_s2_fut.wait();
				s2->Close();
				return true;
			});

			REQUIRE(WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_evict", 1}).ok);
			first_closed.get_future().wait();
			const auto stats_before = WorkerRpcClient::GetConnectionPoolStats();
			REQUIRE(stats_before.idle_connections == 1);
			// StartStageTask has allow_recv_retry == false; it can only succeed if Acquire discards dead s1 first.
			StartStageRequest sreq;
			sreq.query_id = "q_evict";
			sreq.worker_session_id = "ws-1";
			const auto sresp = WorkerRpcClient::StartStageTask(ep, plain, sreq, 5000);
			REQUIRE(sresp.ok);
			REQUIRE(sresp.rows_produced == 77);
			const auto stats_after = WorkerRpcClient::GetConnectionPoolStats();
			REQUIRE(stats_after.evictions >= stats_before.evictions + 1ULL);

			allow_s2_close.set_value();
			REQUIRE(srv_fut.get());
			listener->Stop();
			WorkerRpcClient::ClearConnectionPool();
		}

		// 2c. Post-Acquire mid-flight peer close race: s1 stays alive during Acquire() (from_pool=true), then server
		//     closes s1 after receiving request #2 -> exercises transparent retry for ExecutePooledRpc (CleanupQuery,
		//     Heartbeat success + EOF/ERROR/wrong-opcode) and PersistentExchangeSender (SendEos + SendError).
		{
			enum class PostAcquireCase : uint8_t {
				CLEANUP_OK = 0,
				HB_EOF = 1,
				HB_ERROR = 2,
				HB_WRONG_OP = 3,
				EOS_OK = 4,
				ERR_FAIL = 5
			};
			auto run_post_acquire_race = [&](PostAcquireCase tc) {
				WorkerRpcClient::ClearConnectionPool();
				TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
				auto listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
				const auto ep = listener->BoundEndpoint();

				std::promise<void> allow_s2_close;
				auto allow_s2_fut = allow_s2_close.get_future();
				auto srv_fut = std::async(std::launch::async, [&]() -> bool {
					auto s1 = listener->Accept();
					if (!s1) {
						return false;
					}
					RpcFrame f1;
					if (!s1->RecvRpcFrame(f1)) {
						s1->Close();
						return false;
					}
					s1->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP), 0,
					                 EncodeHeartbeatResponse(HeartbeatResponse {true, 1}));
					// Keep s1 open so Acquire() sees IsPeerAlive() == true; then read request #2 and close without
					// replying to force the transparent retry path.
					RpcFrame f_drop;
					if (!s1->RecvRpcFrame(f_drop)) {
						s1->Close();
						return false;
					}
					s1->Close();

					auto s2 = listener->Accept();
					if (!s2) {
						return false;
					}
					RpcFrame f2;
					if (!s2->RecvRpcFrame(f2)) {
						s2->Close();
						return false;
					}
					if (tc == PostAcquireCase::CLEANUP_OK) {
						s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::CLEANUP_QUERY_RESP), 0,
						                 EncodeCleanupQueryResponse(CleanupQueryResponse {true}));
						allow_s2_fut.wait();
					} else if (tc == PostAcquireCase::HB_ERROR) {
						s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::ERROR_RESP), 0,
						                 EncodeErrorPayload("post-acquire retry error"));
					} else if (tc == PostAcquireCase::HB_WRONG_OP) {
						s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HELLO_RESP), 0, {});
					} else if (tc == PostAcquireCase::EOS_OK) {
						s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::EXCHANGE_EOS_RESP), 0, {});
						allow_s2_fut.wait();
					} else if (tc == PostAcquireCase::ERR_FAIL) {
						s2->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::ERROR_RESP), 0,
						                 EncodeErrorPayload("sender post-acquire boom"));
					}
					s2->Close();
					return true;
				});

				REQUIRE(WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_race", 1}).ok);

				if (tc == PostAcquireCase::CLEANUP_OK) {
					const auto cresp = WorkerRpcClient::CleanupQuery(ep, plain, CleanupQueryRequest {"q_race"}, 5000);
					REQUIRE(cresp.ok);
					allow_s2_close.set_value();
				} else if (tc == PostAcquireCase::HB_EOF) {
					ExpectThrowsContaining(
					    [&]() { (void)WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_race", 2}); },
					    "UNEXPECTED_EOF");
					allow_s2_close.set_value();
				} else if (tc == PostAcquireCase::HB_ERROR) {
					ExpectThrowsContaining(
					    [&]() { (void)WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_race", 2}); },
					    "post-acquire retry error");
					allow_s2_close.set_value();
				} else if (tc == PostAcquireCase::HB_WRONG_OP) {
					ExpectThrowsContaining(
					    [&]() { (void)WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_race", 2}); },
					    "UNEXPECTED_RPC_RESPONSE");
					allow_s2_close.set_value();
				} else if (tc == PostAcquireCase::EOS_OK) {
					PersistentExchangeSender sender(plain, 5000);
					sender.SendEos(ep.canonical, ExchangeEosRequest {"q_race", 1, 0, 0});
					sender.CloseAll();
					allow_s2_close.set_value();
				} else if (tc == PostAcquireCase::ERR_FAIL) {
					PersistentExchangeSender sender(plain, 5000);
					ExpectThrowsContaining(
					    [&]() { sender.SendError(ep.canonical, ExchangeErrorRequest {"q_race", 1, 0, "abort"}); },
					    "sender post-acquire boom");
					allow_s2_close.set_value();
				}

				REQUIRE(srv_fut.get());
				listener->Stop();
				WorkerRpcClient::ClearConnectionPool();
			};

			run_post_acquire_race(PostAcquireCase::CLEANUP_OK);
			run_post_acquire_race(PostAcquireCase::HB_EOF);
			run_post_acquire_race(PostAcquireCase::HB_ERROR);
			run_post_acquire_race(PostAcquireCase::HB_WRONG_OP);
			run_post_acquire_race(PostAcquireCase::EOS_OK);
			run_post_acquire_race(PostAcquireCase::ERR_FAIL);
		}
	}

	// 3. C-1-8a: WorkerRpcServer::AcceptLoop survives CreateWakeupPipe EMFILE exception without std::terminate().
	{
		WorkerRpcHandlers handlers;
		handlers.on_heartbeat = [](const HeartbeatRequest &) {
			return HeartbeatResponse {true, 9};
		};
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(false), plain, mode);
		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server.Start();
		const auto ep = server.BoundEndpoint();

		// Pre-allocate an unconnected client socket BEFORE lowering RLIMIT_NOFILE to leave exactly 1 free FD:
		// connecting then wakes AcceptLoop(), ::accept() takes the last FD, and CreateWakeupPipe(::pipe) fails
		// deterministically with EMFILE (throwing PIPE_CREATE_FAILED inside AcceptLoop()).
		const int raw_fd = ::socket(AF_INET, SOCK_STREAM, 0);
		REQUIRE(raw_fd >= 0);
		sockaddr_in addr {};
		addr.sin_family = AF_INET;
		addr.sin_port = htons(ep.port);
		REQUIRE(::inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) == 1);

		const int next_fd = ProbeNextAvailableFd();
		REQUIRE(next_fd >= 0);
		{
			ScopedTemporaryFdLimit limit_one(static_cast<rlim_t>(next_fd + 1));
			if (limit_one.active) {
				REQUIRE(::connect(raw_fd, reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) == 0);
				// Server closes the accepted FD on PIPE_CREATE_FAILED unwind; client observes clean EOF.
				char eof_buf = 0;
				const ssize_t n = ::recv(raw_fd, &eof_buf, 1, 0);
				REQUIRE(n <= 0);
			}
		}
		::close(raw_fd);

		// After FD limit is restored, the SAME server must still be alive and serving RPCs!
		const auto alive_resp = WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_after_emfile", 1}, 5000);
		REQUIRE(alive_resp.ok);
		REQUIRE(alive_resp.worker_active_queries == 9);
		server.Stop();
		WorkerRpcClient::ClearConnectionPool();
	}

	// 4. C-1-8b: QueryExchangeHub::RegisterCancelCallback after early CancelQuery fires immediately without orphans.
	{
		QueryExchangeHub hub;
		REQUIRE_FALSE(hub.IsQueryCancelled("q_early_cancel"));
		REQUIRE(hub.ActiveChannelCount() == 0);
		REQUIRE(hub.ActiveRuntimeFilterCount() == 0);
		REQUIRE(hub.CancelledQueryCount() == 0);
		REQUIRE(hub.ActiveCancelCallbackCount() == 0);

		hub.PrepareChannel("q_early_cancel", 1, 0, 1, 1024);
		PublishRuntimeFilterRequest rf_req;
		rf_req.query_id = "q_early_cancel";
		rf_req.filter_id = 3;
		rf_req.filter_kind = 0;
		rf_req.has_bounds = true;
		rf_req.min_val = 1;
		rf_req.max_val = 10;
		hub.PublishRuntimeFilter(rf_req);

		std::atomic<uint64_t> pre_cb_calls {0};
		(void)hub.RegisterCancelCallback("q_early_cancel", [&]() { pre_cb_calls++; });
		REQUIRE(hub.ActiveChannelCount() == 1);
		REQUIRE(hub.ActiveRuntimeFilterCount() == 1);
		REQUIRE(hub.ActiveCancelCallbackCount() == 1);

		hub.CancelQuery("q_early_cancel", "cancelled early");
		REQUIRE(hub.IsQueryCancelled("q_early_cancel"));
		REQUIRE(hub.CancelledQueryCount() == 1);
		REQUIRE(pre_cb_calls.load() == 1);
		REQUIRE(hub.ActiveCancelCallbackCount() == 0);

		// Late RegisterCancelCallback fires immediately (outside hub lock) and stores zero orphaned callbacks.
		std::atomic<uint64_t> late_cb_calls {0};
		bool queried_hub_inside_cb = false;
		const uint64_t late_handle = hub.RegisterCancelCallback("q_early_cancel", [&]() {
			late_cb_calls++;
			queried_hub_inside_cb = hub.IsQueryCancelled("q_early_cancel");
		});
		REQUIRE(late_cb_calls.load() == 1);
		REQUIRE(queried_hub_inside_cb);
		REQUIRE(hub.ActiveCancelCallbackCount() == 0);
		hub.UnregisterCancelCallback("q_early_cancel", late_handle);

		// Exception thrown by late cancel callback is isolated cleanly.
		REQUIRE_NOTHROW(hub.RegisterCancelCallback("q_early_cancel", []() { throw std::runtime_error("cb error"); }));
		REQUIRE(hub.ActiveCancelCallbackCount() == 0);

		hub.CleanupQuery("q_early_cancel");
		REQUIRE_FALSE(hub.IsQueryCancelled("q_early_cancel"));
		REQUIRE(hub.ActiveChannelCount() == 0);
		REQUIRE(hub.ActiveRuntimeFilterCount() == 0);
		REQUIRE(hub.CancelledQueryCount() == 0);
		REQUIRE(hub.ActiveCancelCallbackCount() == 0);
	}

	// 5. C-1-8e: MultiProducerExchangeChannel::PushFrameBlocking releases state_mutex before waking consumer callbacks,
	//    serializes concurrent producers under tight credit, and rolls back pending_push_bytes on OOM.
	{
		DataChunk src;
		src.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT}, 4);
		for (idx_t r = 0; r < 4; r++) {
			FlatVector::GetDataMutable<int64_t>(src.data[0])[r] = static_cast<int64_t>(r + 10);
		}
		src.SetChildCardinality(4);
		const auto frame = DataChunkWireCodec::EncodeChunk(src, 1, 0, 0, optional_idx(), false);

		// 5a. Reentrant Task::Reschedule() synchronously calls PopChunkAsync() (acquiring state_mutex) during
		//     PushFrameBlocking() — deadlocked before C-1-8e, succeeds cleanly after.
		{
			MultiProducerExchangeChannel ch(1, frame.size() * 2);
			DataChunk popped_in_cb;
			DataChunkFrameHeader popped_hdr;
			PopStatus cb_pop_status = PopStatus::BLOCKED;

			auto reentrant_task = make_shared_ptr<ReentrantConsumerTask>([&]() {
				cb_pop_status =
				    ch.PopChunkAsync(Allocator::DefaultAllocator(), popped_in_cb, popped_hdr, InterruptState());
			});
			InterruptState consumer_int {weak_ptr<Task>(reentrant_task)};

			DataChunk initial_out;
			DataChunkFrameHeader initial_hdr;
			REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), initial_out, initial_hdr, consumer_int) ==
			        PopStatus::BLOCKED);
			REQUIRE(ch.PushFrameBlocking(0, frame, 5000) == ExchangePushResult::ACCEPTED);
			REQUIRE(reentrant_task->reschedule_count.load(std::memory_order_acquire) == 1);
			REQUIRE(cb_pop_status == PopStatus::CHUNK);
			REQUIRE(popped_in_cb.size() == 4);
			REQUIRE(popped_in_cb.GetValue(0, 0).GetValue<int64_t>() == 10);
		}

		// 5b. Concurrent producers competing for a 1-frame credit limit with async consumer draining.
		{
			MultiProducerExchangeChannel ch(2, frame.size());
			constexpr idx_t PER_PRODUCER = 8;
			std::atomic<idx_t> pushed {0};
			auto p0 = std::async(std::launch::async, [&]() {
				for (idx_t i = 0; i < PER_PRODUCER; i++) {
					REQUIRE(ch.PushFrameBlocking(0, frame, 5000) == ExchangePushResult::ACCEPTED);
					pushed.fetch_add(1, std::memory_order_relaxed);
				}
				ch.MarkProducerEos(0);
			});
			auto p1 = std::async(std::launch::async, [&]() {
				for (idx_t i = 0; i < PER_PRODUCER; i++) {
					REQUIRE(ch.PushFrameBlocking(1, frame, 5000) == ExchangePushResult::ACCEPTED);
					pushed.fetch_add(1, std::memory_order_relaxed);
				}
				ch.MarkProducerEos(1);
			});

			DuckDB db(nullptr);
			Connection con(db);
			idx_t popped = 0;
			while (true) {
				DataChunk out;
				DataChunkFrameHeader hdr;
				const auto st = ch.PopChunkBlocking(Allocator::DefaultAllocator(), out, hdr, *con.context);
				if (st == PopStatus::FINISHED) {
					break;
				}
				REQUIRE(st == PopStatus::CHUNK);
				REQUIRE(out.size() == 4);
				popped++;
			}
			p0.get();
			p1.get();
			REQUIRE(pushed.load() == PER_PRODUCER * 2);
			REQUIRE(popped == PER_PRODUCER * 2);
		}

		// 5c. BufferManager OOM inside PushFrameBlocking rolls back pending_push_bytes cleanly.
		{
			DBConfig config;
			config.options.maximum_memory = 1ULL * 1024ULL * 1024ULL;
			DuckDB tight_db(nullptr, &config);
			auto &tight_bm = BufferManager::GetBufferManager(*tight_db.instance);

			MultiProducerExchangeChannel oom_ch(1, 4ULL * 1024ULL * 1024ULL, &tight_bm);
			vector<data_t> huge_frame(2ULL * 1024ULL * 1024ULL, 0);
			REQUIRE_THROWS_AS(oom_ch.PushFrameBlocking(0, std::move(huge_frame), 5000), OutOfMemoryException);
			// Small frame still succeeds immediately afterward (proving pending_push_bytes was rolled back to 0).
			REQUIRE(oom_ch.PushFrameBlocking(0, frame, 5000) == ExchangePushResult::ACCEPTED);
		}
	}

	// 6. C-1-3: QueryExchangeHub::PublishRuntimeFilter validation & TryPushRuntimeFilterToTableScan invalid UTF-8.
	{
		QueryExchangeHub hub;

		// Inverted bounds (min_val > max_val) rejected.
		PublishRuntimeFilterRequest inverted_bounds;
		inverted_bounds.query_id = "q_rf_val";
		inverted_bounds.filter_id = 1;
		inverted_bounds.filter_kind = 0;
		inverted_bounds.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::MIN_MAX);
		inverted_bounds.has_bounds = true;
		inverted_bounds.min_val = 100;
		inverted_bounds.max_val = 50;
		ExpectThrowsContaining([&]() { hub.PublishRuntimeFilter(inverted_bounds); }, "INVALID_RUNTIME_FILTER_BOUNDS");

		// EXACT_IN_SET with empty bloom_keys and empty string_keys rejected.
		PublishRuntimeFilterRequest empty_exact;
		empty_exact.query_id = "q_rf_val";
		empty_exact.filter_id = 2;
		empty_exact.filter_kind = 1;
		empty_exact.effective_mode = static_cast<uint8_t>(AdaptiveFilterMode::EXACT_IN_SET);
		ExpectThrowsContaining([&]() { hub.PublishRuntimeFilter(empty_exact); }, "EMPTY_EXACT_RUNTIME_FILTER");

		// TryPushRuntimeFilterToTableScan fails open cleanly on invalid UTF-8 string_keys without throwing or mutating.
		auto scan_fn = CreateExchangeSourceTableFunction();
		scan_fn.filter_pushdown = true;
		scan_fn.projection_pushdown = true;
		PhysicalPlan dummy_plan(Allocator::DefaultAllocator());
		auto &scan_op = dummy_plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::VARCHAR}, BoundTableFunction(scan_fn),
		    make_uniq<ExchangeSourceBindData>(), vector<LogicalType> {LogicalType::VARCHAR},
		    vector<ColumnIndex> {ColumnIndex(0)}, vector<idx_t> {}, vector<string> {"s"}, nullptr, 10,
		    ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		auto &scan = scan_op.Cast<PhysicalTableScan>();

		PublishedRuntimeFilter bad_utf8_rf;
		bad_utf8_rf.state = FilterPublishState::PUBLISHED;
		bad_utf8_rf.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		bad_utf8_rf.string_keys = {"valid_ascii", string("\xFF\xFE", 2)};
		REQUIRE_FALSE(TryPushRuntimeFilterToTableScan(scan, 0, bad_utf8_rf));
		REQUIRE(scan.table_filters == nullptr);
	}
}

namespace {

void WaitUntilTrackedThreadsEquals(const WorkerRpcServer &server, idx_t expected) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (server.TrackedConnectionThreadCount() != expected && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::yield();
	}
}

#ifdef DUCKSKEIN_HAS_OPENSSL
struct TestSslCtxDeleter {
	void operator()(SSL_CTX *ctx) const noexcept {
		SSL_CTX_free(ctx);
	}
};

struct TestSslDeleter {
	void operator()(SSL *ssl) const noexcept {
		SSL_free(ssl);
	}
};

struct RawTlsClientConn {
	int fd = -1;
	std::unique_ptr<SSL_CTX, TestSslCtxDeleter> ctx;
	std::unique_ptr<SSL, TestSslDeleter> ssl;

	RawTlsClientConn() = default;
	RawTlsClientConn(const RawTlsClientConn &) = delete;
	RawTlsClientConn &operator=(const RawTlsClientConn &) = delete;
	RawTlsClientConn(RawTlsClientConn &&other) noexcept
	    : fd(other.fd), ctx(std::move(other.ctx)), ssl(std::move(other.ssl)) {
		other.fd = -1;
	}

	~RawTlsClientConn() {
		ssl.reset();
		ctx.reset();
		if (fd >= 0) {
			::close(fd);
			fd = -1;
		}
	}
};

RawTlsClientConn ConnectRawMtlsClient(const NormalizedEndpoint &ep, const GlobalWorkerSettings &client_settings) {
	RawTlsClientConn conn;
	conn.ctx.reset(SSL_CTX_new(TLS_client_method()));
	REQUIRE(conn.ctx != nullptr);
	REQUIRE(SSL_CTX_use_certificate_chain_file(conn.ctx.get(), client_settings.tls_cert_path.c_str()) == 1);
	REQUIRE(SSL_CTX_use_PrivateKey_file(conn.ctx.get(), client_settings.tls_key_path.c_str(), SSL_FILETYPE_PEM) == 1);
	REQUIRE(SSL_CTX_load_verify_locations(conn.ctx.get(), client_settings.tls_ca_path.c_str(), nullptr) == 1);
	SSL_CTX_set_verify(conn.ctx.get(), SSL_VERIFY_PEER, nullptr);

	conn.fd = ::socket(AF_INET, SOCK_STREAM, 0);
	REQUIRE(conn.fd >= 0);
	sockaddr_in addr {};
	addr.sin_family = AF_INET;
	addr.sin_port = htons(ep.port);
	REQUIRE(::inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) == 1);
	REQUIRE(::connect(conn.fd, reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) == 0);

	conn.ssl.reset(SSL_new(conn.ctx.get()));
	REQUIRE(conn.ssl != nullptr);
	REQUIRE(SSL_set_fd(conn.ssl.get(), conn.fd) == 1);
	REQUIRE(SSL_connect(conn.ssl.get()) == 1);
	return conn;
}
#endif

} // namespace

TEST_CASE("Network & RPC hardening: mTLS IP SAN, TLS IsPeerAlive, deferred handshake, EMFILE recovery, "
          "incremental recv, concurrency cap, bounded connect timeout, write_broken, and REMOTE_RPC_ERROR",
          "[duckskein][network][cluster]") {
	RaiseSoftFdLimitForPoolTest();
	WorkerRpcClient::ClearConnectionPool();
	GlobalWorkerSettings plain;

	// 1. M4-10: EnsureOpenSslInitialized() is safe and idempotent; pooled mTLS connections reuse cleanly.
	EnsureOpenSslInitialized();
	EnsureOpenSslInitialized();

#ifdef DUCKSKEIN_HAS_OPENSSL
	// 2. M4-1: Client mTLS enforces server IP SAN == endpoint.host (IPv4 & IPv6), rejecting wrong SAN & missing SAN
	//    while client certs continue to require no IP SAN.
	{
		TestMtlsPki pki;
		// Valid IPv4 (127.0.0.1) and IPv6 (::1) both match server SAN "IP:127.0.0.1,IP:::1".
		{
			auto v4_pair = EstablishLoopbackPair(/*is_ipv6=*/false, pki.ServerSettings(), pki.ValidClientSettings());
			REQUIRE(v4_pair.client->IsTls());
			REQUIRE(v4_pair.server->IsTls());
			v4_pair.client->SendRpcFrame(1, 0, {0xA1});
			RpcFrame f;
			REQUIRE(v4_pair.server->RecvRpcFrame(f));
			REQUIRE(f.payload == vector<data_t> {0xA1});
		}
		{
			auto v6_pair = EstablishLoopbackPair(/*is_ipv6=*/true, pki.ServerSettings(), pki.ValidClientSettings());
			REQUIRE(v6_pair.client->IsTls());
			REQUIRE(v6_pair.server->IsTls());
			v6_pair.client->SendRpcFrame(2, 0, {0xB2});
			RpcFrame f;
			REQUIRE(v6_pair.server->RecvRpcFrame(f));
			REQUIRE(f.payload == vector<data_t> {0xB2});
		}

		// Build a fresh CA plus two CA-signed server certs: (a) wrong IP SAN 10.0.0.99, (b) NO SAN at all.
		ScopedTempDir san_dir("duckskein_mtls_ip_san");
		auto ca = CreateSignedCert("DuckSkein-SAN-CA", 100, /*is_ca=*/true, /*is_server=*/false, nullptr);
		auto client = CreateSignedCert("san-client", 101, /*is_ca=*/false, /*is_server=*/false, &ca);
		auto wrong_san_srv =
		    CreateSignedCert("127.0.0.1", 102, /*is_ca=*/false, /*is_server=*/true, &ca, "IP:10.0.0.99");
		auto no_san_srv = CreateSignedCert("127.0.0.1", 103, /*is_ca=*/false, /*is_server=*/true, &ca, "");

		const string ca_path = san_dir.FilePath("ca.pem");
		const string cli_cert = san_dir.FilePath("cli.pem");
		const string cli_key = san_dir.FilePath("cli.key");
		const string wrong_cert = san_dir.FilePath("wrong_srv.pem");
		const string wrong_key = san_dir.FilePath("wrong_srv.key");
		const string nosan_cert = san_dir.FilePath("nosan_srv.pem");
		const string nosan_key = san_dir.FilePath("nosan_srv.key");
		WriteCertPem(ca_path, ca.cert.get());
		WriteCertPem(cli_cert, client.cert.get());
		WriteKeyPem(cli_key, client.key.get());
		WriteCertPem(wrong_cert, wrong_san_srv.cert.get());
		WriteKeyPem(wrong_key, wrong_san_srv.key.get());
		WriteCertPem(nosan_cert, no_san_srv.cert.get());
		WriteKeyPem(nosan_key, no_san_srv.key.get());

		GlobalWorkerSettings cli_settings;
		cli_settings.tls_cert_path = cli_cert;
		cli_settings.tls_key_path = cli_key;
		cli_settings.tls_ca_path = ca_path;

		auto expect_san_rejected = [&](const string &srv_cert, const string &srv_key) {
			GlobalWorkerSettings srv_settings;
			srv_settings.tls_cert_path = srv_cert;
			srv_settings.tls_key_path = srv_key;
			srv_settings.tls_ca_path = ca_path;

			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), srv_settings, mode);
			REQUIRE(mode == TlsMode::MTLS);
			const auto ep = listener->BoundEndpoint();

			auto accept_fut = std::async(std::launch::async, [&listener]() { return listener->Accept(); });
			ExpectThrowsContaining([&]() { (void)TcpClient::Connect(ep, cli_settings, 5000); }, "TLS_HANDSHAKE_FAILED");
			listener->Stop();
			REQUIRE(accept_fut.get() == nullptr);
		};

		expect_san_rejected(wrong_cert, wrong_key);
		expect_san_rejected(nosan_cert, nosan_key);
	}

	// 3. M4-2: TcpStream::IsPeerAlive() detects TLS close_notify (both unread via SSL_peek and
	// post-SSL_RECEIVED_SHUTDOWN),
	//    preserves unread decrypted app data, tolerates partial TLS records (SSL_ERROR_WANT_READ), and rejects corrupt
	//    TLS records (SSL_ERROR_SSL).
	{
		TestMtlsPki pki;
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), pki.ServerSettings(), mode);
		const auto ep = listener->BoundEndpoint();

		// 3a. Unread decrypted app byte + SSL_shutdown WITHOUT closing TCP fd -> IsPeerAlive() == false.
		{
			auto accept_fut = std::async(std::launch::async, [&listener]() { return listener->Accept(); });
			auto raw_client = ConnectRawMtlsClient(ep, pki.ValidClientSettings());
			auto server_stream = accept_fut.get();
			REQUIRE(server_stream != nullptr);
			REQUIRE(server_stream->IsTls());
			REQUIRE(server_stream->IsPeerAlive());

			// Send 1 encrypted application byte; repeated IsPeerAlive() probes must return true without consuming it
			// (exercising both POLLIN + SSL_peek > 0 and SSL_pending > 0).
			const data_t marker = 0x6B;
			REQUIRE(SSL_write(raw_client.ssl.get(), &marker, 1) == 1);
			REQUIRE(server_stream->IsPeerAlive());
			REQUIRE(server_stream->IsPeerAlive());
			data_t read_back = 0;
			server_stream->ReadExact(&read_back, 1, 5000);
			REQUIRE(read_back == marker);

			// Peer sends TLS close_notify via SSL_shutdown while keeping the underlying TCP socket open.
			(void)SSL_shutdown(raw_client.ssl.get());
			WaitUntilPeerDead(*server_stream);
			REQUIRE_FALSE(server_stream->IsPeerAlive());
			// Second check immediately sees SSL_RECEIVED_SHUTDOWN.
			REQUIRE_FALSE(server_stream->IsPeerAlive());
		}

		// 3b. Partial TLS record header (SSL_ERROR_WANT_READ -> true) followed by corrupt TLS record (SSL_ERROR_SSL ->
		//     false).
		{
			auto accept_fut = std::async(std::launch::async, [&listener]() { return listener->Accept(); });
			auto raw_client = ConnectRawMtlsClient(ep, pki.ValidClientSettings());
			auto server_stream = accept_fut.get();
			REQUIRE(server_stream != nullptr);

			// Exchange one byte so any post-handshake TLS 1.3 NewSessionTicket is drained and socket is quiescent.
			const data_t sync_byte = 0x19;
			REQUIRE(SSL_write(raw_client.ssl.get(), &sync_byte, 1) == 1);
			data_t got_sync = 0;
			server_stream->ReadExact(&got_sync, 1, 5000);
			REQUIRE(got_sync == sync_byte);
			REQUIRE(server_stream->IsPeerAlive());

			// Inject 3 raw bytes of an incomplete TLS record header -> POLLIN + SSL_ERROR_WANT_READ -> alive.
			const uint8_t partial_hdr[3] = {0x17, 0x03, 0x03};
			REQUIRE(::send(raw_client.fd, partial_hdr, sizeof(partial_hdr), 0) == 3);
			REQUIRE(server_stream->IsPeerAlive());

			// Complete the forged record with garbage ciphertext -> SSL_peek hits SSL_ERROR_SSL -> dead.
			uint8_t corrupt_tail[18] = {};
			corrupt_tail[0] = 0x00;
			corrupt_tail[1] = 0x10;
			std::memset(corrupt_tail + 2, 0xEE, 16);
			REQUIRE(::send(raw_client.fd, corrupt_tail, sizeof(corrupt_tail), 0) == 18);
			WaitUntilPeerDead(*server_stream);
			REQUIRE_FALSE(server_stream->IsPeerAlive());
		}

		listener->Stop();
	}

	// 4. M4-3: Deferred server mTLS handshake offloads SSL_accept from accept_thread onto worker threads.
	{
		TestMtlsPki pki;

		// 4a. Direct TcpListener::Accept(defer_tls_handshake=true) & CompleteServerTlsHandshake edge cases.
		{
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto tls_listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), pki.ServerSettings(), mode);
			const auto ep = tls_listener->BoundEndpoint();

			// Valid deferred handshake + idempotent second call.
			{
				auto srv_fut = std::async(std::launch::async, [&]() {
					auto s = tls_listener->Accept(/*defer_tls_handshake=*/true);
					REQUIRE(s != nullptr);
					REQUIRE(s->CompleteServerTlsHandshake(5000));
					REQUIRE(s->CompleteServerTlsHandshake(5000));
					return s;
				});
				auto cli = TcpClient::Connect(ep, pki.ValidClientSettings(), 5000);
				auto srv = srv_fut.get();
				cli->SendRpcFrame(11, 0, {1, 2, 3});
				RpcFrame f;
				REQUIRE(srv->RecvRpcFrame(f));
				REQUIRE(f.payload == vector<data_t> {1, 2, 3});
			}

			// Silent plaintext client times out CompleteServerTlsHandshake cleanly and closes the stream.
			{
				auto srv_fut = std::async(std::launch::async, [&]() {
					auto s = tls_listener->Accept(/*defer_tls_handshake=*/true);
					REQUIRE(s != nullptr);
					REQUIRE_FALSE(s->CompleteServerTlsHandshake(/*timeout_ms=*/25));
					REQUIRE_FALSE(s->IsOpen());
					REQUIRE_FALSE(s->CompleteServerTlsHandshake(25));
					TcpStream moved_out(std::move(*s));
					REQUIRE_FALSE(s->CompleteServerTlsHandshake(25));
				});
				auto silent = TcpClient::Connect(ep, plain, 5000);
				srv_fut.get();
				silent->Close();
			}

			// Concurrent Close() immediately interrupts a stalled CompleteServerTlsHandshake().
			{
				std::promise<std::shared_ptr<TcpStream>> stream_ready;
				auto stream_ready_fut = stream_ready.get_future();
				auto srv_fut = std::async(std::launch::async, [&]() -> bool {
					auto accepted = tls_listener->Accept(/*defer_tls_handshake=*/true);
					if (!accepted) {
						stream_ready.set_value(nullptr);
						return false;
					}
					std::shared_ptr<TcpStream> shared_srv(accepted.release());
					stream_ready.set_value(shared_srv);
					return shared_srv->CompleteServerTlsHandshake(5000);
				});
				auto silent = TcpClient::Connect(ep, plain, 5000);
				auto shared_srv = stream_ready_fut.get();
				REQUIRE(shared_srv != nullptr);
				const data_t partial_hello[5] = {0x16, 0x03, 0x01, 0x01, 0x00};
				silent->WriteExact(partial_hello, sizeof(partial_hello), 5000);
				shared_srv->Close();
				REQUIRE_FALSE(srv_fut.get());
				silent->Close();
			}

			tls_listener->Stop();
		}

		// 4b. WorkerRpcServer mTLS accept_thread is NOT blocked by a stalled TLS peer, and Stop() interrupts it
		//     immediately.
		{
			WorkerRpcClient::ClearConnectionPool();
			WorkerRpcHandlers handlers;
			handlers.on_heartbeat = [](const HeartbeatRequest &) {
				return HeartbeatResponse {true, 42};
			};
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), pki.ServerSettings(), mode);
			WorkerRpcServer server(std::move(listener), std::move(handlers));
			server.Start();
			const auto ep = server.BoundEndpoint();

			// Stall connection #1 mid-ClientHello on raw TCP without completing TLS.
			auto stalled = TcpClient::Connect(ep, plain, 5000);
			const data_t partial_hello[5] = {0x16, 0x03, 0x01, 0x01, 0x00};
			stalled->WriteExact(partial_hello, sizeof(partial_hello), 5000);

			// Valid mTLS client #2 must succeed immediately (well below the 5000ms TLS handshake timeout).
			const auto t0 = std::chrono::steady_clock::now();
			const auto hb =
			    WorkerRpcClient::Heartbeat(ep, pki.ValidClientSettings(), HeartbeatRequest {"q_m43", 1}, 2000);
			const auto elapsed_ms =
			    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
			REQUIRE(hb.ok);
			REQUIRE(hb.worker_active_queries == 42);
			REQUIRE(elapsed_ms < 2000);

			// Second pooled mTLS Heartbeat reuses the pooled connection (exercises M4-10 + M4-2 on pool Acquire).
			const auto before_stats = WorkerRpcClient::GetConnectionPoolStats();
			const auto hb2 =
			    WorkerRpcClient::Heartbeat(ep, pki.ValidClientSettings(), HeartbeatRequest {"q_m43", 2}, 2000);
			REQUIRE(hb2.ok);
			REQUIRE(WorkerRpcClient::GetConnectionPoolStats().hits >= before_stats.hits + 1ULL);

			// Stop() must wake and terminate the stalled handshake worker thread promptly.
			const auto stop_t0 = std::chrono::steady_clock::now();
			server.Stop();
			const auto stop_ms =
			    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stop_t0)
			        .count();
			REQUIRE(stop_ms < 2000);
			REQUIRE(server.TrackedConnectionThreadCount() == 0);
			stalled->Close();
			WorkerRpcClient::ClearConnectionPool();
		}
	}
#endif

	// 5. M4-4: WorkerRpcServer::AcceptLoop survives ::accept() EMFILE (0 free FDs) via wakeable backoff and resumes
	//    serving once FDs become available; Stop() wakes backoff immediately.
	{
		WorkerRpcHandlers handlers;
		handlers.on_heartbeat = [](const HeartbeatRequest &) {
			return HeartbeatResponse {true, 77};
		};
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server.Start();
		const auto ep = server.BoundEndpoint();

		const int raw_fd = ::socket(AF_INET, SOCK_STREAM, 0);
		REQUIRE(raw_fd >= 0);
		sockaddr_in addr {};
		addr.sin_family = AF_INET;
		addr.sin_port = htons(ep.port);
		REQUIRE(::inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) == 1);

		const int next_fd = ProbeNextAvailableFd();
		REQUIRE(next_fd >= 0);
		{
			// 0 free FDs: ::connect() wakes accept_thread and ::accept() fails with EMFILE -> ACCEPT_EMFILE backoff.
			ScopedTemporaryFdLimit limit_zero(static_cast<rlim_t>(next_fd));
			if (limit_zero.active) {
				REQUIRE(::connect(raw_fd, reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) == 0);
				// Yield so accept_thread observes POLLIN and enters the EMFILE catch/backoff path.
				for (int i = 0; i < 64; i++) {
					std::this_thread::yield();
				}
			}
		}
		::close(raw_fd);

		// Once FD headroom is restored, the SAME server continues accepting and handling RPCs!
		const auto resp = WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_emfile_recover", 1}, 5000);
		REQUIRE(resp.ok);
		REQUIRE(resp.worker_active_queries == 77);
		server.Stop();
		WorkerRpcClient::ClearConnectionPool();
	}

	// 6. M4-6: Incremental RecvRpcFrame allocation + WorkerRpcServer max_concurrent_connections cap & proactive
	// reaping.
	{
		// 6a. Malicious 16-byte header claiming 64 MiB followed by EOF or stall fails cleanly without allocating 64
		// MiB.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			vector<data_t> bogus(RPC_FRAME_HEADER_BYTES + 8, 0);
			WriteLeU32(bogus.data(), RPC_FRAME_MAGIC);
			bogus[4] = static_cast<data_t>(RPC_FRAME_VERSION);
			WriteLeU32(bogus.data() + 8, 64U * 1024U * 1024U);
			pair.client->WriteExact(bogus.data(), bogus.size(), 5000);
			pair.client->Close();
			RpcFrame f;
			ExpectThrowsContaining([&]() { (void)pair.server->RecvRpcFrame(f, DEFAULT_MAX_RPC_PAYLOAD_BYTES, 5000); },
			                       "UNEXPECTED_EOF");
		}
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			vector<data_t> stall_hdr(RPC_FRAME_HEADER_BYTES, 0);
			WriteLeU32(stall_hdr.data(), RPC_FRAME_MAGIC);
			stall_hdr[4] = static_cast<data_t>(RPC_FRAME_VERSION);
			WriteLeU32(stall_hdr.data() + 8, 64U * 1024U * 1024U);
			pair.client->WriteExact(stall_hdr.data(), stall_hdr.size(), 5000);
			RpcFrame f;
			ExpectThrowsContaining([&]() { (void)pair.server->RecvRpcFrame(f, DEFAULT_MAX_RPC_PAYLOAD_BYTES, 25); },
			                       "IO_TIMEOUT");
		}
		// Multi-chunk (> 64 KiB) valid payload round-trip + plaintext CompleteServerTlsHandshake no-op.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			REQUIRE(pair.server->CompleteServerTlsHandshake(5000));
			vector<data_t> payload(200 * 1024);
			for (idx_t i = 0; i < payload.size(); i++) {
				payload[i] = static_cast<data_t>((i * 13 + 5) & 0xFFU);
			}
			auto send_fut = std::async(std::launch::async, [&]() { pair.client->SendRpcFrame(71, 0, payload, 5000); });
			RpcFrame got;
			REQUIRE(pair.server->RecvRpcFrame(got, DEFAULT_MAX_RPC_PAYLOAD_BYTES, 5000));
			send_fut.get();
			REQUIRE(got.payload == payload);
		}

		// 6b. WorkerRpcServer rejects max_concurrent_connections == 0, enforces hard cap, and proactively reaps
		//     finished connection threads with zero subsequent accepts.
		{
			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto bad_listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
			ExpectThrowsContaining([&]() { WorkerRpcServer srv(std::move(bad_listener), WorkerRpcHandlers {}, 0); },
			                       "INVALID_MAX_CONNECTIONS");

			WorkerRpcHandlers handlers;
			handlers.on_heartbeat = [](const HeartbeatRequest &) {
				return HeartbeatResponse {true, 3};
			};
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
			WorkerRpcServer server(std::move(listener), std::move(handlers), /*max_concurrent_connections_p=*/2);
			REQUIRE(server.MaxConcurrentConnections() == 2);
			REQUIRE(server.RejectedConnections() == 0);
			server.Start();
			const auto ep = server.BoundEndpoint();

			auto send_raw_hb = [](TcpStream &s) {
				s.SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HEARTBEAT_REQ), 0,
				               EncodeHeartbeatRequest(HeartbeatRequest {"q_cap", 1}), 5000);
				RpcFrame resp;
				REQUIRE(s.RecvRpcFrame(resp, DEFAULT_MAX_RPC_PAYLOAD_BYTES, 5000));
				REQUIRE(resp.msg_type == static_cast<uint16_t>(RpcMessageType::HEARTBEAT_RESP));
			};

			auto c1 = TcpClient::Connect(ep, plain, 5000);
			auto c2 = TcpClient::Connect(ep, plain, 5000);
			send_raw_hb(*c1);
			send_raw_hb(*c2);
			REQUIRE(server.TrackedConnectionThreadCount() == 2);

			// 3rd simultaneous connection exceeds cap == 2 and is immediately closed without spawning a thread.
			auto c3 = TcpClient::Connect(ep, plain, 5000);
			RpcFrame rejected_resp;
			bool c3_rejected = false;
			try {
				c3_rejected = !c3->RecvRpcFrame(rejected_resp, 1024, 5000);
			} catch (const std::exception &) {
				c3_rejected = true;
			}
			REQUIRE(c3_rejected);
			c3->Close();
			REQUIRE(server.RejectedConnections() >= 1);
			REQUIRE(server.TrackedConnectionThreadCount() == 2);

			// Closing c1 and c2 triggers proactive reaper_thread cleanup all the way to 0 WITHOUT any new accept!
			c1->Close();
			WaitUntilTrackedThreadsEquals(server, 1);
			REQUIRE(server.TrackedConnectionThreadCount() == 1);

			c2->Close();
			WaitUntilTrackedThreadsEquals(server, 0);
			REQUIRE(server.TrackedConnectionThreadCount() == 0);

			// Server accepts new work cleanly after slots are freed.
			auto c4 = TcpClient::Connect(ep, plain, 5000);
			send_raw_hb(*c4);
			c4->Close();
			WaitUntilTrackedThreadsEquals(server, 0);
			REQUIRE(server.TrackedConnectionThreadCount() == 0);

			server.Stop();
		}
	}

	// 7. M4-8: Bounded connect/handshake timeout separated from long RPC execution timeout & single shared deadline.
	{
		REQUIRE(WorkerRpcClient::EffectiveConnectTimeoutMs(300000) == DEFAULT_CONNECT_TIMEOUT_MS);
		REQUIRE(WorkerRpcClient::EffectiveConnectTimeoutMs(DEFAULT_CONNECT_TIMEOUT_MS) == DEFAULT_CONNECT_TIMEOUT_MS);
		REQUIRE(WorkerRpcClient::EffectiveConnectTimeoutMs(250) == 250);
		REQUIRE(WorkerRpcClient::EffectiveConnectTimeoutMs(0) == 0);

#ifdef DUCKSKEIN_HAS_OPENSSL
		TestMtlsPki pki;
		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto silent_srv = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
		const auto ep = silent_srv->BoundEndpoint();
		std::promise<void> release_srv;
		auto release_fut = release_srv.get_future();
		auto accept_fut = std::async(std::launch::async, [&]() {
			auto s = silent_srv->Accept();
			release_fut.wait();
			if (s) {
				s->Close();
			}
		});

		const auto t0 = std::chrono::steady_clock::now();
		StartStageRequest sreq;
		sreq.query_id = "q_m48";
		ExpectThrowsContaining(
		    [&]() { (void)WorkerRpcClient::StartStageTask(ep, pki.ValidClientSettings(), sreq, /*timeout_ms=*/40); },
		    "TLS_HANDSHAKE_FAILED");
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
		REQUIRE(elapsed_ms < 2000);

		release_srv.set_value();
		accept_fut.get();
		silent_srv->Stop();
#endif
	}

	// 8. M4-5: Partial/failed writes mark TcpStream::IsWriteBroken() and prevent WorkerRpcServer from splicing
	//    ERROR_RESP into a half-written frame.
	{
		// 8a. Direct TcpStream write_broken on WriteExact timeout, SendRpcFrame timeout, and socket IO_ERROR.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			REQUIRE_FALSE(pair.client->IsWriteBroken());
			vector<data_t> big(4 * 1024 * 1024, 0x5A);
			ExpectThrowsContaining([&]() { pair.client->WriteExact(big.data(), big.size(), /*timeout_ms=*/25); },
			                       "IO_TIMEOUT");
			REQUIRE(pair.client->IsWriteBroken());
			TcpStream moved_out(std::move(*pair.client));
			REQUIRE_FALSE(pair.client->IsWriteBroken());
			REQUIRE(moved_out.IsWriteBroken());
		}
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			vector<data_t> big(4 * 1024 * 1024, 0x3C);
			ExpectThrowsContaining([&]() { pair.client->SendRpcFrame(9, 0, big, /*timeout_ms=*/25); }, "IO_TIMEOUT");
			REQUIRE(pair.client->IsWriteBroken());
		}
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			const vector<data_t> unread(1024, 0xAA);
			pair.client->WriteExact(unread.data(), unread.size(), 5000);
			pair.server->Close();
			vector<data_t> big(2 * 1024 * 1024, 0xBB);
			ExpectThrowsContaining([&]() { pair.client->WriteExact(big.data(), big.size(), 5000); }, "IO_ERROR");
			REQUIRE(pair.client->IsWriteBroken());
		}

		// 8b. WorkerRpcServer::HandleConnection breaks cleanly without writing ERROR_RESP when DispatchFrame fails
		//     mid-SendRpcFrame (write_broken == true).
		{
			std::promise<void> handler_entered;
			std::promise<void> allow_return;
			auto allow_return_fut = allow_return.get_future();

			WorkerRpcHandlers handlers;
			handlers.on_hello = [&](const HelloRequest &) {
				handler_entered.set_value();
				allow_return_fut.wait();
				WorkerProbeResult res;
				res.reachable = true;
				res.detail = string(4 * 1024 * 1024, 'R');
				return res;
			};
			handlers.on_heartbeat = [](const HeartbeatRequest &) {
				return HeartbeatResponse {true, 5};
			};

			TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
			auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
			WorkerRpcServer server(std::move(listener), std::move(handlers));
			server.Start();
			const auto ep = server.BoundEndpoint();

			{
				auto raw = TcpClient::Connect(ep, plain, 5000);
				raw->SendRpcFrame(static_cast<uint16_t>(RpcMessageType::HELLO_REQ), 0,
				                  EncodeHelloRequest(HelloRequest {"c", "p"}), 5000);
				handler_entered.get_future().wait();
				raw->Close();
				allow_return.set_value();
			}

			// Server stays healthy after breaking out of the write-broken connection.
			const auto hb = WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_m45_ok", 1}, 5000);
			REQUIRE(hb.ok);
			REQUIRE(hb.worker_active_queries == 5);
			server.Stop();
			WorkerRpcClient::ClearConnectionPool();
		}
	}

	// 9. M4-9: REMOTE_RPC_ERROR containing socket-error keywords NEVER triggers a false socket-level retry.
	{
		WorkerRpcClient::ClearConnectionPool();
		std::atomic<uint64_t> hb_calls {0};
		std::atomic<uint64_t> eos_calls {0};
		std::atomic<bool> fail_remote {false};

		WorkerRpcHandlers handlers;
		handlers.on_heartbeat = [&](const HeartbeatRequest &) {
			hb_calls.fetch_add(1, std::memory_order_acq_rel);
			if (fail_remote.load(std::memory_order_acquire)) {
				throw std::runtime_error("downstream IO_ERROR and UNEXPECTED_EOF on STREAM_CLOSED");
			}
			return HeartbeatResponse {true, 1};
		};
		handlers.on_exchange_eos = [&](const ExchangeEosRequest &) {
			eos_calls.fetch_add(1, std::memory_order_acq_rel);
			if (fail_remote.load(std::memory_order_acquire)) {
				throw std::runtime_error("remote operator IO_ERROR / UNEXPECTED_EOF");
			}
		};

		TlsMode mode = TlsMode::PLAINTEXT_LOOPBACK;
		auto listener = TcpListener::Bind(MakeLoopbackEphemeral(/*is_ipv6=*/false), plain, mode);
		WorkerRpcServer server(std::move(listener), std::move(handlers));
		server.Start();
		const auto ep = server.BoundEndpoint();

		// Warm up the connection pool so the failing call uses a pooled socket (`from_pool == true`).
		REQUIRE(WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_m49", 1}, 5000).ok);
		REQUIRE(hb_calls.load(std::memory_order_acquire) == 1);
		REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 1);

		fail_remote.store(true, std::memory_order_release);
		ExpectThrowsContaining(
		    [&]() { (void)WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_m49", 2}, 5000); },
		    "REMOTE_RPC_ERROR");
		// Exactly 1 remote execution on the failing call (total 2, NOT 3).
		REQUIRE(hb_calls.load(std::memory_order_acquire) == 2);

		// Same check for PersistentExchangeSender::SendEos (which has allow_recv_retry == true).
		fail_remote.store(false, std::memory_order_release);
		REQUIRE(WorkerRpcClient::Heartbeat(ep, plain, HeartbeatRequest {"q_m49", 3}, 5000).ok);
		REQUIRE(WorkerRpcClient::GetConnectionPoolStats().idle_connections == 1);

		fail_remote.store(true, std::memory_order_release);
		PersistentExchangeSender sender(plain, 5000);
		ExpectThrowsContaining([&]() { sender.SendEos(ep.canonical, ExchangeEosRequest {"q_m49", 1, 0, 0}); },
		                       "REMOTE_RPC_ERROR");
		REQUIRE(eos_calls.load(std::memory_order_acquire) == 1);
		sender.CloseAll();

		server.Stop();
		WorkerRpcClient::ClearConnectionPool();
	}

	// 10. M4-11: DEFAULT_MAX_RPC_PAYLOAD_BYTES leaves 1 MiB above the largest DataChunkWireCodec frame, and
	//     SendRpcFrame rejects oversized payloads locally with RPC_PAYLOAD_TOO_LARGE without corrupting the stream.
	{
		constexpr uint64_t REQUEST_OVERHEAD = 1024ULL * 1024ULL;
		REQUIRE(DEFAULT_MAX_RPC_PAYLOAD_BYTES == DataChunkWireCodec::DEFAULT_MAX_FRAME_BYTES + REQUEST_OVERHEAD);

		// The other fields of an ExchangeDataRequest do not depend on the size of the frame.
		{
			ExchangeDataRequest max_chunk_req;
			max_chunk_req.query_id = "q_m411_max_frame";
			max_chunk_req.exchange_id = 1;
			max_chunk_req.partition_id = 0;
			max_chunk_req.producer_partition = 0;
			max_chunk_req.chunk_frame_bytes.assign(1024, 0x11);
			const auto encoded = EncodeExchangeDataRequest(max_chunk_req);
			REQUIRE(encoded.size() > 1024);
			REQUIRE(encoded.size() <= 1024 + REQUEST_OVERHEAD);
		}

		// SendRpcFrame fails fast locally for payload.size() > DEFAULT_MAX_RPC_PAYLOAD_BYTES without sending bytes.
		{
			auto pair = EstablishLoopbackPair(/*is_ipv6=*/false, plain, plain);
			vector<data_t> oversized(DEFAULT_MAX_RPC_PAYLOAD_BYTES + 1, 0x22);
			ExpectThrowsContaining([&]() { pair.client->SendRpcFrame(7, 0, oversized, 5000); },
			                       "RPC_PAYLOAD_TOO_LARGE");
			REQUIRE(pair.client->IsOpen());
			REQUIRE_FALSE(pair.client->IsWriteBroken());
			// Stream remains completely healthy and synchronized for subsequent valid frames!
			pair.client->SendRpcFrame(7, 0, {0xAB, 0xCD}, 5000);
			RpcFrame ok_frame;
			REQUIRE(pair.server->RecvRpcFrame(ok_frame, DEFAULT_MAX_RPC_PAYLOAD_BYTES, 5000));
			REQUIRE(ok_frame.msg_type == 7);
			REQUIRE(ok_frame.payload == vector<data_t> {0xAB, 0xCD});
		}
	}
}
