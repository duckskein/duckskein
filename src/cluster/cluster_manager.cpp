#include "duckskein/cluster/cluster_manager.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckskein/core_seam_manifest.hpp"
#include "duckskein/plan_ir/plan_envelope.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <sstream>

namespace duckdb {
namespace duckskein {

namespace {

bool ParseIPv4Address(const string &host, std::array<uint8_t, 4> &octets) {
	idx_t pos = 0;
	for (idx_t part = 0; part < 4; part++) {
		if (pos >= host.size()) {
			return false;
		}
		idx_t start = pos;
		uint32_t value = 0;
		while (pos < host.size() && host[pos] != '.') {
			const unsigned char c = static_cast<unsigned char>(host[pos]);
			if (!std::isdigit(c)) {
				return false;
			}
			value = value * 10U + static_cast<uint32_t>(c - '0');
			if (value > 255U) {
				return false;
			}
			pos++;
		}
		if (pos == start) {
			return false;
		}
		octets[part] = static_cast<uint8_t>(value);
		if (part < 3) {
			if (pos >= host.size() || host[pos] != '.') {
				return false;
			}
			pos++;
		}
	}
	return pos == host.size();
}

bool ParseIPv6SegmentList(const string &segment_list, bool allow_ipv4_tail, vector<uint16_t> &groups) {
	if (segment_list.empty()) {
		return true;
	}
	if (segment_list.front() == ':' || segment_list.back() == ':') {
		return false;
	}
	idx_t pos = 0;
	while (pos < segment_list.size()) {
		idx_t next_colon = segment_list.find(':', pos);
		const bool is_last = (next_colon == string::npos);
		const string token = is_last ? segment_list.substr(pos) : segment_list.substr(pos, next_colon - pos);
		if (token.empty()) {
			return false;
		}
		if (token.find('.') != string::npos) {
			if (!allow_ipv4_tail || !is_last) {
				return false;
			}
			std::array<uint8_t, 4> v4 {};
			if (!ParseIPv4Address(token, v4)) {
				return false;
			}
			groups.push_back(static_cast<uint16_t>((static_cast<uint16_t>(v4[0]) << 8U) | v4[1]));
			groups.push_back(static_cast<uint16_t>((static_cast<uint16_t>(v4[2]) << 8U) | v4[3]));
			return true;
		}
		if (token.size() > 4) {
			return false;
		}
		uint32_t group_val = 0;
		for (char ch : token) {
			const unsigned char c = static_cast<unsigned char>(ch);
			if (!std::isxdigit(c)) {
				return false;
			}
			uint32_t digit = 0;
			if (c >= '0' && c <= '9') {
				digit = static_cast<uint32_t>(c - '0');
			} else if (c >= 'a' && c <= 'f') {
				digit = static_cast<uint32_t>(10 + (c - 'a'));
			} else {
				digit = static_cast<uint32_t>(10 + (c - 'A'));
			}
			group_val = (group_val << 4U) | digit;
		}
		groups.push_back(static_cast<uint16_t>(group_val));
		if (is_last) {
			break;
		}
		pos = next_colon + 1;
	}
	return true;
}

bool ParseIPv6Address(const string &host, std::array<uint16_t, 8> &groups) {
	if (host.empty()) {
		return false;
	}
	const auto dcolon = host.find("::");
	vector<uint16_t> left_groups;
	vector<uint16_t> right_groups;
	if (dcolon == string::npos) {
		if (!ParseIPv6SegmentList(host, true, left_groups) || left_groups.size() != 8) {
			return false;
		}
		for (idx_t i = 0; i < 8; i++) {
			groups[i] = left_groups[i];
		}
		return true;
	}

	const string left_str = host.substr(0, dcolon);
	const string right_str = host.substr(dcolon + 2);
	if (right_str.find("::") != string::npos) {
		return false;
	}
	if (!ParseIPv6SegmentList(left_str, false, left_groups) || !ParseIPv6SegmentList(right_str, true, right_groups)) {
		return false;
	}
	if (left_groups.size() + right_groups.size() >= 8) {
		return false;
	}
	groups.fill(0);
	for (idx_t i = 0; i < left_groups.size(); i++) {
		groups[i] = left_groups[i];
	}
	const idx_t right_start = 8 - right_groups.size();
	for (idx_t i = 0; i < right_groups.size(); i++) {
		groups[right_start + i] = right_groups[i];
	}
	return true;
}

string FormatIPv4Canonical(const std::array<uint8_t, 4> &octets) {
	return StringUtil::Format("%u.%u.%u.%u", static_cast<unsigned>(octets[0]), static_cast<unsigned>(octets[1]),
	                          static_cast<unsigned>(octets[2]), static_cast<unsigned>(octets[3]));
}

// Formats an IPv6 address per RFC 5952 (lowercase hex, no leading zeros, longest zero run >= 2 compressed).
string FormatIPv6Canonical(const std::array<uint16_t, 8> &groups) {
	idx_t best_start = 8;
	idx_t best_len = 0;
	idx_t cur_start = 0;
	idx_t cur_len = 0;
	for (idx_t i = 0; i < 8; i++) {
		if (groups[i] == 0) {
			if (cur_len == 0) {
				cur_start = i;
			}
			cur_len++;
			if (cur_len > best_len) {
				best_start = cur_start;
				best_len = cur_len;
			}
		} else {
			cur_len = 0;
		}
	}
	if (best_len < 2) {
		best_start = 8;
		best_len = 0;
	}

	string out;
	for (idx_t i = 0; i < 8; i++) {
		if (i == best_start) {
			out += "::";
			i += best_len - 1;
			continue;
		}
		if (i > 0 && i != best_start + best_len) {
			out.push_back(':');
		}
		out += StringUtil::Format("%x", static_cast<unsigned>(groups[i]));
	}
	return out;
}

bool ParsePortNumber(const string &port_str, uint16_t &port_out) {
	if (port_str.empty()) {
		return false;
	}
	uint64_t value = 0;
	for (char ch : port_str) {
		const unsigned char c = static_cast<unsigned char>(ch);
		if (!std::isdigit(c)) {
			return false;
		}
		value = value * 10ULL + static_cast<uint64_t>(c - '0');
		if (value > 65535ULL) {
			return false;
		}
	}
	if (value == 0) {
		return false;
	}
	port_out = static_cast<uint16_t>(value);
	return true;
}

void VerifyReadableTlsFile(const char *setting_name, const string &path) {
	std::error_code ec;
	const bool is_reg = std::filesystem::is_regular_file(path, ec);
	std::ifstream file(path, std::ios::binary);
	if (ec || !is_reg || !file.is_open()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNREADABLE_TLS_FILE",
		                    string(setting_name) + " path '" + path + "' does not exist or is not a readable file");
	}
}

bool IsAllWhitespace(const string &value) {
	for (char ch : value) {
		if (!std::isspace(static_cast<unsigned char>(ch))) {
			return false;
		}
	}
	return true;
}

static constexpr uint64_t MAX_STOP_WORKER_WAIT_MS = 1000000000000ULL;

enum class ProbeCompatCode : uint8_t {
	OK = 0,
	UNREACHABLE = 1,
	ENDPOINT_MISMATCH = 2,
	PROTOCOL_MISMATCH = 3,
	BUILD_MISMATCH = 4,
	EXECUTION_PROFILE_MISMATCH = 5,
	CATALOG_MISMATCH = 6
};

struct ProbeCompatVerdict {
	ProbeCompatCode code = ProbeCompatCode::OK;
	string reason;
	string detail;
};

// Single authoritative compatibility predicate shared across AddWorker, SelectCluster, ListWorkers, and
// RunClusterCheck so membership validation and runtime selection never diverge (M2-19).
ProbeCompatVerdict EvaluateProbeCompatibility(const NormalizedEndpoint &endpoint, const WorkerProbeResult &probe,
                                              const string &local_core_build_id,
                                              const string &local_execution_profile_id) {
	ProbeCompatVerdict verdict;
	if (!probe.reachable) {
		verdict.code = ProbeCompatCode::UNREACHABLE;
		verdict.reason = probe.detail.empty() ? "UNREACHABLE" : probe.detail;
		verdict.detail = probe.detail.empty() ? "Worker endpoint is unreachable" : probe.detail;
		return verdict;
	}

	string normalized_advertised;
	try {
		normalized_advertised = ParseAndNormalizeEndpoint(probe.advertised_endpoint).canonical;
	} catch (const std::exception &) {
		normalized_advertised.clear();
	}
	if (normalized_advertised != endpoint.canonical) {
		verdict.code = ProbeCompatCode::ENDPOINT_MISMATCH;
		verdict.reason =
		    "ENDPOINT_MISMATCH: advertised '" + probe.advertised_endpoint + "', expected '" + endpoint.canonical + "'";
		verdict.detail =
		    "Advertised endpoint '" + probe.advertised_endpoint + "' does not match '" + endpoint.canonical + "'";
		return verdict;
	}

	if (probe.protocol_version != "1") {
		verdict.code = ProbeCompatCode::PROTOCOL_MISMATCH;
		verdict.reason = "PROTOCOL_MISMATCH";
		verdict.detail = "Protocol version mismatch: local='1', remote='" + probe.protocol_version + "'";
		return verdict;
	}

	if (probe.core_build_id != local_core_build_id) {
		verdict.code = ProbeCompatCode::BUILD_MISMATCH;
		verdict.reason = "BUILD_MISMATCH";
		verdict.detail =
		    "Core build mismatch: local='" + local_core_build_id + "', remote='" + probe.core_build_id + "'";
		return verdict;
	}

	if (probe.execution_profile_id != local_execution_profile_id) {
		verdict.code = ProbeCompatCode::EXECUTION_PROFILE_MISMATCH;
		verdict.reason = "EXECUTION_PROFILE_MISMATCH";
		verdict.detail = "Execution profile mismatch: local='" + local_execution_profile_id + "', remote='" +
		                 probe.execution_profile_id + "'";
		return verdict;
	}

	if (!probe.catalog_parity) {
		verdict.code = ProbeCompatCode::CATALOG_MISMATCH;
		verdict.reason = "CATALOG_MISMATCH";
		verdict.detail = probe.detail.empty() ? "Catalog or required extension parity check failed" : probe.detail;
		return verdict;
	}

	verdict.code = ProbeCompatCode::OK;
	verdict.detail = probe.detail.empty() ? "Ready" : probe.detail;
	return verdict;
}

} // namespace

NormalizedEndpoint ParseAndNormalizeEndpoint(const string &raw) {
	if (raw.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "Endpoint must not be empty; expected literal IPv4:port or [IPv6]:port");
	}

	string host_part;
	string port_part;
	bool bracketed = false;

	if (raw.front() == '[') {
		bracketed = true;
		const auto close_bracket = raw.find(']');
		if (close_bracket == string::npos || close_bracket + 1 >= raw.size() || raw[close_bracket + 1] != ':') {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
			                    "Malformed bracketed IPv6 endpoint '" + raw + "'; expected [IPv6]:port");
		}
		host_part = raw.substr(1, close_bracket - 1);
		port_part = raw.substr(close_bracket + 2);
	} else {
		const auto colon_pos = raw.find(':');
		if (colon_pos == string::npos || raw.find(':', colon_pos + 1) != string::npos) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
			                    "Invalid endpoint '" + raw + "'; expected literal IPv4:port or bracketed [IPv6]:port");
		}
		host_part = raw.substr(0, colon_pos);
		port_part = raw.substr(colon_pos + 1);
	}

	uint16_t port = 0;
	if (!ParsePortNumber(port_part, port)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "Invalid port in endpoint '" + raw + "'; port must be an integer in [1, 65535]");
	}

	NormalizedEndpoint result;
	result.port = port;

	if (!bracketed) {
		std::array<uint8_t, 4> octets {};
		if (!ParseIPv4Address(host_part, octets)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
			                    "Host '" + host_part + "' in endpoint '" + raw +
			                        "' is not a literal IPv4 address (hostnames are not accepted)");
		}
		if (octets[0] == 0 && octets[1] == 0 && octets[2] == 0 && octets[3] == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
			                    "Unspecified IPv4 address 0.0.0.0 cannot be used as a Worker endpoint");
		}
		result.host = FormatIPv4Canonical(octets);
		result.canonical = result.host + ":" + std::to_string(port);
		result.is_ipv6 = false;
		result.is_loopback = (octets[0] == 127);
		return result;
	}

	std::array<uint16_t, 8> groups {};
	if (!ParseIPv6Address(host_part, groups)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "Host '" + host_part + "' in endpoint '" + raw + "' is not a valid literal IPv6 address");
	}

	// Normalize IPv4-mapped IPv6 addresses (::ffff:a.b.c.d) to canonical IPv4 per design doc 08 section 4.
	const bool is_ipv4_mapped =
	    (groups[0] == 0 && groups[1] == 0 && groups[2] == 0 && groups[3] == 0 && groups[4] == 0 && groups[5] == 0xffff);
	if (is_ipv4_mapped) {
		std::array<uint8_t, 4> mapped {static_cast<uint8_t>(groups[6] >> 8U), static_cast<uint8_t>(groups[6] & 0xffU),
		                               static_cast<uint8_t>(groups[7] >> 8U), static_cast<uint8_t>(groups[7] & 0xffU)};
		if (mapped[0] == 0 && mapped[1] == 0 && mapped[2] == 0 && mapped[3] == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
			                    "Unspecified IPv4-mapped address cannot be used as a Worker endpoint");
		}
		result.host = FormatIPv4Canonical(mapped);
		result.canonical = result.host + ":" + std::to_string(port);
		result.is_ipv6 = false;
		result.is_loopback = (mapped[0] == 127);
		return result;
	}

	bool all_zero = true;
	for (uint16_t g : groups) {
		if (g != 0) {
			all_zero = false;
			break;
		}
	}
	if (all_zero) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "Unspecified IPv6 address [::] cannot be used as a Worker endpoint");
	}

	result.host = FormatIPv6Canonical(groups);
	result.canonical = "[" + result.host + "]:" + std::to_string(port);
	result.is_ipv6 = true;
	result.is_loopback = (groups[0] == 0 && groups[1] == 0 && groups[2] == 0 && groups[3] == 0 && groups[4] == 0 &&
	                      groups[5] == 0 && groups[6] == 0 && groups[7] == 1);
	return result;
}

const char *TlsModeToString(TlsMode mode) {
	switch (mode) {
	case TlsMode::MTLS:
		return "MTLS";
	case TlsMode::PLAINTEXT_LOOPBACK:
		return "PLAINTEXT_LOOPBACK";
	default:
		D_ASSERT(mode == TlsMode::INSECURE_PLAINTEXT);
		return "INSECURE_PLAINTEXT";
	}
}

TlsMode ValidateTransportSecurity(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                  bool is_listener) {
	if (settings.HasPartialTlsConfig()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INCOMPLETE_TLS_CONFIG",
		                    "duckskein_tls_cert_path, duckskein_tls_key_path, and duckskein_tls_ca_path must all be "
		                    "configured together or all left empty");
	}
	if (settings.HasCompleteTlsConfig()) {
		VerifyReadableTlsFile("duckskein_tls_cert_path", settings.tls_cert_path);
		VerifyReadableTlsFile("duckskein_tls_key_path", settings.tls_key_path);
		VerifyReadableTlsFile("duckskein_tls_ca_path", settings.tls_ca_path);
		return TlsMode::MTLS;
	}
	if (endpoint.is_loopback) {
		return TlsMode::PLAINTEXT_LOOPBACK;
	}
	if (settings.insecure_plaintext) {
		return TlsMode::INSECURE_PLAINTEXT;
	}
	const auto error_class =
	    is_listener ? DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED : DuckSkeinErrorClass::WORKER_UNAVAILABLE;
	ThrowDuckSkeinError(
	    error_class, "MTLS_REQUIRED_FOR_NON_LOOPBACK",
	    "Non-loopback endpoint '" + endpoint.canonical +
	        "' requires mTLS (set duckskein_tls_cert_path, duckskein_tls_key_path, and "
	        "duckskein_tls_ca_path) or explicit development opt-out duckskein_insecure_plaintext = true");
}

const char *WorkerServiceStateToString(WorkerServiceState state) {
	switch (state) {
	case WorkerServiceState::STOPPED:
		return "STOPPED";
	case WorkerServiceState::STARTING:
		return "STARTING";
	case WorkerServiceState::READY:
		return "READY";
	default:
		D_ASSERT(state == WorkerServiceState::DRAINING);
		return "DRAINING";
	}
}

const char *WorkerAvailabilityToString(WorkerAvailability status) {
	switch (status) {
	case WorkerAvailability::AVAILABLE:
		return "AVAILABLE";
	case WorkerAvailability::UNAVAILABLE:
		return "UNAVAILABLE";
	default:
		D_ASSERT(status == WorkerAvailability::UNKNOWN);
		return "UNKNOWN";
	}
}

const char *ClusterSelectionSourceToString(ClusterSelectionSource source) {
	switch (source) {
	case ClusterSelectionSource::NATIVE_LOCAL:
		return "NATIVE_LOCAL";
	case ClusterSelectionSource::EXPLICIT:
		return "EXPLICIT";
	default:
		D_ASSERT(source == ClusterSelectionSource::INFERRED_UNIQUE);
		return "INFERRED_UNIQUE";
	}
}

LocalClusterManager::LocalClusterManager() {
	const auto &core = CorePatchSet::Get();
	local_core_build_id = core.source_id + ":" + core.core_patch_set_id;
	local_execution_profile_id = ExecutionProfile::CurrentLocal().ComputeProfileId();
}

string LocalClusterManager::NormalizeClusterKey(const string &name) {
	if (name.empty() || IsAllWhitespace(name)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CLUSTER_NAME",
		                    "Cluster name must not be empty or whitespace-only");
	}
	return StringUtil::Lower(name);
}

string LocalClusterManager::ComputeSecurityFingerprint(const GlobalWorkerSettings &settings) {
	return (settings.insecure_plaintext ? string("1") : string("0")) + "|" +
	       std::to_string(settings.tls_cert_path.size()) + ":" + settings.tls_cert_path + "|" +
	       std::to_string(settings.tls_key_path.size()) + ":" + settings.tls_key_path + "|" +
	       std::to_string(settings.tls_ca_path.size()) + ":" + settings.tls_ca_path;
}

string LocalClusterManager::GenerateSessionIdLocked(const string &endpoint_canonical) {
	session_counter++;
	const string seed = endpoint_canonical + "|" + std::to_string(session_counter) + "|" +
	                    std::to_string(Timestamp::GetCurrentTimestamp().value);
	const string digest = ComputeSha256Hex("DUCKSKEIN_WORKER_SESSION", seed);
	return "ws-" + std::to_string(session_counter) + "-" + digest.substr(0, 12);
}

LocalClusterManager::LocalWorkerSnapshot LocalClusterManager::SnapshotLocalWorkerLocked() const {
	LocalWorkerSnapshot snap;
	snap.has_local_endpoint = has_local_endpoint;
	snap.local_endpoint_canonical = has_local_endpoint ? local_endpoint.canonical : string();
	snap.worker_state = worker_state;
	snap.worker_session_id = worker_session_id;
	snap.active_query_count = active_query_count;
	return snap;
}

LocalClusterManager::~LocalClusterManager() {
	worker_service_stop_fn_t stop_copy;
	{
		lock_guard<mutex> guard(lock);
		stop_copy = service_stop_hook;
	}
	if (stop_copy) {
		stop_copy();
	}
}

void LocalClusterManager::SetProbeFunction(worker_probe_fn_t probe_fn) {
	lock_guard<mutex> guard(lock);
	custom_probe_fn = std::move(probe_fn);
}

void LocalClusterManager::SetServiceLifecycleHooks(worker_service_start_fn_t on_start,
                                                   worker_service_stop_fn_t on_stop) {
	lock_guard<mutex> guard(lock);
	service_start_hook = std::move(on_start);
	service_stop_hook = std::move(on_stop);
}

void LocalClusterManager::SetProbeCacheTtlMs(uint64_t ttl_ms) {
	lock_guard<mutex> guard(lock);
	probe_cache_ttl_ms = ttl_ms;
}

void LocalClusterManager::ClearHealthCache() {
	lock_guard<mutex> guard(lock);
	health_cache.clear();
	health_cache_generation++;
}

uint64_t LocalClusterManager::TryAcquireActiveWorkerQuery(uint64_t max_active_queries,
                                                          WorkerAdmissionStatus *out_status) {
	lock_guard<mutex> guard(lock);
	if (worker_state != WorkerServiceState::READY) {
		if (out_status) {
			*out_status = WorkerAdmissionStatus::NOT_READY;
		}
		return 0;
	}
	if (max_active_queries > 0 && active_query_count >= max_active_queries) {
		if (out_status) {
			*out_status = WorkerAdmissionStatus::QUERY_LIMIT_EXCEEDED;
		}
		return 0;
	}
	active_query_count++;
	if (out_status) {
		*out_status = WorkerAdmissionStatus::ADMITTED;
	}
	return worker_generation;
}

void LocalClusterManager::ReleaseActiveWorkerQuery(uint64_t generation) {
	if (generation == 0) {
		return;
	}
	ReleaseActiveWorkerQueryInternal(generation, /*check_generation=*/true);
}

void LocalClusterManager::AcquireActiveWorkerQuery() {
	lock_guard<mutex> guard(lock);
	active_query_count++;
}

void LocalClusterManager::ReleaseActiveWorkerQuery() {
	ReleaseActiveWorkerQueryInternal(0, /*check_generation=*/false);
}

void LocalClusterManager::ReleaseActiveWorkerQueryInternal(uint64_t generation, bool check_generation) {
	worker_service_stop_fn_t stop_copy;
	{
		lock_guard<mutex> guard(lock);
		if (check_generation && generation != worker_generation) {
			return;
		}
		if (active_query_count > 0) {
			active_query_count--;
		}
		if (active_query_count == 0 && worker_state == WorkerServiceState::DRAINING) {
			// When a StopWorker waiter is active, leave state as DRAINING and wake it so the waiter owns
			// the STOPPED transition and service_stop_hook invocation on its own thread (no RPC self-join).
			if (active_drain_waiters == 0) {
				worker_state = WorkerServiceState::STOPPED;
				worker_session_id.clear();
				if (has_local_endpoint) {
					health_cache.erase(local_endpoint.canonical);
					health_cache_generation++;
				}
				stop_copy = service_stop_hook;
			}
			drain_cv.notify_all();
		}
	}
	if (stop_copy) {
		stop_copy();
	}
}

WorkerServiceStatus LocalClusterManager::GetWorkerStatus() const {
	lock_guard<mutex> guard(lock);
	WorkerServiceStatus status;
	status.worker_state = worker_state;
	status.endpoint = has_local_endpoint ? local_endpoint.canonical : string();
	status.active_query_count = active_query_count;
	status.worker_session_id = worker_session_id;
	status.tls_mode = active_tls_mode;
	status.message = (worker_state == WorkerServiceState::STARTING && stop_requested_while_starting)
	                     ? "Local Worker service stopping after startup"
	                     : WorkerServiceStateToString(worker_state);
	return status;
}

WorkerServiceStatus LocalClusterManager::StartWorker(const string &endpoint_opt, const GlobalWorkerSettings &settings) {
	worker_service_start_fn_t start_hook_copy;
	NormalizedEndpoint requested;
	TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
	string new_session_id;
	{
		lock_guard<mutex> guard(lock);
		if (worker_state == WorkerServiceState::DRAINING) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "ROLE_BUSY",
			    "Local Worker service is currently draining active queries; retry after drain finishes");
		}
		if (worker_state == WorkerServiceState::STARTING) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "ROLE_BUSY",
			                    "Local Worker service is currently starting; retry after startup finishes");
		}

		const string raw_endpoint =
		    !endpoint_opt.empty() ? endpoint_opt
		                          : (has_local_endpoint ? local_endpoint.canonical : string(DEFAULT_LOCAL_ENDPOINT));
		requested = ParseAndNormalizeEndpoint(raw_endpoint);

		if (worker_state == WorkerServiceState::READY) {
			if (requested.canonical == local_endpoint.canonical) {
				WorkerServiceStatus status;
				status.worker_state = WorkerServiceState::READY;
				status.endpoint = local_endpoint.canonical;
				status.active_query_count = active_query_count;
				status.message = "Local Worker service already running";
				status.worker_session_id = worker_session_id;
				status.tls_mode = active_tls_mode;
				return status;
			}
			if (!clusters.empty()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "NODE_ENDPOINT_ALREADY_BOUND",
				                    "Cannot change local Worker endpoint from '" + local_endpoint.canonical + "' to '" +
				                        requested.canonical + "' while local clusters reference the bound endpoint");
			}
			ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "ROLE_ALREADY_ACTIVE",
			                    "Local Worker service is already active on '" + local_endpoint.canonical +
			                        "'; stop it before starting on '" + requested.canonical + "'");
		}

		if (!clusters.empty() && has_local_endpoint && requested.canonical != local_endpoint.canonical) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "NODE_ENDPOINT_ALREADY_BOUND",
			                    "Cannot rebind local Worker endpoint to '" + requested.canonical +
			                        "' while local clusters still reference '" + local_endpoint.canonical + "'");
		}

		tls_mode = ValidateTransportSecurity(requested, settings, /*is_listener=*/true);
		new_session_id = GenerateSessionIdLocked(requested.canonical);
		start_hook_copy = service_start_hook;
		worker_state = WorkerServiceState::STARTING;
		stop_requested_while_starting = false;
	}

	// Invoke listener startup outside `lock` to prevent AB-BA deadlocks with RPC handlers and retired stoppers.
	if (start_hook_copy) {
		try {
			start_hook_copy(requested, settings, tls_mode, new_session_id);
		} catch (...) {
			lock_guard<mutex> guard(lock);
			worker_state = WorkerServiceState::STOPPED;
			stop_requested_while_starting = false;
			drain_cv.notify_all();
			throw;
		}
	}

	worker_service_stop_fn_t rollback_stop_hook;
	bool cancelled_by_stop = false;
	WorkerServiceStatus status;
	{
		lock_guard<mutex> guard(lock);
		if (stop_requested_while_starting) {
			cancelled_by_stop = true;
			rollback_stop_hook = service_stop_hook;
		} else {
			local_endpoint = requested;
			has_local_endpoint = true;
			active_tls_mode = tls_mode;
			worker_state = WorkerServiceState::READY;
			worker_generation++;
			worker_session_id = new_session_id;

			CachedWorkerHealth local_health;
			local_health.status = WorkerAvailability::AVAILABLE;
			local_health.checked_at = Timestamp::GetCurrentTimestamp();
			local_health.observed_monotonic = std::chrono::steady_clock::now();
			local_health.worker_session_id = worker_session_id;
			local_health.execution_profile_id = local_execution_profile_id;
			local_health.active_query_count = active_query_count;
			local_health.security_fingerprint = ComputeSecurityFingerprint(settings);
			health_cache[local_endpoint.canonical] = std::move(local_health);

			status.worker_state = worker_state;
			status.endpoint = local_endpoint.canonical;
			status.active_query_count = active_query_count;
			status.message = "Local Worker service started (" + string(TlsModeToString(tls_mode)) + ")";
			status.worker_session_id = worker_session_id;
			status.tls_mode = tls_mode;
			drain_cv.notify_all();
		}
	}

	if (cancelled_by_stop) {
		struct FinishRollback {
			LocalClusterManager &self;
			~FinishRollback() {
				lock_guard<mutex> guard(self.lock);
				self.worker_state = WorkerServiceState::STOPPED;
				self.stop_requested_while_starting = false;
				self.worker_session_id.clear();
				self.drain_cv.notify_all();
			}
		} finish_rollback {*this};
		if (rollback_stop_hook) {
			rollback_stop_hook();
		}
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "START_CANCELLED",
		                    "Local Worker startup was cancelled by a concurrent stop request");
	}
	return status;
}

WorkerServiceStatus LocalClusterManager::StopWorker(bool drain, uint64_t wait_ms) {
	const uint64_t clamped_wait_ms = std::min<uint64_t>(wait_ms, MAX_STOP_WORKER_WAIT_MS);
	unique_lock<mutex> guard(lock);
	if (worker_state == WorkerServiceState::STARTING) {
		stop_requested_while_starting = true;
		drain_cv.wait(guard, [this]() { return worker_state != WorkerServiceState::STARTING; });
	}
	if (worker_state == WorkerServiceState::STOPPED) {
		WorkerServiceStatus status;
		status.worker_state = WorkerServiceState::STOPPED;
		status.endpoint = has_local_endpoint ? local_endpoint.canonical : string();
		status.active_query_count = 0;
		status.message = "Local Worker service is already stopped";
		status.tls_mode = active_tls_mode;
		return status;
	}

	worker_service_stop_fn_t stop_copy;
	WorkerServiceStatus status;
	if (!drain) {
		// Advance generation before clearing active_query_count so stale releases from prior queries are ignored.
		worker_generation++;
		active_query_count = 0;
		worker_state = WorkerServiceState::STOPPED;
		worker_session_id.clear();
		if (has_local_endpoint) {
			health_cache.erase(local_endpoint.canonical);
			health_cache_generation++;
		}
		stop_copy = service_stop_hook;
		drain_cv.notify_all();

		status.worker_state = WorkerServiceState::STOPPED;
		status.endpoint = has_local_endpoint ? local_endpoint.canonical : string();
		status.active_query_count = 0;
		status.tls_mode = active_tls_mode;
		status.message = "Local Worker service stopped";
	} else {
		const uint64_t drain_gen = worker_generation;
		worker_state = WorkerServiceState::DRAINING;
		if (has_local_endpoint) {
			health_cache.erase(local_endpoint.canonical);
			health_cache_generation++;
		}
		if (active_query_count > 0 && clamped_wait_ms > 0) {
			active_drain_waiters++;
			drain_cv.wait_for(guard, std::chrono::milliseconds(static_cast<int64_t>(clamped_wait_ms)),
			                  [this, drain_gen]() {
				                  return active_query_count == 0 || worker_state != WorkerServiceState::DRAINING ||
				                         worker_generation != drain_gen;
			                  });
			active_drain_waiters--;
		}
		// Only transition and invoke stop hook for the exact draining generation so a stale waiter cannot
		// terminate a newly restarted Worker.
		if (worker_state == WorkerServiceState::DRAINING && worker_generation == drain_gen && active_query_count == 0) {
			worker_state = WorkerServiceState::STOPPED;
			worker_session_id.clear();
			if (has_local_endpoint) {
				health_cache.erase(local_endpoint.canonical);
				health_cache_generation++;
			}
			stop_copy = service_stop_hook;
			drain_cv.notify_all();

			status.worker_state = WorkerServiceState::STOPPED;
			status.endpoint = has_local_endpoint ? local_endpoint.canonical : string();
			status.active_query_count = 0;
			status.tls_mode = active_tls_mode;
			status.message = "Local Worker service stopped";
		} else if (worker_state == WorkerServiceState::DRAINING && worker_generation == drain_gen) {
			status.worker_state = WorkerServiceState::DRAINING;
			status.endpoint = has_local_endpoint ? local_endpoint.canonical : string();
			status.active_query_count = active_query_count;
			status.worker_session_id = worker_session_id;
			status.tls_mode = active_tls_mode;
			status.message = "Local Worker service draining active queries";
		} else {
			status.worker_state = WorkerServiceState::STOPPED;
			status.endpoint = has_local_endpoint ? local_endpoint.canonical : string();
			status.active_query_count = 0;
			status.tls_mode = active_tls_mode;
			status.message = "Local Worker service stopped";
		}
	}

	guard.unlock();
	if (stop_copy) {
		stop_copy();
	}
	return status;
}

ClusterMutationResult LocalClusterManager::CreateCluster(const string &name, const GlobalWorkerSettings &settings,
                                                         bool in_explicit_transaction) {
	if (in_explicit_transaction) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EXPLICIT_TRANSACTION_FORBIDDEN",
		                    "duckskein_create_cluster cannot run inside an explicit user transaction");
	}
	const string key = NormalizeClusterKey(name);

	bool need_start = false;
	{
		lock_guard<mutex> guard(lock);
		if (clusters.find(key) != clusters.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_ALREADY_EXISTS, "",
			                    "Cluster '" + name + "' already exists on this Coordinator");
		}
		if (worker_state == WorkerServiceState::READY && has_local_endpoint) {
			ClusterRecord record;
			record.name = name;
			record.local_endpoint = local_endpoint.canonical;
			record.endpoints.push_back(local_endpoint.canonical);
			clusters.emplace(key, std::move(record));
			return ClusterMutationResult {name, local_endpoint.canonical, 1ULL, "CREATE_CLUSTER"};
		}
		need_start = true;
	}

	if (need_start) {
		(void)StartWorker("", settings);
	}

	lock_guard<mutex> guard(lock);
	if (clusters.find(key) != clusters.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_ALREADY_EXISTS, "",
		                    "Cluster '" + name + "' already exists on this Coordinator");
	}
	if (worker_state != WorkerServiceState::READY || !has_local_endpoint) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "WORKER_STOPPED_CONCURRENTLY",
		                    "Local Worker service stopped concurrently before cluster '" + name + "' could be created");
	}

	ClusterRecord record;
	record.name = name;
	record.local_endpoint = local_endpoint.canonical;
	record.endpoints.push_back(local_endpoint.canonical);
	clusters.emplace(key, std::move(record));

	return ClusterMutationResult {name, local_endpoint.canonical, 1ULL, "CREATE_CLUSTER"};
}

WorkerProbeResult LocalClusterManager::ProbeEndpointUnlocked(const NormalizedEndpoint &endpoint,
                                                             const GlobalWorkerSettings &settings,
                                                             const LocalWorkerSnapshot &local_snap,
                                                             const worker_probe_fn_t &probe_fn) const {
	if (local_snap.has_local_endpoint && endpoint.canonical == local_snap.local_endpoint_canonical) {
		WorkerProbeResult res;
		if (local_snap.worker_state == WorkerServiceState::READY) {
			res.reachable = true;
			res.advertised_endpoint = local_snap.local_endpoint_canonical;
			res.worker_session_id = local_snap.worker_session_id;
			res.protocol_version = "1";
			res.core_build_id = local_core_build_id;
			res.execution_profile_id = local_execution_profile_id;
			res.active_query_count = local_snap.active_query_count;
			res.rtt_ms = 0.05;
			res.catalog_parity = true;
			res.detail = "Local Worker ready";
		} else {
			res.reachable = false;
			res.detail = string("Local Worker service state is ") + WorkerServiceStateToString(local_snap.worker_state);
		}
		return res;
	}
	if (probe_fn) {
		return probe_fn(endpoint, settings);
	}
	WorkerProbeResult unreachable;
	unreachable.reachable = false;
	unreachable.detail = "Remote Worker endpoint '" + endpoint.canonical + "' is unreachable";
	return unreachable;
}

LocalClusterManager::CachedWorkerHealth
LocalClusterManager::EvaluateProbeUnlocked(const NormalizedEndpoint &endpoint, const GlobalWorkerSettings &settings,
                                           const string &security_fingerprint, const LocalWorkerSnapshot &local_snap,
                                           const worker_probe_fn_t &probe_fn) const {
	CachedWorkerHealth entry;
	entry.checked_at = Timestamp::GetCurrentTimestamp();
	entry.observed_monotonic = std::chrono::steady_clock::now();
	entry.security_fingerprint = security_fingerprint;

	try {
		ValidateTransportSecurity(endpoint, settings, /*is_listener=*/false);
	} catch (const std::exception &ex) {
		entry.status = WorkerAvailability::UNAVAILABLE;
		entry.reason = ex.what();
		return entry;
	}

	const WorkerProbeResult probe = ProbeEndpointUnlocked(endpoint, settings, local_snap, probe_fn);
	const ProbeCompatVerdict verdict =
	    EvaluateProbeCompatibility(endpoint, probe, local_core_build_id, local_execution_profile_id);
	if (verdict.code != ProbeCompatCode::OK) {
		entry.status = WorkerAvailability::UNAVAILABLE;
		entry.reason = verdict.reason;
		if (verdict.code == ProbeCompatCode::EXECUTION_PROFILE_MISMATCH) {
			entry.execution_profile_id = probe.execution_profile_id;
		}
		return entry;
	}

	entry.status = WorkerAvailability::AVAILABLE;
	entry.reason.clear();
	entry.worker_session_id = probe.worker_session_id;
	entry.execution_profile_id = probe.execution_profile_id;
	entry.active_query_count = probe.active_query_count;
	return entry;
}

ClusterMutationResult LocalClusterManager::AddWorker(const string &cluster_name, const string &raw_endpoint,
                                                     const GlobalWorkerSettings &settings,
                                                     bool in_explicit_transaction) {
	if (in_explicit_transaction) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EXPLICIT_TRANSACTION_FORBIDDEN",
		                    "duckskein_add_worker cannot run inside an explicit user transaction");
	}
	const string key = NormalizeClusterKey(cluster_name);
	const NormalizedEndpoint endpoint = ParseAndNormalizeEndpoint(raw_endpoint);

	LocalWorkerSnapshot local_snap;
	worker_probe_fn_t probe_fn;
	uint64_t cache_gen = 0;
	{
		lock_guard<mutex> guard(lock);
		auto cluster_it = clusters.find(key);
		if (cluster_it == clusters.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "",
			                    "Cluster '" + cluster_name + "' does not exist on this Coordinator");
		}
		const auto &cluster = cluster_it->second;
		for (const auto &existing : cluster.endpoints) {
			if (existing == endpoint.canonical) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_ALREADY_EXISTS, "",
				                    "Worker '" + endpoint.canonical + "' already exists in cluster '" + cluster.name +
				                        "'");
			}
		}
		local_snap = SnapshotLocalWorkerLocked();
		probe_fn = custom_probe_fn;
		cache_gen = health_cache_generation;
	}

	// Run transport validation and remote Hello probe outside `lock` to avoid 2-node mutual probe deadlocks.
	ValidateTransportSecurity(endpoint, settings, /*is_listener=*/false);
	const WorkerProbeResult probe = ProbeEndpointUnlocked(endpoint, settings, local_snap, probe_fn);
	const ProbeCompatVerdict verdict =
	    EvaluateProbeCompatibility(endpoint, probe, local_core_build_id, local_execution_profile_id);
	switch (verdict.code) {
	case ProbeCompatCode::UNREACHABLE:
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "PROBE_FAILED",
		                    "Probe failed for Worker '" + endpoint.canonical + "': " + probe.detail);
	case ProbeCompatCode::ENDPOINT_MISMATCH:
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "ENDPOINT_MISMATCH",
		                    "Worker at '" + endpoint.canonical + "' advertised mismatched endpoint '" +
		                        probe.advertised_endpoint + "'");
	case ProbeCompatCode::PROTOCOL_MISMATCH:
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "PROTOCOL_MISMATCH",
		                    "Worker '" + endpoint.canonical + "' " + verdict.detail);
	case ProbeCompatCode::BUILD_MISMATCH:
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "BUILD_MISMATCH",
		                    "Worker '" + endpoint.canonical + "' " + verdict.detail);
	case ProbeCompatCode::EXECUTION_PROFILE_MISMATCH:
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "EXECUTION_PROFILE_MISMATCH",
		                    "Worker '" + endpoint.canonical + "' execution_profile_id '" + probe.execution_profile_id +
		                        "' does not match Coordinator profile '" + local_execution_profile_id + "'");
	case ProbeCompatCode::CATALOG_MISMATCH:
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "CATALOG_MISMATCH",
		                    "Worker '" + endpoint.canonical + "' " + verdict.detail);
	case ProbeCompatCode::OK:
		break;
	}

	CachedWorkerHealth health;
	health.status = WorkerAvailability::AVAILABLE;
	health.checked_at = Timestamp::GetCurrentTimestamp();
	health.observed_monotonic = std::chrono::steady_clock::now();
	health.worker_session_id = probe.worker_session_id;
	health.execution_profile_id = probe.execution_profile_id;
	health.active_query_count = probe.active_query_count;
	health.security_fingerprint = ComputeSecurityFingerprint(settings);

	lock_guard<mutex> guard(lock);
	auto cluster_it = clusters.find(key);
	if (cluster_it == clusters.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "",
		                    "Cluster '" + cluster_name + "' does not exist on this Coordinator");
	}
	auto &cluster = cluster_it->second;
	for (const auto &existing : cluster.endpoints) {
		if (existing == endpoint.canonical) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_ALREADY_EXISTS, "",
			                    "Worker '" + endpoint.canonical + "' already exists in cluster '" + cluster.name + "'");
		}
	}
	cluster.endpoints.push_back(endpoint.canonical);
	if (health_cache_generation == cache_gen) {
		health_cache[endpoint.canonical] = std::move(health);
	}

	return ClusterMutationResult {cluster.name, endpoint.canonical, static_cast<uint64_t>(cluster.endpoints.size()),
	                              "ADD_WORKER"};
}

ClusterMutationResult LocalClusterManager::RemoveWorker(const string &cluster_name, const string &raw_endpoint,
                                                        bool in_explicit_transaction) {
	if (in_explicit_transaction) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EXPLICIT_TRANSACTION_FORBIDDEN",
		                    "duckskein_remove_worker cannot run inside an explicit user transaction");
	}
	const string key = NormalizeClusterKey(cluster_name);
	const NormalizedEndpoint endpoint = ParseAndNormalizeEndpoint(raw_endpoint);

	lock_guard<mutex> guard(lock);
	auto cluster_it = clusters.find(key);
	if (cluster_it == clusters.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "",
		                    "Cluster '" + cluster_name + "' does not exist on this Coordinator");
	}
	auto &cluster = cluster_it->second;
	if (endpoint.canonical == cluster.local_endpoint) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::LOCAL_WORKER_REQUIRED, "",
		                    "Local Worker '" + endpoint.canonical + "' cannot be removed from cluster '" +
		                        cluster.name + "'; drop the cluster instead");
	}

	auto ep_it = std::find(cluster.endpoints.begin(), cluster.endpoints.end(), endpoint.canonical);
	if (ep_it == cluster.endpoints.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_NOT_FOUND, "",
		                    "Worker '" + endpoint.canonical + "' is not configured in cluster '" + cluster.name + "'");
	}
	cluster.endpoints.erase(ep_it);
	return ClusterMutationResult {cluster.name, endpoint.canonical, static_cast<uint64_t>(cluster.endpoints.size()),
	                              "REMOVE_WORKER"};
}

ClusterMutationResult LocalClusterManager::DropCluster(const string &cluster_name, bool in_explicit_transaction) {
	if (in_explicit_transaction) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EXPLICIT_TRANSACTION_FORBIDDEN",
		                    "duckskein_drop_cluster cannot run inside an explicit user transaction");
	}
	const string key = NormalizeClusterKey(cluster_name);

	lock_guard<mutex> guard(lock);
	auto cluster_it = clusters.find(key);
	if (cluster_it == clusters.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "",
		                    "Cluster '" + cluster_name + "' does not exist on this Coordinator");
	}
	const string dropped_name = cluster_it->second.name;
	clusters.erase(cluster_it);
	return ClusterMutationResult {dropped_name, "", 0ULL, "DROP_CLUSTER"};
}

ClusterSelectionResult LocalClusterManager::SelectCluster(ExecutionMode mode, const string &explicit_cluster,
                                                          const GlobalWorkerSettings &settings, bool refresh_probes) {
	ClusterSelectionResult result;
	if (mode == ExecutionMode::OFF) {
		result.selection_source = ClusterSelectionSource::NATIVE_LOCAL;
		return result;
	}

	const string sec_fp = ComputeSecurityFingerprint(settings);
	string selected_local_endpoint;
	vector<CachedWorkerHealth> resolved_health;
	vector<idx_t> indices_to_probe;
	LocalWorkerSnapshot local_snap;
	worker_probe_fn_t probe_fn;
	uint64_t cache_gen = 0;

	{
		lock_guard<mutex> guard(lock);
		const ClusterRecord *selected = nullptr;

		if (!explicit_cluster.empty()) {
			const string key = NormalizeClusterKey(explicit_cluster);
			auto it = clusters.find(key);
			if (it == clusters.end()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "",
				                    "Selected cluster '" + explicit_cluster + "' does not exist on this Coordinator");
			}
			selected = &it->second;
			result.selection_source = ClusterSelectionSource::EXPLICIT;
		} else if (clusters.size() == 1) {
			selected = &clusters.begin()->second;
			result.selection_source = ClusterSelectionSource::INFERRED_UNIQUE;
		} else if (clusters.size() > 1) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_AMBIGUOUS, "",
			                    "Multiple local clusters exist; set duckskein_cluster explicitly");
		} else {
			if (mode == ExecutionMode::FORCE) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_REQUIRED, "",
				                    "duckskein_execution = 'force' requires a configured cluster on this Coordinator");
			}
			result.selection_source = ClusterSelectionSource::NATIVE_LOCAL;
			return result;
		}

		result.cluster_name = selected->name;
		result.configured_endpoints = selected->endpoints;
		selected_local_endpoint = selected->local_endpoint;
		resolved_health.resize(result.configured_endpoints.size());

		const auto now = std::chrono::steady_clock::now();
		for (idx_t i = 0; i < result.configured_endpoints.size(); i++) {
			const auto &ep_str = result.configured_endpoints[i];
			auto cache_it = health_cache.find(ep_str);
			bool have_fresh = false;
			if (cache_it != health_cache.end() && !refresh_probes && cache_it->second.security_fingerprint == sec_fp) {
				const auto age_ms =
				    std::chrono::duration_cast<std::chrono::milliseconds>(now - cache_it->second.observed_monotonic)
				        .count();
				if (age_ms >= 0 && static_cast<uint64_t>(age_ms) <= probe_cache_ttl_ms) {
					resolved_health[i] = cache_it->second;
					have_fresh = true;
				}
			}
			if (!have_fresh) {
				indices_to_probe.push_back(i);
			}
		}

		if (!indices_to_probe.empty()) {
			local_snap = SnapshotLocalWorkerLocked();
			probe_fn = custom_probe_fn;
			cache_gen = health_cache_generation;
		}
	}

	if (!indices_to_probe.empty()) {
		for (idx_t idx : indices_to_probe) {
			const NormalizedEndpoint ep = ParseAndNormalizeEndpoint(result.configured_endpoints[idx]);
			resolved_health[idx] = EvaluateProbeUnlocked(ep, settings, sec_fp, local_snap, probe_fn);
		}
		lock_guard<mutex> guard(lock);
		if (health_cache_generation == cache_gen) {
			for (idx_t idx : indices_to_probe) {
				const auto &ep_str = result.configured_endpoints[idx];
				const auto &entry = resolved_health[idx];
				auto existing = health_cache.find(ep_str);
				if (existing == health_cache.end() || existing->second.security_fingerprint != sec_fp ||
				    existing->second.observed_monotonic <= entry.observed_monotonic) {
					health_cache[ep_str] = entry;
				}
			}
		}
	}

	for (idx_t i = 0; i < result.configured_endpoints.size(); i++) {
		const auto &ep_str = result.configured_endpoints[i];
		const auto &health = resolved_health[i];
		if (health.status == WorkerAvailability::AVAILABLE) {
			WorkerCandidate cand;
			cand.endpoint = ep_str;
			cand.worker_session_id = health.worker_session_id;
			cand.execution_profile_id = health.execution_profile_id;
			cand.active_query_count = health.active_query_count;
			cand.is_local = (ep_str == selected_local_endpoint);
			result.available_workers.push_back(std::move(cand));
		} else {
			ExcludedWorkerInfo excluded;
			excluded.endpoint = ep_str;
			excluded.reason = health.reason.empty() ? WorkerAvailabilityToString(health.status) : health.reason;
			excluded.checked_at = health.checked_at;
			result.excluded_workers.push_back(std::move(excluded));
		}
	}

	if (result.available_workers.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "",
		                    "Cluster '" + result.cluster_name + "' has no available compatible Workers");
	}
	return result;
}

const LocalClusterManager::ClusterRecord *
LocalClusterManager::ResolveClusterForReadLocked(const string &cluster_name_opt) const {
	if (!cluster_name_opt.empty()) {
		const string key = NormalizeClusterKey(cluster_name_opt);
		auto it = clusters.find(key);
		if (it == clusters.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "",
			                    "Cluster '" + cluster_name_opt + "' does not exist on this Coordinator");
		}
		return &it->second;
	}
	if (clusters.empty()) {
		return nullptr;
	}
	if (clusters.size() == 1) {
		return &clusters.begin()->second;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::CLUSTER_AMBIGUOUS, "",
	                    "Multiple local clusters exist; specify a cluster name or set duckskein_cluster");
}

vector<ClusterSummaryRow> LocalClusterManager::ListClusters() const {
	lock_guard<mutex> guard(lock);
	vector<ClusterSummaryRow> rows;
	rows.reserve(clusters.size());
	for (const auto &entry : clusters) {
		ClusterSummaryRow row;
		row.name = entry.second.name;
		row.worker_count = static_cast<uint64_t>(entry.second.endpoints.size());
		row.local_endpoint = entry.second.local_endpoint;
		rows.push_back(std::move(row));
	}
	std::sort(rows.begin(), rows.end(),
	          [](const ClusterSummaryRow &a, const ClusterSummaryRow &b) { return a.name < b.name; });
	return rows;
}

ExplainClusterSnapshot LocalClusterManager::SnapshotClusterForExplain(const string &cluster_name_opt,
                                                                      const GlobalWorkerSettings &settings) const {
	ExplainClusterSnapshot snap;
	const string sec_fp = ComputeSecurityFingerprint(settings);

	lock_guard<mutex> guard(lock);
	snap.has_any_clusters = !clusters.empty();
	if (clusters.empty()) {
		return snap;
	}

	const ClusterRecord *target = nullptr;
	if (!cluster_name_opt.empty()) {
		if (!IsAllWhitespace(cluster_name_opt)) {
			auto it = clusters.find(StringUtil::Lower(cluster_name_opt));
			if (it != clusters.end()) {
				target = &it->second;
			}
		}
	} else if (clusters.size() == 1) {
		target = &clusters.begin()->second;
	}

	if (!target) {
		return snap;
	}

	snap.resolved_cluster = true;
	snap.summary.name = target->name;
	snap.summary.worker_count = static_cast<uint64_t>(target->endpoints.size());
	snap.summary.local_endpoint = target->local_endpoint;
	snap.workers.reserve(target->endpoints.size());

	const auto now = std::chrono::steady_clock::now();
	for (const auto &ep_str : target->endpoints) {
		WorkerStatusRow row;
		row.cluster_name = target->name;
		row.endpoint = ep_str;
		row.is_local = (ep_str == target->local_endpoint);

		auto cache_it = health_cache.find(ep_str);
		bool fresh = false;
		if (cache_it != health_cache.end() && cache_it->second.security_fingerprint == sec_fp) {
			const auto age_ms =
			    std::chrono::duration_cast<std::chrono::milliseconds>(now - cache_it->second.observed_monotonic)
			        .count();
			fresh = (age_ms >= 0 && static_cast<uint64_t>(age_ms) <= probe_cache_ttl_ms);
		}

		if (fresh) {
			const auto &h = cache_it->second;
			row.status = h.status;
			row.reason = h.reason;
			row.checked_at = h.checked_at;
			row.has_checked_at = true;
			row.execution_profile_id = h.execution_profile_id;
			row.active_query_count = h.active_query_count;
			row.has_active_query_count = (h.status == WorkerAvailability::AVAILABLE);
		} else {
			row.status = WorkerAvailability::UNKNOWN;
			row.reason = "NOT_PROBED";
			row.has_checked_at = false;
			row.has_active_query_count = false;
		}
		snap.workers.push_back(std::move(row));
	}
	return snap;
}

vector<WorkerStatusRow> LocalClusterManager::ListWorkers(const string &cluster_name_opt,
                                                         const GlobalWorkerSettings &settings, bool probe_if_missing) {
	const string sec_fp = ComputeSecurityFingerprint(settings);
	string cluster_name;
	string local_ep;
	vector<string> endpoints;
	vector<WorkerStatusRow> rows;
	vector<idx_t> indices_to_probe;
	LocalWorkerSnapshot local_snap;
	worker_probe_fn_t probe_fn;
	uint64_t cache_gen = 0;

	{
		lock_guard<mutex> guard(lock);
		const ClusterRecord *cluster = ResolveClusterForReadLocked(cluster_name_opt);
		if (!cluster) {
			return {};
		}
		cluster_name = cluster->name;
		local_ep = cluster->local_endpoint;
		endpoints = cluster->endpoints;
		rows.resize(endpoints.size());

		const auto now = std::chrono::steady_clock::now();
		for (idx_t i = 0; i < endpoints.size(); i++) {
			const auto &ep_str = endpoints[i];
			auto &row = rows[i];
			row.cluster_name = cluster_name;
			row.endpoint = ep_str;
			row.is_local = (ep_str == local_ep);

			auto cache_it = health_cache.find(ep_str);
			bool fresh = false;
			if (cache_it != health_cache.end() && cache_it->second.security_fingerprint == sec_fp) {
				const auto age_ms =
				    std::chrono::duration_cast<std::chrono::milliseconds>(now - cache_it->second.observed_monotonic)
				        .count();
				fresh = (age_ms >= 0 && static_cast<uint64_t>(age_ms) <= probe_cache_ttl_ms);
			}

			if (fresh) {
				const auto &h = cache_it->second;
				row.status = h.status;
				row.reason = h.reason;
				row.checked_at = h.checked_at;
				row.has_checked_at = true;
				row.execution_profile_id = h.execution_profile_id;
				row.active_query_count = h.active_query_count;
				row.has_active_query_count = (h.status == WorkerAvailability::AVAILABLE);
			} else if (probe_if_missing) {
				indices_to_probe.push_back(i);
			} else {
				row.status = WorkerAvailability::UNKNOWN;
				row.reason = "NOT_PROBED";
				row.has_checked_at = false;
				row.has_active_query_count = false;
			}
		}

		if (!indices_to_probe.empty()) {
			local_snap = SnapshotLocalWorkerLocked();
			probe_fn = custom_probe_fn;
			cache_gen = health_cache_generation;
		}
	}

	if (!indices_to_probe.empty()) {
		vector<CachedWorkerHealth> probed;
		probed.reserve(indices_to_probe.size());
		for (idx_t idx : indices_to_probe) {
			const auto h = EvaluateProbeUnlocked(ParseAndNormalizeEndpoint(endpoints[idx]), settings, sec_fp,
			                                     local_snap, probe_fn);
			auto &row = rows[idx];
			row.status = h.status;
			row.reason = h.reason;
			row.checked_at = h.checked_at;
			row.has_checked_at = true;
			row.execution_profile_id = h.execution_profile_id;
			row.active_query_count = h.active_query_count;
			row.has_active_query_count = (h.status == WorkerAvailability::AVAILABLE);
			probed.push_back(h);
		}
		lock_guard<mutex> guard(lock);
		if (health_cache_generation == cache_gen) {
			for (idx_t j = 0; j < indices_to_probe.size(); j++) {
				const auto &ep_str = endpoints[indices_to_probe[j]];
				const auto &entry = probed[j];
				auto existing = health_cache.find(ep_str);
				if (existing == health_cache.end() || existing->second.security_fingerprint != sec_fp ||
				    existing->second.observed_monotonic <= entry.observed_monotonic) {
					health_cache[ep_str] = entry;
				}
			}
		}
	}

	return rows;
}

vector<ClusterCheckRow> LocalClusterManager::RunClusterCheck(const string &cluster_name_opt,
                                                             const GlobalWorkerSettings &settings) {
	vector<string> endpoints;
	LocalWorkerSnapshot local_snap;
	worker_probe_fn_t probe_fn;
	{
		lock_guard<mutex> guard(lock);
		const ClusterRecord *cluster = ResolveClusterForReadLocked(cluster_name_opt);
		if (!cluster) {
			return {};
		}
		endpoints = cluster->endpoints;
		local_snap = SnapshotLocalWorkerLocked();
		probe_fn = custom_probe_fn;
	}

	vector<ClusterCheckRow> rows;
	rows.reserve(endpoints.size());

	for (idx_t idx = 0; idx < endpoints.size(); idx++) {
		const string &ep_str = endpoints[idx];
		const NormalizedEndpoint ep = ParseAndNormalizeEndpoint(ep_str);

		ClusterCheckRow row;
		row.worker_id = "worker-" + std::to_string(idx);
		row.endpoint = ep_str;

		TlsMode tls_mode = TlsMode::PLAINTEXT_LOOPBACK;
		try {
			tls_mode = ValidateTransportSecurity(ep, settings, /*is_listener=*/false);
		} catch (const std::exception &ex) {
			row.status = "TLS_ERROR";
			row.tls_mode = "UNCONFIGURED";
			row.rtt_ms = 0.0;
			row.catalog_parity = false;
			row.detail = ex.what();
			rows.push_back(std::move(row));
			continue;
		}

		row.tls_mode = TlsModeToString(tls_mode);
		const WorkerProbeResult probe = ProbeEndpointUnlocked(ep, settings, local_snap, probe_fn);
		row.protocol_version = probe.protocol_version;
		row.core_build_id = probe.core_build_id;
		row.rtt_ms = probe.rtt_ms;
		row.catalog_parity = probe.catalog_parity;

		const ProbeCompatVerdict verdict =
		    EvaluateProbeCompatibility(ep, probe, local_core_build_id, local_execution_profile_id);
		row.detail = verdict.detail;
		switch (verdict.code) {
		case ProbeCompatCode::UNREACHABLE:
			row.status = "UNREACHABLE";
			row.catalog_parity = false;
			break;
		case ProbeCompatCode::ENDPOINT_MISMATCH:
			row.status = "ENDPOINT_MISMATCH";
			row.catalog_parity = false;
			break;
		case ProbeCompatCode::PROTOCOL_MISMATCH:
			row.status = "PROTOCOL_MISMATCH";
			break;
		case ProbeCompatCode::BUILD_MISMATCH:
			row.status = "BUILD_MISMATCH";
			break;
		case ProbeCompatCode::EXECUTION_PROFILE_MISMATCH:
			row.status = "PROFILE_MISMATCH";
			break;
		case ProbeCompatCode::CATALOG_MISMATCH:
			row.status = "CATALOG_MISMATCH";
			row.catalog_parity = false;
			break;
		case ProbeCompatCode::OK:
			row.status = "OK";
			break;
		}
		rows.push_back(std::move(row));
	}
	return rows;
}

} // namespace duckskein
} // namespace duckdb
