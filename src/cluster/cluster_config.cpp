#include "duckskein/cluster/cluster_config.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/helper/physical_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/endpoint.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "yyjson.hpp"

#include <cctype>
#include <cstdlib>
#include <memory>

namespace duckdb {
namespace duckskein {

namespace {

using namespace duckdb_yyjson;

constexpr uint64_t CONFIG_SCHEMA_VERSION = 1;
constexpr idx_t MAX_CONFIG_BYTES = 16ULL * 1024ULL * 1024ULL;
constexpr idx_t MAX_CONFIG_WORKERS = 1024;
constexpr idx_t READ_CHUNK_BYTES = 64ULL * 1024ULL;

struct YyJsonDocDeleter {
	void operator()(yyjson_doc *doc) const {
		yyjson_doc_free(doc);
	}
};

struct YyJsonMutDocDeleter {
	void operator()(yyjson_mut_doc *doc) const {
		yyjson_mut_doc_free(doc);
	}
};

struct FreeDeleter {
	void operator()(char *ptr) const {
		std::free(ptr);
	}
};

[[noreturn]] void ThrowInvalidConfig(const string &detail) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CLUSTER_CONFIG", detail);
}

Endpoint ParseConfigEndpoint(const string &text) {
	try {
		return Endpoint::Parse(text);
	} catch (const std::exception &ex) {
		ThrowInvalidConfig("invalid endpoint '" + text + "': " + ErrorData(ex).RawMessage());
	}
}

Endpoint ParseConfigBindEndpoint(const string &text) {
	try {
		return Endpoint::ParseBind(text);
	} catch (const std::exception &ex) {
		ThrowInvalidConfig("invalid bind endpoint '" + text + "': " + ErrorData(ex).RawMessage());
	}
}

void CheckUniqueObjectKeys(yyjson_val *obj, const string &context_name) {
	unordered_set<string> seen_keys;
	idx_t idx = 0;
	idx_t max = 0;
	yyjson_val *key = nullptr;
	yyjson_val *val = nullptr;
	yyjson_obj_foreach(obj, idx, max, key, val) {
		(void)val;
		const string key_str(yyjson_get_str(key), yyjson_get_len(key));
		if (!seen_keys.insert(key_str).second) {
			ThrowInvalidConfig("duplicate key '" + key_str + "' in " + context_name);
		}
	}
}

bool ReadOptionalString(yyjson_val *obj, const char *key, string &out) {
	yyjson_val *val = yyjson_obj_get(obj, key);
	if (!val) {
		return false;
	}
	if (!yyjson_is_str(val)) {
		ThrowInvalidConfig(StringUtil::Format("field '%s' must be a string", key));
	}
	out.assign(yyjson_get_str(val), yyjson_get_len(val));
	return true;
}

string ReadConfigFile(DatabaseInstance &db, optional_ptr<ClientContext> context, const string &path) {
	if (path.empty()) {
		ThrowInvalidConfig("cluster configuration path must not be empty");
	}
	auto &fs = context ? FileSystem::GetFileSystem(*context) : FileSystem::GetFileSystem(db);
	try {
		if (fs.IsPipe(path)) {
			ThrowInvalidConfig("cluster configuration '" + path + "' is not a regular file");
		}
		auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
		const auto file_type = handle->GetType();
		if (file_type != FileType::FILE_TYPE_REGULAR && file_type != FileType::FILE_TYPE_INVALID) {
			ThrowInvalidConfig("cluster configuration '" + path + "' is not a regular file");
		}
		const auto reported_size = fs.GetFileSize(*handle);
		if (reported_size > static_cast<int64_t>(MAX_CONFIG_BYTES)) {
			ThrowInvalidConfig("cluster configuration '" + path + "' exceeds the 16 MiB limit");
		}
		string content;
		if (reported_size > 0) {
			content.reserve(static_cast<size_t>(reported_size));
		}
		vector<char> buffer(READ_CHUNK_BYTES);
		while (true) {
			const auto remaining = (MAX_CONFIG_BYTES + 1) - content.size();
			const auto to_read = MinValue<idx_t>(buffer.size(), remaining);
			const auto bytes_read = handle->Read(QueryContext(context), buffer.data(), to_read);
			if (bytes_read <= 0) {
				break;
			}
			content.append(buffer.data(), static_cast<size_t>(bytes_read));
			if (content.size() > MAX_CONFIG_BYTES) {
				ThrowInvalidConfig("cluster configuration '" + path + "' exceeds the 16 MiB limit");
			}
		}
		return content;
	} catch (const IOException &ex) {
		ThrowInvalidConfig("cannot read cluster configuration '" + path + "': " + ErrorData(ex).RawMessage());
	}
}

void WriteAllBytes(FileHandle &handle, ClientContext &context, string &content) {
	idx_t offset = 0;
	while (offset < content.size()) {
		const auto written = handle.Write(QueryContext(context), content.data() + offset, content.size() - offset);
		if (written <= 0) {
			throw IOException("failed to write cluster configuration to '" + handle.GetPath() + "'");
		}
		offset += static_cast<idx_t>(written);
	}
}

void WriteFileContent(ClientContext &context, const string &path, string &content) {
	auto &fs = FileSystem::GetFileSystem(context);
	const auto flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW;
	if (FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal()) {
		auto handle = fs.OpenFile(path, flags);
		WriteAllBytes(*handle, context, content);
		handle->Close();
		return;
	}
	const auto temp_path = path + ".tmp." + UUID::ToString(UUID::GenerateRandomUUID());
	try {
		auto handle = fs.OpenFile(temp_path, flags);
		WriteAllBytes(*handle, context, content);
		handle->Sync();
		handle->Close();
		fs.MoveFile(temp_path, path);
	} catch (const std::exception &) {
		try {
			fs.TryRemoveFile(temp_path);
		} catch (const std::exception &) {
		}
		throw;
	}
}

struct ParsedConfig {
	bool has_tls = false;
	TransportSettings tls;
	bool has_max_concurrent_queries = false;
	idx_t max_concurrent_queries = 0;
	bool has_default_cluster = false;
	string default_cluster;
	string worker_endpoint;
	string worker_bind_endpoint;
	vector<Cluster> clusters;
};

void CheckConfigLock(DatabaseInstance &db, const ParsedConfig &parsed) {
	auto &config = DBConfig::GetConfig(db);
	if (parsed.has_tls) {
		config.CheckLock(Identifier("duckskein_tls_cert_path"));
		config.CheckLock(Identifier("duckskein_tls_key_path"));
		config.CheckLock(Identifier("duckskein_tls_ca_path"));
		config.CheckLock(Identifier("duckskein_insecure_plaintext"));
	}
	if (parsed.has_max_concurrent_queries) {
		config.CheckLock(Identifier("duckskein_max_concurrent_queries"));
	}
	if (parsed.has_default_cluster) {
		config.CheckLock(Identifier("duckskein_cluster"));
	}
}

void ApplyClusterSettings(DatabaseInstance &db, optional_ptr<ClientContext> context, const ParsedConfig &parsed) {
	auto &config = DBConfig::GetConfig(db);
	struct SavedOption {
		string name;
		Value value;
	};
	vector<SavedOption> rollback;
	const auto set_tracked = [&](const string &name, const Value &new_value) {
		Value old_value;
		if (db.TryGetCurrentSetting(Identifier(name), old_value)) {
			rollback.push_back({name, std::move(old_value)});
		}
		config.SetOptionByName(Identifier(name), new_value);
	};
	try {
		if (parsed.has_tls) {
			set_tracked("duckskein_tls_cert_path", Value(parsed.tls.tls_cert_path));
			set_tracked("duckskein_tls_key_path", Value(parsed.tls.tls_key_path));
			set_tracked("duckskein_tls_ca_path", Value(parsed.tls.tls_ca_path));
			set_tracked("duckskein_insecure_plaintext", Value::BOOLEAN(parsed.tls.insecure_plaintext));
		}
		if (parsed.has_max_concurrent_queries) {
			set_tracked("duckskein_max_concurrent_queries", Value::UBIGINT(parsed.max_concurrent_queries));
		}
		if (parsed.has_default_cluster) {
			set_tracked("duckskein_cluster", Value(parsed.default_cluster));
			if (context) {
				ExtensionOption extension_option;
				if (config.TryGetExtensionOption(Identifier("duckskein_cluster"), extension_option)) {
					PhysicalSet::SetExtensionVariable(*context, Identifier("duckskein_cluster"), extension_option,
					                                  SetScope::SESSION, Value(parsed.default_cluster));
				}
			}
		}
	} catch (...) {
		for (auto it = rollback.rbegin(); it != rollback.rend(); ++it) {
			try {
				config.SetOptionByName(Identifier(it->name), it->value);
			} catch (const std::exception &) {
			}
		}
		throw;
	}
}

bool ReadEnvString(const char *name, string &out) {
	const char *value = std::getenv(name);
	if (!value || *value == '\0') {
		return false;
	}
	out = value;
	return true;
}

void ApplyEnvOverrides(ParsedConfig &parsed, const ClusterConfigEnvOverrides &overrides) {
	const bool has_tls_path_override =
	    overrides.has_tls_cert_path || overrides.has_tls_key_path || overrides.has_tls_ca_path;
	if (has_tls_path_override || overrides.has_insecure_plaintext) {
		parsed.has_tls = true;
		if (overrides.has_tls_cert_path) {
			parsed.tls.tls_cert_path = overrides.tls_cert_path;
		}
		if (overrides.has_tls_key_path) {
			parsed.tls.tls_key_path = overrides.tls_key_path;
		}
		if (overrides.has_tls_ca_path) {
			parsed.tls.tls_ca_path = overrides.tls_ca_path;
		}
		if (overrides.has_insecure_plaintext) {
			parsed.tls.insecure_plaintext = overrides.insecure_plaintext;
			if (overrides.insecure_plaintext && !has_tls_path_override) {
				// Clear JSON TLS certificate paths so an explicit plaintext env override actually disables TLS.
				parsed.tls.tls_cert_path.clear();
				parsed.tls.tls_key_path.clear();
				parsed.tls.tls_ca_path.clear();
			}
		}
	}
	if (overrides.has_max_concurrent_queries) {
		parsed.has_max_concurrent_queries = true;
		parsed.max_concurrent_queries = overrides.max_concurrent_queries;
	}
}

ParsedConfig ParseClusterConfig(string &content, const TransportSettings &current_tls,
                                optional_ptr<const ClusterConfigEnvOverrides> env_overrides) {
	yyjson_read_err err {};
	std::unique_ptr<yyjson_doc, YyJsonDocDeleter> doc(
	    yyjson_read_opts(content.data(), content.size(), 0, nullptr, &err));
	if (!doc) {
		ThrowInvalidConfig(StringUtil::Format("invalid JSON at byte %llu: %s", static_cast<uint64_t>(err.pos),
		                                      err.msg ? err.msg : "parse error"));
	}
	yyjson_val *root = yyjson_doc_get_root(doc.get());
	if (!root || !yyjson_is_obj(root)) {
		ThrowInvalidConfig("cluster configuration root must be a JSON object");
	}
	CheckUniqueObjectKeys(root, "cluster configuration root");
	yyjson_val *version = yyjson_obj_get(root, "version");
	if (!version || !yyjson_is_uint(version) || yyjson_get_uint(version) != CONFIG_SCHEMA_VERSION) {
		ThrowInvalidConfig("cluster configuration requires integer field 'version' equal to 1");
	}

	ParsedConfig parsed;
	parsed.tls = current_tls;
	if (yyjson_val *tls_obj = yyjson_obj_get(root, "tls")) {
		if (!yyjson_is_obj(tls_obj)) {
			ThrowInvalidConfig("field 'tls' must be a JSON object");
		}
		CheckUniqueObjectKeys(tls_obj, "field 'tls'");
		parsed.has_tls = true;
		parsed.tls = TransportSettings {};
		ReadOptionalString(tls_obj, "cert_path", parsed.tls.tls_cert_path);
		ReadOptionalString(tls_obj, "key_path", parsed.tls.tls_key_path);
		ReadOptionalString(tls_obj, "ca_path", parsed.tls.tls_ca_path);
		if (yyjson_val *plaintext = yyjson_obj_get(tls_obj, "insecure_plaintext")) {
			if (!yyjson_is_bool(plaintext)) {
				ThrowInvalidConfig("field 'tls.insecure_plaintext' must be a boolean");
			}
			parsed.tls.insecure_plaintext = yyjson_get_bool(plaintext);
		}
	}

	if (yyjson_val *max_q = yyjson_obj_get(root, "max_concurrent_queries")) {
		if (!yyjson_is_uint(max_q)) {
			ThrowInvalidConfig("field 'max_concurrent_queries' must be a non-negative integer");
		}
		parsed.has_max_concurrent_queries = true;
		parsed.max_concurrent_queries = yyjson_get_uint(max_q);
	}

	if (env_overrides) {
		ApplyEnvOverrides(parsed, *env_overrides);
	}
	if (parsed.has_tls) {
		UsesTls(Endpoint::Parse("127.0.0.1:1"), parsed.tls);
	}

	string raw_worker_endpoint;
	if (ReadOptionalString(root, "worker_endpoint", raw_worker_endpoint) && !raw_worker_endpoint.empty()) {
		const auto endpoint = ParseConfigEndpoint(raw_worker_endpoint);
		UsesTls(endpoint, parsed.tls);
		parsed.worker_endpoint = endpoint.ToString();
	}
	string raw_worker_bind_endpoint;
	if (ReadOptionalString(root, "worker_bind_endpoint", raw_worker_bind_endpoint) &&
	    !raw_worker_bind_endpoint.empty()) {
		if (parsed.worker_endpoint.empty()) {
			ThrowInvalidConfig("field 'worker_bind_endpoint' requires 'worker_endpoint'");
		}
		const auto bind_endpoint = ParseConfigBindEndpoint(raw_worker_bind_endpoint);
		UsesTls(bind_endpoint, parsed.tls);
		parsed.worker_bind_endpoint = bind_endpoint.ToString();
	}

	parsed.has_default_cluster = ReadOptionalString(root, "default_cluster", parsed.default_cluster);

	yyjson_val *clusters_val = yyjson_obj_get(root, "clusters");
	if (!clusters_val || !yyjson_is_arr(clusters_val)) {
		ThrowInvalidConfig("cluster configuration requires array field 'clusters'");
	}
	case_insensitive_set_t seen_clusters;
	idx_t total_workers = 0;
	idx_t idx = 0;
	idx_t max = 0;
	yyjson_val *entry = nullptr;
	yyjson_arr_foreach(clusters_val, idx, max, entry) {
		if (!yyjson_is_obj(entry)) {
			ThrowInvalidConfig("each element of 'clusters' must be a JSON object");
		}
		CheckUniqueObjectKeys(entry, "cluster entry");
		string name;
		if (!ReadOptionalString(entry, "name", name) || name.empty()) {
			ThrowInvalidConfig("each cluster must have a non-empty string field 'name'");
		}
		if (!seen_clusters.insert(name).second) {
			ThrowInvalidConfig("duplicate cluster name '" + name + "' in cluster configuration");
		}
		yyjson_val *workers_val = yyjson_obj_get(entry, "workers");
		if (!workers_val || !yyjson_is_arr(workers_val)) {
			ThrowInvalidConfig("cluster '" + name + "' requires array field 'workers'");
		}
		Cluster cluster {std::move(name), {}};
		unordered_set<string> seen_workers;
		idx_t w_idx = 0;
		idx_t w_max = 0;
		yyjson_val *worker_val = nullptr;
		yyjson_arr_foreach(workers_val, w_idx, w_max, worker_val) {
			if (!yyjson_is_str(worker_val)) {
				ThrowInvalidConfig("every worker in cluster '" + cluster.name + "' must be a string endpoint");
			}
			const auto endpoint = ParseConfigEndpoint(string(yyjson_get_str(worker_val), yyjson_get_len(worker_val)));
			if (endpoint.port == 0) {
				ThrowInvalidConfig("worker endpoint '" + endpoint.ToString() + "' in cluster '" + cluster.name +
				                   "' must have a non-zero port");
			}
			UsesTls(endpoint, parsed.tls);
			const auto normalized = endpoint.ToString();
			if (!seen_workers.insert(normalized).second) {
				ThrowInvalidConfig("duplicate worker endpoint '" + normalized + "' in cluster '" + cluster.name + "'");
			}
			if (++total_workers > MAX_CONFIG_WORKERS) {
				ThrowInvalidConfig(
				    StringUtil::Format("cluster configuration exceeds the %llu worker limit", MAX_CONFIG_WORKERS));
			}
			cluster.workers.push_back(normalized);
		}
		parsed.clusters.push_back(std::move(cluster));
	}
	return parsed;
}

bool ResolveLocalWorkerForLoad(const ClusterManager &manager, const ParsedConfig &parsed,
                               const TransportSettings &target_transport) {
	if (parsed.worker_endpoint.empty()) {
		return false;
	}
	const auto local_worker = manager.GetLocalWorkerState();
	if (local_worker.endpoint.empty()) {
		return true;
	}
	if (local_worker.stopping) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
		                    "cannot use the Worker " + local_worker.endpoint + ": it is stopping");
	}
	if (local_worker.endpoint != parsed.worker_endpoint ||
	    (!parsed.worker_bind_endpoint.empty() && local_worker.bind_endpoint != parsed.worker_bind_endpoint)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "WORKER_ALREADY_RUNNING",
		                    "this process already runs a Worker on " + local_worker.endpoint);
	}
	if (local_worker.settings != target_transport) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "WORKER_ALREADY_RUNNING",
		                    "this process already runs a Worker on " + local_worker.endpoint +
		                        " with different transport settings");
	}
	return false;
}

} // namespace

ClusterConfigEnvOverrides ClusterConfigEnvOverrides::ReadFromEnvironment() {
	ClusterConfigEnvOverrides overrides;
	overrides.has_tls_cert_path = ReadEnvString("DUCKSKEIN_TLS_CERT_PATH", overrides.tls_cert_path);
	overrides.has_tls_key_path = ReadEnvString("DUCKSKEIN_TLS_KEY_PATH", overrides.tls_key_path);
	overrides.has_tls_ca_path = ReadEnvString("DUCKSKEIN_TLS_CA_PATH", overrides.tls_ca_path);

	string raw_plaintext;
	if (ReadEnvString("DUCKSKEIN_INSECURE_PLAINTEXT", raw_plaintext)) {
		overrides.has_insecure_plaintext = true;
		if (StringUtil::CIEquals(raw_plaintext, "true") || raw_plaintext == "1") {
			overrides.insecure_plaintext = true;
		} else if (StringUtil::CIEquals(raw_plaintext, "false") || raw_plaintext == "0") {
			overrides.insecure_plaintext = false;
		} else {
			ThrowInvalidConfig("DUCKSKEIN_INSECURE_PLAINTEXT must be true or false");
		}
	}

	string raw_max_q;
	if (ReadEnvString("DUCKSKEIN_MAX_CONCURRENT_QUERIES", raw_max_q)) {
		for (const char ch : raw_max_q) {
			if (!std::isdigit(static_cast<unsigned char>(ch))) {
				ThrowInvalidConfig("DUCKSKEIN_MAX_CONCURRENT_QUERIES must be a non-negative integer");
			}
		}
		try {
			size_t consumed = 0;
			const auto parsed_val = std::stoull(raw_max_q, &consumed, 10);
			if (consumed != raw_max_q.size()) {
				ThrowInvalidConfig("DUCKSKEIN_MAX_CONCURRENT_QUERIES must be a non-negative integer");
			}
			overrides.has_max_concurrent_queries = true;
			overrides.max_concurrent_queries = static_cast<idx_t>(parsed_val);
		} catch (const std::exception &) {
			ThrowInvalidConfig("DUCKSKEIN_MAX_CONCURRENT_QUERIES must be a non-negative integer");
		}
	}
	return overrides;
}

idx_t SaveClusterConfig(ClientContext &context, const string &path) {
	if (path.empty()) {
		ThrowInvalidConfig("cluster configuration path must not be empty");
	}
	auto &db = *context.db;
	const auto transport = TransportSettings::Read(db);
	const auto max_concurrent = GetMaxConcurrentQueries(db);
	const auto default_cluster = QuerySettings::Read(context).cluster;
	const auto manager = ClusterManager::Get(db);
	const auto local_worker = manager->GetLocalWorkerState();
	if (local_worker.stopping) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
		                    "cannot use the Worker " + local_worker.endpoint + ": it is stopping");
	}
	const auto &worker_endpoint = local_worker.endpoint;
	const auto clusters = manager->ListClusters();

	std::unique_ptr<yyjson_mut_doc, YyJsonMutDocDeleter> doc(yyjson_mut_doc_new(nullptr));
	yyjson_mut_val *root = yyjson_mut_obj(doc.get());
	yyjson_mut_doc_set_root(doc.get(), root);

	yyjson_mut_obj_add_uint(doc.get(), root, "version", CONFIG_SCHEMA_VERSION);

	yyjson_mut_val *tls_obj = yyjson_mut_obj(doc.get());
	yyjson_mut_obj_add_strn(doc.get(), tls_obj, "cert_path", transport.tls_cert_path.data(),
	                        transport.tls_cert_path.size());
	yyjson_mut_obj_add_strn(doc.get(), tls_obj, "key_path", transport.tls_key_path.data(),
	                        transport.tls_key_path.size());
	yyjson_mut_obj_add_strn(doc.get(), tls_obj, "ca_path", transport.tls_ca_path.data(), transport.tls_ca_path.size());
	yyjson_mut_obj_add_bool(doc.get(), tls_obj, "insecure_plaintext", transport.insecure_plaintext);
	yyjson_mut_obj_add_val(doc.get(), root, "tls", tls_obj);

	if (!worker_endpoint.empty()) {
		yyjson_mut_obj_add_strn(doc.get(), root, "worker_endpoint", worker_endpoint.data(), worker_endpoint.size());
		if (!local_worker.bind_endpoint.empty() && local_worker.bind_endpoint != worker_endpoint) {
			yyjson_mut_obj_add_strn(doc.get(), root, "worker_bind_endpoint", local_worker.bind_endpoint.data(),
			                        local_worker.bind_endpoint.size());
		}
	}
	yyjson_mut_obj_add_uint(doc.get(), root, "max_concurrent_queries", max_concurrent);
	if (!default_cluster.empty()) {
		yyjson_mut_obj_add_strn(doc.get(), root, "default_cluster", default_cluster.data(), default_cluster.size());
	}

	yyjson_mut_val *clusters_arr = yyjson_mut_arr(doc.get());
	for (const auto &cluster : clusters) {
		yyjson_mut_val *entry = yyjson_mut_obj(doc.get());
		yyjson_mut_obj_add_strn(doc.get(), entry, "name", cluster.name.data(), cluster.name.size());
		yyjson_mut_val *workers_arr = yyjson_mut_arr(doc.get());
		for (const auto &worker : cluster.workers) {
			yyjson_mut_arr_add_strn(doc.get(), workers_arr, worker.data(), worker.size());
		}
		yyjson_mut_obj_add_val(doc.get(), entry, "workers", workers_arr);
		yyjson_mut_arr_add_val(clusters_arr, entry);
	}
	yyjson_mut_obj_add_val(doc.get(), root, "clusters", clusters_arr);

	size_t json_len = 0;
	std::unique_ptr<char, FreeDeleter> raw(yyjson_mut_write(doc.get(), YYJSON_WRITE_PRETTY, &json_len));
	if (!raw) {
		throw InternalException("failed to serialize cluster configuration to JSON");
	}
	string serialized(raw.get(), json_len);
	serialized.push_back('\n');
	WriteFileContent(context, path, serialized);
	return clusters.size();
}

vector<Cluster> LoadClusterConfig(DatabaseInstance &db, optional_ptr<ClientContext> context, const string &path,
                                  bool verify_workers, optional_ptr<const ClusterConfigEnvOverrides> env_overrides) {
	auto content = ReadConfigFile(db, context, path);
	const auto current_transport = TransportSettings::Read(db);
	const auto parsed = ParseClusterConfig(content, current_transport, env_overrides);

	const auto manager = ClusterManager::Get(db);
	const auto target_transport = parsed.has_tls ? parsed.tls : current_transport;
	bool start_local_worker = ResolveLocalWorkerForLoad(*manager, parsed, target_transport);

	CheckConfigLock(db, parsed);

	if (verify_workers) {
		// Verify Workers with the target transport settings without mutating DBConfig or the availability cache.
		vector<string> endpoints_to_verify;
		unordered_set<string> seen;
		for (const auto &cluster : parsed.clusters) {
			for (const auto &worker : cluster.workers) {
				if ((!start_local_worker || worker != parsed.worker_endpoint) && seen.insert(worker).second) {
					endpoints_to_verify.push_back(worker);
				}
			}
		}
		manager->VerifyWorkers(endpoints_to_verify, target_transport);
	}

	// Re-check local Worker state and lock_configuration immediately before mutating state so a concurrent
	// duckskein_stop_worker() or SET lock_configuration = true during network VerifyWorkers cannot be bypassed.
	start_local_worker = ResolveLocalWorkerForLoad(*manager, parsed, target_transport);
	CheckConfigLock(db, parsed);

	if (start_local_worker) {
		if (!parsed.worker_bind_endpoint.empty()) {
			manager->StartWorker(parsed.worker_bind_endpoint, parsed.worker_endpoint, target_transport);
		} else {
			manager->StartWorker(parsed.worker_endpoint, target_transport);
		}
	}
	ApplyClusterSettings(db, context, parsed);
	if (parsed.has_tls) {
		PeerMultiplexer::Get(db)->InvalidateIdleChannels();
	}
	manager->RestoreClusters(parsed.clusters, /*reset_availability_cache=*/parsed.has_tls);
	return parsed.clusters;
}

} // namespace duckskein
} // namespace duckdb
