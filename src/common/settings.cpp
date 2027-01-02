#include "duckskein/common/settings.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/network/peer_multiplexer.hpp"

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MIN_EXCHANGE_CREDIT_BYTES = 1ULL << 20;
constexpr idx_t MAX_EXCHANGE_CREDIT_BYTES = 1ULL << 30;
constexpr idx_t DEFAULT_EXCHANGE_CREDIT_BYTES = 64ULL << 20;

ExecutionMode ParseExecutionMode(const string &text) {
	const auto mode = StringUtil::Lower(text);
	if (mode == "off") {
		return ExecutionMode::OFF;
	}
	if (mode == "on") {
		return ExecutionMode::ON;
	}
	if (mode == "force") {
		return ExecutionMode::FORCE;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
	                    "duckskein_execution must be 'off', 'on' or 'force', not '" + text + "'");
}

void CheckExecutionMode(ClientContext &, SetScope, Value &value) {
	if (value.IsNull()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_execution must be 'off', 'on' or 'force', not NULL");
	}
	value = Value(StringUtil::Lower(value.ToString()));
	ParseExecutionMode(value.ToString());
}

void CheckExchangeCredit(ClientContext &, SetScope, Value &value) {
	const auto bytes = value.IsNull() ? 0 : value.GetValue<idx_t>();
	if (bytes < MIN_EXCHANGE_CREDIT_BYTES || bytes > MAX_EXCHANGE_CREDIT_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_exchange_credit_bytes must be between 1 MiB and 1 GiB");
	}
}

ExchangeMode ParseExchangeMode(const string &text) {
	const auto mode = StringUtil::Lower(text);
	if (mode == "direct") {
		return ExchangeMode::DIRECT;
	}
	if (mode == "object_store") {
		return ExchangeMode::OBJECT_STORE;
	}
	if (mode == "auto") {
		return ExchangeMode::AUTO;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
	                    "duckskein_exchange_mode must be 'direct', 'object_store' or 'auto', not '" + text + "'");
}

void CheckExchangeMode(ClientContext &, SetScope, Value &value) {
	if (value.IsNull()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_exchange_mode must be 'direct', 'object_store' or 'auto', not NULL");
	}
	value = Value(StringUtil::Lower(value.ToString()));
	ParseExchangeMode(value.ToString());
}

bool ParseExchangeCompression(const string &text) {
	const auto mode = StringUtil::Lower(text);
	if (mode == "auto") {
		return true;
	}
	if (mode == "none") {
		return false;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
	                    "duckskein_exchange_compression must be 'auto' or 'none', not '" + text + "'");
}

void CheckExchangeCompression(ClientContext &, SetScope, Value &value) {
	if (value.IsNull()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_exchange_compression must be 'auto' or 'none', not NULL");
	}
	value = Value(StringUtil::Lower(value.ToString()));
	ParseExchangeCompression(value.ToString());
}

void CheckRuntimeFilterMaxWait(ClientContext &, SetScope, Value &value) {
	if (value.IsNull() || value.GetValue<idx_t>() > MAX_RUNTIME_FILTER_MAX_WAIT_MS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_runtime_filter_max_wait_ms must be between 0 and 3600000");
	}
}

void CheckQueryRetryCount(ClientContext &, SetScope, Value &value) {
	if (value.IsNull() || value.GetValue<idx_t>() > MAX_QUERY_RETRY_COUNT) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		    StringUtil::Format("duckskein_query_retry_count must be between 0 and %u", MAX_QUERY_RETRY_COUNT));
	}
}

template <class T, class SOURCE>
void ReadSetting(const SOURCE &source, const string &name, T &result) {
	Value value;
	if (source.TryGetCurrentSetting(Identifier(name), value) && !value.IsNull()) {
		result = value.GetValue<T>();
	}
}

void InvalidateTransportCache(ClientContext &context, SetScope, Value &) {
	if (!context.db) {
		return;
	}
	auto &cache = context.db->GetObjectCache();
	if (auto manager = cache.Get<ClusterManager>(ClusterManager::ObjectType())) {
		manager->InvalidateAvailabilityCache();
	}
	if (auto mux = cache.Get<PeerMultiplexer>(PeerMultiplexer::ObjectType())) {
		mux->InvalidateIdleChannels();
	}
}

void AddGlobalSetting(DBConfig &config, const string &name, string description, const Value &default_value,
                      set_option_callback_t set_callback = nullptr) {
	ExtensionOption option(std::move(description), default_value.type(), set_callback, default_value, SetScope::GLOBAL,
	                       /*is_debug_p=*/false, /*is_deprecated_p=*/false);
	option.supports_global = true;
	option.supports_session = false;
	config.AddExtensionOption(Identifier(name), std::move(option));
}

} // namespace

QuerySettings QuerySettings::Read(const ClientContext &context) {
	QuerySettings result;
	string execution = "on";
	ReadSetting(context, "duckskein_execution", execution);
	result.execution = ParseExecutionMode(execution);
	ReadSetting(context, "duckskein_cluster", result.cluster);
	result.exchange_credit_bytes = DEFAULT_EXCHANGE_CREDIT_BYTES;
	ReadSetting(context, "duckskein_exchange_credit_bytes", result.exchange_credit_bytes);
	if (result.exchange_credit_bytes < MIN_EXCHANGE_CREDIT_BYTES ||
	    result.exchange_credit_bytes > MAX_EXCHANGE_CREDIT_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_exchange_credit_bytes must be between 1 MiB and 1 GiB");
	}
	string exchange_mode = "auto";
	ReadSetting(context, "duckskein_exchange_mode", exchange_mode);
	result.exchange_mode = ParseExchangeMode(exchange_mode);
	ReadSetting(context, "duckskein_exchange_spool_uri", result.exchange_spool_uri);
	string compression = "auto";
	ReadSetting(context, "duckskein_exchange_compression", compression);
	result.exchange_compression = ParseExchangeCompression(compression);
	idx_t runtime_filter_max_wait_ms = DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS;
	ReadSetting(context, "duckskein_runtime_filter_max_wait_ms", runtime_filter_max_wait_ms);
	if (runtime_filter_max_wait_ms > MAX_RUNTIME_FILTER_MAX_WAIT_MS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		                    "duckskein_runtime_filter_max_wait_ms must be between 0 and 3600000");
	}
	result.runtime_filter_max_wait_ms = NumericCast<uint32_t>(runtime_filter_max_wait_ms);
	idx_t query_retry_count = DEFAULT_QUERY_RETRY_COUNT;
	ReadSetting(context, "duckskein_query_retry_count", query_retry_count);
	if (query_retry_count > MAX_QUERY_RETRY_COUNT) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
		    StringUtil::Format("duckskein_query_retry_count must be between 0 and %u", MAX_QUERY_RETRY_COUNT));
	}
	result.query_retry_count = NumericCast<uint32_t>(query_retry_count);
	return result;
}

TransportSettings TransportSettings::Read(const DatabaseInstance &db) {
	if (!Settings::Get<EnableExternalAccessSetting>(db)) {
		throw PermissionException("nodes cannot talk to each other: external access is disabled by configuration");
	}
	TransportSettings result;
	ReadSetting(db, "duckskein_tls_cert_path", result.tls_cert_path);
	ReadSetting(db, "duckskein_tls_key_path", result.tls_key_path);
	ReadSetting(db, "duckskein_tls_ca_path", result.tls_ca_path);
	ReadSetting(db, "duckskein_insecure_plaintext", result.insecure_plaintext);
	return result;
}

idx_t GetMaxConcurrentQueries(const DatabaseInstance &db) {
	idx_t limit = 0;
	ReadSetting(db, "duckskein_max_concurrent_queries", limit);
	return limit;
}

void RegisterSettings(DBConfig &config) {
	config.AddExtensionOption(
	    "duckskein_execution",
	    "Whether statements run on a cluster: 'on' (whatever several Workers can work on), 'off', or "
	    "'force' (or else fail)",
	    LogicalType::VARCHAR, Value("on"), CheckExecutionMode, SetScope::SESSION);
	config.AddExtensionOption("duckskein_cluster", "The cluster to use if there are several", LogicalType::VARCHAR,
	                          Value(""), nullptr, SetScope::SESSION);
	config.AddExtensionOption("duckskein_exchange_credit_bytes",
	                          "How many bytes of an exchange may be on their way to one node", LogicalType::UBIGINT,
	                          Value::UBIGINT(DEFAULT_EXCHANGE_CREDIT_BYTES), CheckExchangeCredit, SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_exchange_mode",
	    "Transport for Worker-to-Worker exchanges: 'direct', 'object_store', or 'auto' (adaptive hybrid)",
	    LogicalType::VARCHAR, Value("auto"), CheckExchangeMode, SetScope::SESSION);
	config.AddExtensionOption("duckskein_exchange_spool_uri",
	                          "A directory on shared storage used for spooled Worker-to-Worker exchanges",
	                          LogicalType::VARCHAR, Value(""), nullptr, SetScope::SESSION);
	config.AddExtensionOption("duckskein_exchange_compression",
	                          "Compression for rows exchanged between nodes: 'auto' (adaptive LZ4) or 'none'",
	                          LogicalType::VARCHAR, Value("auto"), CheckExchangeCompression, SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_runtime_filter_max_wait_ms",
	    "How long a stage waits for late-eligible runtime filters after the query runs, in milliseconds (0 skips "
	    "eager-only filters across all Workers; > 0 waits eagerly for them)",
	    LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS), CheckRuntimeFilterMaxWait,
	    SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_query_retry_count",
	    "Maximum transparent pre-first-row retries for read-only distributed queries on Worker failure (0 disables)",
	    LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_QUERY_RETRY_COUNT), CheckQueryRetryCount, SetScope::SESSION);

	AddGlobalSetting(config, "duckskein_tls_cert_path", "The certificate of this node for mutual TLS, in PEM format",
	                 Value(""), InvalidateTransportCache);
	AddGlobalSetting(config, "duckskein_tls_key_path", "The private key of the certificate, in PEM format", Value(""),
	                 InvalidateTransportCache);
	AddGlobalSetting(config, "duckskein_tls_ca_path", "The certificates of the authorities that this node trusts",
	                 Value(""), InvalidateTransportCache);
	AddGlobalSetting(config, "duckskein_insecure_plaintext",
	                 "Whether nodes may talk over a network without TLS. Only for development", Value::BOOLEAN(false),
	                 InvalidateTransportCache);
	AddGlobalSetting(config, "duckskein_max_concurrent_queries",
	                 "Maximum number of concurrent queries admitted by this Worker (0 disables the limit)",
	                 Value::UBIGINT(0));
}

} // namespace duckskein
} // namespace duckdb
