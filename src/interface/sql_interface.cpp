#include "duckskein/interface/sql_interface.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/provider/write_coordinator.hpp"

#include <algorithm>
#include <cctype>

namespace duckdb {
namespace duckskein {

namespace {

static constexpr uint64_t MAX_SAFE_DURATION_MS = 1000000000000ULL;
static constexpr uint64_t MAX_PARTITIONS_PER_WORKER = 65536ULL;

bool IsBlankString(const string &value) {
	for (char ch : value) {
		if (!std::isspace(static_cast<unsigned char>(ch))) {
			return false;
		}
	}
	return true;
}

void RejectNullSetting(const char *name, const Value &parameter) {
	if (parameter.IsNull()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_SETTING_VALUE",
		                    string(name) + " must not be NULL");
	}
}

SettingLookupResult TryGetPairedSetting(const ClientContext &context, SetScope scope, const Identifier &key,
                                        Value &result) {
	if (scope == SetScope::GLOBAL) {
		return DatabaseInstance::GetDatabase(context).TryGetCurrentSetting(key, result);
	}
	return context.TryGetCurrentSetting(key, result);
}

void ValidateExecutionSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_execution", parameter);
	const auto mode = ParseExecutionMode(parameter.ToString());
	parameter = Value(ExecutionModeToString(mode));
}

void ValidateNonNullVarcharSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein setting", parameter);
}

void ValidateMaxQueryDurationSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_max_query_duration", parameter);
	const uint64_t duration_ms = parameter.GetValue<uint64_t>();
	if (duration_ms == 0 || duration_ms > MAX_SAFE_DURATION_MS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_max_query_duration must be in [1, 1000000000000] ms");
	}
}

void ValidateOwnerLossTimeoutSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_owner_loss_timeout", parameter);
	const uint64_t timeout_ms = parameter.GetValue<uint64_t>();
	if (timeout_ms < MIN_OWNER_LOSS_TIMEOUT_MS || timeout_ms > MAX_SAFE_DURATION_MS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_owner_loss_timeout must be in [3000, 1000000000000] ms");
	}
}

void ValidateSafeDurationMsSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein duration setting", parameter);
	if (parameter.GetValue<uint64_t>() > MAX_SAFE_DURATION_MS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "Duration setting must be <= 1000000000000 ms");
	}
}

void ValidatePartitionsPerWorkerSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_partitions_per_worker", parameter);
	if (parameter.GetValue<uint64_t>() > MAX_PARTITIONS_PER_WORKER) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_partitions_per_worker must be <= 65536");
	}
}

void ValidateNonNullUbigintSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein setting", parameter);
}

void ValidateNonNullBoolSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein setting", parameter);
}

void ValidateRecursiveCteModeSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_recursive_cte_mode", parameter);
	const auto mode = ParseRecursiveCTEMode(parameter.ToString());
	parameter = Value(RecursiveCTEModeToString(mode));
}

void ValidateRecursiveAssumedRoundsSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_recursive_assumed_rounds", parameter);
	const uint64_t rounds = parameter.GetValue<uint64_t>();
	if (rounds < MIN_RECURSIVE_ASSUMED_ROUNDS || rounds > MAX_RECURSIVE_ASSUMED_ROUNDS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_recursive_assumed_rounds must be in [1, 10000]");
	}
}

void ValidateExchangeCreditBytesSetting(ClientContext &, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_exchange_credit_bytes", parameter);
	const uint64_t bytes = parameter.GetValue<uint64_t>();
	if (bytes < MIN_EXCHANGE_CREDIT_BYTES || bytes > MAX_EXCHANGE_CREDIT_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_exchange_credit_bytes must be in [1 MiB, 1 GiB]");
	}
}

void ValidateExchangeModeSetting(ClientContext &context, SetScope scope, Value &parameter) {
	RejectNullSetting("duckskein_exchange_mode", parameter);
	const auto mode = ParseExchangeTransportMode(parameter.ToString());
	if (mode == ExchangeTransportMode::OBJECT_STORE) {
		Value uri_val;
		const bool has_uri = TryGetPairedSetting(context, scope, "duckskein_exchange_spool_uri", uri_val) &&
		                     !uri_val.IsNull() && !IsBlankString(uri_val.ToString());
		if (!has_uri) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
			                    "duckskein_exchange_spool_uri must be set before enabling "
			                    "duckskein_exchange_mode = 'object_store'");
		}
	}
	parameter = Value(ExchangeTransportModeToString(mode));
}

void ValidateExchangeSpoolUriSetting(ClientContext &context, SetScope scope, Value &parameter) {
	RejectNullSetting("duckskein_exchange_spool_uri", parameter);
	const string uri = parameter.ToString();
	if (!uri.empty() && IsBlankString(uri)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_EXCHANGE_SPOOL_URI",
		                    "duckskein_exchange_spool_uri must not be whitespace-only");
	}
	if (uri.empty()) {
		Value mode_val;
		if (TryGetPairedSetting(context, scope, "duckskein_exchange_mode", mode_val) && !mode_val.IsNull() &&
		    ParseExchangeTransportMode(mode_val.ToString()) == ExchangeTransportMode::OBJECT_STORE) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
			                    "duckskein_exchange_spool_uri cannot be cleared while "
			                    "duckskein_exchange_mode = 'object_store'");
		}
	}
}

void ValidateRaceMinRowsSetting(ClientContext &context, SetScope scope, Value &parameter) {
	RejectNullSetting("duckskein_race_min_rows", parameter);
	const uint64_t new_min = parameter.GetValue<uint64_t>();
	Value max_val;
	uint64_t current_max = 50000000ULL;
	if (TryGetPairedSetting(context, scope, "duckskein_race_max_rows", max_val) && !max_val.IsNull()) {
		current_max = max_val.GetValue<uint64_t>();
	}
	if (new_min > current_max) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RACE_BOUNDS",
		                    "duckskein_race_min_rows must be <= duckskein_race_max_rows");
	}
}

void ValidateRaceMaxRowsSetting(ClientContext &context, SetScope scope, Value &parameter) {
	RejectNullSetting("duckskein_race_max_rows", parameter);
	const uint64_t new_max = parameter.GetValue<uint64_t>();
	Value min_val;
	uint64_t current_min = 100000ULL;
	if (TryGetPairedSetting(context, scope, "duckskein_race_min_rows", min_val) && !min_val.IsNull()) {
		current_min = min_val.GetValue<uint64_t>();
	}
	if (new_max < current_min) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RACE_BOUNDS",
		                    "duckskein_race_max_rows must be >= duckskein_race_min_rows");
	}
}

void ValidateTlsPathSetting(ClientContext &context, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_tls_*_path", parameter);
	const string path = parameter.ToString();
	if (!path.empty() && IsBlankString(path)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_TLS_PATH",
		                    "TLS file path setting must not be whitespace-only");
	}
	GetDatabaseState(DatabaseInstance::GetDatabase(context))->GetClusterManager().ClearHealthCache();
}

void ValidateInsecurePlaintextSetting(ClientContext &context, SetScope, Value &parameter) {
	RejectNullSetting("duckskein_insecure_plaintext", parameter);
	GetDatabaseState(DatabaseInstance::GetDatabase(context))->GetClusterManager().ClearHealthCache();
}

void AddGlobalOnlyExtensionOption(DBConfig &config, const Identifier &name, string description, LogicalType type,
                                  const Value &default_value, set_option_callback_t callback) {
	ExtensionOption option(std::move(description), std::move(type), callback, default_value, SetScope::GLOBAL,
	                       /*is_debug_p=*/false, /*is_deprecated_p=*/false);
	option.supports_global = true;
	option.supports_session = false;
	config.AddExtensionOption(name, std::move(option));
}

void RegisterAllSettings(DBConfig &config) {
	// 17 connection-scoped settings (CONNECTION / QUERY_BEGIN, design doc 12 section 9.2).
	config.AddExtensionOption("duckskein_execution", "Execution mode: 'off', 'auto', or 'force'", LogicalType::VARCHAR,
	                          Value("auto"), ValidateExecutionSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_cluster", "Coordinator-local cluster name", LogicalType::VARCHAR, Value(""),
	                          ValidateNonNullVarcharSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_max_query_duration", "Maximum query duration in milliseconds (> 0)",
	                          LogicalType::UBIGINT, Value::UBIGINT(3600000ULL), ValidateMaxQueryDurationSetting,
	                          SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_owner_loss_timeout", "Worker timeout in milliseconds after losing Coordinator heartbeats (>= 3000)",
	    LogicalType::UBIGINT, Value::UBIGINT(10000ULL), ValidateOwnerLossTimeoutSetting, SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_planning_sample_rows", "Maximum planning-time sample rows per source (0 disables sampling)",
	    LogicalType::UBIGINT, Value::UBIGINT(65536ULL), ValidateNonNullUbigintSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_planning_sample_budget_ms",
	                          "Total planning-time sampling time budget in milliseconds", LogicalType::UBIGINT,
	                          Value::UBIGINT(200ULL), ValidateSafeDurationMsSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_partitions_per_worker",
	                          "Partitions per Worker (0 inherits native DuckDB threads count)", LogicalType::UBIGINT,
	                          Value::UBIGINT(0ULL), ValidatePartitionsPerWorkerSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_recursive_cte_mode",
	                          "Distributed recursive CTE mode: 'auto', 'single_owner', or 'rounds'",
	                          LogicalType::VARCHAR, Value("auto"), ValidateRecursiveCteModeSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_recursive_assumed_rounds",
	                          "Assumed recursive CTE rounds for cost modeling [1, 10000]", LogicalType::UBIGINT,
	                          Value::UBIGINT(8ULL), ValidateRecursiveAssumedRoundsSetting, SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_exchange_credit_bytes", "Per-stream Exchange receiver credit budget in bytes [1 MiB, 1 GiB]",
	    LogicalType::UBIGINT, Value::UBIGINT(67108864ULL), ValidateExchangeCreditBytesSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_exchange_mode", "Exchange transport mode: 'direct', 'object_store', or 'auto'",
	                          LogicalType::VARCHAR, Value("direct"), ValidateExchangeModeSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_exchange_spool_uri",
	                          "Object-store prefix URI for object_store/auto Exchange shuffle segments",
	                          LogicalType::VARCHAR, Value(""), ValidateExchangeSpoolUriSetting, SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_race_delay_ms", "Delay in ms before launching speculative cluster race in auto mode (0 disables)",
	    LogicalType::UBIGINT, Value::UBIGINT(1000ULL), ValidateSafeDurationMsSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_race_min_rows",
	                          "Lower estimated row bound for speculative racing in auto mode", LogicalType::UBIGINT,
	                          Value::UBIGINT(100000ULL), ValidateRaceMinRowsSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_race_max_rows",
	                          "Upper estimated row bound for speculative racing in auto mode", LogicalType::UBIGINT,
	                          Value::UBIGINT(50000000ULL), ValidateRaceMaxRowsSetting, SetScope::SESSION);
	config.AddExtensionOption(
	    "duckskein_query_retries", "Maximum automatic pre-first-row retries for pure read-only queries",
	    LogicalType::UBIGINT, Value::UBIGINT(1ULL), ValidateNonNullUbigintSetting, SetScope::SESSION);
	config.AddExtensionOption("duckskein_background_ndv_sketch",
	                          "Enable non-blocking asynchronous background HLL/NDV sketching", LogicalType::BOOLEAN,
	                          Value::BOOLEAN(true), ValidateNonNullBoolSetting, SetScope::SESSION);

	// 6 DatabaseInstance-scoped settings (GLOBAL / WORKER_START, design doc 12 section 9.2).
	// Registered with supports_session = false so SET SESSION cannot bypass instance-level security or worker policy.
	AddGlobalOnlyExtensionOption(config, "duckskein_worker_max_active_queries",
	                             "Worker QueryDriver pool limit (0 inherits native DuckDB threads count)",
	                             LogicalType::UBIGINT, Value::UBIGINT(0ULL), ValidateNonNullUbigintSetting);
	AddGlobalOnlyExtensionOption(config, "duckskein_spool_directory",
	                             "Directory for LOCAL_WORKER materialized inputs and local spool", LogicalType::VARCHAR,
	                             Value(""), ValidateNonNullVarcharSetting);
	AddGlobalOnlyExtensionOption(config, "duckskein_tls_cert_path", "PEM certificate file path for internal mTLS",
	                             LogicalType::VARCHAR, Value(""), ValidateTlsPathSetting);
	AddGlobalOnlyExtensionOption(config, "duckskein_tls_key_path", "PEM private key file path for internal mTLS",
	                             LogicalType::VARCHAR, Value(""), ValidateTlsPathSetting);
	AddGlobalOnlyExtensionOption(config, "duckskein_tls_ca_path", "Trusted CA bundle file path for internal mTLS",
	                             LogicalType::VARCHAR, Value(""), ValidateTlsPathSetting);
	AddGlobalOnlyExtensionOption(config, "duckskein_insecure_plaintext",
	                             "Development-only opt-out permitting plaintext on non-loopback cluster addresses",
	                             LogicalType::BOOLEAN, Value::BOOLEAN(false), ValidateInsecurePlaintextSetting);
}

// Generic single-execution state for CALL procedures.
struct OneShotGlobalState : public GlobalTableFunctionState {
	bool emitted = false;
};

unique_ptr<GlobalTableFunctionState> OneShotInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<OneShotGlobalState>();
}

string RequireNonNullVarcharArg(const Value &val, const char *arg_name) {
	if (val.IsNull()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_ARGUMENT",
		                    string("Argument '") + arg_name + "' must not be NULL");
	}
	return val.ToString();
}

string ResolveInspectionClusterName(const ClientContext &context, const string &explicit_arg) {
	if (!explicit_arg.empty()) {
		return explicit_arg;
	}
	Value session_cluster;
	if (context.TryGetCurrentSetting("duckskein_cluster", session_cluster) && !session_cluster.IsNull()) {
		return session_cluster.ToString();
	}
	return string();
}

// ---------------------------------------------------------------------------
// CALL 1: duckskein_start_worker([endpoint := VARCHAR])
// ---------------------------------------------------------------------------
struct StartWorkerBindData : public TableFunctionData {
	string endpoint;
};

unique_ptr<FunctionData> StartWorkerBind(ClientContext &, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<StartWorkerBindData>();
	if (!input.inputs.empty()) {
		bind_data->endpoint = RequireNonNullVarcharArg(input.inputs[0], "endpoint");
	}
	names = {"worker_state", "endpoint", "active_query_count", "message"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR};
	return std::move(bind_data);
}

void StartWorkerFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	if (!context.transaction.IsAutoCommit()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EXPLICIT_TRANSACTION_FORBIDDEN",
		                    "duckskein_start_worker cannot run inside an explicit user transaction");
	}
	const auto &bind_data = data.bind_data->Cast<StartWorkerBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const auto settings = ReadGlobalWorkerSettings(context);
	const auto status = state->GetClusterManager().StartWorker(bind_data.endpoint, settings);

	output.data[0].Append(Value(WorkerServiceStateToString(status.worker_state)));
	output.data[1].Append(Value(status.endpoint));
	output.data[2].Append(Value::UBIGINT(status.active_query_count));
	output.data[3].Append(Value(status.message));
}

// ---------------------------------------------------------------------------
// CALL 2: duckskein_stop_worker([drain := BOOLEAN], [wait_ms := UBIGINT])
// ---------------------------------------------------------------------------
struct StopWorkerBindData : public TableFunctionData {
	bool drain = true;
	uint64_t wait_ms = 0;
};

unique_ptr<FunctionData> StopWorkerBind(ClientContext &, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<StopWorkerBindData>();
	if (input.inputs.size() >= 1) {
		if (input.inputs[0].IsNull()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_ARGUMENT",
			                    "Argument 'drain' must not be NULL");
		}
		bind_data->drain = input.inputs[0].GetValue<bool>();
	}
	if (input.inputs.size() >= 2) {
		if (input.inputs[1].IsNull()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_ARGUMENT",
			                    "Argument 'wait_ms' must not be NULL");
		}
		bind_data->wait_ms = input.inputs[1].GetValue<uint64_t>();
	}
	names = {"worker_state", "endpoint", "active_query_count", "message"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR};
	return std::move(bind_data);
}

void StopWorkerFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	if (!context.transaction.IsAutoCommit()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EXPLICIT_TRANSACTION_FORBIDDEN",
		                    "duckskein_stop_worker cannot run inside an explicit user transaction");
	}
	const auto &bind_data = data.bind_data->Cast<StopWorkerBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const auto status = state->GetClusterManager().StopWorker(bind_data.drain, bind_data.wait_ms);

	output.data[0].Append(Value(WorkerServiceStateToString(status.worker_state)));
	output.data[1].Append(Value(status.endpoint));
	output.data[2].Append(Value::UBIGINT(status.active_query_count));
	output.data[3].Append(Value(status.message));
}

// ---------------------------------------------------------------------------
// CALLs 3..6: Cluster mutations (create_cluster, add_worker, remove_worker, drop_cluster)
// ---------------------------------------------------------------------------
struct ClusterNameBindData : public TableFunctionData {
	string name;
};

struct ClusterWorkerBindData : public TableFunctionData {
	string name;
	string endpoint;
};

void EmitMutationRow(const ClusterMutationResult &res, DataChunk &output) {
	output.data[0].Append(Value(res.cluster_name));
	output.data[1].Append(res.endpoint.empty() ? Value(LogicalType::VARCHAR) : Value(res.endpoint));
	output.data[2].Append(Value::UBIGINT(res.worker_count));
	output.data[3].Append(Value(res.operation));
}

unique_ptr<FunctionData> ClusterNameBind(ClientContext &, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<ClusterNameBindData>();
	bind_data->name = RequireNonNullVarcharArg(input.inputs[0], "name");
	names = {"cluster_name", "endpoint", "worker_count", "operation"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR};
	return std::move(bind_data);
}

unique_ptr<FunctionData> ClusterWorkerBind(ClientContext &, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<ClusterWorkerBindData>();
	bind_data->name = RequireNonNullVarcharArg(input.inputs[0], "name");
	bind_data->endpoint = RequireNonNullVarcharArg(input.inputs[1], "endpoint");
	names = {"cluster_name", "endpoint", "worker_count", "operation"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR};
	return std::move(bind_data);
}

void CreateClusterFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	const auto &bind_data = data.bind_data->Cast<ClusterNameBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const auto settings = ReadGlobalWorkerSettings(context);
	const bool in_explicit_tx = !context.transaction.IsAutoCommit();
	const auto res = state->GetClusterManager().CreateCluster(bind_data.name, settings, in_explicit_tx);
	EmitMutationRow(res, output);
}

void AddWorkerFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	const auto &bind_data = data.bind_data->Cast<ClusterWorkerBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const auto settings = ReadGlobalWorkerSettings(context);
	const bool in_explicit_tx = !context.transaction.IsAutoCommit();
	const auto res = state->GetClusterManager().AddWorker(bind_data.name, bind_data.endpoint, settings, in_explicit_tx);
	EmitMutationRow(res, output);
}

void RemoveWorkerFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	const auto &bind_data = data.bind_data->Cast<ClusterWorkerBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const bool in_explicit_tx = !context.transaction.IsAutoCommit();
	const auto res = state->GetClusterManager().RemoveWorker(bind_data.name, bind_data.endpoint, in_explicit_tx);
	EmitMutationRow(res, output);
}

void DropClusterFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	const auto &bind_data = data.bind_data->Cast<ClusterNameBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const bool in_explicit_tx = !context.transaction.IsAutoCommit();
	const auto res = state->GetClusterManager().DropCluster(bind_data.name, in_explicit_tx);
	EmitMutationRow(res, output);
}

// ---------------------------------------------------------------------------
// CALL 7: duckskein_cancel_query(query_id VARCHAR)
// ---------------------------------------------------------------------------
struct SingleIdBindData : public TableFunctionData {
	string id;
};

unique_ptr<FunctionData> CancelQueryBind(ClientContext &, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<SingleIdBindData>();
	bind_data->id = RequireNonNullVarcharArg(input.inputs[0], "query_id");
	names = {"query_id", "cancelled", "message"};
	return_types = {LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::VARCHAR};
	return std::move(bind_data);
}

void CancelQueryFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<OneShotGlobalState>();
	if (gstate.emitted) {
		return;
	}
	gstate.emitted = true;
	const auto &bind_data = data.bind_data->Cast<SingleIdBindData>();
	auto state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const bool cancelled = state->CancelQuery(bind_data.id);

	output.data[0].Append(Value(bind_data.id));
	output.data[1].Append(Value::BOOLEAN(cancelled));
	output.data[2].Append(Value(cancelled ? ("Cancellation requested for query '" + bind_data.id + "'")
	                                      : ("Query '" + bind_data.id + "' is already cancelling")));
}

// ---------------------------------------------------------------------------
// Table Function 1: duckskein_clusters()
// ---------------------------------------------------------------------------
struct ClustersGlobalState : public GlobalTableFunctionState {
	vector<ClusterSummaryRow> rows;
	idx_t offset = 0;
};

unique_ptr<FunctionData> ClustersBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &return_types,
                                      vector<Identifier> &names) {
	names = {"name", "worker_count", "local_endpoint"};
	return_types = {LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR};
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> ClustersInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<ClustersGlobalState>();
	auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	state->rows = db_state->GetClusterManager().ListClusters();
	return std::move(state);
}

void ClustersFunc(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<ClustersGlobalState>();
	idx_t count = 0;
	while (gstate.offset < gstate.rows.size() && count < STANDARD_VECTOR_SIZE) {
		const auto &row = gstate.rows[gstate.offset++];
		output.data[0].Append(Value(row.name));
		output.data[1].Append(Value::UBIGINT(row.worker_count));
		output.data[2].Append(Value(row.local_endpoint));
		count++;
	}
}

// ---------------------------------------------------------------------------
// Table Function 2: duckskein_workers([name VARCHAR])
// ---------------------------------------------------------------------------
struct OptionalClusterNameBindData : public TableFunctionData {
	string cluster_name;
};

struct WorkersGlobalState : public GlobalTableFunctionState {
	vector<WorkerStatusRow> rows;
	idx_t offset = 0;
};

unique_ptr<FunctionData> WorkersBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                                     vector<Identifier> &names) {
	auto bind_data = make_uniq<OptionalClusterNameBindData>();
	if (!input.inputs.empty()) {
		bind_data->cluster_name = RequireNonNullVarcharArg(input.inputs[0], "name");
	}
	names = {"cluster_name",         "endpoint",          "is_local", "status", "reason", "checked_at",
	         "execution_profile_id", "active_query_count"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR,   LogicalType::BOOLEAN, LogicalType::VARCHAR,
	                LogicalType::VARCHAR, LogicalType::TIMESTAMP, LogicalType::VARCHAR, LogicalType::UBIGINT};
	return std::move(bind_data);
}

unique_ptr<GlobalTableFunctionState> WorkersInit(ClientContext &context, TableFunctionInitInput &input) {
	auto gstate = make_uniq<WorkersGlobalState>();
	const auto &bind_data = input.bind_data->Cast<OptionalClusterNameBindData>();
	auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const auto settings = ReadGlobalWorkerSettings(context);
	const string cluster_name = ResolveInspectionClusterName(context, bind_data.cluster_name);
	gstate->rows = db_state->GetClusterManager().ListWorkers(cluster_name, settings, /*probe_if_missing=*/true);
	return std::move(gstate);
}

void WorkersFunc(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<WorkersGlobalState>();
	idx_t count = 0;
	while (gstate.offset < gstate.rows.size() && count < STANDARD_VECTOR_SIZE) {
		const auto &row = gstate.rows[gstate.offset++];
		output.data[0].Append(Value(row.cluster_name));
		output.data[1].Append(Value(row.endpoint));
		output.data[2].Append(Value::BOOLEAN(row.is_local));
		output.data[3].Append(Value(WorkerAvailabilityToString(row.status)));
		output.data[4].Append(Value(row.reason));
		output.data[5].Append(row.has_checked_at ? Value::TIMESTAMP(row.checked_at) : Value(LogicalType::TIMESTAMP));
		output.data[6].Append(row.execution_profile_id.empty() ? Value(LogicalType::VARCHAR)
		                                                       : Value(row.execution_profile_id));
		output.data[7].Append(row.has_active_query_count ? Value::UBIGINT(row.active_query_count)
		                                                 : Value(LogicalType::UBIGINT));
		count++;
	}
}

// ---------------------------------------------------------------------------
// Table Function 3: duckskein_cluster_check([name VARCHAR])
// ---------------------------------------------------------------------------
struct ClusterCheckGlobalState : public GlobalTableFunctionState {
	vector<ClusterCheckRow> rows;
	idx_t offset = 0;
};

unique_ptr<FunctionData> ClusterCheckBind(ClientContext &, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<OptionalClusterNameBindData>();
	if (!input.inputs.empty()) {
		bind_data->cluster_name = RequireNonNullVarcharArg(input.inputs[0], "name");
	}
	names = {"worker_id", "endpoint",       "status", "protocol_version", "core_build_id", "tls_mode",
	         "rtt_ms",    "catalog_parity", "detail"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                LogicalType::DOUBLE,  LogicalType::BOOLEAN, LogicalType::VARCHAR};
	return std::move(bind_data);
}

unique_ptr<GlobalTableFunctionState> ClusterCheckInit(ClientContext &context, TableFunctionInitInput &input) {
	auto gstate = make_uniq<ClusterCheckGlobalState>();
	const auto &bind_data = input.bind_data->Cast<OptionalClusterNameBindData>();
	auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	const auto settings = ReadGlobalWorkerSettings(context);
	const string cluster_name = ResolveInspectionClusterName(context, bind_data.cluster_name);
	gstate->rows = db_state->GetClusterManager().RunClusterCheck(cluster_name, settings);
	return std::move(gstate);
}

void ClusterCheckFunc(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<ClusterCheckGlobalState>();
	idx_t count = 0;
	while (gstate.offset < gstate.rows.size() && count < STANDARD_VECTOR_SIZE) {
		const auto &row = gstate.rows[gstate.offset++];
		output.data[0].Append(Value(row.worker_id));
		output.data[1].Append(Value(row.endpoint));
		output.data[2].Append(Value(row.status));
		output.data[3].Append(Value(row.protocol_version));
		output.data[4].Append(Value(row.core_build_id));
		output.data[5].Append(Value(row.tls_mode));
		output.data[6].Append(Value::DOUBLE(row.rtt_ms));
		output.data[7].Append(Value::BOOLEAN(row.catalog_parity));
		output.data[8].Append(Value(row.detail));
		count++;
	}
}

// ---------------------------------------------------------------------------
// Table Function 4: duckskein_queries()
// ---------------------------------------------------------------------------
struct QueriesGlobalState : public GlobalTableFunctionState {
	vector<QueryRegistryEntry> rows;
	idx_t offset = 0;
};

unique_ptr<FunctionData> QueriesBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &return_types,
                                     vector<Identifier> &names) {
	names = {"query_id", "role",       "connection_id", "decision",        "cluster_name", "worker_positions",
	         "state",    "started_at", "deadline",      "bytes_exchanged", "tasks_live",   "primary_error"};
	return_types = {LogicalType::VARCHAR,   LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR,
	                LogicalType::VARCHAR,   LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::TIMESTAMP,
	                LogicalType::TIMESTAMP, LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::VARCHAR};
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> QueriesInit(ClientContext &context, TableFunctionInitInput &) {
	auto gstate = make_uniq<QueriesGlobalState>();
	auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	gstate->rows = db_state->ListQueries();
	return std::move(gstate);
}

void QueriesFunc(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<QueriesGlobalState>();
	idx_t count = 0;
	while (gstate.offset < gstate.rows.size() && count < STANDARD_VECTOR_SIZE) {
		const auto &row = gstate.rows[gstate.offset++];
		output.data[0].Append(Value(row.query_id));
		output.data[1].Append(Value(row.role));
		output.data[2].Append(row.has_connection_id ? Value::UBIGINT(row.connection_id) : Value(LogicalType::UBIGINT));
		output.data[3].Append(Value(row.decision));
		output.data[4].Append(row.cluster_name.empty() ? Value(LogicalType::VARCHAR) : Value(row.cluster_name));
		output.data[5].Append(Value(row.worker_positions));
		output.data[6].Append(Value(row.state));
		output.data[7].Append(Value::TIMESTAMP(row.started_at));
		output.data[8].Append(Value::TIMESTAMP(row.deadline));
		output.data[9].Append(Value::UBIGINT(row.bytes_exchanged));
		output.data[10].Append(Value::UBIGINT(row.tasks_live));
		output.data[11].Append(row.primary_error.empty() ? Value(LogicalType::VARCHAR) : Value(row.primary_error));
		count++;
	}
}

// ---------------------------------------------------------------------------
// Table Functions 5 & 6: duckskein_last_write_outcome(), duckskein_resolve_write(id)
// ---------------------------------------------------------------------------
struct WriteOutcomeGlobalState : public GlobalTableFunctionState {
	vector<WriteOutcomeRow> rows;
	idx_t offset = 0;
};

WriteOutcomeRow ProjectWriteOutcomeRecord(const WriteOutcomeRecord &rec) {
	WriteOutcomeRow row;
	row.write_request_id = rec.write_request_id;
	row.target = rec.target;
	row.outcome = WriteOutcomeStateToString(rec.outcome);
	row.terminal = rec.terminal;
	row.safe_error_message = rec.safe_error_message;
	return row;
}

bool TryParseWriteOutcomeState(const string &outcome_text, WriteOutcomeState &out_state) {
	if (outcome_text == "COMMITTED") {
		out_state = WriteOutcomeState::COMMITTED;
		return true;
	}
	if (outcome_text == "NOT_COMMITTED") {
		out_state = WriteOutcomeState::NOT_COMMITTED;
		return true;
	}
	if (outcome_text == "UNKNOWN") {
		out_state = WriteOutcomeState::UNKNOWN;
		return true;
	}
	if (outcome_text == "NATIVE_LOCAL_COMMIT") {
		out_state = WriteOutcomeState::NATIVE_LOCAL_COMMIT;
		return true;
	}
	return false;
}

void EmitWriteOutcomeSchema(vector<LogicalType> &return_types, vector<Identifier> &names) {
	names = {"write_request_id", "target", "outcome", "terminal", "safe_error_message"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN,
	                LogicalType::VARCHAR};
}

void EmitWriteOutcomeRows(TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<WriteOutcomeGlobalState>();
	idx_t count = 0;
	while (gstate.offset < gstate.rows.size() && count < STANDARD_VECTOR_SIZE) {
		const auto &row = gstate.rows[gstate.offset++];
		output.data[0].Append(Value(row.write_request_id));
		output.data[1].Append(Value(row.target));
		output.data[2].Append(Value(row.outcome));
		output.data[3].Append(Value::BOOLEAN(row.terminal));
		output.data[4].Append(row.safe_error_message.empty() ? Value(LogicalType::VARCHAR)
		                                                     : Value(row.safe_error_message));
		count++;
	}
}

unique_ptr<FunctionData> LastWriteOutcomeBind(ClientContext &, TableFunctionBindInput &,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	EmitWriteOutcomeSchema(return_types, names);
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> LastWriteOutcomeInit(ClientContext &context, TableFunctionInitInput &) {
	auto gstate = make_uniq<WriteOutcomeGlobalState>();
	auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	WriteOutcomeRow rec;
	if (db_state->GetLastWriteOutcome(context, rec)) {
		gstate->rows.push_back(std::move(rec));
	}
	return std::move(gstate);
}

void LastWriteOutcomeFunc(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	EmitWriteOutcomeRows(data, output);
}

unique_ptr<FunctionData> ResolveWriteBind(ClientContext &, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<SingleIdBindData>();
	bind_data->id = RequireNonNullVarcharArg(input.inputs[0], "write_request_id");
	EmitWriteOutcomeSchema(return_types, names);
	return std::move(bind_data);
}

unique_ptr<GlobalTableFunctionState> ResolveWriteInit(ClientContext &context, TableFunctionInitInput &input) {
	auto gstate = make_uniq<WriteOutcomeGlobalState>();
	const auto &bind_data = input.bind_data->Cast<SingleIdBindData>();
	auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
	auto resolved = db_state->ResolveWrite(bind_data.id);
	if (resolved.terminal) {
		db_state->RefreshConnectionLastWriteOutcome(context, resolved);
	}
	gstate->rows.push_back(std::move(resolved));
	return std::move(gstate);
}

void ResolveWriteFunc(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	EmitWriteOutcomeRows(data, output);
}

void RegisterAllFunctions(ExtensionLoader &loader) {
	// 7 CALL procedures.
	{
		TableFunction fn(Identifier("duckskein_start_worker"), {}, StartWorkerFunc, StartWorkerBind, OneShotInit);
		fn.GetSignature().AddParameter("endpoint", LogicalType::VARCHAR, Value(""));
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_stop_worker"), {}, StopWorkerFunc, StopWorkerBind, OneShotInit);
		fn.GetSignature()
		    .AddParameter("drain", LogicalType::BOOLEAN, Value::BOOLEAN(true))
		    .AddParameter("wait_ms", LogicalType::UBIGINT, Value::UBIGINT(0));
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_create_cluster"), {}, CreateClusterFunc, ClusterNameBind, OneShotInit);
		fn.GetSignature().AddParameter("name", LogicalType::VARCHAR);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_add_worker"), {}, AddWorkerFunc, ClusterWorkerBind, OneShotInit);
		fn.GetSignature().AddParameter("name", LogicalType::VARCHAR).AddParameter("endpoint", LogicalType::VARCHAR);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_remove_worker"), {}, RemoveWorkerFunc, ClusterWorkerBind, OneShotInit);
		fn.GetSignature().AddParameter("name", LogicalType::VARCHAR).AddParameter("endpoint", LogicalType::VARCHAR);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_drop_cluster"), {}, DropClusterFunc, ClusterNameBind, OneShotInit);
		fn.GetSignature().AddParameter("name", LogicalType::VARCHAR);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_cancel_query"), {}, CancelQueryFunc, CancelQueryBind, OneShotInit);
		fn.GetSignature().AddParameter("query_id", LogicalType::VARCHAR);
		loader.RegisterFunction(std::move(fn));
	}

	// 6 read-only observation table functions.
	{
		TableFunction fn(Identifier("duckskein_clusters"), {}, ClustersFunc, ClustersBind, ClustersInit);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_workers"), {}, WorkersFunc, WorkersBind, WorkersInit);
		fn.GetSignature().AddParameter("name", LogicalType::VARCHAR, Value(""));
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_cluster_check"), {}, ClusterCheckFunc, ClusterCheckBind,
		                 ClusterCheckInit);
		fn.GetSignature().AddParameter("name", LogicalType::VARCHAR, Value(""));
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_queries"), {}, QueriesFunc, QueriesBind, QueriesInit);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_last_write_outcome"), {}, LastWriteOutcomeFunc, LastWriteOutcomeBind,
		                 LastWriteOutcomeInit);
		loader.RegisterFunction(std::move(fn));
	}
	{
		TableFunction fn(Identifier("duckskein_resolve_write"), {}, ResolveWriteFunc, ResolveWriteBind,
		                 ResolveWriteInit);
		fn.GetSignature().AddParameter("write_request_id", LogicalType::VARCHAR);
		loader.RegisterFunction(std::move(fn));
	}
}

} // namespace

DuckSkeinDatabaseState::DuckSkeinDatabaseState(shared_ptr<WriteCoordinator> write_coordinator_p)
    : write_coordinator(std::move(write_coordinator_p)) {
}

void DuckSkeinDatabaseState::RegisterQuery(QueryRegistryEntry entry) {
	if (entry.query_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_QUERY_ID",
		                    "Query ID must not be empty when registering an active query");
	}
	lock_guard<mutex> guard(queries_lock);
	if (active_queries.find(entry.query_id) != active_queries.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_QUERY_ID",
		                    "Query '" + entry.query_id + "' is already registered on this DatabaseInstance");
	}
	const string key = entry.query_id;
	active_queries.emplace(key, std::move(entry));
}

void DuckSkeinDatabaseState::UpdateQuery(const string &query_id, uint64_t bytes_exchanged, uint64_t tasks_live,
                                         const string &state, const string &primary_error) {
	lock_guard<mutex> guard(queries_lock);
	auto it = active_queries.find(query_id);
	if (it == active_queries.end()) {
		return;
	}
	it->second.bytes_exchanged = bytes_exchanged;
	it->second.tasks_live = tasks_live;
	it->second.state = state;
	if (state == "FINISHED" || state == "FAILED") {
		it->second.cancel_callback = nullptr;
	}
	if (!primary_error.empty()) {
		it->second.primary_error = primary_error;
	}
}

void DuckSkeinDatabaseState::UnregisterQuery(const string &query_id) {
	lock_guard<mutex> guard(queries_lock);
	active_queries.erase(query_id);
}

vector<QueryRegistryEntry> DuckSkeinDatabaseState::ListQueries() const {
	lock_guard<mutex> guard(queries_lock);
	vector<QueryRegistryEntry> rows;
	rows.reserve(active_queries.size());
	for (const auto &entry : active_queries) {
		QueryRegistryEntry copy = entry.second;
		copy.cancel_callback = nullptr;
		rows.push_back(std::move(copy));
	}
	std::sort(rows.begin(), rows.end(),
	          [](const QueryRegistryEntry &a, const QueryRegistryEntry &b) { return a.query_id < b.query_id; });
	return rows;
}

bool DuckSkeinDatabaseState::CancelQuery(const string &query_id) {
	if (query_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_QUERY_ID",
		                    "duckskein_cancel_query requires a non-empty query_id");
	}
	std::function<void()> callback;
	{
		lock_guard<mutex> guard(queries_lock);
		auto it = active_queries.find(query_id);
		if (it == active_queries.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "QUERY_NOT_FOUND",
			                    "Query '" + query_id + "' is unknown or has already finished on this DatabaseInstance");
		}
		if (it->second.state == "FINISHED" || it->second.state == "FAILED") {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "QUERY_ALREADY_FINISHED",
			                    "Query '" + query_id + "' has already finished on this DatabaseInstance");
		}
		if (it->second.state == "CANCELLING") {
			return false;
		}
		it->second.state = "CANCELLING";
		callback = std::move(it->second.cancel_callback);
		it->second.cancel_callback = nullptr;
	}
	if (callback) {
		callback();
	}
	return true;
}

void DuckSkeinDatabaseState::StoreWriteOutcomeLocked(const WriteOutcomeRow &record) {
	auto it = write_outcomes.find(record.write_request_id);
	if (it != write_outcomes.end()) {
		if (it->second.terminal && !record.terminal) {
			return;
		}
		it->second = record;
		return;
	}
	write_outcomes.emplace(record.write_request_id, record);
	write_outcome_order.push_back(record.write_request_id);
	while (write_outcomes.size() > MAX_WRITE_OUTCOMES && !write_outcome_order.empty()) {
		const string oldest = std::move(write_outcome_order.front());
		write_outcome_order.pop_front();
		write_outcomes.erase(oldest);
	}
}

void DuckSkeinDatabaseState::RecordWriteOutcome(ClientContext &context, WriteOutcomeRow record) {
	if (record.write_request_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WRITE_REQUEST_ID",
		                    "write_request_id must not be empty");
	}
	record.safe_error_message = WriteCoordinator::SanitizeErrorMessage(record.safe_error_message);

	{
		lock_guard<mutex> guard(writes_lock);
		auto it = write_outcomes.find(record.write_request_id);
		if (it != write_outcomes.end() && it->second.terminal && !record.terminal) {
			// Enforce terminal monotonicity: refuse to regress a terminal COMMITTED/NOT_COMMITTED outcome.
			return;
		}
		StoreWriteOutcomeLocked(record);
	}

	auto wc = WriteCoordinator::Get(context);
	uint64_t seq = 0;

	// Mirror canonical outcomes into WriteCoordinator so Core Seam #13 and SQL table functions share one timeline.
	WriteOutcomeState parsed_state = WriteOutcomeState::UNKNOWN;
	if (TryParseWriteOutcomeState(record.outcome, parsed_state)) {
		WriteOutcomeRecord wc_rec;
		wc_rec.write_request_id = record.write_request_id;
		wc_rec.target = record.target;
		wc_rec.outcome = parsed_state;
		wc_rec.terminal = record.terminal;
		wc_rec.safe_error_message = record.safe_error_message;
		wc->RecordWriteOutcome(context.GetConnectionId(), wc_rec, &seq);
	} else {
		seq = wc->AllocateOutcomeSequence();
	}

	auto conn_state =
	    context.registered_state->GetOrCreate<DuckSkeinConnectionState>(DuckSkeinConnectionState::STATE_KEY);
	conn_state->has_last_write_outcome = true;
	conn_state->last_write_seq = seq;
	conn_state->last_write_outcome = std::move(record);
}

bool DuckSkeinDatabaseState::GetLastWriteOutcome(ClientContext &context, WriteOutcomeRow &out) const {
	WriteOutcomeRecord wc_rec;
	uint64_t wc_seq = 0;
	const bool has_wc =
	    WriteCoordinator::Get(context)->GetLastWriteOutcomeWithSeq(context.GetConnectionId(), wc_rec, wc_seq);

	auto conn_state = context.registered_state->Get<DuckSkeinConnectionState>(DuckSkeinConnectionState::STATE_KEY);
	const bool has_conn = (conn_state && conn_state->has_last_write_outcome);

	bool found = false;
	if (has_wc && (!has_conn || wc_seq >= conn_state->last_write_seq)) {
		out = ProjectWriteOutcomeRecord(wc_rec);
		found = true;
	} else if (has_conn) {
		out = conn_state->last_write_outcome;
		found = true;
	}
	if (!found) {
		return false;
	}
	if (!out.terminal && !out.write_request_id.empty()) {
		lock_guard<mutex> guard(writes_lock);
		auto it = write_outcomes.find(out.write_request_id);
		if (it != write_outcomes.end() && it->second.terminal) {
			out = it->second;
		}
	}
	return true;
}

void DuckSkeinDatabaseState::RefreshConnectionLastWriteOutcome(ClientContext &context,
                                                               const WriteOutcomeRow &resolved) {
	if (!resolved.terminal || resolved.write_request_id.empty()) {
		return;
	}
	WriteOutcomeRow current;
	if (!GetLastWriteOutcome(context, current) || current.write_request_id != resolved.write_request_id) {
		return;
	}
	auto wc = WriteCoordinator::Get(context);
	uint64_t seq = 0;
	WriteOutcomeState parsed_state = WriteOutcomeState::UNKNOWN;
	if (TryParseWriteOutcomeState(resolved.outcome, parsed_state)) {
		WriteOutcomeRecord wc_rec;
		wc_rec.write_request_id = resolved.write_request_id;
		wc_rec.target = resolved.target;
		wc_rec.outcome = parsed_state;
		wc_rec.terminal = resolved.terminal;
		wc_rec.safe_error_message = resolved.safe_error_message;
		wc->RecordWriteOutcome(context.GetConnectionId(), wc_rec, &seq);
	} else {
		seq = wc->AllocateOutcomeSequence();
	}
	auto conn_state =
	    context.registered_state->GetOrCreate<DuckSkeinConnectionState>(DuckSkeinConnectionState::STATE_KEY);
	conn_state->has_last_write_outcome = true;
	conn_state->last_write_seq = seq;
	conn_state->last_write_outcome = resolved;
}

void DuckSkeinDatabaseState::SetWriteResolver(write_resolver_fn_t resolver) {
	lock_guard<mutex> guard(writes_lock);
	write_resolver = std::move(resolver);
}

WriteOutcomeRow DuckSkeinDatabaseState::ResolveWrite(const string &write_request_id) {
	if (write_request_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WRITE_REQUEST_ID",
		                    "duckskein_resolve_write requires a non-empty write_request_id");
	}
	write_resolver_fn_t resolver_copy;
	shared_ptr<WriteCoordinator> wc_copy;
	{
		lock_guard<mutex> guard(writes_lock);
		// Check cached terminal outcomes first so a terminal COMMITTED/NOT_COMMITTED can never regress to UNKNOWN.
		auto it = write_outcomes.find(write_request_id);
		if (it != write_outcomes.end() && it->second.terminal) {
			return it->second;
		}
		resolver_copy = write_resolver;
		wc_copy = write_coordinator;
	}
	if (resolver_copy) {
		WriteOutcomeRow resolved;
		if (resolver_copy(write_request_id, resolved)) {
			if (resolved.write_request_id.empty()) {
				resolved.write_request_id = write_request_id;
			}
			resolved.safe_error_message = WriteCoordinator::SanitizeErrorMessage(resolved.safe_error_message);
			if (resolved.terminal) {
				lock_guard<mutex> guard(writes_lock);
				auto it = write_outcomes.find(write_request_id);
				if (it != write_outcomes.end() && it->second.terminal) {
					return it->second;
				}
				StoreWriteOutcomeLocked(resolved);
			}
			return resolved;
		}
	}
	if (wc_copy) {
		try {
			auto wc_resolved = wc_copy->ResolveWrite(write_request_id);
			WriteOutcomeRow row = ProjectWriteOutcomeRecord(wc_resolved);
			if (row.terminal) {
				lock_guard<mutex> guard(writes_lock);
				auto it = write_outcomes.find(write_request_id);
				if (it != write_outcomes.end() && it->second.terminal) {
					return it->second;
				}
				StoreWriteOutcomeLocked(row);
			}
			return row;
		} catch (const InvalidInputException &ex) {
			if (string(ex.what()).find("[WRITE_RESOLVER_NOT_FOUND]") == string::npos) {
				throw;
			}
		}
	}
	{
		lock_guard<mutex> guard(writes_lock);
		auto it = write_outcomes.find(write_request_id);
		if (it != write_outcomes.end()) {
			return it->second;
		}
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITE_RESOLVER_NOT_FOUND",
	                    "No write outcome or Provider resolver found for write_request_id '" + write_request_id + "'");
}

void DuckSkeinDatabaseState::SetExplainSnapshotHook(explain_snapshot_enrich_fn_t hook) {
	lock_guard<mutex> guard(explain_hook_lock);
	explain_snapshot_hook = std::move(hook);
}

void DuckSkeinDatabaseState::InvokeExplainSnapshotHook(ClientContext &context, const PhysicalPlanFinalizedInfo &info,
                                                       DuckSkeinExplainSnapshot &snap) const {
	explain_snapshot_enrich_fn_t hook_copy;
	{
		lock_guard<mutex> guard(explain_hook_lock);
		hook_copy = explain_snapshot_hook;
	}
	if (hook_copy) {
		hook_copy(context, info, snap);
	}
}

shared_ptr<DuckSkeinDatabaseState> GetDatabaseState(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<DuckSkeinDatabaseState>(DuckSkeinDatabaseState::CACHE_KEY,
	                                                               WriteCoordinator::Get(db));
}

FrozenQuerySettings ReadFrozenQuerySettings(const ClientContext &context) {
	FrozenQuerySettings settings;
	Value val;
	if (context.TryGetCurrentSetting("duckskein_execution", val) && !val.IsNull()) {
		settings.execution = ParseExecutionMode(val.ToString());
	}
	if (context.TryGetCurrentSetting("duckskein_cluster", val) && !val.IsNull()) {
		settings.cluster = val.ToString();
	}
	if (context.TryGetCurrentSetting("duckskein_max_query_duration", val) && !val.IsNull()) {
		settings.max_query_duration_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_owner_loss_timeout", val) && !val.IsNull()) {
		settings.owner_loss_timeout_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_planning_sample_rows", val) && !val.IsNull()) {
		settings.planning_sample_rows = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_planning_sample_budget_ms", val) && !val.IsNull()) {
		settings.planning_sample_budget_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_partitions_per_worker", val) && !val.IsNull()) {
		settings.partitions_per_worker = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_recursive_cte_mode", val) && !val.IsNull()) {
		settings.recursive_cte_mode = ParseRecursiveCTEMode(val.ToString());
	}
	if (context.TryGetCurrentSetting("duckskein_recursive_assumed_rounds", val) && !val.IsNull()) {
		settings.recursive_assumed_rounds = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_exchange_credit_bytes", val) && !val.IsNull()) {
		settings.exchange_credit_bytes = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_exchange_mode", val) && !val.IsNull()) {
		settings.exchange_mode = ParseExchangeTransportMode(val.ToString());
	}
	if (context.TryGetCurrentSetting("duckskein_exchange_spool_uri", val) && !val.IsNull()) {
		settings.exchange_spool_uri = val.ToString();
	}
	if (context.TryGetCurrentSetting("duckskein_race_delay_ms", val) && !val.IsNull()) {
		settings.race_delay_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_race_min_rows", val) && !val.IsNull()) {
		settings.race_min_rows = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_race_max_rows", val) && !val.IsNull()) {
		settings.race_max_rows = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_query_retries", val) && !val.IsNull()) {
		settings.query_retries = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_background_ndv_sketch", val) && !val.IsNull()) {
		settings.background_ndv_sketch = val.GetValue<bool>();
	}
	return settings;
}

GlobalWorkerSettings ReadGlobalWorkerSettings(const ClientContext &context) {
	// Read strictly from DatabaseInstance global settings (never session overrides).
	const auto &db = DatabaseInstance::GetDatabase(context);
	GlobalWorkerSettings settings;
	Value val;
	if (db.TryGetCurrentSetting("duckskein_worker_max_active_queries", val) && !val.IsNull()) {
		settings.worker_max_active_queries = val.GetValue<uint64_t>();
	}
	if (db.TryGetCurrentSetting("duckskein_spool_directory", val) && !val.IsNull()) {
		settings.spool_directory = val.ToString();
	}
	if (db.TryGetCurrentSetting("duckskein_tls_cert_path", val) && !val.IsNull()) {
		settings.tls_cert_path = val.ToString();
	}
	if (db.TryGetCurrentSetting("duckskein_tls_key_path", val) && !val.IsNull()) {
		settings.tls_key_path = val.ToString();
	}
	if (db.TryGetCurrentSetting("duckskein_tls_ca_path", val) && !val.IsNull()) {
		settings.tls_ca_path = val.ToString();
	}
	if (db.TryGetCurrentSetting("duckskein_insecure_plaintext", val) && !val.IsNull()) {
		settings.insecure_plaintext = val.GetValue<bool>();
	}
	return settings;
}

void RegisterDuckSkeinInterface(ExtensionLoader &loader) {
	auto &db = loader.GetDatabaseInstance();
	auto state = GetDatabaseState(db);
	if (!state->MarkInterfaceRegistered()) {
		return;
	}

	RegisterAllSettings(db.config);
	RegisterAllFunctions(loader);

	RegisterExplainRenderers(
	    db.config, [](ClientContext &context, const PhysicalPlanFinalizedInfo &info, DuckSkeinExplainSnapshot &snap) {
		    auto db_state = GetDatabaseState(DatabaseInstance::GetDatabase(context));
		    const auto frozen = ReadFrozenQuerySettings(context);
		    if (frozen.execution != ExecutionMode::OFF && snap.decision == "LOCAL" &&
		        snap.decision_reason == "COST_WINNER") {
			    // Single-lock atomic snapshot avoids ListClusters -> ListWorkers TOCTOU and DropCluster races (M2-21).
			    const auto cluster_snap = db_state->GetClusterManager().SnapshotClusterForExplain(
			        frozen.cluster, ReadGlobalWorkerSettings(context));
			    if (!cluster_snap.has_any_clusters && frozen.cluster.empty()) {
				    snap.decision_reason = "NO_CLUSTER_CONFIGURED";
			    } else if (!snap.has_cluster && cluster_snap.resolved_cluster) {
				    snap.has_cluster = true;
				    snap.cluster.name = cluster_snap.summary.name;
				    snap.cluster.configured_worker_count = cluster_snap.summary.worker_count;
				    snap.cluster.available_worker_count = 0;
				    for (const auto &w : cluster_snap.workers) {
					    if (w.status == WorkerAvailability::AVAILABLE) {
						    snap.cluster.available_worker_count++;
					    } else {
						    snap.cluster.excluded_workers.push_back(w.endpoint + ":" + w.reason);
					    }
				    }
			    }
		    }
		    db_state->InvokeExplainSnapshotHook(context, info, snap);
	    });
}

} // namespace duckskein
} // namespace duckdb
