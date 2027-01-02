#include "duckskein/interface/sql_functions.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/cluster/cluster_config.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/execution/running_queries.hpp"
#include "duckskein/planning/statement_placement.hpp"

namespace duckdb {
namespace duckskein {

namespace {

using row_list_t = vector<vector<Value>>;

// A table function that computes all of its rows when a statement starts to read it.
struct RowFunction : public TableFunctionInfo {
	using get_rows_t = row_list_t (*)(ClientContext &context, const vector<Value> &arguments);

	RowFunction(vector<Identifier> names_p, vector<LogicalType> types_p, get_rows_t get_rows_p)
	    : names(std::move(names_p)), types(std::move(types_p)), get_rows(get_rows_p) {
	}

	const vector<Identifier> names;
	const vector<LogicalType> types;
	const get_rows_t get_rows;
};

struct RowFunctionData : public TableFunctionData {
	RowFunction::get_rows_t get_rows = nullptr;
	vector<Value> arguments;
};

struct RowFunctionState : public GlobalTableFunctionState {
	row_list_t rows;
	idx_t next = 0;
};

unique_ptr<FunctionData> BindRows(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                  vector<Identifier> &names) {
	const auto &function = input.info->Cast<RowFunction>();
	for (const auto &argument : input.inputs) {
		if (argument.IsNull()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_ARGUMENT",
			                    "the arguments of this function must not be NULL");
		}
	}
	types = function.types;
	names = function.names;
	auto result = make_uniq<RowFunctionData>();
	result->get_rows = function.get_rows;
	result->arguments = input.inputs;
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> ComputeRows(ClientContext &context, TableFunctionInitInput &input) {
	const auto &data = input.bind_data->Cast<RowFunctionData>();
	auto result = make_uniq<RowFunctionState>();
	result->rows = data.get_rows(context, data.arguments);
	return std::move(result);
}

void ScanRows(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<RowFunctionState>();
	for (idx_t row = 0; row < STANDARD_VECTOR_SIZE && state.next < state.rows.size(); row++) {
		const auto &values = state.rows[state.next++];
		for (idx_t column = 0; column < values.size(); column++) {
			output.data[column].Append(values[column]);
		}
	}
}

TableFunction CreateFunction(const string &name, vector<Identifier> names, vector<LogicalType> types,
                             RowFunction::get_rows_t get_rows) {
	TableFunction function(Identifier(name), {}, ScanRows, BindRows, ComputeRows);
	function.function_info = make_shared_ptr<RowFunction>(std::move(names), std::move(types), get_rows);
	return function;
}

shared_ptr<ClusterManager> GetClusters(ClientContext &context) {
	return ClusterManager::Get(*context.db);
}

vector<Value> ClusterRow(const Cluster &cluster) {
	vector<Value> workers;
	for (const auto &worker : cluster.workers) {
		workers.emplace_back(worker);
	}
	return {Value(cluster.name), Value::LIST(LogicalType::VARCHAR, std::move(workers))};
}

row_list_t ListWorkers(ClientContext &context, const vector<Value> &arguments) {
	const auto clusters = GetClusters(context);
	auto name = arguments[0].ToString();
	if (name.empty()) {
		name = QuerySettings::Read(context).cluster;
	}
	row_list_t result;
	for (const auto &status : clusters->AskWorkers(clusters->GetCluster(name))) {
		const bool replied = !status.build_id.empty();
		result.push_back({Value(status.endpoint), Value::BOOLEAN(status.problem.empty()),
		                  status.problem.empty() ? Value(LogicalType::VARCHAR) : Value(status.problem),
		                  replied ? Value(status.build_id) : Value(LogicalType::VARCHAR),
		                  replied ? Value::DOUBLE(status.round_trip_ms) : Value(LogicalType::DOUBLE),
		                  replied ? Value::UBIGINT(status.active_queries) : Value(LogicalType::UBIGINT)});
	}
	return result;
}

row_list_t ListQueries(ClientContext &context, const vector<Value> &) {
	row_list_t result;
	for (const auto &query : RunningQueries::Get(*context.db)->List()) {
		result.push_back({Value(query.id), Value::UBIGINT(query.connection_id), Value(query.cluster),
		                  Value::TIMESTAMPTZ(timestamp_tz_t(query.started_at)), Value(query.sql)});
	}
	return result;
}

row_list_t ListMetrics(ClientContext &context, const vector<Value> &) {
	row_list_t result;
	for (const auto &metric : MetricsRegistry::Get(*context.db)->Snapshot(*context.db)) {
		result.push_back({Value(metric.name), Value(metric.type), Value::UBIGINT(metric.value)});
	}
	return result;
}

row_list_t GetLastPlacement(ClientContext &context, const vector<Value> &) {
	PlacementRecord record;
	if (!TryGetLastPlacement(context, record)) {
		return {};
	}
	return {{Value(record.execution_mode), record.reason.empty() ? Value(LogicalType::VARCHAR) : Value(record.reason),
	         record.cluster_name.empty() ? Value(LogicalType::VARCHAR) : Value(record.cluster_name),
	         Value::UBIGINT(record.workers_used), Value::UBIGINT(record.stages),
	         Value::UBIGINT(record.direct_exchanges), Value::UBIGINT(record.spooled_exchanges)}};
}

} // namespace

void RegisterSqlFunctions(ExtensionLoader &loader) {
	const vector<Identifier> cluster_names {"cluster_name", "workers"};
	const vector<LogicalType> cluster_types {LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR)};

	TableFunctionSet start_worker(Identifier("duckskein_start_worker"));
	auto start_worker_single =
	    CreateFunction("duckskein_start_worker", {"endpoint"}, {LogicalType::VARCHAR},
	                   [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		                   return {{Value(GetClusters(context)->StartWorker(arguments[0].ToString()))}};
	                   });
	start_worker_single.GetSignature().AddParameter("endpoint", LogicalType::VARCHAR,
	                                                Value(ClusterManager::DEFAULT_ENDPOINT));
	start_worker.AddFunction(std::move(start_worker_single));

	auto start_worker_split = CreateFunction(
	    "duckskein_start_worker", {"endpoint"}, {LogicalType::VARCHAR},
	    [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		    return {{Value(GetClusters(context)->StartWorker(arguments[0].ToString(), arguments[1].ToString()))}};
	    });
	start_worker_split.GetSignature()
	    .AddParameter("bind_endpoint", LogicalType::VARCHAR)
	    .AddParameter("advertise_endpoint", LogicalType::VARCHAR);
	start_worker.AddFunction(std::move(start_worker_split));
	loader.RegisterFunction(std::move(start_worker));

	auto stop_worker = CreateFunction(
	    "duckskein_stop_worker", {"stopped"}, {LogicalType::BOOLEAN},
	    [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		    return {{Value::BOOLEAN(GetClusters(context)->StopWorker(context, arguments[0].GetValue<uint32_t>()))}};
	    });
	stop_worker.GetSignature().AddParameter("wait_ms", LogicalType::UINTEGER, Value::UINTEGER(0));
	loader.RegisterFunction(std::move(stop_worker));

	auto create_cluster =
	    CreateFunction("duckskein_create_cluster", cluster_names, cluster_types,
	                   [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		                   return {ClusterRow(GetClusters(context)->CreateCluster(arguments[0].ToString()))};
	                   });
	create_cluster.GetSignature().AddParameter("name", LogicalType::VARCHAR);
	loader.RegisterFunction(std::move(create_cluster));

	auto drop_cluster =
	    CreateFunction("duckskein_drop_cluster", cluster_names, cluster_types,
	                   [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		                   return {ClusterRow(GetClusters(context)->DropCluster(arguments[0].ToString()))};
	                   });
	drop_cluster.GetSignature().AddParameter("name", LogicalType::VARCHAR);
	loader.RegisterFunction(std::move(drop_cluster));

	auto add_worker = CreateFunction(
	    "duckskein_add_worker", cluster_names, cluster_types,
	    [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		    return {ClusterRow(GetClusters(context)->AddWorker(arguments[0].ToString(), arguments[1].ToString()))};
	    });
	add_worker.GetSignature().AddParameter("name", LogicalType::VARCHAR).AddParameter("endpoint", LogicalType::VARCHAR);
	loader.RegisterFunction(std::move(add_worker));

	auto remove_worker = CreateFunction(
	    "duckskein_remove_worker", cluster_names, cluster_types,
	    [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		    return {ClusterRow(GetClusters(context)->RemoveWorker(arguments[0].ToString(), arguments[1].ToString()))};
	    });
	remove_worker.GetSignature()
	    .AddParameter("name", LogicalType::VARCHAR)
	    .AddParameter("endpoint", LogicalType::VARCHAR);
	loader.RegisterFunction(std::move(remove_worker));

	loader.RegisterFunction(CreateFunction("duckskein_clusters", cluster_names, cluster_types,
	                                       [](ClientContext &context, const vector<Value> &) -> row_list_t {
		                                       row_list_t result;
		                                       for (const auto &cluster : GetClusters(context)->ListClusters()) {
			                                       result.push_back(ClusterRow(cluster));
		                                       }
		                                       return result;
	                                       }));

	auto workers = CreateFunction("duckskein_workers",
	                              {"endpoint", "available", "problem", "build_id", "round_trip_ms", "active_queries"},
	                              {LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::VARCHAR,
	                               LogicalType::VARCHAR, LogicalType::DOUBLE, LogicalType::UBIGINT},
	                              ListWorkers);
	workers.GetSignature().AddParameter("name", LogicalType::VARCHAR, Value(""));
	loader.RegisterFunction(std::move(workers));

	loader.RegisterFunction(CreateFunction("duckskein_queries",
	                                       {"query_id", "connection_id", "cluster_name", "started_at", "query"},
	                                       {LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::VARCHAR,
	                                        LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR},
	                                       ListQueries));

	auto cancel_query =
	    CreateFunction("duckskein_cancel_query", {"cancelled"}, {LogicalType::BOOLEAN},
	                   [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		                   return {{Value::BOOLEAN(RunningQueries::Get(*context.db)->Cancel(arguments[0].ToString()))}};
	                   });
	cancel_query.GetSignature().AddParameter("query_id", LogicalType::VARCHAR);
	loader.RegisterFunction(std::move(cancel_query));

	loader.RegisterFunction(CreateFunction("duckskein_metrics", {"metric_name", "metric_type", "value"},
	                                       {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT},
	                                       ListMetrics));

	loader.RegisterFunction(CreateFunction(
	    "duckskein_last_placement",
	    {"execution_mode", "reason", "cluster_name", "workers_used", "stages", "direct_exchanges", "spooled_exchanges"},
	    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::UBIGINT,
	     LogicalType::UBIGINT, LogicalType::UBIGINT},
	    GetLastPlacement));

	auto save_cluster = CreateFunction("duckskein_save_cluster", {"path", "clusters_saved"},
	                                   {LogicalType::VARCHAR, LogicalType::UBIGINT},
	                                   [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		                                   const auto path = arguments[0].ToString();
		                                   const auto count = SaveClusterConfig(context, path);
		                                   return {{Value(path), Value::UBIGINT(count)}};
	                                   });
	save_cluster.GetSignature().AddParameter("path", LogicalType::VARCHAR);
	loader.RegisterFunction(std::move(save_cluster));

	auto load_cluster =
	    CreateFunction("duckskein_load_cluster", cluster_names, cluster_types,
	                   [](ClientContext &context, const vector<Value> &arguments) -> row_list_t {
		                   const auto path = arguments[0].ToString();
		                   const auto verify_workers = BooleanValue::Get(arguments[1]);
		                   row_list_t result;
		                   for (const auto &cluster : LoadClusterConfig(*context.db, context, path, verify_workers)) {
			                   result.push_back(ClusterRow(cluster));
		                   }
		                   return result;
	                   });
	load_cluster.GetSignature()
	    .AddParameter("path", LogicalType::VARCHAR)
	    .AddParameter("verify_workers", LogicalType::BOOLEAN, Value::BOOLEAN(true));
	loader.RegisterFunction(std::move(load_cluster));
}

} // namespace duckskein
} // namespace duckdb
