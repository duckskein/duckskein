#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/checksum.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/multi_file/base_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/datetime.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/variant.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/execution/operator/join/physical_blockwise_nl_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/join/physical_iejoin.hpp"
#include "duckdb/execution/operator/join/physical_nested_loop_join.hpp"
#include "duckdb/execution/operator/join/physical_piecewise_merge_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/projection/physical_unnest.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/parameter_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_default_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_parameter_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/null_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckskein_extension.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/worker_server.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/fragmenter.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"
#include "duckskein/planning/snapshot_scan.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <random>
#include <set>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

const column_t CUSTOM_CONST_VIRTUAL_COL = VIRTUAL_COLUMN_START + 100;
const column_t CUSTOM_EXPR_VIRTUAL_COL = VIRTUAL_COLUMN_START + 101;

vector<string> SortedFilesUnder(const string &path) {
	vector<string> files;
	if (std::filesystem::exists(path)) {
		for (const auto &entry : std::filesystem::recursive_directory_iterator(path)) {
			if (entry.is_regular_file()) {
				files.push_back(entry.path().string());
			}
		}
	}
	std::sort(files.begin(), files.end());
	return files;
}

//===--------------------------------------------------------------------===//
// In-process Lakehouse MultiFileReader Test Harness (registered ONLY on Coordinator)
//===--------------------------------------------------------------------===//

struct ColumnStatsSpec {
	Value min_val;
	Value max_val;
	optional_idx distinct_count;
	bool cannot_have_null = false;
};

struct LakehouseTableSpec {
	vector<OpenFileInfo> files;
	vector<MultiFileColumnDefinition> schema;
	MultiFileColumnMappingMode mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
	// file_index -> sorted deleted row indices
	unordered_map<idx_t, vector<idx_t>> positional_deletes;
	// file_index -> list of (schema column_id, constant Value)
	unordered_map<idx_t, vector<pair<idx_t, Value>>> constant_columns;
	// file_index -> constant value for CUSTOM_CONST_VIRTUAL_COL
	unordered_map<idx_t, Value> custom_virtual_values;
	optional_idx catalog_cardinality;
	unordered_map<idx_t, ColumnStatsSpec> column_stats;
	bool use_inlined_reader = false;
	bool require_extra_columns = false;
	bool require_local_extra_columns = false;
	bool add_custom_const_virtual = false;
	bool add_custom_expr_virtual = false;
	bool custom_non_tf_bind_data = false;
	bool finalizing_wrapper = false;
	bool filename_option = false;
	bool file_row_number_option = false;
	bool hive_partitioning = false;
	bool union_by_name = false;
	bool skip_base_finalize_bind = false;
	bool skip_dynamic_filter_pushdown = false;
	bool populate_union_readers = false;
	bool attach_extra_file_filter = false;
	bool override_file_row_number_expr = false;
	bool override_file_row_number_session = false;
	bool custom_mapping_expr = false;
	bool add_extra_unsupported_kwarg = false;
	bool supports_pushdown_extract = false;
	Value encryption_config_param;
	named_argument_map_t parquet_options;
	// Optional hook invoked in CreateReader to enrich/clone OpenFileInfo or override per-file Parquet options.
	std::function<OpenFileInfo(const OpenFileInfo &, idx_t)> enrich_file;
	std::function<named_argument_map_t(idx_t)> per_file_named_params;
	// Optional counter incremented whenever get_partition_stats runs on a TableFunctionFileReader.
	shared_ptr<std::atomic<idx_t>> partition_stats_calls;
	// Optional post-CreateReader hook to attach metadata onto file_reader->file after binding.
	std::function<void(OpenFileInfo &, idx_t)> post_create_file_mutator;
	bool disable_reader_copy = false;
};

class LakehouseDeleteFilter : public DeleteFilter {
public:
	explicit LakehouseDeleteFilter(vector<idx_t> deleted_p) : deleted(std::move(deleted_p)) {
	}

	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override {
		result_sel.Initialize(count);
		const idx_t start = start_row_index < 0 ? 0 : NumericCast<idx_t>(start_row_index);
		auto it = std::lower_bound(deleted.begin(), deleted.end(), start);
		idx_t selected = 0;
		for (idx_t offset = 0; offset < count; offset++) {
			const idx_t row = start + offset;
			while (it != deleted.end() && *it < row) {
				++it;
			}
			if (it != deleted.end() && *it == row) {
				++it;
				continue;
			}
			result_sel.set_index(selected++, offset);
		}
		return selected;
	}

private:
	vector<idx_t> deleted;
};

// In-memory BaseFileReader (not a TableFunctionFileReader) modeling DuckLake inlined rows.
class InlinedRowsReader : public BaseFileReader {
public:
	explicit InlinedRowsReader(const LakehouseTableSpec &spec_p) : BaseFileReader(OpenFileInfo("inlined://rows")) {
		for (const auto &col : spec_p.schema) {
			columns.push_back(col);
		}
		column_name_index.Build(columns);
	}

	bool TryInitializeScan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &) override {
		if (done) {
			return false;
		}
		done = true;
		return true;
	}

	AsyncResult Scan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &,
	                 DataChunk &chunk) override {
		if (emitted) {
			chunk.Reset();
			return SourceResultType::FINISHED;
		}
		emitted = true;
		chunk.SetChildCardinality(1);
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			if (chunk.data[c].GetType().id() == LogicalTypeId::BIGINT) {
				chunk.data[c].SetValue(0, Value::BIGINT(777));
			} else if (chunk.data[c].GetType().id() == LogicalTypeId::INTEGER) {
				chunk.data[c].SetValue(0, Value::INTEGER(777));
			} else {
				chunk.data[c].SetValue(0, Value("inlined"));
			}
		}
		return SourceResultType::HAVE_MORE_OUTPUT;
	}

	string GetReaderType() const override {
		return "InlinedTestReader";
	}

private:
	bool done = false;
	bool emitted = false;
};

class LakehouseMultiFileList : public SimpleMultiFileList {
public:
	LakehouseMultiFileList(vector<OpenFileInfo> paths, optional_idx cardinality_p)
	    : SimpleMultiFileList(std::move(paths)), catalog_cardinality(cardinality_p) {
	}

	unique_ptr<NodeStatistics> GetCardinality(ClientContext &) const override {
		if (catalog_cardinality.IsValid()) {
			return make_uniq<NodeStatistics>(catalog_cardinality.GetIndex());
		}
		return nullptr;
	}

	unique_ptr<MultiFileList> Copy() const override {
		return make_uniq<LakehouseMultiFileList>(paths, catalog_cardinality);
	}

private:
	optional_idx catalog_cardinality;
};

struct CustomLakehouseBindData : public TableFunctionData {
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<CustomLakehouseBindData>();
	}
};

// Wraps TableFunctionMultiFileWrapper while keeping a custom non-TableFunctionMultiFileData bind_data, modeling
// lakehouse extensions (e.g. DuckLake / Iceberg) with their own MultiFileReaderInterface bind data.
class CustomBindDataInterface : public MultiFileReaderInterface {
public:
	CustomBindDataInterface(TableFunction function_p, TableFunctionMultiFileSettings settings_p)
	    : inner(std::move(function_p), std::move(settings_p)) {
	}

	void InitializeFileOptions(MultiFileOptions &file_options) override {
		inner.InitializeFileOptions(file_options);
	}
	unique_ptr<BaseFileReaderOptions> InitializeOptions(ClientContext &context,
	                                                    optional_ptr<TableFunctionInfo> info) override {
		return inner.InitializeOptions(context, info);
	}
	bool ParseCopyOption(ClientContext &context, const Identifier &key, const vector<Value> &values,
	                     BaseFileReaderOptions &options, vector<Identifier> &expected_names,
	                     vector<LogicalType> &expected_types) override {
		return inner.ParseCopyOption(context, key, values, options, expected_names, expected_types);
	}
	bool ParseOption(ClientContext &context, const Identifier &key, const Value &val, MultiFileOptions &file_options,
	                 BaseFileReaderOptions &options) override {
		return inner.ParseOption(context, key, val, file_options, options);
	}
	unique_ptr<TableFunctionData> InitializeBindData(MultiFileBindData &,
	                                                 unique_ptr<BaseFileReaderOptions> options) override {
		saved_options = std::move(options);
		return make_uniq<CustomLakehouseBindData>();
	}
	void BindReader(ClientContext &context, vector<LogicalType> &return_types, vector<Identifier> &names,
	                MultiFileBindData &bind_data) override {
		inner.BindReader(context, return_types, names, bind_data);
	}
	unique_ptr<GlobalTableFunctionState> InitializeGlobalState(ClientContext &context, MultiFileBindData &bind_data,
	                                                           MultiFileGlobalState &global_state) override {
		return inner.InitializeGlobalState(context, bind_data, global_state);
	}
	unique_ptr<LocalTableFunctionState> InitializeLocalState(ClientContext &context,
	                                                         GlobalTableFunctionState &gstate) override {
		return inner.InitializeLocalState(context, gstate);
	}
	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
	                                        BaseUnionData &union_data, const MultiFileBindData &bind_data_p) override {
		return inner.CreateReader(context, gstate, union_data, bind_data_p);
	}
	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &,
	                                        const OpenFileInfo &file, idx_t,
	                                        const MultiFileBindData &bind_data) override {
		return inner.CreateReader(context, file, *saved_options, bind_data.file_options);
	}
	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, const OpenFileInfo &file,
	                                        BaseFileReaderOptions &options,
	                                        const MultiFileOptions &file_options) override {
		return inner.CreateReader(context, file, options, file_options);
	}
	void FinishReading(ClientContext &context, GlobalTableFunctionState &global_state,
	                   LocalTableFunctionState &local_state) override {
		inner.FinishReading(context, global_state, local_state);
	}

private:
	TableFunctionMultiFileWrapper inner;
	unique_ptr<BaseFileReaderOptions> saved_options;
};

// Subclass of TableFunctionMultiFileWrapper whose FinalizeScan emits a synthetic row after all files are read.
class FinalizingParquetWrapper : public TableFunctionMultiFileWrapper {
public:
	FinalizingParquetWrapper(TableFunction function_p, TableFunctionMultiFileSettings settings_p)
	    : TableFunctionMultiFileWrapper(std::move(function_p), std::move(settings_p)) {
	}

	bool FinalizeScan(ClientContext &, GlobalTableFunctionState &, DataChunk &output) override {
		if (emitted.exchange(true)) {
			return false;
		}
		output.SetChildCardinality(1);
		for (idx_t c = 0; c < output.ColumnCount(); c++) {
			if (output.data[c].GetType().id() == LogicalTypeId::BIGINT) {
				output.data[c].SetValue(0, Value::BIGINT(9999));
			} else {
				output.data[c].SetValue(0, Value("finalized"));
			}
		}
		return true;
	}

	unique_ptr<MultiFileReaderInterface> Copy() override {
		return make_uniq<FinalizingParquetWrapper>(function, settings);
	}

private:
	std::atomic<bool> emitted {false};
};

class LakehouseMultiFileReader : public MultiFileReader {
public:
	explicit LakehouseMultiFileReader(shared_ptr<LakehouseTableSpec> spec_p) : spec(std::move(spec_p)) {
		function_name = "test_lakehouse_scan";
	}

	shared_ptr<MultiFileList> CreateFileList(ClientContext &, const Value &, const FileGlobInput &) {
		return make_shared_ptr<LakehouseMultiFileList>(spec->files, spec->catalog_cardinality);
	}

	bool Bind(MultiFileOptions &options, MultiFileList &, vector<LogicalType> &return_types, vector<Identifier> &names,
	          MultiFileReaderBindData &bind_data) override {
		options.filename = spec->filename_option;
		options.file_row_number = spec->file_row_number_option;
		options.hive_partitioning = spec->hive_partitioning;
		options.union_by_name = spec->union_by_name;
		for (const auto &col : spec->schema) {
			names.push_back(col.name);
			return_types.push_back(col.type);
			bind_data.schema.push_back(col);
		}
		bind_data.mapping = spec->mapping;
		return true;
	}

	unique_ptr<MultiFileList> DynamicFilterPushdown(const MultiFileList &files,
	                                                MultiFileDynamicPushdownInfo &pushdown_info) override {
		if (spec->skip_dynamic_filter_pushdown) {
			return nullptr;
		}
		return MultiFileReader::DynamicFilterPushdown(files, pushdown_info);
	}

	unique_ptr<MultiFileReaderGlobalState> InitializeGlobalState(ClientContext &, const MultiFileOptions &,
	                                                             const MultiFileReaderBindData &,
	                                                             const MultiFileList &file_list,
	                                                             const vector<MultiFileColumnDefinition> &,
	                                                             const vector<ColumnIndex> &) override {
		if (spec->require_extra_columns) {
			return make_uniq<MultiFileReaderGlobalState>(vector<LogicalType> {LogicalType::BIGINT}, &file_list, false);
		}
		return nullptr;
	}

	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
	                                        const OpenFileInfo &file, idx_t file_idx,
	                                        const MultiFileBindData &bind_data) override {
		if (spec->use_inlined_reader) {
			return make_shared_ptr<InlinedRowsReader>(*spec);
		}
		OpenFileInfo effective_file = spec->enrich_file ? spec->enrich_file(file, file_idx) : file;
		shared_ptr<BaseFileReader> reader;
		if (spec->per_file_named_params || spec->partition_stats_calls) {
			const auto *wrapper = dynamic_cast<const TableFunctionMultiFileWrapper *>(bind_data.interface.get());
			const auto *tf_data = dynamic_cast<const TableFunctionMultiFileData *>(bind_data.bind_data.get());
			if (wrapper && tf_data) {
				TableFunction fn = wrapper->function;
				if (spec->partition_stats_calls && fn.get_partition_stats) {
					static std::mutex stats_counter_lock;
					static shared_ptr<std::atomic<idx_t>> active_stats_counter;
					static table_function_get_partition_stats_t orig_get_partition_stats = nullptr;
					{
						std::lock_guard<std::mutex> guard(stats_counter_lock);
						active_stats_counter = spec->partition_stats_calls;
						orig_get_partition_stats = fn.get_partition_stats;
					}
					fn.get_partition_stats = [](ClientContext &ctx, GetPartitionStatsInput &input) {
						shared_ptr<std::atomic<idx_t>> counter;
						table_function_get_partition_stats_t orig;
						{
							std::lock_guard<std::mutex> guard(stats_counter_lock);
							counter = active_stats_counter;
							orig = orig_get_partition_stats;
						}
						if (counter) {
							counter->fetch_add(1);
						}
						return orig(ctx, input);
					};
				}
				auto params = tf_data->options.named_parameters;
				if (spec->per_file_named_params) {
					for (const auto &kv : spec->per_file_named_params(file_idx)) {
						params[kv.first] = kv.second;
					}
				}
				auto tf_reader =
				    make_shared_ptr<TableFunctionFileReader>(fn, effective_file, std::move(params), wrapper->settings);
				tf_reader->BindFunction(context, tf_data->options, bind_data.file_options, false);
				reader = std::move(tf_reader);
			}
		}
		if (!reader) {
			reader = MultiFileReader::CreateReader(context, gstate, effective_file, file_idx, bind_data);
		}
		if (spec->post_create_file_mutator && reader) {
			spec->post_create_file_mutator(reader->file, file_idx);
		}
		return reader;
	}

	idx_t OriginalFileIndex(const BaseFileReader &reader) const {
		const auto &path = reader.GetFileName();
		for (idx_t i = 0; i < spec->files.size(); i++) {
			if (spec->files[i].path == path) {
				return i;
			}
		}
		return reader.file_list_idx.GetIndex();
	}

	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                      const vector<MultiFileColumnDefinition> &global_columns,
	                                      const vector<ColumnIndex> &global_column_ids,
	                                      optional_ptr<TableFilterSet> table_filters, ClientContext &context,
	                                      MultiFileGlobalState &gstate) override {
		const auto idx = OriginalFileIndex(*reader_data.reader);
		const auto del_it = spec->positional_deletes.find(idx);
		if (del_it != spec->positional_deletes.end() && !del_it->second.empty()) {
			reader_data.reader->deletion_filter = make_uniq<LakehouseDeleteFilter>(del_it->second);
		}
		if (spec->require_local_extra_columns) {
			reader_data.extra_columns.push_back(LogicalType::BIGINT);
		}
		auto res = MultiFileReader::InitializeReader(reader_data, bind_data, global_columns, global_column_ids,
		                                             table_filters, context, gstate);
		if (res == ReaderInitializeType::INITIALIZED && spec->attach_extra_file_filter) {
			if (!reader_data.reader->filters) {
				reader_data.reader->filters = make_uniq<TableFilterSet>();
			}
			auto neq = BoundComparisonExpression::Create(ExpressionType::COMPARE_NOTEQUAL,
			                                             make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
			                                             make_uniq<BoundConstantExpression>(Value::BIGINT(2)));
			reader_data.reader->filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(neq)));
		}
		if (res == ReaderInitializeType::INITIALIZED && spec->custom_mapping_expr && !reader_data.expressions.empty()) {
			vector<unique_ptr<Expression>> args;
			args.push_back(std::move(reader_data.expressions[0]));
			args.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(1000)));
			reader_data.expressions[0] = BindBuiltinScalarExpression(context, "+", std::move(args));
		}
		if ((spec->require_local_extra_columns || spec->require_extra_columns) &&
		    res == ReaderInitializeType::INITIALIZED) {
			reader_data.expressions.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(1)));
		}
		return res;
	}

	void FinalizeBind(MultiFileReaderData &reader_data, const MultiFileOptions &file_options,
	                  const MultiFileReaderBindData &options, const vector<MultiFileColumnDefinition> &global_columns,
	                  const vector<ColumnIndex> &global_column_ids, ClientContext &context,
	                  optional_ptr<MultiFileReaderGlobalState> global_state) override {
		const auto idx = OriginalFileIndex(*reader_data.reader);
		const auto const_it = spec->constant_columns.find(idx);
		if (const_it != spec->constant_columns.end()) {
			for (idx_t pos = 0; pos < global_column_ids.size(); pos++) {
				const auto primary = global_column_ids[pos].GetPrimaryIndex();
				for (const auto &entry : const_it->second) {
					if (entry.first == primary) {
						reader_data.constant_map.Add(MultiFileGlobalIndex(pos), entry.second);
					}
				}
			}
		}
		if (!spec->skip_base_finalize_bind) {
			MultiFileReader::FinalizeBind(reader_data, file_options, options, global_columns, global_column_ids,
			                              context, global_state);
		}
	}

	unique_ptr<Expression> GetConstantVirtualColumn(MultiFileReaderData &reader_data, idx_t column_id,
	                                                const LogicalType &type) override {
		if (column_id == CUSTOM_CONST_VIRTUAL_COL) {
			const auto idx = OriginalFileIndex(*reader_data.reader);
			const auto it = spec->custom_virtual_values.find(idx);
			if (it != spec->custom_virtual_values.end()) {
				return make_uniq<BoundConstantExpression>(it->second);
			}
			return make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(idx)));
		}
		return MultiFileReader::GetConstantVirtualColumn(reader_data, column_id, type);
	}

	MultiFileReaderVirtualColumnBinding
	GetVirtualColumnExpression(ClientContext &context, MultiFileReaderData &reader_data,
	                           const vector<MultiFileColumnDefinition> &local_columns, const idx_t column_id,
	                           const LogicalType &type, MultiFileLocalIndex local_index) override {
		if (column_id == CUSTOM_EXPR_VIRTUAL_COL) {
			return MultiFileReaderVirtualColumnBinding(
			    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, local_index.GetIndex()),
			    {MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER});
		}
		if (column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER && spec->override_file_row_number_expr) {
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, local_index.GetIndex()));
			args.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(100)));
			return MultiFileReaderVirtualColumnBinding(BindBuiltinScalarExpression(context, "+", std::move(args)),
			                                           {MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER});
		}
		if (column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER && spec->override_file_row_number_session) {
			vector<unique_ptr<Expression>> setting_args;
			setting_args.push_back(make_uniq<BoundConstantExpression>(Value("threads")));
			auto setting = BindBuiltinScalarExpression(context, "current_setting", std::move(setting_args));
			auto cast_setting = BoundCastExpression::AddCastToType(context, std::move(setting), LogicalType::BIGINT);
			vector<unique_ptr<Expression>> add_args;
			add_args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, local_index.GetIndex()));
			add_args.push_back(std::move(cast_setting));
			return MultiFileReaderVirtualColumnBinding(BindBuiltinScalarExpression(context, "+", std::move(add_args)),
			                                           {MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER});
		}
		return MultiFileReader::GetVirtualColumnExpression(context, reader_data, local_columns, column_id, type,
		                                                   local_index);
	}

	unique_ptr<MultiFileReader> Copy() const override {
		if (spec->disable_reader_copy) {
			return nullptr;
		}
		return make_uniq<LakehouseMultiFileReader>(spec);
	}

	shared_ptr<LakehouseTableSpec> spec;
};

struct LakehouseFunctionInfo : public TableFunctionInfo {
	LakehouseFunctionInfo(shared_ptr<LakehouseTableSpec> spec_p, shared_ptr<TableFunctionMultiFileInfo> parquet_info_p)
	    : spec(std::move(spec_p)), parquet_info(std::move(parquet_info_p)) {
	}

	shared_ptr<LakehouseTableSpec> spec;
	shared_ptr<TableFunctionMultiFileInfo> parquet_info;
};

// Registers a custom lakehouse table function ONLY on `db` (the Coordinator) so Workers have zero catalog awareness.
void RegisterLakehouseTable(DuckDB &db, const string &name, shared_ptr<LakehouseTableSpec> spec) {
	ExtensionLoader loader(*db.instance, "test_lakehouse");
	const auto &parquet_fn = *loader.GetTableFunction("parquet_scan").functions.GetFunctionByOffset(0);
	auto parquet_info = shared_ptr_cast<TableFunctionInfo, TableFunctionMultiFileInfo>(parquet_fn.function_info);
	auto info = make_shared_ptr<LakehouseFunctionInfo>(spec, parquet_info);

	auto bind_fn = [](ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
	                  vector<Identifier> &names) -> unique_ptr<FunctionData> {
		auto &fn_info = input.info->Cast<LakehouseFunctionInfo>();
		auto reader = make_uniq<LakehouseMultiFileReader>(fn_info.spec);
		auto file_list =
		    make_shared_ptr<LakehouseMultiFileList>(fn_info.spec->files, fn_info.spec->catalog_cardinality);
		unique_ptr<MultiFileReaderInterface> interface;
		if (fn_info.spec->custom_non_tf_bind_data) {
			interface =
			    make_uniq<CustomBindDataInterface>(fn_info.parquet_info->function, fn_info.parquet_info->settings);
		} else if (fn_info.spec->finalizing_wrapper) {
			interface =
			    make_uniq<FinalizingParquetWrapper>(fn_info.parquet_info->function, fn_info.parquet_info->settings);
		} else {
			interface = make_uniq<TableFunctionMultiFileWrapper>(fn_info.parquet_info->function,
			                                                     fn_info.parquet_info->settings);
		}
		MultiFileOptions file_options;
		interface->InitializeFileOptions(file_options);
		auto options = interface->InitializeOptions(context, nullptr);
		if (!fn_info.spec->encryption_config_param.IsNull()) {
			interface->ParseOption(context, Identifier("encryption_config"), fn_info.spec->encryption_config_param,
			                       file_options, *options);
		}
		for (const auto &kv : fn_info.spec->parquet_options) {
			interface->ParseOption(context, kv.first, kv.second, file_options, *options);
		}
		auto bound = MultiFileFunction<TableFunctionMultiFileWrapper>::MultiFileBindInternal(
		    context, std::move(reader), std::move(file_list), return_types, names, std::move(file_options),
		    std::move(options), std::move(interface));
		if (fn_info.spec->add_extra_unsupported_kwarg) {
			auto &mbd = bound->Cast<MultiFileBindData>();
			auto &tfd = mbd.bind_data->Cast<TableFunctionMultiFileData>();
			tfd.options.named_parameters[Identifier("custom_extra_opt")] = Value::INTEGER(123);
		}
		if (fn_info.spec->populate_union_readers) {
			auto &mbd = bound->Cast<MultiFileBindData>();
			auto &tfd = mbd.bind_data->Cast<TableFunctionMultiFileData>();
			for (idx_t i = 0; i < fn_info.spec->files.size(); i++) {
				auto r = mbd.interface->CreateReader(context, fn_info.spec->files[i], tfd.options, mbd.file_options);
				mbd.union_readers.push_back(r->GetUnionData(i));
			}
		}
		return bound;
	};

	auto get_virtual_columns = [](ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
		auto result =
		    MultiFileFunction<TableFunctionMultiFileWrapper>::MultiFileGetVirtualColumns(context, bind_data_p);
		auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
		const auto &lh_reader = bind_data.multi_file_reader->Cast<LakehouseMultiFileReader>();
		if (lh_reader.spec->add_custom_const_virtual) {
			result.insert(make_pair(CUSTOM_CONST_VIRTUAL_COL, TableColumn("_lh_snapshot_id", LogicalType::BIGINT)));
		}
		if (lh_reader.spec->add_custom_expr_virtual) {
			result.insert(make_pair(CUSTOM_EXPR_VIRTUAL_COL, TableColumn("_lh_custom_row", LogicalType::BIGINT)));
		}
		bind_data.virtual_columns = result;
		return result;
	};

	auto get_stats_extended = [](ClientContext &,
	                             TableFunctionGetStatisticsInput &input) -> unique_ptr<BaseStatistics> {
		const auto &bind_data = input.bind_data->Cast<MultiFileBindData>();
		const auto &lh_reader = bind_data.multi_file_reader->Cast<LakehouseMultiFileReader>();
		if (input.column_index.IsVirtualColumn()) {
			return nullptr;
		}
		const auto col_id = input.column_index.GetPrimaryIndex();
		const auto it = lh_reader.spec->column_stats.find(col_id);
		if (it == lh_reader.spec->column_stats.end()) {
			return nullptr;
		}
		const auto &col_spec = it->second;
		auto stats = BaseStatistics::CreateUnknown(bind_data.types[col_id]).ToUnique();
		if (col_spec.cannot_have_null) {
			stats->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
		}
		if (!col_spec.min_val.IsNull() && !col_spec.max_val.IsNull() &&
		    BaseStatistics::GetStatsType(stats->GetType()) == StatisticsType::NUMERIC_STATS) {
			NumericStats::SetMin(*stats, col_spec.min_val);
			NumericStats::SetMax(*stats, col_spec.max_val);
		}
		if (col_spec.distinct_count.IsValid()) {
			stats->SetDistinctCount(col_spec.distinct_count.GetIndex());
		}
		return stats;
	};

	TableFunction tf(Identifier(name), {}, parquet_fn.function, bind_fn, parquet_fn.init_global, parquet_fn.init_local);
	tf.cardinality = parquet_fn.cardinality;
	tf.table_scan_progress = parquet_fn.table_scan_progress;
	tf.get_partition_data = parquet_fn.get_partition_data;
	tf.get_partition_info = parquet_fn.get_partition_info;
	tf.get_partition_stats = spec->custom_non_tf_bind_data ? nullptr : parquet_fn.get_partition_stats;
	tf.pushdown_expression = parquet_fn.pushdown_expression;
	tf.get_virtual_columns = get_virtual_columns;
	tf.get_metrics = parquet_fn.get_metrics;
	tf.statistics_extended = get_stats_extended;
	if (spec->supports_pushdown_extract) {
		tf.supports_pushdown_extract = parquet_fn.supports_pushdown_extract;
	}
	tf.projection_pushdown = true;
	tf.filter_pushdown = true;
	tf.filter_prune = true;
	tf.function_info = std::move(info);
	loader.RegisterFunction(std::move(tf));
}

//===--------------------------------------------------------------------===//
// In-process Secret-Validating Virtual Remote FileSystem (for DSK-SOURCE-020 / DSK-IFACE-009)
//===--------------------------------------------------------------------===//

struct RemoteFsAudit {
	std::mutex lock;
	idx_t authenticated_opens = 0;
	idx_t rejected_opens = 0;
	idx_t authenticated_removes = 0;
	vector<string> seen_secret_names;
	vector<string> seen_key_ids;
	std::atomic<bool> fail_remove_files {false};
};

class SecretCheckingRemoteFS : public FileSystem {
public:
	SecretCheckingRemoteFS(string prefix_p, string backing_dir_p, string expected_key_id_p, string expected_secret_p,
	                       shared_ptr<RemoteFsAudit> audit_p, bool require_dir_secret_p = false)
	    : prefix(std::move(prefix_p)), backing_dir(std::move(backing_dir_p)),
	      expected_key_id(std::move(expected_key_id_p)), expected_secret(std::move(expected_secret_p)),
	      audit(std::move(audit_p)), require_dir_secret(require_dir_secret_p) {
	}

	bool CanHandleFile(const string &fpath) override {
		return StringUtil::StartsWith(NormalizeRemote(fpath), prefix);
	}

	string GetName() const override {
		return "SecretCheckingRemoteFS";
	}

	bool IsLocalFileSystem() const override {
		return false;
	}

	bool SupportsOpenFileExtended() const override {
		return true;
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
	                                optional_ptr<FileOpener> opener = nullptr) override {
		return OpenFileExtended(OpenFileInfo(path), flags, opener);
	}

	unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener) override {
		VerifySecret(file, opener, /*is_remove=*/false);
		const auto local_path = ToLocal(file.path);
		if (flags.OpenForWriting()) {
			std::filesystem::create_directories(std::filesystem::path(local_path).parent_path());
		}
		return local_fs.OpenFile(local_path, flags, opener);
	}

	bool FileExists(const string &filename, optional_ptr<FileOpener>) override {
		return local_fs.FileExists(ToLocal(filename));
	}

	bool DirectoryExists(const string &directory, optional_ptr<FileOpener>) override {
		return local_fs.DirectoryExists(ToLocal(directory));
	}

	void CreateDirectory(const string &directory, optional_ptr<FileOpener> opener) override {
		if (require_dir_secret) {
			VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/false);
		}
		local_fs.CreateDirectoriesRecursive(ToLocal(directory));
	}

	bool CreateDirectoryExtended(const string &directory, const CreateDirectoryOptions &,
	                             optional_ptr<FileOpener> opener) override {
		if (require_dir_secret) {
			VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/false);
		}
		const auto local_dir = ToLocal(directory);
		const bool existed = local_fs.DirectoryExists(local_dir);
		local_fs.CreateDirectoriesRecursive(local_dir);
		return !existed;
	}

	void RemoveDirectory(const string &directory, optional_ptr<FileOpener> opener) override {
		if (require_dir_secret) {
			VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/true);
		}
		local_fs.RemoveDirectory(ToLocal(directory));
	}

	bool RemoveDirectoryExtended(const string &directory, const RemoveDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener) override {
		if (require_dir_secret) {
			VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/true);
		}
		return local_fs.RemoveDirectoryExtended(ToLocal(directory), options, opener);
	}

	void RemoveFile(const string &filename, optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(filename), opener, /*is_remove=*/true);
		if (audit->fail_remove_files.load()) {
			throw IOException("injected transient remove error for %s", filename);
		}
		local_fs.RemoveFile(ToLocal(filename));
	}

	bool TryRemoveFile(const string &filename, optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(filename), opener, /*is_remove=*/true);
		if (audit->fail_remove_files.load()) {
			throw IOException("injected transient try_remove error for %s", filename);
		}
		return local_fs.TryRemoveFile(ToLocal(filename));
	}

	bool ListFiles(const string &directory, const std::function<void(const string &, bool)> &callback,
	               FileOpener *opener) override {
		return local_fs.ListFiles(ToLocal(directory), callback, opener);
	}

	vector<OpenFileInfo> Glob(const string &path, FileOpener *opener) override {
		const auto local_matches = local_fs.Glob(ToLocal(path), opener);
		vector<OpenFileInfo> result;
		for (auto match : local_matches) {
			if (StringUtil::StartsWith(match.path, backing_dir + "/")) {
				match.path = prefix + match.path.substr(backing_dir.size() + 1);
				result.push_back(std::move(match));
			}
		}
		return result;
	}

private:
	static string NormalizeRemote(const string &remote) {
		auto path_part = remote;
		const auto scheme = path_part.find("://");
		if (scheme != string::npos) {
			const auto query = path_part.find('?', scheme + 3);
			if (query != string::npos) {
				path_part = path_part.substr(0, query);
			}
		}
		return Path::FromString(path_part).ToString();
	}

	string ToLocal(const string &remote) const {
		const auto normalized = NormalizeRemote(remote);
		const auto rel = normalized.substr(prefix.size());
		return backing_dir + "/" + rel;
	}

	void VerifySecret(const OpenFileInfo &file, optional_ptr<FileOpener> opener, bool is_remove) {
		if (!opener) {
			std::lock_guard<std::mutex> guard(audit->lock);
			audit->rejected_opens++;
			throw PermissionException("missing FileOpener for storage secret validation");
		}
		OpenFileInfo normalized_file = file;
		normalized_file.path = NormalizeRemote(file.path);
		FileOpenerInfo info(normalized_file);
		KeyValueSecretReader reader(*opener, &info, "s3");
		string key_id;
		string secret_val;
		if (!reader.TryGetSecretKey("key_id", key_id) || !reader.TryGetSecretKey("secret", secret_val) ||
		    key_id != expected_key_id || secret_val != expected_secret) {
			std::lock_guard<std::mutex> guard(audit->lock);
			audit->rejected_opens++;
			throw PermissionException("missing or invalid storage secret");
		}
		std::lock_guard<std::mutex> guard(audit->lock);
		if (is_remove) {
			audit->authenticated_removes++;
		} else {
			audit->authenticated_opens++;
		}
		audit->seen_key_ids.push_back(key_id);
		string explicit_name;
		if (file.extended_info && file.extended_info->TryGetSecretName(explicit_name)) {
			audit->seen_secret_names.push_back(explicit_name);
		}
	}

	LocalFileSystem local_fs;
	string prefix;
	string backing_dir;
	string expected_key_id;
	string expected_secret;
	shared_ptr<RemoteFsAudit> audit;
	bool require_dir_secret = false;
};

void RegisterTestSecretType(DuckDB &db, const string &type_name) {
	SecretType secret_type;
	secret_type.name = Identifier(type_name);
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	auto &sm = SecretManager::Get(*db.instance);
	sm.RegisterSecretType(secret_type);

	CreateSecretFunction create_fn;
	create_fn.secret_type = type_name;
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
}

//===--------------------------------------------------------------------===//
// Two-Phase Simulated Lakehouse Commit Operator (for DSK-WRITE-020 / DSK-WRITE-021)
//===--------------------------------------------------------------------===//

struct SimulatedCatalogState {
	std::mutex lock;
	bool active = false;
	bool fail_in_finalize = false;
	vector<string> committed_files;
	idx_t committed_rows = 0;
	idx_t stats_rows_received = 0;
};

class PhysicalSimulatedLakehouseCommit : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	PhysicalSimulatedLakehouseCommit(PhysicalPlan &plan, vector<LogicalType> types_p,
	                                 shared_ptr<SimulatedCatalogState> catalog_p)
	    : PhysicalOperator(plan, TYPE, std::move(types_p), 1), catalog(std::move(catalog_p)) {
	}

	string GetName() const override {
		return "SIMULATED_LAKEHOUSE_COMMIT";
	}

	bool IsSink() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}

	struct CommitSinkState : public GlobalSinkState {
		CommitSinkState(ClientContext &context, const vector<LogicalType> &types) : rows(context, types) {
		}
		ColumnDataCollection rows;
		vector<string> staged_files;
		idx_t staged_rows = 0;
		idx_t stats_rows = 0;
	};

	struct CommitSourceState : public GlobalSourceState {
		ColumnDataScanState scan_state;
		bool initialized = false;
	};

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<CommitSinkState>(context, types);
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		return make_uniq<CommitSourceState>();
	}

	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &state = input.global_state.Cast<CommitSinkState>();
		state.rows.Append(chunk);
		for (idx_t r = 0; r < chunk.size(); r++) {
			state.stats_rows++;
			const auto filename = chunk.GetValue(0, r);
			if (!filename.IsNull()) {
				state.staged_files.push_back(filename.GetValue<string>());
				state.staged_rows += chunk.GetValue(1, r).GetValue<idx_t>();
			}
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &, OperatorSinkFinalizeInput &input) const override {
		auto &state = input.global_state.Cast<CommitSinkState>();
		if (catalog->fail_in_finalize) {
			throw TransactionException("simulated lakehouse snapshot conflict");
		}
		std::lock_guard<std::mutex> guard(catalog->lock);
		catalog->committed_files.insert(catalog->committed_files.end(), state.staged_files.begin(),
		                                state.staged_files.end());
		catalog->committed_rows += state.staged_rows;
		catalog->stats_rows_received += state.stats_rows;
		return SinkFinalizeType::READY;
	}

	SourceResultType GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const override {
		const auto &sink = sink_state->Cast<CommitSinkState>();
		auto &source = input.global_state.Cast<CommitSourceState>();
		if (!source.initialized) {
			sink.rows.InitializeScan(source.scan_state);
			source.initialized = true;
		}
		sink.rows.Scan(source.scan_state, chunk);
		return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
	}

private:
	shared_ptr<SimulatedCatalogState> catalog;
};

class LogicalSimulatedLakehouseCommit : public LogicalExtensionOperator {
public:
	LogicalSimulatedLakehouseCommit(unique_ptr<LogicalOperator> copy_op, shared_ptr<SimulatedCatalogState> catalog_p)
	    : catalog(std::move(catalog_p)) {
		children.push_back(std::move(copy_op));
	}

	string GetName() const override {
		return "LOGICAL_SIMULATED_LAKEHOUSE_COMMIT";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}
	bool SupportSerialization() const override {
		return false;
	}

	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		auto &child_plan = planner.CreatePlan(*children[0]);
		auto &commit = planner.PlanRef().Make<PhysicalSimulatedLakehouseCommit>(types, catalog);
		commit.children.push_back(child_plan);
		return commit;
	}

protected:
	void ResolveTypes() override {
		children[0]->ResolveOperatorTypes();
		types = children[0]->types;
	}

private:
	shared_ptr<SimulatedCatalogState> catalog;
};

struct SimulatedCommitOptInfo : public OptimizerExtensionInfo {
	explicit SimulatedCommitOptInfo(shared_ptr<SimulatedCatalogState> catalog_p) : catalog(std::move(catalog_p)) {
	}
	shared_ptr<SimulatedCatalogState> catalog;
};

void AttachSimulatedLakehouseCommit(DuckDB &db, shared_ptr<SimulatedCatalogState> catalog) {
	OptimizerExtension ext;
	ext.optimizer_info = make_shared_ptr<SimulatedCommitOptInfo>(std::move(catalog));
	ext.pre_optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		auto &cat = static_cast<SimulatedCommitOptInfo &>(*input.info).catalog;
		if (!cat->active) {
			return;
		}
		if (plan->type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
			plan = make_uniq<LogicalSimulatedLakehouseCommit>(std::move(plan), cat);
		} else if (plan->type == LogicalOperatorType::LOGICAL_EXPLAIN && !plan->children.empty() &&
		           plan->children[0]->type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
			plan->children[0] = make_uniq<LogicalSimulatedLakehouseCommit>(std::move(plan->children[0]), cat);
		}
	};
	OptimizerExtension::Register(DBConfig::GetConfig(*db.instance), std::move(ext));
}

} // namespace

//===--------------------------------------------------------------------===//
// DSK-SOURCE-018: Stateless Lakehouse Snapshot Reads + Schema Evolution
//===--------------------------------------------------------------------===//

TEST_CASE("Workers scan custom lakehouse tables statelessly with BY_FIELD_ID schema evolution (DSK-SOURCE-018)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	// File 0 (v1 schema): old column name `old_val` (field_id 2), INT32 `id` (field_id 1), missing `added_col` (id 3).
	// Written with small ROW_GROUP_SIZE so multi-row-group splitting is also exercised.
	const auto file0 = dir.Path("v1_part0.parquet");
	const auto file1 = dir.Path("v2_part1.parquet");
	const auto file2 = dir.Path("v2_part2.parquet");
	Run(con, "COPY (SELECT i::INTEGER AS id, (i * 10)::INTEGER AS old_val, {'x': i::INTEGER} AS meta "
	         "FROM range(0, 6000) t(i)) TO '" +
	             file0 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 2048, FIELD_IDS {id: 1, old_val: 2, meta: {__duckdb_field_id: 4, "
	             "x: 5}})");
	// Files 1 & 2 (v2 schema): renamed `val` (field_id 2), widened BIGINT `id` (field_id 1), added `added_col` (id 3),
	// plus evolved struct field `meta.x` (field_id 5) and `meta.y` (field_id 6).
	Run(con, "COPY (SELECT i::BIGINT AS id, (i * 10)::BIGINT AS val, 'v2_' || (i % 5) AS added_col, "
	         "{'x': i::BIGINT, 'y': (i + 1)::BIGINT} AS meta FROM range(6000, 12000) t(i)) TO '" +
	             file1 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 2048, FIELD_IDS {id: 1, val: 2, added_col: 3, "
	             "meta: {__duckdb_field_id: 4, x: 5, y: 6}})");
	Run(con, "COPY (SELECT i::BIGINT AS id, (i * 10)::BIGINT AS val, 'v2_' || (i % 5) AS added_col, "
	         "{'x': i::BIGINT, 'y': (i + 1)::BIGINT} AS meta FROM range(12000, 18000) t(i)) TO '" +
	             file2 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 2048, FIELD_IDS {id: 1, val: 2, added_col: 3, "
	             "meta: {__duckdb_field_id: 4, x: 5, y: 6}})");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	// Deliberately omit extended_info (file_size / last_modified) on file0 to prove snapshot freeze stats local files.
	spec->files = {OpenFileInfo(file0), OpenFileInfo(file1), OpenFileInfo(file2)};
	spec->mapping = MultiFileColumnMappingMode::BY_FIELD_ID;

	MultiFileColumnDefinition col_id("id", LogicalType::BIGINT);
	col_id.identifier = Value::INTEGER(1);
	MultiFileColumnDefinition col_val("val", LogicalType::BIGINT);
	col_val.identifier = Value::INTEGER(2);
	MultiFileColumnDefinition col_added("added_col", LogicalType::VARCHAR);
	col_added.identifier = Value::INTEGER(3);
	col_added.default_expression = ConstantExpression::FromValue(Value("default_v1"));

	LogicalType meta_type = LogicalType::STRUCT({{"x", LogicalType::BIGINT}, {"y", LogicalType::BIGINT}});
	MultiFileColumnDefinition col_meta("meta", meta_type);
	col_meta.identifier = Value::INTEGER(4);
	MultiFileColumnDefinition child_x("x", LogicalType::BIGINT);
	child_x.identifier = Value::INTEGER(5);
	MultiFileColumnDefinition child_y("y", LogicalType::BIGINT);
	child_y.identifier = Value::INTEGER(6);
	child_y.default_expression = ConstantExpression::FromValue(Value::BIGINT(-1));
	col_meta.children = {std::move(child_x), std::move(child_y)};

	spec->schema = {std::move(col_id), std::move(col_val), std::move(col_added), std::move(col_meta)};

	// Registered ONLY on Coordinator (instance 0); Workers 1 & 2 have NO knowledge of `lake_evolved`.
	RegisterLakehouseTable(cluster.Instance(0), "lake_evolved", spec);

	// Verify Workers indeed do not know `lake_evolved`.
	Connection worker1(cluster.Instance(1));
	REQUIRE(worker1.Query("SELECT * FROM lake_evolved()")->HasError());

	// Compare distributed vs single-node results across aggregations, filters, struct extracts, and joins.
	cluster.Compare("SELECT added_col, count(*), sum(id), sum(val), sum(meta.x), sum(meta.y) "
	                "FROM lake_evolved() GROUP BY added_col ORDER BY added_col",
	                /*ordered=*/true);
	cluster.Compare("SELECT count(*), sum(val) FROM lake_evolved() WHERE id >= 4000 AND id < 14000");

	// Also verify single multi-row-group file splits across Workers via Core Seam #2 RowGroupRange.
	auto single_file_spec = make_shared_ptr<LakehouseTableSpec>(*spec);
	single_file_spec->files = {OpenFileInfo(file1)};
	RegisterLakehouseTable(cluster.Instance(0), "lake_single_mrg", single_file_spec);
	cluster.Compare("SELECT count(*), sum(id), sum(val), max(added_col) FROM lake_single_mrg()");

	// Verify `duckskein_snapshot_scan` cannot be called directly from SQL.
	REQUIRE(con.Query("SELECT * FROM duckskein_snapshot_scan()")->HasError());
}

//===--------------------------------------------------------------------===//
// DSK-SOURCE-019: Positional Deletes, Per-File Constants, and Clean Refusals
//===--------------------------------------------------------------------===//

TEST_CASE("Workers apply frozen positional deletes and per-file constant partition columns (DSK-SOURCE-019)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("del_0.parquet");
	const auto f1 = dir.Path("del_1.parquet");
	const auto f2 = dir.Path("del_2.parquet");
	const auto f3 = dir.Path("del_3.parquet");
	// 4 files with 3000 rows each across multiple row groups (1000 rows/RG).
	Run(con, "COPY (SELECT i::BIGINT AS id, (i % 10)::INTEGER AS grp FROM range(0, 3000) t(i)) TO '" + f0 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 1000, FIELD_IDS {id: 1, grp: 2})");
	Run(con, "COPY (SELECT i::BIGINT AS id, (i % 10)::INTEGER AS grp FROM range(3000, 6000) t(i)) TO '" + f1 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 1000, FIELD_IDS {id: 1, grp: 2})");
	Run(con, "COPY (SELECT i::BIGINT AS id, (i % 10)::INTEGER AS grp FROM range(6000, 9000) t(i)) TO '" + f2 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 1000, FIELD_IDS {id: 1, grp: 2})");
	Run(con, "COPY (SELECT i::BIGINT AS id, (i % 10)::INTEGER AS grp FROM range(9000, 12000) t(i)) TO '" + f3 +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 1000, FIELD_IDS {id: 1, grp: 2})");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(f0), OpenFileInfo(f1), OpenFileInfo(f2), OpenFileInfo(f3)};
	spec->mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
	MultiFileColumnDefinition c_id("id", LogicalType::BIGINT);
	c_id.identifier = Value::INTEGER(1);
	MultiFileColumnDefinition c_grp("grp", LogicalType::INTEGER);
	c_grp.identifier = Value::INTEGER(2);
	MultiFileColumnDefinition c_region("region", LogicalType::VARCHAR);
	c_region.identifier = Value::INTEGER(3);
	c_region.default_expression = ConstantExpression::FromValue(Value(LogicalType::VARCHAR));
	spec->schema = {std::move(c_id), std::move(c_grp), std::move(c_region)};

	// File 0: sparse deletes spanning all 3 row groups.
	spec->positional_deletes[0] = {0, 1, 500, 999, 1000, 1500, 2048, 2999};
	// File 1: dense deletes (every even row deleted).
	for (idx_t r = 0; r < 3000; r += 2) {
		spec->positional_deletes[1].push_back(r);
	}
	// File 2: ALL rows deleted (empty-after-delete file).
	for (idx_t r = 0; r < 3000; r++) {
		spec->positional_deletes[2].push_back(r);
	}
	// File 3: single late delete at row 2500 so batch [0, 2048) has kept == batch in ExtractDeletedRows.
	spec->positional_deletes[3] = {2500};

	// Per-file constant partition column `region` (col_id = 2) + custom constant virtual column `_lh_snapshot_id`.
	spec->constant_columns[0] = {{2, Value("US")}};
	spec->constant_columns[1] = {{2, Value("EU")}};
	spec->constant_columns[2] = {{2, Value("APAC")}};
	spec->constant_columns[3] = {{2, Value("EU")}};
	spec->add_custom_const_virtual = true;
	spec->custom_virtual_values = {
	    {0, Value::BIGINT(101)}, {1, Value::BIGINT(102)}, {2, Value::BIGINT(103)}, {3, Value::BIGINT(104)}};

	RegisterLakehouseTable(cluster.Instance(0), "lake_deletes", spec);

	// Full scan with deletes + per-file constants + custom constant virtual column.
	cluster.Compare("SELECT region, _lh_snapshot_id, count(*), sum(id), min(id), max(id) "
	                "FROM lake_deletes() GROUP BY region, _lh_snapshot_id ORDER BY region, _lh_snapshot_id",
	                /*ordered=*/true);
	// Also select standard virtual column `filename` alongside custom constant virtual column.
	cluster.Compare("SELECT count(*), count(DISTINCT filename), sum(_lh_snapshot_id) FROM lake_deletes()");
	// Combined with pushed-down SQL WHERE filter on data column AND constant partition column (pruning US/APAC).
	cluster.Compare("SELECT region, grp, count(*), sum(id) FROM lake_deletes() "
	                "WHERE region = 'EU' AND grp IN (1, 3, 7) GROUP BY region, grp ORDER BY region, grp",
	                /*ordered=*/true);
	// Verify empty-after-delete partition produces 0 rows.
	REQUIRE(GetText(con, "SELECT count(*) FROM lake_deletes() WHERE region = 'APAC'") == "0");
}

TEST_CASE("Unsupported lakehouse features refuse cleanly in force mode and fall back in on mode (DSK-SOURCE-019)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("refuse_0.parquet");
	const auto f1 = dir.Path("refuse_1.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS id FROM range(0, 1000) t(i)) TO '" + f0 + "' (FORMAT parquet)");
	Run(con, "COPY (SELECT i::BIGINT AS id FROM range(1000, 2000) t(i)) TO '" + f1 + "' (FORMAT parquet)");

	auto base_spec = [&]() {
		auto s = make_shared_ptr<LakehouseTableSpec>();
		s->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		s->mapping = MultiFileColumnMappingMode::BY_NAME;
		s->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		return s;
	};

	SECTION("Inlined non-Parquet reader falls back to Coordinator") {
		auto spec = base_spec();
		spec->use_inlined_reader = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_inlined", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_inlined()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("non-Parquet or inlined"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT count(*) FROM lake_inlined()") == "2");
	}

	SECTION("Global RequiresExtraColumns (e.g. equality deletes / snapshot transforms) falls back") {
		auto spec = base_spec();
		spec->require_extra_columns = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_extra_cols", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_extra_cols()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("extra columns"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT count(*) FROM lake_extra_cols()") == "2000");
	}

	SECTION("Per-file local extra columns fall back") {
		auto spec = base_spec();
		spec->require_local_extra_columns = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_local_extra", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_local_extra()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("extra columns"));
	}

	SECTION("Non-constant custom virtual column falls back") {
		auto spec = base_spec();
		spec->add_custom_expr_virtual = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_expr_vcol", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id), sum(_lh_custom_row) FROM lake_expr_vcol()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("non-constant custom virtual column"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT count(*) FROM lake_expr_vcol() WHERE _lh_custom_row >= 0") == "2000");
	}

	SECTION("Encrypted Parquet file via OpenFileInfo encryption_key refuses to ship key") {
		auto spec = base_spec();
		spec->files[0].extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		spec->files[0].extended_info->options["encryption_key"] = Value("0123456789012345");
		RegisterLakehouseTable(cluster.Instance(0), "lake_enc_file", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_enc_file()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("encrypted"));
	}

	SECTION("Encrypted Parquet lakehouse table via encryption_config named parameter refuses to ship key") {
		Run(con, "SET GLOBAL force_mbedtls_unsafe = true");
		Run(con, "PRAGMA add_parquet_key('lh_k', '0123456789012345')");
		const auto enc_pq = dir.Path("refuse_enc.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS id FROM range(0, 100) t(i)) TO '" + enc_pq +
		             "' (FORMAT parquet, ENCRYPTION_CONFIG {footer_key: 'lh_k'})");
		auto spec = base_spec();
		spec->files = {OpenFileInfo(enc_pq)};
		spec->encryption_config_param = Value::STRUCT({{"footer_key", Value("lh_k")}});
		RegisterLakehouseTable(cluster.Instance(0), "lake_enc_cfg", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_enc_cfg()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("encrypted"));
	}

	SECTION("Relative file path resolves cleanly unless filename or hive_partitioning conflicts") {
		const auto hive_sub = dir.Path("p=1");
		std::filesystem::create_directories(hive_sub);
		const auto hive_f0 = hive_sub + "/part0.parquet";
		const auto hive_f1 = hive_sub + "/part1.parquet";
		Run(con, "COPY (SELECT i::BIGINT AS id FROM range(0, 100) t(i)) TO '" + hive_f0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT i::BIGINT AS id FROM range(100, 200) t(i)) TO '" + hive_f1 + "' (FORMAT parquet)");

		struct ScopedCurrentPath {
			std::filesystem::path prev;
			explicit ScopedCurrentPath(const std::filesystem::path &target) : prev(std::filesystem::current_path()) {
				std::filesystem::current_path(target);
			}
			~ScopedCurrentPath() {
				std::error_code ec;
				std::filesystem::current_path(prev, ec);
			}
		};
		ScopedCurrentPath cwd_guard(dir.Path());
		// Safe relative path without filename/hive_partitioning resolves to absolute path and runs on Workers.
		auto safe_rel = base_spec();
		safe_rel->files = {OpenFileInfo("refuse_0.parquet"), OpenFileInfo("refuse_1.parquet")};
		RegisterLakehouseTable(cluster.Instance(0), "lake_rel_safe", safe_rel);
		cluster.Compare("SELECT count(*), sum(id) FROM lake_rel_safe()");

		// Relative path with filename option stays on Coordinator.
		auto spec = base_spec();
		spec->files = {OpenFileInfo("refuse_0.parquet"), OpenFileInfo("refuse_1.parquet")};
		spec->filename_option = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_rel_filename", spec);
		const auto err =
		    cluster.FailDistributed("SELECT filename, count(*) FROM lake_rel_filename() GROUP BY filename");

		// Relative path inside p=1/ with hive_partitioning enabled changes parsed hive partitions -> refused.
		std::filesystem::current_path(hive_sub);
		auto hive_spec = base_spec();
		hive_spec->files = {OpenFileInfo("part0.parquet"), OpenFileInfo("part1.parquet")};
		hive_spec->hive_partitioning = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_rel_hive", hive_spec);
		const auto hive_err = cluster.FailDistributed("SELECT sum(id) FROM lake_rel_hive()");
		REQUIRE_THAT(err, Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		REQUIRE_THAT(hive_err, Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
	}

	SECTION("Single-file non-replicated lakehouse scan (SINGLE distribution) still freezes cleanly") {
		auto spec = base_spec();
		spec->files = {OpenFileInfo(f0)};
		spec->catalog_cardinality = 500000; // Above MAX_REPLICATED_ROWS, single row group -> SINGLE distribution
		RegisterLakehouseTable(cluster.Instance(0), "lake_single_nonrep", spec);
		cluster.Compare("SELECT count(*), sum(id) FROM lake_single_nonrep()");
	}

	SECTION("Custom lakehouse scan with non-serializable expression in filter stays on Coordinator") {
		auto spec = base_spec();
		RegisterLakehouseTable(cluster.Instance(0), "lake_expr_obs", spec);
		// Register a process-local scalar UDF (extra_function_info != nullptr) only on Coordinator; DuckDB pushes it
		// into PhysicalTableScan::table_filters, where PlaceFileScan's FindExpressionObstacle rejects it cleanly.
		ExtensionLoader loader(*cluster.Instance(0).instance, "test_local_udf");
		ScalarFunction local_pred("test_local_pred", {LogicalType::BIGINT}, LogicalType::BOOLEAN,
		                          [](DataChunk &args, ExpressionState &, Vector &result) {
			                          UnaryExecutor::Execute<int64_t, bool>(args.data[0], result, args.size(),
			                                                                [](int64_t v) { return v >= 0; });
		                          });
		local_pred.SetExtraFunctionInfo(make_shared_ptr<ScalarFunctionInfo>());
		loader.RegisterFunction(local_pred);
		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*) FROM lake_expr_obs() WHERE test_local_pred(id)"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("only registered in this process"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT count(*) FROM lake_expr_obs() WHERE test_local_pred(id)") == "2000");
	}
}

//===--------------------------------------------------------------------===//
// DSK-SOURCE-020 & DSK-IFACE-009: TLS-Gated Transaction-Scoped Secret Forwarding
//===--------------------------------------------------------------------===//

TEST_CASE("TLS cluster forwards only matching storage secrets scoped to Worker transaction (DSK-SOURCE-020, "
          "DSK-IFACE-009)",
          "[lakehouse][secrets]") {
	TestCertificates certs;
	TestDirectory dir;

	const string secret_key_id = "AKIA_TEST_KEY_ID_999";
	const string secret_token = "SUPER_SECRET_TOKEN_DO_NOT_LEAK_XYZ";
	const string remote_prefix = "s3://test-lakehouse/";

	// Write 3 Parquet files into the backing store of the virtual S3 filesystem.
	std::filesystem::create_directories(dir.Path("data"));
	{
		DuckDB prep(nullptr);
		Connection pcon(prep);
		for (idx_t i = 0; i < 3; i++) {
			Run(pcon,
			    StringUtil::Format("COPY (SELECT range AS id, range * 2 AS v FROM range(%d, %d)) TO '%s'", i * 1000,
			                       (i + 1) * 1000, dir.Path(StringUtil::Format("data/part_%d.parquet", i))));
		}
	}

	SECTION("mTLS forwards path-matched and named secrets, reaps after query, and omits unrelated secrets") {
		TestCluster cluster(3, 2, certs.Node());
		vector<shared_ptr<RemoteFsAudit>> audits;
		for (idx_t i = 0; i < 3; i++) {
			RegisterTestSecretType(cluster.Instance(i), "s3");
			RegisterTestSecretType(cluster.Instance(i), "catalog_db");
			auto audit = make_shared_ptr<RemoteFsAudit>();
			audits.push_back(audit);
			FileSystem::GetFileSystem(*cluster.Instance(i).instance)
			    .RegisterSubSystem(
			        make_uniq<SecretCheckingRemoteFS>(remote_prefix, dir.Path(), secret_key_id, secret_token, audit));
		}

		auto &coord = cluster.Coordinator();
		// Matching storage secret (by path scope).
		Run(coord, "CREATE SECRET s3_matching (TYPE s3, SCOPE 's3://test-lakehouse/', KEY_ID '" + secret_key_id +
		               "', SECRET '" + secret_token + "')");
		// Unrelated storage secret (different bucket scope) — must NOT be forwarded.
		Run(coord, "CREATE SECRET s3_other (TYPE s3, SCOPE 's3://unrelated-bucket/', KEY_ID 'OTHER_KEY', SECRET "
		           "'OTHER_SECRET')");
		// Non-storage secret (database password) — must NEVER be forwarded.
		Run(coord, "CREATE SECRET db_catalog_secret (TYPE catalog_db, SCOPE 's3://test-lakehouse/', KEY_ID 'dbuser', "
		           "SECRET 'DB_PASSWORD_NEVER_FORWARD')");

		// Register a lakehouse table over remote S3 paths (ONLY on Coordinator).
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(remote_prefix + "data/part_0.parquet"),
		               OpenFileInfo(remote_prefix + "data/part_1.parquet"),
		               OpenFileInfo(remote_prefix + "data/part_2.parquet")};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
		                MultiFileColumnDefinition("v", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "remote_lake", spec);

		// Verify EXPLAIN does NOT leak any secret value or key_id.
		const auto plan_text = GetPlan(*cluster.RunDistributed("EXPLAIN SELECT sum(id), sum(v) FROM remote_lake()"));
		REQUIRE_FALSE(StringUtil::Contains(plan_text, secret_token));
		REQUIRE_FALSE(StringUtil::Contains(plan_text, secret_key_id));

		// Run distributed query over mTLS.
		cluster.Compare("SELECT count(*), sum(id), sum(v) FROM remote_lake()");

		// Verify Workers authenticated against RemoteFS AND transaction secrets are completely GONE after query.
		REQUIRE((audits[1]->authenticated_opens + audits[2]->authenticated_opens) > 0);
		REQUIRE(audits[1]->rejected_opens == 0);
		REQUIRE(audits[2]->rejected_opens == 0);
		for (idx_t w = 1; w < 3; w++) {
			Connection wcon(cluster.Instance(w));
			REQUIRE(GetText(wcon, "SELECT count(*) FROM duckdb_secrets()") == "0");
		}

		// Now test explicit OpenFileInfo["secret"] name forwarding!
		Run(coord, "CREATE SECRET s3_explicit (TYPE s3, SCOPE 's3://test-lakehouse/', KEY_ID '" + secret_key_id +
		               "', SECRET '" + secret_token + "')");
		auto named_spec = make_shared_ptr<LakehouseTableSpec>(*spec);
		for (auto &f : named_spec->files) {
			f.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
			f.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = Value("s3_explicit");
		}
		RegisterLakehouseTable(cluster.Instance(0), "remote_lake_named", named_spec);
		cluster.Compare("SELECT count(*), sum(id) FROM remote_lake_named()");
		REQUIRE((!audits[1]->seen_secret_names.empty() || !audits[2]->seen_secret_names.empty()));

		// Disallowed non-storage secret named explicitly in OpenFileInfo["secret"] is NEVER forwarded.
		DistributedPlan dummy_plan;
		dummy_plan.secret_targets.push_back({remote_prefix + "data/part_0.parquet", "db_catalog_secret"});
		coord.context->RunFunctionInTransaction([&]() {
			REQUIRE(CollectQuerySecrets(*coord.context, certs.Node(), dummy_plan, "").empty());
			// Remote exchange spool URI is also matched for storage secret forwarding.
			DistributedPlan empty_plan;
			REQUIRE(CollectQuerySecrets(*coord.context, certs.Node(), empty_plan, remote_prefix + "spool").size() == 1);
		});

		// Remote COPY write with forwarded secrets + failed remote COPY cleanup using forwarded secrets!
		const string remote_out = remote_prefix + "out";
		Run(coord, "SET duckskein_execution = 'force'");
		REQUIRE(Rows(*cluster.RunDistributed("COPY (FROM remote_lake()) TO '" + remote_out +
		                                     "' (FORMAT parquet, PER_THREAD_OUTPUT)")) == vector<string> {"3000"});
		REQUIRE(SortedFilesUnder(dir.Path("out")).size() >= 3);

		// Failed remote COPY must clean up all remote files written by Workers.
		const string remote_fail_out = remote_prefix + "out_fail";
		const auto copy_err = cluster.FailDistributed(
		    "COPY (SELECT id, CASE WHEN id = 2999 THEN error('abort remote copy') ELSE v END AS v FROM remote_lake()) "
		    "TO '" +
		    remote_fail_out + "' (FORMAT parquet, PER_THREAD_OUTPUT)");
		REQUIRE_THAT(copy_err, Catch::Matchers::Contains("abort remote copy"));
		REQUIRE(SortedFilesUnder(dir.Path("out_fail")).empty());
	}

	SECTION("Plaintext cluster NEVER forwards secrets") {
		TestCluster cluster(3, 2); // No TLS certificates!
		for (idx_t i = 0; i < 3; i++) {
			RegisterTestSecretType(cluster.Instance(i), "s3");
			FileSystem::GetFileSystem(*cluster.Instance(i).instance)
			    .RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(remote_prefix, dir.Path(), secret_key_id,
			                                                         secret_token, make_shared_ptr<RemoteFsAudit>()));
		}
		auto &coord = cluster.Coordinator();
		Run(coord, "CREATE SECRET s3_plain (TYPE s3, SCOPE 's3://test-lakehouse/', KEY_ID '" + secret_key_id +
		               "', SECRET '" + secret_token + "')");
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(remote_prefix + "data/part_0.parquet"),
		               OpenFileInfo(remote_prefix + "data/part_1.parquet"),
		               OpenFileInfo(remote_prefix + "data/part_2.parquet")};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
		                MultiFileColumnDefinition("v", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "remote_lake_plain", spec);

		// Coordinator can freeze (it has the secret), but Workers do NOT receive it on plaintext and fail auth!
		const auto err = cluster.FailDistributed("SELECT sum(id) FROM remote_lake_plain()");
		REQUIRE_THAT(err, Catch::Matchers::Contains("missing or invalid storage secret"));
		REQUIRE_FALSE(StringUtil::Contains(err, secret_token));
	}

	SECTION("Worker refuses forwarded secrets without TLS and rejects malformed or disallowed secret blobs") {
		DuckDB db(nullptr);
		RegisterTestSecretType(db, "s3");
		RegisterTestSecretType(db, "catalog_db");
		Connection con(db);
		TransportSettings no_tls;
		TransportSettings with_tls = certs.Node();

		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, no_tls, {"dummy"}),
			                    Catch::Matchers::Contains("TLS_REQUIRED_FOR_SECRETS"));
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {"not-valid-binary"}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));

			// Build a valid serialized "catalog_db" secret and verify Worker rejects non-storage secret type.
			KeyValueSecret db_secret({"s3://"}, Identifier("catalog_db"), Identifier("config"), Identifier("db_bad"));
			db_secret.secret_map[Identifier("secret")] = Value("TOP_SECRET_DB_PASS");
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			db_secret.Serialize(serializer);
			serializer.End();
			const string db_blob(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
			try {
				InstallQuerySecrets(*con.context, with_tls, {db_blob});
				FAIL("expected disallowed secret type to throw");
			} catch (const std::exception &ex) {
				const string msg(ex.what());
				REQUIRE_THAT(msg, Catch::Matchers::Contains("MALFORMED_SECRET"));
				REQUIRE_FALSE(StringUtil::Contains(msg, "TOP_SECRET_DB_PASS"));
			}

			// Valid S3 secret with trailing garbage bytes must be rejected.
			KeyValueSecret s3_secret({"s3://"}, Identifier("s3"), Identifier("config"), Identifier("s3_ok"));
			s3_secret.secret_map[Identifier("secret")] = Value("TRAILING_SECRET_VALUE");
			MemoryStream s3_stream;
			BinarySerializer s3_ser(s3_stream);
			s3_ser.Begin();
			s3_secret.Serialize(s3_ser);
			s3_ser.End();
			const string bad_trailing =
			    string(const_char_ptr_cast(s3_stream.GetData()), s3_stream.GetPosition()) + "extra";
			try {
				InstallQuerySecrets(*con.context, with_tls, {bad_trailing});
				FAIL("expected trailing bytes to throw");
			} catch (const std::exception &ex) {
				const string msg(ex.what());
				REQUIRE_THAT(msg, Catch::Matchers::Contains("MALFORMED_SECRET"));
				REQUIRE_FALSE(StringUtil::Contains(msg, "TRAILING_SECRET_VALUE"));
			}
		});
	}
}

//===--------------------------------------------------------------------===//
// DSK-OPT-027: Catalog Statistics Preservation & Join Order
//===--------------------------------------------------------------------===//

TEST_CASE("Catalog cardinality and column statistics are preserved for distributed join planning (DSK-OPT-027)",
          "[lakehouse][join_order]") {
	TestTables fixture;
	auto &cluster = fixture.Cluster();
	auto &con = cluster.Coordinator();
	auto &dir = fixture.Directory();

	// Create 3 Parquet files for a lakehouse fact table and 3 files for a lakehouse dimension table.
	vector<OpenFileInfo> fact_files;
	vector<OpenFileInfo> dim_files;
	for (idx_t i = 0; i < 3; i++) {
		const auto fpath = dir.Path(StringUtil::Format("lh_fact_%d.parquet", i));
		const auto dpath = dir.Path(StringUtil::Format("lh_dim_%d.parquet", i));
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS k, 'f_' || range AS payload FROM range(%d, %d)) TO '%s' (FORMAT parquet)",
		             i * 10000, (i + 1) * 10000, fpath));
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS k, 'd_' || range AS label FROM range(%d, %d)) TO '%s' (FORMAT parquet)",
		             i * 200, (i + 1) * 200, dpath));
		fact_files.emplace_back(fpath);
		dim_files.emplace_back(dpath);
	}

	auto fact_spec = make_shared_ptr<LakehouseTableSpec>();
	fact_spec->files = fact_files;
	fact_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	fact_spec->schema = {MultiFileColumnDefinition("k", LogicalType::BIGINT),
	                     MultiFileColumnDefinition("payload", LogicalType::VARCHAR)};
	fact_spec->catalog_cardinality = 300000; // Catalog reports large fact table
	fact_spec->column_stats[0] = {Value::BIGINT(0), Value::BIGINT(299999), optional_idx(300000), true};

	auto dim_spec = make_shared_ptr<LakehouseTableSpec>();
	dim_spec->files = dim_files;
	dim_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	dim_spec->schema = {MultiFileColumnDefinition("k", LogicalType::BIGINT),
	                    MultiFileColumnDefinition("label", LogicalType::VARCHAR)};
	dim_spec->catalog_cardinality = 600; // Catalog reports small dimension table
	dim_spec->column_stats[0] = {Value::BIGINT(0), Value::BIGINT(599), optional_idx(600), true};

	RegisterLakehouseTable(cluster.Instance(0), "lh_fact", fact_spec);
	RegisterLakehouseTable(cluster.Instance(0), "lh_dim", dim_spec);

	// Verify join executes distributedly, picks broadcast for the small catalog-stats dimension (only 1 broadcast
	// exchange + 1 gather stage = 2 stages total!), and matches single-node results.
	const string query = "SELECT count(*), sum(f.k), max(d.label) FROM lh_fact() f JOIN lh_dim() d ON f.k = d.k";
	cluster.Compare(query);
	const auto sent = fixture.RowsSent(query);
	// Broadcast of lh_dim (600 rows) + gather of partial aggregates (3 workers -> 3 rows) = 2 stages!
	REQUIRE(sent.size() == 2);
	REQUIRE(std::find(sent.begin(), sent.end(), idx_t(600)) != sent.end());

	// Discriminating DSK-OPT-027 oracle: two tables pointing at the EXACT same 3 Parquet files, differing ONLY in
	// catalog-provided cardinality. Swapping which table has the small catalog cardinality MUST flip which side is
	// broadcast (`a` with 400 matching rows vs `b` with 600 matching rows)!
	auto same_small = make_shared_ptr<LakehouseTableSpec>();
	same_small->files = fact_files;
	same_small->mapping = MultiFileColumnMappingMode::BY_NAME;
	same_small->schema = {MultiFileColumnDefinition("k", LogicalType::BIGINT),
	                      MultiFileColumnDefinition("payload", LogicalType::VARCHAR)};
	same_small->catalog_cardinality = 500;

	auto same_large = make_shared_ptr<LakehouseTableSpec>(*same_small);
	same_large->catalog_cardinality = 5000000;

	RegisterLakehouseTable(cluster.Instance(0), "lh_same_a_small", same_small);
	RegisterLakehouseTable(cluster.Instance(0), "lh_same_b_large", same_large);
	RegisterLakehouseTable(cluster.Instance(0), "lh_same_a_large", same_large);
	RegisterLakehouseTable(cluster.Instance(0), "lh_same_b_small", same_small);

	const string q_a_small = "SELECT count(*) FROM lh_same_a_small() a JOIN lh_same_b_large() b ON a.k = b.k "
	                         "WHERE length(a.payload) <= 4 AND length(b.payload) <= 5";
	const string q_b_small = "SELECT count(*) FROM lh_same_a_large() a JOIN lh_same_b_small() b ON a.k = b.k "
	                         "WHERE length(a.payload) <= 4 AND length(b.payload) <= 5";
	cluster.Compare(q_a_small);
	cluster.Compare(q_b_small);
	const auto sent_a_small = fixture.RowsSent(q_a_small);
	const auto sent_b_small = fixture.RowsSent(q_b_small);
	// `a` has 100 rows matching length(payload) <= 4; `b` has 1000 rows matching length(payload) <= 5.
	REQUIRE(std::find(sent_a_small.begin(), sent_a_small.end(), idx_t(100)) != sent_a_small.end());
	REQUIRE(std::find(sent_b_small.begin(), sent_b_small.end(), idx_t(1000)) != sent_b_small.end());

	// Verify custom non-TableFunctionMultiFileData bind_data does not crash EstimateRowsByFileSize or CountRowGroups
	// and falls back cleanly under duckskein_execution = 'on' while refusing cleanly under 'force'.
	auto custom_bd_spec = make_shared_ptr<LakehouseTableSpec>(*dim_spec);
	custom_bd_spec->custom_non_tf_bind_data = true;
	RegisterLakehouseTable(cluster.Instance(0), "lh_custom_bd", custom_bd_spec);
	REQUIRE_THAT(cluster.FailDistributed("SELECT count(*), sum(k) FROM lh_custom_bd()"),
	             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
	                 Catch::Matchers::Contains("custom file reader interface"));
	Run(con, "SET duckskein_execution = 'on'");
	auto custom_on = Rows(*Run(con, "SELECT count(*), sum(k) FROM lh_custom_bd()"));
	Run(con, "SET duckskein_execution = 'off'");
	auto custom_off = Rows(*Run(con, "SELECT count(*), sum(k) FROM lh_custom_bd()"));
	REQUIRE(custom_on == custom_off);

	// Verify explicit_cardinality on read_parquet is preserved by EstimateRowsByFileSize.
	const auto pq_glob = dir.Path("lh_dim_*.parquet");
	cluster.Compare("SELECT count(*), sum(f.k) FROM read_parquet('" + dir.Path("lh_fact_*.parquet") +
	                "', explicit_cardinality = 500000) f JOIN read_parquet('" + pq_glob +
	                "', explicit_cardinality = 500) d ON f.k = d.k");

	// Directly verify CountRowGroups and EstimateRowsByFileSize edge cases (non-TF bind_data, CSV, empty file list).
	const auto csv_path = dir.Path("sample.csv");
	Run(con, "COPY (SELECT range AS k FROM range(0, 10)) TO '" + csv_path + "' (FORMAT csv, HEADER true)");
	con.context->RunFunctionInTransaction([&]() {
		auto find_scan = [](PhysicalOperator &root) -> PhysicalTableScan & {
			PhysicalOperator *cur = &root;
			while (cur->type != PhysicalOperatorType::TABLE_SCAN) {
				cur = &cur->children[0].get();
			}
			return cur->Cast<PhysicalTableScan>();
		};
		auto find_get = [](LogicalOperator &root) -> LogicalGet & {
			LogicalOperator *cur = &root;
			while (cur->type != LogicalOperatorType::LOGICAL_GET) {
				cur = cur->children[0].get();
			}
			return cur->Cast<LogicalGet>();
		};
		// Non-TableFunctionMultiFileData bind_data -> CountRowGroups safely returns 1.
		{
			Parser parser(*con.context);
			parser.ParseQuery("SELECT k FROM lh_custom_bd()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = find_scan(phys->Root());
			// Attach a dummy get_partition_stats so CountRowGroups reaches the dynamic_cast<TableFunctionMultiFileData>
			// check and returns 1 instead of crashing.
			scan.function.get_partition_stats = [](ClientContext &, GetPartitionStatsInput &) {
				return vector<PartitionStatistics> {};
			};
			REQUIRE(CountRowGroups(*con.context, scan, {OpenFileInfo(dim_files[0].path)}) == vector<idx_t> {1});
		}
		// CSV scan (underlying single-file function has no get_partition_stats) -> CountRowGroups returns 1.
		{
			Parser parser(*con.context);
			parser.ParseQuery("SELECT k FROM read_csv('" + csv_path + "')");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = find_scan(phys->Root());
			scan.function.get_partition_stats = [](ClientContext &, GetPartitionStatsInput &) {
				return vector<PartitionStatistics> {};
			};
			REQUIRE(CountRowGroups(*con.context, scan, {OpenFileInfo(csv_path)}) == vector<idx_t> {1});
		}
		// Empty file list in EstimateRowsByFileSize -> no-op, does not crash.
		{
			Parser parser(*con.context);
			parser.ParseQuery("SELECT k FROM read_parquet('" + pq_glob + "')");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto &get = find_get(*planner.plan);
			auto &mbd = get.bind_data->Cast<MultiFileBindData>();
			mbd.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {});
			REQUIRE_NOTHROW(EstimateRowsByFileSize(*con.context, get));
		}
	});
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-020 & DSK-WRITE-021: Distributed Lakehouse Writes & Atomic Commit
//===--------------------------------------------------------------------===//

TEST_CASE("Distributed COPY supports WRITTEN_FILE_STATISTICS and RETURN_COLUMN_TYPES (DSK-WRITE-020)",
          "[lakehouse][copy]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS id, range %% 4 AS p, 'v_' || range AS s FROM range(%d, %d)) TO '%s'",
		             i * 2000, (i + 1) * 2000, dir.Path(StringUtil::Format("src/%d.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	auto workers_write = [&](const string &sql) {
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		return StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy");
	};

	SECTION("COPY ... RETURN_STATS runs on Workers and returns exact per-file statistics") {
		const auto target = dir.Path("out_stats");
		const string sql = "COPY (FROM src) TO '" + target + "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)";
		REQUIRE(workers_write(sql));
		auto res = cluster.RunDistributed(sql);
		idx_t total_rows = 0;
		vector<string> reported_files;
		for (const auto &row : *res) {
			const auto path = row.GetValue<string>(0);
			const auto cnt = row.GetValue<idx_t>(1);
			const auto file_bytes = row.GetValue<idx_t>(2);
			REQUIRE(file_bytes > 0);
			reported_files.push_back(path);
			total_rows += cnt;
		}
		std::sort(reported_files.begin(), reported_files.end());
		REQUIRE(total_rows == 12000);
		REQUIRE(reported_files.size() >= 3);
		REQUIRE(reported_files == SortedFilesUnder(target));
	}

	SECTION("COPY ... RETURN_STATS + RETURN_COLUMN_TYPES normalizes partial-empty and 0-row outputs") {
		// Query with PARTITION_BY where only 1 Worker gets a row (the other 2 emit NULL-filename ReturnNoFileStatistics
		// rows, which DistributedCopy must filter out when any real file was written).
		const auto target_partial = dir.Path("out_stats_partial");
		const string partial_sql = "COPY (SELECT id, p, s FROM src WHERE id = 0) TO '" + target_partial +
		                           "' (FORMAT parquet, PARTITION_BY (p), RETURN_STATS, RETURN_COLUMN_TYPES)";
		REQUIRE(workers_write(partial_sql));
		auto partial_res = cluster.RunDistributed(partial_sql);
		idx_t partial_rows = 0;
		idx_t file_count = 0;
		for (const auto &row : *partial_res) {
			// No spurious NULL-filename row from empty Workers!
			REQUIRE_FALSE(row.GetBaseValue(0).IsNull());
			partial_rows += row.GetValue<idx_t>(1);
			REQUIRE_FALSE(row.GetBaseValue(7).IsNull()); // columns column
			file_count++;
		}
		REQUIRE(partial_rows == 1);
		REQUIRE(file_count == 1);

		// 0-row PARTITION_BY query emits exactly 1 ReturnNoFileStatistics row with columns metadata.
		const auto target_empty = dir.Path("out_stats_empty");
		const string empty_sql = "COPY (SELECT id, p, s FROM src WHERE id < 0) TO '" + target_empty +
		                         "' (FORMAT parquet, PARTITION_BY (p), RETURN_STATS, RETURN_COLUMN_TYPES)";
		REQUIRE(workers_write(empty_sql));
		auto empty_res = cluster.RunDistributed(empty_sql);
		idx_t empty_row_count = 0;
		for (const auto &row : *empty_res) {
			REQUIRE(row.GetBaseValue(0).IsNull());
			REQUIRE(row.GetValue<idx_t>(1) == 0);
			REQUIRE_FALSE(row.GetBaseValue(7).IsNull());
			empty_row_count++;
		}
		REQUIRE(empty_row_count == 1);
		REQUIRE(SortedFilesUnder(target_empty).empty());
	}

	SECTION("COPY ... RETURN_COLUMN_TYPES and RETURN_FILES + RETURN_COLUMN_TYPES") {
		const auto t1 = dir.Path("out_col_types");
		const string s1 = "COPY (FROM src) TO '" + t1 + "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_COLUMN_TYPES)";
		REQUIRE(workers_write(s1));
		auto r1 = cluster.RunDistributed(s1);
		REQUIRE(r1->ColumnCount() == 2);
		for (const auto &row : *r1) {
			REQUIRE(row.GetValue<idx_t>(0) == 12000);
			REQUIRE_FALSE(row.GetBaseValue(1).IsNull());
		}

		const auto t2 = dir.Path("out_files_col_types");
		const string s2 =
		    "COPY (FROM src) TO '" + t2 + "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_FILES, RETURN_COLUMN_TYPES)";
		REQUIRE(workers_write(s2));
		auto r2 = cluster.RunDistributed(s2);
		REQUIRE(r2->ColumnCount() == 3);
		for (const auto &row : *r2) {
			REQUIRE(row.GetValue<idx_t>(0) == 12000);
			REQUIRE(ListValue::GetChildren(row.GetBaseValue(1)).size() >= 3);
			REQUIRE_FALSE(row.GetBaseValue(2).IsNull());
		}
	}

	SECTION("Directly constructed encrypted PhysicalCopyToFile is rejected by CanSplitCopy") {
		Run(con, "PRAGMA add_parquet_key('k1', '0123456789012345')");
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("COPY (FROM src) TO '" + dir.Path("enc_out") +
			                  "' (FORMAT parquet, PER_THREAD_OUTPUT, ENCRYPTION_CONFIG {footer_key: 'k1'})");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &copy_op = phys->Root().Cast<PhysicalCopyToFile>();
			REQUIRE_FALSE(CanSplitCopy(copy_op));

			// Also verify CanSplitCopy handles null bind_data and invalid return_type cleanly.
			copy_op.bind_data.reset();
			REQUIRE(CanSplitCopy(copy_op));
			copy_op.return_type = static_cast<CopyFunctionReturnType>(99);
			REQUIRE_FALSE(CanSplitCopy(copy_op));
		});
	}

	SECTION("DistributedCopy::Sink filters mixed non-null/null statistics chunks and ignores empty chunks") {
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("COPY (FROM src) TO '" + dir.Path("sink_unit") +
			                  "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS, RETURN_COLUMN_TYPES)");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &copy_op = phys->Root().Cast<PhysicalCopyToFile>();
			auto &dcopy = phys->Make<DistributedCopy>(copy_op, "unit_tag");
			auto gstate = dcopy.GetGlobalSinkState(*con.context);
			ThreadContext thread_ctx(*con.context);
			ExecutionContext exec_ctx(*con.context, thread_ctx, nullptr);
			auto lstate = dcopy.GetLocalSinkState(exec_ctx);
			InterruptState interrupt;
			OperatorSinkInput sink_in {*gstate, *lstate, interrupt};

			// Empty 0-row chunk is a no-op.
			DataChunk empty_chunk;
			empty_chunk.Initialize(*con.context, dcopy.types);
			REQUIRE(dcopy.Sink(exec_ctx, empty_chunk, sink_in) == SinkResultType::NEED_MORE_INPUT);

			// Mixed chunk: row 0 has a real filename, row 1 has NULL filename (ReturnNoFileStatistics).
			DataChunk mixed;
			mixed.Initialize(*con.context, dcopy.types);
			mixed.SetChildCardinality(2);
			for (idx_t c = 0; c < dcopy.types.size(); c++) {
				mixed.data[c].SetValue(0, Value(dcopy.types[c]));
				mixed.data[c].SetValue(1, Value(dcopy.types[c]));
			}
			mixed.data[0].SetValue(0, Value(dir.Path("sink_unit/f0.parquet")));
			mixed.data[1].SetValue(0, Value::BIGINT(42));
			mixed.data[1].SetValue(1, Value::BIGINT(0));
			REQUIRE(dcopy.Sink(exec_ctx, mixed, sink_in) == SinkResultType::NEED_MORE_INPUT);

			// Verify GetData emits ONLY the 1 non-null row with exact filename & count!
			dcopy.sink_state = std::move(gstate);
			auto src_gstate = dcopy.GetGlobalSourceState(*con.context);
			auto src_lstate = dcopy.GetLocalSourceState(exec_ctx, *src_gstate);
			OperatorSourceInput src_in {*src_gstate, *src_lstate, interrupt};
			DataChunk out;
			out.Initialize(*con.context, dcopy.types);
			REQUIRE(dcopy.GetData(exec_ctx, out, src_in) == SourceResultType::HAVE_MORE_OUTPUT);
			REQUIRE(out.size() == 1);
			REQUIRE(out.GetValue(0, 0).GetValue<string>() == dir.Path("sink_unit/f0.parquet"));
			REQUIRE(out.GetValue(1, 0).GetValue<int64_t>() == 42);
			out.Reset();
			REQUIRE(dcopy.GetData(exec_ctx, out, src_in) == SourceResultType::FINISHED);
			REQUIRE(out.size() == 0);
		});
	}

	SECTION("HasSerializedEncryptionConfig handles all primitive Serializer types and nullable fields") {
		REQUIRE_FALSE(HasSerializedEncryptionConfig([](Serializer &s) {
			s.WriteProperty<bool>(1, "b", true);
			s.WriteProperty<uint8_t>(2, "u8", 1);
			s.WriteProperty<int8_t>(3, "i8", -1);
			s.WriteProperty<uint16_t>(4, "u16", 2);
			s.WriteProperty<int16_t>(5, "i16", -2);
			s.WriteProperty<uint32_t>(6, "u32", 3);
			s.WriteProperty<int32_t>(7, "i32", -3);
			s.WriteProperty<uint64_t>(8, "u64", 4);
			s.WriteProperty<int64_t>(9, "i64", -4);
			s.WriteProperty<hugeint_t>(10, "hi", hugeint_t(5));
			s.WriteProperty<uhugeint_t>(11, "uhi", uhugeint_t(6));
			s.WriteProperty<float>(12, "f", 1.5f);
			s.WriteProperty<double>(13, "d", 2.5);
			s.WriteProperty<string_t>(14, "st", string_t("abc"));
			s.WriteProperty<string>(15, "str", string("xyz"));
			s.WriteProperty<const char *>(16, "cstr", "lit");
			const uint8_t raw[2] = {1, 2};
			s.WriteProperty(17, "blob", raw, 2);
			s.WriteProperty<shared_ptr<int>>(18, "encryption_config", shared_ptr<int>(nullptr));
		}));
		REQUIRE(HasSerializedEncryptionConfig([](Serializer &s) {
			auto present = make_shared_ptr<int>(7);
			s.WriteProperty<shared_ptr<int>>(18, "encryption_config", present);
		}));
	}
}

TEST_CASE(
    "Two-phase lakehouse write commits atomically and cleans up orphans on failure (DSK-WRITE-020, DSK-WRITE-021)",
    "[lakehouse][copy]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	auto catalog = make_shared_ptr<SimulatedCatalogState>();
	AttachSimulatedLakehouseCommit(cluster.Instance(0), catalog);

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS id, range %% 4 AS p, 'row_' || range AS s FROM range(%d, %d)) TO '%s'",
		             i * 3000, (i + 1) * 3000, dir.Path(StringUtil::Format("src/%d.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	// Pre-populate the lakehouse table directory with a committed v1 data file that must NEVER be harmed.
	const auto table_dir = dir.Path("lake_table");
	std::filesystem::create_directories(table_dir);
	const auto committed_v1 = table_dir + "/committed_v1.parquet";
	Run(con, "COPY (SELECT -1::BIGINT AS id, 0::BIGINT AS p, 'v1' AS s) TO '" + committed_v1 + "' (FORMAT parquet)");

	const string write_sql =
	    "COPY (FROM src) TO '" + table_dir +
	    "' (FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN 'lake_{uuid}', OVERWRITE_OR_IGNORE, RETURN_STATS, "
	    "FIELD_IDS {id: 1, p: 2, s: 3})";

	SECTION("Parallel Workers write Parquet files with FIELD_IDS and Coordinator commits atomically") {
		catalog->active = true;
		const auto plan = GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + write_sql));
		REQUIRE(StringUtil::Contains(plan, "SIMULATED_LAKEHOUSE_COMMIT"));
		REQUIRE(StringUtil::Contains(plan, "DISTRIBUTED_COPY"));

		auto write_res = cluster.RunDistributed(write_sql);
		idx_t returned_rows = 0;
		for (const auto &row : *write_res) {
			returned_rows += row.GetValue<idx_t>(1);
		}
		REQUIRE(returned_rows == 18000);
		catalog->active = false;

		REQUIRE(catalog->committed_rows == 18000);
		REQUIRE(catalog->committed_files.size() >= 3);
		REQUIRE(std::filesystem::exists(committed_v1));
		// Verify every committed file has the exact FIELD_IDS and total rows match single-node.
		Run(con, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(con, "SELECT count(*), sum(id) FROM read_parquet('" + table_dir + "/lake_*.parquet')") ==
		        "18000 | 161991000");
		REQUIRE(GetText(con, "SELECT count(DISTINCT field_id) FROM parquet_schema('" + table_dir +
		                         "/lake_*.parquet') WHERE field_id IS NOT NULL") == "3");
	}

	SECTION("Parent commit operator failure deletes all newly written files while preserving committed v1") {
		catalog->active = true;
		catalog->fail_in_finalize = true;
		const auto err = cluster.FailDistributed(write_sql);
		catalog->active = false;
		catalog->fail_in_finalize = false;

		REQUIRE_THAT(err, Catch::Matchers::Contains("simulated lakehouse snapshot conflict"));
		REQUIRE(catalog->committed_files.empty());
		// Every newly written lake_*.parquet file MUST be gone; committed_v1.parquet MUST remain intact!
		REQUIRE(SortedFilesUnder(table_dir) == vector<string> {committed_v1});
	}

	SECTION("Explicit transaction ROLLBACK cleans up newly written lakehouse files while COMMIT keeps them") {
		catalog->active = true;
		Run(con, "BEGIN");
		auto rb_res = cluster.RunDistributed(write_sql);
		REQUIRE(rb_res->RowCount() >= 3);
		REQUIRE(SortedFilesUnder(table_dir).size() >= 4);
		Run(con, "ROLLBACK");
		REQUIRE(SortedFilesUnder(table_dir) == vector<string> {committed_v1});

		Run(con, "BEGIN");
		auto cm_res = cluster.RunDistributed(write_sql);
		REQUIRE(cm_res->RowCount() >= 3);
		Run(con, "COMMIT");
		catalog->active = false;
		REQUIRE(SortedFilesUnder(table_dir).size() >= 4);
		REQUIRE(std::filesystem::exists(committed_v1));
	}

	SECTION("Lost Worker mid-write cleans up all partial files while preserving committed v1") {
		catalog->active = true;
		Connection observer(cluster.Instance(0));
		const string heavy_write =
		    "COPY (SELECT x.id, x.p, y.s FROM src x JOIN src y USING (p) JOIN src z USING (p)) TO '" + table_dir +
		    "' (FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN 'lake_{uuid}', OVERWRITE_OR_IGNORE, RETURN_STATS, "
		    "ROW_GROUP_SIZE 2048, FILE_SIZE_BYTES '1MB')";
		Run(con, "SET duckskein_execution = 'force'");
		BackgroundQuery running(con, heavy_write);
		while (running.IsRunning() && SortedFilesUnder(table_dir).size() < 6) {
			std::this_thread::yield();
		}
		Connection remote(cluster.Instance(1));
		Run(remote, "CALL duckskein_stop_worker()");
		REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains("WORKER_LOST"));
		while (GetText(observer, "SELECT sum(active_queries) FROM duckskein_workers()") != "0") {
			std::this_thread::yield();
		}
		catalog->active = false;
		REQUIRE(SortedFilesUnder(table_dir) == vector<string> {committed_v1});
	}
}

//===--------------------------------------------------------------------===//
// DSK-IR-009: SnapshotScan & Secret Wire Codec Hardening / Fuzzing
//===--------------------------------------------------------------------===//

TEST_CASE("Malformed and mutated SnapshotScan plans and StartQueryMessage secrets fail cleanly (DSK-IR-009)",
          "[lakehouse][fuzz]") {
	TestCluster cluster(1, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("fuzz_0.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS id, 'x' AS s FROM range(0, 100) t(i)) TO '" + f0 + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(f0)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
	spec->positional_deletes[0] = {1, 5, 9};
	spec->constant_columns[0] = {{1, Value("const_s")}};
	RegisterLakehouseTable(cluster.Instance(0), "lake_fuzz", spec);

	string valid_plan;
	con.context->RunFunctionInTransaction([&]() {
		Parser parser(*con.context);
		parser.ParseQuery("SELECT id, s FROM lake_fuzz()");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
		auto &scan = phys->Root().Cast<PhysicalTableScan>();
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
		REQUIRE(obstacle.empty());
		auto list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan.function = frozen.function;
		scan.bind_data = MakeSnapshotBindData(frozen, list);
		// Exercise SnapshotMultiFileReader::Copy via MultiFileBindData::Copy.
		REQUIRE(scan.bind_data->Copy() != nullptr);
		valid_plan = EncodePlan(*con.context, scan);

		// Clean round-trip decode succeeds.
		PhysicalPlan restored(Allocator::Get(*con.context));
		REQUIRE_NOTHROW(DecodePlan(*con.context, valid_plan, restored));

		// Trailing bytes fail cleanly.
		PhysicalPlan extra(Allocator::Get(*con.context));
		REQUIRE_THROWS_AS(DecodePlan(*con.context, valid_plan + "X", extra), SerializationException);

		// Mutate valid snapshot plan bytes and verify no crash or INTERNAL error.
		std::mt19937_64 rng(42);
		for (idx_t iter = 0; iter < 400; iter++) {
			string damaged = valid_plan;
			const idx_t pos = rng() % damaged.size();
			if (iter % 3 == 0) {
				damaged.resize(pos);
			} else {
				damaged[pos] = static_cast<char>(damaged[pos] ^ (1 << (rng() % 8)));
			}
			try {
				PhysicalPlan p(Allocator::Get(*con.context));
				DecodePlan(*con.context, damaged, p);
			} catch (const std::exception &ex) {
				const ErrorData err(ex);
				REQUIRE(err.Type() != ExceptionType::INTERNAL);
				REQUIRE(err.Type() != ExceptionType::FATAL);
			}
		}

		// Targeted validation errors in DeserializeSnapshotScan: inverted row_groups, unsorted deleted_rows,
		// empty file path, invalid mapping mode, mismatched types/names.
		auto test_bad_bind = [&](const std::function<void(FrozenSnapshotScan &)> &corrupt) {
			FrozenSnapshotScan bad = frozen;
			corrupt(bad);
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(bad, part_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored_bad(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored_bad), SerializationException);
		};
		test_bad_bind([](FrozenSnapshotScan &b) { b.entries[0].file.path.clear(); });
		test_bad_bind([](FrozenSnapshotScan &b) { b.entries[0].file.row_groups = RowGroupRange {5, 2}; });
		test_bad_bind([](FrozenSnapshotScan &b) { b.entries[0].deleted_rows = {5, 5}; });
		test_bad_bind([](FrozenSnapshotScan &b) { b.entries[0].deleted_rows = {9, 3}; });
		test_bad_bind([](FrozenSnapshotScan &b) { b.types.pop_back(); });
		test_bad_bind(
		    [](FrozenSnapshotScan &b) { b.reader_bind.mapping = static_cast<MultiFileColumnMappingMode>(99); });

		// TryFreezeSnapshotScan cleanly rejects non-MultiFileBindData scans (e.g. range()).
		{
			Parser parser(*con.context);
			parser.ParseQuery("SELECT * FROM range(10)");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &range_scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan unused;
			string range_obstacle;
			REQUIRE_FALSE(TryFreezeSnapshotScan(*con.context, range_scan, unused, range_obstacle));
			REQUIRE_FALSE(range_obstacle.empty());
		}

		// TryFreezeSnapshotScan cleanly reports missing registration when parquet_scan is not loaded.
		{
			DBConfig no_ext_cfg;
			no_ext_cfg.options.load_extensions = false;
			DuckDB bare_db(nullptr, &no_ext_cfg);
			Connection bare_con(bare_db);
			bare_con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT id, s FROM lake_fuzz()");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
				auto &bare_scan = phys->Root().Cast<PhysicalTableScan>();
				FrozenSnapshotScan unused;
				string bare_obstacle;
				REQUIRE_FALSE(TryFreezeSnapshotScan(*bare_con.context, bare_scan, unused, bare_obstacle));
				REQUIRE_THAT(bare_obstacle, Catch::Matchers::Contains("not registered"));
			});
		}

		// DeserializeSnapshotScan rejects a BoundTableFunction lacking TableFunctionMultiFileInfo.
		{
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			scan.function.serialize(serializer, scan.bind_data, scan.function);
			serializer.End();
			MemoryStream read_stream(stream.GetData(), stream.GetPosition());
			BinaryDeserializer deserializer(read_stream);
			deserializer.Begin();
			BoundTableFunction bad_fn = frozen.function;
			bad_fn.function_info.reset();
			REQUIRE_THROWS_AS(scan.function.deserialize(deserializer, bad_fn), SerializationException);
		}
	});

	// StartQueryMessage with serialized_secrets round-trips cleanly and survives truncation/mutation.
	StartQueryMessage msg;
	msg.query_id = "q";
	msg.build_id = LocalBuildId();
	msg.position = 0;
	msg.workers = {"127.0.0.1:9000"};
	msg.serialized_secrets = {"blob1", "blob2"};
	const auto encoded = EncodeMessage(msg);
	auto payload = Allocator::DefaultAllocator().Allocate(encoded->GetPosition());
	memcpy(payload.get(), encoded->GetData(), encoded->GetPosition());
	const auto decoded = DecodeMessage<StartQueryMessage>(payload);
	REQUIRE(decoded.serialized_secrets == msg.serialized_secrets);
}

//===--------------------------------------------------------------------===//
// Snapshot Scan, Secret Forwarding, and Transactional Copy Hardening Tests
//===--------------------------------------------------------------------===//

TEST_CASE("SnapshotMultiFileReader preserves per-file deletes and constants under DynamicFilterPushdown "
          "(DSK-SOURCE-018, DSK-SOURCE-019)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("p=0"));
	std::filesystem::create_directories(dir.Path("p=1"));
	vector<OpenFileInfo> files;
	for (idx_t i = 0; i < 6; i++) {
		const idx_t part = i % 2;
		const auto path = dir.Path(StringUtil::Format("p=%llu/f%llu.parquet", part, i));
		Run(con, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
		                            i * 1000, (i + 1) * 1000, path));
		files.emplace_back(path);
	}
	const auto dim_path = dir.Path("dim_p.parquet");
	Run(con, "COPY (SELECT '1'::VARCHAR AS p) TO '" + dim_path + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = files;
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->hive_partitioning = true;
	MultiFileColumnDefinition col_id("id", LogicalType::BIGINT);
	MultiFileColumnDefinition col_tag("tag", LogicalType::VARCHAR);
	col_tag.default_expression = ConstantExpression::FromValue(Value("DEFAULT"));
	spec->schema = {std::move(col_id), std::move(col_tag)};
	for (idx_t i = 0; i < 6; i++) {
		if (i % 2 == 0) {
			for (idx_t r = 0; r < 500; r++) {
				spec->positional_deletes[i].push_back(r);
			}
			spec->constant_columns[i] = {{1, Value("PRUNED_BAD")}};
		} else {
			spec->constant_columns[i] = {{1, Value("SURVIVING_GOOD")}};
		}
	}
	RegisterLakehouseTable(cluster.Instance(0), "lake_dyn_prune", spec);

	// Dynamic filter pushdown from hash join prunes p=0 files on each Worker!
	// Surviving files are i=1,3,5 (3000 rows, sum(id) = 10498500, tag = 'SURVIVING_GOOD').
	const string sql = "SELECT l.tag, count(*), sum(l.id) FROM lake_dyn_prune() l "
	                   "JOIN read_parquet('" +
	                   dim_path + "') d ON l.p = d.p GROUP BY l.tag ORDER BY l.tag";
	cluster.Compare(sql, /*ordered=*/true);
	auto dist = cluster.RunDistributed(sql);
	REQUIRE(Rows(*dist) == vector<string> {"SURVIVING_GOOD | 3000 | 10498500"});
}

TEST_CASE("TryFreezeSnapshotScan preserves original file_index when earlier files are skipped (DSK-SOURCE-018)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	vector<OpenFileInfo> files;
	for (idx_t i = 0; i < 4; i++) {
		const auto path = dir.Path(StringUtil::Format("fidx_%llu.parquet", i));
		Run(con, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
		                            i * 1000, (i + 1) * 1000, path));
		files.emplace_back(path);
	}
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = files;
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	MultiFileColumnDefinition col_id("id", LogicalType::BIGINT);
	MultiFileColumnDefinition col_reg("region", LogicalType::VARCHAR);
	col_reg.default_expression = ConstantExpression::FromValue(Value("NONE"));
	spec->schema = {std::move(col_id), std::move(col_reg)};
	spec->constant_columns[0] = {{1, Value("US")}};
	spec->constant_columns[1] = {{1, Value("EU")}};
	spec->constant_columns[2] = {{1, Value("APAC")}};
	spec->constant_columns[3] = {{1, Value("EU")}};
	RegisterLakehouseTable(cluster.Instance(0), "lake_fidx", spec);

	cluster.Compare("SELECT file_index, count(*), sum(id) FROM lake_fidx() WHERE file_index = 1 GROUP BY file_index",
	                /*ordered=*/true);
	cluster.Compare("SELECT file_index, count(*), sum(id) FROM lake_fidx() WHERE region = 'EU' "
	                "GROUP BY file_index ORDER BY file_index",
	                /*ordered=*/true);
}

TEST_CASE("Remote OVERWRITE commit, remote ROLLBACK cleanup, and remote spool authentication "
          "(DSK-SOURCE-020, DSK-WRITE-019, DSK-WRITE-021)",
          "[lakehouse][secrets]") {
	TestCertificates certs;
	TestDirectory dir;
	const string key_id = "KEY_PROBE";
	const string secret_val = "SECRET_PROBE_VAL";
	const string prefix = "s3://probe-bucket/";

	std::filesystem::create_directories(dir.Path("data"));
	{
		DuckDB prep(nullptr);
		Connection pcon(prep);
		for (idx_t i = 0; i < 3; i++) {
			Run(pcon, StringUtil::Format(
			              "COPY (SELECT range AS id, range * 2 AS v FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
			              i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("data/p_%llu.parquet", i))));
		}
	}

	TestCluster cluster(3, 2, certs.Node());
	vector<shared_ptr<RemoteFsAudit>> audits;
	for (idx_t i = 0; i < 3; i++) {
		RegisterTestSecretType(cluster.Instance(i), "s3");
		auto audit = make_shared_ptr<RemoteFsAudit>();
		audits.push_back(audit);
		FileSystem::GetFileSystem(*cluster.Instance(i).instance)
		    .RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(prefix, dir.Path(), key_id, secret_val, audit,
		                                                         /*require_dir_secret=*/true));
	}
	auto &coord = cluster.Coordinator();
	Run(coord, "CREATE SECRET s3_probe (TYPE s3, SCOPE 's3://probe-bucket/', KEY_ID '" + key_id + "', SECRET '" +
	               secret_val + "')");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(prefix + "data/p_0.parquet"), OpenFileInfo(prefix + "data/p_1.parquet"),
	               OpenFileInfo(prefix + "data/p_2.parquet")};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
	                MultiFileColumnDefinition("v", LogicalType::BIGINT)};
	RegisterLakehouseTable(cluster.Instance(0), "remote_probe", spec);

	SECTION("Auto-commit remote OVERWRITE removes replaced files without invalidating DB") {
		std::filesystem::create_directories(dir.Path("ow_out"));
		const auto old_local = dir.Path("ow_out/old.parquet");
		{
			DuckDB prep(nullptr);
			Connection pcon(prep);
			Run(pcon, "COPY (SELECT 1::BIGINT AS id, 2::BIGINT AS v) TO '" + old_local + "' (FORMAT parquet)");
		}
		REQUIRE(std::filesystem::exists(old_local));
		Run(coord, "SET duckskein_execution = 'force'");
		auto res = coord.Query("COPY (FROM remote_probe()) TO '" + prefix +
		                       "ow_out' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)");
		INFO((res->HasError() ? res->GetError() : string()));
		REQUIRE_FALSE(res->HasError());
		REQUIRE_FALSE(std::filesystem::exists(old_local));
		REQUIRE(SortedFilesUnder(dir.Path("ow_out")).size() >= 3);
		// DB must still be valid!
		REQUIRE(GetText(coord, "SELECT 1") == "1");
	}

	SECTION("Remote ROLLBACK cleans up newly written Parquet files via forwarded secrets") {
		Run(coord, "SET duckskein_execution = 'force'");
		Run(coord, "BEGIN");
		auto res = coord.Query("COPY (FROM remote_probe()) TO '" + prefix +
		                       "rb_out' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)");
		INFO((res->HasError() ? res->GetError() : string()));
		REQUIRE_FALSE(res->HasError());
		REQUIRE(SortedFilesUnder(dir.Path("rb_out")).size() >= 3);
		Run(coord, "ROLLBACK");
		REQUIRE(SortedFilesUnder(dir.Path("rb_out")).empty());
		REQUIRE_FALSE(std::filesystem::exists(dir.Path("rb_out")));
		REQUIRE(audits[0]->rejected_opens == 0);
	}

	SECTION("Remote spooled exchange authenticates with forwarded transaction secrets") {
		Run(coord, "SET duckskein_exchange_mode = 'object_store'");
		Run(coord, "SET duckskein_exchange_spool_uri = '" + prefix + "spool'");
		cluster.Compare("SELECT id % 7 AS g, count(*), sum(v) FROM remote_probe() GROUP BY g ORDER BY g",
		                /*ordered=*/true);
		REQUIRE(audits[1]->rejected_opens == 0);
		REQUIRE(audits[2]->rejected_opens == 0);
	}
}

TEST_CASE("Transactional OVERWRITE defers old file deletion and non-invalidating errors preserve prior COPY "
          "(DSK-WRITE-021)",
          "[lakehouse][copy]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format("COPY (SELECT range AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
		                            i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	SECTION("BEGIN; COPY (OVERWRITE, RETURN_STATS); ROLLBACK preserves pre-existing files") {
		const auto target = dir.Path("tx_ow");
		std::filesystem::create_directories(target);
		const auto old_file = target + "/old.parquet";
		Run(con, "COPY (SELECT -1::BIGINT AS id) TO '" + old_file + "' (FORMAT parquet)");

		Run(con, "BEGIN");
		auto res = cluster.RunDistributed("COPY (FROM src) TO '" + target +
		                                  "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE, RETURN_STATS)");
		REQUIRE(res->RowCount() >= 3);
		// Old file MUST still exist until COMMIT!
		REQUIRE(std::filesystem::exists(old_file));
		Run(con, "ROLLBACK");
		REQUIRE(SortedFilesUnder(target) == vector<string> {old_file});
	}

	SECTION("Non-invalidating error in Statement 2 does not wipe Statement 1 pending COPY") {
		const auto target = dir.Path("tx_survive");
		Run(con, "SET default_transaction_invalidation_policy = 'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'");
		Run(con, "BEGIN");
		auto res = cluster.RunDistributed("COPY (FROM src) TO '" + target +
		                                  "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)");
		REQUIRE(res->RowCount() >= 3);
		const auto written = SortedFilesUnder(target);
		REQUIRE(written.size() >= 3);
		// Non-invalidating CatalogException in Statement 2:
		auto bad = con.Query("SELECT * FROM nonexistent_table_survive");
		REQUIRE(bad->HasError());
		// Transaction is still valid and commits!
		Run(con, "COMMIT");
		REQUIRE(SortedFilesUnder(target) == written);
	}
}

TEST_CASE("Per-file encryption options, built-in non-Parquet scans, and COW ExtendedOpenFileInfo (DSK-SOURCE-018)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	SECTION("Per-file encryption_config injected by CreateReader refuses cleanly via InspectFileOptions") {
		Run(con, "SET GLOBAL force_mbedtls_unsafe = true");
		Run(con, "PRAGMA add_parquet_key('custom_k', '0123456789012345')");
		const auto enc_pq = dir.Path("custom_enc.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS id FROM range(0, 100) t(i)) TO '" + enc_pq +
		             "' (FORMAT parquet, ENCRYPTION_CONFIG {footer_key: 'custom_k'})");
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(enc_pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		spec->per_file_named_params = [](idx_t) {
			named_argument_map_t params;
			params[Identifier("encryption_config")] = Value::STRUCT({{"footer_key", Value("custom_k")}});
			return params;
		};
		RegisterLakehouseTable(cluster.Instance(0), "lake_custom_enc", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_custom_enc()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("encrypted"));
	}

	SECTION("Parquet named_parameters and InspectSerializedParquetOptions flags are preserved and validated") {
		const auto f0 = dir.Path("bas_0.parquet");
		const auto f1 = dir.Path("bas_1.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS id, encode('\xC3\xA9_' || i) AS b FROM range(0, 500) t(i)) TO '" + f0 +
		             "' (FORMAT parquet)");
		Run(con, "COPY (SELECT i::BIGINT AS id, encode('\xC3\xA9_' || i) AS b FROM range(500, 1000) t(i)) TO '" + f1 +
		             "' (FORMAT parquet)");
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
		                MultiFileColumnDefinition("b", LogicalType::VARCHAR)};
		spec->parquet_options[Identifier("binary_as_string")] = Value::BOOLEAN(true);
		RegisterLakehouseTable(cluster.Instance(0), "lake_custom_bas", spec);
		cluster.Compare("SELECT count(*), min(b), max(b) FROM lake_custom_bas()");
		auto dist = cluster.RunDistributed("SELECT min(b) FROM lake_custom_bas()");
		REQUIRE(Rows(*dist) == vector<string> {"\xC3\xA9_0"});

		// Verify InspectSerializedParquetOptions flags projection_expressions and variant_legacy_encoding.
		const auto inspected = InspectSerializedParquetOptions([](Serializer &s) {
			s.WriteProperty(106, "projection_expressions", vector<int32_t> {1});
			s.WriteProperty(107, "variant_legacy_encoding", true);
		});
		REQUIRE(inspected.has_projection_expressions);
		REQUIRE(inspected.variant_legacy_encoding);

		// Duplicate file paths in a custom lakehouse table are rejected cleanly in TryFreezeSnapshotScan.
		auto dup_spec = make_shared_ptr<LakehouseTableSpec>();
		dup_spec->files = {OpenFileInfo(f0), OpenFileInfo(f0)};
		dup_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		dup_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_dup_file", dup_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*) FROM lake_dup_file()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("more than once"));
	}

	SECTION("Built-in non-Parquet read_blob and read_text never enter snapshot scan") {
		const auto missing_glob = dir.Path("missing_blob_*");
		REQUIRE_THAT(cluster.FailDistributed("SELECT * FROM read_blob('" + missing_glob + "')"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("only the Coordinator can read read_blob"));
		const auto txt = dir.Path("sample.txt");
		{
			std::ofstream out(txt);
			out << "hello";
		}
		REQUIRE_THAT(cluster.FailDistributed("SELECT * FROM read_text('" + txt + "')"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("only the Coordinator can read read_text"));
	}

	SECTION("ResolveSnapshotFile copy-on-write clones ExtendedOpenFileInfo") {
		const auto f0 = dir.Path("cow_0.parquet");
		const auto f1 = dir.Path("cow_1.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS id FROM range(0, 100) t(i)) TO '" + f0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT i::BIGINT AS id FROM range(100, 200) t(i)) TO '" + f1 + "' (FORMAT parquet)");
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		OpenFileInfo of0(f0);
		of0.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		of0.extended_info->options["custom_marker"] = Value("orig");
		auto orig_ext = of0.extended_info;
		spec->files = {of0, OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_cow", spec);
		cluster.Compare("SELECT count(*), sum(id) FROM lake_cow()");
		REQUIRE(orig_ext->options.count("file_size") == 0);
		REQUIRE(orig_ext->options.count("last_modified") == 0);
	}
}

TEST_CASE("Snapshot scan wire hardening rejects out-of-bounds schema, bad identifiers, and mismatched constant types "
          "(DSK-SOURCE-018)",
          "[lakehouse][fuzz]") {
	TestCluster cluster(1, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("harden_0.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS id, 'x' AS s FROM range(0, 10) t(i)) TO '" + f0 + "' (FORMAT parquet)");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(f0)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
	spec->constant_columns[0] = {{1, Value("const_s")}};
	RegisterLakehouseTable(cluster.Instance(0), "lake_harden", spec);

	con.context->RunFunctionInTransaction([&]() {
		Parser parser(*con.context);
		parser.ParseQuery("SELECT id, s FROM lake_harden()");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
		auto &scan = phys->Root().Cast<PhysicalTableScan>();
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
		scan.function = frozen.function;

		auto expect_decode_throws = [&](const std::function<void(FrozenSnapshotScan &)> &corrupt) {
			FrozenSnapshotScan bad = frozen;
			corrupt(bad);
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(bad, part_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		};
		// Missing columns / schema entries
		expect_decode_throws([](FrozenSnapshotScan &b) {
			b.columns.clear();
			b.reader_bind.schema.clear();
		});
		// BY_FIELD_ID with NULL identifier
		expect_decode_throws([](FrozenSnapshotScan &b) {
			b.reader_bind.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
			b.reader_bind.schema[0].identifier = Value();
		});
		// Out-of-bounds filename_idx, file_row_number_idx, hive_partitioning_indexes, schema coverage, and bad BY_NAME
		// identifier / duplicate constant_columns / duplicate file paths.
		expect_decode_throws([](FrozenSnapshotScan &b) { b.reader_bind.filename_idx = 999; });
		expect_decode_throws([](FrozenSnapshotScan &b) { b.reader_bind.file_row_number_idx = 999; });
		expect_decode_throws(
		    [](FrozenSnapshotScan &b) { b.reader_bind.hive_partitioning_indexes.emplace_back("p", 999); });
		expect_decode_throws([](FrozenSnapshotScan &b) { b.reader_bind.schema.pop_back(); });
		expect_decode_throws([](FrozenSnapshotScan &b) { b.reader_bind.schema[0].identifier = Value::INTEGER(7); });
		expect_decode_throws(
		    [](FrozenSnapshotScan &b) { b.entries[0].constant_columns = {{1, Value("a")}, {1, Value("b")}}; });
		{
			FrozenSnapshotScan dup_entry = frozen;
			dup_entry.entries.push_back(dup_entry.entries[0]);
			auto dup_list = make_shared_ptr<SimpleMultiFileList>(
			    vector<OpenFileInfo> {dup_entry.entries[0].file, dup_entry.entries[1].file});
			scan.bind_data = MakeSnapshotBindData(dup_entry, dup_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Verify corrupted constant_columns are caught both at DecodePlan (ValidateDecodedSnapshotScan) and directly
		// inside SnapshotMultiFileReader::InitializeReader (defense-in-depth).
		auto expect_init_throws = [&](const vector<pair<idx_t, Value>> &bad_constants) {
			FrozenSnapshotScan bad_const = frozen;
			bad_const.entries[0].constant_columns = bad_constants;
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad_const.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(bad_const, part_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);

			auto &direct_bd = scan.bind_data->Cast<MultiFileBindData>();
			MultiFileGlobalState gstate(*direct_bd.file_list);
			gstate.file_list.InitializeScan(gstate.file_list_scan);
			gstate.column_indexes = scan.column_ids;
			gstate.op = &scan;
			gstate.global_state = direct_bd.interface->InitializeGlobalState(*con.context, direct_bd, gstate);
			MultiFileReaderData rdata(bad_const.entries[0].file);
			rdata.reader = direct_bd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
			                                                         bad_const.entries[0].file, 0, direct_bd);
			rdata.reader->file_list_idx = 0;
			const auto &gcols = direct_bd.reader_bind.schema.empty() ? direct_bd.columns : direct_bd.reader_bind.schema;
			REQUIRE_THROWS_AS(direct_bd.multi_file_reader->InitializeReader(rdata, direct_bd, gcols, scan.column_ids,
			                                                                nullptr, *con.context, gstate),
			                  SerializationException);
		};
		// Mismatched constant_column Value type (INTEGER for VARCHAR column `s`), out-of-bounds column position,
		// and out-of-bounds primary index on a typed ColumnIndex.
		expect_init_throws({{1, Value::INTEGER(42)}});
		expect_init_throws({{99, Value("oob")}});
		{
			FrozenSnapshotScan bad_typed = frozen;
			bad_typed.entries[0].constant_columns = {{0, Value::BIGINT(1)}};
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad_typed.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(bad_typed, part_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			auto &restored_scan = DecodePlan(*con.context, encoded, restored).Cast<PhysicalTableScan>();
			auto &restored_bd = restored_scan.bind_data->Cast<MultiFileBindData>();
			MultiFileGlobalState gstate(*restored_bd.file_list);
			gstate.file_list.InitializeScan(gstate.file_list_scan);
			vector<ColumnIndex> bad_cids;
			ColumnIndex typed_oob(99);
			typed_oob.SetType(LogicalType::BIGINT);
			bad_cids.push_back(std::move(typed_oob));
			gstate.column_indexes = bad_cids;
			gstate.op = &restored_scan;
			gstate.global_state = restored_bd.interface->InitializeGlobalState(*con.context, restored_bd, gstate);
			MultiFileReaderData rdata(bad_typed.entries[0].file);
			rdata.reader = restored_bd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
			                                                           bad_typed.entries[0].file, 0, restored_bd);
			rdata.reader->file_list_idx = 0;
			const auto &gcols =
			    restored_bd.reader_bind.schema.empty() ? restored_bd.columns : restored_bd.reader_bind.schema;
			REQUIRE_THROWS_AS(restored_bd.multi_file_reader->InitializeReader(rdata, restored_bd, gcols, bad_cids,
			                                                                  nullptr, *con.context, gstate),
			                  SerializationException);
		}
	});
}

TEST_CASE("Secret forwarding scoping, scheme filtering, pre-allowlist validation, and collision handling "
          "(DSK-SOURCE-020)",
          "[lakehouse][secrets]") {
	TestCertificates certs;
	TestDirectory dir;
	const auto with_tls = certs.Node();

	SECTION("Coordinator-only remote scan does not populate plan.secret_targets") {
		TestCluster cluster(3, 2, with_tls);
		// Register s3 secret type and remote FS ONLY on Coordinator; Workers must never need s3 secrets for a
		// Coordinator-only remote scan!
		RegisterTestSecretType(cluster.Instance(0), "s3");
		FileSystem::GetFileSystem(*cluster.Instance(0).instance)
		    .RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>("s3://coord-only/", dir.Path(), "K", "S",
		                                                         make_shared_ptr<RemoteFsAudit>()));
		auto &coord = cluster.Coordinator();
		Run(coord, "CREATE SECRET s3_coord (TYPE s3, SCOPE 's3://coord-only/', KEY_ID 'K', SECRET 'S')");
		const auto local_f0 = dir.Path("loc0.parquet");
		const auto local_f1 = dir.Path("loc1.parquet");
		const auto rem_backing = dir.Path("rem.parquet");
		Run(coord, "COPY (SELECT range::BIGINT AS id FROM range(0, 1000)) TO '" + local_f0 + "' (FORMAT parquet)");
		Run(coord, "COPY (SELECT range::BIGINT AS id FROM range(1000, 2000)) TO '" + local_f1 + "' (FORMAT parquet)");
		Run(coord, "COPY (SELECT range::BIGINT AS id FROM range(0, 10)) TO '" + rem_backing + "' (FORMAT parquet)");

		Run(coord, "CREATE SEQUENCE s_coord_only");
		const string sql = "SELECT count(*) FROM read_parquet(['" + local_f0 + "', '" + local_f1 +
		                   "']) l JOIN (SELECT id FROM read_parquet('s3://coord-only/rem.parquet') "
		                   "WHERE id + nextval('s_coord_only') >= 0) r ON l.id = r.id";
		// 1. Direct Fragmenter check: Coordinator-only remote scan must NOT enter plan.secret_targets.
		Run(coord, "SET duckskein_execution = 'off'");
		coord.context->RunFunctionInTransaction([&]() {
			Parser parser(*coord.context);
			parser.ParseQuery(sql);
			Planner planner(*coord.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*coord.context).Plan(std::move(planner.plan));
			DistributedPlan dplan;
			dplan.workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
			Fragmenter fragmenter(*coord.context, *phys, dplan);
			fragmenter.Cut(phys->Root());
			REQUIRE_FALSE(dplan.stages.empty());
			REQUIRE(dplan.secret_targets.empty());
		});
		// 2. End-to-end check: query succeeds distributed even though Workers lack s3 secret type!
		REQUIRE(GetText(coord, "SET duckskein_execution = 'force'; " + sql) == "10");
	}

	SECTION("Scheme-matched CollectQuerySecrets maps each URI scheme strictly to its secret type") {
		DuckDB db(nullptr);
		for (const auto &t : vector<string> {"s3", "gcs", "r2", "azure", "huggingface"}) {
			RegisterTestSecretType(db, t);
		}
		Connection con(db);
		Run(con, "CREATE SECRET s3_b (TYPE s3, SCOPE 's3://my-bucket/', KEY_ID 'KS3', SECRET 'SS3')");
		Run(con, "CREATE SECRET gcs_b (TYPE gcs, SCOPE 'gs://my-gcs/', KEY_ID 'KGCS', SECRET 'SGCS')");
		Run(con, "CREATE SECRET r2_b (TYPE r2, SCOPE 'r2://my-r2/', KEY_ID 'KR2', SECRET 'SR2')");
		Run(con, "CREATE SECRET az_b (TYPE azure, SCOPE 'az://my-az/', KEY_ID 'KAZ', SECRET 'SAZ')");
		Run(con, "CREATE SECRET hf_b (TYPE huggingface, SCOPE 'hf://my-hf/', KEY_ID 'KHF', SECRET 'SHF')");
		Run(con, "CREATE SECRET http_default (TYPE http, BEARER_TOKEN 'DO_NOT_LEAK_HTTP_TOKEN')");

		con.context->RunFunctionInTransaction([&]() {
			// s3:// must forward ONLY s3_b and NEVER default TYPE http!
			DistributedPlan s3_plan;
			s3_plan.secret_targets.push_back({"s3://my-bucket/file.parquet", ""});
			const auto s3_blobs = CollectQuerySecrets(*con.context, with_tls, s3_plan, "");
			REQUIRE(s3_blobs.size() == 1);
			REQUIRE_FALSE(StringUtil::Contains(s3_blobs[0], "DO_NOT_LEAK_HTTP_TOKEN"));

			// Verify each supported scheme maps to its exact secret type and unknown/schemeless paths match nothing.
			DistributedPlan multi_plan;
			multi_plan.secret_targets.push_back({"gs://my-gcs/a.parquet", ""});
			multi_plan.secret_targets.push_back({"r2://my-r2/b.parquet", ""});
			multi_plan.secret_targets.push_back({"az://my-az/c.parquet", ""});
			multi_plan.secret_targets.push_back({"https://example.com/d.parquet", ""});
			multi_plan.secret_targets.push_back({"hf://my-hf/e.parquet", ""});
			multi_plan.secret_targets.push_back({"ftp://unsupported/f.parquet", ""});
			multi_plan.secret_targets.push_back({"no_scheme_path/g.parquet", ""});
			const auto multi_blobs = CollectQuerySecrets(*con.context, with_tls, multi_plan, "");
			REQUIRE(multi_blobs.size() == 5);
		});
		// QuerySecretSession rolls back cleanly if InstallQuerySecrets throws.
		REQUIRE_THROWS_WITH(QuerySecretSession(*db.instance, with_tls, {"corrupt-secret-blob"}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));
	}

	SECTION("Pre-allowlist checks prevent empty type, CUSTOM deserializer, and missing secret type") {
		DuckDB db(nullptr);
		static std::atomic<bool> custom_deserializer_called {false};
		custom_deserializer_called = false;
		SecretType trap_type;
		trap_type.name = Identifier("evil_custom");
		trap_type.default_provider = "config";
		trap_type.deserializer = [](Deserializer &, BaseSecret) -> unique_ptr<BaseSecret> {
			custom_deserializer_called = true;
			throw InvalidInputException("trap fired");
		};
		SecretManager::Get(*db.instance).RegisterSecretType(trap_type);
		Connection con(db);

		con.context->RunFunctionInTransaction([&]() {
			// 0. Empty secret type must be rejected BEFORE SecretManager::DeserializeSecret (no D_ASSERT/SIGABRT).
			MemoryStream empty_stream;
			BinarySerializer eser(empty_stream);
			eser.Begin();
			eser.WriteProperty(100, "type", Identifier(""));
			eser.WriteProperty(101, "provider", Identifier("config"));
			eser.WriteProperty(102, "name", Identifier("bad_empty"));
			eser.WriteList(103, "scope", 0, [](Serializer::List &, idx_t) {});
			eser.WriteProperty(104, "serialization_type", SecretSerializationType::KEY_VALUE_SECRET);
			eser.End();
			const string empty_blob(const_char_ptr_cast(empty_stream.GetData()), empty_stream.GetPosition());
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {empty_blob}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));

			// 1. CUSTOM serialization_type for disallowed secret type must be rejected BEFORE calling deserializer!
			MemoryStream custom_stream;
			BinarySerializer cser(custom_stream);
			cser.Begin();
			cser.WriteProperty(100, "type", Identifier("evil_custom"));
			cser.WriteProperty(101, "provider", Identifier("config"));
			cser.WriteProperty(102, "name", Identifier("bad_custom"));
			cser.WriteList(103, "scope", 0, [](Serializer::List &, idx_t) {});
			cser.WriteProperty(104, "serialization_type", SecretSerializationType::CUSTOM);
			cser.End();
			const string custom_blob(const_char_ptr_cast(custom_stream.GetData()), custom_stream.GetPosition());
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {custom_blob}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
			REQUIRE_FALSE(custom_deserializer_called.load());

			// 2. Valid s3 secret on a Worker lacking the s3 secret type must throw MISSING_ON_WORKER!
			KeyValueSecret s3_sec({"s3://"}, Identifier("s3"), Identifier("config"), Identifier("s3_miss"));
			s3_sec.secret_map[Identifier("key_id")] = Value("K");
			MemoryStream s3_stream;
			BinarySerializer s3_ser(s3_stream);
			s3_ser.Begin();
			s3_sec.Serialize(s3_ser);
			s3_ser.End();
			const string s3_blob(const_char_ptr_cast(s3_stream.GetData()), s3_stream.GetPosition());
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {s3_blob}),
			                    Catch::Matchers::Contains("EXECUTION_PROFILE_MISMATCH") &&
			                        Catch::Matchers::Contains("MISSING_ON_WORKER"));
		});
	}

	SECTION("Cross-storage same-name secrets coexist without clobbering each other") {
		DuckDB db(nullptr);
		RegisterTestSecretType(db, "s3");
		Connection con(db);
		Run(con, "CREATE SECRET shared_s (TYPE s3, SCOPE 's3://bucket-a/', KEY_ID 'KA', SECRET 'SA')");
		Run(con, "CREATE SECRET shared_s IN connection (TYPE s3, SCOPE 's3://bucket-b/', KEY_ID 'KB', SECRET 'SB')");
		DistributedPlan plan;
		plan.secret_targets.push_back({"s3://bucket-a/f1.parquet", ""});
		plan.secret_targets.push_back({"s3://bucket-b/f2.parquet", ""});
		vector<string> blobs;
		con.context->RunFunctionInTransaction([&]() { blobs = CollectQuerySecrets(*con.context, with_tls, plan, ""); });
		REQUIRE(blobs.size() == 2);

		DuckDB worker_db(nullptr);
		RegisterTestSecretType(worker_db, "s3");
		Connection wcon(worker_db);
		wcon.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*wcon.context, with_tls, blobs);
			auto &sm = SecretManager::Get(*wcon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*wcon.context);
			auto ma = sm.LookupSecret(tx, "s3://bucket-a/f1.parquet", "s3");
			auto mb = sm.LookupSecret(tx, "s3://bucket-b/f2.parquet", "s3");
			REQUIRE(ma.HasMatch());
			REQUIRE(mb.HasMatch());
			REQUIRE(ma.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "KA");
			REQUIRE(mb.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "KB");
		});
	}
}

TEST_CASE("Schema default_expression obstacles and multi-COPY active_copies tracking "
          "(DSK-SOURCE-018, DSK-WRITE-021)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("def_0.parquet");
	const auto f1 = dir.Path("def_1.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS id FROM range(0, 100) t(i)) TO '" + f0 + "' (FORMAT parquet)");
	Run(con, "COPY (SELECT i::BIGINT AS id FROM range(100, 200) t(i)) TO '" + f1 + "' (FORMAT parquet)");

	SECTION("Session-state and volatile default_expressions in schema are handled safely") {
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		MultiFileColumnDefinition col_id("id", LogicalType::BIGINT);
		MultiFileColumnDefinition col_tz("tz", LogicalType::VARCHAR);
		vector<unique_ptr<ParsedExpression>> args;
		args.push_back(ConstantExpression::FromValue(Value("TimeZone")));
		col_tz.default_expression = make_uniq<FunctionExpression>("current_setting", std::move(args));
		spec->schema = {std::move(col_id), std::move(col_tz)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_def_session", spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*), min(tz) FROM lake_def_session()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));

		// Volatile default_expression (`random()`) on a small single-file table must NOT be replicated across Workers:
		// joining it with a 2-file partitioned scan must cut a BROADCAST stage (evaluating random() once) rather than
		// running the scan on every Worker.
		auto vol_spec = make_shared_ptr<LakehouseTableSpec>();
		vol_spec->files = {OpenFileInfo(f0)};
		vol_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		MultiFileColumnDefinition vid("id", LogicalType::BIGINT);
		MultiFileColumnDefinition vrnd("r", LogicalType::DOUBLE);
		vrnd.default_expression = make_uniq<FunctionExpression>("random", vector<unique_ptr<ParsedExpression>>());
		vol_spec->schema = {std::move(vid), std::move(vrnd)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_def_volatile", vol_spec);

		const string vol_join = "SELECT count(*), min(l.r), max(l.r) FROM lake_def_volatile() l "
		                        "JOIN read_parquet(['" +
		                        f0 + "', '" + f1 + "']) p ON l.id = p.id";
		auto res = cluster.RunDistributed(vol_join);
		idx_t row_count = 0;
		for (const auto &row : *res) {
			REQUIRE(row.GetValue<idx_t>(0) == 100);
			REQUIRE(row.GetValue<double>(1) >= 0.0);
			REQUIRE(row.GetValue<double>(2) <= 1.0);
			row_count++;
		}
		REQUIRE(row_count == 1);
		// Verify via Fragmenter that lake_def_volatile() is NOT REPLICATED (a BROADCAST stage is cut for it).
		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery(vol_join);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			DistributedPlan dplan;
			dplan.workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
			Fragmenter fragmenter(*con.context, *phys, dplan);
			fragmenter.Cut(phys->Root());
			const bool has_broadcast = std::any_of(dplan.exchanges.begin(), dplan.exchanges.end(),
			                                       [](const Exchange &e) { return e.kind == ExchangeKind::BROADCAST; });
			REQUIRE(has_broadcast);
		});
	}

	SECTION("Two BeginCopy calls in one statement track both directories cleanly") {
		const auto d1 = dir.Path("multi_c1");
		const auto d2 = dir.Path("multi_c2");
		std::filesystem::create_directories(d1);
		std::filesystem::create_directories(d2);
		const auto old1 = d1 + "/old1.parquet";
		const auto old2 = d2 + "/old2.parquet";
		const auto new1 = d1 + "/data_tag1_1.parquet";
		const auto new2 = d2 + "/data_tag2_1.parquet";
		Run(con, "COPY (SELECT 1::BIGINT AS id) TO '" + old1 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT 2::BIGINT AS id) TO '" + old2 + "' (FORMAT parquet)");
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			const auto id1 = state->BeginCopy(*con.context, d1, CopyOverwriteMode::COPY_OVERWRITE, "tag1", false);
			state->MarkCopyProduced(id1, {new1});
			const auto id2 = state->BeginCopy(*con.context, d2, CopyOverwriteMode::COPY_OVERWRITE, "tag2", false);
			state->MarkCopyProduced(id2, {new2});
			state->StatementEnd(*con.context, nullptr);
			state->QueryEnd(*con.context, nullptr);
		});
		// Both copies committed -> BOTH replaced old files must be deleted!
		REQUIRE_FALSE(std::filesystem::exists(old1));
		REQUIRE_FALSE(std::filesystem::exists(old2));
	}
}

namespace {

// Non-serializable BaseSecret used to verify CollectQuerySecrets Pass 2 cache keys include non-serializable secrets.
class NonSerializableTestSecret : public BaseSecret {
public:
	NonSerializableTestSecret(vector<string> scope_p, Identifier type_p, Identifier provider_p, Identifier name_p)
	    : BaseSecret(std::move(scope_p), std::move(type_p), std::move(provider_p), std::move(name_p)) {
		serializable = false;
	}

	unique_ptr<const BaseSecret> Clone() const override {
		return make_uniq<NonSerializableTestSecret>(*this);
	}
};

// ClientContextState observer to verify TransactionCommit hooks after CoordinatorState still run.
class CommitHookObserver : public ClientContextState {
public:
	void TransactionCommit(MetaTransaction &, ClientContext &) override {
		commit_hooks_called++;
	}

	idx_t commit_hooks_called = 0;
};

} // namespace

TEST_CASE("DeserializeSnapshotScan validates named_parameters, encryption, identifiers, and virtual columns "
          "(DSK-SOURCE-018)",
          "[lakehouse][fuzz]") {
	TestCluster cluster(1, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("wire_harden_0.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS id, 'x' AS s FROM range(0, 10) t(i)) TO '" + f0 + "' (FORMAT parquet)");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(f0)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
	RegisterLakehouseTable(cluster.Instance(0), "lake_wire_harden", spec);

	con.context->RunFunctionInTransaction([&]() {
		Parser parser(*con.context);
		parser.ParseQuery("SELECT id, s FROM lake_wire_harden()");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
		auto &scan = phys->Root().Cast<PhysicalTableScan>();
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
		scan.function = frozen.function;

		auto expect_decode_throws = [&](const std::function<void(FrozenSnapshotScan &)> &corrupt) {
			FrozenSnapshotScan bad = frozen;
			corrupt(bad);
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(bad, part_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		};

		// Wrong-typed named_parameters, NULL value, unknown key, encryption_config, and file-level encryption_key
		// must all be rejected at decode time.
		SECTION("named_parameters type/allowlist validation and wire encryption rejection") {
			expect_decode_throws(
			    [](FrozenSnapshotScan &b) { b.named_parameters[Identifier("int96_as")] = Value::INTEGER(1); });
			expect_decode_throws(
			    [](FrozenSnapshotScan &b) { b.named_parameters[Identifier("binary_as_string")] = Value("true"); });
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.named_parameters[Identifier("binary_as_string")] = Value(LogicalType::BOOLEAN);
			});
			expect_decode_throws(
			    [](FrozenSnapshotScan &b) { b.named_parameters[Identifier("bogus_param")] = Value::INTEGER(1); });
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.named_parameters[Identifier("encryption_config")] = Value::STRUCT({{"footer_key", Value("k")}});
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.entries[0].file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
				b.entries[0].file.extended_info->options["encryption_key"] = Value("0123456789012345");
			});
		}

		// Generated columns with empty schema, non-nested columns with children, and missing file_row_number.
		SECTION("identifier, nested-children, and file_row_number virtual column checks") {
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema.clear();
				b.reader_bind.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
				b.reader_bind.hive_partitioning_indexes.emplace_back("missing_part", 0);
				b.columns[0].identifier = Value();
				b.columns[1].identifier = Value::INTEGER(2);
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema.clear();
				b.reader_bind.mapping = MultiFileColumnMappingMode::BY_NAME;
				b.reader_bind.hive_partitioning_indexes.emplace_back("missing_part", 0);
				b.columns[0].identifier = Value::INTEGER(7);
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema[0].children.emplace_back("bogus_child", LogicalType::BIGINT);
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.file_row_number_idx = 0;
				b.virtual_columns.erase(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
			});
		}
	});
}

TEST_CASE("Snapshot scan honors enriched file metadata, per-file Parquet options, and lazy row-group counting "
          "(DSK-SOURCE-018, DSK-SOURCE-020)",
          "[lakehouse]") {
	TestDirectory dir;

	SECTION("TryFreezeSnapshotScan honors CreateReader-enriched file_reader->file metadata and encryption_key") {
		TestCertificates certs;
		TestCluster cluster(3, 2, certs.Node());
		const string prefix = "s3://enrich-bucket/";
		const string key_id = "KEY_ENRICH";
		const string secret_val = "SEC_ENRICH";
		std::filesystem::create_directories(dir.Path("data"));
		{
			DuckDB prep(nullptr);
			Connection pcon(prep);
			for (idx_t i = 0; i < 2; i++) {
				Run(pcon, StringUtil::Format(
				              "COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
				              i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("data/e_%llu.parquet", i))));
			}
		}
		vector<shared_ptr<RemoteFsAudit>> audits;
		for (idx_t i = 0; i < 3; i++) {
			RegisterTestSecretType(cluster.Instance(i), "s3");
			auto audit = make_shared_ptr<RemoteFsAudit>();
			audits.push_back(audit);
			FileSystem::GetFileSystem(*cluster.Instance(i).instance)
			    .RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(prefix, dir.Path(), key_id, secret_val, audit));
		}
		auto &coord = cluster.Coordinator();
		// Secret has empty scope mismatch unless selected by name? No, scope matches prefix, and we use a wrong
		// default secret for path lookup so ONLY explicit OpenFileInfo["secret"] = 's3_good' succeeds!
		Run(coord, "CREATE SECRET s3_bad (TYPE s3, SCOPE 's3://enrich-bucket/', KEY_ID 'WRONG', SECRET 'WRONG')");
		Run(coord, "CREATE SECRET s3_good (TYPE s3, SCOPE 's3://enrich-bucket/', KEY_ID '" + key_id + "', SECRET '" +
		               secret_val + "')");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		// Logical placeholder paths in MultiFileList; CreateReader resolves physical paths and attaches secret + etag!
		spec->files = {OpenFileInfo(prefix + "logical_0.parquet"), OpenFileInfo(prefix + "logical_1.parquet")};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		spec->enrich_file = [prefix](const OpenFileInfo &orig, idx_t idx) {
			OpenFileInfo enriched = orig;
			enriched.path = StringUtil::Format("%sdata/e_%llu.parquet", prefix, idx);
			enriched.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
			enriched.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = Value("s3_good");
			enriched.extended_info->options["etag"] = Value(StringUtil::Format("etag-%llu", idx));
			return enriched;
		};
		RegisterLakehouseTable(cluster.Instance(0), "lake_enriched", spec);
		cluster.Compare("SELECT count(*), sum(id) FROM lake_enriched()");
		REQUIRE((!audits[1]->seen_secret_names.empty() || !audits[2]->seen_secret_names.empty()));

		// Also verify encryption_key attached by CreateReader onto file_reader->file refuses freeze!
		const auto local_pq = dir.Path("plain_enrich.parquet");
		Run(coord, "COPY (SELECT i::BIGINT AS id FROM range(0, 100) t(i)) TO '" + local_pq + "' (FORMAT parquet)");
		auto enc_spec = make_shared_ptr<LakehouseTableSpec>();
		enc_spec->files = {OpenFileInfo(local_pq)};
		enc_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		enc_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		enc_spec->post_create_file_mutator = [](OpenFileInfo &f, idx_t) {
			f.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
			f.extended_info->options["encryption_key"] = Value("0123456789012345");
		};
		RegisterLakehouseTable(cluster.Instance(0), "lake_enriched_enc", enc_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_enriched_enc()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") && Catch::Matchers::Contains("encrypted"));
	}

	SECTION("TryFreezeSnapshotScan captures and validates CreateReader Parquet options") {
		TestCluster cluster;
		auto &con = cluster.Coordinator();
		const auto f0 = dir.Path("tf_bas_0.parquet");
		const auto f1 = dir.Path("tf_bas_1.parquet");
		Run(con, "COPY (SELECT i::BIGINT AS id, encode('\xC3\xA9_' || i) AS b FROM range(0, 200) t(i)) TO '" + f0 +
		             "' (FORMAT parquet)");
		Run(con, "COPY (SELECT i::BIGINT AS id, encode('\xC3\xA9_' || i) AS b FROM range(200, 400) t(i)) TO '" + f1 +
		             "' (FORMAT parquet)");

		// source_tf_data != nullptr (custom_non_tf_bind_data = false), CreateReader sets binary_as_string = true.
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
		                MultiFileColumnDefinition("b", LogicalType::VARCHAR)};
		spec->custom_non_tf_bind_data = false;
		spec->per_file_named_params = [](idx_t) {
			named_argument_map_t m;
			m[Identifier("binary_as_string")] = Value::BOOLEAN(true);
			return m;
		};
		RegisterLakehouseTable(cluster.Instance(0), "lake_tf_bas", spec);
		cluster.Compare("SELECT count(*), min(b), max(b) FROM lake_tf_bas()");
		auto dist = cluster.RunDistributed("SELECT min(b) FROM lake_tf_bas()");
		REQUIRE(Rows(*dist) == vector<string> {"\xC3\xA9_0"});

		// Differing per-file options when source_tf_data != nullptr must be refused!
		auto diff_spec = make_shared_ptr<LakehouseTableSpec>();
		diff_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		diff_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		diff_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		diff_spec->custom_non_tf_bind_data = false;
		diff_spec->per_file_named_params = [](idx_t idx) {
			named_argument_map_t m;
			m[Identifier("binary_as_string")] = Value::BOOLEAN(idx == 0);
			return m;
		};
		RegisterLakehouseTable(cluster.Instance(0), "lake_tf_diff_opts", diff_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*) FROM lake_tf_diff_opts()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("differing per-file"));
	}

	SECTION("TryFreezeSnapshotScan avoids eager per-file ReadFileRowGroups for non-boundary files") {
		TestCluster cluster;
		auto &con = cluster.Coordinator();
		vector<OpenFileInfo> files;
		for (idx_t i = 0; i < 8; i++) {
			const auto p = dir.Path(StringUtil::Format("rg_lazy_%llu.parquet", i));
			Run(con,
			    StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
			                       i * 500, (i + 1) * 500, p));
			files.emplace_back(p);
		}
		auto calls = make_shared_ptr<std::atomic<idx_t>>(0);
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = files;
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		spec->partition_stats_calls = calls;
		RegisterLakehouseTable(cluster.Instance(0), "lake_lazy_rg", spec);

		// Planning 8 equal files across 2 workers needs ZERO file cuts -> get_partition_stats must NOT run on all 8!
		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT sum(id) FROM lake_lazy_rg()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			DistributedPlan dplan;
			dplan.workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
			Fragmenter fragmenter(*con.context, *phys, dplan);
			fragmenter.Cut(phys->Root());
			REQUIRE_FALSE(dplan.stages.empty());
		});
		REQUIRE(calls->load() == 0);

		// A single multi-row-group file that DOES need cutting invokes lazy CountSnapshotFileRowGroups and splits
		// across both Workers cleanly.
		const auto multi_rg_path = dir.Path("single_multi_rg.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 20000)) TO '" + multi_rg_path +
		             "' (FORMAT parquet, ROW_GROUP_SIZE 2500)");
		auto rg_spec = make_shared_ptr<LakehouseTableSpec>();
		rg_spec->files = {OpenFileInfo(multi_rg_path)};
		rg_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		rg_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_single_multi_rg", rg_spec);
		cluster.Compare("SELECT count(*), sum(id) FROM lake_single_multi_rg()");
	}
}

TEST_CASE("RemoveFiles failure in TransactionCommit never deletes newly committed COPY files (DSK-WRITE-021)",
          "[lakehouse][copy]") {
	TestCertificates certs;
	TestDirectory dir;
	const string key_id = "KEY_RMFAIL";
	const string secret_val = "SEC_RMFAIL";
	const string prefix = "s3://rmfail-bucket/";

	std::filesystem::create_directories(dir.Path("data"));
	std::filesystem::create_directories(dir.Path("ow_tx"));
	const auto old_local = dir.Path("ow_tx/old.parquet");
	{
		DuckDB prep(nullptr);
		Connection pcon(prep);
		for (idx_t i = 0; i < 3; i++) {
			Run(pcon,
			    StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
			                       i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("data/p_%llu.parquet", i))));
		}
		Run(pcon, "COPY (SELECT -1::BIGINT AS id) TO '" + old_local + "' (FORMAT parquet)");
	}

	TestCluster cluster(3, 2, certs.Node());
	vector<shared_ptr<RemoteFsAudit>> audits;
	for (idx_t i = 0; i < 3; i++) {
		RegisterTestSecretType(cluster.Instance(i), "s3");
		auto audit = make_shared_ptr<RemoteFsAudit>();
		audits.push_back(audit);
		FileSystem::GetFileSystem(*cluster.Instance(i).instance)
		    .RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(prefix, dir.Path(), key_id, secret_val, audit,
		                                                         /*require_dir_secret=*/true));
	}
	auto &coord = cluster.Coordinator();
	Run(coord, "CREATE SECRET s3_rm (TYPE s3, SCOPE 's3://rmfail-bucket/', KEY_ID '" + key_id + "', SECRET '" +
	               secret_val + "')");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(prefix + "data/p_0.parquet"), OpenFileInfo(prefix + "data/p_1.parquet"),
	               OpenFileInfo(prefix + "data/p_2.parquet")};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
	RegisterLakehouseTable(cluster.Instance(0), "remote_rmfail", spec);

	Run(coord, "SET duckskein_execution = 'force'");
	// Ensure CoordinatorState is created first, then register an observer AFTER it in registered_state.
	Run(coord, "BEGIN");
	auto res = coord.Query("COPY (FROM remote_rmfail()) TO '" + prefix +
	                       "ow_tx' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE, RETURN_STATS)");
	INFO((res->HasError() ? res->GetError() : string()));
	REQUIRE_FALSE(res->HasError());
	const auto files_before_commit = SortedFilesUnder(dir.Path("ow_tx"));
	REQUIRE(files_before_commit.size() >= 4); // old.parquet + >=3 newly written parquet files

	auto observer = coord.context->registered_state->GetOrCreate<CommitHookObserver>("commit_hook_observer");
	// Inject RemoveFiles failure during COMMIT!
	audits[0]->fail_remove_files = true;
	auto commit_res = coord.Query("COMMIT");
	audits[0]->fail_remove_files = false;
	INFO((commit_res->HasError() ? commit_res->GetError() : string()));
	REQUIRE_FALSE(commit_res->HasError());
	// Subsequent TransactionCommit hooks MUST have run!
	REQUIRE(observer->commit_hooks_called == 1);
	// Newly committed Parquet files MUST still exist (NEVER deleted by DiscardAllPending)!
	const auto files_after_commit = SortedFilesUnder(dir.Path("ow_tx"));
	REQUIRE(files_after_commit.size() >= 3);
	// And a subsequent failing query MUST NOT delete those already-committed files either!
	auto bad_q = coord.Query("SELECT * FROM nonexistent_table_after_commit");
	REQUIRE(bad_q->HasError());
	REQUIRE(SortedFilesUnder(dir.Path("ow_tx")) == files_after_commit);
}

TEST_CASE("InstallQuerySecrets rejects crafted KEY_VALUE_SECRET MAP types without crashing (DSK-SOURCE-020)",
          "[lakehouse][secrets][fuzz]") {
	TestCertificates certs;
	const auto with_tls = certs.Node();
	DuckDB db(nullptr);
	RegisterTestSecretType(db, "s3");
	Connection con(db);

	auto make_crafted_blob = [](const LogicalType &map_type, bool is_null = false) {
		MemoryStream stream;
		BinarySerializer ser(stream);
		ser.Begin();
		ser.WriteProperty(100, "type", Identifier("s3"));
		ser.WriteProperty(101, "provider", Identifier("config"));
		ser.WriteProperty(102, "name", Identifier("crafted_map"));
		ser.WriteList(103, "scope", 1, [](Serializer::List &l, idx_t) { l.WriteElement(string("s3://")); });
		ser.WriteProperty(104, "serialization_type", SecretSerializationType::KEY_VALUE_SECRET);
		ser.WriteObject(201, "secret_map", [&](Serializer &map) {
			map.WriteProperty(100, "type", map_type);
			map.WriteProperty(101, "is_null", is_null);
			if (!is_null) {
				map.WriteObject(102, "value", [](Serializer &obj) {
					obj.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
				});
			}
		});
		ser.WriteProperty(202, "redact_keys", Value::LIST(LogicalType::VARCHAR, {}));
		ser.End();
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	};

	con.context->RunFunctionInTransaction([&]() {
		// 1. MAP with empty StructTypeInfo({}) -> OOB [0] crash in MapType::KeyType!
		const LogicalType empty_struct_map(
		    LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType(
		                            LogicalTypeId::STRUCT, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {}))));
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {make_crafted_blob(empty_struct_map)}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// 2. MAP with STRUCT missing StructTypeInfo -> bad cast / crash in StructType::GetChildTypes!
		const LogicalType null_aux_struct_map(LogicalTypeId::MAP,
		                                      make_uniq<ListTypeInfo>(LogicalType(LogicalTypeId::STRUCT)));
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {make_crafted_blob(null_aux_struct_map)}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// 3. MAP with non-STRUCT child -> bad cast / crash in StructType::GetChildTypes!
		const LogicalType int_child_map(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::INTEGER));
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {make_crafted_blob(int_child_map)}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// 4. Non-MAP secret_map type, 1-field STRUCT child, non-VARCHAR key, and NULL secret_map.
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {make_crafted_blob(LogicalType::INTEGER)}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		const LogicalType one_field_map(LogicalTypeId::MAP,
		                                make_uniq<ListTypeInfo>(LogicalType::STRUCT({{"key", LogicalType::VARCHAR}})));
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {make_crafted_blob(one_field_map)}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		REQUIRE_THROWS_WITH(
		    InstallQuerySecrets(*con.context, with_tls,
		                        {make_crafted_blob(LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR))}),
		    Catch::Matchers::Contains("MALFORMED_SECRET"));
		REQUIRE_THROWS_WITH(
		    InstallQuerySecrets(*con.context, with_tls,
		                        {make_crafted_blob(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY),
		                                           /*is_null=*/true)}),
		    Catch::Matchers::Contains("MALFORMED_SECRET"));
	});
}

TEST_CASE("Remote COPY ROLLBACK cleans up files under un-normalized remote directory URLs (DSK-WRITE-021)",
          "[lakehouse][copy]") {
	TestCertificates certs;
	TestDirectory dir;
	const string key_id = "KEY_NORM";
	const string secret_val = "SEC_NORM";
	const string prefix = "s3://norm-bucket/";

	std::filesystem::create_directories(dir.Path("data"));
	{
		DuckDB prep(nullptr);
		Connection pcon(prep);
		for (idx_t i = 0; i < 3; i++) {
			Run(pcon,
			    StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
			                       i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("data/p_%llu.parquet", i))));
		}
	}

	TestCluster cluster(3, 2, certs.Node());
	for (idx_t i = 0; i < 3; i++) {
		RegisterTestSecretType(cluster.Instance(i), "s3");
		FileSystem::GetFileSystem(*cluster.Instance(i).instance)
		    .RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(prefix, dir.Path(), key_id, secret_val,
		                                                         make_shared_ptr<RemoteFsAudit>(),
		                                                         /*require_dir_secret=*/true));
	}
	auto &coord = cluster.Coordinator();
	Run(coord, "CREATE SECRET s3_norm (TYPE s3, SCOPE 's3://norm-bucket/', KEY_ID '" + key_id + "', SECRET '" +
	               secret_val + "')");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(prefix + "data/p_0.parquet"), OpenFileInfo(prefix + "data/p_1.parquet"),
	               OpenFileInfo(prefix + "data/p_2.parquet")};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
	RegisterLakehouseTable(cluster.Instance(0), "remote_norm", spec);
	Run(coord, "SET duckskein_execution = 'force'");

	const vector<pair<string, string>> cases = {
	    {"S3://norm-bucket/out_case", "out_case"},           {"s3://norm-bucket//out_slash", "out_slash"},
	    {"s3://norm-bucket/sub/./out_dot", "sub/out_dot"},   {"s3://norm-bucket/a/../out_dotdot", "out_dotdot"},
	    {"s3://norm-bucket/out_query?foo=bar", "out_query"},
	};
	for (const auto &tc : cases) {
		INFO("target URL: " << tc.first);
		Run(coord, "BEGIN");
		// Explicit {uuid} filename_pattern disables file_tag scanning so rollback relies solely on
		// IsPathWithinDirectory!
		auto res = coord.Query("COPY (FROM remote_norm()) TO '" + tc.first +
		                       "' (FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{uuid}', RETURN_STATS)");
		INFO((res->HasError() ? res->GetError() : string()));
		REQUIRE_FALSE(res->HasError());
		REQUIRE(SortedFilesUnder(dir.Path(tc.second)).size() >= 3);
		Run(coord, "ROLLBACK");
		REQUIRE(SortedFilesUnder(dir.Path(tc.second)).empty());
		REQUIRE_FALSE(std::filesystem::exists(dir.Path(tc.second)));
	}
}

TEST_CASE("Concurrent CoordinatorState::BeginCopy and MarkCopyProduced are thread-safe (DSK-WRITE-021)",
          "[lakehouse][copy]") {
	DuckDB db(nullptr);
	Connection con(db);
	TestDirectory dir;
	constexpr idx_t NUM_THREADS = 8;

	con.context->RunFunctionInTransaction([&]() {
		auto state = CoordinatorState::Get(*con.context);
		vector<string> dirs;
		vector<string> old_files;
		for (idx_t i = 0; i < NUM_THREADS; i++) {
			const auto d = dir.Path(StringUtil::Format("conc_%llu", i));
			std::filesystem::create_directories(d);
			const auto old_f = d + "/old.parquet";
			{
				std::ofstream out(old_f);
				out << "old";
			}
			dirs.push_back(d);
			old_files.push_back(old_f);
		}
		std::atomic<idx_t> ready {0};
		std::atomic<bool> go {false};
		vector<std::thread> threads;
		threads.reserve(NUM_THREADS);
		for (idx_t i = 0; i < NUM_THREADS; i++) {
			threads.emplace_back([&, i]() {
				ready.fetch_add(1);
				while (!go.load()) {
					std::this_thread::yield();
				}
				const auto cid = state->BeginCopy(*con.context, dirs[i], CopyOverwriteMode::COPY_OVERWRITE,
				                                  StringUtil::Format("t%llu", i), false);
				state->MarkCopyProduced(cid, {dirs[i] + "/new.parquet"});
			});
		}
		while (ready.load() < NUM_THREADS) {
			std::this_thread::yield();
		}
		go.store(true);
		for (auto &t : threads) {
			t.join();
		}
		state->StatementEnd(*con.context, nullptr);
		state->QueryEnd(*con.context, nullptr);
		for (const auto &old_f : old_files) {
			REQUIRE_FALSE(std::filesystem::exists(old_f));
		}
	});
}

TEST_CASE("Cross-storage secret tie-break precedence and Pass 2 non-serializable cache key (DSK-SOURCE-020)",
          "[lakehouse][secrets]") {
	TestCertificates certs;
	const auto with_tls = certs.Node();

	SECTION("Connection storage tie-break beats memory storage regardless of secret name order") {
		DuckDB coord_db(nullptr);
		RegisterTestSecretType(coord_db, "s3");
		Connection ccon(coord_db);
		Run(ccon,
		    "CREATE SECRET a_mem (TYPE s3, SCOPE ('s3://bucket-a/', 's3://bucket-b/'), KEY_ID 'K_MEM', SECRET 'SM')");
		Run(ccon, "CREATE SECRET z_conn IN connection (TYPE s3, SCOPE 's3://bucket-a/', KEY_ID 'K_CONN', SECRET 'SC')");

		DistributedPlan plan;
		plan.secret_targets.push_back({"s3://bucket-b/f1.parquet", ""});
		plan.secret_targets.push_back({"s3://bucket-a/f2.parquet", ""});
		vector<string> blobs;
		ccon.context->RunFunctionInTransaction(
		    [&]() { blobs = CollectQuerySecrets(*ccon.context, with_tls, plan, ""); });
		REQUIRE(blobs.size() == 2);

		DuckDB worker_db(nullptr);
		RegisterTestSecretType(worker_db, "s3");
		Connection wcon(worker_db);
		wcon.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*wcon.context, with_tls, blobs);
			auto &sm = SecretManager::Get(*wcon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*wcon.context);
			auto ma = sm.LookupSecret(tx, "s3://bucket-a/f2.parquet", "s3");
			auto mb = sm.LookupSecret(tx, "s3://bucket-b/f1.parquet", "s3");
			REQUIRE(ma.HasMatch());
			REQUIRE(mb.HasMatch());
			REQUIRE(ma.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "K_CONN");
			REQUIRE(mb.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "K_MEM");
		});
	}

	SECTION("Same-name overlapping-scope secrets preserve connection over memory precedence") {
		DuckDB coord_db(nullptr);
		RegisterTestSecretType(coord_db, "s3");
		Connection ccon(coord_db);
		Run(ccon, "CREATE SECRET shared_s (TYPE s3, SCOPE ('s3://bucket-a/', 's3://bucket-b/'), KEY_ID 'K_MEM', SECRET "
		          "'SM')");
		Run(ccon,
		    "CREATE SECRET shared_s IN connection (TYPE s3, SCOPE 's3://bucket-a/', KEY_ID 'K_CONN', SECRET 'SC')");

		DistributedPlan plan;
		plan.secret_targets.push_back({"s3://bucket-b/f1.parquet", ""});
		plan.secret_targets.push_back({"s3://bucket-a/f2.parquet", ""});
		vector<string> blobs;
		ccon.context->RunFunctionInTransaction(
		    [&]() { blobs = CollectQuerySecrets(*ccon.context, with_tls, plan, ""); });
		REQUIRE(blobs.size() == 2);

		DuckDB worker_db(nullptr);
		RegisterTestSecretType(worker_db, "s3");
		Connection wcon(worker_db);
		wcon.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*wcon.context, with_tls, blobs);
			auto &sm = SecretManager::Get(*wcon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*wcon.context);
			auto ma = sm.LookupSecret(tx, "s3://bucket-a/f2.parquet", "s3");
			auto mb = sm.LookupSecret(tx, "s3://bucket-b/f1.parquet", "s3");
			REQUIRE(ma.HasMatch());
			REQUIRE(mb.HasMatch());
			REQUIRE(ma.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "K_CONN");
			REQUIRE(mb.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "K_MEM");
		});
	}

	SECTION("Pass 1 explicitly named lower-tier secret never overrides Pass 2 higher-tier secret") {
		DuckDB coord_db(nullptr);
		RegisterTestSecretType(coord_db, "s3");
		Connection ccon(coord_db);
		Run(ccon,
		    "CREATE SECRET a_mem (TYPE s3, SCOPE ('s3://bucket-a/', 's3://bucket-b/'), KEY_ID 'K_MEM', SECRET 'SM')");
		Run(ccon, "CREATE SECRET z_conn IN connection (TYPE s3, SCOPE 's3://bucket-a/', KEY_ID 'K_CONN', SECRET 'SC')");

		DistributedPlan plan;
		plan.secret_targets.push_back({"s3://bucket-b/f1.parquet", "a_mem"});
		plan.secret_targets.push_back({"s3://bucket-a/f2.parquet", ""});
		vector<string> blobs;
		ccon.context->RunFunctionInTransaction(
		    [&]() { blobs = CollectQuerySecrets(*ccon.context, with_tls, plan, ""); });
		REQUIRE(blobs.size() == 2);

		DuckDB worker_db(nullptr);
		RegisterTestSecretType(worker_db, "s3");
		Connection wcon(worker_db);
		wcon.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*wcon.context, with_tls, blobs);
			auto &sm = SecretManager::Get(*wcon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*wcon.context);
			auto by_name = sm.GetSecretByName(tx, "a_mem");
			REQUIRE(by_name != nullptr);
			REQUIRE(by_name->secret->Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "K_MEM");
			auto ma = sm.LookupSecret(tx, "s3://bucket-a/f2.parquet", "s3");
			REQUIRE(ma.HasMatch());
			REQUIRE(ma.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id").ToString() == "K_CONN");
		});
	}

	SECTION("Pass 2 lookup_cache accounts for non-serializable secrets shadowing a broader serializable secret") {
		DuckDB coord_db(nullptr);
		RegisterTestSecretType(coord_db, "s3");
		Connection ccon(coord_db);
		Run(ccon, "CREATE SECRET s3_broad (TYPE s3, SCOPE 's3://', KEY_ID 'K_BROAD', SECRET 'S_BROAD')");
		ccon.context->RunFunctionInTransaction([&]() {
			auto &sm = SecretManager::Get(*ccon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*ccon.context);
			auto nonser = make_uniq<NonSerializableTestSecret>(vector<string> {"s3://private/"}, Identifier("s3"),
			                                                   Identifier("config"), Identifier("s3_nonser"));
			sm.RegisterSecret(tx, std::move(nonser), OnCreateConflict::ERROR_ON_CONFLICT, SecretPersistType::TEMPORARY);

			DistributedPlan plan;
			plan.secret_targets.push_back({"s3://private/a.parquet", ""});
			plan.secret_targets.push_back({"s3://public/b.parquet", ""});
			const auto blobs = CollectQuerySecrets(*ccon.context, with_tls, plan, "");
			REQUIRE(blobs.size() == 1);
			REQUIRE(StringUtil::Contains(blobs[0], "K_BROAD"));
		});
	}
}

TEST_CASE("InstallQuerySecrets pre-validates redact_keys and nested secret_map Value types (DSK-SOURCE-020)",
          "[lakehouse][secrets][fuzz]") {
	TestCertificates certs;
	const auto with_tls = certs.Node();
	DuckDB db(nullptr);
	RegisterTestSecretType(db, "s3");
	Connection con(db);

	const LogicalType empty_struct_map(
	    LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType(
	                            LogicalTypeId::STRUCT, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {}))));
	const LogicalType int_child_map(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::INTEGER));
	const LogicalType empty_union(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {}));

	auto make_blob_with_raw_redact = [](const std::function<void(Serializer &)> &write_redact) {
		MemoryStream stream;
		BinarySerializer ser(stream);
		ser.Begin();
		ser.WriteProperty(100, "type", Identifier("s3"));
		ser.WriteProperty(101, "provider", Identifier("config"));
		ser.WriteProperty(102, "name", Identifier("crafted_redact"));
		ser.WriteList(103, "scope", 1, [](Serializer::List &l, idx_t) { l.WriteElement(string("s3://")); });
		ser.WriteProperty(104, "serialization_type", SecretSerializationType::KEY_VALUE_SECRET);
		auto map_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY);
		ser.WriteProperty(201, "secret_map", Value::MAP(ListType::GetChildType(map_type), {}));
		write_redact(ser);
		ser.End();
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	};

	auto make_blob_with_raw_entry_val = [](const std::function<void(Serializer &)> &write_val) {
		MemoryStream stream;
		BinarySerializer ser(stream);
		ser.Begin();
		ser.WriteProperty(100, "type", Identifier("s3"));
		ser.WriteProperty(101, "provider", Identifier("config"));
		ser.WriteProperty(102, "name", Identifier("crafted_entry"));
		ser.WriteList(103, "scope", 1, [](Serializer::List &l, idx_t) { l.WriteElement(string("s3://")); });
		ser.WriteProperty(104, "serialization_type", SecretSerializationType::KEY_VALUE_SECRET);
		ser.WriteObject(201, "secret_map", [&](Serializer &map) {
			map.WriteProperty(100, "type", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY));
			map.WriteProperty(101, "is_null", false);
			map.WriteObject(102, "value", [&](Serializer &obj) {
				obj.WriteList(100, "children", 1, [&](Serializer::List &entries, idx_t) {
					entries.WriteObject([&](Serializer &entry) {
						entry.WriteProperty(101, "is_null", false);
						entry.WriteObject(102, "value", [&](Serializer &eobj) {
							eobj.WriteList(100, "children", 2, [&](Serializer::List &fields, idx_t field_idx) {
								if (field_idx == 0) {
									fields.WriteObject([&](Serializer &k) {
										k.WriteProperty(101, "is_null", false);
										k.WriteProperty(102, "value", string("k"));
									});
								} else {
									fields.WriteObject(write_val);
								}
							});
						});
					});
				});
			});
		});
		ser.WriteProperty(202, "redact_keys", Value::LIST(LogicalType::VARCHAR, {}));
		ser.End();
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	};

	con.context->RunFunctionInTransaction([&]() {
		// redact_keys = LIST(TYPE) holding Value::TYPE(empty_struct_map) -> OOB [1] in MapType::ValueType.
		const auto blob_redact_malformed_type = make_blob_with_raw_redact([&](Serializer &ser) {
			ser.WriteProperty(202, "redact_keys", Value::LIST(LogicalType::TYPE(), {Value::TYPE(empty_struct_map)}));
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_redact_malformed_type}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// redact_keys = LIST(TYPE) with benign TYPE(INTEGER) must ALSO be rejected (only LIST(VARCHAR) allowed).
		const auto blob_redact_benign_type = make_blob_with_raw_redact([&](Serializer &ser) {
			ser.WriteProperty(202, "redact_keys",
			                  Value::LIST(LogicalType::TYPE(), {Value::TYPE(LogicalType::INTEGER)}));
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_redact_benign_type}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// redact_keys = LIST(int_child_map) with 1 empty element -> StructVector::GetEntries bad cast.
		const auto blob_redact_int_child_map = make_blob_with_raw_redact([&](Serializer &ser) {
			ser.WriteObject(202, "redact_keys", [&](Serializer &rk) {
				rk.WriteProperty(100, "type", LogicalType::LIST(int_child_map));
				rk.WriteProperty(101, "is_null", false);
				rk.WriteObject(102, "value", [&](Serializer &obj) {
					obj.WriteList(100, "children", 1, [&](Serializer::List &elems, idx_t) {
						elems.WriteObject([&](Serializer &elem) {
							elem.WriteProperty(101, "is_null", false);
							elem.WriteObject(102, "value", [](Serializer &mobj) {
								mobj.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
							});
						});
					});
				});
			});
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_redact_int_child_map}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// secret_map entry value with type = empty_struct_map and child Value::INTEGER(1).
		const auto blob_entry_empty_struct_map = make_blob_with_raw_entry_val([&](Serializer &val) {
			val.WriteProperty(100, "type", empty_struct_map);
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 1, [](Serializer::List &children, idx_t) {
					children.WriteObject([](Serializer &c) {
						c.WriteProperty(100, "type", LogicalType::INTEGER);
						c.WriteProperty(101, "is_null", false);
						c.WriteProperty(102, "value", int32_t(1));
					});
				});
			});
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_entry_empty_struct_map}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// secret_map entry value with type = UNION(StructTypeInfo({})) and empty children -> OOB children[0].
		const auto blob_entry_empty_union = make_blob_with_raw_entry_val([&](Serializer &val) {
			val.WriteProperty(100, "type", empty_union);
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
			});
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_entry_empty_union}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// secret_map entry value with type = LogicalType::TYPE() (must be rejected even when benign).
		const auto blob_entry_type_val =
		    make_blob_with_raw_entry_val([&](Serializer &val) { Value::TYPE(LogicalType::INTEGER).Serialize(val); });
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_entry_type_val}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// Additional malformed nested types in secret_map and redact_keys (malformed
		// LIST/ARRAY/STRUCT/UNION/DECIMAL/ENUM, NULL redact_keys, NULL key, extra struct children, non-VARCHAR redact
		// element).
		const LogicalType raw_list(LogicalTypeId::LIST);
		const LogicalType raw_array(LogicalTypeId::ARRAY);
		const LogicalType raw_struct(LogicalTypeId::STRUCT);
		const LogicalType raw_union(LogicalTypeId::UNION);
		const LogicalType raw_decimal(LogicalTypeId::DECIMAL);
		const LogicalType raw_enum(LogicalTypeId::ENUM);
		const LogicalType bad_union_tag(
		    LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {{"", LogicalType::INTEGER},
		                                                                               {"a", LogicalType::INTEGER}}));
		const LogicalType one_field_map(LogicalTypeId::MAP,
		                                make_uniq<ListTypeInfo>(LogicalType::STRUCT({{"key", LogicalType::VARCHAR}})));
		for (const auto &bad_t :
		     vector<LogicalType> {raw_list, raw_array, raw_struct, raw_union, raw_decimal, raw_enum, bad_union_tag,
		                          int_child_map, one_field_map, LogicalType::GEOMETRY()}) {
			const auto bad_val_blob = make_blob_with_raw_entry_val([&](Serializer &val) {
				val.WriteProperty(100, "type", bad_t);
				val.WriteProperty(101, "is_null", true);
			});
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {bad_val_blob}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		}
		const auto null_redact_blob = make_blob_with_raw_redact([](Serializer &ser) {
			ser.WriteObject(202, "redact_keys", [](Serializer &rk) {
				rk.WriteProperty(100, "type", LogicalType::LIST(LogicalType::VARCHAR));
				rk.WriteProperty(101, "is_null", true);
			});
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {null_redact_blob}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		const auto null_redact_elem_blob = make_blob_with_raw_redact([](Serializer &ser) {
			ser.WriteProperty(202, "redact_keys", Value::LIST(LogicalType::VARCHAR, {Value(LogicalType::VARCHAR)}));
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {null_redact_elem_blob}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		const auto wrong_redact_elem_blob = make_blob_with_raw_redact([](Serializer &ser) {
			ser.WriteObject(202, "redact_keys", [](Serializer &rk) {
				rk.WriteProperty(100, "type", LogicalType::LIST(LogicalType::VARCHAR));
				rk.WriteProperty(101, "is_null", false);
				rk.WriteObject(102, "value", [](Serializer &obj) {
					obj.WriteList(100, "children", 1, [](Serializer::List &elems, idx_t) {
						elems.WriteObject([](Serializer &e) {
							e.WriteProperty(100, "type", LogicalType::INTEGER);
							e.WriteProperty(101, "is_null", false);
							e.WriteProperty(102, "value", int32_t(1));
						});
					});
				});
			});
		});
		REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {wrong_redact_elem_blob}),
		                    Catch::Matchers::Contains("MALFORMED_SECRET"));

		// Valid KeyValueSecret carrying diverse allowed scalar + nested Value types round-trips cleanly.
		KeyValueSecret rich({"s3://"}, Identifier("s3"), Identifier("config"), Identifier("rich_secret"));
		rich.secret_map[Identifier("b")] = Value::BOOLEAN(true);
		rich.secret_map[Identifier("u8")] = Value::UTINYINT(1);
		rich.secret_map[Identifier("i8")] = Value::TINYINT(-1);
		rich.secret_map[Identifier("u16")] = Value::USMALLINT(2);
		rich.secret_map[Identifier("i16")] = Value::SMALLINT(-2);
		rich.secret_map[Identifier("u32")] = Value::UINTEGER(3);
		rich.secret_map[Identifier("i32")] = Value::INTEGER(-3);
		rich.secret_map[Identifier("u64")] = Value::UBIGINT(4);
		rich.secret_map[Identifier("i64")] = Value::BIGINT(-4);
		rich.secret_map[Identifier("u128")] = Value::UHUGEINT(5);
		rich.secret_map[Identifier("i128")] = Value::HUGEINT(-5);
		rich.secret_map[Identifier("f32")] = Value::FLOAT(1.5f);
		rich.secret_map[Identifier("f64")] = Value::DOUBLE(2.5);
		rich.secret_map[Identifier("dt")] = Value::DATE(date_t(100));
		rich.secret_map[Identifier("tm")] = Value::TIME(dtime_t(1000));
		rich.secret_map[Identifier("tmns")] = Value::TIME_NS(dtime_ns_t(1000));
		rich.secret_map[Identifier("tmz")] = Value::TIMETZ(dtime_tz_t(dtime_t(1000), 0));
		rich.secret_map[Identifier("ts")] = Value::TIMESTAMP(timestamp_t(1000));
		rich.secret_map[Identifier("tss")] = Value::TIMESTAMPSEC(timestamp_sec_t(10));
		rich.secret_map[Identifier("tsms")] = Value::TIMESTAMPMS(timestamp_ms_t(100));
		rich.secret_map[Identifier("tsns")] = Value::TIMESTAMPNS(timestamp_ns_t(1000));
		rich.secret_map[Identifier("tstz")] = Value::TIMESTAMPTZ(timestamp_tz_t(1000));
		rich.secret_map[Identifier("tstzns")] = Value::TIMESTAMPTZNS(timestamp_tz_ns_t(1000));
		rich.secret_map[Identifier("iv")] = Value::INTERVAL(1, 2, 3);
		rich.secret_map[Identifier("uu")] = Value::UUID(hugeint_t(42));
		rich.secret_map[Identifier("dec16")] = Value::DECIMAL(int16_t(123), 4, 2);
		rich.secret_map[Identifier("dec32")] = Value::DECIMAL(int32_t(12345), 9, 2);
		rich.secret_map[Identifier("dec64")] = Value::DECIMAL(int64_t(123456789), 18, 2);
		rich.secret_map[Identifier("dec128")] = Value::DECIMAL(hugeint_t(123456789), 20, 2);
		rich.secret_map[Identifier("s")] = Value("val");
		rich.secret_map[Identifier("bl")] = Value::BLOB_RAW(string("abc"));
		rich.secret_map[Identifier("bt")] = Value::BIT("1010");
		rich.secret_map[Identifier("sqlnull")] = Value(LogicalType::SQLNULL);
		rich.secret_map[Identifier("n")] = Value(LogicalType::VARCHAR);
		rich.secret_map[Identifier("lst")] = Value::LIST(LogicalType::VARCHAR, {Value("a"), Value("b")});
		rich.secret_map[Identifier("st")] = Value::STRUCT({{"f", Value("v")}});
		rich.secret_map[Identifier("mp")] =
		    Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, {Value("h")}, {Value("v")});
		rich.redact_keys.insert(Identifier("s"));
		MemoryStream rich_stream;
		BinarySerializer rich_ser(rich_stream);
		rich_ser.Begin();
		rich.Serialize(rich_ser);
		rich_ser.End();
		const string rich_blob(const_char_ptr_cast(rich_stream.GetData()), rich_stream.GetPosition());
		InstallQuerySecrets(*con.context, with_tls, {rich_blob});
		auto &sm = SecretManager::Get(*con.context);
		auto tx = CatalogTransaction::GetSystemCatalogTransaction(*con.context);
		auto fetched = sm.GetSecretByName(tx, "rich_secret");
		REQUIRE(fetched != nullptr);
		const auto &fetched_kv = fetched->secret->Cast<KeyValueSecret>();
		REQUIRE(fetched_kv.TryGetValue("s").ToString() == "val");
		REQUIRE(fetched_kv.TryGetValue("dec128").ToString() == "1234567.89");
		REQUIRE(fetched_kv.TryGetValue("mp").ToString() == "{h=v}");

		// Verify HTTP secrets still receive DuckDB's standard HTTP redacted keys in the single-pass parser.
		KeyValueSecret http_sec({"https://"}, Identifier("http"), Identifier("config"), Identifier("http_redact"));
		http_sec.secret_map[Identifier("bearer_token")] = Value("tok");
		MemoryStream http_stream;
		BinarySerializer http_ser(http_stream);
		http_ser.Begin();
		http_sec.Serialize(http_ser);
		http_ser.End();
		const string http_blob(const_char_ptr_cast(http_stream.GetData()), http_stream.GetPosition());
		InstallQuerySecrets(*con.context, with_tls, {http_blob});
		auto fetched_http = sm.GetSecretByName(tx, "http_redact");
		REQUIRE(fetched_http != nullptr);
		REQUIRE(fetched_http->secret->Cast<KeyValueSecret>().redact_keys.count(Identifier("bearer_token")) > 0);
	});
}

TEST_CASE("InstallQuerySecrets strict single-pass parser rejects malformed type metadata and nested payloads "
          "(DSK-SOURCE-020)",
          "[lakehouse][secrets][fuzz]") {
	TestCertificates certs;
	const auto with_tls = certs.Node();
	DuckDB db(nullptr);
	RegisterTestSecretType(db, "s3");
	Connection con(db);

	auto make_entry_blob = [](const std::function<void(Serializer &)> &write_val) {
		MemoryStream stream;
		BinarySerializer ser(stream);
		ser.Begin();
		ser.WriteProperty(100, "type", Identifier("s3"));
		ser.WriteProperty(101, "provider", Identifier("config"));
		ser.WriteProperty(102, "name", Identifier("crafted_entry"));
		ser.WriteList(103, "scope", 1, [](Serializer::List &l, idx_t) { l.WriteElement(string("s3://")); });
		ser.WriteProperty(104, "serialization_type", SecretSerializationType::KEY_VALUE_SECRET);
		ser.WriteObject(201, "secret_map", [&](Serializer &map) {
			map.WriteProperty(100, "type", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY));
			map.WriteProperty(101, "is_null", false);
			map.WriteObject(102, "value", [&](Serializer &obj) {
				obj.WriteList(100, "children", 1, [&](Serializer::List &entries, idx_t) {
					entries.WriteObject([&](Serializer &entry) {
						entry.WriteProperty(101, "is_null", false);
						entry.WriteObject(102, "value", [&](Serializer &eobj) {
							eobj.WriteList(100, "children", 2, [&](Serializer::List &fields, idx_t field_idx) {
								if (field_idx == 0) {
									fields.WriteObject([&](Serializer &k) {
										k.WriteProperty(101, "is_null", false);
										k.WriteProperty(102, "value", string("k"));
									});
								} else {
									fields.WriteObject(write_val);
								}
							});
						});
					});
				});
			});
		});
		ser.WriteProperty(202, "redact_keys", Value::LIST(LogicalType::VARCHAR, {}));
		ser.End();
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	};

	SECTION("ExtensionTypeInfo (tag 103) on scalar LogicalType must be rejected") {
		const auto blob = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				ExtensionTypeInfo ext_info;
				ext_info.properties["p"] = Value::INTEGER(1);
				auto info = make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO);
				info->extension_info = make_uniq<ExtensionTypeInfo>(std::move(ext_info));
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", false);
			val.WriteProperty(102, "value", int32_t(42));
		});
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		});
	}

	SECTION("Deleted tag 102 modifiers carrying bare ENUM or empty UNION must be rejected") {
		// Craft exact wire bytes for tag 102 modifiers inside nullable type_info using a tiny Serializable struct.
		struct RawTag102TypeInfo {
			std::function<void(Serializer &)> write_mod;
			void Serialize(Serializer &s) const {
				s.WriteProperty(100, "type", LogicalTypeInfoType::GENERIC_TYPE_INFO);
				s.WriteList(102, "modifiers", 1, [&](Serializer::List &l, idx_t) { l.WriteObject(write_mod); });
			}
		};
		auto make_tag102_blob = [&](const std::function<void(Serializer &)> &write_mod) {
			return make_entry_blob([&](Serializer &val) {
				val.WriteObject(100, "type", [&](Serializer &t) {
					t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
					auto ti = make_uniq<RawTag102TypeInfo>();
					ti->write_mod = write_mod;
					t.WriteProperty(101, "type_info", ti);
				});
				val.WriteProperty(101, "is_null", true);
			});
		};
		const auto blob_bare_enum = make_tag102_blob([](Serializer &mod) {
			mod.WriteProperty(100, "type", LogicalType::LIST(LogicalType(LogicalTypeId::ENUM)));
			mod.WriteProperty(101, "is_null", false);
			mod.WriteObject(102, "value",
			                [](Serializer &o) { o.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {}); });
		});
		const auto blob_empty_union = make_tag102_blob([](Serializer &mod) {
			const LogicalType empty_u(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {}));
			mod.WriteProperty(100, "type", empty_u);
			mod.WriteProperty(101, "is_null", false);
			mod.WriteObject(102, "value",
			                [](Serializer &o) { o.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {}); });
		});
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_bare_enum}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_empty_union}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		});
	}

	SECTION("VARIANT with OOB offset and under-populated TUPLE must be rejected") {
		const auto blob_variant = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::VARIANT());
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 4, [](Serializer::List &fields, idx_t idx) {
					if (idx == 0) {
						fields.WriteElement(Value::LIST(LogicalType::VARCHAR, {}));
					} else if (idx == 1) {
						fields.WriteElement(Value::LIST(LogicalType::STRUCT({{"key_id", LogicalType::UINTEGER},
						                                                     {"value_id", LogicalType::UINTEGER}}),
						                                {}));
					} else if (idx == 2) {
						fields.WriteElement(
						    Value::LIST(LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT},
						                                     {"byte_offset", LogicalType::UINTEGER}}),
						                {Value::STRUCT({{"type_id", Value::UTINYINT(1)},
						                                {"byte_offset", Value::UINTEGER(0x7FFFFFFFU)}})}));
					} else {
						fields.WriteElement(Value::BLOB_RAW(string()));
					}
				});
			});
		});
		const auto blob_tuple = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::TUPLE({LogicalType::INTEGER, LogicalType::INTEGER}));
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 0, [](Serializer::List &, idx_t) {});
			});
		});
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_variant}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_tuple}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		});
	}

	SECTION("Crafted EnumTypeInfo with huge values_count must be rejected without allocating") {
		struct HugeEnumTypeInfo {
			void Serialize(Serializer &s) const {
				s.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
				s.WriteProperty(200, "values_count", idx_t(250000000));
				s.WriteList(201, "values", 0, [](Serializer::List &, idx_t) {});
			}
		};
		const auto blob_enum = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::ENUM);
				auto ti = make_uniq<HugeEnumTypeInfo>();
				t.WriteProperty(101, "type_info", ti);
			});
			val.WriteProperty(101, "is_null", true);
		});
		Run(con, "SET memory_limit = '64MB'");
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_enum}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		});
	}

	SECTION("MAP with non-standard field names and oversized ARRAY must be rejected") {
		const LogicalType bad_field_map(LogicalTypeId::MAP,
		                                make_uniq<ListTypeInfo>(LogicalType::STRUCT(
		                                    {{"other_k", LogicalType::VARCHAR}, {"other_v", LogicalType::VARCHAR}})));
		const auto blob_bad_map = make_entry_blob([&](Serializer &val) {
			val.WriteProperty(100, "type", bad_field_map);
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_huge_array = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::ARRAY(LogicalType::INTEGER, 100000));
			val.WriteProperty(101, "is_null", true);
		});
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_bad_map}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {blob_huge_array}),
			                    Catch::Matchers::Contains("MALFORMED_SECRET"));
		});
	}

	SECTION("Strict parser edge cases: aliases, nested ANY, and domain/struct/map validation") {
		// 1. ExtensionTypeInfo on LIST_TYPE_INFO (an allowed LogicalTypeInfoType) must still be rejected.
		const auto blob_list_ext = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::LIST);
				auto info = make_uniq<ListTypeInfo>(LogicalType::INTEGER);
				info->extension_info = make_uniq<ExtensionTypeInfo>();
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		// 2. Non-empty type alias on LIST_TYPE_INFO.
		const auto blob_alias = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::LIST);
				auto info = make_uniq<ListTypeInfo>(LogicalType::INTEGER);
				info->alias = "aliased_list";
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		// 3. Invalid DECIMAL(0, 5) width/scale (raw wire struct avoids DecimalTypeInfo's Debug D_ASSERT).
		struct RawBadDecimalTypeInfo {
			void Serialize(Serializer &s) const {
				s.WriteProperty(100, "type", LogicalTypeInfoType::DECIMAL_TYPE_INFO);
				s.WriteProperty(200, "width", uint8_t(0));
				s.WriteProperty(201, "scale", uint8_t(5));
			}
		};
		const auto blob_bad_dec = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::DECIMAL);
				auto info = make_uniq<RawBadDecimalTypeInfo>();
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		// 4. Duplicate STRUCT field names, unnamed STRUCT, > 256 STRUCT fields.
		const auto blob_dup_struct = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type",
			                  LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"A", LogicalType::INTEGER}}));
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_empty_name_struct = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::STRUCT({{"", LogicalType::INTEGER}}));
			val.WriteProperty(101, "is_null", true);
		});
		child_list_t<LogicalType> huge_fields;
		for (idx_t i = 0; i < 257; i++) {
			huge_fields.emplace_back("f" + to_string(i), LogicalType::INTEGER);
		}
		const auto blob_huge_struct = make_entry_blob([&](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::STRUCT(huge_fields));
			val.WriteProperty(101, "is_null", true);
		});
		// 5. Nested ANY inside LIST(ANY), STRUCT(a ANY), MAP(VARCHAR, ANY) as concrete value.
		const auto blob_list_any = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::LIST(LogicalType::ANY));
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_struct_any = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::STRUCT({{"a", LogicalType::ANY}}));
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_map_any = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY));
			val.WriteProperty(101, "is_null", true);
		});
		// 6. Scalar with unexpected type_info, non-NULL SQLNULL, out-of-domain TIME, under/over-populated STRUCT,
		//    and NULL MAP entry.
		const auto blob_scalar_ti = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				auto info = make_uniq<ListTypeInfo>(LogicalType::INTEGER);
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_nonnull_sqlnull = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::SQLNULL);
			val.WriteProperty(101, "is_null", false);
			val.WriteProperty(102, "value", int32_t(0));
		});
		const auto blob_bad_time = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::TIME);
			val.WriteProperty(101, "is_null", false);
			val.WriteProperty(102, "value", int64_t(-1));
		});
		const auto blob_short_struct = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type",
			                  LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}}));
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 1,
				              [](Serializer::List &l, idx_t) { l.WriteElement(Value::INTEGER(1)); });
			});
		});
		const auto blob_long_struct = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 2,
				              [](Serializer::List &l, idx_t) { l.WriteElement(Value::INTEGER(1)); });
			});
		});
		const auto blob_null_map_entry = make_entry_blob([](Serializer &val) {
			val.WriteProperty(100, "type", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
			val.WriteProperty(101, "is_null", false);
			val.WriteObject(102, "value", [](Serializer &obj) {
				obj.WriteList(100, "children", 1, [](Serializer::List &l, idx_t) {
					l.WriteObject([](Serializer &e) { e.WriteProperty(101, "is_null", true); });
				});
			});
		});
		con.context->RunFunctionInTransaction([&]() {
			for (const auto &bad : vector<string> {
			         blob_list_ext, blob_alias, blob_bad_dec, blob_dup_struct, blob_empty_name_struct, blob_huge_struct,
			         blob_list_any, blob_struct_any, blob_map_any, blob_scalar_ti, blob_nonnull_sqlnull, blob_bad_time,
			         blob_short_struct, blob_long_struct, blob_null_map_entry}) {
				REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {bad}),
				                    Catch::Matchers::Contains("MALFORMED_SECRET"));
			}
		});
	}

	SECTION("Collated VARCHAR secrets round-trip, invalid STRING_TYPE_INFO rejected, nested NULLs linear-time") {
		// Valid SQL secret with collated VARCHAR option round-trips cleanly.
		Run(con, "CREATE SECRET s_col (TYPE http, BEARER_TOKEN ('tok' COLLATE NOCASE), SCOPE 'https://example.com')");
		DistributedPlan plan;
		plan.secret_targets.push_back({"https://example.com/a.parquet", ""});
		vector<string> blobs;
		con.context->RunFunctionInTransaction([&]() { blobs = CollectQuerySecrets(*con.context, with_tls, plan, ""); });
		REQUIRE(blobs.size() == 1);

		DuckDB worker_db(nullptr);
		Connection wcon(worker_db);
		wcon.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*wcon.context, with_tls, blobs);
			auto &sm = SecretManager::Get(*wcon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*wcon.context);
			auto match = sm.LookupSecret(tx, "https://example.com/a.parquet", "http");
			REQUIRE(match.HasMatch());
			const auto &kv = match.GetSecret().Cast<KeyValueSecret>();
			const auto tok = kv.TryGetValue("bearer_token");
			REQUIRE(tok.type().id() == LogicalTypeId::VARCHAR);
			REQUIRE(StringType::GetCollation(tok.type()) == "NOCASE");
			REQUIRE(StringValue::Get(tok) == "tok");
			REQUIRE(tok.ToString() == "tok");
			REQUIRE(kv.redact_keys.count(Identifier("bearer_token")) > 0);
		});

		// Unknown collation string on VARCHAR must stay safe across install and string extraction.
		const auto blob_unknown_coll = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::VARCHAR);
				auto info = make_uniq<StringTypeInfo>("UNKNOWN_COLL_XYZ");
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", false);
			val.WriteProperty(102, "value", string("secret_val"));
		});
		RegisterTestSecretType(worker_db, "s3");
		wcon.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*wcon.context, with_tls, {blob_unknown_coll});
			auto &sm = SecretManager::Get(*wcon.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*wcon.context);
			auto match = sm.LookupSecret(tx, "s3://example/file.parquet", "s3");
			REQUIRE(match.HasMatch());
			const auto v = match.GetSecret().Cast<KeyValueSecret>().TryGetValue("k");
			REQUIRE(StringType::GetCollation(v.type()) == "UNKNOWN_COLL_XYZ");
			REQUIRE(v.ToString() == "secret_val");
			REQUIRE(StringValue::Get(v) == "secret_val");
		});

		// STRING_TYPE_INFO on non-VARCHAR, non-STRING_TYPE_INFO on VARCHAR, and invalid UTF-8 collation must all be
		// rejected.
		const auto blob_str_info_on_int = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::INTEGER);
				auto info = make_uniq<StringTypeInfo>("NOCASE");
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_list_info_on_varchar = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::VARCHAR);
				auto info = make_uniq<ListTypeInfo>(LogicalType::INTEGER);
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_bad_utf8_collation = make_entry_blob([](Serializer &val) {
			val.WriteObject(100, "type", [](Serializer &t) {
				t.WriteProperty(100, "id", LogicalTypeId::VARCHAR);
				auto info = make_uniq<StringTypeInfo>(string("\xFF\xFE", 2));
				t.WriteProperty(101, "type_info", info);
			});
			val.WriteProperty(101, "is_null", true);
		});
		const auto blob_omitted_any_type =
		    make_entry_blob([](Serializer &val) { val.WriteProperty(101, "is_null", true); });
		con.context->RunFunctionInTransaction([&]() {
			for (const auto &bad : vector<string> {blob_str_info_on_int, blob_list_info_on_varchar,
			                                       blob_bad_utf8_collation, blob_omitted_any_type}) {
				REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, with_tls, {bad}),
				                    Catch::Matchers::Contains("MALFORMED_SECRET"));
			}
		});

		// Nested STRUCT LIST with many NULL elements deserializes cleanly in linear time without quadratic
		// ContainsAny re-traversal.
		child_list_t<LogicalType> inner_fields;
		for (idx_t i = 0; i < 64; i++) {
			inner_fields.emplace_back("f" + to_string(i), LogicalType::VARCHAR);
		}
		const auto outer_struct_type = LogicalType::STRUCT({{"inner", LogicalType::STRUCT(inner_fields)}});
		vector<Value> null_elements(2000, Value(outer_struct_type));
		KeyValueSecret nested_sec({"s3://"}, Identifier("s3"), Identifier("config"), Identifier("nested_nulls"));
		nested_sec.secret_map[Identifier("items")] = Value::LIST(outer_struct_type, std::move(null_elements));
		MemoryStream nested_stream;
		BinarySerializer nested_ser(nested_stream);
		nested_ser.Begin();
		nested_sec.Serialize(nested_ser);
		nested_ser.End();
		const string nested_blob(const_char_ptr_cast(nested_stream.GetData()), nested_stream.GetPosition());
		con.context->RunFunctionInTransaction([&]() {
			InstallQuerySecrets(*con.context, with_tls, {nested_blob});
			auto &sm = SecretManager::Get(*con.context);
			auto tx = CatalogTransaction::GetSystemCatalogTransaction(*con.context);
			auto fetched = sm.GetSecretByName(tx, "nested_nulls");
			REQUIRE(fetched != nullptr);
			const auto &items = fetched->secret->Cast<KeyValueSecret>().TryGetValue("items");
			REQUIRE(ListValue::GetChildren(items).size() == 2000);
		});
	}
}

TEST_CASE("SnapshotScan does not claim Hive partition locality while Hive joins stay intact (DSK-OPT-038, "
          "DSK-SOURCE-018)",
          "[lakehouse][join_order]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto hive_root = dir.Path("hive_src");
	Run(con, "COPY (SELECT i::BIGINT AS id, (i % 12)::BIGINT AS k, 'v_' || i AS s FROM range(12000) r(i)) TO '" +
	             hive_root + "' (FORMAT parquet, PARTITION_BY (k))");
	Run(con,
	    "CREATE VIEW hive_t AS SELECT * FROM read_parquet('" + hive_root + "/**/*.parquet', hive_partitioning = true)");

	// Register a lakehouse SnapshotScan over the same k=0..11 Parquet files, but override `k` with a catalog constant
	// (k_override = file_idx + 100) that differs from the Hive directory name. If SnapshotScan falsely claimed Hive
	// path locality, co-locating on `k` would route rows to the wrong Workers and drop matches.
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR),
	                MultiFileColumnDefinition("k", LogicalType::BIGINT)};
	const auto hive_files = SortedFilesUnder(hive_root);
	REQUIRE(hive_files.size() == 12);
	for (idx_t i = 0; i < hive_files.size(); i++) {
		spec->files.emplace_back(hive_files[i]);
		spec->constant_columns[i].emplace_back(2, Value::BIGINT(static_cast<int64_t>(i + 100)));
	}
	RegisterLakehouseTable(cluster.Instance(0), "lake_hive_like", spec);

	// Join-order partition discovery must recognize `hive_t` as Hive-partitioned and NEVER recognize `lake_hive_like`.
	con.context->RunFunctionInTransaction([&]() {
		auto find_logical_partitions = [&](const string &sql) {
			Parser parser(*con.context);
			parser.ParseQuery(sql);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			LogicalOperator *cur = planner.plan.get();
			while (cur->type != LogicalOperatorType::LOGICAL_GET) {
				cur = cur->children[0].get();
			}
			return FindBalancedLogicalPartitions(*con.context, cur->Cast<LogicalGet>(), 2);
		};
		REQUIRE_FALSE(find_logical_partitions("SELECT id, k FROM hive_t").empty());
		REQUIRE(find_logical_partitions("SELECT id, k FROM lake_hive_like()").empty());
	});

	// Joining lakehouse SnapshotScan with a Hive-partitioned scan matches single-node DuckDB exactly.
	cluster.Compare("SELECT count(*), sum(l.id + h.id), max(l.k) FROM lake_hive_like() l "
	                "JOIN hive_t h ON l.id = h.id AND l.k >= 100");
	cluster.Compare("SELECT h.k, count(*), sum(l.k) FROM lake_hive_like() l "
	                "JOIN hive_t h ON l.id = h.id GROUP BY h.k ORDER BY h.k",
	                /*ordered=*/true);
}

TEST_CASE("Distributed lakehouse COPY integrates with BeginCopyLocked and trailing-slash cleanup (DSK-WRITE-016, "
          "DSK-WRITE-020, DSK-WRITE-021)",
          "[lakehouse][copy]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS id, range %% 5 AS p, 'r_' || range AS s FROM range(%d, %d)) TO '%s'",
		             i * 2000, (i + 1) * 2000, dir.Path(StringUtil::Format("src/%d.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
	Run(con, "CREATE TABLE local_filter AS SELECT i % 5 AS p FROM range(5) r(i)");

	SECTION("Transactional OVERWRITE RETURN_STATS joining a Coordinator table rolls back and commits cleanly") {
		const auto target = dir.Path("lh_local_join_out");
		std::filesystem::create_directories(target);
		const auto old_file = target + "/old.parquet";
		Run(con, "COPY (SELECT -1::BIGINT AS id, 0::BIGINT AS p, 'old' AS s) TO '" + old_file + "' (FORMAT parquet)");

		const string sql = "COPY (SELECT src.id, src.p, src.s FROM src JOIN local_filter USING (p)) TO '" + target +
		                   "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE, RETURN_STATS)";
		Run(con, "BEGIN");
		auto rb_res = cluster.RunDistributed(sql);
		REQUIRE(rb_res->RowCount() >= 3);
		REQUIRE(std::filesystem::exists(old_file));
		Run(con, "ROLLBACK");
		REQUIRE(SortedFilesUnder(target) == vector<string> {old_file});

		Run(con, "BEGIN");
		auto cm_res = cluster.RunDistributed(sql);
		REQUIRE(cm_res->RowCount() >= 3);
		Run(con, "COMMIT");
		REQUIRE_FALSE(std::filesystem::exists(old_file));
		REQUIRE(SortedFilesUnder(target).size() >= 3);
	}

	SECTION("Failed RETURN_STATS COPY into a new directory with trailing slash removes the directory") {
		const auto target_slash = dir.Path("lh_new_trailing") + "/";
		const string sql = "COPY (SELECT src.id, src.p, CASE WHEN src.id = 500 THEN error('lh_boom') ELSE src.s END "
		                   "AS s FROM src JOIN local_filter USING (p)) TO '" +
		                   target_slash + "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)";
		REQUIRE_THAT(cluster.FailDistributed(sql), Catch::Matchers::Contains("lh_boom"));
		REQUIRE_FALSE(std::filesystem::exists(dir.Path("lh_new_trailing")));
	}

	SECTION("GetQuery pre-prepares COPY before BeginCopy claims it without capturing late Worker files") {
		const auto target = dir.Path("pre_prepared_out");
		std::filesystem::create_directories(target);
		const auto old_file = target + "/old.parquet";
		const auto late_worker_file = target + "/data_pretag_worker0.parquet";
		Run(con, "COPY (SELECT 1::BIGINT AS id) TO '" + old_file + "' (FORMAT parquet)");

		auto plan = make_shared_ptr<DistributedPlan>();
		plan->cluster_name = "test";
		plan->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
		plan->copy_targets.push_back({target, CopyOverwriteMode::COPY_OVERWRITE, "pretag", false, false});

		struct PrePrepareInfo : public TableFunctionInfo {
			shared_ptr<DistributedPlan> plan;
			string target;
			string late_file;
		};
		struct PrePrepareBind : public TableFunctionData {
			optional_ptr<const PrePrepareInfo> info;
		};
		struct PrePrepareState : public GlobalTableFunctionState {
			bool done = false;
		};
		TableFunction pre_fn(
		    "test_preprepare_copy", {},
		    [](ClientContext &ctx, TableFunctionInput &input, DataChunk &) {
			    auto &gstate = input.global_state->Cast<PrePrepareState>();
			    if (gstate.done) {
				    return;
			    }
			    gstate.done = true;
			    const auto &info = *input.bind_data->Cast<PrePrepareBind>().info;
			    auto state = CoordinatorState::Get(ctx);
			    // Simulate CoordinatorStage calling GetQuery before DistributedCopy::GetGlobalSinkState runs.
			    auto running = state->GetQuery(ctx, info.plan);
			    REQUIRE(running != nullptr);
			    // Simulate a Worker writing its file before DistributedCopy::GetGlobalSinkState calls BeginCopy.
			    {
				    std::ofstream out(info.late_file);
				    out << "worker_output";
			    }
			    const auto copy_id =
			        state->BeginCopy(ctx, info.target, CopyOverwriteMode::COPY_OVERWRITE, "pretag", false);
			    REQUIRE(copy_id == 0);
			    state->MarkCopyProduced(copy_id, {info.late_file});
			    state->MarkCopyProduced(999, {}); // Out-of-bounds copy_id is a safe no-op.
		    },
		    [](ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
		       vector<Identifier> &names) -> unique_ptr<FunctionData> {
			    types.push_back(LogicalType::INTEGER);
			    names.emplace_back("ok");
			    auto bind = make_uniq<PrePrepareBind>();
			    bind->info = &input.info->Cast<PrePrepareInfo>();
			    return std::move(bind);
		    },
		    [](ClientContext &, TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
			    return make_uniq<PrePrepareState>();
		    });
		auto fn_info = make_shared_ptr<PrePrepareInfo>();
		fn_info->plan = plan;
		fn_info->target = target;
		fn_info->late_file = late_worker_file;
		pre_fn.function_info = std::move(fn_info);
		ExtensionLoader loader(*cluster.Instance(0).instance, "test_preprepare");
		loader.RegisterFunction(std::move(pre_fn));

		Run(con, "FROM test_preprepare_copy()");
		// Pre-existing old.parquet MUST be deleted, while late_worker_file written after GetQuery MUST survive!
		REQUIRE_FALSE(std::filesystem::exists(old_file));
		REQUIRE(std::filesystem::exists(late_worker_file));
	}
}

TEST_CASE("SnapshotScan rejects custom FinalizeScan wrappers, extra per-file filters, and custom expressions "
          "(DSK-SOURCE-018, DSK-SOURCE-019)",
          "[lakehouse]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("sh_0.parquet");
	const auto f1 = dir.Path("sh_1.parquet");
	Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 5)) TO '" + f0 + "' (FORMAT parquet)");
	Run(con, "COPY (SELECT range::BIGINT AS id FROM range(5, 10)) TO '" + f1 + "' (FORMAT parquet)");

	SECTION("TableFunctionMultiFileWrapper subclass with custom FinalizeScan falls back locally (empty and 2 files)") {
		auto empty_spec = make_shared_ptr<LakehouseTableSpec>();
		empty_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		empty_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		empty_spec->finalizing_wrapper = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_fin_empty", empty_spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT id FROM lake_fin_empty()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*Run(con, "SELECT id FROM lake_fin_empty() ORDER BY id")) == vector<string> {"9999"});

		auto two_spec = make_shared_ptr<LakehouseTableSpec>(*empty_spec);
		two_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_fin_two", two_spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*), max(id) FROM lake_fin_two()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*Run(con, "SELECT count(*), max(id) FROM lake_fin_two()")) == vector<string> {"11 | 9999"});
	}

	SECTION("Custom MultiFileReader attaching extra per-file filter never resurrects filtered rows") {
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		spec->attach_extra_file_filter = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_extra_filter", spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT id FROM lake_extra_filter()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		auto actual = Rows(*Run(con, "SELECT id FROM lake_extra_filter() ORDER BY id"));
		Run(con, "SET duckskein_execution = 'off'");
		auto expected = Rows(*Run(con, "SELECT id FROM lake_extra_filter() ORDER BY id"));
		REQUIRE(actual == expected);
		REQUIRE(std::find(actual.begin(), actual.end(), "2") == actual.end());
	}

	SECTION("Filtered session expression moved to expression_map and custom virtual/column expressions fall back") {
		// (a) Filtered session expression moved into reader->expression_map via GetVirtualColumnExpression.
		auto sess_spec = make_shared_ptr<LakehouseTableSpec>();
		sess_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		sess_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		sess_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		sess_spec->file_row_number_option = true;
		sess_spec->override_file_row_number_session = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_frn_sess", sess_spec);

		REQUIRE_THAT(
		    cluster.FailDistributed("SELECT id, file_row_number FROM lake_frn_sess() WHERE file_row_number >= 0"),
		    Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		auto sess_on = Rows(*Run(con, "SELECT id, file_row_number FROM lake_frn_sess() WHERE file_row_number >= 0 "
		                              "ORDER BY id"));
		Run(con, "SET duckskein_execution = 'off'");
		auto sess_off = Rows(*Run(con, "SELECT id, file_row_number FROM lake_frn_sess() WHERE file_row_number >= 0 "
		                               "ORDER BY id"));
		REQUIRE(sess_on == sess_off);

		// (b) Custom GetVirtualColumnExpression override on standard file_row_number (+ 100) is not silently discarded.
		auto frn_spec = make_shared_ptr<LakehouseTableSpec>();
		frn_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		frn_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		frn_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		frn_spec->file_row_number_option = true;
		frn_spec->override_file_row_number_expr = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_frn_override", frn_spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT id, file_row_number FROM lake_frn_override()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		auto frn_on = Rows(*Run(con, "SELECT id, file_row_number FROM lake_frn_override() ORDER BY id"));
		Run(con, "SET duckskein_execution = 'off'");
		auto frn_off = Rows(*Run(con, "SELECT id, file_row_number FROM lake_frn_override() ORDER BY id"));
		REQUIRE(frn_on == frn_off);
		REQUIRE(frn_on[0] == "0 | 100");

		// (c) Custom expression on a regular column is not silently discarded.
		auto expr_spec = make_shared_ptr<LakehouseTableSpec>();
		expr_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		expr_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		expr_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		expr_spec->custom_mapping_expr = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_custom_expr", expr_spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT id FROM lake_custom_expr()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		auto expr_on = Rows(*Run(con, "SELECT id FROM lake_custom_expr() ORDER BY id"));
		Run(con, "SET duckskein_execution = 'off'");
		auto expr_off = Rows(*Run(con, "SELECT id FROM lake_custom_expr() ORDER BY id"));
		REQUIRE(expr_on == expr_off);
		REQUIRE(expr_on[0] == "1000");
	}

	SECTION("BY_FIELD_ID renamed column with union_by_name and custom FinalizeBind preserves real values on Workers") {
		const auto fid_f0 = dir.Path("fid_rename_0.parquet");
		const auto fid_f1 = dir.Path("fid_rename_1.parquet");
		Run(con, "COPY (SELECT 1::BIGINT AS id, 10::BIGINT AS old_c) TO '" + fid_f0 +
		             "' (FORMAT parquet, FIELD_IDS {id: 1, old_c: 2})");
		Run(con, "COPY (SELECT 2::BIGINT AS id, 20::BIGINT AS old_c) TO '" + fid_f1 +
		             "' (FORMAT parquet, FIELD_IDS {id: 1, old_c: 2})");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(fid_f0), OpenFileInfo(fid_f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
		spec->union_by_name = true;
		spec->skip_base_finalize_bind = true;
		MultiFileColumnDefinition col_id("id", LogicalType::BIGINT);
		col_id.identifier = Value::INTEGER(1);
		MultiFileColumnDefinition col_new("new_c", LogicalType::BIGINT);
		col_new.identifier = Value::INTEGER(2);
		spec->schema = {std::move(col_id), std::move(col_new)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_fid_union_rename", spec);

		cluster.Compare("SELECT id, new_c FROM lake_fid_union_rename() ORDER BY id", /*ordered=*/true);
		auto dist = cluster.RunDistributed("SELECT new_c FROM lake_fid_union_rename() ORDER BY new_c");
		REQUIRE(Rows(*dist) == vector<string> {"10", "20"});
	}

	SECTION(
	    "Logical filename in constant_map differing from physical path matches local DuckDB under filters and joins") {
		const auto dim_fn = dir.Path("dim_logical_fn.parquet");
		Run(con, "COPY (SELECT 'logical/part0.parquet'::VARCHAR AS filename) TO '" + dim_fn + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->filename_option = true;
		spec->skip_dynamic_filter_pushdown = true;
		spec->populate_union_readers = true;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		// Column 1 is the generated filename column from filename_option = true.
		spec->constant_columns[0] = {{1, Value("logical/part0.parquet")}};
		spec->constant_columns[1] = {{1, Value("logical/part1.parquet")}};
		RegisterLakehouseTable(cluster.Instance(0), "lake_logical_fn", spec);

		cluster.Compare("SELECT filename, count(*), sum(id) FROM lake_logical_fn() "
		                "WHERE filename = 'logical/part0.parquet' GROUP BY filename",
		                /*ordered=*/true);
		auto where_res = cluster.RunDistributed("SELECT filename, count(*), sum(id) FROM lake_logical_fn() "
		                                        "WHERE filename = 'logical/part0.parquet' GROUP BY filename");
		REQUIRE(Rows(*where_res) == vector<string> {"logical/part0.parquet | 5 | 10"});

		const string join_sql = "SELECT l.filename, count(*), sum(l.id) FROM lake_logical_fn() l "
		                        "JOIN read_parquet('" +
		                        dim_fn + "') d ON l.filename = d.filename GROUP BY l.filename";
		cluster.Compare(join_sql, /*ordered=*/true);
		auto join_res = cluster.RunDistributed(join_sql);
		REQUIRE(Rows(*join_res) == vector<string> {"logical/part0.parquet | 5 | 10"});

		// Relative paths with projected filename_idx must not be silently rewritten to absolute paths: force mode
		// refuses cleanly and on mode falls back locally with the exact relative filename.
		const auto rel_p = std::filesystem::relative(f0);
		auto rel_spec = make_shared_ptr<LakehouseTableSpec>();
		rel_spec->files = {OpenFileInfo(rel_p.string())};
		rel_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		rel_spec->filename_option = true;
		rel_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_rel_fn", rel_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT filename, count(*) FROM lake_rel_fn() GROUP BY filename"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("cannot open the files of a scan"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT filename, count(*) FROM lake_rel_fn() GROUP BY filename") ==
		        rel_p.string() + " | 5");

		// Conflicting catalog Hive partition override clears hive_partitioning_indexes and prunes via constant_columns.
		std::filesystem::create_directories(dir.Path("hp=phys0"));
		std::filesystem::create_directories(dir.Path("hp=phys1"));
		const auto hf0 = dir.Path("hp=phys0/part0.parquet");
		const auto hf1 = dir.Path("hp=phys1/part1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 5)) TO '" + hf0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(5, 10)) TO '" + hf1 + "' (FORMAT parquet)");
		const auto dim_hp = dir.Path("dim_hp_override.parquet");
		Run(con, "COPY (SELECT 'logical_hp0'::VARCHAR AS hp) TO '" + dim_hp + "' (FORMAT parquet)");
		auto hp_spec = make_shared_ptr<LakehouseTableSpec>();
		hp_spec->files = {OpenFileInfo(hf0), OpenFileInfo(hf1)};
		hp_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		hp_spec->hive_partitioning = true;
		hp_spec->skip_dynamic_filter_pushdown = true;
		hp_spec->populate_union_readers = true;
		hp_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		// Column 1 is the generated Hive column `hp`.
		hp_spec->constant_columns[0] = {{1, Value("logical_hp0")}};
		hp_spec->constant_columns[1] = {{1, Value("logical_hp1")}};
		RegisterLakehouseTable(cluster.Instance(0), "lake_hp_override", hp_spec);
		const string hp_join = "SELECT l.hp, count(*), sum(l.id) FROM lake_hp_override() l "
		                       "JOIN read_parquet('" +
		                       dim_hp + "') d ON l.hp = d.hp GROUP BY l.hp";
		cluster.Compare(hp_join, /*ordered=*/true);
		auto hp_res = cluster.RunDistributed(hp_join);
		REQUIRE(Rows(*hp_res) == vector<string> {"logical_hp0 | 5 | 10"});

		// Virtual COLUMN_IDENTIFIER_FILENAME override (different from file.path) and invalid FILE_INDEX override must
		// refuse cleanly rather than silently using physical path / bad index on Workers.
		auto vfn_spec = make_shared_ptr<LakehouseTableSpec>();
		vfn_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		vfn_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		vfn_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		vfn_spec->constant_columns[0] = {
		    {MultiFileReader::COLUMN_IDENTIFIER_FILENAME, Value("virtual/override0.parquet")}};
		vfn_spec->constant_columns[1] = {
		    {MultiFileReader::COLUMN_IDENTIFIER_FILENAME, Value("virtual/override1.parquet")}};
		RegisterLakehouseTable(cluster.Instance(0), "lake_vfn_override", vfn_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT id, filename FROM lake_vfn_override()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("virtual filename"));
		auto vfidx_spec = make_shared_ptr<LakehouseTableSpec>();
		vfidx_spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		vfidx_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		vfidx_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		vfidx_spec->constant_columns[0] = {{MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX, Value("bad_index_type")}};
		vfidx_spec->constant_columns[1] = {{MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX, Value("bad_index_type")}};
		RegisterLakehouseTable(cluster.Instance(0), "lake_vfidx_override", vfidx_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT id, file_index FROM lake_vfidx_override()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT") &&
		                 Catch::Matchers::Contains("virtual file_index"));
	}

	SECTION("Unsupported extra named_parameter on Parquet wrapper falls back cleanly under execution='on'") {
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		spec->add_extra_unsupported_kwarg = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_extra_kwarg", spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(id) FROM lake_extra_kwarg()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT sum(id) FROM lake_extra_kwarg()") == "45");
	}
}

TEST_CASE("SnapshotScan codec validates default_expression, column_ids, types, nested children, and delete bounds "
          "(DSK-IR-009, DSK-SOURCE-019)",
          "[lakehouse][fuzz]") {
	TestCluster cluster(3, 2);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto f0 = dir.Path("sec_0.parquet");
	Run(con, "COPY (SELECT range::BIGINT AS id, {'a': range::INTEGER} AS st, [range::INTEGER] AS ls, "
	         "MAP {'k': range::INTEGER} AS mp FROM range(0, 10)) TO '" +
	             f0 + "' (FORMAT parquet)");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(f0)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->file_row_number_option = true;
	MultiFileColumnDefinition col_mp("mp", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER));
	col_mp.children.emplace_back("key", LogicalType::VARCHAR);
	col_mp.children.emplace_back("value", LogicalType::INTEGER);
	spec->schema = {
	    MultiFileColumnDefinition("id", LogicalType::BIGINT),
	    MultiFileColumnDefinition::CreateNested("st", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})),
	    MultiFileColumnDefinition::CreateNested("ls", LogicalType::LIST(LogicalType::INTEGER)),
	    std::move(col_mp),
	};
	RegisterLakehouseTable(cluster.Instance(0), "lake_sec", spec);

	SECTION("Crafted default_expression, virtual_columns types, schema/columns types, and column_ids fail DecodePlan") {
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id, st, ls, mp, file_row_number FROM lake_sec()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;

			auto expect_decode_throws = [&](const std::function<void(FrozenSnapshotScan &)> &corrupt) {
				FrozenSnapshotScan bad = frozen;
				corrupt(bad);
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};

			// Crafted getenv('PATH') and current_setting('TimeZone') default_expressions in schema and columns.
			expect_decode_throws([](FrozenSnapshotScan &b) {
				vector<unique_ptr<ParsedExpression>> args;
				args.push_back(ConstantExpression::FromValue(Value("PATH")));
				b.reader_bind.schema[0].default_expression = make_uniq<FunctionExpression>("getenv", std::move(args));
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				vector<unique_ptr<ParsedExpression>> args;
				args.push_back(ConstantExpression::FromValue(Value("TimeZone")));
				b.columns[0].default_expression = make_uniq<FunctionExpression>("current_setting", std::move(args));
			});
			// Crafted virtual_columns type mismatches for file_row_number, filename, empty, and rowid.
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.virtual_columns[MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER] =
				    TableColumn("file_row_number", LogicalType::VARCHAR);
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.virtual_columns[MultiFileReader::COLUMN_IDENTIFIER_FILENAME] =
				    TableColumn("filename", LogicalType::BIGINT);
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.virtual_columns[COLUMN_IDENTIFIER_EMPTY] = TableColumn("empty", LogicalType::BIGINT);
			});
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.virtual_columns[COLUMN_IDENTIFIER_ROW_ID] = TableColumn("rowid", LogicalType::VARCHAR);
			});
			// Crafted types[file_row_number_idx] != BIGINT, types[filename_idx] != VARCHAR, schema.size() >
			// types.size().
			expect_decode_throws([](FrozenSnapshotScan &b) {
				const auto idx = b.reader_bind.file_row_number_idx.GetIndex();
				b.types[idx] = LogicalType::VARCHAR;
				b.columns[idx].type = LogicalType::VARCHAR;
			});
			expect_decode_throws([](FrozenSnapshotScan &b) { b.reader_bind.filename_idx = 0; });
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema.emplace_back("extra_col", LogicalType::BIGINT);
				b.reader_bind.schema.emplace_back("extra_col2", LogicalType::BIGINT);
			});
			// Crafted bind_data.types = [] with PhysicalTableScan::column_ids = [0, ...].
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.types.clear();
				b.names.clear();
				b.columns.clear();
				b.reader_bind.schema.clear();
				b.reader_bind.file_row_number_idx.SetInvalid();
				b.reader_bind.filename_idx.SetInvalid();
			});
			// Crafted columns[i].type != types[i] and schema[i].type != types[i].
			expect_decode_throws([](FrozenSnapshotScan &b) { b.columns[0].type = LogicalType::VARCHAR; });
			expect_decode_throws([](FrozenSnapshotScan &b) { b.reader_bind.schema[0].type = LogicalType::VARCHAR; });
			// Crafted nested STRUCT / LIST / ARRAY / MAP / UNION children arity & type mismatches.
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema[1].children.push_back(MultiFileColumnDefinition("extra", LogicalType::INTEGER));
			});
			expect_decode_throws(
			    [](FrozenSnapshotScan &b) { b.reader_bind.schema[1].children[0].type = LogicalType::VARCHAR; });
			expect_decode_throws(
			    [](FrozenSnapshotScan &b) { b.reader_bind.schema[2].children[0].type = LogicalType::VARCHAR; });
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema[2].children.emplace_back("extra_list_child", LogicalType::INTEGER);
			});
			expect_decode_throws(
			    [](FrozenSnapshotScan &b) { b.reader_bind.schema[3].children[1].type = LogicalType::VARCHAR; });
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.reader_bind.schema[3].children.emplace_back("third_map_child", LogicalType::INTEGER);
			});
			// Valid 1-child MAP (key_value struct), valid/invalid ARRAY, and valid/invalid UNION children validation.
			{
				FrozenSnapshotScan ok_nested = frozen;
				const auto map_kv_type = ListType::GetChildType(ok_nested.types[3]);
				ok_nested.columns[3].children = {MultiFileColumnDefinition("key_value", map_kv_type)};
				ok_nested.reader_bind.schema[3].children = {MultiFileColumnDefinition("key_value", map_kv_type)};
				const auto arr_t = LogicalType::ARRAY(LogicalType::INTEGER, 2);
				ok_nested.types[0] = arr_t;
				ok_nested.columns[0].type = arr_t;
				ok_nested.columns[0].children = {MultiFileColumnDefinition("elem", LogicalType::INTEGER)};
				ok_nested.reader_bind.schema[0].type = arr_t;
				ok_nested.reader_bind.schema[0].children = {MultiFileColumnDefinition("elem", LogicalType::INTEGER)};
				const auto union_t = LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}});
				ok_nested.types[1] = union_t;
				ok_nested.columns[1].type = union_t;
				ok_nested.columns[1].children = {MultiFileColumnDefinition("a", LogicalType::INTEGER),
				                                 MultiFileColumnDefinition("b", LogicalType::VARCHAR)};
				ok_nested.reader_bind.schema[1].type = union_t;
				ok_nested.reader_bind.schema[1].children = {MultiFileColumnDefinition("a", LogicalType::INTEGER),
				                                            MultiFileColumnDefinition("b", LogicalType::VARCHAR)};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok_nested.entries[0].file});
				const auto saved_returned_types = scan.returned_types;
				scan.returned_types = ok_nested.types;
				scan.bind_data = MakeSnapshotBindData(ok_nested, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				// Invalid ARRAY (2 children) and invalid UNION (1 child) must throw SerializationException.
				FrozenSnapshotScan bad_arr = ok_nested;
				bad_arr.columns[0].children.emplace_back("extra", LogicalType::INTEGER);
				scan.bind_data = MakeSnapshotBindData(bad_arr, part_list);
				REQUIRE_THROWS_AS(DecodePlan(*con.context, EncodePlan(*con.context, scan), restored),
				                  SerializationException);
				FrozenSnapshotScan bad_union = ok_nested;
				bad_union.columns[1].children.pop_back();
				scan.bind_data = MakeSnapshotBindData(bad_union, part_list);
				REQUIRE_THROWS_AS(DecodePlan(*con.context, EncodePlan(*con.context, scan), restored),
				                  SerializationException);
				scan.returned_types = saved_returned_types;
			}
			// Invalid column_ids (named ColumnIndex without primary index, unknown virtual column) and OOB
			// projection_ids fail ValidateDecodedSnapshotScan, and DynamicFilterPushdown rejects OOB/mismatched
			// constant_columns.
			{
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				const auto saved_cids = scan.column_ids;
				const auto saved_pids = scan.projection_ids;
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.projection_ids = {99};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				scan.projection_ids = saved_pids;
				scan.column_ids = {ColumnIndex("named_only")};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				scan.column_ids = {ColumnIndex(VIRTUAL_COLUMN_START + 999)};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				scan.column_ids = saved_cids;

				// DynamicFilterPushdown defensive validation on corrupted constant_columns.
				auto expect_dyn_throws = [&](const vector<pair<idx_t, Value>> &bad_consts,
				                             const vector<ColumnIndex> &cids, const vector<LogicalType> &ctypes) {
					FrozenSnapshotScan bad_dyn = frozen;
					bad_dyn.entries[0].constant_columns = bad_consts;
					auto bd = MakeSnapshotBindData(bad_dyn, part_list);
					auto &mfbd = bd->Cast<MultiFileBindData>();
					TableFilterSet tfs;
					tfs.PushFilter(
					    ProjectionIndex(bad_consts[0].first),
					    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true))));
					MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, ctypes, cids, tfs);
					REQUIRE_THROWS_AS(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo),
					                  SerializationException);
				};
				expect_dyn_throws({{99, Value::BIGINT(1)}}, frozen.types.empty() ? vector<ColumnIndex> {} : saved_cids,
				                  frozen.types);
				expect_dyn_throws({{0, Value::BIGINT(1)}}, {ColumnIndex(99)}, frozen.types);
				expect_dyn_throws({{0, Value("wrong_type")}}, {ColumnIndex(0)}, frozen.types);
			}
			// Exceeding MAX_FROZEN_DELETED_ROWS on wire must fail DeserializeSnapshotScan.
			expect_decode_throws([](FrozenSnapshotScan &b) {
				b.entries[0].deleted_rows.resize(262145);
				for (idx_t i = 0; i < b.entries[0].deleted_rows.size(); i++) {
					b.entries[0].deleted_rows[i] = i;
				}
			});
		});
	}

	SECTION("Row-group splitting slices frozen deleted_rows per Worker and exceeding cap falls back locally") {
		const auto rg_pq = dir.Path("rg_deletes.parquet");
		// 6000 rows across 6 row groups (1000 rows per row group).
		Run(con, "COPY (SELECT range::BIGINT AS id, repeat('a', 64) AS pad FROM range(0, 6000)) TO '" + rg_pq +
		             "' (FORMAT parquet, ROW_GROUP_SIZE 1000)");
		auto rg_spec = make_shared_ptr<LakehouseTableSpec>();
		rg_spec->files = {OpenFileInfo(rg_pq)};
		rg_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		rg_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		// Put distinct deletes in every row group: 10, 1010, 2010, 3010, 4010, 5010.
		rg_spec->positional_deletes[0] = {10, 1010, 2010, 3010, 4010, 5010};
		RegisterLakehouseTable(cluster.Instance(0), "lake_rg_del", rg_spec);

		cluster.Compare("SELECT count(*), sum(id) FROM lake_rg_del()");
		// Verify MakeSnapshotBindData slices deleted_rows strictly to each Worker's assigned row group range.
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id FROM lake_rg_del()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			const vector<string> split_workers {"w0", "w1", "w2"};
			auto split =
			    SplitScanFiles(frozen.files, split_workers, /*ordered=*/true, [&](const vector<OpenFileInfo> &cut) {
				    vector<idx_t> counts;
				    for (const auto &file : cut) {
					    counts.push_back(CountSnapshotFileRowGroups(*con.context, frozen, file));
				    }
				    return counts;
			    });
			REQUIRE(split.size() == 3);
			idx_t total_sliced_deletes = 0;
			for (idx_t w = 0; w < 3; w++) {
				auto part_files = split[w]->GetAllFiles();
				REQUIRE(part_files.size() == 1);
				REQUIRE(part_files[0].row_groups.has_value());
				auto bd = MakeSnapshotBindData(frozen, split[w]);
				// Encode and decode to verify only this Worker's row-group deletes travel over the wire.
				scan.function = frozen.function;
				scan.bind_data = std::move(bd);
				const auto encoded = EncodePlan(*con.context, scan);
				// Ensure each Worker's serialized plan contains strictly fewer than all 6 deletes.
				PhysicalPlan restored(Allocator::Get(*con.context));
				auto &rscan = DecodePlan(*con.context, encoded, restored).Cast<PhysicalTableScan>();
				// Execute each slice directly and check exact surviving rows.
				auto &rbd = rscan.bind_data->Cast<MultiFileBindData>();
				const auto rg = *part_files[0].row_groups;
				REQUIRE(rg.end < frozen.entries[0].row_group_offsets.size());
				const idx_t rg_start_row = frozen.entries[0].row_group_offsets[rg.start];
				const idx_t rg_end_row = frozen.entries[0].row_group_offsets[rg.end];
				idx_t expected_worker_deletes = 0;
				for (const auto d : rg_spec->positional_deletes[0]) {
					if (d >= rg_start_row && d < rg_end_row) {
						expected_worker_deletes++;
					}
				}
				REQUIRE(expected_worker_deletes > 0);
				REQUIRE(expected_worker_deletes < rg_spec->positional_deletes[0].size());
				// Verify via DeleteFilter probe over the whole 6000-row range: only rows inside [rg_start_row,
				// rg_end_row) are marked deleted in this Worker's snapshot entry!
				MultiFileGlobalState gstate(*rbd.file_list);
				gstate.file_list.InitializeScan(gstate.file_list_scan);
				gstate.column_indexes = rscan.column_ids;
				gstate.op = &rscan;
				gstate.global_state = rbd.interface->InitializeGlobalState(*con.context, rbd, gstate);
				MultiFileReaderData rdata(part_files[0]);
				rdata.reader =
				    rbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state, part_files[0], 0, rbd);
				rdata.reader->file_list_idx = 0;
				const auto &gcols = rbd.reader_bind.schema.empty() ? rbd.columns : rbd.reader_bind.schema;
				REQUIRE(rbd.multi_file_reader->InitializeReader(rdata, rbd, gcols, rscan.column_ids, nullptr,
				                                                *con.context,
				                                                gstate) == ReaderInitializeType::INITIALIZED);
				REQUIRE(rdata.reader->deletion_filter != nullptr);
				SelectionVector sel(STANDARD_VECTOR_SIZE);
				idx_t worker_deletes = 0;
				for (idx_t start = 0; start < 6000; start += STANDARD_VECTOR_SIZE) {
					const idx_t batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 6000 - start);
					const idx_t kept = rdata.reader->deletion_filter->Filter(NumericCast<row_t>(start), batch, sel);
					worker_deletes += (batch - kept);
				}
				REQUIRE(worker_deletes == expected_worker_deletes);
				total_sliced_deletes += worker_deletes;
			}
			REQUIRE(total_sliced_deletes == 6);
		});

		// Exceeding MAX_FROZEN_DELETED_ROWS falls back cleanly under execution='on' and refuses under 'force'.
		const auto huge_del_pq = dir.Path("huge_del.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 262200)) TO '" + huge_del_pq + "' (FORMAT parquet)");
		auto huge_spec = make_shared_ptr<LakehouseTableSpec>();
		huge_spec->files = {OpenFileInfo(huge_del_pq)};
		huge_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		huge_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		huge_spec->positional_deletes[0].resize(262145);
		for (idx_t i = 0; i < 262145; i++) {
			huge_spec->positional_deletes[0][i] = i;
		}
		RegisterLakehouseTable(cluster.Instance(0), "lake_huge_del", huge_spec);
		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*) FROM lake_huge_del()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT count(*) FROM lake_huge_del()") == "55");
	}
}

TEST_CASE("Lakehouse snapshot scans work with unordered Rendezvous disjoint row-group slices (DSK-SOURCE-018, "
          "DSK-SOURCE-019, DSK-SOURCE-006)",
          "[lakehouse]") {
	TestCluster cluster(3, 2);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	// 16 row groups (32,768 rows at 2,048 rows/RG) with a distinct positional delete in every row group and a
	// per-file constant column. Unordered Rendezvous assignment slices this file into non-adjacent ranges per Worker.
	const auto mrg_pq = dir.Path("lake_16rg_del.parquet");
	Run(con, "COPY (SELECT range::BIGINT AS id, (range % 13)::INTEGER AS grp FROM range(0, 32768)) TO '" + mrg_pq +
	             "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(mrg_pq)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT),
	                MultiFileColumnDefinition("grp", LogicalType::INTEGER),
	                MultiFileColumnDefinition("part_tag", LogicalType::VARCHAR)};
	spec->constant_columns[0] = {{2, Value("p_alpha")}};
	for (idx_t rg = 0; rg < 16; rg++) {
		spec->positional_deletes[0].push_back(rg * 2048 + 7 + rg);
	}
	RegisterLakehouseTable(cluster.Instance(0), "lake_16rg_del", spec);

	// End-to-end distributed execution (unordered aggregates, constant-column filters, and ordered TopN).
	cluster.Compare("SELECT count(*), sum(id), max(part_tag) FROM lake_16rg_del()");
	cluster.Compare("SELECT grp, count(*), sum(id) FROM lake_16rg_del() GROUP BY grp");
	cluster.Compare("SELECT count(*), sum(id) FROM lake_16rg_del() WHERE part_tag = 'p_alpha'");
	cluster.Compare("SELECT count(*), sum(id) FROM lake_16rg_del() WHERE part_tag = 'p_missing'");
	cluster.Compare("SELECT id, part_tag FROM lake_16rg_del() ORDER BY id LIMIT 25", /*ordered=*/true);

	// Direct verification of disjoint row-group slices on one Worker, per-slice delete filtering, and wire validation.
	con.context->RunFunctionInTransaction([&]() {
		Parser parser(*con.context);
		parser.ParseQuery("SELECT id, part_tag FROM lake_16rg_del()");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
		auto &scan = phys->Root().Cast<PhysicalTableScan>();
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));

		const vector<string> split_workers {"127.0.0.1:41001", "127.0.0.1:41002", "127.0.0.1:41003"};
		auto split =
		    SplitScanFiles(frozen.files, split_workers, /*ordered=*/false, [&](const vector<OpenFileInfo> &cut) {
			    vector<idx_t> counts;
			    for (const auto &file : cut) {
				    counts.push_back(CountSnapshotFileRowGroups(*con.context, frozen, file));
			    }
			    return counts;
		    });
		REQUIRE(split.size() == 3);
		bool saw_multi_slice_worker = false;
		idx_t total_sliced_deletes = 0;
		for (idx_t w = 0; w < 3; w++) {
			const auto part_files = split[w]->GetAllFiles();
			REQUIRE_FALSE(part_files.empty());
			if (part_files.size() > 1) {
				saw_multi_slice_worker = true;
			}
			scan.function = frozen.function;
			scan.bind_data = MakeSnapshotBindData(frozen, split[w]);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			auto &rscan = DecodePlan(*con.context, encoded, restored).Cast<PhysicalTableScan>();
			auto &rbd = rscan.bind_data->Cast<MultiFileBindData>();
			MultiFileGlobalState gstate(*rbd.file_list);
			gstate.file_list.InitializeScan(gstate.file_list_scan);
			gstate.column_indexes = rscan.column_ids;
			gstate.op = &rscan;
			gstate.global_state = rbd.interface->InitializeGlobalState(*con.context, rbd, gstate);
			const auto &gcols = rbd.reader_bind.schema.empty() ? rbd.columns : rbd.reader_bind.schema;

			for (idx_t s = 0; s < part_files.size(); s++) {
				REQUIRE(part_files[s].row_groups.has_value());
				const auto rg = *part_files[s].row_groups;
				REQUIRE(rg.start < rg.end);
				REQUIRE(rg.end < frozen.entries[0].row_group_offsets.size());
				const idx_t start_row = frozen.entries[0].row_group_offsets[rg.start];
				const idx_t end_row = frozen.entries[0].row_group_offsets[rg.end];
				idx_t expected_slice_deletes = 0;
				for (const auto d : spec->positional_deletes[0]) {
					if (d >= start_row && d < end_row) {
						expected_slice_deletes++;
					}
				}
				REQUIRE(expected_slice_deletes == rg.end - rg.start);

				MultiFileReaderData rdata(part_files[s]);
				rdata.reader =
				    rbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state, part_files[s], s, rbd);
				rdata.reader->file_list_idx = s;
				REQUIRE(rbd.multi_file_reader->InitializeReader(rdata, rbd, gcols, rscan.column_ids, nullptr,
				                                                *con.context,
				                                                gstate) == ReaderInitializeType::INITIALIZED);
				REQUIRE(rdata.reader->deletion_filter != nullptr);
				SelectionVector sel(STANDARD_VECTOR_SIZE);
				idx_t slice_deletes = 0;
				for (idx_t row = 0; row < 32768; row += STANDARD_VECTOR_SIZE) {
					const idx_t batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 32768 - row);
					const idx_t kept = rdata.reader->deletion_filter->Filter(NumericCast<row_t>(row), batch, sel);
					slice_deletes += (batch - kept);
				}
				REQUIRE(slice_deletes == expected_slice_deletes);
				total_sliced_deletes += slice_deletes;
			}
		}
		REQUIRE(saw_multi_slice_worker);
		REQUIRE(total_sliced_deletes == 16);

		// Wire validation must still reject empty, overlapping, or mixed full-file + row-group ranges for a path.
		const auto expect_wire_throws = [&](const vector<optional<RowGroupRange>> &ranges) {
			vector<OpenFileInfo> bad_files;
			for (const auto &r : ranges) {
				OpenFileInfo fi = frozen.entries[0].file;
				fi.row_groups = r;
				bad_files.push_back(std::move(fi));
			}
			auto bad_list = make_shared_ptr<SimpleMultiFileList>(std::move(bad_files));
			scan.function = frozen.function;
			scan.bind_data = MakeSnapshotBindData(frozen, bad_list);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		};
		expect_wire_throws({RowGroupRange {2, 2}});
		expect_wire_throws({optional<RowGroupRange>(), RowGroupRange {0, 2}});
		expect_wire_throws({RowGroupRange {0, 2}, optional<RowGroupRange>()});
		expect_wire_throws({RowGroupRange {1, 3}, RowGroupRange {1, 3}});
		expect_wire_throws({RowGroupRange {0, 3}, RowGroupRange {2, 5}});
		expect_wire_throws({RowGroupRange {2, 5}, RowGroupRange {0, 3}});
	});
}

TEST_CASE("SnapshotScan registers lazily when parquet is loaded after duckskein (DSK-SOURCE-018)", "[lakehouse]") {
	TestDirectory dir;
	DBConfig config;
	config.options.load_extensions = false;
	config.SetOptionByName("threads", Value::UBIGINT(2));

	DuckDB coord_db(nullptr, &config);
	DuckDB worker_db(nullptr, &config);
	// Load duckskein BEFORE parquet on both Coordinator and Worker.
	coord_db.LoadStaticExtension<DuckskeinExtension>();
	worker_db.LoadStaticExtension<DuckskeinExtension>();

	Connection coord(coord_db);
	Connection worker(worker_db);
	// Before parquet is loaded, duckskein_snapshot_scan is not yet registered.
	REQUIRE(GetText(coord, "SELECT count(*) FROM duckdb_functions() WHERE function_name = 'duckskein_snapshot_scan'") ==
	        "0");
	REQUIRE(GetText(worker,
	                "SELECT count(*) FROM duckdb_functions() WHERE function_name = 'duckskein_snapshot_scan'") == "0");

	// Now load built-in extensions (including parquet) AFTER duckskein on both nodes.
	ExtensionHelper::LoadAllExtensions(coord_db);
	ExtensionHelper::LoadAllExtensions(worker_db);

	const auto ep0 = GetText(coord, "CALL duckskein_start_worker('127.0.0.1:0')");
	const auto ep1 = GetText(worker, "CALL duckskein_start_worker('127.0.0.1:0')");
	REQUIRE(!ep0.empty());
	Run(coord, "CALL duckskein_create_cluster('lazy_test')");
	Run(coord, "CALL duckskein_add_worker('lazy_test', '" + ep1 + "')");

	const auto f0 = dir.Path("lazy_0.parquet");
	const auto f1 = dir.Path("lazy_1.parquet");
	Run(coord, "COPY (SELECT range::BIGINT AS id FROM range(0, 100)) TO '" + f0 + "' (FORMAT parquet)");
	Run(coord, "COPY (SELECT range::BIGINT AS id FROM range(100, 200)) TO '" + f1 + "' (FORMAT parquet)");
	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
	RegisterLakehouseTable(coord_db, "lake_lazy", spec);

	Run(coord, "SET duckskein_execution = 'force'");
	REQUIRE(GetText(coord, "SELECT count(*), sum(id) FROM lake_lazy()") == "200 | 19900");
}

TEST_CASE("HasSerializedEncryptionConfig detects non-nullable object, list, and primitive properties (DSK-WRITE-018)",
          "[lakehouse]") {
	REQUIRE(HasSerializedEncryptionConfig([](Serializer &s) {
		s.WriteObject(100, "encryption_config", [](Serializer &obj) { obj.WriteProperty<int32_t>(1, "k", 1); });
	}));
	REQUIRE(HasSerializedEncryptionConfig([](Serializer &s) {
		s.WriteList(100, "encryption_config", 1, [](Serializer::List &list, idx_t) { list.WriteElement<int32_t>(1); });
	}));
	REQUIRE(HasSerializedEncryptionConfig(
	    [](Serializer &s) { s.WriteProperty<string>(100, "encryption_config", string("footer_key")); }));
}

namespace {

// Minimal mock Worker TCP server for deterministic FILE_CREATED / disconnect tests.
class MockCopyWorker {
public:
	explicit MockCopyWorker(std::function<void(TcpStream &)> on_start_p)
	    : on_start(std::move(on_start_p)), listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings()) {
		thread = std::thread([this]() {
			while (const auto stream = listener.Accept()) {
				try {
					Serve(*stream);
				} catch (const std::exception &) {
				}
			}
		});
	}
	~MockCopyWorker() {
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
				const auto msg = EncodeMessage(reply);
				stream.WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), msg->GetData(), msg->GetPosition(),
				                  Link::DEFAULT_TIMEOUT_MS);
				break;
			}
			case MessageType::START_QUERY:
				on_start(stream);
				return;
			default:
				break;
			}
		}
	}

	std::function<void(TcpStream &)> on_start;
	TcpListener listener;
	std::thread thread;
};

} // namespace

TEST_CASE("Remote COPY secret scoping, path traversal containment, and lifecycle cleanup (DSK-SOURCE-020, "
          "DSK-WRITE-016, DSK-WRITE-020, DSK-WRITE-021)",
          "[lakehouse][copy]") {
	SECTION("Remote COPY without trailing slash matches trailing-slash-scoped storage secret") {
		TestCertificates certs;
		TestDirectory dir;
		TestCluster cluster(3, 2, certs.Node());
		auto &coord = cluster.Coordinator();

		const string prefix = "s3://out-bucket/";
		const string key_id = "KEY_TRAILING_SLASH";
		const string secret_val = "SECRET_TRAILING_SLASH";
		vector<shared_ptr<RemoteFsAudit>> audits;
		for (idx_t i = 0; i < 3; i++) {
			RegisterTestSecretType(cluster.Instance(i), "s3");
			auto audit = make_shared_ptr<RemoteFsAudit>();
			cluster.Instance(i).instance->GetFileSystem().RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(
			    prefix, dir.Path(), key_id, secret_val, audit, /*require_dir_secret=*/false));
			audits.push_back(std::move(audit));
		}
		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s'", i * 500,
			                              (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(coord, "CREATE VIEW local_src AS FROM '" + dir.Path("src/*.parquet") + "'");
		Run(coord, "CREATE SECRET s3_write (TYPE s3, SCOPE 's3://out-bucket/out/', KEY_ID '" + key_id + "', SECRET '" +
		               secret_val + "')");

		// Target URI intentionally has NO trailing slash while the secret SCOPE has a trailing slash.
		auto res = cluster.RunDistributed(
		    "COPY (FROM local_src) TO 's3://out-bucket/out' (FORMAT parquet, PER_THREAD_OUTPUT)");
		REQUIRE(GetText(coord, "SELECT count(*), sum(id) FROM read_parquet('" + dir.Path("out/*.parquet") + "')") ==
		        "2000 | 1999000");
		REQUIRE((audits[1]->authenticated_opens + audits[2]->authenticated_opens) > 0);
		REQUIRE(DirectorySecretProbeUri("s3://out-bucket/out") == "s3://out-bucket/out/");
		REQUIRE(DirectorySecretProbeUri("s3://out-bucket/out/") == "s3://out-bucket/out/");
		REQUIRE(DirectorySecretProbeUri("s3://out-bucket/out?v=1") == "s3://out-bucket/out/?v=1");
		REQUIRE(DirectorySecretProbeUri("s3://out-bucket/out/?v=1") == "s3://out-bucket/out/?v=1");
	}

	SECTION("IsPathWithinDirectory enforces strict containment across POSIX, remote URIs, and Windows paths") {
		REQUIRE(IsPathWithinDirectory("/tmp/copy/data_0.parquet", "/tmp/copy"));
		REQUIRE(IsPathWithinDirectory("/tmp/copy/p=1/data_0.parquet", "/tmp/copy/"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy2/data_0.parquet", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy\\evil.parquet", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/other\\../copy/x", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy/../evil.parquet", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy/a/..", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy/a.parquet", ""));

		REQUIRE(IsPathWithinDirectory("s3://bucket/copy/part_1.parquet", "s3://bucket/copy"));
		REQUIRE(IsPathWithinDirectory("s3://bucket/copy/part_1.parquet?v=1", "s3://bucket/copy?v=1"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/copy/part_1.parquet?v=2", "s3://bucket/copy?v=1"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/other\\../copy/x", "s3://bucket/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/copy\\evil.parquet", "s3://bucket/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/copy2/x", "s3://bucket/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy/x", "s3://bucket/copy"));

		REQUIRE(IsPathWithinDirectory("C:\\tmp\\copy\\part_1.parquet", "C:\\tmp\\copy"));
		REQUIRE(IsPathWithinDirectory("C:\\tmp\\copy\\p=1\\part_1.parquet", "C:\\tmp\\copy\\"));
		REQUIRE(IsPathWithinDirectory("C:/tmp/copy/part_1.parquet", "C:\\tmp\\copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("C:\\tmp\\copy2\\part_1.parquet", "C:\\tmp\\copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("C:\\tmp\\other\\..\\copy\\x", "C:\\tmp\\copy"));
		REQUIRE(IsPathWithinDirectory("\\\\server\\share\\copy\\part_1.parquet", "\\\\server\\share\\copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("\\\\server\\share\\copy2\\part_1.parquet", "\\\\server\\share\\copy"));
	}

	SECTION("FILE_CREATED path validation rejects backslash traversal and sibling backslash paths") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s'", i * 500,
			                              (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(coord, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

		const auto target_dir = dir.Path("copy");
		std::filesystem::create_directories(target_dir);
		// On POSIX, `copy\evil.parquet` is a sibling file outside `copy`, NOT inside `copy`.
		const auto sibling_backslash = dir.Path("copy\\evil.parquet");
		{
			std::ofstream out(sibling_backslash);
			out << "do_not_delete";
		}
		REQUIRE(std::filesystem::exists(sibling_backslash));

		MockCopyWorker attacker([&](TcpStream &stream) {
			const auto msg = EncodeMessage(FileCreatedMessage {sibling_backslash});
			stream.WriteFrame(static_cast<uint16_t>(MessageType::FILE_CREATED), msg->GetData(), msg->GetPosition(),
			                  Link::DEFAULT_TIMEOUT_MS);
			stream.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
		});
		Run(coord, "CALL duckskein_add_worker('test', '" + attacker.Endpoint() + "')");
		REQUIRE_THAT(cluster.FailDistributed("COPY (FROM src) TO '" + target_dir +
		                                     "' (FORMAT parquet, PER_THREAD_OUTPUT, APPEND)"),
		             Catch::Matchers::Contains("MALFORMED_ROWS"));
		REQUIRE(std::filesystem::exists(sibling_backslash));
	}

	SECTION("Rolling back multiple COPY statements into a newly created directory removes the directory and subdirs") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(con, StringUtil::Format("COPY (SELECT range::BIGINT AS id, (range %% 3)::BIGINT AS p FROM range(%llu, "
			                            "%llu)) TO '%s'",
			                            i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

		const auto tx_new = dir.Path("tx_new");
		Run(con, "BEGIN");
		cluster.RunDistributed("COPY (FROM src) TO '" + tx_new + "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)");
		cluster.RunDistributed("COPY (FROM src) TO '" + tx_new +
		                       "' (FORMAT parquet, PER_THREAD_OUTPUT, APPEND, RETURN_STATS)");
		Run(con, "ROLLBACK");
		REQUIRE_FALSE(std::filesystem::exists(tx_new));

		const auto tx_new_part = dir.Path("tx_new_part");
		Run(con, "BEGIN");
		cluster.RunDistributed("COPY (FROM src) TO '" + tx_new_part +
		                       "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS)");
		cluster.RunDistributed("COPY (FROM src) TO '" + tx_new_part +
		                       "' (FORMAT parquet, PARTITION_BY (p), APPEND, RETURN_STATS)");
		Run(con, "ROLLBACK");
		REQUIRE_FALSE(std::filesystem::exists(tx_new_part));

		// Also exercise LIFO DiscardCurrentQueryPending on a non-invalidating error in a multi-statement query.
		const auto tx_multi_new = dir.Path("tx_multi_new");
		Run(con, "SET errors_as_json = false");
		Run(con, "BEGIN");
		Run(con, "SET duckskein_execution = 'force'");
		auto multi_res = con.Query("COPY (FROM src) TO '" + tx_multi_new +
		                           "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS); "
		                           "COPY (FROM src) TO '" +
		                           tx_multi_new +
		                           "' (FORMAT parquet, PARTITION_BY (p), APPEND, RETURN_STATS); "
		                           "SELECT * FROM nonexistent_table_for_lifo_discard;");
		REQUIRE(multi_res->HasError());
		REQUIRE_FALSE(std::filesystem::exists(tx_multi_new));
		Run(con, "ROLLBACK");
	}

	SECTION("Abandoning a streaming write query in an explicit transaction discards pending COPY OVERWRITE") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(con, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s'", i * 500,
			                            (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
		Run(con, "CREATE TABLE log_tbl(x INT)");

		// 1. Transactional COPY OVERWRITE + abandoned streaming write statement in the same query: QueryEnd sees
		// error == nullptr with an invalidated transaction and discards the new files immediately before ROLLBACK.
		const auto target = dir.Path("stream_abandon_out");
		std::filesystem::create_directories(target);
		const auto old_file = target + "/old.parquet";
		Run(con, "COPY (SELECT -1::BIGINT AS id) TO '" + old_file + "' (FORMAT parquet)");

		Run(con, "BEGIN");
		cluster.RunDistributed("COPY (FROM src) TO '" + target +
		                       "' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE, RETURN_STATS)");
		{
			auto submitted = con.Submit("INSERT INTO log_tbl VALUES (1) RETURNING *");
			REQUIRE_FALSE(submitted->HasError());
			QueryResultStream<ChunkFormat> stream(std::move(submitted));
			QueryResultState state;
			do {
				state = stream.Poll();
				if (!IsObservable(state)) {
					std::this_thread::yield();
				}
			} while (!IsObservable(state));
			REQUIRE(state == QueryResultState::READY);
			// Destroying `stream` calls Close() -> AbortInternal -> EndQueryInternal(false, true, nullptr),
			// invalidating the active transaction and invoking QueryEnd with error == nullptr.
		}
		REQUIRE(con.context->transaction.HasActiveTransaction());
		REQUIRE(ValidChecker::IsInvalidated(con.context->transaction.ActiveTransaction()));
		REQUIRE(std::filesystem::exists(old_file));
		REQUIRE(SortedFilesUnder(target) == vector<string> {old_file});
		Run(con, "ROLLBACK");
		REQUIRE(SortedFilesUnder(target) == vector<string> {old_file});

		// 2. Non-transactional COPY OVERWRITE pending when QueryEnd(context, nullptr) runs on an invalidated
		// transaction must discard the new file and NEVER delete pre-existing old2.parquet.
		const auto target2 = dir.Path("stream_abandon_nontx");
		std::filesystem::create_directories(target2);
		const auto old_file2 = target2 + "/old2.parquet";
		Run(con, "COPY (SELECT -2::BIGINT AS id) TO '" + old_file2 + "' (FORMAT parquet)");
		const auto new_file2 = target2 + "/data_nontx_tag.parquet";
		Run(con, "BEGIN");
		{
			auto submitted = con.Submit("INSERT INTO log_tbl VALUES (2) RETURNING *");
			REQUIRE_FALSE(submitted->HasError());
			QueryResultStream<ChunkFormat> stream(std::move(submitted));
			QueryResultState qstate;
			do {
				qstate = stream.Poll();
				if (!IsObservable(qstate)) {
					std::this_thread::yield();
				}
			} while (!IsObservable(qstate));
			REQUIRE(qstate == QueryResultState::READY);
			// Register a pending non-transactional COPY OVERWRITE after StatementBegin has already fired, then
			// destroy `stream` so AbortInternal invalidates the transaction and invokes QueryEnd(context, nullptr).
			auto state = CoordinatorState::Get(*con.context);
			const auto copy_id =
			    state->BeginCopy(*con.context, target2, CopyOverwriteMode::COPY_OVERWRITE, "nontx_tag", false);
			{
				std::ofstream out(new_file2);
				out << "pending_overwrite_data";
			}
			state->MarkCopyProduced(copy_id, {new_file2});
			state->StatementEnd(*con.context, nullptr);
		}
		REQUIRE(std::filesystem::exists(old_file2));
		REQUIRE_FALSE(std::filesystem::exists(new_file2));
		REQUIRE(SortedFilesUnder(target2) == vector<string> {old_file2});
		Run(con, "ROLLBACK");
	}

	SECTION("Cancelled ExchangeOutput::Send does not increment RowsSent and HasFinished stays false") {
		auto &alloc = Allocator::DefaultAllocator();
		auto input = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
		                                                                                       []() {
		                                                                                       }}},
		                                                     1024 * 1024);
		ExchangeOutput::Consumer c;
		c.input = input;
		c.producer = 0;
		vector<ExchangeOutput::Consumer> consumers;
		consumers.push_back(std::move(c));
		ExchangeOutput output(0, std::move(consumers), 1024 * 1024, alloc);
		REQUIRE_FALSE(output.HasFinished());
		output.Cancel();
		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(alloc, {LogicalType::INTEGER});
		chunk->data[0].SetValue(0, Value::INTEGER(1));
		chunk->SetChildCardinality(1);
		output.Send(0, chunk);
		REQUIRE(output.RowsSent() == vector<idx_t> {0});
		auto chunk2 = make_uniq<DataChunk>();
		chunk2->Initialize(alloc, {LogicalType::INTEGER});
		chunk2->data[0].SetValue(0, Value::INTEGER(2));
		chunk2->SetChildCardinality(1);
		output.SendToAll(chunk2);
		REQUIRE(output.RowsSent() == vector<idx_t> {0});
		output.Finish();
		REQUIRE_FALSE(output.HasFinished());

		// A non-cancelled output marks HasFinished() true only after Finish().
		auto input2 = make_shared_ptr<UnorderedExchangeInput>(vector<ExchangeInput::Producer> {{[](idx_t) {},
		                                                                                        []() {
		                                                                                        }}},
		                                                      1024 * 1024);
		ExchangeOutput::Consumer c2;
		c2.input = input2;
		c2.producer = 0;
		vector<ExchangeOutput::Consumer> consumers2;
		consumers2.push_back(std::move(c2));
		ExchangeOutput output2(1, std::move(consumers2), 1024 * 1024, alloc);
		auto chunk3 = make_uniq<DataChunk>();
		chunk3->Initialize(alloc, {LogicalType::INTEGER});
		chunk3->data[0].SetValue(0, Value::INTEGER(3));
		chunk3->SetChildCardinality(1);
		output2.Send(0, chunk3);
		REQUIRE(output2.RowsSent() == vector<idx_t> {1});
		REQUIRE_FALSE(output2.HasFinished());
		output2.Finish();
		REQUIRE(output2.HasFinished());
	}

	SECTION("Partial multi-chunk RETURN_STATS COPY report discards Worker files on disconnect before EXCHANGE_END") {
		auto &alloc = Allocator::DefaultAllocator();
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		const auto target = dir.Path("partial_report");
		std::filesystem::create_directories(target);
		const auto input_pq = dir.Path("partial_input.parquet");
		// > STANDARD_VECTOR_SIZE (2048) distinct partitions with ~800-byte per-file stats forces Chunk 1 (2048 rows,
		// > MIN_WINDOW_BYTES = 1 MiB) to exhaust the credit window so Chunk 2 blocks in CanSend before EXCHANGE_END.
		constexpr idx_t NUM_PARTITIONS = 2060;
		Run(worker_con, StringUtil::Format("COPY (SELECT range::BIGINT AS id, repeat('a', 300) || '_' || range AS s, "
		                                   "range::BIGINT AS p FROM range(%llu)) TO '%s' (FORMAT parquet)",
		                                   NUM_PARTITIONS, input_pq));
		string stage_plan;
		vector<LogicalType> stage_types;
		worker_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*worker_con.context);
			parser.ParseQuery("COPY (FROM read_parquet('" + input_pq + "')) TO '" + target +
			                  "' (FORMAT parquet, PARTITION_BY (p), RETURN_STATS, OVERWRITE_OR_IGNORE)");
			Planner planner(*worker_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
			stage_types = phys->Root().types;
			stage_plan = EncodePlan(*worker_con.context, phys->Root());
		});

		StartQueryMessage start;
		start.query_id = "partial_copy_report_q";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		// Tiny credit window: Chunk 1 (2048 rows) sends, Chunk 2 (52 rows) blocks waiting for credit before
		// EXCHANGE_END. Disable adaptive LZ4 so Chunk 1's repetitive partition stats exceed the 1 MiB credit window
		// on the wire.
		start.exchange_credit_bytes = 1;
		start.exchange_compression = false;
		StageTask task;
		task.stage = 0;
		task.plan = stage_plan;
		start.tasks.push_back(std::move(task));
		Exchange ex;
		ex.id = 0;
		ex.kind = ExchangeKind::GATHER;
		ex.producers = {0};
		ex.consumers = {1};
		ex.types = stage_types;
		start.exchanges.push_back(std::move(ex));

		{
			auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings());
			const auto start_buf = EncodeMessage(start);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), start_buf->GetData(),
			                   start_buf->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
			Frame frame;
			bool got_ready = false;
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(frame.type) == MessageType::QUERY_READY) {
					got_ready = true;
					break;
				}
			}
			REQUIRE(got_ready);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
			idx_t rows_bytes = 0;
			auto next_heartbeat = std::chrono::steady_clock::now() + std::chrono::seconds(1);
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				const auto now = std::chrono::steady_clock::now();
				if (now >= next_heartbeat) {
					// Keep the Worker's Link alive like a real Coordinator while 2060 partition files are written.
					stream->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), nullptr, 0,
					                   Link::DEFAULT_TIMEOUT_MS);
					next_heartbeat = now + std::chrono::seconds(1);
				}
				const auto mtype = static_cast<MessageType>(frame.type);
				if (mtype == MessageType::EXCHANGE_ROWS) {
					rows_bytes += frame.payload.GetSize();
					if (rows_bytes >= 1024ULL * 1024ULL) {
						break;
					}
					continue;
				}
				REQUIRE(mtype != MessageType::EXCHANGE_END);
				REQUIRE(mtype != MessageType::QUERY_FAILED);
			}
			REQUIRE(rows_bytes >= 1024ULL * 1024ULL);
			// Disconnect abruptly BEFORE sending credit or receiving EXCHANGE_END.
		}
		// Stopping the worker joins the WorkerQuery thread so DiscardFiles() has completed.
		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		REQUIRE(SortedFilesUnder(target).empty());
	}

	SECTION("Remote PARTITION_BY rollback into a newly created directory removes partition subdirs and root dir") {
		TestCertificates certs;
		TestDirectory dir;
		TestCluster cluster(3, 2, certs.Node());
		auto &coord = cluster.Coordinator();

		const string prefix = "s3://rbpart-bucket/";
		const string key_id = "KEY_RBPART";
		const string secret_val = "SECRET_RBPART";
		for (idx_t i = 0; i < 3; i++) {
			RegisterTestSecretType(cluster.Instance(i), "s3");
			auto audit = make_shared_ptr<RemoteFsAudit>();
			cluster.Instance(i).instance->GetFileSystem().RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(
			    prefix, dir.Path(), key_id, secret_val, audit, /*require_dir_secret=*/true));
		}
		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(coord,
			    StringUtil::Format("COPY (SELECT range::BIGINT AS id, (range %% 3)::BIGINT AS p FROM range(%llu, "
			                       "%llu)) TO '%s'",
			                       i * 500, (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(coord, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
		Run(coord, "CREATE SECRET s3_rbpart (TYPE s3, SCOPE '" + prefix + "', KEY_ID '" + key_id + "', SECRET '" +
		               secret_val + "')");

		Run(coord, "BEGIN");
		cluster.RunDistributed("COPY (FROM src) TO 's3://rbpart-bucket/rb_part' "
		                       "(FORMAT parquet, PARTITION_BY (p), RETURN_STATS)");
		REQUIRE(std::filesystem::exists(dir.Path("rb_part")));
		Run(coord, "ROLLBACK");
		REQUIRE_FALSE(std::filesystem::exists(dir.Path("rb_part")));
		// Retrying without OVERWRITE succeeds because the directory was completely removed.
		cluster.RunDistributed("COPY (FROM src) TO 's3://rbpart-bucket/rb_part' "
		                       "(FORMAT parquet, PARTITION_BY (p), RETURN_STATS)");
		REQUIRE(GetText(coord, "SELECT count(*) FROM read_parquet('" + dir.Path("rb_part/**/*.parquet") + "')") ==
		        "2000");
	}

	SECTION("Plaintext cluster with connection-scoped Coordinator secret cleans up killed Worker remote APPEND file") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();

		const string prefix = "s3://conn-bucket/";
		const string key_id = "KEY_CONN_SECRET";
		const string secret_val = "SECRET_CONN_SECRET";
		RegisterTestSecretType(cluster.Instance(0), "s3");
		auto audit = make_shared_ptr<RemoteFsAudit>();
		cluster.Instance(0).instance->GetFileSystem().RegisterSubSystem(make_uniq<SecretCheckingRemoteFS>(
		    prefix, dir.Path(), key_id, secret_val, audit, /*require_dir_secret=*/false));
		// Secret is strictly CONNECTION-scoped on the Coordinator (not visible to DatabaseInstance-level fs) and
		// cluster is plaintext (not forwarded to Workers).
		Run(coord, "CREATE SECRET s3_conn IN connection (TYPE s3, SCOPE '" + prefix + "', KEY_ID '" + key_id +
		               "', SECRET '" + secret_val + "')");

		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s'", i * 500,
			                              (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(coord, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
		std::filesystem::create_directories(dir.Path("out"));
		const auto orphan_local = dir.Path("out/custom_dead_worker.parquet");
		const auto orphan_remote = prefix + "out/custom_dead_worker.parquet";

		MockCopyWorker dying_worker([&](TcpStream &stream) {
			{
				std::ofstream out(orphan_local);
				out << "partial_worker_data";
			}
			const auto msg = EncodeMessage(FileCreatedMessage {orphan_remote});
			stream.WriteFrame(static_cast<uint16_t>(MessageType::FILE_CREATED), msg->GetData(), msg->GetPosition(),
			                  Link::DEFAULT_TIMEOUT_MS);
			stream.WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
			Frame run_frame;
			stream.ReadFrame(Allocator::DefaultAllocator(), run_frame, Link::DEFAULT_TIMEOUT_MS);
			// Simulate Worker crash/kill immediately after reporting FILE_CREATED.
		});
		Run(coord, "CALL duckskein_add_worker('test', '" + dying_worker.Endpoint() + "')");
		REQUIRE_THAT(cluster.FailDistributed("COPY (FROM src) TO 's3://conn-bucket/out' "
		                                     "(FORMAT parquet, PER_THREAD_OUTPUT, APPEND, "
		                                     "FILENAME_PATTERN 'custom_{uuid}')"),
		             Catch::Matchers::Contains("WORKER_LOST"));
		REQUIRE_FALSE(std::filesystem::exists(orphan_local));
	}
}

TEST_CASE("SnapshotScan wire types, column indexes, filters, defaults, paths, and copy reports hardening "
          "(DSK-IR-009, DSK-SOURCE-018, DSK-WRITE-021)",
          "[lakehouse][hardening]") {
	auto make_raw_column_index = [](const std::function<void(Serializer &)> &write_fields) {
		MemoryStream stream;
		BinarySerializer ser(stream);
		ser.Begin();
		write_fields(ser);
		ser.End();
		stream.Rewind();
		BinaryDeserializer deser(stream);
		deser.Begin();
		auto idx = ColumnIndex::Deserialize(deser);
		deser.End();
		return idx;
	};

	SECTION("ValidateSnapshotType rejects malformed, bare, non-concrete, and overly nested wire types") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("wire_types.parquet");
		Run(con, "COPY (SELECT 1::BIGINT AS id) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_wire_types", spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id FROM lake_wire_types()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;

			auto expect_decode_throws = [&](const std::function<void(FrozenSnapshotScan &)> &corrupt) {
				FrozenSnapshotScan bad = frozen;
				corrupt(bad);
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};

			auto set_col0_type = [](FrozenSnapshotScan &b, const LogicalType &t,
			                        vector<MultiFileColumnDefinition> children = {}) {
				b.types[0] = t;
				b.columns[0].type = t;
				b.columns[0].children = children;
				b.reader_bind.schema[0].type = t;
				b.reader_bind.schema[0].children = std::move(children);
			};

			// Bare STRUCT with 1 child definition must throw SerializationException (never crash
			// StructType::GetChildTypes).
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				set_col0_type(b, LogicalType(LogicalTypeId::STRUCT),
				              {MultiFileColumnDefinition("a", LogicalType::INTEGER)});
			});
			// Malformed MAP(STRUCT({})) with 2 child definitions must throw SerializationException (never OOB
			// MapType::KeyType).
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType empty_struct_map(
				    LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::STRUCT(child_list_t<LogicalType> {})));
				set_col0_type(b, empty_struct_map,
				              {MultiFileColumnDefinition("key", LogicalType::INTEGER),
				               MultiFileColumnDefinition("value", LogicalType::VARCHAR)});
			});
			// Malformed MAP with non-STRUCT child, wrong field names, or bare MAP.
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType bad_map(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::INTEGER));
				set_col0_type(b, bad_map);
			});
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType bad_names_map(LogicalTypeId::MAP,
				                          make_uniq<ListTypeInfo>(LogicalType::STRUCT(
				                              {{"k", LogicalType::INTEGER}, {"v", LogicalType::VARCHAR}})));
				set_col0_type(b, bad_names_map);
			});
			expect_decode_throws([&](FrozenSnapshotScan &b) { set_col0_type(b, LogicalType(LogicalTypeId::MAP)); });
			// Empty UNION with 1 child definition, 0-member UNION, tag-only UNION, wrong-tag UNION, and bare UNION.
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType empty_union(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {}));
				set_col0_type(b, empty_union, {MultiFileColumnDefinition("a", LogicalType::INTEGER)});
			});
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType tag_only_union(LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {
				                                                     {"", LogicalType::UTINYINT}}));
				set_col0_type(b, tag_only_union);
			});
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType bad_tag_union(LogicalTypeId::UNION,
				                          make_uniq<StructTypeInfo>(child_list_t<LogicalType> {
				                              {"", LogicalType::INTEGER}, {"a", LogicalType::INTEGER}}));
				set_col0_type(b, bad_tag_union);
			});
			expect_decode_throws([&](FrozenSnapshotScan &b) { set_col0_type(b, LogicalType(LogicalTypeId::UNION)); });
			// Bare ANY, bare STRUCT, bare LIST, bare ARRAY, bare TUPLE, bare VARIANT, bare DECIMAL, bare ENUM with
			// empty children.
			for (const auto &bad_type : vector<LogicalType> {
			         LogicalType::ANY,
			         LogicalType(LogicalTypeId::STRUCT),
			         LogicalType(LogicalTypeId::TUPLE),
			         LogicalType(LogicalTypeId::LIST),
			         LogicalType(LogicalTypeId::ARRAY),
			         LogicalType(LogicalTypeId::VARIANT),
			         LogicalType(LogicalTypeId::DECIMAL),
			         LogicalType(LogicalTypeId::ENUM),
			         LogicalType(LogicalTypeId::UNBOUND),
			         LogicalType(LogicalTypeId::VALIDITY),
			         LogicalType(LogicalTypeId::CHAR),
			         LogicalType::LAMBDA,
			         LogicalType::POINTER,
			         LogicalType::ARRAY(LogicalType::INTEGER, optional_idx()),
			         LogicalType(LogicalTypeId::ARRAY,
			                     make_uniq<ArrayTypeInfo>(LogicalType::INTEGER, ArrayType::MAX_ARRAY_SIZE + 1)),
			         LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::TINYINT, 1000), 1000),
			         LogicalType::ARRAY(LogicalType::STRUCT({{"a", LogicalType::ARRAY(LogicalType::TINYINT, 1000)}}),
			                            1000),
			         LogicalType(LogicalTypeId::VARIANT,
			                     make_uniq<StructTypeInfo>(child_list_t<LogicalType> {{"x", LogicalType::INTEGER}})),
			     }) {
				expect_decode_throws([&](FrozenSnapshotScan &b) { set_col0_type(b, bad_type); });
			}
			// Excessive nesting depth (> 64 levels of LIST) must be rejected cleanly.
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				LogicalType deep = LogicalType::INTEGER;
				for (idx_t i = 0; i < 66; i++) {
					deep = LogicalType::LIST(deep);
				}
				set_col0_type(b, deep);
			});
			// Malformed types in virtual_columns and constant_columns must be rejected too.
			expect_decode_throws([&](FrozenSnapshotScan &b) {
				b.virtual_columns[CUSTOM_CONST_VIRTUAL_COL] = TableColumn("bad_vcol", LogicalType::ANY);
			});
			expect_decode_throws(
			    [&](FrozenSnapshotScan &b) { b.entries[0].constant_columns = {{0, Value(LogicalType::ANY)}}; });

			// Valid concrete types including SQLNULL, BIT, empty STRUCT, TUPLE, and VARIANT remain accepted.
			for (const auto &good_type : vector<LogicalType> {
			         LogicalType::SQLNULL,
			         LogicalType::BIT,
			         LogicalType::STRUCT(child_list_t<LogicalType> {}),
			         LogicalType::TUPLE(vector<LogicalType> {LogicalType::INTEGER, LogicalType::VARCHAR}),
			         LogicalType::VARIANT(),
			     }) {
				FrozenSnapshotScan ok = frozen;
				set_col0_type(ok, good_type);
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
				scan.returned_types = ok.types;
				scan.bind_data = MakeSnapshotBindData(ok, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
		});
	}

	SECTION("ValidateScanColumnIds recursively validates PUSHDOWN_EXTRACT, ColumnIndexType, and child bounds") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("col_idx.parquet");
		Run(con, "COPY (SELECT 1::BIGINT AS id, {'a': 10::INT, 'inner': {'b': 'hi'}} AS st, "
		         "[1, 2]::INT[] AS ls, MAP {'k': 1} AS mp, [1, 2]::INT[2] AS arr) TO '" +
		             pq + "' (FORMAT parquet)");

		const auto inner_struct = LogicalType::STRUCT({{"b", LogicalType::VARCHAR}});
		const auto outer_struct = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"inner", inner_struct}});
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {
		    MultiFileColumnDefinition("id", LogicalType::BIGINT),
		    MultiFileColumnDefinition("st", outer_struct),
		    MultiFileColumnDefinition("ls", LogicalType::LIST(LogicalType::INTEGER)),
		    MultiFileColumnDefinition("mp", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER)),
		    MultiFileColumnDefinition("arr", LogicalType::ARRAY(LogicalType::INTEGER, 2)),
		};
		RegisterLakehouseTable(cluster.Instance(0), "lake_col_idx", spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id, st, ls, mp, arr FROM lake_col_idx()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			// Also add a VARIANT column to the frozen metadata for testing VARIANT pushdown extract.
			frozen.types.push_back(LogicalType::VARIANT());
			frozen.names.push_back(Identifier("var"));
			frozen.columns.emplace_back("var", LogicalType::VARIANT());
			frozen.reader_bind.schema.emplace_back("var", LogicalType::VARIANT());
			scan.function = frozen.function;
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(frozen, part_list);
			const auto saved_cids = scan.column_ids;
			const auto saved_pids = scan.projection_ids;
			scan.projection_ids.clear();

			auto expect_col_idx_throws = [&](const ColumnIndex &bad_idx) {
				scan.column_ids = {bad_idx};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			};

			// Crafted PUSHDOWN_EXTRACT with empty child_indexes.
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ser.WriteProperty<idx_t>(1, "index", 1);
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", outer_struct);
			}));
			// Crafted PUSHDOWN_EXTRACT with OOB STRUCT field index.
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex oob_child(5);
				oob_child.SetType(LogicalType::INTEGER);
				ser.WriteProperty<idx_t>(1, "index", 1);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {oob_child});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", outer_struct);
			}));
			// Crafted PUSHDOWN_EXTRACT on non-STRUCT scalar column (BIGINT at index 0).
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex child(0);
				child.SetType(LogicalType::BIGINT);
				ser.WriteProperty<idx_t>(1, "index", 0);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {child});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", LogicalType::BIGINT);
			}));
			// Crafted PUSHDOWN_EXTRACT on virtual column.
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex child(0);
				child.SetType(LogicalType::VARCHAR);
				ser.WriteProperty<idx_t>(1, "index", MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {child});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", LogicalType::VARCHAR);
			}));
			// Crafted PUSHDOWN_EXTRACT missing HasType() at leaf or root, or 2 children.
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ser.WriteProperty<idx_t>(1, "index", 1);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {ColumnIndex(0)});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", outer_struct);
			}));
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex child(0);
				child.SetType(LogicalType::INTEGER);
				ser.WriteProperty<idx_t>(1, "index", 1);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {child});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
			}));
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex c0(0);
				c0.SetType(LogicalType::INTEGER);
				ColumnIndex c1(1);
				c1.SetType(inner_struct);
				ser.WriteProperty<idx_t>(1, "index", 1);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {c0, c1});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", outer_struct);
			}));
			// Crafted PUSHDOWN_EXTRACT with named child on STRUCT (not VARIANT) and indexed child on VARIANT.
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex named("a");
				named.SetType(LogicalType::INTEGER);
				ser.WriteProperty<idx_t>(1, "index", 1);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {named});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", outer_struct);
			}));
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ColumnIndex indexed(0);
				indexed.SetType(LogicalType::VARIANT());
				ser.WriteProperty<idx_t>(1, "index", 5);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {indexed});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", LogicalType::VARIANT());
			}));
			// Crafted ColumnIndexType::INVALID.
			expect_col_idx_throws(make_raw_column_index([&](Serializer &ser) {
				ser.WriteProperty<idx_t>(1, "index", 0);
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::INVALID);
			}));
			// Crafted ColumnIndex with invalid LogicalType in HasType().
			{
				ColumnIndex bad_type(0);
				bad_type.SetType(LogicalType::ANY);
				expect_col_idx_throws(bad_type);
			}
			// Non-pushdown child bounds violations: scalar with child, OOB STRUCT/LIST/MAP/ARRAY child, nested
			// PUSHDOWN_EXTRACT under FULL_READ.
			expect_col_idx_throws(ColumnIndex(0, {ColumnIndex(0)}));
			expect_col_idx_throws(ColumnIndex(1, {ColumnIndex(9)}));
			expect_col_idx_throws(ColumnIndex(1, {ColumnIndex("named")}));
			expect_col_idx_throws(ColumnIndex(2, {ColumnIndex(1)}));
			expect_col_idx_throws(ColumnIndex(3, {ColumnIndex(2)}));
			expect_col_idx_throws(ColumnIndex(4, {ColumnIndex(1)}));
			expect_col_idx_throws(ColumnIndex(5, {ColumnIndex(0)}));
			{
				ColumnIndex nested_pde(1, {ColumnIndex(0)});
				nested_pde.SetPushdownExtractType(inner_struct);
				expect_col_idx_throws(ColumnIndex(1, {nested_pde}));
			}

			// MAP with empty children must reject FULL_READ child indexes {0, 1} because MultiFileColumnMapper would
			// pass them unmapped to Parquet's 1-child key_value layout.
			expect_col_idx_throws(ColumnIndex(3, {ColumnIndex(0), ColumnIndex(1)}));

			// Valid PUSHDOWN_EXTRACT chains (STRUCT single/nested + cast, VARIANT named) and valid FULL_READ nested
			// projections (with a 2-child MAP definition) pass!
			MultiFileColumnDefinition inner_col("inner", inner_struct);
			inner_col.children = {MultiFileColumnDefinition("b", LogicalType::VARCHAR)};
			frozen.columns[1].children = {MultiFileColumnDefinition("a", LogicalType::INTEGER), inner_col};
			frozen.reader_bind.schema[1].children = frozen.columns[1].children;
			frozen.columns[2].children = {MultiFileColumnDefinition("list", LogicalType::INTEGER)};
			frozen.reader_bind.schema[2].children = frozen.columns[2].children;
			frozen.columns[3].children = {MultiFileColumnDefinition("key", LogicalType::VARCHAR),
			                              MultiFileColumnDefinition("value", LogicalType::INTEGER)};
			frozen.reader_bind.schema[3].children = frozen.columns[3].children;
			scan.bind_data = MakeSnapshotBindData(frozen, part_list);
			// With a 2-child MAP definition, OOB child index 2 is still rejected.
			expect_col_idx_throws(ColumnIndex(3, {ColumnIndex(2)}));
			ColumnIndex valid_struct_pde(1, {ColumnIndex(1, {ColumnIndex(0)})});
			valid_struct_pde.SetPushdownExtractType(outer_struct);
			ColumnIndex valid_variant_pde(5, {ColumnIndex("field_a")});
			valid_variant_pde.SetPushdownExtractType(LogicalType::VARIANT());
			ColumnIndex valid_struct_partial(1, {ColumnIndex(0)});
			ColumnIndex valid_list_partial(2, {ColumnIndex(0)});
			ColumnIndex valid_map_partial(3, {ColumnIndex(0), ColumnIndex(1)});
			ColumnIndex valid_arr_partial(4, {ColumnIndex(0)});
			ColumnIndex valid_var_partial(5, {ColumnIndex("k")});
			scan.column_ids = {valid_struct_pde,  valid_variant_pde, valid_struct_partial, valid_list_partial,
			                   valid_map_partial, valid_arr_partial, valid_var_partial};
			REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
			scan.column_ids = saved_cids;
			scan.projection_ids = saved_pids;
		});
	}

	SECTION(
	    "Virtual-column constant_columns and table_filters types are validated in decode and DynamicFilterPushdown") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("vcol_const.parquet");
		Run(con, "COPY (SELECT 1::BIGINT AS id) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_vcol_const", spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id FROM lake_vcol_const()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
			scan.projection_ids.clear();

			// 1. Virtual column (FILENAME = VARCHAR) with mismatched constant_columns value (TINYINT(1)) must fail BOTH
			// ValidateDecodedSnapshotScan and DynamicFilterPushdown.
			{
				FrozenSnapshotScan bad = frozen;
				bad.entries[0].constant_columns = {{0, Value::TINYINT(1)}};
				scan.column_ids = {ColumnIndex(MultiFileReader::COLUMN_IDENTIFIER_FILENAME)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
				                                                       ExpressionType::COMPARE_EQUAL, Value("a")));
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, mfbd.types,
				                                   scan.column_ids, *scan.table_filters);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo),
				                  SerializationException);
			}

			// 2. Non-virtual column constant_columns out-of-bounds position or mismatched type must fail
			// ValidateDecodedSnapshotScan.
			{
				FrozenSnapshotScan bad = frozen;
				bad.entries[0].constant_columns = {{5, Value::BIGINT(1)}};
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			{
				FrozenSnapshotScan bad = frozen;
				bad.entries[0].constant_columns = {{0, Value("not_a_bigint")}};
				scan.column_ids = {ColumnIndex(0)};
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}

			// 3. Mismatched BoundReferenceExpression type in table_filters (VARCHAR ref on BIGINT column) must fail
			// BOTH ValidateDecodedSnapshotScan and DynamicFilterPushdown.
			{
				FrozenSnapshotScan ok_const = frozen;
				ok_const.entries[0].constant_columns = {{0, Value::BIGINT(42)}};
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
				                                                       ExpressionType::COMPARE_EQUAL, Value("bad")));
				scan.bind_data = MakeSnapshotBindData(ok_const, part_list);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, mfbd.types,
				                                   scan.column_ids, *scan.table_filters);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo),
				                  SerializationException);
			}

			// 4. Non-ExpressionFilter, non-zero BoundReferenceExpression index, non-BOOLEAN filter expr, OptionalFilter
			// wrapping mismatched ref, and multi-column filter type mismatch must fail ValidateDecodedSnapshotScan.
			scan.bind_data = MakeSnapshotBindData(frozen, part_list);
			scan.column_ids = {ColumnIndex(0)};

			scan.table_filters = make_uniq<TableFilterSet>();
			{
				MemoryStream dummy_stream;
				BinaryDeserializer dummy_deser(dummy_stream);
				scan.table_filters->GetTableFiltersForDeserialization(dummy_deser)
				    .emplace(ProjectionIndex(0), make_uniq<LegacyIsNullFilter>());
			}
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(BoundComparisonExpression::Create(
			        ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL),
			        make_uniq<BoundConstantExpression>(Value::BIGINT(1)))));
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0), make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BIGINT(1))));
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
			        BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                          make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL),
			                                          make_uniq<BoundConstantExpression>(Value("bad"))),
			        LogicalType::VARCHAR)));
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
			    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
			                                      make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 1ULL)),
			    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(0)}));
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

			// 5. Valid virtual-column constant_columns and matching single-/multi-column table_filters succeed.
			{
				FrozenSnapshotScan ok_vcol = frozen;
				ok_vcol.entries[0].constant_columns = {{0, Value("keep.parquet")}};
				scan.column_ids = {ColumnIndex(MultiFileReader::COLUMN_IDENTIFIER_FILENAME), ColumnIndex(0)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(
				    ProjectionIndex(0),
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value("keep.parquet")));
				scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
				    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
				                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
				                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL)),
				    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(1)}));
				scan.bind_data = MakeSnapshotBindData(ok_vcol, part_list);
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, mfbd.types,
				                                   scan.column_ids, *scan.table_filters);
				REQUIRE(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo) == nullptr);
			}
		});
	}

	SECTION("ValidateDefaultExpressions blocks FoldConstantArgument session-state bypasses on freeze and decode") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("def_fold_0.parquet");
		const auto pq1 = dir.Path("def_fold_1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 10)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(10, 20)) TO '" + pq1 + "' (FORMAT parquet)");

		auto make_trim_session_expr = [](const string &setting_name) -> unique_ptr<ParsedExpression> {
			vector<unique_ptr<ParsedExpression>> cs_args;
			cs_args.push_back(ConstantExpression::FromValue(Value(setting_name)));
			vector<unique_ptr<ParsedExpression>> trim_args;
			trim_args.push_back(make_uniq<FunctionExpression>("current_setting", std::move(cs_args)));
			trim_args.push_back(ConstantExpression::FromValue(Value("")));
			return make_uniq<FunctionExpression>("trim", std::move(trim_args));
		};
		auto make_coalesce_session_expr = [](const string &setting_name) -> unique_ptr<ParsedExpression> {
			vector<unique_ptr<ParsedExpression>> cs_args;
			cs_args.push_back(ConstantExpression::FromValue(Value(setting_name)));
			auto op = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
			op->GetChildrenMutable().push_back(make_uniq<FunctionExpression>("current_setting", std::move(cs_args)));
			op->GetChildrenMutable().push_back(ConstantExpression::FromValue(Value("")));
			return std::move(op);
		};
		auto make_trim_catalog_expr = []() -> unique_ptr<ParsedExpression> {
			vector<unique_ptr<ParsedExpression>> trim_args;
			trim_args.push_back(
			    make_uniq<FunctionExpression>("current_catalog", vector<unique_ptr<ParsedExpression>>()));
			trim_args.push_back(ConstantExpression::FromValue(Value("")));
			return make_uniq<FunctionExpression>("trim", std::move(trim_args));
		};

		// 1. TryFreezeSnapshotScan must reject trim(current_setting('TimeZone'), ''), coalesce(current_setting(...),
		// ''), and FoldConstantArgument-folded CONSISTENT_WITHIN_QUERY functions (trim(current_catalog(), '')), falling
		// back cleanly.
		auto register_and_verify_fallback = [&](const string &table_name, unique_ptr<ParsedExpression> default_expr) {
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			MultiFileColumnDefinition col_id("id", LogicalType::BIGINT);
			MultiFileColumnDefinition col_val("val", LogicalType::VARCHAR);
			col_val.default_expression = std::move(default_expr);
			spec->schema = {std::move(col_id), std::move(col_val)};
			RegisterLakehouseTable(cluster.Instance(0), table_name, spec);

			// Force mode reports UNSUPPORTED_STATEMENT; default 'on' mode falls back cleanly to Coordinator.
			REQUIRE_THAT(cluster.FailDistributed("SELECT count(*), min(val) FROM " + table_name + "()"),
			             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(GetText(con, "SELECT count(*) FROM " + table_name + "()") == "20");
		};
		register_and_verify_fallback("lake_trim_tz", make_trim_session_expr("TimeZone"));
		register_and_verify_fallback("lake_coalesce_home", make_coalesce_session_expr("home_directory"));
		register_and_verify_fallback("lake_trim_cat", make_trim_catalog_expr());

		// 2. DecodePlan must throw SerializationException for all folded/nested/disallowed default_expressions, while
		// still accepting legitimate constant default_expressions (casts, arithmetic, list/struct constructors, trim,
		// coalesce).
		auto base_spec = make_shared_ptr<LakehouseTableSpec>();
		base_spec->files = {OpenFileInfo(pq0)};
		base_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		MultiFileColumnDefinition base_val("val", LogicalType::VARCHAR);
		base_val.default_expression = ConstantExpression::FromValue(Value("ok"));
		base_spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(base_val)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_def_base", base_spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id, val FROM lake_def_base()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;

			auto expect_default_rejected = [&](unique_ptr<ParsedExpression> expr) {
				FrozenSnapshotScan bad = frozen;
				bad.reader_bind.schema[1].default_expression = std::move(expr);
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};

			expect_default_rejected(make_trim_session_expr("TimeZone"));
			expect_default_rejected(make_coalesce_session_expr("home_directory"));
			expect_default_rejected(make_trim_catalog_expr());
			// Non-system catalog/schema qualification, COLUMN_REF, PARAMETER, LAMBDA, and excessive nesting depth.
			{
				vector<unique_ptr<ParsedExpression>> args;
				args.push_back(ConstantExpression::FromValue(Value("a")));
				expect_default_rejected(make_uniq<FunctionExpression>(
				    QualifiedName(Identifier("other_cat"), Identifier("other_sch"), Identifier("trim")),
				    std::move(args)));
			}
			expect_default_rejected(make_uniq<ColumnRefExpression>("current_schema"));
			{
				auto param = make_uniq<ParameterExpression>();
				param->IdentifierMutable() = Identifier("1");
				expect_default_rejected(std::move(param));
			}
			expect_default_rejected(make_uniq<LambdaExpression>(ConstantExpression::FromValue(Value("x")),
			                                                    ConstantExpression::FromValue(Value("y"))));
			{
				unique_ptr<ParsedExpression> deep = ConstantExpression::FromValue(Value("x"));
				for (idx_t i = 0; i < 66; i++) {
					deep = make_uniq<CastExpression>(LogicalType::VARCHAR, std::move(deep));
				}
				expect_default_rejected(std::move(deep));
			}

			// Valid constant default expressions still pass DecodePlan.
			{
				vector<unique_ptr<ParsedExpression>> trim_args;
				trim_args.push_back(ConstantExpression::FromValue(Value(" ok ")));
				trim_args.push_back(ConstantExpression::FromValue(Value(" ")));
				FrozenSnapshotScan ok = frozen;
				ok.reader_bind.schema[1].default_expression =
				    make_uniq<FunctionExpression>("trim", std::move(trim_args));
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(ok, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
		});
	}

	SECTION("IsPathWithinDirectory is exception-safe and blocks remote dot and empty-segment bypasses") {
		// Exception safety: malformed file:// URI with non-localhost authority must return false without throwing.
		REQUIRE_FALSE(IsPathWithinDirectory("file://evil/foo", "/tmp/copy"));
		REQUIRE_FALSE(IsPathWithinDirectory("/tmp/copy/part_0.parquet", "file://evil/foo"));

		// Remote URI containment: reject /./ and // both before and after target prefix, and empty authority.
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/./out/victim.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket//out/victim.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/out/./x.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/out//x.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/out/a/./x.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/out/a//x.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/out/a/../x.parquet", "s3://bucket/out"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://bucket/x.parquet", "s3://"));
		REQUIRE_FALSE(IsPathWithinDirectory("s3://BUCKET/out/x.parquet", "s3://bucket/out"));

		// Legitimate remote URIs (scheme case differences and un-normalized target dirs) remain accepted.
		REQUIRE(IsPathWithinDirectory("S3://bucket/out/part_1.parquet", "s3://bucket/out"));
		REQUIRE(IsPathWithinDirectory("s3://bucket/out/part_1.parquet", "S3://bucket/out/"));
		REQUIRE(IsPathWithinDirectory("s3://norm-bucket/out_slash/part_1.parquet", "s3://norm-bucket//out_slash"));
		REQUIRE(IsPathWithinDirectory("s3://norm-bucket//out_slash/part_1.parquet", "s3://norm-bucket//out_slash"));
		REQUIRE(IsPathWithinDirectory("s3://norm-bucket/sub/out_dot/part_1.parquet", "s3://norm-bucket/sub/./out_dot"));
		REQUIRE(
		    IsPathWithinDirectory("s3://norm-bucket/out_dotdot/part_1.parquet", "s3://norm-bucket/a/../out_dotdot"));

		// MockCopyWorker sending FileCreatedMessage{"file://evil/foo"} during a failing local COPY must not terminate.
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &coord = cluster.Coordinator();
		std::filesystem::create_directories(dir.Path("src"));
		for (idx_t i = 0; i < 4; i++) {
			Run(coord, StringUtil::Format("COPY (SELECT range::BIGINT AS id FROM range(%llu, %llu)) TO '%s'", i * 500,
			                              (i + 1) * 500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
		Run(coord, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
		const auto target_dir = dir.Path("copy_evil_uri");
		std::filesystem::create_directories(target_dir);

		MockCopyWorker attacker([&](TcpStream &stream) {
			const auto msg = EncodeMessage(FileCreatedMessage {"file://evil/foo"});
			stream.WriteFrame(static_cast<uint16_t>(MessageType::FILE_CREATED), msg->GetData(), msg->GetPosition(),
			                  Link::DEFAULT_TIMEOUT_MS);
			stream.WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
		});
		Run(coord, "CALL duckskein_add_worker('test', '" + attacker.Endpoint() + "')");
		REQUIRE_THAT(cluster.FailDistributed("COPY (FROM src) TO '" + target_dir +
		                                     "' (FORMAT parquet, PER_THREAD_OUTPUT, APPEND)"),
		             Catch::Matchers::Contains("MALFORMED_ROWS"));
	}

	SECTION(
	    "Closed remote Link keeps ExchangeOutput::HasFinished false and multi-COPY WorkerQuery tracks all reports") {
		auto &alloc = Allocator::DefaultAllocator();
		// (a) ExchangeOutput with a remote Link closed before Finish() must keep HasFinished() == false.
		{
			auto closed_link = make_shared_ptr<Link>(alloc);
			closed_link->Close();
			ExchangeOutput::Consumer c;
			c.link = closed_link;
			vector<ExchangeOutput::Consumer> consumers;
			consumers.push_back(std::move(c));
			ExchangeOutput output(0, std::move(consumers), 1024 * 1024, alloc);
			output.Finish();
			REQUIRE_FALSE(output.HasFinished());
		}
		{
			auto open_link = make_shared_ptr<Link>(alloc);
			ExchangeOutput::Consumer c;
			c.link = open_link;
			vector<ExchangeOutput::Consumer> consumers;
			consumers.push_back(std::move(c));
			ExchangeOutput output(1, std::move(consumers), 1024 * 1024, alloc);
			output.Finish();
			REQUIRE(output.HasFinished());
		}

		// (b) StartQueryMessage with 2 concurrent COPY_TO_FILE tasks: stage 0 finishes quickly while stage 1 blocks on
		// credit before EXCHANGE_END; abrupt Coordinator disconnect must safely discard files from BOTH stages via
		// copy_reports.
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		const auto target0 = dir.Path("multi_copy_0");
		const auto target1 = dir.Path("multi_copy_1");
		std::filesystem::create_directories(target0);
		std::filesystem::create_directories(target1);
		const auto small_pq = dir.Path("small_in.parquet");
		const auto large_pq = dir.Path("large_in.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + small_pq + "' (FORMAT parquet)");
		constexpr idx_t NUM_PARTITIONS = 2060;
		Run(worker_con, StringUtil::Format("COPY (SELECT range::BIGINT AS id, repeat('a', 300) || '_' || range AS s, "
		                                   "range::BIGINT AS p FROM range(%llu)) TO '%s' (FORMAT parquet)",
		                                   NUM_PARTITIONS, large_pq));

		string plan0;
		string plan1;
		vector<LogicalType> types0;
		vector<LogicalType> types1;
		worker_con.context->RunFunctionInTransaction([&]() {
			auto build = [&](const string &sql, vector<LogicalType> &types_out, string &plan_out) {
				Parser parser(*worker_con.context);
				parser.ParseQuery(sql);
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				types_out = phys->Root().types;
				plan_out = EncodePlan(*worker_con.context, phys->Root());
			};
			build("COPY (FROM read_parquet('" + small_pq + "')) TO '" + target0 +
			          "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS, OVERWRITE_OR_IGNORE)",
			      types0, plan0);
			build("COPY (FROM read_parquet('" + large_pq + "')) TO '" + target1 +
			          "' (FORMAT parquet, PARTITION_BY (p), RETURN_STATS, OVERWRITE_OR_IGNORE)",
			      types1, plan1);
		});

		StartQueryMessage start;
		start.query_id = "multi_copy_reports_q";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 1;
		// Disable adaptive LZ4 so stage 1 Chunk 1's repetitive partition stats exceed the 1 MiB credit window on the
		// wire and block stage 1 before EXCHANGE_END.
		start.exchange_compression = false;
		start.tasks.push_back(StageTask {0, plan0});
		start.tasks.push_back(StageTask {1, plan1});
		for (uint32_t stage_id = 0; stage_id < 2; stage_id++) {
			Exchange ex;
			ex.id = stage_id;
			ex.kind = ExchangeKind::GATHER;
			ex.producers = {0};
			ex.consumers = {1};
			ex.types = stage_id == 0 ? types0 : types1;
			start.exchanges.push_back(std::move(ex));
		}

		{
			auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings());
			const auto start_buf = EncodeMessage(start);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), start_buf->GetData(),
			                   start_buf->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
			Frame frame;
			bool got_ready = false;
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(frame.type) == MessageType::QUERY_READY) {
					got_ready = true;
					break;
				}
			}
			REQUIRE(got_ready);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
			bool got_stage0_end = false;
			idx_t stage1_rows_bytes = 0;
			auto next_heartbeat = std::chrono::steady_clock::now() + std::chrono::seconds(1);
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				const auto now = std::chrono::steady_clock::now();
				if (now >= next_heartbeat) {
					// Keep the Worker's Link alive like a real Coordinator while 2060 partition files are written.
					stream->WriteFrame(static_cast<uint16_t>(MessageType::HEARTBEAT), nullptr, 0,
					                   Link::DEFAULT_TIMEOUT_MS);
					next_heartbeat = now + std::chrono::seconds(1);
				}
				const auto mtype = static_cast<MessageType>(frame.type);
				if (mtype == MessageType::EXCHANGE_END && frame.payload.GetSize() >= sizeof(uint32_t)) {
					uint32_t ex_id = 0;
					memcpy(&ex_id, frame.payload.get(), sizeof(uint32_t));
					REQUIRE(ex_id != 1);
					if (ex_id == 0) {
						got_stage0_end = true;
					}
				} else if (mtype == MessageType::EXCHANGE_ROWS && frame.payload.GetSize() >= sizeof(uint32_t)) {
					uint32_t ex_id = 0;
					memcpy(&ex_id, frame.payload.get(), sizeof(uint32_t));
					if (ex_id == 1) {
						stage1_rows_bytes += frame.payload.GetSize();
					}
				}
				REQUIRE(mtype != MessageType::QUERY_FAILED);
				if (got_stage0_end && stage1_rows_bytes >= 1024ULL * 1024ULL) {
					break;
				}
			}
			REQUIRE(got_stage0_end);
			REQUIRE(stage1_rows_bytes >= 1024ULL * 1024ULL);
			// Disconnect abruptly after stage 0 finished EXCHANGE_END while stage 1 is still blocked before
			// EXCHANGE_END.
		}
		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		REQUIRE(SortedFilesUnder(target0).empty());
		REQUIRE(SortedFilesUnder(target1).empty());
	}
}

TEST_CASE("SnapshotScan column-index schema checks, constant values, default catalog lookups, and link delivery "
          "(DSK-SOURCE-018, DSK-WRITE-021)",
          "[lakehouse]") {
	auto make_raw_column_index = [](const std::function<void(Serializer &)> &write_fields) {
		MemoryStream stream;
		BinarySerializer serializer(stream, SerializationOptions {});
		serializer.Begin();
		write_fields(serializer);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		auto idx = ColumnIndex::Deserialize(deserializer);
		deserializer.End();
		return idx;
	};

	SECTION("Root FULL_READ ColumnIndex with HasType is rejected on regular and virtual columns") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("full_read_type.parquet");
		Run(con, "COPY (SELECT 'abc'::VARCHAR AS s) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_full_read_type", spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT s FROM lake_full_read_type()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(frozen, part_list);
			scan.projection_ids.clear();

			// Path A: non-virtual FULL_READ ColumnIndex(0) carrying SetType(TINYINT) on VARCHAR column.
			{
				ColumnIndex bad_col(0);
				bad_col.SetType(LogicalType::TINYINT);
				scan.column_ids = {bad_col};
				scan.table_filters.reset();
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileGlobalState gstate(*mfbd.file_list);
				gstate.global_state = mfbd.interface->InitializeGlobalState(*con.context, mfbd, gstate);
				MultiFileReaderData reader_data(frozen.entries[0].file);
				reader_data.reader = mfbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
				                                                          frozen.entries[0].file, 0, mfbd);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->InitializeReader(reader_data, mfbd, mfbd.reader_bind.schema,
				                                                           scan.column_ids, nullptr, *con.context,
				                                                           gstate),
				                  SerializationException);
			}

			// Path B: virtual FULL_READ ColumnIndex(FILENAME) carrying SetType(BIGINT) + BIGINT filter/constant.
			{
				FrozenSnapshotScan bad = frozen;
				bad.entries[0].constant_columns = {{0, Value::BIGINT(42)}};
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				ColumnIndex bad_vcol(MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
				bad_vcol.SetType(LogicalType::BIGINT);
				scan.column_ids = {bad_vcol};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(
				    ProjectionIndex(0),
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(42)));

				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, mfbd.types,
				                                   scan.column_ids, *scan.table_filters);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo),
				                  SerializationException);
			}
		});
	}

	SECTION("PUSHDOWN_EXTRACT terminal leaf with non-empty child_indexes is rejected") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("pde_leaf_children.parquet");
		Run(con, "COPY (SELECT {'inner': {'x': 1::INT, 'y': 2::INT}} AS outer_st) TO '" + pq + "' (FORMAT parquet)");

		const auto inner_t = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
		const auto outer_t = LogicalType::STRUCT({{"inner", inner_t}});
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("outer_st", outer_t)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_pde_leaf_children", spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT outer_st FROM lake_pde_leaf_children()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
			scan.bind_data = MakeSnapshotBindData(frozen, part_list);
			scan.projection_ids.clear();

			ColumnIndex bad_leaf(0, {ColumnIndex(0)});
			bad_leaf.SetType(LogicalType::INTEGER);
			const auto crafted_root = make_raw_column_index([&](Serializer &ser) {
				ser.WriteProperty<idx_t>(1, "index", 0);
				ser.WriteProperty<vector<ColumnIndex>>(2, "child_indexes", vector<ColumnIndex> {bad_leaf});
				ser.WriteProperty<ColumnIndexType>(3, "index_type", ColumnIndexType::PUSHDOWN_EXTRACT);
				ser.WriteProperty<LogicalType>(4, "type", outer_t);
			});
			scan.column_ids = {crafted_root};
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		});
	}

	SECTION("SnapshotMultiFileReader validates MAP definitions and emitted local Parquet column indexes") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();

		// Path A: MAP Parquet file with cleared column children must reject ColumnIndex(0, {0, 1}), while a 2-child
		// MAP definition succeeds and maps onto Parquet's 1-child key_value layout.
		{
			const auto pq = dir.Path("map_schema.parquet");
			Run(con, "COPY (SELECT MAP {'k': 1::INT} AS mp) TO '" + pq + "' (FORMAT parquet)");

			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			spec->schema = {
			    MultiFileColumnDefinition("mp", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER))};
			RegisterLakehouseTable(cluster.Instance(0), "lake_map_schema", spec);

			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT mp FROM lake_map_schema()");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
				auto &scan = phys->Root().Cast<PhysicalTableScan>();
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
				scan.function = frozen.function;
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.projection_ids.clear();

				// Cleared children: rejected both at decode validation and InitializeReader.
				FrozenSnapshotScan flat_map = frozen;
				flat_map.columns[0].children.clear();
				flat_map.reader_bind.schema[0].children.clear();
				scan.bind_data = MakeSnapshotBindData(flat_map, part_list);
				scan.column_ids = {ColumnIndex(0, {ColumnIndex(0), ColumnIndex(1)})};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				auto &flat_mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileGlobalState flat_gstate(*flat_mfbd.file_list);
				flat_gstate.global_state =
				    flat_mfbd.interface->InitializeGlobalState(*con.context, flat_mfbd, flat_gstate);
				MultiFileReaderData flat_rd(flat_map.entries[0].file);
				flat_rd.reader = flat_mfbd.multi_file_reader->CreateReader(*con.context, *flat_gstate.global_state,
				                                                           flat_map.entries[0].file, 0, flat_mfbd);
				REQUIRE_THROWS_AS(
				    flat_mfbd.multi_file_reader->InitializeReader(flat_rd, flat_mfbd, flat_mfbd.reader_bind.schema,
				                                                  scan.column_ids, nullptr, *con.context, flat_gstate),
				    SerializationException);

				// 2-child MAP definition: accepted and validated against Parquet's key_value child.
				FrozenSnapshotScan two_child_map = frozen;
				two_child_map.columns[0].children = {MultiFileColumnDefinition("key", LogicalType::VARCHAR),
				                                     MultiFileColumnDefinition("value", LogicalType::INTEGER)};
				two_child_map.reader_bind.schema[0].children = two_child_map.columns[0].children;
				scan.bind_data = MakeSnapshotBindData(two_child_map, part_list);
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));

				auto &ok_mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileGlobalState ok_gstate(*ok_mfbd.file_list);
				ok_gstate.global_state = ok_mfbd.interface->InitializeGlobalState(*con.context, ok_mfbd, ok_gstate);
				MultiFileReaderData ok_rd(two_child_map.entries[0].file);
				ok_rd.reader = ok_mfbd.multi_file_reader->CreateReader(*con.context, *ok_gstate.global_state,
				                                                       two_child_map.entries[0].file, 0, ok_mfbd);
				REQUIRE(ok_mfbd.multi_file_reader->InitializeReader(ok_rd, ok_mfbd, ok_mfbd.reader_bind.schema,
				                                                    scan.column_ids, nullptr, *con.context,
				                                                    ok_gstate) == ReaderInitializeType::INITIALIZED);
			});
		}

		// Path B1: VARCHAR Parquet file with wire types = {STRUCT(a TINYINT)} + PUSHDOWN_EXTRACT or FULL_READ child.
		{
			const auto pq = dir.Path("varchar_as_struct.parquet");
			const auto int_pq = dir.Path("int_as_struct.parquet");
			Run(con, "COPY (SELECT 'hello'::VARCHAR AS s) TO '" + pq + "' (FORMAT parquet)");
			Run(con, "COPY (SELECT 42::INTEGER AS s) TO '" + int_pq + "' (FORMAT parquet)");

			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_varchar_as_struct", spec);

			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT s FROM lake_varchar_as_struct()");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
				auto &scan = phys->Root().Cast<PhysicalTableScan>();
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));

				const auto forged_struct = LogicalType::STRUCT({{"a", LogicalType::TINYINT}});
				frozen.types = {forged_struct};
				frozen.columns = {MultiFileColumnDefinition("s", forged_struct)};
				frozen.reader_bind.schema = frozen.columns;
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.function = frozen.function;
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.projection_ids.clear();

				// Indexed PUSHDOWN_EXTRACT against a VARCHAR Parquet file is safely downgraded by MultiFileColumnMapper
				// to a WHOLE_COLUMN read (no child indexes, not PUSHDOWN_EXTRACT) plus CAST(VARCHAR AS STRUCT), which
				// fails cleanly with ConversionException on non-struct strings instead of reading out of bounds.
				ColumnIndex pde(0, {ColumnIndex(0)});
				pde.SetPushdownExtractType(forged_struct);
				scan.column_ids = {pde};
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileGlobalState gstate(*mfbd.file_list);
				gstate.global_state = mfbd.interface->InitializeGlobalState(*con.context, mfbd, gstate);
				MultiFileReaderData rd_pde(frozen.entries[0].file);
				rd_pde.reader = mfbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
				                                                     frozen.entries[0].file, 0, mfbd);
				REQUIRE(mfbd.multi_file_reader->InitializeReader(rd_pde, mfbd, mfbd.reader_bind.schema, scan.column_ids,
				                                                 nullptr, *con.context,
				                                                 gstate) == ReaderInitializeType::INITIALIZED);
				REQUIRE(rd_pde.reader->column_indexes.size() == 1);
				REQUIRE_FALSE(rd_pde.reader->column_indexes[0].IsPushdownExtract());
				REQUIRE_FALSE(rd_pde.reader->column_indexes[0].HasChildren());
				REQUIRE(rd_pde.expressions.size() == 1);
				{
					DataChunk input_chunk;
					input_chunk.Initialize(Allocator::Get(*con.context), {LogicalType::VARCHAR});
					input_chunk.data[0].SetValue(0, Value("hello"));
					input_chunk.SetChildCardinality(1);
					ExpressionExecutor exec(*con.context, *rd_pde.expressions[0]);
					Vector out_vec(LogicalType::TINYINT);
					REQUIRE_THROWS_AS(exec.ExecuteExpression(input_chunk, out_vec), ConversionException);
				}

				// FULL_READ child index against a VARCHAR Parquet file must throw SerializationException.
				scan.column_ids = {ColumnIndex(0, {ColumnIndex(0)})};
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				MultiFileReaderData rd_full(frozen.entries[0].file);
				rd_full.reader = mfbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
				                                                      frozen.entries[0].file, 0, mfbd);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->InitializeReader(rd_full, mfbd, mfbd.reader_bind.schema,
				                                                           scan.column_ids, nullptr, *con.context,
				                                                           gstate),
				                  SerializationException);

				// Uncastable scalar Parquet column (INTEGER) with forged STRUCT + PUSHDOWN_EXTRACT is also downgraded
				// to WHOLE_COLUMN and throws ConversionException on non-NULL integer values instead of reading OOB.
				{
					FrozenSnapshotScan int_frozen = frozen;
					int_frozen.entries[0].file = OpenFileInfo(int_pq);
					auto int_part_list =
					    make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {int_frozen.entries[0].file});
					auto int_bd = MakeSnapshotBindData(int_frozen, int_part_list);
					auto &int_mfbd = int_bd->Cast<MultiFileBindData>();
					MultiFileGlobalState int_gstate(*int_mfbd.file_list);
					int_gstate.global_state =
					    int_mfbd.interface->InitializeGlobalState(*con.context, int_mfbd, int_gstate);
					MultiFileReaderData rd_int(int_frozen.entries[0].file);
					rd_int.reader = int_mfbd.multi_file_reader->CreateReader(*con.context, *int_gstate.global_state,
					                                                         int_frozen.entries[0].file, 0, int_mfbd);
					vector<ColumnIndex> pde_cols = {pde};
					REQUIRE(int_mfbd.multi_file_reader->InitializeReader(rd_int, int_mfbd, int_mfbd.reader_bind.schema,
					                                                     pde_cols, nullptr, *con.context, int_gstate) ==
					        ReaderInitializeType::INITIALIZED);
					REQUIRE(rd_int.reader->column_indexes.size() == 1);
					REQUIRE_FALSE(rd_int.reader->column_indexes[0].IsPushdownExtract());
					REQUIRE_FALSE(rd_int.reader->column_indexes[0].HasChildren());
					DataChunk int_chunk;
					int_chunk.Initialize(Allocator::Get(*con.context), {LogicalType::INTEGER});
					int_chunk.data[0].SetValue(0, Value::INTEGER(42));
					int_chunk.SetChildCardinality(1);
					ExpressionExecutor exec(*con.context, *rd_int.expressions[0]);
					Vector out_vec(LogicalType::TINYINT);
					REQUIRE_THROWS_AS(exec.ExecuteExpression(int_chunk, out_vec), ConversionException);
				}
			});
		}

		// Path B2: STRUCT(a INT) Parquet file with wire types = {STRUCT(a INT, b INT)} + ColumnIndex(0, {1}).
		{
			const auto pq = dir.Path("short_struct.parquet");
			Run(con, "COPY (SELECT {'a': 1::INT} AS st) TO '" + pq + "' (FORMAT parquet)");

			const auto one_field = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
			const auto two_fields = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}});
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			spec->schema = {MultiFileColumnDefinition("st", one_field)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_short_struct", spec);

			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT st FROM lake_short_struct()");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
				auto &scan = phys->Root().Cast<PhysicalTableScan>();
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));

				frozen.types = {two_fields};
				frozen.columns = {MultiFileColumnDefinition("st", two_fields)};
				frozen.reader_bind.schema = frozen.columns;
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.function = frozen.function;
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.projection_ids.clear();
				scan.column_ids = {ColumnIndex(0, {ColumnIndex(1)})};
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileGlobalState gstate(*mfbd.file_list);
				gstate.global_state = mfbd.interface->InitializeGlobalState(*con.context, mfbd, gstate);
				MultiFileReaderData rd(frozen.entries[0].file);
				rd.reader = mfbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
				                                                 frozen.entries[0].file, 0, mfbd);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->InitializeReader(rd, mfbd, mfbd.reader_bind.schema,
				                                                           scan.column_ids, nullptr, *con.context,
				                                                           gstate),
				                  SerializationException);
			});
		}

		// Positive control: nested STRUCT PUSHDOWN_EXTRACT under BY_FIELD_ID (whose local column_index leaf carries
		// mapped child indexes for the extracted inner STRUCT) still distributes cleanly.
		{
			const auto pq0 = dir.Path("nested_fid_0.parquet");
			const auto pq1 = dir.Path("nested_fid_1.parquet");
			Run(con, "COPY (SELECT {'inner': {'x': 1::INT, 'y': 2::INT}} AS outer_st) TO '" + pq0 +
			             "' (FORMAT parquet, FIELD_IDS {outer_st: {__duckdb_field_id: 1, 'inner': "
			             "{__duckdb_field_id: 2, x: 3, y: 4}}})");
			Run(con, "COPY (SELECT {'inner': {'x': 3::INT, 'y': 4::INT}} AS outer_st) TO '" + pq1 +
			             "' (FORMAT parquet, FIELD_IDS {outer_st: {__duckdb_field_id: 1, 'inner': "
			             "{__duckdb_field_id: 2, x: 3, y: 4}}})");

			const auto inner_t = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
			const auto outer_t = LogicalType::STRUCT({{"inner", inner_t}});
			MultiFileColumnDefinition col_x("x", LogicalType::INTEGER);
			col_x.identifier = Value::INTEGER(3);
			MultiFileColumnDefinition col_y("y", LogicalType::INTEGER);
			col_y.identifier = Value::INTEGER(4);
			MultiFileColumnDefinition col_inner("inner", inner_t);
			col_inner.identifier = Value::INTEGER(2);
			col_inner.children = {std::move(col_x), std::move(col_y)};
			MultiFileColumnDefinition col_outer("outer_st", outer_t);
			col_outer.identifier = Value::INTEGER(1);
			col_outer.children = {std::move(col_inner)};

			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
			spec->supports_pushdown_extract = true;
			spec->schema = {std::move(col_outer)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_nested_pde_ok", spec);

			Run(con, "SET duckskein_execution = 'off'");
			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT count(outer_st.inner) FROM lake_nested_pde_ok()");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto opt_plan = optimizer.Optimize(std::move(planner.plan));
				auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(opt_plan));
				vector<reference<PhysicalTableScan>> scans;
				CollectTableScans(phys->Root(), scans);
				REQUIRE(scans.size() == 1);
				REQUIRE(scans[0].get().function.GetName() == "lake_nested_pde_ok");
				REQUIRE_FALSE(scans[0].get().column_ids.empty());
				REQUIRE(scans[0].get().column_ids[0].IsPushdownExtract());
			});

			REQUIRE(Rows(*cluster.RunDistributed("SELECT sum(outer_st.inner.x), sum(outer_st.inner.y) FROM "
			                                     "lake_nested_pde_ok()")) == vector<string> {"4 | 6"});
			REQUIRE(Rows(*cluster.RunDistributed("SELECT count(outer_st.inner) FROM lake_nested_pde_ok()")) ==
			        vector<string> {"2"});
		}
	}

	SECTION("ValidateDefaultExpressions rejects Coordinator-only types, make_type, and folded UDFs") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("def_cat_0.parquet");
		const auto pq1 = dir.Path("def_cat_1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 10)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(10, 20)) TO '" + pq1 + "' (FORMAT parquet)");

		Run(con, "CREATE TYPE my_int AS INT");
		Run(con, "CREATE MACRO coord_macro_udf(x) AS x + 1");
		{
			int32_t captured_delta = 1;
			CreateScalarFunctionInfo closure_info(ScalarFunction(
			    "coord_closure_udf", {LogicalType::INTEGER}, LogicalType::INTEGER,
			    [captured_delta](DataChunk &args, ExpressionState &, Vector &result) {
				    UnaryExecutor::Execute<int32_t, int32_t>(
				        args.data[0], result, args.size(), [captured_delta](int32_t v) { return v + captured_delta; });
			    }));
			con.context->RegisterFunction(closure_info);
		}
		{
			struct DummyExtraInfo : public ScalarFunctionInfo {};
			ScalarFunction extra_fn(
			    "coord_extra_udf", {LogicalType::INTEGER}, LogicalType::INTEGER,
			    [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
			extra_fn.SetExtraFunctionInfo<DummyExtraInfo>();
			CreateScalarFunctionInfo extra_info(std::move(extra_fn));
			con.context->RegisterFunction(extra_info);
		}

		auto verify_fallback = [&](const string &table_name, LogicalType col_type,
		                           unique_ptr<ParsedExpression> default_expr, const string &expected_min) {
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			MultiFileColumnDefinition col_val("val", std::move(col_type));
			col_val.default_expression = std::move(default_expr);
			spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
			RegisterLakehouseTable(cluster.Instance(0), table_name, spec);

			REQUIRE_THAT(cluster.FailDistributed("SELECT min(val) FROM " + table_name + "()"),
			             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(GetText(con, "SELECT min(val) FROM " + table_name + "()") == expected_min);
		};

		// 1. Coordinator-only CREATE TYPE via CAST(1 AS my_int).
		{
			auto type_expr = make_uniq<TypeExpression>(Identifier("my_int"), vector<unique_ptr<ParsedExpression>>());
			auto cast_expr =
			    make_uniq<CastExpression>(std::move(type_expr), ConstantExpression::FromValue(Value::INTEGER(1)));
			verify_fallback("lake_def_my_int", LogicalType::INTEGER, std::move(cast_expr), "1");
		}
		// 2. make_type('my_int') cast to VARCHAR.
		{
			vector<unique_ptr<ParsedExpression>> args;
			args.push_back(ConstantExpression::FromValue(Value("my_int")));
			auto mk = make_uniq<FunctionExpression>("make_type", std::move(args));
			auto cast_expr = make_uniq<CastExpression>(LogicalType::VARCHAR, std::move(mk));
			verify_fallback("lake_def_make_type", LogicalType::VARCHAR, std::move(cast_expr), "INTEGER");
		}
		// 3. typeof(coord_closure_udf(1)) folded to constant VARCHAR during ConstantBinder::Bind.
		{
			vector<unique_ptr<ParsedExpression>> udf_args;
			udf_args.push_back(ConstantExpression::FromValue(Value::INTEGER(1)));
			vector<unique_ptr<ParsedExpression>> typeof_args;
			typeof_args.push_back(make_uniq<FunctionExpression>("coord_closure_udf", std::move(udf_args)));
			verify_fallback("lake_def_typeof_closure", LogicalType::VARCHAR,
			                make_uniq<FunctionExpression>("typeof", std::move(typeof_args)), "INTEGER");
		}
		// 4. CAST(get_type(coord_closure_udf(1)) AS VARCHAR).
		{
			vector<unique_ptr<ParsedExpression>> udf_args;
			udf_args.push_back(ConstantExpression::FromValue(Value::INTEGER(1)));
			vector<unique_ptr<ParsedExpression>> get_type_args;
			get_type_args.push_back(make_uniq<FunctionExpression>("coord_closure_udf", std::move(udf_args)));
			auto gt = make_uniq<FunctionExpression>("get_type", std::move(get_type_args));
			verify_fallback("lake_def_get_type_closure", LogicalType::VARCHAR,
			                make_uniq<CastExpression>(LogicalType::VARCHAR, std::move(gt)), "INTEGER");
		}
		// 5. typeof(coord_extra_udf(1)) where coord_extra_udf carries HasExtraFunctionInfo().
		{
			vector<unique_ptr<ParsedExpression>> udf_args;
			udf_args.push_back(ConstantExpression::FromValue(Value::INTEGER(1)));
			vector<unique_ptr<ParsedExpression>> typeof_args;
			typeof_args.push_back(make_uniq<FunctionExpression>("coord_extra_udf", std::move(udf_args)));
			verify_fallback("lake_def_typeof_extra", LogicalType::VARCHAR,
			                make_uniq<FunctionExpression>("typeof", std::move(typeof_args)), "INTEGER");
		}
		// 6. typeof(coord_macro_udf(1)) referencing a non-system macro.
		{
			vector<unique_ptr<ParsedExpression>> udf_args;
			udf_args.push_back(ConstantExpression::FromValue(Value::INTEGER(1)));
			vector<unique_ptr<ParsedExpression>> typeof_args;
			typeof_args.push_back(make_uniq<FunctionExpression>("coord_macro_udf", std::move(udf_args)));
			verify_fallback("lake_def_typeof_macro", LogicalType::VARCHAR,
			                make_uniq<FunctionExpression>("typeof", std::move(typeof_args)), "INTEGER");
		}

		// 7. DecodePlan rejects make_type(...) and non-system qualified TypeExpression in CAST.
		{
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			MultiFileColumnDefinition col_val("val", LogicalType::VARCHAR);
			col_val.default_expression = ConstantExpression::FromValue(Value("ok"));
			spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_def_decode_type", spec);

			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT id, val FROM lake_def_decode_type()");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
				auto &scan = phys->Root().Cast<PhysicalTableScan>();
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
				scan.function = frozen.function;

				auto expect_decode_rejected = [&](unique_ptr<ParsedExpression> expr) {
					FrozenSnapshotScan bad = frozen;
					bad.reader_bind.schema[1].default_expression = std::move(expr);
					auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
					scan.bind_data = MakeSnapshotBindData(bad, part_list);
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				};

				vector<unique_ptr<ParsedExpression>> mk_args;
				mk_args.push_back(ConstantExpression::FromValue(Value("INTEGER")));
				expect_decode_rejected(make_uniq<CastExpression>(
				    LogicalType::VARCHAR, make_uniq<FunctionExpression>("make_type", std::move(mk_args))));

				auto qual_type = make_uniq<TypeExpression>(
				    QualifiedName(Identifier("other_cat"), Identifier("other_sch"), Identifier("INTEGER")),
				    vector<unique_ptr<ParsedExpression>>());
				expect_decode_rejected(make_uniq<CastExpression>(
				    LogicalType::VARCHAR,
				    make_uniq<CastExpression>(std::move(qual_type), ConstantExpression::FromValue(Value::INTEGER(1)))));
			});
		}

		// 8. Positive control: built-in CAST(1 AS BIGINT), upper('ok'), and typeof(1) distribute cleanly.
		{
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			MultiFileColumnDefinition c1("c1", LogicalType::BIGINT);
			c1.default_expression =
			    make_uniq<CastExpression>(LogicalType::BIGINT, ConstantExpression::FromValue(Value::INTEGER(7)));
			MultiFileColumnDefinition c2("c2", LogicalType::VARCHAR);
			vector<unique_ptr<ParsedExpression>> uargs;
			uargs.push_back(ConstantExpression::FromValue(Value("ok")));
			c2.default_expression = make_uniq<FunctionExpression>("upper", std::move(uargs));
			MultiFileColumnDefinition c3("c3", LogicalType::VARCHAR);
			vector<unique_ptr<ParsedExpression>> targs;
			targs.push_back(ConstantExpression::FromValue(Value::INTEGER(1)));
			c3.default_expression = make_uniq<FunctionExpression>("typeof", std::move(targs));
			spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(c1), std::move(c2),
			                std::move(c3)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_def_builtin_ok", spec);

			REQUIRE(Rows(*cluster.RunDistributed("SELECT min(c1), min(c2), min(c3) FROM lake_def_builtin_ok()")) ==
			        vector<string> {"7 | OK | INTEGER"});
		}
	}

	SECTION("WorkerQuery discards COPY files on broken Coordinator Link after EXCHANGE_END enqueue") {
		auto &alloc = Allocator::DefaultAllocator();
		// Direct Link sequence-number delivery-tracking checks:
		// (a) Unsent EXCHANGE_END in outbox when CloseAndWait() runs keeps HasWritten(seq) == false.
		{
			Link unsent_link(alloc);
			REQUIRE_FALSE(unsent_link.HasWritten(0));
			auto end_payload = make_shared_ptr<MemoryStream>();
			end_payload->Write<uint32_t>(0);
			const auto seq = unsent_link.Send(MessageType::EXCHANGE_END, end_payload);
			REQUIRE(seq == 1);
			REQUIRE_FALSE(unsent_link.HasWritten(seq));
			unsent_link.CloseAndWait();
			REQUIRE_FALSE(unsent_link.HasWritten(seq));
			REQUIRE(unsent_link.Send(MessageType::EXCHANGE_END, end_payload) == 0);
		}
		// (b) WriteFrame failure on later messages leaves earlier written seqs intact while keeping the failed
		//     EXCHANGE_END seq unwritten.
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
			auto server = listener.Accept();
			REQUIRE(server != nullptr);

			Link failing_link(alloc);
			std::thread runner([&]() {
				try {
					failing_link.Run(std::move(client), [](MessageType, AllocatedData) {});
				} catch (const std::exception &) {
				}
			});
			// Deliver one frame and close the peer so ReadFrame exits while Link::Run leaves the Link open.
			auto marker = make_shared_ptr<MemoryStream>();
			marker->Write<uint32_t>(7);
			const auto seq1 = failing_link.Send(MessageType::EXCHANGE_ROWS, marker);
			REQUIRE(seq1 == 1);
			Frame received;
			REQUIRE(server->ReadFrame(alloc, received, Link::DEFAULT_TIMEOUT_MS));
			failing_link.Flush();
			REQUIRE(failing_link.HasWritten(seq1));
			server->Close();
			runner.join();

			// Enqueue EXCHANGE_END frames and flush: Link::Write must hit WriteFrame failure on the closed peer socket
			// so the final seq stays unwritten while seq1 remains written.
			auto big_end = make_shared_ptr<MemoryStream>();
			const string big_buf(256 * 1024, 'e');
			big_end->WriteData(const_data_ptr_cast(big_buf.data()), big_buf.size());
			uint64_t last_seq = 0;
			for (idx_t i = 0; i < 4; i++) {
				last_seq = failing_link.Send(MessageType::EXCHANGE_END, big_end);
			}
			failing_link.Flush();
			failing_link.CloseAndWait();
			REQUIRE(failing_link.HasWritten(seq1));
			REQUIRE_FALSE(failing_link.HasWritten(last_seq));
		}
		// (c) Healthy written EXCHANGE_END stays HasWritten(seq) == true even if a subsequent HEARTBEAT fails or a
		//     subsequent STAGE_FINISHED is dropped by CloseAndWait().
		{
			TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
			auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
			auto server = listener.Accept();
			REQUIRE(server != nullptr);

			// Short timeout (50 ms -> 10 ms heartbeat) so HEARTBEAT fires on the closed peer socket deterministically.
			Link ok_link(alloc, /*timeout_ms=*/50);
			auto end_payload = make_shared_ptr<MemoryStream>();
			end_payload->Write<uint32_t>(0);
			const auto end_seq = ok_link.Send(MessageType::EXCHANGE_END, end_payload);
			REQUIRE(end_seq == 1);

			std::thread runner([&]() {
				try {
					ok_link.Run(std::move(client), [](MessageType, AllocatedData) {});
				} catch (const std::exception &) {
				}
			});
			Frame received;
			REQUIRE(server->ReadFrame(alloc, received, Link::DEFAULT_TIMEOUT_MS));
			REQUIRE(static_cast<MessageType>(received.type) == MessageType::EXCHANGE_END);
			ok_link.Flush();
			REQUIRE(ok_link.HasWritten(end_seq));
			server->Close();
			runner.join();
			ok_link.CloseAndWait();
			REQUIRE(ok_link.HasWritten(end_seq));
		}

		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		// Register two deterministic latch scalar functions (plain function pointers so EncodePlan can restore them):
		//  1. `test_gate_flood_row` lets Stage 0 emit its first small chunk so Stage 1 opens its COPY file and flushes
		//     FILE_CREATED cleanly, then blocks until the Coordinator stops reading and releases the ~33 MiB flood.
		//  2. `test_signal_copy_end` signals once Stage 2 finishes reading Stage 1's local BROADCAST consumer (which
		//     only closes inside ExchangeOutput::Finish() AFTER EXCHANGE_END has been enqueued behind the flood).
		struct CopyEndLatch {
			static std::mutex &Lock() {
				static std::mutex m;
				return m;
			}
			static std::promise<void> *&Target() {
				static std::promise<void> *p = nullptr;
				return p;
			}
			static std::shared_future<void> *&FloodGate() {
				static std::shared_future<void> *f = nullptr;
				return f;
			}
			static void Signal(DataChunk &args, ExpressionState &, Vector &result) {
				{
					std::lock_guard<std::mutex> guard(Lock());
					if (auto *p = Target()) {
						Target() = nullptr;
						p->set_value();
					}
				}
				result.Reference(args.data[0]);
			}
			static void GateFlood(DataChunk &args, ExpressionState &, Vector &result) {
				const auto count = args.size();
				if (count == 0) {
					return;
				}
				const auto ids = args.data[0].Values<int64_t>();
				const bool is_flood = ids[0].GetValue() >= 2048;
				if (is_flood) {
					std::shared_future<void> gate;
					{
						std::lock_guard<std::mutex> guard(Lock());
						if (auto *f = FloodGate()) {
							gate = *f;
						}
					}
					if (gate.valid()) {
						gate.wait();
					}
				}
				const string prefix(4096, 'x');
				UnaryExecutor::Execute<int64_t, string_t>(args.data[0], result, count, [&](int64_t id) {
					return StringVector::AddString(result,
					                               is_flood ? (prefix + "_" + std::to_string(id)) : string("ok"));
				});
			}
		};
		std::promise<void> done_promise;
		auto done_future = done_promise.get_future();
		std::promise<void> flood_go_promise;
		auto flood_go_future = flood_go_promise.get_future().share();
		struct LatchScope {
			LatchScope(std::promise<void> *p, std::promise<void> *flood_p, std::shared_future<void> *f)
			    : flood_promise(flood_p) {
				std::lock_guard<std::mutex> guard(CopyEndLatch::Lock());
				CopyEndLatch::Target() = p;
				CopyEndLatch::FloodGate() = f;
			}
			~LatchScope() {
				{
					std::lock_guard<std::mutex> guard(CopyEndLatch::Lock());
					CopyEndLatch::Target() = nullptr;
					CopyEndLatch::FloodGate() = nullptr;
				}
				try {
					flood_promise->set_value();
				} catch (const std::future_error &) {
				}
			}
			std::promise<void> *flood_promise;
		} latch_scope(&done_promise, &flood_go_promise, &flood_go_future);
		{
			CreateScalarFunctionInfo signal_info(ScalarFunction("test_signal_copy_end", {LogicalType::BIGINT},
			                                                    LogicalType::BIGINT, CopyEndLatch::Signal));
			worker_con.context->RegisterFunction(signal_info);
			CreateScalarFunctionInfo gate_info(ScalarFunction("test_gate_flood_row", {LogicalType::BIGINT},
			                                                  LogicalType::VARCHAR, CopyEndLatch::GateFlood));
			worker_con.context->RegisterFunction(gate_info);
		}
		// CopyEndLatch::GateFlood blocks its SQL execution thread on flood_go_future.wait() until Stage 1 opens its
		// COPY file, so native TaskScheduler execution requires at least 2 threads for Stage 0 and Stage 1 to progress.
		Run(worker_con, "SET threads = 2");

		// Saturate the Coordinator TCP link deterministically across both macOS and Linux (where loopback autotunes
		// up to ~10 MiB):
		//  1. Connect with a small SO_RCVBUF locked before connect() (disabling Linux receive-buffer autotuning).
		//  2. Stage 0 emits its first small chunk so Stage 1 opens its single COPY file and flushes FILE_CREATED.
		//  3. Once the Coordinator reads FILE_CREATED, it stops reading and releases Stage 0's ~33 MiB flood to
		//     {Coordinator(1), Worker(0)}, stalling Link::Write and queueing megabytes in Link::outbox ahead of
		//     Stage 1's EXCHANGE_END.
		//  4. Stage 2 signals done_promise after Stage 1's ExchangeOutput::Finish() closes the local consumer, and the
		//     Coordinator closes the socket abruptly without sending STOP_QUERY while EXCHANGE_END is still unsent.
		struct ScopedFd {
			explicit ScopedFd(int fd_p) : value(fd_p) {
			}
			~ScopedFd() {
				if (value >= 0) {
					::close(value);
				}
			}
			ScopedFd(const ScopedFd &) = delete;
			ScopedFd &operator=(const ScopedFd &) = delete;

			int value = -1;
		};

		struct SmallBufferCoordinatorClient {
			explicit SmallBufferCoordinatorClient(const Endpoint &ep)
			    : fd(::socket(ep.is_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0)) {
				REQUIRE(fd.value >= 0);
				const int small_rcvbuf = 4096;
				REQUIRE(::setsockopt(fd.value, SOL_SOCKET, SO_RCVBUF, &small_rcvbuf, sizeof(small_rcvbuf)) == 0);
#ifdef SO_NOSIGPIPE
				const int on = 1;
				REQUIRE(::setsockopt(fd.value, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on)) == 0);
#endif
				sockaddr_in addr {};
				addr.sin_family = AF_INET;
				addr.sin_port = htons(ep.port);
				REQUIRE(::inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) == 1);
				if (::connect(fd.value, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
					REQUIRE(errno == EINTR);
					pollfd entry {fd.value, POLLOUT, 0};
					int ready;
					do {
						ready = ::poll(&entry, 1, static_cast<int>(Link::DEFAULT_TIMEOUT_MS));
					} while (ready < 0 && errno == EINTR);
					REQUIRE(ready > 0);
					int so_error = 0;
					socklen_t so_len = sizeof(so_error);
					REQUIRE(::getsockopt(fd.value, SOL_SOCKET, SO_ERROR, &so_error, &so_len) == 0);
					REQUIRE(so_error == 0);
				}
			}
			SmallBufferCoordinatorClient(const SmallBufferCoordinatorClient &) = delete;
			SmallBufferCoordinatorClient &operator=(const SmallBufferCoordinatorClient &) = delete;

			void WriteAll(const_data_ptr_t data, idx_t bytes) const {
#ifdef MSG_NOSIGNAL
				constexpr int flags = MSG_NOSIGNAL;
#else
				constexpr int flags = 0;
#endif
				idx_t done = 0;
				while (done < bytes) {
					const auto sent = ::send(fd.value, data + done, bytes - done, flags);
					if (sent > 0) {
						done += UnsafeNumericCast<idx_t>(sent);
					} else if (sent < 0 && errno == EINTR) {
						continue;
					} else {
						FAIL("failed to write frame to worker socket");
					}
				}
			}

			void ReadAll(data_ptr_t out, idx_t bytes) const {
				idx_t done = 0;
				while (done < bytes) {
					pollfd entry {fd.value, POLLIN, 0};
					int ready;
					do {
						ready = ::poll(&entry, 1, static_cast<int>(Link::DEFAULT_TIMEOUT_MS));
					} while (ready < 0 && errno == EINTR);
					REQUIRE(ready > 0);
					const auto got = ::recv(fd.value, out + done, bytes - done, 0);
					if (got > 0) {
						done += UnsafeNumericCast<idx_t>(got);
					} else if (got < 0 && errno == EINTR) {
						continue;
					} else {
						FAIL("unexpected EOF reading frame from worker socket");
					}
				}
			}

			void WriteFrame(MessageType type, const_data_ptr_t payload, idx_t payload_bytes) const {
				data_t header[TcpStream::FRAME_HEADER_BYTES];
				TcpStream::EncodeFrameHeader(static_cast<uint16_t>(type), /*stream_id=*/0, payload, payload_bytes,
				                             header);
				WriteAll(header, TcpStream::FRAME_HEADER_BYTES);
				if (payload_bytes > 0) {
					WriteAll(payload, payload_bytes);
				}
			}

			MessageType ReadFrameType() const {
				data_t header[TcpStream::FRAME_HEADER_BYTES];
				ReadAll(header, TcpStream::FRAME_HEADER_BYTES);
				REQUIRE(Load<uint32_t>(header) == 0x4B534B44U);
				REQUIRE(Load<uint16_t>(header + 4) == 5);
				const auto type = static_cast<MessageType>(Load<uint16_t>(header + 6));
				idx_t remaining = Load<uint32_t>(header + 8);
				data_t discard[4096];
				while (remaining > 0) {
					const auto chunk = MinValue<idx_t>(remaining, sizeof(discard));
					ReadAll(discard, chunk);
					remaining -= chunk;
				}
				return type;
			}

			ScopedFd fd;
		};

		const auto flood_ids_pq = dir.Path("broken_link_flood_ids.parquet");
		Run(worker_con,
		    "COPY (SELECT range::BIGINT AS id FROM range(10240)) TO '" + flood_ids_pq + "' (FORMAT parquet)");
		const auto pad_schema_pq = dir.Path("broken_link_pad_schema.parquet");
		Run(worker_con, "COPY (SELECT 'a'::VARCHAR AS pad) TO '" + pad_schema_pq + "' (FORMAT parquet)");

		const auto target_broken = dir.Path("broken_link_copy");
		std::filesystem::create_directories(target_broken);

		string flood_plan;
		string copy_plan;
		string latch_plan;
		vector<LogicalType> flood_types;
		vector<LogicalType> copy_types;
		vector<LogicalType> latch_types;
		Exchange ex0;
		Exchange ex1;
		worker_con.context->RunFunctionInTransaction([&]() {
			auto replace_single_scan = [](PhysicalOperator &root, PhysicalOperator &replacement) {
				idx_t replaced = 0;
				std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
					for (auto &child : op.children) {
						if (child.get().type == PhysicalOperatorType::TABLE_SCAN) {
							child = replacement;
							replaced++;
						} else {
							walk(child.get());
						}
					}
				};
				walk(root);
				REQUIRE(replaced == 1);
			};
			{
				Parser parser(*worker_con.context);
				// First chunk (0..2047) emits tiny rows so Stage 1 opens its COPY file and flushes FILE_CREATED;
				// remaining 8192 rows emit distinct 4096-byte strings (~33.6 MiB) once the flood gate opens.
				parser.ParseQuery("SELECT test_gate_flood_row(id) AS pad FROM read_parquet('" + flood_ids_pq + "')");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				flood_types = phys->Root().types;
				flood_plan = EncodePlan(*worker_con.context, phys->Root());
			}
			ex0.id = 0;
			ex0.kind = ExchangeKind::BROADCAST;
			ex0.producers = {0};
			ex0.consumers = {1, 0}; // Coordinator (1) first, local Worker (0) second
			ex0.types = flood_types;
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("COPY (SELECT length(pad)::BIGINT AS id FROM read_parquet('" + pad_schema_pq +
				                  "')) TO '" + target_broken +
				                  "' (FORMAT parquet, FILE_SIZE_BYTES '1GB', RETURN_STATS, OVERWRITE_OR_IGNORE)");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex0, 10240));
				copy_types = phys->Root().types;
				copy_plan = EncodePlan(*worker_con.context, phys->Root());
			}
			ex1.id = 1;
			ex1.kind = ExchangeKind::BROADCAST;
			ex1.producers = {0};
			ex1.consumers = {1, 0}; // Coordinator (1) first, local Worker (0) second
			ex1.types = copy_types;
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("SELECT test_signal_copy_end(count(*)) FROM range(1)");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex1, 1));
				latch_types = phys->Root().types;
				latch_plan = EncodePlan(*worker_con.context, phys->Root());
			}
		});

		StartQueryMessage start;
		start.query_id = "broken_link_after_finish_q";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 64ULL * 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so Stage 0's repetitive ~33.6 MiB flood strings saturate the Coordinator TCP buffer.
		start.exchange_compression = false;
		start.tasks.push_back(StageTask {0, flood_plan});
		start.tasks.push_back(StageTask {1, copy_plan});
		start.tasks.push_back(StageTask {2, latch_plan});
		start.exchanges.push_back(ex0);
		start.exchanges.push_back(ex1);
		Exchange ex2;
		ex2.id = 2;
		ex2.kind = ExchangeKind::GATHER;
		ex2.producers = {0};
		ex2.consumers = {1};
		ex2.types = latch_types;
		start.exchanges.push_back(std::move(ex2));

		{
			SmallBufferCoordinatorClient client(Endpoint::Parse(endpoint));
			const auto start_buf = EncodeMessage(start);
			client.WriteFrame(MessageType::START_QUERY, start_buf->GetData(), start_buf->GetPosition());
			bool got_ready = false;
			while (!got_ready) {
				const auto mtype = client.ReadFrameType();
				REQUIRE(mtype != MessageType::QUERY_FAILED);
				if (mtype == MessageType::QUERY_READY) {
					got_ready = true;
				}
			}
			client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);
			// Read until Stage 1 flushes FILE_CREATED (creating its single Parquet file), then stop reading and open
			// the flood gate so Stage 0's ~33 MiB backlog fills the tiny SO_RCVBUF and traps Stage 1's EXCHANGE_END in
			// Link::outbox until Stage 1's ExchangeOutput::Finish() unblocks Stage 2.
			bool got_file_created = false;
			while (!got_file_created) {
				const auto mtype = client.ReadFrameType();
				REQUIRE(mtype != MessageType::QUERY_FAILED);
				if (mtype == MessageType::FILE_CREATED) {
					got_file_created = true;
				}
			}
			flood_go_promise.set_value();
			REQUIRE(done_future.wait_for(std::chrono::milliseconds(Link::DEFAULT_TIMEOUT_MS)) ==
			        std::future_status::ready);
			done_future.get();
			// Confirm Stage 1 actually created output file(s) before disconnecting abruptly without STOP_QUERY.
			REQUIRE_FALSE(SortedFilesUnder(target_broken).empty());
		}

		// Healthy COPY controls on the same Worker:
		// (1) STOP_QUERY(discard_files = false) received -> files preserved.
		// (2) Coordinator reads EXCHANGE_END + STAGE_FINISHED cleanly then disconnects without STOP_QUERY -> files
		//     preserved.
		const auto small_pq = dir.Path("healthy_link_small.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + small_pq + "' (FORMAT parquet)");

		auto run_healthy_copy = [&](const string &qid, const string &target_dir, bool send_stop_query) {
			std::filesystem::create_directories(target_dir);
			string plan;
			vector<LogicalType> types;
			worker_con.context->RunFunctionInTransaction([&]() {
				Parser parser(*worker_con.context);
				parser.ParseQuery("COPY (FROM read_parquet('" + small_pq + "')) TO '" + target_dir +
				                  "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS, OVERWRITE_OR_IGNORE)");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				types = phys->Root().types;
				plan = EncodePlan(*worker_con.context, phys->Root());
			});
			StartQueryMessage msg;
			msg.query_id = qid;
			msg.build_id = LocalBuildId();
			msg.position = 0;
			msg.workers = {endpoint};
			msg.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
			msg.exchange_credit_bytes = 1024 * 1024;
			msg.tasks.push_back(StageTask {0, plan});
			Exchange ex;
			ex.id = 0;
			ex.kind = ExchangeKind::GATHER;
			ex.producers = {0};
			ex.consumers = {1};
			ex.types = types;
			msg.exchanges.push_back(std::move(ex));

			auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings());
			const auto start_buf = EncodeMessage(msg);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), start_buf->GetData(),
			                   start_buf->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
			Frame frame;
			bool got_ready = false;
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(frame.type) == MessageType::QUERY_READY) {
					got_ready = true;
					break;
				}
			}
			REQUIRE(got_ready);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
			bool got_stage_finished = false;
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				const auto mtype = static_cast<MessageType>(frame.type);
				REQUIRE(mtype != MessageType::QUERY_FAILED);
				if (mtype == MessageType::STAGE_FINISHED) {
					got_stage_finished = true;
					break;
				}
			}
			REQUIRE(got_stage_finished);
			if (send_stop_query) {
				const auto stop_buf = EncodeMessage(StopQueryMessage {false});
				stream->WriteFrame(static_cast<uint16_t>(MessageType::STOP_QUERY), stop_buf->GetData(),
				                   stop_buf->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
				bool got_stopped = false;
				while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
					if (static_cast<MessageType>(frame.type) == MessageType::QUERY_STOPPED) {
						got_stopped = true;
						break;
					}
				}
				REQUIRE(got_stopped);
			}
		};

		const auto target_stop_ok = dir.Path("healthy_copy_stop");
		const auto target_clean_eof = dir.Path("healthy_copy_eof");
		run_healthy_copy("healthy_copy_stop_q", target_stop_ok, /*send_stop_query=*/true);
		run_healthy_copy("healthy_copy_eof_q", target_clean_eof, /*send_stop_query=*/false);

		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		REQUIRE(SortedFilesUnder(target_broken).empty());
		REQUIRE_FALSE(SortedFilesUnder(target_stop_ok).empty());
		REQUIRE_FALSE(SortedFilesUnder(target_clean_eof).empty());
	}

	SECTION("ValidateSnapshotValue rejects malformed TYPE payloads and checks filter index validity first") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("type_value_const.parquet");
		Run(con, "COPY (SELECT 1::BIGINT AS id) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_type_value_const", spec);

		const LogicalType malformed_union(
		    LogicalTypeId::UNION, make_uniq<StructTypeInfo>(child_list_t<LogicalType> {{"", LogicalType::UTINYINT}}));
		const LogicalType malformed_map(LogicalTypeId::MAP, make_uniq<ListTypeInfo>(LogicalType::INTEGER));
		const LogicalType bare_enum(LogicalTypeId::ENUM);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT id FROM lake_type_value_const()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			scan.projection_ids.clear();

			auto expect_const_rejected = [&](const Value &bad_val, bool also_check_validate_and_pushdown) {
				FrozenSnapshotScan bad = frozen;
				bad.types = {bad_val.type()};
				bad.columns = {MultiFileColumnDefinition("id", bad_val.type())};
				bad.reader_bind.schema = bad.columns;
				bad.entries[0].constant_columns = {{0, bad_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);

				if (also_check_validate_and_pushdown) {
					REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
					scan.table_filters = make_uniq<TableFilterSet>();
					scan.table_filters->PushFilter(
					    ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
					                            ExpressionType::COMPARE_EQUAL, Value::TYPE(LogicalType::INTEGER)));
					auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
					MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, mfbd.types,
					                                   scan.column_ids, *scan.table_filters);
					REQUIRE_THROWS_AS(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo),
					                  SerializationException);
				}
			};

			expect_const_rejected(Value::TYPE(malformed_union), /*also_check_validate_and_pushdown=*/true);
			expect_const_rejected(Value::TYPE(malformed_map), false);
			expect_const_rejected(Value::TYPE(bare_enum), false);
			expect_const_rejected(Value::STRUCT({{"t", Value::TYPE(malformed_union)}}), false);
			expect_const_rejected(Value::LIST(LogicalType::TYPE(), {Value::TYPE(malformed_union)}), false);
			expect_const_rejected(
			    Value::MAP(LogicalType::VARCHAR, LogicalType::TYPE(), {Value("k")}, {Value::TYPE(malformed_union)}),
			    false);
			expect_const_rejected(Value::ARRAY(LogicalType::TYPE(), {Value::TYPE(malformed_union)}), false);
			expect_const_rejected(Value::UNION({{"a", LogicalType::INTEGER}, {"t", LogicalType::TYPE()}}, 1,
			                                   Value::TYPE(malformed_union)),
			                      false);

			// Valid TYPE values (concrete, NULL, and nested in STRUCT) remain accepted.
			const auto saved_returned_types = scan.returned_types;
			for (const auto &good_val : vector<Value> {
			         Value::TYPE(LogicalType::INTEGER),
			         Value(LogicalType::TYPE()),
			         Value::STRUCT({{"t", Value::TYPE(LogicalType::INTEGER)}}),
			     }) {
				FrozenSnapshotScan ok = frozen;
				ok.types = {good_val.type()};
				ok.columns = {MultiFileColumnDefinition("id", good_val.type())};
				ok.reader_bind.schema = ok.columns;
				ok.entries[0].constant_columns = {{0, good_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
				scan.returned_types = ok.types;
				scan.bind_data = MakeSnapshotBindData(ok, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			scan.returned_types = saved_returned_types;

			// Invalid ProjectionIndex in scan.table_filters must throw SerializationException cleanly (checking
			// IsValid() before GetIndex()) in both ValidateDecodedSnapshotScan and DynamicFilterPushdown.
			{
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters = make_uniq<TableFilterSet>();
				MemoryStream dummy_stream;
				BinaryDeserializer dummy_deser(dummy_stream);
				scan.table_filters->GetTableFiltersForDeserialization(dummy_deser)
				    .emplace(ProjectionIndex(),
				             ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(1)));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileDynamicPushdownInfo pinfo(*con.context, mfbd.file_options, mfbd.names, mfbd.types,
				                                   scan.column_ids, *scan.table_filters);
				REQUIRE_THROWS_AS(mfbd.multi_file_reader->DynamicFilterPushdown(*mfbd.file_list, pinfo),
				                  SerializationException);
			}
			// InitializeReader returning SKIP_READING_FILE via constant-column filter returns cleanly.
			{
				FrozenSnapshotScan skipped = frozen;
				skipped.entries[0].constant_columns = {{0, Value::BIGINT(1)}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {skipped.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(skipped, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(
				    ProjectionIndex(0),
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(999)));
				auto &mfbd = scan.bind_data->Cast<MultiFileBindData>();
				MultiFileGlobalState gstate(*mfbd.file_list);
				gstate.global_state = mfbd.interface->InitializeGlobalState(*con.context, mfbd, gstate);
				MultiFileReaderData rd(skipped.entries[0].file);
				rd.reader = mfbd.multi_file_reader->CreateReader(*con.context, *gstate.global_state,
				                                                 skipped.entries[0].file, 0, mfbd);
				REQUIRE(mfbd.multi_file_reader->InitializeReader(rd, mfbd, mfbd.reader_bind.schema, scan.column_ids,
				                                                 scan.table_filters.get(), *con.context,
				                                                 gstate) == ReaderInitializeType::SKIP_READING_FILE);
			}
		});
	}
}

TEST_CASE("SnapshotScan default overloads, nested FULL_READ casts, schema evolution, value validation, and "
          "sequence-tracked EXCHANGE_END delivery (DSK-SOURCE-018, DSK-WRITE-021)",
          "[lakehouse]") {
	SECTION("Built-in default expressions with autoload extension stub overloads distribute cleanly") {
		// Create a 2-node cluster without loading `icu`, leaving DuckDB's real autoload extension stub overloads
		// (`!HasFunctionCallback() && HasBindExpressionCallback()`) on `year`, `date_part`, and `date_trunc`.
		vector<unique_ptr<DuckDB>> nodes;
		vector<string> endpoints;
		for (idx_t i = 0; i < 2; i++) {
			DBConfig config;
			config.options.load_extensions = false;
			config.SetOptionByName("threads", Value::UBIGINT(2));
			nodes.push_back(make_uniq<DuckDB>(nullptr, &config));
			REQUIRE(ExtensionHelper::LoadExtension(*nodes.back(), "core_functions") ==
			        ExtensionLoadResult::LOADED_EXTENSION);
			REQUIRE(ExtensionHelper::LoadExtension(*nodes.back(), "parquet") == ExtensionLoadResult::LOADED_EXTENSION);
			nodes.back()->LoadStaticExtension<DuckskeinExtension>();
			Connection node_con(*nodes.back());
			endpoints.push_back(GetText(node_con, "CALL duckskein_start_worker('127.0.0.1:0')"));
		}
		Connection con(*nodes[0]);
		Run(con, "CALL duckskein_create_cluster('test')");
		Run(con, "CALL duckskein_add_worker('test', '" + endpoints[1] + "')");

		TestDirectory dir;
		const auto pq0 = dir.Path("def_stub_0.parquet");
		const auto pq1 = dir.Path("def_stub_1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 5)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(5, 10)) TO '" + pq1 + "' (FORMAT parquet)");

		auto exprs = Parser(*con.context)
		                 .ParseExpressionList("year(DATE '2025-01-01'), EXTRACT(year FROM DATE '2025-01-01'), "
		                                      "date_trunc('day', DATE '2025-01-01')");
		REQUIRE(exprs.size() == 3);

		MultiFileColumnDefinition c_year("c_year", LogicalType::BIGINT);
		c_year.default_expression = std::move(exprs[0]);
		MultiFileColumnDefinition c_extract("c_extract", LogicalType::BIGINT);
		c_extract.default_expression = std::move(exprs[1]);
		MultiFileColumnDefinition c_trunc("c_trunc", LogicalType::TIMESTAMP);
		c_trunc.default_expression = std::move(exprs[2]);

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(c_year), std::move(c_extract),
		                std::move(c_trunc)};
		RegisterLakehouseTable(*nodes[0], "lake_def_autoload_stubs", spec);

		const string sql = "SELECT min(c_year), min(c_extract), min(c_trunc) FROM lake_def_autoload_stubs()";
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(expected == vector<string> {"2025 | 2025 | 2025-01-01 00:00:00"});
		Run(con, "SET duckskein_execution = 'force'");
		REQUIRE(Rows(*Run(con, sql)) == expected);
	}

	SECTION("Nested FULL_READ ColumnIndex child with HasType distributes cleanly") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("struct_cast_0.parquet");
		const auto pq1 = dir.Path("struct_cast_1.parquet");
		Run(con,
		    "COPY (SELECT {'a': range::INT, 'b': 1::INT} AS s FROM range(1, 6)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con,
		    "COPY (SELECT {'a': range::INT, 'b': 2::INT} AS s FROM range(6, 11)) TO '" + pq1 + "' (FORMAT parquet)");

		const auto st = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}});
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->supports_pushdown_extract = false;
		spec->schema = {MultiFileColumnDefinition("s", st)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_struct_cast", spec);

		const string sql = "SELECT sum(CAST(s.a AS BIGINT)) FROM lake_struct_cast()";
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(expected == vector<string> {"55"});
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	SECTION("Valid VARCHAR to STRUCT schema evolution works cleanly with and without pushdown extract") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("evol_varchar_0.parquet");
		const auto pq1 = dir.Path("evol_varchar_1.parquet");
		Run(con, "COPY (SELECT printf('{a: %d, b: %d}', range, range * 2) AS s FROM range(1, 6)) TO '" + pq0 +
		             "' (FORMAT parquet)");
		Run(con, "COPY (SELECT printf('{a: %d, b: %d}', range, range * 2) AS s FROM range(6, 11)) TO '" + pq1 +
		             "' (FORMAT parquet)");

		const auto st = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}});

		auto spec_pde = make_shared_ptr<LakehouseTableSpec>();
		spec_pde->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec_pde->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec_pde->supports_pushdown_extract = true;
		spec_pde->schema = {MultiFileColumnDefinition("s", st)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_evol_pde", spec_pde);

		auto spec_full = make_shared_ptr<LakehouseTableSpec>();
		spec_full->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec_full->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec_full->supports_pushdown_extract = false;
		spec_full->schema = {MultiFileColumnDefinition("s", st)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_evol_full", spec_full);

		Run(con, "SET duckskein_execution = 'off'");
		const auto expected_pde = Rows(*con.Query("SELECT sum(s.a) FROM lake_evol_pde()"));
		const auto expected_full = Rows(*con.Query("SELECT sum(s.a) FROM lake_evol_full()"));
		REQUIRE(expected_pde == vector<string> {"55"});
		REQUIRE(expected_full == vector<string> {"55"});

		// With supports_pushdown_extract enabled, WHOLE_COLUMN cast distributes cleanly under both 'on' and 'force'.
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*con.Query("SELECT sum(s.a) FROM lake_evol_pde()")) == expected_pde);
		REQUIRE(Rows(*cluster.RunDistributed("SELECT sum(s.a) FROM lake_evol_pde()")) == expected_pde);

		// With supports_pushdown_extract disabled, Coordinator detects the local non-nested child index and falls back
		// cleanly under 'on' (and reports UNSUPPORTED_STATEMENT under 'force', never a Worker SerializationException).
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(Rows(*con.Query("SELECT sum(s.a) FROM lake_evol_full()")) == expected_full);
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(s.a) FROM lake_evol_full()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
	}

	SECTION("ValidateSnapshotValue and ValidateFilterExpression reject malformed TUPLE, VARIANT, ARRAY, and filter "
	        "constants") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("val_probe.parquet");
		Run(con, "COPY (SELECT 'abc'::VARCHAR AS s) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_val_probe", spec);

		auto make_raw_value = [](const LogicalType &type, const vector<Value> &children) {
			MemoryStream stream;
			BinarySerializer ser(stream, SerializationOptions {});
			ser.Begin();
			ser.WriteProperty(100, "type", type);
			ser.WriteProperty(101, "is_null", false);
			ser.WriteObject(102, "value", [&](Serializer &obj) { obj.WriteProperty(100, "children", children); });
			ser.End();
			stream.Rewind();
			BinaryDeserializer deser(stream);
			deser.Begin();
			auto val = Value::Deserialize(deser);
			deser.End();
			return val;
		};

		auto var_res = Run(con, "SELECT {'i8': 1::TINYINT, 'i16': 2::SMALLINT, 'i32': 3::INT, 'i64': 4::BIGINT, "
		                        "'i128': 5::HUGEINT, 's': 'hi', 't': true, 'f': false, 'd4': 1.25::DECIMAL(4,2), "
		                        "'d9': 1.25::DECIMAL(9,2), 'd18': 1.25::DECIMAL(18,2), 'd30': 1.25::DECIMAL(30,2), "
		                        "'n': NULL, 'arr': [1, 2], 'empty_arr': []::INT[]}::VARIANT");
		const auto valid_variant = var_res->Collection().GetValue(0, 0);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT s FROM lake_val_probe()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			scan.projection_ids.clear();

			auto expect_const_rejected = [&](const Value &bad_val) {
				FrozenSnapshotScan bad = frozen;
				bad.types = {bad_val.type()};
				bad.columns = {MultiFileColumnDefinition("s", bad_val.type())};
				bad.reader_bind.schema = bad.columns;
				bad.entries[0].constant_columns = {{0, bad_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};

			// Manually serialized non-NULL TUPLE(INTEGER, INTEGER) with empty children or wrong child type.
			const auto tuple_t = LogicalType::TUPLE({LogicalType::INTEGER, LogicalType::INTEGER});
			expect_const_rejected(make_raw_value(tuple_t, {}));
			{
				const auto bad_tuple_type = make_raw_value(tuple_t, {Value("bad"), Value::INTEGER(2)});
				FrozenSnapshotScan bad = frozen;
				bad.types = {tuple_t};
				bad.columns = {MultiFileColumnDefinition("s", tuple_t)};
				bad.reader_bind.schema = bad.columns;
				bad.entries[0].constant_columns = {{0, bad_tuple_type}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				// Also splice the bad TUPLE value onto the wire and verify DecodePlan rejects it.
				const auto valid_tuple = Value::TUPLE({Value::INTEGER(1), Value::INTEGER(2)});
				FrozenSnapshotScan good = frozen;
				good.types = {tuple_t};
				good.columns = {MultiFileColumnDefinition("s", tuple_t)};
				good.reader_bind.schema = good.columns;
				good.entries[0].constant_columns = {{0, valid_tuple}};
				scan.bind_data = MakeSnapshotBindData(good, part_list);
				string encoded = EncodePlan(*con.context, scan);

				MemoryStream valid_stream;
				BinarySerializer valid_ser(valid_stream, SerializationOptions {});
				valid_ser.Begin();
				valid_tuple.Serialize(valid_ser);
				valid_ser.End();
				const string valid_bytes(reinterpret_cast<const char *>(valid_stream.GetData()),
				                         valid_stream.GetPosition());

				MemoryStream bad_stream;
				BinarySerializer bad_ser(bad_stream, SerializationOptions {});
				bad_ser.Begin();
				bad_ser.WriteProperty(100, "type", tuple_t);
				bad_ser.WriteProperty(101, "is_null", false);
				bad_ser.WriteObject(102, "value", [&](Serializer &obj) {
					obj.WriteProperty(100, "children", vector<Value> {Value("bad"), Value::INTEGER(2)});
				});
				bad_ser.End();
				const string bad_bytes(reinterpret_cast<const char *>(bad_stream.GetData()), bad_stream.GetPosition());

				const auto pos = encoded.find(valid_bytes);
				REQUIRE(pos != string::npos);
				encoded.replace(pos, valid_bytes.size(), bad_bytes);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}

			// Malformed UNION value (wrong child count and out-of-bounds tag) checked directly by
			// ValidateDecodedSnapshotScan.
			{
				const auto union_t = LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}});
				for (const auto &bad_union : vector<Value> {
				         Value::STRUCT(union_t, {}),
				         Value::STRUCT(union_t, {Value::UTINYINT(5), Value::INTEGER(1), Value(LogicalType::VARCHAR)}),
				     }) {
					FrozenSnapshotScan bad = frozen;
					bad.types = {union_t};
					bad.columns = {MultiFileColumnDefinition("s", union_t)};
					bad.reader_bind.schema = bad.columns;
					bad.entries[0].constant_columns = {{0, bad_union}};
					auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
					scan.bind_data = MakeSnapshotBindData(bad, part_list);
					scan.column_ids = {ColumnIndex(0)};
					scan.table_filters.reset();
					REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				}
			}

			// Malformed VARIANT: wrong child count, null internal field, and corrupted internal metadata/payloads.
			expect_const_rejected(make_raw_value(LogicalType::VARIANT(), {}));
			expect_const_rejected(
			    make_raw_value(LogicalType::VARIANT(),
			                   {Value(LogicalType::LIST(LogicalType::VARCHAR)),
			                    Value(LogicalType::LIST(LogicalType::STRUCT(
			                        {{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}}))),
			                    Value(LogicalType::LIST(LogicalType::STRUCT(
			                        {{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}}))),
			                    Value(LogicalType::BLOB)}));

			const auto children_elem_t =
			    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
			const auto values_elem_t =
			    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
			auto make_variant = [&](vector<Value> keys, vector<Value> children, vector<Value> values, string blob) {
				return Value::VARIANT({Value::LIST(LogicalType::VARCHAR, std::move(keys)),
				                       Value::LIST(children_elem_t, std::move(children)),
				                       Value::LIST(values_elem_t, std::move(values)),
				                       Value::BLOB(const_data_ptr_cast(blob.data()), blob.size())});
			};
			auto v_entry = [](uint8_t type_id, uint32_t offset) {
				return Value::STRUCT({{"type_id", Value::UTINYINT(type_id)}, {"byte_offset", Value::UINTEGER(offset)}});
			};
			auto c_entry = [](Value key_idx, uint32_t val_idx) {
				return Value::STRUCT({{"keys_index", std::move(key_idx)}, {"values_index", Value::UINTEGER(val_idx)}});
			};
			const auto vt_null = static_cast<uint8_t>(VariantLogicalType::VARIANT_NULL);
			const auto vt_int32 = static_cast<uint8_t>(VariantLogicalType::INT32);
			const auto vt_dec = static_cast<uint8_t>(VariantLogicalType::DECIMAL);
			const auto vt_str = static_cast<uint8_t>(VariantLogicalType::VARCHAR);
			const auto vt_obj = static_cast<uint8_t>(VariantLogicalType::OBJECT);
			const auto vt_arr = static_cast<uint8_t>(VariantLogicalType::ARRAY);
			const auto vt_oob = static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE);

			// Out-of-bounds byte_offset and fixed payload exceeding blob bounds.
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_int32, 999)}, ""));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_int32, 0)}, "ab"));
			// Empty values list, NULL key, NULL child, NULL value entry, NULL value metadata, OOB keys_index /
			// values_index, invalid type_id, root VARIANT_NULL.
			expect_const_rejected(make_variant({}, {}, {}, ""));
			expect_const_rejected(make_variant({Value(LogicalType::VARCHAR)}, {}, {v_entry(1, 0)}, ""));
			expect_const_rejected(make_variant({}, {Value(children_elem_t)}, {v_entry(1, 0)}, ""));
			expect_const_rejected(make_variant({}, {c_entry(Value::UINTEGER(0), 0)}, {v_entry(1, 0)}, ""));
			expect_const_rejected(make_variant({}, {c_entry(Value(LogicalType::UINTEGER), 9)}, {v_entry(1, 0)}, ""));
			expect_const_rejected(make_variant({}, {}, {Value(values_elem_t)}, ""));
			expect_const_rejected(make_variant(
			    {}, {},
			    {Value::STRUCT({{"type_id", Value(LogicalType::UTINYINT)}, {"byte_offset", Value::UINTEGER(0)}})}, ""));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_oob, 0)}, ""));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_null, 0)}, ""));
			// Truncated/overflowing varint & malformed DECIMAL width/scale/payload.
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_str, 0)}, string("\x80\x80\x80\x80\x80", 5)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_str, 0)},
			                                   string("\x05"
			                                          "ab",
			                                          3)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x00\x00", 2)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_dec, 0)},
			                                   string("\x04\x02"
			                                          "x",
			                                          3)));
			// Nested OBJECT/ARRAY errors: truncated length, OOB children range, key validity mismatch, cycle.
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_arr, 0)}, ""));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_arr, 0)}, string("\x01\x00", 2)));
			expect_const_rejected(make_variant({Value("k")}, {c_entry(Value::UINTEGER(0), 1)},
			                                   {v_entry(vt_arr, 0), v_entry(1, 0)}, string("\x01\x00", 2)));
			expect_const_rejected(make_variant({}, {c_entry(Value(LogicalType::UINTEGER), 1)},
			                                   {v_entry(vt_obj, 0), v_entry(1, 0)}, string("\x01\x00", 2)));
			expect_const_rejected(make_variant({}, {c_entry(Value(LogicalType::UINTEGER), 0)}, {v_entry(vt_arr, 0)},
			                                   string("\x01\x00", 2)));

			// Positive control: genuine DuckDB VARIANT values covering OBJECT, ARRAY, VARCHAR, DECIMAL, INT, BOOL,
			// TINYINT, SMALLINT, BIGINT, HUGEINT, DOUBLE, and nested TUPLE/UNION/ARRAY/LIST/MAP decode cleanly.
			{
				const auto saved_returned_types = scan.returned_types;
				for (const auto &good_val : vector<Value> {
				         valid_variant,
				         Value::TUPLE({Value::INTEGER(1), Value::INTEGER(2)}),
				         Value::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}, 0, Value::INTEGER(9)),
				         Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(7), Value::INTEGER(8)}),
				         Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1)}),
				         Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER, {Value("k")}, {Value::INTEGER(1)}),
				     }) {
					FrozenSnapshotScan ok = frozen;
					ok.types = {good_val.type()};
					ok.columns = {MultiFileColumnDefinition("s", good_val.type())};
					ok.reader_bind.schema = ok.columns;
					ok.entries[0].constant_columns = {{0, good_val}};
					auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
					scan.returned_types = ok.types;
					scan.bind_data = MakeSnapshotBindData(ok, part_list);
					scan.column_ids = {ColumnIndex(0)};
					scan.table_filters.reset();
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
				scan.returned_types = saved_returned_types;
			}

			// Table filter containing CAST(BoundConstantExpression(Value::TYPE(ENUM)) AS VARCHAR) = #0.
			{
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters = make_uniq<TableFilterSet>();
				const LogicalType bare_enum(LogicalTypeId::ENUM);
				auto bad_const = make_uniq<BoundConstantExpression>(Value::TYPE(bare_enum));
				auto cast_expr =
				    BoundCastExpression::AddCastToType(*con.context, std::move(bad_const), LogicalType::VARCHAR);
				auto ref_expr = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0);
				auto cmp = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(cast_expr),
				                                             std::move(ref_expr));
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(cmp)));

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				scan.table_filters.reset();
			}

			// Malformed ARRAY with wrong child count serialized on the wire.
			{
				const auto arr_t = LogicalType::ARRAY(LogicalType::INTEGER, 2);
				const auto valid_arr = Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(7), Value::INTEGER(8)});
				FrozenSnapshotScan arr_scan = frozen;
				arr_scan.types = {arr_t};
				arr_scan.columns = {MultiFileColumnDefinition("s", arr_t)};
				arr_scan.reader_bind.schema = arr_scan.columns;
				arr_scan.entries[0].constant_columns = {{0, valid_arr}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {arr_scan.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(arr_scan, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();

				string encoded = EncodePlan(*con.context, scan);

				MemoryStream valid_stream;
				BinarySerializer valid_ser(valid_stream, SerializationOptions {});
				valid_ser.Begin();
				valid_arr.Serialize(valid_ser);
				valid_ser.End();
				const string valid_bytes(reinterpret_cast<const char *>(valid_stream.GetData()),
				                         valid_stream.GetPosition());

				MemoryStream bad_stream;
				BinarySerializer bad_ser(bad_stream, SerializationOptions {});
				bad_ser.Begin();
				bad_ser.WriteProperty(100, "type", arr_t);
				bad_ser.WriteProperty(101, "is_null", false);
				bad_ser.WriteObject(102, "value", [&](Serializer &obj) {
					obj.WriteProperty(100, "children", vector<Value> {Value::INTEGER(7)});
				});
				bad_ser.End();
				const string bad_bytes(reinterpret_cast<const char *>(bad_stream.GetData()), bad_stream.GetPosition());

				const auto pos = encoded.find(valid_bytes);
				REQUIRE(pos != string::npos);
				encoded.replace(pos, valid_bytes.size(), bad_bytes);

				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		});
	}

	SECTION("Coordinator-only plain function pointer in default_expression reports EXECUTION_PROFILE_MISMATCH") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("plain_udf_0.parquet");
		const auto pq1 = dir.Path("plain_udf_1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 5)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(5, 10)) TO '" + pq1 + "' (FORMAT parquet)");

		struct PlainCoordUdf {
			static void Exec(DataChunk &args, ExpressionState &, Vector &result) {
				UnaryExecutor::Execute<int32_t, int32_t>(args.data[0], result, args.size(),
				                                         [](int32_t v) { return v + 41; });
			}
		};
		CreateScalarFunctionInfo fn_info(
		    ScalarFunction("coord_plain_udf", {LogicalType::INTEGER}, LogicalType::INTEGER, PlainCoordUdf::Exec));
		con.context->RegisterFunction(fn_info);

		auto exprs = Parser(*con.context).ParseExpressionList("coord_plain_udf(1)");
		REQUIRE(exprs.size() == 1);
		MultiFileColumnDefinition col_val("val", LogicalType::INTEGER);
		col_val.default_expression = std::move(exprs[0]);

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_coord_plain_udf", spec);

		const auto err = cluster.FailDistributed("SELECT min(val) FROM lake_coord_plain_udf()");
		REQUIRE_THAT(err, Catch::Matchers::Contains("EXECUTION_PROFILE_MISMATCH"));
		REQUIRE_THAT(err, Catch::Matchers::Contains("MISSING_ON_WORKER"));
	}

	SECTION("WorkerQuery preserves COPY files once EXCHANGE_END is written even when later frames stay unsent") {
		auto &alloc = Allocator::DefaultAllocator();
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		struct FloodLatch {
			static std::mutex &Lock() {
				static std::mutex m;
				return m;
			}
			static std::promise<void> *&Target() {
				static std::promise<void> *p = nullptr;
				return p;
			}
			static void Signal(DataChunk &args, ExpressionState &, Vector &result) {
				{
					std::lock_guard<std::mutex> guard(Lock());
					if (auto *p = Target()) {
						Target() = nullptr;
						p->set_value();
					}
				}
				result.Reference(args.data[0]);
			}
		};
		std::promise<void> flood_done_promise;
		auto flood_done_future = flood_done_promise.get_future();
		struct FloodLatchScope {
			explicit FloodLatchScope(std::promise<void> *p) {
				std::lock_guard<std::mutex> guard(FloodLatch::Lock());
				FloodLatch::Target() = p;
			}
			~FloodLatchScope() {
				std::lock_guard<std::mutex> guard(FloodLatch::Lock());
				FloodLatch::Target() = nullptr;
			}
		} latch_scope(&flood_done_promise);
		{
			CreateScalarFunctionInfo signal_info(ScalarFunction("test_signal_flood_enqueued", {LogicalType::BIGINT},
			                                                    LogicalType::BIGINT, FloodLatch::Signal));
			worker_con.context->RegisterFunction(signal_info);
		}

		const auto small_pq = dir.Path("seq_small.parquet");
		const auto flood_pq = dir.Path("seq_flood.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + small_pq + "' (FORMAT parquet)");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id, repeat('z', 2000) || '_' || range AS pad FROM range(6000)) "
		                "TO '" +
		                    flood_pq + "' (FORMAT parquet)");
		const auto target_ok = dir.Path("seq_preserved_copy");
		std::filesystem::create_directories(target_ok);

		string copy_plan;
		string flood_plan;
		string latch_plan;
		vector<LogicalType> copy_types;
		vector<LogicalType> flood_types;
		vector<LogicalType> latch_types;
		Exchange ex1;
		worker_con.context->RunFunctionInTransaction([&]() {
			auto build = [&](const string &sql, vector<LogicalType> &types_out, string &plan_out) {
				Parser parser(*worker_con.context);
				parser.ParseQuery(sql);
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				types_out = phys->Root().types;
				plan_out = EncodePlan(*worker_con.context, phys->Root());
			};
			build("COPY (FROM read_parquet('" + small_pq + "')) TO '" + target_ok +
			          "' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS, OVERWRITE_OR_IGNORE)",
			      copy_types, copy_plan);
			// Stage 1 produces ~12 MB of EXCHANGE_ROWS onto the Coordinator Link (consumer 0) and a local copy
			// (consumer 1); once Coordinator stops reading after COPY's EXCHANGE_END, Stage 1 saturates the TCP buffer
			// and leaves megabytes unsent in Link::outbox before signalling Stage 2's latch.
			build("FROM read_parquet('" + flood_pq + "')", flood_types, flood_plan);
			ex1.id = 1;
			ex1.kind = ExchangeKind::BROADCAST;
			ex1.producers = {0};
			ex1.consumers = {1, 0};
			ex1.types = flood_types;
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("SELECT test_signal_flood_enqueued(count(*)) FROM range(1)");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				auto &agg = phys->Root().children[0].get();
				agg.children[0] = CreateExchangeSource(*phys, ex1, 1);
				latch_types = phys->Root().types;
				latch_plan = EncodePlan(*worker_con.context, phys->Root());
			}
		});

		StartQueryMessage start;
		start.query_id = "seq_preserved_after_end_q";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 64ULL * 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so Stage 1's repetitive ~12 MB flood strings saturate the Coordinator TCP buffer.
		start.exchange_compression = false;
		start.tasks.push_back(StageTask {0, copy_plan});
		start.tasks.push_back(StageTask {1, flood_plan});
		start.tasks.push_back(StageTask {2, latch_plan});
		Exchange ex0;
		ex0.id = 0;
		ex0.kind = ExchangeKind::GATHER;
		ex0.producers = {0};
		ex0.consumers = {1};
		ex0.types = copy_types;
		start.exchanges.push_back(std::move(ex0));
		start.exchanges.push_back(std::move(ex1));
		Exchange ex2;
		ex2.id = 2;
		ex2.kind = ExchangeKind::GATHER;
		ex2.producers = {0};
		ex2.consumers = {1};
		ex2.types = latch_types;
		start.exchanges.push_back(std::move(ex2));

		{
			auto stream = TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings());
			const auto start_buf = EncodeMessage(start);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), start_buf->GetData(),
			                   start_buf->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
			Frame frame;
			bool got_ready = false;
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(frame.type) == MessageType::QUERY_READY) {
					got_ready = true;
					break;
				}
			}
			REQUIRE(got_ready);
			stream->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
			bool got_copy_end = false;
			while (stream->ReadFrame(alloc, frame, Link::DEFAULT_TIMEOUT_MS)) {
				const auto mtype = static_cast<MessageType>(frame.type);
				REQUIRE(mtype != MessageType::QUERY_FAILED);
				if (mtype == MessageType::EXCHANGE_END && frame.payload.GetSize() >= sizeof(uint32_t)) {
					uint32_t ex_id = 0;
					memcpy(&ex_id, frame.payload.get(), sizeof(uint32_t));
					if (ex_id == 0) {
						got_copy_end = true;
						// Stop reading immediately (without reading STAGE_FINISHED or STOP_QUERY) and wait for Stage 1
						// to saturate Link::outbox with later non-COPY frames before disconnecting abruptly.
						break;
					}
				}
			}
			REQUIRE(got_copy_end);
			flood_done_future.get();
		}

		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		REQUIRE_FALSE(SortedFilesUnder(target_ok).empty());
	}
}

TEST_CASE("SnapshotScan VARIANT/MAP/lambda filter validation, bind-expression UDFs, and per-link EXCHANGE_END delivery "
          "(DSK-SOURCE-018, DSK-WRITE-021)",
          "[lakehouse]") {
	auto make_raw_value = [](const LogicalType &type, const vector<Value> &children) {
		MemoryStream stream;
		BinarySerializer ser(stream, SerializationOptions {});
		ser.Begin();
		ser.WriteProperty(100, "type", type);
		ser.WriteProperty(101, "is_null", false);
		ser.WriteObject(102, "value", [&](Serializer &obj) { obj.WriteProperty(100, "children", children); });
		ser.End();
		stream.Rewind();
		BinaryDeserializer deser(stream);
		deser.Begin();
		auto val = Value::Deserialize(deser);
		deser.End();
		return val;
	};
	auto encode_varint = [](uint32_t v) {
		string out;
		while (v >= 0x80u) {
			out.push_back(static_cast<char>((v & 0x7Fu) | 0x80u));
			v >>= 7;
		}
		out.push_back(static_cast<char>(v));
		return out;
	};
	const auto children_elem_t =
	    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
	const auto values_elem_t =
	    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
	auto make_variant = [&](vector<Value> keys, vector<Value> children, vector<Value> values, string blob) {
		return Value::VARIANT({Value::LIST(LogicalType::VARCHAR, std::move(keys)),
		                       Value::LIST(children_elem_t, std::move(children)),
		                       Value::LIST(values_elem_t, std::move(values)),
		                       Value::BLOB(const_data_ptr_cast(blob.data()), blob.size())});
	};
	auto v_entry = [](uint8_t type_id, uint32_t offset) {
		return Value::STRUCT({{"type_id", Value::UTINYINT(type_id)}, {"byte_offset", Value::UINTEGER(offset)}});
	};
	auto c_entry = [](Value key_idx, uint32_t val_idx) {
		return Value::STRUCT({{"keys_index", std::move(key_idx)}, {"values_index", Value::UINTEGER(val_idx)}});
	};

	SECTION("ValidateVariantValue rejects narrowed DECIMAL width/scale and non-tree DAG graphs") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("var_dag_probe.parquet");
		Run(con, "COPY (SELECT 'x'::VARCHAR AS s) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_var_dag_probe", spec);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT s FROM lake_var_dag_probe()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			scan.projection_ids.clear();

			auto expect_const_rejected = [&](const Value &bad_val) {
				FrozenSnapshotScan bad = frozen;
				bad.types = {bad_val.type()};
				bad.columns = {MultiFileColumnDefinition("s", bad_val.type())};
				bad.reader_bind.schema = bad.columns;
				bad.entries[0].constant_columns = {{0, bad_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};

			const auto vt_dec = static_cast<uint8_t>(VariantLogicalType::DECIMAL);
			const auto vt_arr = static_cast<uint8_t>(VariantLogicalType::ARRAY);
			const auto vt_true = static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE);

			// VARIANT(DECIMAL) width/scale exceeding uint8_t bounds must not wrap through uint32_t -> uint8_t.
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x81\x02\x00", 3) + string(16, '\0')));
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x0a\x80\x02", 3) + string(8, '\0')));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x27\x00", 2) + string(16, '\0')));

			// Diamond DAG: values[i] = ARRAY[i+1, i+1] (0 <= i < 60), values[60] = BOOL_TRUE (2^60 expansion).
			{
				constexpr uint32_t levels = 60;
				vector<Value> children;
				vector<Value> values;
				string blob;
				for (uint32_t i = 0; i < levels; i++) {
					const auto off = static_cast<uint32_t>(blob.size());
					const auto child_start = static_cast<uint32_t>(children.size());
					blob += encode_varint(2);
					blob += encode_varint(child_start);
					children.push_back(c_entry(Value(LogicalType::UINTEGER), i + 1));
					children.push_back(c_entry(Value(LogicalType::UINTEGER), i + 1));
					values.push_back(v_entry(vt_arr, off));
				}
				values.push_back(v_entry(vt_true, 0));
				expect_const_rejected(make_variant({}, std::move(children), std::move(values), std::move(blob)));
			}

			// Reverse-ordered deep DAG: values[0] = ARRAY[70..1], values[i] = ARRAY[i+1] (1 <= i <= 69),
			// values[70] = BOOL_TRUE. Defeats memoized 3-color DFS depth checks while reaching depth 70.
			{
				constexpr uint32_t chain_len = 70;
				vector<Value> children;
				vector<Value> values;
				string blob;
				const auto root_off = static_cast<uint32_t>(blob.size());
				blob += encode_varint(chain_len);
				blob += encode_varint(0);
				for (uint32_t k = 0; k < chain_len; k++) {
					children.push_back(c_entry(Value(LogicalType::UINTEGER), chain_len - k));
				}
				values.push_back(v_entry(vt_arr, root_off));
				for (uint32_t i = 1; i < chain_len; i++) {
					const auto off = static_cast<uint32_t>(blob.size());
					const auto child_start = static_cast<uint32_t>(children.size());
					blob += encode_varint(1);
					blob += encode_varint(child_start);
					children.push_back(c_entry(Value(LogicalType::UINTEGER), i + 1));
					values.push_back(v_entry(vt_arr, off));
				}
				values.push_back(v_entry(vt_true, 0));
				expect_const_rejected(make_variant({}, std::move(children), std::move(values), std::move(blob)));
			}

			// Pure tree exceeding maximum nesting depth (chain of length 66).
			{
				constexpr uint32_t chain_len = 66;
				vector<Value> children;
				vector<Value> values;
				string blob;
				for (uint32_t i = 0; i < chain_len; i++) {
					const auto off = static_cast<uint32_t>(blob.size());
					const auto child_start = static_cast<uint32_t>(children.size());
					blob += encode_varint(1);
					blob += encode_varint(child_start);
					children.push_back(c_entry(Value(LogicalType::UINTEGER), i + 1));
					values.push_back(v_entry(vt_arr, off));
				}
				values.push_back(v_entry(vt_true, 0));
				expect_const_rejected(make_variant({}, std::move(children), std::move(values), std::move(blob)));
			}
		});
	}

	SECTION("ValidateFilterExpression supports valid lambda filters and rejects forged lambda payloads") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("lambda_list_0.parquet");
		const auto pq1 = dir.Path("lambda_list_1.parquet");
		Run(con,
		    "COPY (SELECT * FROM (VALUES ([1, 2]::INT[]), ([3, 4]::INT[]), ([]::INT[]), (NULL::INT[])) t(l)) TO '" +
		        pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT * FROM (VALUES ([5, 1, 6]::INT[]), ([0, 2]::INT[]), ([10]::INT[])) t(l)) TO '" + pq1 +
		             "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER))};
		RegisterLakehouseTable(cluster.Instance(0), "lake_list", spec);

		// Valid SQL lambda filters (both uncaptured and capturing outer column) distribute cleanly under 'force'.
		for (const auto &sql : vector<string> {
		         "SELECT count(*) FROM lake_list() WHERE len(list_filter(l, lambda x: x > 2)) > 0",
		         "SELECT count(*) FROM lake_list() WHERE len(list_filter(l, lambda x: x > len(l))) > 0",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
		}

		// Wire-bypass probes: malformed constants/types/null bodies inside BoundLambdaExpression and
		// ListLambdaBindData must be rejected by DecodePlan.
		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			const auto make_bad_bool_expr = [&]() {
				const LogicalType bare_enum(LogicalTypeId::ENUM);
				auto bad_const = make_uniq<BoundConstantExpression>(Value::TYPE(bare_enum));
				auto cast_expr =
				    BoundCastExpression::AddCastToType(*con.context, std::move(bad_const), LogicalType::VARCHAR);
				auto str_const = make_uniq<BoundConstantExpression>(Value("x"));
				return BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(cast_expr),
				                                         std::move(str_const));
			};
			auto build_lambda_scan = [&](unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT l FROM lake_list() WHERE len(list_filter(l, lambda x: x > 2)) > 0");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto optimized = optimizer.Optimize(std::move(planner.plan));
				phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
				std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
				    [&](PhysicalOperator &op) -> PhysicalTableScan * {
					if (op.type == PhysicalOperatorType::TABLE_SCAN) {
						return &op.Cast<PhysicalTableScan>();
					}
					for (auto &child : op.children) {
						if (auto *found = find_scan(child.get())) {
							return found;
						}
					}
					return nullptr;
				};
				auto *scan = find_scan(phys_out->Root());
				REQUIRE(scan != nullptr);
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
				scan->function = frozen.function;
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan->bind_data = MakeSnapshotBindData(frozen, part_list);
				REQUIRE(scan->table_filters != nullptr);
				return *scan;
			};
			auto find_list_filter = [](PhysicalTableScan &scan) -> BoundFunctionExpression * {
				BoundFunctionExpression *found = nullptr;
				for (auto &entry : *scan.table_filters) {
					auto &ef = entry.Filter().Cast<ExpressionFilter>();
					ExpressionIterator::EnumerateExpression(ef.expr, [&](Expression &node) {
						if (!found && node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
							auto &fn = node.Cast<BoundFunctionExpression>();
							if (fn.Function().HasBindLambdaCallback() && fn.BindInfo()) {
								found = &fn;
							}
						}
					});
				}
				return found;
			};

			// (a) Both BoundLambdaExpression::lambda_expr and ListLambdaBindData::lambda_expr contain bad TYPE(ENUM).
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				auto &lambda = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda.LambdaExprMutable() = make_bad_bool_expr();
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr = make_bad_bool_expr();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (b) Only ListLambdaBindData::lambda_expr contains bad TYPE(ENUM) while BoundLambdaExpression is benign.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr = make_bad_bool_expr();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (c) Only BoundLambdaExpression::lambda_expr contains bad TYPE(ENUM) while ListLambdaBindData is benign.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				auto &lambda = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda.LambdaExprMutable() = make_bad_bool_expr();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (d) BoundLambdaExpression with null lambda_expr.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				auto &lambda = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda.LambdaExprMutable().reset();
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			// (e) BoundLambdaExpression with non-LAMBDA return type.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				auto &lambda = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda.SetReturnType(LogicalType::INTEGER);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (f) BoundLambdaExpression with null capture or out-of-bounds capture ref.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				auto &lambda = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda.CapturesMutable().push_back(nullptr);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_lambda_scan(phys);
				auto *fn = find_list_filter(scan);
				REQUIRE(fn != nullptr);
				auto &lambda = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda.CapturesMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 99));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		});
	}

	SECTION("ValidateVariantValue and ValidateSnapshotValue enforce VARIANT domain invariants and MAP non-null keys") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("domain_probe.parquet");
		Run(con, "COPY (SELECT 'x'::VARCHAR AS s) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_domain_probe", spec);

		auto good_var_res =
		    Run(con, "SELECT {'bit': '1010'::BIT, 'bit0': '10101010'::BIT, 'bn0': 0::BIGNUM, "
		             "'bn_pos': 123456789012345678901234567890::BIGNUM, "
		             "'bn_neg': (-123456789012345678901234567890)::BIGNUM, 'bn_m1': (-1)::BIGNUM, "
		             "'t': TIME '12:34:56.789', 'tns': TIME_NS '12:34:56.123456789', "
		             "'ttz': TIMETZ '12:34:56+02:00', 'd4': (-99.99)::DECIMAL(4,2), 'd9': 1234567.89::DECIMAL(9,2), "
		             "'d18': 1234567890123456.78::DECIMAL(18,2), 'd30': 12345678901234567890.12::DECIMAL(30,2), "
		             "'s': 'valid utf-8'}::VARIANT");
		const auto valid_domain_variant = good_var_res->Collection().GetValue(0, 0);

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT s FROM lake_domain_probe()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			scan.projection_ids.clear();

			auto expect_const_rejected = [&](const Value &bad_val) {
				FrozenSnapshotScan bad = frozen;
				bad.types = {bad_val.type()};
				bad.columns = {MultiFileColumnDefinition("s", bad_val.type())};
				bad.reader_bind.schema = bad.columns;
				bad.entries[0].constant_columns = {{0, bad_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.returned_types = bad.types;
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};
			auto expect_const_accepted = [&](const Value &good_val) {
				FrozenSnapshotScan ok = frozen;
				ok.types = {good_val.type()};
				ok.columns = {MultiFileColumnDefinition("s", good_val.type())};
				ok.reader_bind.schema = ok.columns;
				ok.entries[0].constant_columns = {{0, good_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
				scan.returned_types = ok.types;
				scan.bind_data = MakeSnapshotBindData(ok, part_list);
				scan.column_ids = {ColumnIndex(0)};
				scan.table_filters.reset();

				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			};
			auto pack_bytes = [](const auto &pod) {
				string s(sizeof(pod), '\0');
				memcpy(&s[0], &pod, sizeof(pod));
				return s;
			};

			const auto vt_bit = static_cast<uint8_t>(VariantLogicalType::BITSTRING);
			const auto vt_bn = static_cast<uint8_t>(VariantLogicalType::BIGNUM);
			const auto vt_str = static_cast<uint8_t>(VariantLogicalType::VARCHAR);
			const auto vt_time = static_cast<uint8_t>(VariantLogicalType::TIME_MICROS);
			const auto vt_time_ns = static_cast<uint8_t>(VariantLogicalType::TIME_NANOS);
			const auto vt_time_tz = static_cast<uint8_t>(VariantLogicalType::TIME_MICROS_TZ);
			const auto vt_dec = static_cast<uint8_t>(VariantLogicalType::DECIMAL);

			// Malformed VARIANT(BITSTRING): len=0, len=1, padding=9, padding=3 with unset high padding bits.
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bit, 0)}, string("\x00", 1)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bit, 0)}, string("\x01\x00", 2)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bit, 0)}, string("\x02\x09\xFF", 3)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bit, 0)}, string("\x02\x03\x00", 3)));

			// Malformed VARIANT(BIGNUM): len=2, mismatched positive/negative headers, -0, redundant top byte.
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bn, 0)}, string("\x02\x80\x01", 3)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bn, 0)}, string("\x04\x80\x00\x02\x01", 5)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bn, 0)}, string("\x04\x7F\xFF\xFD\xFE", 5)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bn, 0)}, string("\x04\x7F\xFF\xFE\xFF", 5)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bn, 0)}, string("\x05\x80\x00\x02\x00\x01", 6)));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_bn, 0)}, string("\x05\x7F\xFF\xFD\xFF\xFE", 6)));

			// Invalid UTF-8 in VARIANT(VARCHAR).
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_str, 0)}, string("\x02\xFF\xFE", 3)));

			// Out-of-range VARIANT(TIME_MICROS / TIME_NANOS / TIME_MICROS_TZ).
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_time, 0)}, pack_bytes(dtime_t(-1))));
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_time, 0)}, pack_bytes(dtime_t(Interval::MICROS_PER_DAY + 1))));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_time_ns, 0)}, pack_bytes(dtime_ns_t(-1))));
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_time_ns, 0)}, pack_bytes(dtime_ns_t(Interval::NANOS_PER_DAY + 1))));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_time_tz, 0)},
			                                   pack_bytes(dtime_tz_t(dtime_t(Interval::MICROS_PER_DAY + 1), 0))));
			{
				const uint64_t bad_offset_bits =
				    dtime_tz_t::encode_micros(uint64_t(0)) |
				    static_cast<uint64_t>(dtime_tz_t::MAX_OFFSET - (dtime_tz_t::MIN_OFFSET - 1));
				expect_const_rejected(
				    make_variant({}, {}, {v_entry(vt_time_tz, 0)}, pack_bytes(dtime_tz_t(bad_offset_bits))));
			}

			// Out-of-range VARIANT(DECIMAL) magnitudes across all 4 physical widths.
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x02\x00", 2) + pack_bytes(int16_t(100))));
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x02\x00", 2) + pack_bytes(int16_t(-100))));
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x05\x00", 2) + pack_bytes(int32_t(100000))));
			expect_const_rejected(
			    make_variant({}, {}, {v_entry(vt_dec, 0)}, string("\x0a\x00", 2) + pack_bytes(int64_t(10000000000LL))));
			expect_const_rejected(make_variant({}, {}, {v_entry(vt_dec, 0)},
			                                   string("\x14\x00", 2) + pack_bytes(Hugeint::POWERS_OF_TEN[20])));

			// Malformed MAP values: NULL entry and NULL key (both pass DuckDB Value::Deserialize and must be caught
			// by ValidateSnapshotValue).
			const auto map_t = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER);
			const auto entry_t = ListType::GetChildType(map_t);
			expect_const_rejected(make_raw_value(map_t, {Value(entry_t)}));
			expect_const_rejected(make_raw_value(
			    map_t, {Value::STRUCT({{"key", Value(LogicalType::VARCHAR)}, {"value", Value::INTEGER(1)}})}));

			// Positive controls: valid VARIANT domain values and valid MAP values (including NULL map value).
			expect_const_accepted(valid_domain_variant);
			expect_const_accepted(Value(map_t));
			expect_const_accepted(
			    Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER, {Value("k")}, {Value::INTEGER(7)}));
			expect_const_accepted(
			    Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER, {Value("k")}, {Value(LogicalType::INTEGER)}));
		});
	}

	SECTION("Coordinator-only bind_expression UDF with extra info falls back cleanly to Coordinator") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("bind_expr_extra_0.parquet");
		const auto pq1 = dir.Path("bind_expr_extra_1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 5)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(5, 10)) TO '" + pq1 + "' (FORMAT parquet)");

		struct BindExprExtraInfo : public ScalarFunctionInfo {};
		ScalarFunction bind_expr_fn("coord_bind_expr_extra", {LogicalType::INTEGER}, LogicalType::INTEGER, nullptr);
		bind_expr_fn.SetBindExpressionCallback([](FunctionBindExpressionInput &) -> unique_ptr<Expression> {
			return make_uniq<BoundConstantExpression>(Value::INTEGER(42));
		});
		bind_expr_fn.SetExtraFunctionInfo<BindExprExtraInfo>();
		CreateScalarFunctionInfo fn_info(std::move(bind_expr_fn));
		con.context->RegisterFunction(fn_info);

		auto exprs = Parser(*con.context).ParseExpressionList("coord_bind_expr_extra(1)");
		REQUIRE(exprs.size() == 1);
		MultiFileColumnDefinition col_val("val", LogicalType::INTEGER);
		col_val.default_expression = std::move(exprs[0]);

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_bind_expr_extra", spec);

		REQUIRE_THAT(cluster.FailDistributed("SELECT min(val) FROM lake_bind_expr_extra()"),
		             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(GetText(con, "SELECT min(val) FROM lake_bind_expr_extra()") == "42");
	}

	SECTION("ExchangeOutput tracks EXCHANGE_END delivery sequence per remote Link") {
		auto &alloc = Allocator::DefaultAllocator();
		auto peer_link = make_shared_ptr<Link>(alloc);
		auto coord_link = make_shared_ptr<Link>(alloc);

		// Advance peer_link sequence to 10 so its EXCHANGE_END receives seq = 11 while coord_link receives seq = 1.
		for (idx_t i = 0; i < 10; i++) {
			REQUIRE(peer_link->Send(MessageType::EXCHANGE_CREDIT) == i + 1);
		}

		vector<ExchangeOutput::Consumer> consumers;
		ExchangeOutput::Consumer c_peer;
		c_peer.link = peer_link;
		consumers.push_back(std::move(c_peer));
		ExchangeOutput::Consumer c_coord;
		c_coord.link = coord_link;
		consumers.push_back(std::move(c_coord));

		ExchangeOutput output(7, std::move(consumers), 1024 * 1024, alloc);
		REQUIRE_FALSE(output.HasWrittenEndTo(*coord_link));
		REQUIRE_FALSE(output.HasWrittenEndTo(*peer_link));
		output.Finish();
		REQUIRE(output.HasFinished());

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
		auto server = listener.Accept();
		REQUIRE(server != nullptr);

		std::thread runner([&]() {
			try {
				coord_link->Run(std::move(client), [](MessageType, AllocatedData) {});
			} catch (const std::exception &) {
			}
		});
		Frame received;
		REQUIRE(server->ReadFrame(alloc, received, Link::DEFAULT_TIMEOUT_MS));
		REQUIRE(static_cast<MessageType>(received.type) == MessageType::EXCHANGE_END);
		coord_link->Flush();
		coord_link->CloseAndWait();
		server->Close();
		runner.join();

		// coord_link wrote its own EXCHANGE_END (seq = 1) while peer_link (seq = 11) remains unflushed.
		REQUIRE(output.HasWrittenEndTo(*coord_link));
		REQUIRE_FALSE(output.HasWrittenEndTo(*peer_link));
		Link unrelated_link(alloc);
		REQUIRE(output.HasWrittenEndTo(unrelated_link));
	}
}

TEST_CASE("SnapshotScan rejects catalog-altering and mixed bind_expression UDFs, forged lambda refs/bind info, and "
          "malformed standalone BIGNUM (DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening]") {
	SECTION("Catalog-altering and mixed-overload bind_expression UDFs fall back cleanly while built-in date functions "
	        "distribute") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("bind_expr_cat_0.parquet");
		const auto pq1 = dir.Path("bind_expr_cat_1.parquet");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(0, 5)) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT range::BIGINT AS id FROM range(5, 10)) TO '" + pq1 + "' (FORMAT parquet)");

		struct BindExprExtraInfo : public ScalarFunctionInfo {};
		struct PlainVarcharOp {
			static void Exec(DataChunk &args, ExpressionState &, Vector &result) {
				result.Reference(args.data[0]);
			}
		};

		// 1. A bind_expression callback that alters the ScalarFunctionCatalogEntry in SystemCatalog during binding
		// (destroying the old entry via GetSystemTransaction) must not cause UAF and must fall back cleanly.
		static std::atomic<int> alter_step {0};
		alter_step.store(0);
		{
			ScalarFunction alter_fn("coord_altering_bind_expr", {LogicalType::INTEGER}, LogicalType::INTEGER, nullptr);
			alter_fn.SetBindExpressionCallback([](FunctionBindExpressionInput &input) -> unique_ptr<Expression> {
				if (alter_step.fetch_add(1) == 0) {
					ExtensionLoader(*input.context.db, "test_ext")
					    .RegisterFunction(ScalarFunction("coord_altering_bind_expr", {LogicalType::VARCHAR},
					                                     LogicalType::VARCHAR, PlainVarcharOp::Exec));
				}
				return make_uniq<BoundConstantExpression>(Value::INTEGER(99));
			});
			alter_fn.SetExtraFunctionInfo<BindExprExtraInfo>();
			ExtensionLoader(*con.context->db, "test_ext").RegisterFunction(std::move(alter_fn));
		}
		{
			auto exprs = Parser(*con.context).ParseExpressionList("coord_altering_bind_expr(1)");
			REQUIRE(exprs.size() == 1);
			MultiFileColumnDefinition col_val("val", LogicalType::INTEGER);
			col_val.default_expression = std::move(exprs[0]);
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_altering_bind_expr", spec);

			REQUIRE_THAT(cluster.FailDistributed("SELECT min(val) FROM lake_altering_bind_expr()"),
			             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(GetText(con, "SELECT min(val) FROM lake_altering_bind_expr()") == "99");
		}

		// 2. Mixed ScalarFunctionSet containing both a plain VARCHAR overload and a local bind_expression + extra_info
		// INTEGER overload must be rejected under 'force' and fall back cleanly to Coordinator under 'on'.
		{
			ScalarFunctionSet mixed_set("coord_mixed");
			mixed_set.AddFunction(
			    ScalarFunction("coord_mixed", {LogicalType::VARCHAR}, LogicalType::VARCHAR, PlainVarcharOp::Exec));
			ScalarFunction mixed_bind("coord_mixed", {LogicalType::INTEGER}, LogicalType::INTEGER, nullptr);
			mixed_bind.SetBindExpressionCallback([](FunctionBindExpressionInput &) -> unique_ptr<Expression> {
				return make_uniq<BoundConstantExpression>(Value::INTEGER(42));
			});
			mixed_bind.SetExtraFunctionInfo<BindExprExtraInfo>();
			mixed_set.AddFunction(std::move(mixed_bind));
			CreateScalarFunctionInfo mixed_info(std::move(mixed_set));
			con.context->RegisterFunction(mixed_info);
		}
		{
			auto exprs = Parser(*con.context).ParseExpressionList("coord_mixed(1)");
			REQUIRE(exprs.size() == 1);
			MultiFileColumnDefinition col_val("val", LogicalType::INTEGER);
			col_val.default_expression = std::move(exprs[0]);
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
			RegisterLakehouseTable(cluster.Instance(0), "lake_coord_mixed", spec);

			REQUIRE_THAT(cluster.FailDistributed("SELECT min(val) FROM lake_coord_mixed()"),
			             Catch::Matchers::Contains("UNSUPPORTED_STATEMENT"));
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(GetText(con, "SELECT min(val) FROM lake_coord_mixed()") == "42");
		}

		// 3. Positive controls: built-in date functions carrying unloaded ICU autoload stubs still distribute cleanly.
		auto verify_distributes = [&](const string &table_name, LogicalType col_type, const string &default_sql,
		                              const string &expected_min) {
			auto exprs = Parser(*con.context).ParseExpressionList(default_sql);
			REQUIRE(exprs.size() == 1);
			MultiFileColumnDefinition col_val("val", std::move(col_type));
			col_val.default_expression = std::move(exprs[0]);
			auto spec = make_shared_ptr<LakehouseTableSpec>();
			spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
			spec->mapping = MultiFileColumnMappingMode::BY_NAME;
			spec->schema = {MultiFileColumnDefinition("id", LogicalType::BIGINT), std::move(col_val)};
			RegisterLakehouseTable(cluster.Instance(0), table_name, spec);

			auto dist = cluster.RunDistributed("SELECT min(val) FROM " + table_name + "()");
			REQUIRE(Rows(*dist) == vector<string> {expected_min});
		};
		verify_distributes("lake_def_year", LogicalType::BIGINT, "year(DATE '2025-01-01')", "2025");
		verify_distributes("lake_def_extract_year", LogicalType::BIGINT, "EXTRACT(year FROM DATE '2025-01-01')",
		                   "2025");
		verify_distributes("lake_def_date_trunc", LogicalType::TIMESTAMP, "date_trunc('day', DATE '2025-01-01')",
		                   "2025-01-01 00:00:00");
	}

	SECTION("ValidateFilterExpression hardens lambda BindInfo, lambda_expr, LambdaInvokeData, and lambda-body refs") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("lambda_hard_0.parquet");
		const auto pq1 = dir.Path("lambda_hard_1.parquet");
		const auto pq_nonempty = dir.Path("lambda_nonempty.parquet");
		Run(con, "COPY (SELECT * FROM (VALUES ([1, 2]::INT[], 1::INT), ([3, 4]::INT[], 2::INT), ([]::INT[], 3::INT), "
		         "(NULL::INT[], 4::INT)) t(l, k)) TO '" +
		             pq0 + "' (FORMAT parquet)");
		Run(con,
		    "COPY (SELECT * FROM (VALUES ([5, 1, 6]::INT[], 2::INT), ([0, 2]::INT[], 1::INT), ([10]::INT[], 5::INT)) "
		    "t(l, k)) TO '" +
		        pq1 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT * FROM (VALUES ([1, 2, 3]::INT[], 1::INT), ([4, 5]::INT[], 2::INT)) t(l, k)) TO '" +
		             pq_nonempty + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER)),
		                MultiFileColumnDefinition("k", LogicalType::INTEGER)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_lambda_hard", spec);

		auto ne_spec = make_shared_ptr<LakehouseTableSpec>();
		ne_spec->files = {OpenFileInfo(pq_nonempty), OpenFileInfo(pq1)};
		ne_spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		ne_spec->schema = {MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER)),
		                   MultiFileColumnDefinition("k", LogicalType::INTEGER)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_lambda_ne", ne_spec);

		// Positive controls: list_filter, list_transform, list_reduce (with/without initial & index), capturing
		// lambdas, nested lambdas, and invoke all distribute cleanly under 'force'.
		for (const auto &sql : vector<string> {
		         "SELECT count(*) FROM lake_lambda_hard() WHERE len(list_filter(l, lambda x: x > 2)) > 0",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE len(list_filter(l, lambda x, i: x > i)) > 0",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE len(list_filter(l, lambda x: x > len(l))) > 0",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE len(list_transform(l, lambda x: x + 1)) > 0",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE len(list_transform(l, lambda x, i: x + i + k)) > 0",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE list_reduce(l, lambda acc, x: acc + x, 0) > 5",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE "
		         "list_reduce(l, lambda acc, x, i: acc + x + i + len(l), 0::BIGINT) > 10",
		         "SELECT count(*) FROM lake_lambda_ne() WHERE list_reduce(l, lambda acc, x: acc + x) > 5",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE "
		         "len(list_transform(l, lambda x: list_filter(l, lambda y: y > x))) > 0",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE invoke(lambda x: len(x) > 1, l)",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE invoke(lambda x: x > len(l), len(l) + 1)",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE invoke(lambda x, y: len(x) + y > 3, l, k)",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE invoke(lambda x: x > len(l), k)",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
		}

		for (const auto &sql : vector<string> {
		         "SELECT count(*) FROM lake_lambda_hard() WHERE list_reduce(NULL, lambda acc, x: acc + len(l), 0) IS "
		         "NULL",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE "
		         "list_reduce(NULL, lambda acc, x: coalesce(acc, len(l))) IS NULL",
		         "SELECT count(*) FROM lake_lambda_hard() WHERE "
		         "list_reduce(NULL, lambda acc, x, i: acc + i + k, 0) IS NULL",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(Rows(*Run(con, sql)) == expected);
		}

		// Targeted wire-level hardening tests for forged lambda BindInfo, lambda_expr, and BoundReferenceExpressions.
		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			auto build_scan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
				Parser parser(*con.context);
				parser.ParseQuery(sql);
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto optimized = optimizer.Optimize(std::move(planner.plan));
				phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
				std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
				    [&](PhysicalOperator &op) -> PhysicalTableScan * {
					if (op.type == PhysicalOperatorType::TABLE_SCAN) {
						return &op.Cast<PhysicalTableScan>();
					}
					for (auto &child : op.children) {
						if (auto *found = find_scan(child.get())) {
							return found;
						}
					}
					return nullptr;
				};
				auto *scan = find_scan(phys_out->Root());
				REQUIRE(scan != nullptr);
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
				scan->function = frozen.function;
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan->bind_data = MakeSnapshotBindData(frozen, part_list);
				return *scan;
			};
			auto find_lambda_fn = [](PhysicalTableScan &scan) -> BoundFunctionExpression * {
				BoundFunctionExpression *found = nullptr;
				if (!scan.table_filters) {
					return nullptr;
				}
				for (auto &entry : *scan.table_filters) {
					auto &ef = entry.Filter().Cast<ExpressionFilter>();
					ExpressionIterator::EnumerateExpression(ef.expr, [&](Expression &node) {
						if (!found && node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
							auto &fn = node.Cast<BoundFunctionExpression>();
							if (fn.Function().HasBindLambdaCallback()) {
								found = &fn;
							}
						}
					});
				}
				for (auto &mf : scan.table_filters->GetMultiColumnFilters()) {
					auto &ef = mf->Cast<ExpressionFilter>();
					ExpressionIterator::EnumerateExpression(ef.expr, [&](Expression &node) {
						if (!found && node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
							auto &fn = node.Cast<BoundFunctionExpression>();
							if (fn.Function().HasBindLambdaCallback()) {
								found = &fn;
							}
						}
					});
				}
				return found;
			};
			const string filter_sql = "SELECT l FROM lake_lambda_hard() WHERE len(list_filter(l, lambda x: x > 2)) > 0";

			// (a) ListLambdaBindData::lambda_expr = nullptr on non-SQLNULL INT[] column must be rejected by DecodePlan.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr.reset();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (b) Null BindInfo on list_filter must be rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable().reset();
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			// (c) Positive control: list_filter on SQLNULL input with null ListLambdaBindData::lambda_expr is accepted.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->GetChildrenMutable()[0] = make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL));
				fn->SetReturnType(LogicalType::SQLNULL);
				fn->FunctionMutable().SetReturnType(LogicalType::SQLNULL);
				fn->FunctionMutable().GetArguments()[0] = LogicalType::SQLNULL;
				auto &lambda_child = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda_child.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::SQLNULL, 0),
				    make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
				fn->BindInfoMutable() = make_uniq<ListLambdaBindData>(LogicalType::SQLNULL, nullptr);
				// Wrap top-level filter expression as (list_filter(NULL, ...) IS NULL) -> BOOLEAN.
				auto filter_entry = *scan.table_filters->begin();
				auto &ef = filter_entry.Filter().Cast<ExpressionFilter>();
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(fn->Copy());
				ef.expr = std::move(is_null_op);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// (d) OOB BoundReferenceExpression(INTEGER, 99) inside ListLambdaBindData::lambda_expr must be rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				auto oob_cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 99),
				    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr = std::move(oob_cmp);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (e) Mismatched-type BoundReferenceExpression(VARCHAR, 0) inside ListLambdaBindData::lambda_expr must be
			// rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				auto bad_type_cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0),
				    make_uniq<BoundConstantExpression>(Value("a")));
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr = std::move(bad_type_cmp);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (f) OOB BoundReferenceExpression(INTEGER, 99) ONLY inside BoundLambdaExpression child must be rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				auto &lambda_child = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lambda_child.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 99),
				    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (g) Forged list_filter with non-BOOLEAN lambda_expr, forged has_initial, non-LIST arg, or mismatched
			// return_type must be rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr =
				    make_uniq<BoundConstantExpression>(Value::INTEGER(1));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().has_initial = true;
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->GetChildrenMutable()[0] = make_uniq<BoundConstantExpression>(Value::INTEGER(7));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().return_type = LogicalType::INTEGER;
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (h) list_reduce with has_initial = true but missing initial value child must be rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(
				    "SELECT l FROM lake_lambda_hard() WHERE list_reduce(l, lambda acc, x: acc + x, 0) > 5", phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				REQUIRE(fn->GetChildren().size() == 3);
				fn->GetChildrenMutable().pop_back();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (i) invoke with OOB parameter_count, OOB lambda ref, and null LambdaInvokeData::lambda_expr must be
			// rejected.
			const string invoke_sql = "SELECT l FROM lake_lambda_hard() WHERE invoke(lambda x: len(x) > 1, l)";
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(invoke_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				REQUIRE(fn->GetChildren().size() == 2);
				// Pop argument 1 so parameter_count (1) >= children.size() (1).
				fn->GetChildrenMutable().pop_back();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(invoke_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				auto &lambda_child = fn->GetChildrenMutable()[0]->Cast<BoundLambdaExpression>();
				lambda_child.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 99),
				    make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
				BindScalarFunctionInput rebind_input(*con.context, fn->FunctionMutable(), fn->GetChildrenMutable());
				fn->BindInfoMutable() = fn->Function().GetBindCallback()(rebind_input);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(invoke_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				// Deserialize empty LambdaInvokeData -> lambda_expr == nullptr.
				MemoryStream empty_stream;
				BinarySerializer ser(empty_stream, SerializationOptions {});
				ser.Begin();
				ser.End();
				empty_stream.Rewind();
				BinaryDeserializer deser(empty_stream);
				deser.Begin();
				fn->BindInfoMutable() = fn->Function().GetDeserializeCallback()(deser, fn->FunctionMutable());
				deser.End();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// (j) Bare BOUND_LAMBDA appearing outside a HasBindLambdaCallback() function must be rejected.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto filter_entry = *scan.table_filters->begin();
				auto &ef = filter_entry.Filter().Cast<ExpressionFilter>();
				auto bare_lambda =
				    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA,
				                                     make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), 1);
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(std::move(bare_lambda));
				ef.expr = std::move(is_null_op);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			// (k) Null child, non-LambdaFunctionData BindInfo, SQLNULL list lambda edge cases, and nested-lambda size
			// budget cap.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->GetChildrenMutable().push_back(nullptr);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			{
				struct BogusFunctionData : public FunctionData {
					unique_ptr<FunctionData> Copy() const override {
						return make_uniq<BogusFunctionData>();
					}
					bool Equals(const FunctionData &) const override {
						return true;
					}
				};
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->BindInfoMutable() = make_uniq<BogusFunctionData>();
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			// SQLNULL list_filter with non-null lambda_expr, invalid parameter_count, and OOB ref with index param.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->GetChildrenMutable()[0] = make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL));
				fn->SetReturnType(LogicalType::SQLNULL);
				fn->FunctionMutable().SetReturnType(LogicalType::SQLNULL);
				fn->BindInfoMutable()->Cast<ListLambdaBindData>().return_type = LogicalType::SQLNULL;
				auto filter_entry = *scan.table_filters->begin();
				auto &ef = filter_entry.Filter().Cast<ExpressionFilter>();
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(fn->Copy());
				ef.expr = std::move(is_null_op);
				// Non-null lambda_expr on SQLNULL list must be rejected.
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				// Clear lambda_expr, then test invalid parameter_count (5) and indexed OOB ref.
				auto *fn2 = find_lambda_fn(scan);
				REQUIRE(fn2 != nullptr);
				fn2->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr.reset();
				auto &lc = fn2->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lc.ParameterCountMutable() = 5;
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);

				lc.ParameterCountMutable() = 2;
				lc.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 99),
				    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
			// SQLNULL list_reduce with initial value + capture: positive control and OOB rejection.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(
				    "SELECT l FROM lake_lambda_hard() WHERE list_reduce(l, lambda acc, x: acc + x + len(l), 0) > 5",
				    phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				fn->GetChildrenMutable()[0] = make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL));
				fn->SetReturnType(LogicalType::SQLNULL);
				fn->FunctionMutable().SetReturnType(LogicalType::SQLNULL);
				fn->BindInfoMutable() = make_uniq<ListLambdaBindData>(LogicalType::SQLNULL, nullptr);
				auto &lc = fn->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lc.ParameterCountMutable() = 2;
				// Body references acc (index 1, BIGINT from cast initial value) and captured l (index 2, INT[]).
				auto acc_plus_len = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1),
				    make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
				auto cap_ref_cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL,
				    make_uniq<BoundReferenceExpression>(LogicalType::LIST(LogicalType::INTEGER), 2),
				    make_uniq<BoundReferenceExpression>(LogicalType::LIST(LogicalType::INTEGER), 2));
				auto both = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
				                                                  std::move(acc_plus_len), std::move(cap_ref_cmp));
				lc.LambdaExprMutable() = std::move(both);
				auto filter_entry = *scan.table_filters->begin();
				auto &ef = filter_entry.Filter().Cast<ExpressionFilter>();
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(fn->Copy());
				ef.expr = std::move(is_null_op);
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));

				// SQLNULL list_reduce with index param (param_count = 3): strict slot checks on index (0 -> BIGINT),
				// element (1 -> SQLNULL), and capture (3 -> INT[]) still hold while acc (2) may carry widened type.
				auto *fn_idx = find_lambda_fn(scan);
				REQUIRE(fn_idx != nullptr);
				auto &lc_idx = fn_idx->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>();
				lc_idx.ParameterCountMutable() = 3;
				// Wrong index slot type (VARCHAR instead of BIGINT).
				lc_idx.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0),
				    make_uniq<BoundConstantExpression>(Value("bad")));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				// Wrong element slot type (INTEGER instead of SQLNULL).
				lc_idx.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1),
				    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				// Wrong capture slot type (VARCHAR instead of INT[]).
				lc_idx.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 3),
				    make_uniq<BoundConstantExpression>(Value("bad")));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				// Out-of-bounds reference index.
				lc_idx.LambdaExprMutable() = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 99),
				    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				// Valid widened accumulator at slot 2 with valid index (0 -> BIGINT), element (1 -> SQLNULL), and
				// capture (3 -> INT[]).
				auto idx_cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
				    make_uniq<BoundConstantExpression>(Value::BIGINT(1)));
				auto elem_null =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				elem_null->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::SQLNULL, 1));
				auto acc_cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::DOUBLE, 2),
				    make_uniq<BoundConstantExpression>(Value::DOUBLE(1.5)));
				auto cap_cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL,
				    make_uniq<BoundReferenceExpression>(LogicalType::LIST(LogicalType::INTEGER), 3),
				    make_uniq<BoundReferenceExpression>(LogicalType::LIST(LogicalType::INTEGER), 3));
				auto all_valid = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				all_valid->GetChildrenMutable().push_back(std::move(idx_cmp));
				all_valid->GetChildrenMutable().push_back(std::move(elem_null));
				all_valid->GetChildrenMutable().push_back(std::move(acc_cmp));
				all_valid->GetChildrenMutable().push_back(std::move(cap_cmp));
				lc_idx.LambdaExprMutable() = std::move(all_valid);
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
			}
			// Deeply nested lambda bomb (18 levels -> 2^18 nodes across bind_info + BoundLambda child) hits node cap.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_scan(filter_sql, phys);
				auto *fn = find_lambda_fn(scan);
				REQUIRE(fn != nullptr);
				auto base_fn = fn->Copy();
				base_fn->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
				    make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::INTEGER, {}));
				auto bomb = base_fn->Copy();
				for (idx_t level = 0; level < 18; level++) {
					auto wrapper = base_fn->Copy();
					auto &wfn = wrapper->Cast<BoundFunctionExpression>();
					auto is_null_inner =
					    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
					is_null_inner->GetChildrenMutable().push_back(std::move(bomb));
					wfn.BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr = is_null_inner->Copy();
					wfn.GetChildrenMutable()[1]->Cast<BoundLambdaExpression>().LambdaExprMutable() =
					    std::move(is_null_inner);
					bomb = std::move(wrapper);
				}
				auto filter_entry = *scan.table_filters->begin();
				auto &ef = filter_entry.Filter().Cast<ExpressionFilter>();
				auto is_null_top =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_top->GetChildrenMutable().push_back(std::move(bomb));
				ef.expr = std::move(is_null_top);
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
		});
	}

	SECTION("ValidateSnapshotValue rejects malformed standalone BIGNUM payloads and accepts valid ones") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq = dir.Path("bignum_probe.parquet");
		Run(con, "COPY (SELECT 0::BIGNUM AS bn) TO '" + pq + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("bn", LogicalType::BIGNUM)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_bignum_probe", spec);

		auto good_bn_res = Run(con, "SELECT 0::BIGNUM, 123456789012345678901234567890::BIGNUM, "
		                            "(-1)::BIGNUM, (-123456789012345678901234567890)::BIGNUM, NULL::BIGNUM");
		vector<Value> valid_bignums;
		for (idx_t c = 0; c < 5; c++) {
			valid_bignums.push_back(good_bn_res->Collection().GetValue(c, 0));
		}

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT bn FROM lake_bignum_probe()");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*con.context).Plan(std::move(planner.plan));
			auto &scan = phys->Root().Cast<PhysicalTableScan>();
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
			scan.function = frozen.function;
			scan.projection_ids.clear();
			scan.column_ids = {ColumnIndex(0)};
			scan.table_filters.reset();

			auto expect_bn_rejected = [&](const Value &bad_val) {
				FrozenSnapshotScan bad = frozen;
				bad.entries[0].constant_columns = {{0, bad_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(bad, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};
			auto expect_bn_accepted = [&](const Value &good_val) {
				FrozenSnapshotScan ok = frozen;
				ok.entries[0].constant_columns = {{0, good_val}};
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
				scan.bind_data = MakeSnapshotBindData(ok, part_list);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			};

			// Malformed standalone BIGNUM values: empty, len=3, -0, bad positive/negative headers, redundant top bytes.
			expect_bn_rejected(Value::BIGNUM(string()));
			expect_bn_rejected(Value::BIGNUM(string("\x80\x00\x01", 3)));
			expect_bn_rejected(Value::BIGNUM(string("\x7F\xFF\xFE\xFF", 4)));
			expect_bn_rejected(Value::BIGNUM(string("\x80\x00\x02\x01", 4)));
			expect_bn_rejected(Value::BIGNUM(string("\x7F\xFF\xFD\xFE", 4)));
			expect_bn_rejected(Value::BIGNUM(string("\x80\x00\x02\x00\x01", 5)));
			expect_bn_rejected(Value::BIGNUM(string("\x7F\xFF\xFD\xFF\xFE", 5)));

			// Positive controls: zero, positive, negative, large negative, and NULL BIGNUM.
			for (const auto &good_bn : valid_bignums) {
				expect_bn_accepted(good_bn);
			}
		});
	}
}

TEST_CASE("SnapshotScan validates BoundParameterExpression, null child expressions, and expression classes in filters "
          "(DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][filter_expr]") {
	auto find_scan_op = [](PhysicalOperator &root) -> PhysicalTableScan * {
		std::function<PhysicalTableScan *(PhysicalOperator &)> walk = [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = walk(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		return walk(root);
	};

	auto build_frozen_scan = [&](Connection &con, const string &sql,
	                             unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		auto *scan = find_scan_op(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	SECTION("ValidateFilterExpression validates BoundParameterExpression data, types, and values") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("param_filter_0.parquet");
		const auto pq1 = dir.Path("param_filter_1.parquet");
		Run(con, "COPY (SELECT 1::INT AS k, 0::BIGNUM AS bn, 1::VARIANT AS v) TO '" + pq0 + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT 5::INT AS k, 1::BIGNUM AS bn, 2::VARIANT AS v) TO '" + pq1 + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
		                MultiFileColumnDefinition("bn", LogicalType::BIGNUM),
		                MultiFileColumnDefinition("v", LogicalType::VARIANT())};
		RegisterLakehouseTable(cluster.Instance(0), "lake_param_filter", spec);

		const auto children_elem_t =
		    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
		const auto values_elem_t =
		    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
		const auto bad_variant =
		    Value::VARIANT({Value::LIST(LogicalType::VARCHAR, {}), Value::LIST(children_elem_t, {}),
		                    Value::LIST(values_elem_t, {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
		                                                                               VariantLogicalType::BITSTRING))},
		                                                               {"byte_offset", Value::UINTEGER(0)}})}),
		                    Value::BLOB(const_data_ptr_cast("\x00"), 1)});

		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			auto test_param_expr = [&](const string &sql, const LogicalType &col_type,
			                           unique_ptr<BoundParameterExpression> param, bool expect_ok) {
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_frozen_scan(con, sql, phys);
				scan.table_filters = make_uniq<TableFilterSet>();
				auto cmp = BoundComparisonExpression::Create(
				    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(col_type, 0), std::move(param));
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(cmp)));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				if (expect_ok) {
					REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				} else {
					REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			};

			// (a) Null parameter_data must be rejected.
			{
				auto param = make_uniq<BoundParameterExpression>(Identifier("1"));
				param->SetReturnType(LogicalType::INTEGER);
				test_param_expr("SELECT k FROM lake_param_filter()", LogicalType::INTEGER, std::move(param), false);
			}
			// (b) Malformed Value::BIGNUM("") inside BoundParameterData must be rejected.
			{
				auto param = make_uniq<BoundParameterExpression>(Identifier("1"));
				param->SetReturnType(LogicalType::BIGNUM);
				param->ParameterDataMutable() =
				    make_shared_ptr<BoundParameterData>(Value::BIGNUM(string()), LogicalType::BIGNUM);
				test_param_expr("SELECT bn FROM lake_param_filter()", LogicalType::BIGNUM, std::move(param), false);
			}
			// (b2) Malformed VARIANT inside BoundParameterData must be rejected.
			{
				auto param = make_uniq<BoundParameterExpression>(Identifier("1"));
				param->SetReturnType(LogicalType::VARIANT());
				param->ParameterDataMutable() =
				    make_shared_ptr<BoundParameterData>(bad_variant, LogicalType::VARIANT());
				test_param_expr("SELECT v FROM lake_param_filter()", LogicalType::VARIANT(), std::move(param), false);
			}
			// (c) value.type() != expr.GetReturnType() must be rejected.
			{
				auto param = make_uniq<BoundParameterExpression>(Identifier("1"));
				param->SetReturnType(LogicalType::INTEGER);
				param->ParameterDataMutable() =
				    make_shared_ptr<BoundParameterData>(Value::BIGINT(5), LogicalType::INTEGER);
				test_param_expr("SELECT k FROM lake_param_filter()", LogicalType::INTEGER, std::move(param), false);
			}
			// (c2) parameter_data->return_type != expr.GetReturnType() must be rejected.
			{
				auto param = make_uniq<BoundParameterExpression>(Identifier("1"));
				param->SetReturnType(LogicalType::INTEGER);
				param->ParameterDataMutable() =
				    make_shared_ptr<BoundParameterData>(Value::INTEGER(5), LogicalType::BIGINT);
				test_param_expr("SELECT k FROM lake_param_filter()", LogicalType::INTEGER, std::move(param), false);
			}
			// (d) Valid BoundParameterExpression positive control is accepted.
			{
				auto param = make_uniq<BoundParameterExpression>(Identifier("1"));
				param->SetReturnType(LogicalType::INTEGER);
				param->ParameterDataMutable() =
				    make_shared_ptr<BoundParameterData>(Value::INTEGER(5), LogicalType::INTEGER);
				test_param_expr("SELECT k FROM lake_param_filter()", LogicalType::INTEGER, std::move(param), true);
			}
		});
	}

	SECTION("ValidateFilterExpression rejects null child expressions and unsupported expression classes") {
		TestCluster cluster;
		TestDirectory dir;
		auto &con = cluster.Coordinator();
		const auto pq0 = dir.Path("null_child_0.parquet");
		const auto pq1 = dir.Path("null_child_1.parquet");
		Run(con,
		    "COPY (SELECT * FROM (VALUES (1::INT, 'a'::VARCHAR, [1, 2]::INT[]), (2::INT, 'b'::VARCHAR, NULL::INT[]), "
		    "(3::INT, NULL::VARCHAR, [3]::INT[])) t(k, s, l)) TO '" +
		        pq0 + "' (FORMAT parquet)");
		Run(con,
		    "COPY (SELECT * FROM (VALUES (4::INT, 'd'::VARCHAR, [4, 5]::INT[]), (5::INT, 'e'::VARCHAR, []::INT[]), "
		    "(NULL::INT, 'f'::VARCHAR, [6]::INT[])) t(k, s, l)) TO '" +
		        pq1 + "' (FORMAT parquet)");

		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
		                MultiFileColumnDefinition("s", LogicalType::VARCHAR),
		                MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER))};
		RegisterLakehouseTable(cluster.Instance(0), "lake_filter_children", spec);

		// Positive controls: valid CASE, BETWEEN, CAST, AND/OR, IS NULL, IS NOT NULL, IN, and COALESCE filters.
		for (const auto &sql : vector<string> {
		         "SELECT count(*) FROM lake_filter_children() WHERE CASE WHEN k > 2 THEN k < 5 ELSE k = 1 END",
		         "SELECT count(*) FROM lake_filter_children() WHERE k BETWEEN 2 AND 4",
		         "SELECT count(*) FROM lake_filter_children() WHERE CAST(k AS VARCHAR) = '2'",
		         "SELECT count(*) FROM lake_filter_children() WHERE (k > 1 AND k < 5) OR k = 5",
		         "SELECT count(*) FROM lake_filter_children() WHERE l IS NULL OR k IN (1, 5)",
		         "SELECT count(*) FROM lake_filter_children() WHERE s IS NOT NULL AND COALESCE(k, 0) >= 2",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
			Run(con, "SET duckskein_execution = 'on'");
			REQUIRE(Rows(*Run(con, sql)) == expected);
		}

		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			auto expect_filter_rejected = [&](unique_ptr<Expression> filter_expr, bool also_wire_roundtrip) {
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_frozen_scan(con, "SELECT k FROM lake_filter_children()", phys);
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(filter_expr)));
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				if (also_wire_roundtrip) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			};
			auto make_true_cmp = []() {
				return BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
				                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                                         make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			};

			// Null else_expr, when_expr, and then_expr in BoundCaseExpression.
			{
				auto bad_case = make_uniq<BoundCaseExpression>(
				    make_true_cmp(), make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), nullptr);
				expect_filter_rejected(std::move(bad_case), true);
			}
			{
				auto bad_case =
				    make_uniq<BoundCaseExpression>(nullptr, make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
				                                   make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
				expect_filter_rejected(std::move(bad_case), true);
			}
			{
				auto bad_case = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
				BoundCaseCheck check;
				check.when_expr = make_true_cmp();
				check.then_expr = nullptr;
				bad_case->CaseChecksMutable().push_back(std::move(check));
				bad_case->ElseMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
				expect_filter_rejected(std::move(bad_case), true);
			}

			// Null child and empty children in BoundOperatorExpression.
			{
				auto bad_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				bad_op->GetChildrenMutable().push_back(nullptr);
				expect_filter_rejected(std::move(bad_op), true);
			}
			{
				auto empty_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				expect_filter_rejected(std::move(empty_op), true);
			}

			// Null child, empty children, and single-child BoundConjunctionExpression.
			{
				auto bad_conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				bad_conj->GetChildrenMutable().push_back(make_true_cmp());
				bad_conj->GetChildrenMutable().push_back(nullptr);
				expect_filter_rejected(std::move(bad_conj), true);
			}
			{
				auto empty_conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				expect_filter_rejected(std::move(empty_conj), true);
			}
			{
				auto unary_conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
				unary_conj->GetChildrenMutable().push_back(make_true_cmp());
				expect_filter_rejected(std::move(unary_conj), true);
			}

			// Null child in BoundCastExpression (BoundFunctionExpression with OPERATOR_CAST).
			{
				auto cast_expr = BoundCastExpression::AddCastToType(
				    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::VARCHAR);
				cast_expr->Cast<BoundFunctionExpression>().GetChildrenMutable()[0].reset();
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(std::move(cast_expr));
				expect_filter_rejected(std::move(is_null_op), false);
			}

			// Null left / right child in BoundComparisonExpression (BoundFunctionExpression).
			{
				auto cmp = make_true_cmp();
				cmp->Cast<BoundFunctionExpression>().GetChildrenMutable()[0].reset();
				expect_filter_rejected(std::move(cmp), false);
			}
			{
				auto cmp = make_true_cmp();
				cmp->Cast<BoundFunctionExpression>().GetChildrenMutable()[1].reset();
				expect_filter_rejected(std::move(cmp), false);
			}

			// Null input / lower / upper child in BoundBetweenExpression (BoundFunctionExpression).
			for (idx_t null_slot = 0; null_slot < 3; null_slot++) {
				auto bet =
				    BoundBetweenExpression::Create(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                                   make_uniq<BoundConstantExpression>(Value::INTEGER(1)),
				                                   make_uniq<BoundConstantExpression>(Value::INTEGER(5)), true, true);
				bet->Cast<BoundFunctionExpression>().GetChildrenMutable()[null_slot].reset();
				expect_filter_rejected(std::move(bet), false);
			}

			// Unsupported non-executable expression classes inside filter (BOUND_DEFAULT, BOUND_COLUMN_REF).
			{
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(make_uniq<BoundDefaultExpression>(LogicalType::INTEGER));
				expect_filter_rejected(std::move(is_null_op), true);
			}
			{
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(
				    LogicalType::INTEGER, ColumnBinding(TableIndex(0), ProjectionIndex(0))));
				expect_filter_rejected(std::move(is_null_op), true);
			}
		});
	}
}

TEST_CASE("SnapshotScan validates invoke lambda captures without dereferencing nulls (DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][invoke_captures]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq0 = dir.Path("invoke_cap_0.parquet");
	const auto pq1 = dir.Path("invoke_cap_1.parquet");
	Run(con, "COPY (SELECT * FROM (VALUES ([1, 2]::INT[], 5::INT), ([3]::INT[], 1::INT)) t(l, k)) TO '" + pq0 +
	             "' (FORMAT parquet)");
	Run(con, "COPY (SELECT * FROM (VALUES ([4, 5, 6]::INT[], 2::INT), ([]::INT[], 4::INT)) t(l, k)) TO '" + pq1 +
	             "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER)),
	                MultiFileColumnDefinition("k", LogicalType::INTEGER)};
	RegisterLakehouseTable(cluster.Instance(0), "lake_invoke_cap", spec);

	auto build_invoke_scan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out,
	                             BoundFunctionExpression *&invoke_fn_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		invoke_fn_out = nullptr;
		REQUIRE(scan->table_filters != nullptr);
		for (auto &entry : *scan->table_filters) {
			auto &ef = entry.Filter().Cast<ExpressionFilter>();
			ExpressionIterator::EnumerateExpression(ef.expr, [&](Expression &node) {
				if (!invoke_fn_out && node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
				    node.Cast<BoundFunctionExpression>().Function().HasBindLambdaCallback()) {
					invoke_fn_out = &node.Cast<BoundFunctionExpression>();
				}
			});
		}
		REQUIRE(invoke_fn_out != nullptr);
		return *scan;
	};

	auto install_lambda_invoke_data = [&](BoundFunctionExpression &fn, const unique_ptr<Expression> &lambda_expr) {
		MemoryStream stream;
		StrictFunctionSerialization write_strict;
		BinarySerializer ser(stream);
		ser.GetSerializationData().SetCustom(write_strict);
		ser.Begin();
		ser.WritePropertyWithDefault(101, "lambda_expr", lambda_expr, unique_ptr<Expression>());
		ser.End();
		stream.Rewind();

		bound_parameter_map_t params;
		StrictFunctionSerialization read_strict;
		BinaryDeserializer deser(stream);
		deser.Set<ClientContext &>(*con.context);
		deser.Set<bound_parameter_map_t &>(params);
		deser.GetSerializationData().SetCustom(read_strict);
		deser.Begin();
		fn.BindInfoMutable() = fn.Function().GetDeserializeCallback()(deser, fn.FunctionMutable());
		deser.End();
	};

	// Positive controls: valid invoke queries with and without captures.
	for (const auto &sql : vector<string> {
	         "SELECT count(*) FROM lake_invoke_cap() WHERE invoke(lambda x: len(x) > 1, l)",
	         "SELECT count(*) FROM lake_invoke_cap() WHERE invoke(lambda x: x > len(l), k)",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	const string invoke_sql = "SELECT l FROM lake_invoke_cap() WHERE invoke(lambda x: len(x) > 1, l)";
	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		// (a) Wire invoke filter with LambdaInvokeData::lambda_expr->captures = { nullptr }.
		{
			unique_ptr<PhysicalPlan> phys;
			BoundFunctionExpression *fn = nullptr;
			auto &scan = build_invoke_scan(invoke_sql, phys, fn);
			auto bad_lambda = fn->GetChildren()[0]->Copy();
			bad_lambda->Cast<BoundLambdaExpression>().CapturesMutable().push_back(nullptr);
			install_lambda_invoke_data(*fn, bad_lambda);
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_WITH(DecodePlan(*con.context, encoded, restored),
			                    Catch::Matchers::Contains("snapshot scan lambda capture cannot be null"));
		}
		// (b) Wire invoke filter with LambdaInvokeData::lambda_expr->captures = { IS_NULL(nullptr) }.
		{
			unique_ptr<PhysicalPlan> phys;
			BoundFunctionExpression *fn = nullptr;
			auto &scan = build_invoke_scan(invoke_sql, phys, fn);
			auto bad_lambda = fn->GetChildren()[0]->Copy();
			auto bad_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			bad_op->GetChildrenMutable().push_back(nullptr);
			bad_lambda->Cast<BoundLambdaExpression>().CapturesMutable().push_back(std::move(bad_op));
			install_lambda_invoke_data(*fn, bad_lambda);
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_WITH(DecodePlan(*con.context, encoded, restored),
			                    Catch::Matchers::Contains("snapshot scan filter contains a null child expression"));
		}
		// (c) Wire invoke filter with LambdaInvokeData::lambda_expr->captures = { CASE(..., else=nullptr) }.
		{
			unique_ptr<PhysicalPlan> phys;
			BoundFunctionExpression *fn = nullptr;
			auto &scan = build_invoke_scan(invoke_sql, phys, fn);
			auto bad_lambda = fn->GetChildren()[0]->Copy();
			auto bad_case =
			    make_uniq<BoundCaseExpression>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			                                   make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), nullptr);
			bad_lambda->Cast<BoundLambdaExpression>().CapturesMutable().push_back(std::move(bad_case));
			install_lambda_invoke_data(*fn, bad_lambda);
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_WITH(DecodePlan(*con.context, encoded, restored),
			                    Catch::Matchers::Contains("snapshot scan"));
		}
	});
}

TEST_CASE("SnapshotScan validates optional filter arity, types, and pause bounds (DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][optional_filter]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq0 = dir.Path("opt_filter_0.parquet");
	const auto pq1 = dir.Path("opt_filter_1.parquet");
	Run(con, "COPY (SELECT 1::INT AS k, 10::INT AS y, 100::DECIMAL(18, 0) AS d) TO '" + pq0 + "' (FORMAT parquet)");
	Run(con, "COPY (SELECT 5::INT AS k, 20::INT AS y, 200::DECIMAL(18, 0) AS d) TO '" + pq1 + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
	                MultiFileColumnDefinition("y", LogicalType::INTEGER),
	                MultiFileColumnDefinition("d", LogicalType::DECIMAL(18, 0))};
	RegisterLakehouseTable(cluster.Instance(0), "lake_opt_filter", spec);

	auto build_frozen_scan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_single_col = [&](const string &sql, unique_ptr<Expression> expr, bool expect_ok,
		                            bool also_wire = true) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen_scan(sql, phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			if (expect_ok) {
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
			} else {
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
		};

		// Path A: multi-param invoke lambda containing __internal_tablefilter_selectivity_optional(x) whose
		// child_filter_expr references BoundRef(INTEGER, 1) > 2 must be rejected.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan =
			    build_frozen_scan("SELECT k FROM lake_opt_filter() WHERE invoke(lambda x, y: x + y > 0, k, k)", phys);
			REQUIRE(scan.table_filters != nullptr);
			BoundFunctionExpression *invoke_fn = nullptr;
			for (auto &entry : *scan.table_filters) {
				auto &ef = entry.Filter().Cast<ExpressionFilter>();
				ExpressionIterator::EnumerateExpression(ef.expr, [&](Expression &node) {
					if (!invoke_fn && node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
					    node.Cast<BoundFunctionExpression>().Function().HasBindLambdaCallback()) {
						invoke_fn = &node.Cast<BoundFunctionExpression>();
					}
				});
			}
			REQUIRE(invoke_fn != nullptr);
			auto oob_child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto sel_opt = CreateSelectivityOptionalFilterExpression(std::move(oob_child_filter), LogicalType::INTEGER,
			                                                         0.5f, idx_t(0));
			invoke_fn->GetChildrenMutable()[0]->Cast<BoundLambdaExpression>().LambdaExprMutable() = std::move(sel_opt);
			BindScalarFunctionInput rebind_input(*con.context, invoke_fn->FunctionMutable(),
			                                     invoke_fn->GetChildrenMutable());
			invoke_fn->BindInfoMutable() = invoke_fn->Function().GetBindCallback()(rebind_input);
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Path B: 0-child and 2-child __internal_tablefilter_selectivity_optional() must be rejected.
		{
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto zero_child = CreateSelectivityOptionalFilterExpression(std::move(child_filter), LogicalType::INTEGER,
			                                                            0.5f, idx_t(0));
			zero_child->Cast<BoundFunctionExpression>().GetChildrenMutable().clear();
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(zero_child), false, true);
		}
		{
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto two_child = CreateSelectivityOptionalFilterExpression(std::move(child_filter), LogicalType::INTEGER,
			                                                           0.5f, idx_t(0));
			two_child->Cast<BoundFunctionExpression>().GetChildrenMutable().push_back(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(two_child), false, false);
		}

		// Path C: DECIMAL(18, 0) column with CAST(... AS DECIMAL(4, 0)) child and BoundRef(DECIMAL(18, 0), 0) in
		// child_filter_expr must be rejected.
		{
			const auto dec18 = LogicalType::DECIMAL(18, 0);
			const auto dec4 = LogicalType::DECIMAL(4, 0);
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(dec18, 0),
			    make_uniq<BoundConstantExpression>(Value::DECIMAL(int64_t(2), 18, 0)));
			auto sel_opt = CreateSelectivityOptionalFilterExpression(std::move(child_filter), dec4, 0.5f, idx_t(0));
			auto cast_child =
			    BoundCastExpression::AddCastToType(*con.context, make_uniq<BoundReferenceExpression>(dec18, 0), dec4);
			sel_opt->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] = std::move(cast_child);
			check_single_col("SELECT d FROM lake_opt_filter()", std::move(sel_opt), false, true);
		}

		// Path D: non-BOOLEAN optional_child, non-BOOLEAN wrapper return, n_vectors_to_check >= 10, and null BindInfo.
		{
			auto non_bool_child = CreateSelectivityOptionalFilterExpression(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::INTEGER, 0.5f, idx_t(0));
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(non_bool_child), false, true);
		}
		{
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto bad_ret = CreateSelectivityOptionalFilterExpression(std::move(child_filter), LogicalType::INTEGER,
			                                                         0.5f, idx_t(0));
			bad_ret->SetReturnType(LogicalType::INTEGER);
			auto is_null_op =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			is_null_op->GetChildrenMutable().push_back(std::move(bad_ret));
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(is_null_op), false, false);
		}
		for (const idx_t bad_vectors : vector<idx_t> {10, 100}) {
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto bad_pause = CreateSelectivityOptionalFilterExpression(std::move(child_filter), LogicalType::INTEGER,
			                                                           0.5f, bad_vectors);
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(bad_pause), false, true);
		}
		{
			auto null_bind = CreateSelectivityOptionalFilterExpression(nullptr, LogicalType::INTEGER, 0.5f, idx_t(0));
			null_bind->Cast<BoundFunctionExpression>().BindInfoMutable().reset();
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(null_bind), false, false);
		}
		{
			auto null_opt_bind = CreateOptionalFilterExpression(nullptr, LogicalType::INTEGER);
			null_opt_bind->Cast<BoundFunctionExpression>().BindInfoMutable().reset();
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(null_opt_bind), false, false);
		}

		// Positive controls: valid selectivity-optional (n_vectors_to_check = 0 and 9) and plain optional filters.
		for (const idx_t ok_vectors : vector<idx_t> {0, 9}) {
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto good_sel = CreateSelectivityOptionalFilterExpression(std::move(child_filter), LogicalType::INTEGER,
			                                                          0.5f, ok_vectors);
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(good_sel), true, true);
		}
		{
			auto child_filter = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(2)));
			auto good_opt = CreateOptionalFilterExpression(std::move(child_filter), LogicalType::INTEGER);
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(good_opt), true, true);
		}
		{
			auto empty_opt = CreateOptionalFilterExpression(nullptr, LogicalType::INTEGER);
			check_single_col("SELECT k FROM lake_opt_filter()", std::move(empty_opt), true, true);
		}
	});
}

TEST_CASE("SnapshotScan validates CASE, conjunction, and operator filter types and arities (DSK-SOURCE-018, "
          "DSK-IR-009)",
          "[lakehouse][hardening][operator_types]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq0 = dir.Path("op_types_0.parquet");
	const auto pq1 = dir.Path("op_types_1.parquet");
	Run(con, "COPY (SELECT * FROM (VALUES (1::INT, '1'::VARCHAR, true), (2::INT, 'bad'::VARCHAR, false), "
	         "(NULL::INT, NULL::VARCHAR, NULL::BOOLEAN)) t(k, s, b)) TO '" +
	             pq0 + "' (FORMAT parquet)");
	Run(con,
	    "COPY (SELECT * FROM (VALUES (3::INT, '3'::VARCHAR, true), (5::INT, '5'::VARCHAR, false)) t(k, s, b)) TO '" +
	        pq1 + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR),
	                MultiFileColumnDefinition("b", LogicalType::BOOLEAN)};
	RegisterLakehouseTable(cluster.Instance(0), "lake_op_types", spec);

	// End-to-end positive controls: valid CASE, COALESCE, NOT, TRY, IN/NOT IN, IS NULL/IS NOT NULL, AND/OR filters.
	for (const auto &sql : vector<string> {
	         "SELECT count(*) FROM lake_op_types() WHERE CASE WHEN k > 2 THEN k < 5 ELSE k = 1 END",
	         "SELECT count(*) FROM lake_op_types() WHERE COALESCE(k, 0) >= 2",
	         "SELECT count(*) FROM lake_op_types() WHERE NOT b",
	         "SELECT count(*) FROM lake_op_types() WHERE TRY(CAST(s AS INT)) >= 3",
	         "SELECT count(*) FROM lake_op_types() WHERE k IN (1, 3, 5)",
	         "SELECT count(*) FROM lake_op_types() WHERE k NOT IN (2, 4)",
	         "SELECT count(*) FROM lake_op_types() WHERE k IS NULL OR s IS NOT NULL",
	         "SELECT count(*) FROM lake_op_types() WHERE (k >= 1 AND b) OR k = 5",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	auto build_frozen_scan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_k_filter = [&](unique_ptr<Expression> filter_expr, bool expect_ok, bool also_wire = true) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen_scan("SELECT k FROM lake_op_types()", phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(filter_expr)));
			if (expect_ok) {
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
			} else {
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
		};
		auto make_k_eq = [](int32_t v) {
			return BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                         make_uniq<BoundConstantExpression>(Value::INTEGER(v)));
		};
		auto wrap_is_null = [](unique_ptr<Expression> inner) {
			auto op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			op->GetChildrenMutable().push_back(std::move(inner));
			return op;
		};

		// Direct positive controls covering CASE, CONJUNCTION AND/OR, IS NULL/IS NOT NULL, NOT, COALESCE, TRY,
		// COMPARE_IN, and COMPARE_NOT_IN.
		{
			auto ok_case =
			    make_uniq<BoundCaseExpression>(make_k_eq(1), make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			                                   make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
			check_k_filter(std::move(ok_case), true);
		}
		{
			auto ok_and =
			    make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, make_k_eq(1), make_k_eq(2));
			check_k_filter(std::move(ok_and), true);
			auto ok_or =
			    make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, make_k_eq(1), make_k_eq(2));
			check_k_filter(std::move(ok_or), true);
		}
		{
			auto ok_not = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			ok_not->GetChildrenMutable().push_back(make_k_eq(1));
			check_k_filter(std::move(ok_not), true);
		}
		{
			auto ok_try = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, LogicalType::BOOLEAN);
			ok_try->GetChildrenMutable().push_back(make_k_eq(1));
			check_k_filter(std::move(ok_try), true);
		}
		{
			auto ok_coalesce =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::INTEGER);
			ok_coalesce->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			ok_coalesce->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
			check_k_filter(wrap_is_null(std::move(ok_coalesce)), true);
		}
		for (const auto op_type : vector<ExpressionType> {ExpressionType::COMPARE_IN, ExpressionType::COMPARE_NOT_IN}) {
			auto ok_in = make_uniq<BoundOperatorExpression>(op_type, LogicalType::BOOLEAN);
			ok_in->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			ok_in->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			ok_in->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(3)));
			check_k_filter(std::move(ok_in), true);
		}
		{
			auto ok_not_null =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
			ok_not_null->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_k_filter(std::move(ok_not_null), true);
		}

		// BOUND_CASE negative cases: mismatched then_expr (LIST(INT) vs INT), mismatched else_expr, non-BOOLEAN
		// when_expr, and empty case_checks.
		{
			auto bad_then = make_uniq<BoundCaseExpression>(LogicalType::INTEGER);
			BoundCaseCheck check;
			check.when_expr = make_k_eq(1);
			check.then_expr = make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::INTEGER, {}));
			bad_then->CaseChecksMutable().push_back(std::move(check));
			bad_then->ElseMutable() = make_uniq<BoundConstantExpression>(Value::INTEGER(0));
			check_k_filter(wrap_is_null(std::move(bad_then)), false);
		}
		{
			auto bad_else =
			    make_uniq<BoundCaseExpression>(make_k_eq(1), make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			                                   make_uniq<BoundConstantExpression>(Value("not_bool")));
			check_k_filter(std::move(bad_else), false);
		}
		{
			auto bad_when = make_uniq<BoundCaseExpression>(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                               make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			                                               make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
			check_k_filter(std::move(bad_when), false);
		}
		{
			auto empty_checks = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
			empty_checks->ElseMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			check_k_filter(std::move(empty_checks), false);
		}

		// BOUND_CONJUNCTION negative cases: non-BOOLEAN child, non-BOOLEAN return type, invalid ExpressionType.
		{
			auto bad_child =
			    make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, make_k_eq(1),
			                                          make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_k_filter(std::move(bad_child), false);
		}
		{
			auto bad_ret =
			    make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, make_k_eq(1), make_k_eq(2));
			bad_ret->SetReturnType(LogicalType::INTEGER);
			check_k_filter(wrap_is_null(std::move(bad_ret)), false, false);
		}
		{
			auto bad_type =
			    make_uniq<BoundConjunctionExpression>(ExpressionType::OPERATOR_NOT, make_k_eq(1), make_k_eq(2));
			check_k_filter(std::move(bad_type), false);
		}

		// BOUND_OPERATOR negative cases.
		// COALESCE mismatched child type.
		{
			auto bad_coalesce =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::INTEGER);
			bad_coalesce->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			bad_coalesce->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value("bad")));
			check_k_filter(wrap_is_null(std::move(bad_coalesce)), false);
		}
		// IS_NULL with 2 children and with non-BOOLEAN return type.
		{
			auto two_is_null =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			two_is_null->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			two_is_null->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			check_k_filter(std::move(two_is_null), false);
		}
		{
			auto bad_ret_is_null =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::INTEGER);
			bad_ret_is_null->GetChildrenMutable().push_back(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_k_filter(wrap_is_null(std::move(bad_ret_is_null)), false);
		}
		// OPERATOR_NOT with non-BOOLEAN child, 2 children, and non-BOOLEAN return type.
		{
			auto bad_not_child = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			bad_not_child->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_k_filter(std::move(bad_not_child), false);
		}
		{
			auto two_not = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			two_not->GetChildrenMutable().push_back(make_k_eq(1));
			two_not->GetChildrenMutable().push_back(make_k_eq(2));
			check_k_filter(std::move(two_not), false);
		}
		{
			auto bad_ret_not = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::INTEGER);
			bad_ret_not->GetChildrenMutable().push_back(make_k_eq(1));
			check_k_filter(wrap_is_null(std::move(bad_ret_not)), false);
		}
		// OPERATOR_TRY with mismatched child type and with 2 children.
		{
			auto bad_try_type = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, LogicalType::BOOLEAN);
			bad_try_type->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_k_filter(std::move(bad_try_type), false);
		}
		{
			auto two_try = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, LogicalType::BOOLEAN);
			two_try->GetChildrenMutable().push_back(make_k_eq(1));
			two_try->GetChildrenMutable().push_back(make_k_eq(2));
			check_k_filter(std::move(two_try), false);
		}
		// COMPARE_IN / COMPARE_NOT_IN with < 2 children, mismatched child type, and non-BOOLEAN return type.
		{
			auto unary_in = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
			unary_in->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_k_filter(std::move(unary_in), false);
		}
		{
			auto bad_in_type = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
			bad_in_type->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			bad_in_type->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value("bad")));
			check_k_filter(std::move(bad_in_type), false);
		}
		{
			auto bad_not_in_ret =
			    make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_NOT_IN, LogicalType::INTEGER);
			bad_not_in_ret->GetChildrenMutable().push_back(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			bad_not_in_ret->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			check_k_filter(wrap_is_null(std::move(bad_not_in_ret)), false);
		}
		// Unsupported operator ExpressionType.
		{
			auto unsupported_op =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_UNPACK, LogicalType::BOOLEAN);
			unsupported_op->GetChildrenMutable().push_back(make_k_eq(1));
			check_k_filter(std::move(unsupported_op), false);
		}
	});
}

TEST_CASE("SnapshotScan requires optional filter input to be BoundReferenceExpression(0) (DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][optional_filter_input]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq0 = dir.Path("opt_input_0.parquet");
	const auto pq1 = dir.Path("opt_input_1.parquet");
	Run(con, "COPY (SELECT 1::INT AS k, 10::DECIMAL(4, 0) AS d, [1, 2]::INT[] AS l) TO '" + pq0 + "' (FORMAT parquet)");
	Run(con, "COPY (SELECT 2::INT AS k, 20::DECIMAL(4, 0) AS d, [3, 4]::INT[] AS l) TO '" + pq1 + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
	                MultiFileColumnDefinition("d", LogicalType::DECIMAL(4, 0)),
	                MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER))};
	RegisterLakehouseTable(cluster.Instance(0), "lake_opt_input", spec);

	auto build_frozen_scan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_single_col = [&](const string &sql, unique_ptr<Expression> expr, bool expect_ok,
		                            bool also_wire = true) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen_scan(sql, phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			if (expect_ok) {
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
			} else {
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
		};

		const auto dec4 = LogicalType::DECIMAL(4, 0);
		const auto dec18 = LogicalType::DECIMAL(18, 0);
		const auto list_int = LogicalType::LIST(LogicalType::INTEGER);
		const auto list_varchar = LogicalType::LIST(LogicalType::VARCHAR);

		auto make_dec18_gt = [&]() {
			return BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(dec18, 0),
			    make_uniq<BoundConstantExpression>(Value::DECIMAL(int64_t(5), 18, 0)));
		};
		auto make_dec4_gt = [&]() {
			return BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(dec4, 0),
			    make_uniq<BoundConstantExpression>(Value::DECIMAL(int16_t(5), 4, 0)));
		};

		// Crafted OptionalFilter and SelectivityOptionalFilter with BoundConstant(DECIMAL(18, 0)) child on a
		// DECIMAL(4, 0) column must be rejected before EvaluateWithConstant can unwrap children[0].
		for (const bool selectivity : {false, true}) {
			auto wrapper = selectivity
			                   ? CreateSelectivityOptionalFilterExpression(make_dec18_gt(), dec18, 0.5f, idx_t(0))
			                   : CreateOptionalFilterExpression(make_dec18_gt(), dec18);
			wrapper->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    make_uniq<BoundConstantExpression>(Value::DECIMAL(int64_t(10), 18, 0));
			check_single_col("SELECT d FROM lake_opt_input()", std::move(wrapper), false, true);
		}

		// Crafted OptionalFilter and SelectivityOptionalFilter with CAST(BoundRef(DECIMAL(4, 0), 0) AS DECIMAL(18, 0))
		// child and matching BoundRef(DECIMAL(18, 0), 0) in child_filter_expr must also be rejected.
		for (const bool selectivity : {false, true}) {
			auto wrapper = selectivity
			                   ? CreateSelectivityOptionalFilterExpression(make_dec18_gt(), dec18, 0.5f, idx_t(0))
			                   : CreateOptionalFilterExpression(make_dec18_gt(), dec18);
			wrapper->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    BoundCastExpression::AddCastToType(*con.context, make_uniq<BoundReferenceExpression>(dec4, 0), dec18);
			check_single_col("SELECT d FROM lake_opt_input()", std::move(wrapper), false, true);
		}

		// Crafted OptionalFilter with BoundConstant(LIST(VARCHAR)) child on a LIST(INTEGER) column must be rejected.
		{
			auto child_not_null =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
			child_not_null->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(list_varchar, 0));
			auto wrapper = CreateOptionalFilterExpression(std::move(child_not_null), list_varchar);
			wrapper->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::VARCHAR, {}));
			check_single_col("SELECT l FROM lake_opt_input()", std::move(wrapper), false, true);
		}

		// OptionalFilter with BoundReferenceExpression(index == 1) in a multi-column filter must be rejected.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen_scan("SELECT k, d FROM lake_opt_input()", phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			auto wrapper = CreateOptionalFilterExpression(make_dec4_gt(), dec4);
			wrapper->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    make_uniq<BoundReferenceExpression>(dec4, 1);
			scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
			    std::move(wrapper), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// OptionalFilter with valid BoundRef(DECIMAL(4, 0), 0) child but mismatched BoundRef(DECIMAL(18, 0), 0) in
		// optional_child must be rejected by the inner optional reference check.
		{
			auto wrapper = CreateOptionalFilterExpression(make_dec18_gt(), dec4);
			check_single_col("SELECT d FROM lake_opt_input()", std::move(wrapper), false, true);
		}

		// OptionalFilter with non-BOOLEAN return type must be rejected.
		{
			auto wrapper = CreateOptionalFilterExpression(make_dec4_gt(), dec4);
			wrapper->SetReturnType(LogicalType::INTEGER);
			auto is_null_op =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			is_null_op->GetChildrenMutable().push_back(std::move(wrapper));
			check_single_col("SELECT d FROM lake_opt_input()", std::move(is_null_op), false, false);
		}

		// Positive controls: valid BoundRef(DECIMAL(4, 0), 0) optional, selectivity-optional, and nested optional
		// filters pass validation and constant evaluation.
		for (const bool selectivity : {false, true}) {
			auto wrapper = selectivity ? CreateSelectivityOptionalFilterExpression(make_dec4_gt(), dec4, 0.5f, idx_t(6))
			                           : CreateOptionalFilterExpression(make_dec4_gt(), dec4);
			ExpressionFilter eval_filter(wrapper->Copy());
			REQUIRE(eval_filter.EvaluateWithConstant(*con.context, Value::DECIMAL(int16_t(10), 4, 0)));
			REQUIRE_FALSE(eval_filter.EvaluateWithConstant(*con.context, Value::DECIMAL(int16_t(2), 4, 0)));
			check_single_col("SELECT d FROM lake_opt_input()", std::move(wrapper), true, true);
		}
		{
			auto inner = CreateOptionalFilterExpression(make_dec4_gt(), dec4);
			auto outer = CreateOptionalFilterExpression(std::move(inner), dec4);
			check_single_col("SELECT d FROM lake_opt_input()", std::move(outer), true, true);
		}
	});
}

TEST_CASE("SnapshotScan validates dynamic, bloom, and prefix-range table filters and TopN pushdown (DSK-SOURCE-018, "
          "DSK-IR-009)",
          "[lakehouse][hardening][dynamic_filter]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq0 = dir.Path("dyn_filter_0.parquet");
	const auto pq1 = dir.Path("dyn_filter_1.parquet");
	Run(con, "COPY (SELECT i::INT AS k, (i * 10)::BIGINT AS b, (i % 100)::DECIMAL(4, 0) AS d, "
	         "CASE WHEN i = 0 THEN NULL ELSE printf('v%04d', i) END AS s "
	         "FROM range(0, 50) t(i)) TO '" +
	             pq0 + "' (FORMAT parquet)");
	Run(con, "COPY (SELECT i::INT AS k, (i * 10)::BIGINT AS b, (i % 100)::DECIMAL(4, 0) AS d, "
	         "CASE WHEN i = 50 THEN NULL ELSE printf('v%04d', i) END AS s "
	         "FROM range(50, 100) t(i)) TO '" +
	             pq1 + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
	                MultiFileColumnDefinition("b", LogicalType::BIGINT),
	                MultiFileColumnDefinition("d", LogicalType::DECIMAL(4, 0)),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR)};
	RegisterLakehouseTable(cluster.Instance(0), "lake_dyn_filter", spec);

	// End-to-end distributed TopN positive controls exercising dynamic filter pushdown across ASC, DESC, NULLS FIRST,
	// VARCHAR, multi-key ties, and widened sort-key casts.
	for (const auto &sql : vector<string> {
	         "SELECT k, s FROM lake_dyn_filter() ORDER BY k ASC LIMIT 5",
	         "SELECT k, s FROM lake_dyn_filter() ORDER BY k DESC LIMIT 5",
	         "SELECT s FROM lake_dyn_filter() ORDER BY s ASC NULLS FIRST LIMIT 5",
	         "SELECT k, s FROM lake_dyn_filter() ORDER BY s ASC NULLS FIRST, k ASC LIMIT 6",
	         "SELECT k, s FROM lake_dyn_filter() ORDER BY s DESC NULLS LAST LIMIT 5",
	         "SELECT k, b FROM lake_dyn_filter() ORDER BY d ASC, k DESC LIMIT 5",
	         "SELECT CAST(k AS BIGINT) AS bk, s FROM lake_dyn_filter() ORDER BY bk ASC LIMIT 5",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	auto build_frozen_plan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_single_col = [&](const string &sql, unique_ptr<Expression> expr, bool expect_ok,
		                            bool also_wire = true) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen_plan(sql, phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			if (expect_ok) {
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
			} else {
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
		};

		// Verify a real TopN plan generates a shared DynamicFilterData linked to DynamicFilterScalarFun, and that
		// clearing children of DynamicFilterScalarFun on the wire plan is rejected by both ValidateDecodedSnapshotScan
		// and DecodePlan.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen_plan("SELECT k FROM lake_dyn_filter() ORDER BY k ASC LIMIT 3", phys);
			REQUIRE(phys->Root().type == PhysicalOperatorType::TOP_N);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			REQUIRE(scan.table_filters != nullptr);
			BoundFunctionExpression *dyn_fn = nullptr;
			for (auto &entry : *scan.table_filters) {
				auto &ef = entry.Filter().Cast<ExpressionFilter>();
				if (ef.expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
				    ef.expr->Cast<BoundFunctionExpression>().Function().GetName() == OptionalFilterScalarFun::NAME) {
					auto &opt_data =
					    ef.expr->Cast<BoundFunctionExpression>().BindInfoMutable()->Cast<OptionalFilterFunctionData>();
					if (opt_data.child_filter_expr &&
					    opt_data.child_filter_expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
					    opt_data.child_filter_expr->Cast<BoundFunctionExpression>().Function().GetName() ==
					        DynamicFilterScalarFun::NAME) {
						dyn_fn = &opt_data.child_filter_expr->Cast<BoundFunctionExpression>();
					}
				}
			}
			REQUIRE(dyn_fn != nullptr);
			// Positive control: unmodified TopN + DynamicFilter plan round-trips cleanly.
			REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
			{
				const auto ok_encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, ok_encoded, restored));
			}
			// Malicious mutation: 0-child DynamicFilterScalarFun sharing live TopN DynamicFilterData.
			dyn_fn->GetChildrenMutable().clear();
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			const auto bad_encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, bad_encoded, restored), SerializationException);
		}

		// PhysicalTopN dynamic_filter invariants on wire plans: empty orders, null first order expression, and
		// mismatched first order expression type must be rejected by DecodePlan.
		{
			unique_ptr<PhysicalPlan> phys;
			build_frozen_plan("SELECT k FROM lake_dyn_filter() ORDER BY k ASC LIMIT 3", phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			top_n.orders.clear();
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			unique_ptr<PhysicalPlan> phys;
			build_frozen_plan("SELECT k FROM lake_dyn_filter() ORDER BY k ASC LIMIT 3", phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			top_n.orders[0].expression.reset();
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			unique_ptr<PhysicalPlan> phys;
			build_frozen_plan("SELECT k FROM lake_dyn_filter() ORDER BY k ASC LIMIT 3", phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			top_n.orders[0].expression = BoundCastExpression::AddCastToType(
			    *con.context, std::move(top_n.orders[0].expression), LogicalType::BIGINT);
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			unique_ptr<PhysicalPlan> phys;
			build_frozen_plan("SELECT s FROM lake_dyn_filter() ORDER BY s ASC LIMIT 3", phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			top_n.orders[0].expression = BoundCastExpression::AddCastToType(
			    *con.context, std::move(top_n.orders[0].expression), LogicalType::VARCHAR_COLLATION("POSIX"));
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
		}
		{
			unique_ptr<PhysicalPlan> phys;
			build_frozen_plan("SELECT s FROM lake_dyn_filter() ORDER BY s ASC LIMIT 3", phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			top_n.orders[0].expression = BoundCastExpression::AddCastToType(
			    *con.context, std::move(top_n.orders[0].expression), LogicalType::BLOB);
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Positive controls for DynamicFilterScalarFun: all 6 comparison types, null filter_data, cast-chain child,
		// and VARCHAR with collation.
		for (const auto cmp : vector<ExpressionType> {
		         ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_NOTEQUAL, ExpressionType::COMPARE_LESSTHAN,
		         ExpressionType::COMPARE_LESSTHANOREQUALTO, ExpressionType::COMPARE_GREATERTHAN,
		         ExpressionType::COMPARE_GREATERTHANOREQUALTO}) {
			auto fd = make_shared_ptr<DynamicFilterData>(cmp, Value::INTEGER(5));
			check_single_col("SELECT k FROM lake_dyn_filter()", CreateDynamicFilterExpression(fd, LogicalType::INTEGER),
			                 true, true);
		}
		{
			check_single_col("SELECT k FROM lake_dyn_filter()",
			                 CreateDynamicFilterExpression(nullptr, LogicalType::INTEGER), true, true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(50));
			auto cast_input = BoundCastExpression::AddCastToType(
			    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::BIGINT);
			check_single_col("SELECT k FROM lake_dyn_filter()",
			                 CreateDynamicFilterExpression(fd, LogicalType::BIGINT, std::move(cast_input)), true, true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value("v0010"));
			auto collated_input = BoundCastExpression::AddCastToType(
			    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0),
			    LogicalType::VARCHAR_COLLATION("POSIX"));
			check_single_col(
			    "SELECT s FROM lake_dyn_filter()",
			    CreateDynamicFilterExpression(fd, LogicalType::VARCHAR_COLLATION("POSIX"), std::move(collated_input)),
			    true, true);
		}

		// Negative cases for DynamicFilterScalarFun: 0-child, 2-child, null child, non-BOOLEAN return, null BindInfo,
		// unsupported comparison_type, malformed constant type, constant type mismatch, and malformed constant value.
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto zero_child = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			zero_child->Cast<BoundFunctionExpression>().GetChildrenMutable().clear();
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(zero_child), false, true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto two_child = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			two_child->Cast<BoundFunctionExpression>().GetChildrenMutable().push_back(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(two_child), false, false);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto null_child = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			null_child->Cast<BoundFunctionExpression>().GetChildrenMutable()[0].reset();
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(null_child), false, false);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto bad_ret = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			bad_ret->SetReturnType(LogicalType::INTEGER);
			auto is_null_op =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			is_null_op->GetChildrenMutable().push_back(std::move(bad_ret));
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(is_null_op), false, false);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto null_bind = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			null_bind->Cast<BoundFunctionExpression>().BindInfoMutable().reset();
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(null_bind), false, false);
		}
		for (const auto bad_cmp : vector<ExpressionType> {ExpressionType::COMPARE_DISTINCT_FROM,
		                                                  ExpressionType::OPERATOR_IS_NULL, ExpressionType::INVALID}) {
			auto fd = make_shared_ptr<DynamicFilterData>(bad_cmp, Value::INTEGER(5));
			check_single_col("SELECT k FROM lake_dyn_filter()", CreateDynamicFilterExpression(fd, LogicalType::INTEGER),
			                 false, true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value(LogicalType::ANY));
			check_single_col("SELECT k FROM lake_dyn_filter()", CreateDynamicFilterExpression(fd, LogicalType::INTEGER),
			                 false, true);
		}
		{
			const LogicalType bad_array(LogicalTypeId::ARRAY, make_uniq<ArrayTypeInfo>(LogicalType::INTEGER, 0));
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value(bad_array));
			check_single_col("SELECT k FROM lake_dyn_filter()", CreateDynamicFilterExpression(fd, LogicalType::INTEGER),
			                 false, true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(5));
			check_single_col("SELECT k FROM lake_dyn_filter()", CreateDynamicFilterExpression(fd, LogicalType::INTEGER),
			                 false, true);
		}
		{
			auto fd =
			    make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::DECIMAL(int64_t(5), 18, 0));
			check_single_col("SELECT d FROM lake_dyn_filter()",
			                 CreateDynamicFilterExpression(fd, LogicalType::DECIMAL(4, 0)), false, true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value("abc"));
			auto blob_input = BoundCastExpression::AddCastToType(
			    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0), LogicalType::BLOB);
			check_single_col("SELECT s FROM lake_dyn_filter()",
			                 CreateDynamicFilterExpression(fd, LogicalType::BLOB, std::move(blob_input)), false, true);
		}
		{
			auto fd =
			    make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::BIGNUM(string("\x01", 1)));
			auto bignum_input = BoundCastExpression::AddCastToType(
			    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::BIGNUM);
			check_single_col("SELECT k FROM lake_dyn_filter()",
			                 CreateDynamicFilterExpression(fd, LogicalType::BIGNUM, std::move(bignum_input)), false,
			                 false);
		}

		// Positive and negative cases for BloomFilterScalarFun and PrefixRangeScalarFun.
		auto make_bf = [&](const LogicalType &arg_type, const LogicalType &key_type, idx_t vectors_to_check) {
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundReferenceExpression>(arg_type, 0));
			return make_uniq<BoundFunctionExpression>(
			    BoundScalarFunction(BloomFilterScalarFun::GetFunction(arg_type)), std::move(args),
			    make_uniq<BloomFilterFunctionData>(shared_ptr<const BloomFilter>(), false, "k", key_type, 0.5f,
			                                       vectors_to_check));
		};
		auto make_prf = [&](const LogicalType &arg_type, const LogicalType &key_type, idx_t vectors_to_check) {
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundReferenceExpression>(arg_type, 0));
			return make_uniq<BoundFunctionExpression>(
			    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(arg_type)), std::move(args),
			    make_uniq<PrefixRangeFunctionData>(nullptr, true, "k", key_type, 0.5f, vectors_to_check));
		};

		// Positive controls (direct + wire round-trip, including cast-chain child).
		check_single_col("SELECT k FROM lake_dyn_filter()", make_bf(LogicalType::INTEGER, LogicalType::INTEGER, 6),
		                 true, true);
		check_single_col("SELECT k FROM lake_dyn_filter()", make_prf(LogicalType::INTEGER, LogicalType::INTEGER, 6),
		                 true, true);
		{
			auto bf_cast = make_bf(LogicalType::BIGINT, LogicalType::BIGINT, 0);
			bf_cast->GetChildrenMutable()[0] = BoundCastExpression::AddCastToType(
			    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::BIGINT);
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(bf_cast), true, true);
		}
		{
			auto prf_cast = make_prf(LogicalType::BIGINT, LogicalType::BIGINT, 0);
			prf_cast->GetChildrenMutable()[0] = BoundCastExpression::AddCastToType(
			    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::BIGINT);
			check_single_col("SELECT k FROM lake_dyn_filter()", std::move(prf_cast), true, true);
		}

		// Negative cases for BloomFilterScalarFun and PrefixRangeScalarFun.
		for (const bool is_prf : {false, true}) {
			auto make_rf = [&](const LogicalType &arg_type, const LogicalType &key_type, idx_t n_vec) {
				return is_prf ? make_prf(arg_type, key_type, n_vec) : make_bf(arg_type, key_type, n_vec);
			};
			// 0-child (direct + wire).
			{
				auto zero = make_rf(LogicalType::INTEGER, LogicalType::INTEGER, 0);
				zero->GetChildrenMutable().clear();
				check_single_col("SELECT k FROM lake_dyn_filter()", std::move(zero), false, true);
			}
			// 2-child.
			{
				auto two = make_rf(LogicalType::INTEGER, LogicalType::INTEGER, 0);
				two->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
				check_single_col("SELECT k FROM lake_dyn_filter()", std::move(two), false, false);
			}
			// Null child.
			{
				auto null_child = make_rf(LogicalType::INTEGER, LogicalType::INTEGER, 0);
				null_child->GetChildrenMutable()[0].reset();
				check_single_col("SELECT k FROM lake_dyn_filter()", std::move(null_child), false, false);
			}
			// Non-BOOLEAN return type.
			{
				auto bad_ret = make_rf(LogicalType::INTEGER, LogicalType::INTEGER, 0);
				bad_ret->SetReturnType(LogicalType::INTEGER);
				auto is_null_op =
				    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
				is_null_op->GetChildrenMutable().push_back(std::move(bad_ret));
				check_single_col("SELECT k FROM lake_dyn_filter()", std::move(is_null_op), false, false);
			}
			// Null BindInfo.
			{
				auto null_bind = make_rf(LogicalType::INTEGER, LogicalType::INTEGER, 0);
				null_bind->BindInfoMutable().reset();
				check_single_col("SELECT k FROM lake_dyn_filter()", std::move(null_bind), false, false);
			}
			// n_vectors_to_check >= 10.
			{
				check_single_col("SELECT k FROM lake_dyn_filter()",
				                 make_rf(LogicalType::INTEGER, LogicalType::INTEGER, 10), false, false);
			}
			// Malformed key_type.
			{
				check_single_col("SELECT k FROM lake_dyn_filter()", make_rf(LogicalType::INTEGER, LogicalType::ANY, 0),
				                 false, false);
			}
		}
	});
}

TEST_CASE("Distributed TopN dynamic filter pushdown supports SQLNULL, JSON, and aliased columns (DSK-SOURCE-018, "
          "DSK-IR-009)",
          "[lakehouse][hardening][topn_aliased_sqlnull]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq0 = dir.Path("topn_types_0.parquet");
	const auto pq1 = dir.Path("topn_types_1.parquet");
	Run(con, "COPY (SELECT NULL AS n, i::INT AS k, (i % 100)::DECIMAL(4, 0) AS d, "
	         "printf('{\"id\":\"%04d\"}', i) AS j "
	         "FROM range(0, 200) t(i)) TO '" +
	             pq0 + "' (FORMAT parquet, ROW_GROUP_SIZE 50)");
	Run(con, "COPY (SELECT NULL AS n, i::INT AS k, (i % 100)::DECIMAL(4, 0) AS d, "
	         "printf('{\"id\":\"%04d\"}', i) AS j "
	         "FROM range(200, 400) t(i)) TO '" +
	             pq1 + "' (FORMAT parquet, ROW_GROUP_SIZE 50)");

	// Plain read_parquet with an all-NULL (SQLNULL) column must succeed under distributed TopN (both single-key and
	// multi-key tie-breaker orders).
	for (const auto &sql : vector<string> {
	         "SELECT n FROM read_parquet(['" + pq0 + "', '" + pq1 + "']) ORDER BY n LIMIT 5",
	         "SELECT n, k FROM read_parquet(['" + pq0 + "', '" + pq1 + "']) ORDER BY n ASC, k ASC LIMIT 5",
	         "SELECT n, k FROM read_parquet(['" + pq0 + "', '" + pq1 + "']) ORDER BY n DESC, k DESC LIMIT 5",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq0), OpenFileInfo(pq1)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("n", LogicalType::SQLNULL),
	                MultiFileColumnDefinition("k", LogicalType(LogicalType::INTEGER).WithAlias("my_int")),
	                MultiFileColumnDefinition("d", LogicalType::DECIMAL(4, 0).WithAlias("my_dec")),
	                MultiFileColumnDefinition("j", LogicalType::JSON())};
	RegisterLakehouseTable(cluster.Instance(0), "lake_topn_types", spec);

	for (const auto &sql : vector<string> {
	         "SELECT n FROM lake_topn_types() ORDER BY n LIMIT 5",
	         "SELECT n, k FROM lake_topn_types() ORDER BY n ASC, k ASC LIMIT 5",
	         "SELECT k FROM lake_topn_types() ORDER BY k ASC LIMIT 5",
	         "SELECT k FROM lake_topn_types() ORDER BY k DESC LIMIT 5",
	         "SELECT d FROM lake_topn_types() ORDER BY d ASC, k ASC LIMIT 5",
	         "SELECT j FROM lake_topn_types() ORDER BY j ASC LIMIT 5",
	         "SELECT j FROM lake_topn_types() ORDER BY j DESC LIMIT 5",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	// Direct validation of initialized vs uninitialized DynamicFilterData compatibility on SQLNULL, JSON, and aliased
	// columns.
	auto build_frozen = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_direct = [&](const string &sql, unique_ptr<Expression> expr, bool expect_ok) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen(sql, phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			if (expect_ok) {
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
			} else {
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
		};

		// Uninitialized unaliased constant is accepted on JSON, aliased INT, and SQLNULL.
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value(""));
			check_direct("SELECT j FROM lake_topn_types()", CreateDynamicFilterExpression(fd, LogicalType::JSON()),
			             true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(0));
			check_direct("SELECT k FROM lake_topn_types()",
			             CreateDynamicFilterExpression(fd, LogicalType(LogicalType::INTEGER).WithAlias("my_int")),
			             true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(0));
			check_direct("SELECT n FROM lake_topn_types()", CreateDynamicFilterExpression(fd, LogicalType::SQLNULL),
			             true);
		}

		// Initialized unaliased constant must be rejected on JSON, aliased INT, and SQLNULL, while an initialized
		// constant with the exact aliased type succeeds.
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value(""));
			fd->SetValue(Value("{\"id\":\"0010\"}"));
			check_direct("SELECT j FROM lake_topn_types()", CreateDynamicFilterExpression(fd, LogicalType::JSON()),
			             false);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value(""));
			fd->SetValue(Value("{\"id\":\"0010\"}").WithType(LogicalType::JSON()));
			check_direct("SELECT j FROM lake_topn_types()", CreateDynamicFilterExpression(fd, LogicalType::JSON()),
			             true);
		}
		{
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(0));
			fd->SetValue(Value::INTEGER(5));
			check_direct("SELECT k FROM lake_topn_types()",
			             CreateDynamicFilterExpression(fd, LogicalType(LogicalType::INTEGER).WithAlias("my_int")),
			             false);
			check_direct("SELECT n FROM lake_topn_types()", CreateDynamicFilterExpression(fd, LogicalType::SQLNULL),
			             false);
		}
		// Mismatched alias on constant_type must always be rejected (even uninitialized).
		{
			auto fd = make_shared_ptr<DynamicFilterData>(
			    ExpressionType::COMPARE_LESSTHAN,
			    Value::INTEGER(0).WithType(LogicalType(LogicalType::INTEGER).WithAlias("other")));
			check_direct("SELECT k FROM lake_topn_types()",
			             CreateDynamicFilterExpression(fd, LogicalType(LogicalType::INTEGER).WithAlias("my_int")),
			             false);
		}
	});
}

TEST_CASE("DecodePlan enforces shared DynamicFilterData type agreement and non-snapshot TopN/scan invariants "
          "(DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][dynamic_filter_shared]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq_path = dir.Path("shared_dyn_filter.parquet");
	Run(con, "COPY (SELECT printf('{\"id\":\"%04d\"}', i) AS j, printf('s%04d', i) AS s, "
	         "i::INT AS k, i::INT AS a, NULL AS n "
	         "FROM range(0, 200) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 50)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq_path)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("j", LogicalType::JSON()),
	                MultiFileColumnDefinition("s", LogicalType::VARCHAR),
	                MultiFileColumnDefinition("k", LogicalType::INTEGER),
	                MultiFileColumnDefinition("a", LogicalType(LogicalType::INTEGER).WithAlias("my_int")),
	                MultiFileColumnDefinition("n", LogicalType::SQLNULL)};
	RegisterLakehouseTable(cluster.Instance(0), "lake_shared_dyn", spec);

	auto build_plan = [&](const string &sql, bool freeze_snapshot,
	                      unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		if (freeze_snapshot) {
			FrozenSnapshotScan frozen;
			string obstacle;
			REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
			scan->function = frozen.function;
			auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
			scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		}
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		// Crafted plan bridging a VARCHAR TopN producer and a JSON DynamicFilterScalarFun consumer via a shared
		// DynamicFilterData must be rejected at DecodePlan before StringStats::CheckZonemap can assert.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT j, s FROM lake_shared_dyn() ORDER BY s ASC LIMIT 3", true, phys);
			REQUIRE(phys->Root().type == PhysicalOperatorType::TOP_N);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
			        CreateDynamicFilterExpression(top_n.dynamic_filter, LogicalType::JSON()), LogicalType::JSON())));
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Same alias-mismatch bridge for INTEGER TopN producer -> aliased my_int consumer.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT a, k FROM lake_shared_dyn() ORDER BY k ASC LIMIT 3", true, phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			const auto aliased_int = LogicalType(LogicalType::INTEGER).WithAlias("my_int");
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
			        CreateDynamicFilterExpression(top_n.dynamic_filter, aliased_int), aliased_int)));
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Same bridge for INTEGER TopN producer -> SQLNULL consumer.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT n, k FROM lake_shared_dyn() ORDER BY k ASC LIMIT 3", true, phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
			        CreateDynamicFilterExpression(top_n.dynamic_filter, LogicalType::SQLNULL), LogicalType::SQLNULL)));
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Dual scan consumers sharing a DynamicFilterData with mismatched types (JSON vs VARCHAR) without a TopN.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT j, s FROM lake_shared_dyn()", true, phys);
			auto shared_fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value(""));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateDynamicFilterExpression(shared_fd, LogicalType::JSON())));
			scan.table_filters->PushFilter(
			    ProjectionIndex(1),
			    make_uniq<ExpressionFilter>(CreateDynamicFilterExpression(shared_fd, LogicalType::VARCHAR)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Non-snapshot read_parquet + PhysicalTopN positive control and negative mutations (comparison_type, malformed
		// constant type, 0-child DynamicFilterScalarFun, multi-column/selectivity-optional dynamic filter, deep tree).
		const string parquet_topn_sql = "SELECT k FROM read_parquet('" + pq_path + "') ORDER BY k ASC LIMIT 3";
		{
			unique_ptr<PhysicalPlan> phys;
			build_plan(parquet_topn_sql, false, phys);
			REQUIRE(phys->Root().type == PhysicalOperatorType::TOP_N);
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
		}
		for (const auto bad_cmp :
		     vector<ExpressionType> {ExpressionType::INVALID, ExpressionType::COMPARE_DISTINCT_FROM}) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan(parquet_topn_sql, false, phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			top_n.dynamic_filter->comparison_type = bad_cmp;
			scan.table_filters.reset();
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan(parquet_topn_sql, false, phys);
			auto &top_n = phys->Root().Cast<PhysicalTopN>();
			REQUIRE(top_n.dynamic_filter != nullptr);
			{
				annotated_lock_guard<annotated_shared_mutex> guard(top_n.dynamic_filter->lock);
				top_n.dynamic_filter->constant = Value(LogicalType::ANY);
			}
			scan.table_filters.reset();
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", false, phys);
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto zero_child = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			zero_child->Cast<BoundFunctionExpression>().GetChildrenMutable().clear();
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(zero_child)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			// Invalid dynamic filter nested inside SelectivityOptionalFilter and multi-column filter on read_parquet.
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k, s FROM read_parquet('" + pq_path + "')", false, phys);
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_DISTINCT_FROM, Value::INTEGER(5));
			auto sel_opt = CreateSelectivityOptionalFilterExpression(
			    CreateDynamicFilterExpression(fd, LogicalType::INTEGER), LogicalType::INTEGER, 0.5f, idx_t(6));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
			    std::move(sel_opt), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			// DynamicFilterScalarFun inside CASE / OPERATOR_NOT on non-snapshot read_parquet scan must be rejected.
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", false, phys);
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5));
			auto case_expr = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
			BoundCaseCheck check;
			check.when_expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			check.then_expr = CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
			case_expr->CaseChecksMutable().push_back(std::move(check));
			case_expr->ElseMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
			auto not_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			not_op->GetChildrenMutable().push_back(std::move(case_expr));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(not_op)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			// SelectivityOptionalFilter in Execute context on non-snapshot read_parquet scan must be rejected.
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", false, phys);
			auto cmp = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
			                                             make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                             make_uniq<BoundConstantExpression>(Value::INTEGER(5)));
			auto sel_opt =
			    CreateSelectivityOptionalFilterExpression(std::move(cmp), LogicalType::INTEGER, 0.5f, idx_t(6));
			auto not_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			not_op->GetChildrenMutable().push_back(std::move(sel_opt));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(not_op)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			// Positive control: CASE with plain comparison on non-snapshot read_parquet scan passes DecodePlan.
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", false, phys);
			auto case_expr = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
			BoundCaseCheck check;
			check.when_expr = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(5)));
			check.then_expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			case_expr->CaseChecksMutable().push_back(std::move(check));
			case_expr->ElseMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(case_expr)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
		}
		{
			// Overly deep filter expression on non-snapshot read_parquet scan is bounded.
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", false, phys);
			unique_ptr<Expression> expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			for (idx_t i = 0; i < 70; i++) {
				auto conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				conj->GetChildrenMutable().push_back(std::move(expr));
				conj->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
				expr = std::move(conj);
			}
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
	});
}

TEST_CASE("SnapshotScan rejects select-only internal table filter functions outside selection context (DSK-SOURCE-018, "
          "DSK-IR-009)",
          "[lakehouse][hardening][select_only_filter]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq_path = dir.Path("select_only_filter.parquet");
	Run(con, "COPY (SELECT i::INT AS k, (i % 2 = 0) AS b, [i::INT, (i + 1)::INT] AS l "
	         "FROM range(0, 20) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet)");

	auto spec = make_shared_ptr<LakehouseTableSpec>();
	spec->files = {OpenFileInfo(pq_path)};
	spec->mapping = MultiFileColumnMappingMode::BY_NAME;
	spec->schema = {MultiFileColumnDefinition("k", LogicalType::INTEGER),
	                MultiFileColumnDefinition("b", LogicalType::BOOLEAN),
	                MultiFileColumnDefinition("l", LogicalType::LIST(LogicalType::INTEGER))};
	RegisterLakehouseTable(cluster.Instance(0), "lake_select_only", spec);

	auto build_frozen = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE(TryFreezeSnapshotScan(*con.context, *scan, frozen, obstacle));
		scan->function = frozen.function;
		auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
		scan->bind_data = MakeSnapshotBindData(frozen, part_list);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_single_col = [&](const string &sql, unique_ptr<Expression> expr, bool expect_ok,
		                            bool also_wire = true) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_frozen(sql, phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			if (expect_ok) {
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
			} else {
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				if (also_wire) {
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
		};

		auto make_k_gt = [&](int32_t v) {
			return BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
			                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                         make_uniq<BoundConstantExpression>(Value::INTEGER(v)));
		};
		auto make_sel_opt = [&]() {
			return CreateSelectivityOptionalFilterExpression(make_k_gt(5), LogicalType::INTEGER, 0.5f, idx_t(6));
		};
		auto make_dyn = [&]() {
			auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(10));
			return CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
		};
		auto make_bf = [&]() {
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			return make_uniq<BoundFunctionExpression>(
			    BoundScalarFunction(BloomFilterScalarFun::GetFunction(LogicalType::INTEGER)), std::move(args),
			    make_uniq<BloomFilterFunctionData>(shared_ptr<const BloomFilter>(), false, "k", LogicalType::INTEGER,
			                                       0.5f, idx_t(6)));
		};
		auto make_prf = [&]() {
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			return make_uniq<BoundFunctionExpression>(
			    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(LogicalType::INTEGER)), std::move(args),
			    make_uniq<PrefixRangeFunctionData>(nullptr, true, "k", LogicalType::INTEGER, 0.5f, idx_t(6)));
		};
		auto make_opt_dyn = [&]() {
			return CreateOptionalFilterExpression(make_dyn(), LogicalType::INTEGER);
		};

		vector<std::function<unique_ptr<Expression>()>> select_only_makers = {make_sel_opt, make_dyn, make_bf, make_prf,
		                                                                      make_opt_dyn};

		for (const auto &maker : select_only_makers) {
			// Positive controls: top-level, inside AND/OR, and inside OptionalFilter at top level.
			check_single_col("SELECT k FROM lake_select_only()", maker(), true, true);
			{
				auto conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				conj->GetChildrenMutable().push_back(make_k_gt(0));
				conj->GetChildrenMutable().push_back(maker());
				check_single_col("SELECT k FROM lake_select_only()", std::move(conj), true, true);
			}
			check_single_col("SELECT k FROM lake_select_only()",
			                 CreateOptionalFilterExpression(maker(), LogicalType::INTEGER), true, true);

			// Negative cases: Execute positions MUST be rejected.
			for (const auto op_type :
			     vector<ExpressionType> {ExpressionType::OPERATOR_IS_NULL, ExpressionType::OPERATOR_IS_NOT_NULL,
			                             ExpressionType::OPERATOR_NOT}) {
				auto op = make_uniq<BoundOperatorExpression>(op_type, LogicalType::BOOLEAN);
				op->GetChildrenMutable().push_back(maker());
				check_single_col("SELECT k FROM lake_select_only()", std::move(op), false, true);
			}
			// COMPARE_EQUAL (fn(k) = true).
			{
				auto eq = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, maker(),
				                                            make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
				check_single_col("SELECT k FROM lake_select_only()", std::move(eq), false, true);
			}
			// OPERATOR_COALESCE (COALESCE(fn(k), false)).
			{
				auto coal = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN);
				coal->GetChildrenMutable().push_back(maker());
				coal->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
				check_single_col("SELECT k FROM lake_select_only()", std::move(coal), false, true);
			}
			// BOUND_CASE when/then/else branches.
			for (const int branch : {0, 1, 2}) {
				auto case_expr = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
				BoundCaseCheck check;
				check.when_expr = branch == 0 ? maker() : make_k_gt(0);
				check.then_expr = branch == 1 ? maker() : make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
				case_expr->CaseChecksMutable().push_back(std::move(check));
				case_expr->ElseMutable() =
				    branch == 2 ? maker() : make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
				check_single_col("SELECT k FROM lake_select_only()", std::move(case_expr), false, true);
			}
			// Conjunction nested under OPERATOR_NOT (Execute context propagates through conjunction).
			{
				auto conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				conj->GetChildrenMutable().push_back(make_k_gt(0));
				conj->GetChildrenMutable().push_back(maker());
				auto not_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
				not_op->GetChildrenMutable().push_back(std::move(conj));
				check_single_col("SELECT k FROM lake_select_only()", std::move(not_op), false, true);
			}
		}

		// Select-only function inside a list_filter lambda body must be rejected.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan =
			    build_frozen("SELECT l FROM lake_select_only() WHERE len(list_filter(l, lambda x: x > 5)) > 0", phys);
			REQUIRE(scan.table_filters != nullptr);
			BoundFunctionExpression *list_filter_fn = nullptr;
			std::function<void(Expression &)> find_lf = [&](Expression &e) {
				if (e.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
					auto &fn = e.Cast<BoundFunctionExpression>();
					if (StringUtil::Lower(fn.Function().GetName().GetIdentifierName()) == "list_filter") {
						list_filter_fn = &fn;
						return;
					}
					for (auto &c : fn.GetChildrenMutable()) {
						if (c) {
							find_lf(*c);
						}
					}
				} else if (e.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
					for (auto &c : e.Cast<BoundConjunctionExpression>().GetChildrenMutable()) {
						if (c) {
							find_lf(*c);
						}
					}
				}
			};
			for (auto &entry : *scan.table_filters) {
				find_lf(*entry.Filter().Cast<ExpressionFilter>().expr);
			}
			REQUIRE(list_filter_fn != nullptr);
			auto &bind_data = list_filter_fn->BindInfoMutable()->Cast<ListLambdaBindData>();
			bind_data.lambda_expr = make_dyn();
			REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
		}

		// Nested DynamicFilterScalarFun as children[0] of an outer DynamicFilterScalarFun must be rejected because
		// function arguments are evaluated in Execute context.
		{
			auto outer_fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_EQUAL, Value::BOOLEAN(true));
			auto inner_fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_EQUAL, Value::BOOLEAN(true));
			auto nested = CreateDynamicFilterExpression(outer_fd, LogicalType::BOOLEAN,
			                                            CreateDynamicFilterExpression(inner_fd, LogicalType::BOOLEAN));
			check_single_col("SELECT b FROM lake_select_only()", std::move(nested), false, true);
		}

		// Positive control: OptionalFilter wrapping a regular comparison IS safe inside OPERATOR_NOT (Execute context)
		// because OptionalFilterFunction has a valid execution callback and EvaluateWithConstant unwraps cleanly.
		{
			auto not_opt = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			not_opt->GetChildrenMutable().push_back(CreateOptionalFilterExpression(make_k_gt(5), LogicalType::INTEGER));
			ExpressionFilter eval_filter(not_opt->Copy());
			REQUIRE_FALSE(eval_filter.EvaluateWithConstant(*con.context, Value::INTEGER(10)));
			REQUIRE(eval_filter.EvaluateWithConstant(*con.context, Value::INTEGER(2)));
			check_single_col("SELECT k FROM lake_select_only()", std::move(not_opt), true, true);
		}
	});
}

TEST_CASE("DecodePlan validates table filter functions across PhysicalFilter and all expression-carrying operators "
          "(DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][decode_plan_operators]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq_path = dir.Path("op_filters.parquet");
	Run(con, "COPY (SELECT printf('s%04d', i) AS s, i::INT AS k, (i % 5)::INT AS g, "
	         "[i::INT, (i + 1)::INT] AS l "
	         "FROM range(0, 100) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 50)");

	auto plan_sql = [&](const string &sql) {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		return PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
	};

	auto find_op = [](PhysicalOperator &root, PhysicalOperatorType target) -> PhysicalOperator * {
		std::function<PhysicalOperator *(PhysicalOperator &)> walk = [&](PhysicalOperator &op) -> PhysicalOperator * {
			if (op.type == target) {
				return &op;
			}
			for (auto &child : op.children) {
				if (auto *found = walk(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		return walk(root);
	};

	auto make_dyn = [&](const LogicalType &type, const Value &val, idx_t col_idx = 0) {
		auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, val);
		return CreateDynamicFilterExpression(fd, type, make_uniq<BoundReferenceExpression>(type, col_idx));
	};

	auto make_sel_opt = [&](unique_ptr<Expression> child_expr, const LogicalType &type, idx_t col_idx,
	                        idx_t n_vectors_to_check) {
		auto fn = CreateSelectivityOptionalFilterExpression(std::move(child_expr), type, 0.5f, n_vectors_to_check);
		fn->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
		    make_uniq<BoundReferenceExpression>(type, col_idx);
		return fn;
	};

	auto make_opt = [&](unique_ptr<Expression> child_expr, const LogicalType &type, idx_t col_idx) {
		auto fn = CreateOptionalFilterExpression(std::move(child_expr), type);
		fn->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
		    make_uniq<BoundReferenceExpression>(type, col_idx);
		return fn;
	};

	auto check_roundtrip = [&](PhysicalOperator &root, bool expect_ok) {
		const auto encoded = EncodePlan(*con.context, root);
		PhysicalPlan restored(Allocator::Get(*con.context));
		if (expect_ok) {
			REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
		} else {
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		// PhysicalFilter positive controls: legitimate pushed OptionalFilter and SelectivityOptionalFilter referencing
		// column 1 (BoundRef(1)) on a 2-column child (VARCHAR, INTEGER), plus inner BoundRef(0).
		{
			auto phys = plan_sql("SELECT s, k FROM read_parquet('" + pq_path + "')");
			auto &scan = phys->Root();
			REQUIRE(scan.types.size() == 2);
			REQUIRE(scan.types[0] == LogicalType::VARCHAR);
			REQUIRE(scan.types[1] == LogicalType::INTEGER);
			vector<unique_ptr<Expression>> sel;
			sel.push_back(make_opt(make_dyn(LogicalType::INTEGER, Value::INTEGER(50), 0), LogicalType::INTEGER, 1));
			sel.push_back(
			    make_sel_opt(make_dyn(LogicalType::INTEGER, Value::INTEGER(40), 0), LogicalType::INTEGER, 1, 6));
			auto &filter = phys->Make<PhysicalFilter>(scan.types, std::move(sel), 10);
			filter.children.push_back(scan);
			check_roundtrip(filter, true);
		}

		// PhysicalFilter negative cases: 0-child DynamicFilter, SelectivityOptionalFilter(n_vectors=10),
		// NOT(DynamicFilter), type-mismatched BoundRef(0, INT) on VARCHAR column 0, OOB BoundRef, non-BOOLEAN expr.
		{
			auto make_filter_over_scan = [&](unique_ptr<Expression> expr,
			                                 unique_ptr<PhysicalPlan> &phys_out) -> PhysicalOperator & {
				phys_out = plan_sql("SELECT s, k FROM read_parquet('" + pq_path + "')");
				auto &scan = phys_out->Root();
				vector<unique_ptr<Expression>> sel;
				sel.push_back(std::move(expr));
				auto &filter = phys_out->Make<PhysicalFilter>(scan.types, std::move(sel), 10);
				filter.children.push_back(scan);
				return filter;
			};

			// 0-child DynamicFilter.
			{
				unique_ptr<PhysicalPlan> phys;
				auto dyn = make_dyn(LogicalType::INTEGER, Value::INTEGER(50), 1);
				dyn->Cast<BoundFunctionExpression>().GetChildrenMutable().clear();
				check_roundtrip(make_filter_over_scan(std::move(dyn), phys), false);
			}
			// SelectivityOptionalFilter with n_vectors_to_check = 10.
			{
				unique_ptr<PhysicalPlan> phys;
				auto bad_sel =
				    make_sel_opt(make_dyn(LogicalType::INTEGER, Value::INTEGER(50), 0), LogicalType::INTEGER, 1, 10);
				check_roundtrip(make_filter_over_scan(std::move(bad_sel), phys), false);
			}
			// NOT(DynamicFilter) inside PhysicalFilter (Execute context).
			{
				unique_ptr<PhysicalPlan> phys;
				auto not_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
				not_op->GetChildrenMutable().push_back(make_dyn(LogicalType::INTEGER, Value::INTEGER(50), 1));
				check_roundtrip(make_filter_over_scan(std::move(not_op), phys), false);
			}
			// Type-mismatched BoundRef(0, INT) against VARCHAR column 0.
			{
				unique_ptr<PhysicalPlan> phys;
				check_roundtrip(make_filter_over_scan(make_dyn(LogicalType::INTEGER, Value::INTEGER(50), 0), phys),
				                false);
			}
			// Out-of-bounds BoundRef(9, INT).
			{
				unique_ptr<PhysicalPlan> phys;
				check_roundtrip(make_filter_over_scan(make_dyn(LogicalType::INTEGER, Value::INTEGER(50), 9), phys),
				                false);
			}
			// Non-BOOLEAN PhysicalFilter expression.
			{
				unique_ptr<PhysicalPlan> phys;
				check_roundtrip(
				    make_filter_over_scan(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1), phys), false);
			}
		}

		// PhysicalProjection::select_list hiding a DynamicFilter.
		{
			auto phys = plan_sql("SELECT k + 1 FROM read_parquet('" + pq_path + "')");
			auto *proj = find_op(phys->Root(), PhysicalOperatorType::PROJECTION);
			REQUIRE(proj != nullptr);
			proj->Cast<PhysicalProjection>().select_list[0] = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}

		// PhysicalUnnest::select_list (BoundUnnestExpression::Child) hiding a DynamicFilter.
		{
			auto phys = plan_sql("SELECT unnest(l) FROM read_parquet('" + pq_path + "')");
			auto *unnest = find_op(phys->Root(), PhysicalOperatorType::UNNEST);
			REQUIRE(unnest != nullptr);
			auto &unnest_expr = unnest->Cast<PhysicalUnnest>().select_list[0]->Cast<BoundUnnestExpression>();
			unnest_expr.ChildMutable() = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}

		// PhysicalExpressionScan::expressions hiding a DynamicFilter.
		{
			auto phys = plan_sql("SELECT k FROM read_parquet('" + pq_path + "')");
			auto &scan = phys->Root();
			vector<vector<unique_ptr<Expression>>> rows(1);
			rows[0].push_back(make_dyn(LogicalType::INTEGER, Value::INTEGER(1), 0));
			auto &escan =
			    phys->Make<PhysicalExpressionScan>(vector<LogicalType> {LogicalType::BOOLEAN}, std::move(rows), 1);
			escan.children.push_back(scan);
			check_roundtrip(escan, false);
		}

		// PhysicalOrder::orders hiding a DynamicFilter.
		{
			auto phys = plan_sql("SELECT k FROM read_parquet('" + pq_path + "') ORDER BY k");
			auto *order = find_op(phys->Root(), PhysicalOperatorType::ORDER_BY);
			REQUIRE(order != nullptr);
			order->Cast<PhysicalOrder>().orders[0].expression = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}

		// PhysicalTopN::orders hiding a DynamicFilter (even when top_n.dynamic_filter is null).
		{
			auto phys = plan_sql("SELECT k FROM read_parquet('" + pq_path + "') ORDER BY k LIMIT 3");
			auto *top_n = find_op(phys->Root(), PhysicalOperatorType::TOP_N);
			REQUIRE(top_n != nullptr);
			auto &tn = top_n->Cast<PhysicalTopN>();
			tn.dynamic_filter.reset();
			tn.orders[0].expression = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}

		// PhysicalLimit and PhysicalStreamingLimit expression limits hiding a DynamicFilter.
		{
			auto phys = plan_sql("SELECT k FROM read_parquet('" + pq_path + "')");
			auto &scan = phys->Root();
			auto &lim = phys->Make<PhysicalLimit>(
			    scan.types, BoundLimitNode::ExpressionValue(make_dyn(LogicalType::INTEGER, Value::INTEGER(5), 0)),
			    BoundLimitNode(), 10);
			lim.children.push_back(scan);
			check_roundtrip(lim, false);
		}
		{
			auto phys = plan_sql("SELECT k FROM read_parquet('" + pq_path + "')");
			auto &scan = phys->Root();
			auto &slim = phys->Make<PhysicalStreamingLimit>(
			    scan.types, BoundLimitNode(),
			    BoundLimitNode::ExpressionValue(make_dyn(LogicalType::INTEGER, Value::INTEGER(5), 0)), 10, true);
			slim.children.push_back(scan);
			check_roundtrip(slim, false);
		}

		// PhysicalHashJoin: condition LHS, residual predicate, and filter_pushdown->min_max_aggregates.
		{
			const string join_sql = "SELECT a.k FROM read_parquet('" + pq_path + "') a JOIN read_parquet('" + pq_path +
			                        "') b ON a.k = b.k AND a.g < b.g";
			auto phys = plan_sql(join_sql);
			auto *hj = find_op(phys->Root(), PhysicalOperatorType::HASH_JOIN);
			REQUIRE(hj != nullptr);
			check_roundtrip(phys->Root(), true);

			// Condition LHS.
			{
				auto p = plan_sql(join_sql);
				auto &j = find_op(p->Root(), PhysicalOperatorType::HASH_JOIN)->Cast<PhysicalHashJoin>();
				j.conditions[0].LeftReference() = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
				check_roundtrip(p->Root(), false);
			}
			// Residual predicate.
			{
				auto p = plan_sql(join_sql);
				auto &j = find_op(p->Root(), PhysicalOperatorType::HASH_JOIN)->Cast<PhysicalHashJoin>();
				j.predicate = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
				check_roundtrip(p->Root(), false);
			}
			// filter_pushdown->min_max_aggregates.
			{
				auto p = plan_sql(join_sql);
				auto &j = find_op(p->Root(), PhysicalOperatorType::HASH_JOIN)->Cast<PhysicalHashJoin>();
				REQUIRE(j.filter_pushdown != nullptr);
				REQUIRE(!j.filter_pushdown->min_max_aggregates.empty());
				j.filter_pushdown->min_max_aggregates[0]->Cast<BoundAggregateExpression>().GetFilterMutable() =
				    make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
				check_roundtrip(p->Root(), false);
			}
		}

		// PhysicalPiecewiseMergeJoin, PhysicalIEJoin, PhysicalAsOfJoin, PhysicalBlockwiseNLJoin,
		// PhysicalNestedLoopJoin.
		{
			auto make_two_scans =
			    [&](unique_ptr<PhysicalPlan> &phys_out) -> pair<PhysicalOperator *, PhysicalOperator *> {
				phys_out = plan_sql("SELECT k, g FROM read_parquet('" + pq_path + "')");
				auto &left = phys_out->Root();
				auto &right = phys_out->Make<PhysicalDummyScan>(left.types, 1);
				return {&left, &right};
			};
			// PIECEWISE_MERGE_JOIN (lhs_orders).
			{
				unique_ptr<PhysicalPlan> phys;
				auto [left, right] = make_two_scans(phys);
				auto &pmj = phys->Make<PhysicalPiecewiseMergeJoin>(left->types, JoinType::INNER, 10)
				                .Cast<PhysicalPiecewiseMergeJoin>();
				pmj.children.push_back(*left);
				pmj.children.push_back(*right);
				pmj.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                            ExpressionType::COMPARE_LESSTHAN);
				pmj.lhs_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
				                            make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0));
				pmj.rhs_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
				                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
				check_roundtrip(pmj, false);
			}
			// IE_JOIN (rhs_orders).
			{
				unique_ptr<PhysicalPlan> phys;
				auto [left, right] = make_two_scans(phys);
				auto &iej = phys->Make<PhysicalIEJoin>(left->types, JoinType::INNER, 10).Cast<PhysicalIEJoin>();
				iej.children.push_back(*left);
				iej.children.push_back(*right);
				iej.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                            ExpressionType::COMPARE_LESSTHAN);
				iej.lhs_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
				                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
				iej.rhs_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
				                            make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0));
				check_roundtrip(iej, false);
			}
			// ASOF_JOIN (lhs_partitions).
			{
				unique_ptr<PhysicalPlan> phys;
				auto [left, right] = make_two_scans(phys);
				auto &asof = phys->Make<PhysicalAsOfJoin>(left->types, JoinType::INNER, 10).Cast<PhysicalAsOfJoin>();
				asof.children.push_back(*left);
				asof.children.push_back(*right);
				asof.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                             make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                             ExpressionType::COMPARE_GREATERTHANOREQUALTO);
				asof.lhs_partitions.push_back(make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0));
				asof.lhs_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
				                             make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
				asof.rhs_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
				                             make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
				check_roundtrip(asof, false);
			}
			// BLOCKWISE_NL_JOIN (condition).
			{
				unique_ptr<PhysicalPlan> phys;
				auto [left, right] = make_two_scans(phys);
				auto &bnl = phys->Make<PhysicalBlockwiseNLJoin>(left->types, *left, *right,
				                                                make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0),
				                                                JoinType::INNER, 10);
				check_roundtrip(bnl, false);
			}
			// NESTED_LOOP_JOIN (condition RHS).
			{
				unique_ptr<PhysicalPlan> phys;
				auto [left, right] = make_two_scans(phys);
				auto &nlj =
				    phys->Make<PhysicalNestedLoopJoin>(left->types, JoinType::INNER, 10).Cast<PhysicalNestedLoopJoin>();
				nlj.track_unknown = false;
				nlj.children.push_back(*left);
				nlj.children.push_back(*right);
				nlj.conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				                            make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0),
				                            ExpressionType::COMPARE_EQUAL);
				check_roundtrip(nlj, false);
			}
		}

		// Aggregates: PhysicalHashAggregate (order_bys), PhysicalPerfectHashAggregate (order_bys),
		// PhysicalUngroupedAggregate (children & filter), PhysicalLimitedDistinct (groups).
		auto attach_dyn_order = [&](BoundAggregateExpression &aggr) {
			auto order_bys = make_uniq<BoundOrderModifier>();
			order_bys->orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                               make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0));
			aggr.GetOrderBysMutable() = std::move(order_bys);
		};
		{
			auto phys = plan_sql("SELECT s, count(*) FROM read_parquet('" + pq_path + "') GROUP BY s");
			auto *hagg = find_op(phys->Root(), PhysicalOperatorType::HASH_GROUP_BY);
			REQUIRE(hagg != nullptr);
			auto &aggr = hagg->Cast<PhysicalHashAggregate>()
			                 .grouped_aggregate_data.aggregates[0]
			                 ->Cast<BoundAggregateExpression>();
			attach_dyn_order(aggr);
			check_roundtrip(phys->Root(), false);
		}
		{
			auto phys = plan_sql("SELECT g, count(*) FROM read_parquet('" + pq_path + "') GROUP BY g");
			auto *phagg = find_op(phys->Root(), PhysicalOperatorType::PERFECT_HASH_GROUP_BY);
			if (phagg) {
				auto &aggr =
				    phagg->Cast<PhysicalPerfectHashAggregate>().aggregates[0]->Cast<BoundAggregateExpression>();
				attach_dyn_order(aggr);
				check_roundtrip(phys->Root(), false);
			} else {
				auto p = plan_sql("SELECT g, count(*) FROM read_parquet('" + pq_path + "') GROUP BY g");
				auto &hagg = find_op(p->Root(), PhysicalOperatorType::HASH_GROUP_BY)->Cast<PhysicalHashAggregate>();
				vector<unique_ptr<Expression>> aggs;
				auto aggr_copy = hagg.grouped_aggregate_data.aggregates[0]->Copy();
				attach_dyn_order(aggr_copy->Cast<BoundAggregateExpression>());
				aggs.push_back(std::move(aggr_copy));
				vector<unique_ptr<Expression>> groups;
				groups.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
				auto stats = NumericStats::CreateUnknown(LogicalType::INTEGER);
				NumericStats::SetMin(stats, Value::INTEGER(0));
				NumericStats::SetMax(stats, Value::INTEGER(5));
				vector<unique_ptr<BaseStatistics>> group_stats;
				group_stats.push_back(stats.ToUnique());
				auto &ph = p->Make<PhysicalPerfectHashAggregate>(*con.context, hagg.types, std::move(aggs),
				                                                 std::move(groups), group_stats, vector<idx_t> {4}, 5);
				ph.children.push_back(hagg.children[0]);
				check_roundtrip(ph, false);
			}
		}
		{
			auto phys = plan_sql("SELECT sum(k) FILTER (WHERE k > 0) FROM read_parquet('" + pq_path + "')");
			auto *uagg = find_op(phys->Root(), PhysicalOperatorType::UNGROUPED_AGGREGATE);
			REQUIRE(uagg != nullptr);
			uagg->Cast<PhysicalUngroupedAggregate>()
			    .aggregates[0]
			    ->Cast<BoundAggregateExpression>()
			    .GetFilterMutable() = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}
		{
			auto phys = plan_sql("SELECT DISTINCT k FROM read_parquet('" + pq_path + "') LIMIT 3");
			auto *ld = find_op(phys->Root(), PhysicalOperatorType::LIMITED_DISTINCT);
			REQUIRE(ld != nullptr);
			ld->Cast<PhysicalLimitedDistinct>().groups[0] = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}

		// Windows: PhysicalWindow (BoundWindowExpression partitions/orders/children/filter/start/end/arg_orders) and
		// PhysicalStreamingWindow.
		{
			const string win_sql = "SELECT sum(k ORDER BY g) FILTER (WHERE k > 0) "
			                       "OVER (PARTITION BY s ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) "
			                       "FROM read_parquet('" +
			                       pq_path + "')";
			{
				auto phys = plan_sql(win_sql);
				auto *win = find_op(phys->Root(), PhysicalOperatorType::WINDOW);
				REQUIRE(win != nullptr);
				check_roundtrip(phys->Root(), true);
				auto &wexpr = win->Cast<PhysicalWindow>().select_list[0]->Cast<BoundWindowExpression>();
				wexpr.FilterMutable() = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
				check_roundtrip(phys->Root(), false);
			}
			{
				auto phys = plan_sql(win_sql);
				auto &wexpr = find_op(phys->Root(), PhysicalOperatorType::WINDOW)
				                  ->Cast<PhysicalWindow>()
				                  .select_list[0]
				                  ->Cast<BoundWindowExpression>();
				wexpr.ArgOrdersMutable()[0].expression = make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
				check_roundtrip(phys->Root(), false);
			}
		}
		{
			auto phys = plan_sql("SELECT row_number() OVER () FROM read_parquet('" + pq_path + "')");
			auto *swin = find_op(phys->Root(), PhysicalOperatorType::STREAMING_WINDOW);
			REQUIRE(swin != nullptr);
			swin->Cast<PhysicalStreamingWindow>().select_list[0]->Cast<BoundWindowExpression>().FilterMutable() =
			    make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}

		// PhysicalCopyToFile (partition_path_expression and order_columns).
		{
			const auto copy_out = dir.Path("copy_out");
			auto phys = plan_sql("COPY (SELECT k, g FROM read_parquet('" + pq_path + "')) TO '" + copy_out +
			                     "' (FORMAT parquet, PER_THREAD_OUTPUT)");
			auto *copy_op = find_op(phys->Root(), PhysicalOperatorType::COPY_TO_FILE);
			REQUIRE(copy_op != nullptr);
			copy_op->Cast<PhysicalCopyToFile>().partition_path_expression =
			    make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0);
			check_roundtrip(phys->Root(), false);
		}
		{
			const auto copy_out = dir.Path("copy_out2");
			auto phys = plan_sql("COPY (SELECT k, g FROM read_parquet('" + pq_path + "')) TO '" + copy_out +
			                     "' (FORMAT parquet, PER_THREAD_OUTPUT)");
			auto *copy_op = find_op(phys->Root(), PhysicalOperatorType::COPY_TO_FILE);
			REQUIRE(copy_op != nullptr);
			copy_op->Cast<PhysicalCopyToFile>().order_columns.emplace_back(
			    OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			    make_dyn(LogicalType::INTEGER, Value::INTEGER(10), 0));
			check_roundtrip(phys->Root(), false);
		}
	});
}

TEST_CASE("DecodePlan validates lambda bodies, captures, and table filter metadata on non-snapshot scans "
          "(DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][decode_plan_lambda_filters]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq_path = dir.Path("lambda_filters.parquet");
	Run(con, "COPY (SELECT i::INT AS k, printf('s%04d', i) AS s, [i::INT, (i + 1)::INT] AS l "
	         "FROM range(0, 60) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 30)");

	// Positive controls: valid read_parquet queries using list_filter and invoke in WHERE run distributed cleanly.
	for (const auto &sql : vector<string> {
	         "SELECT k FROM read_parquet('" + pq_path + "') WHERE len(list_filter(l, lambda x: x > 50)) > 0",
	         "SELECT k FROM read_parquet('" + pq_path + "') WHERE invoke(lambda x: x + 1, k) > 55",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(!expected.empty());
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	auto build_scan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		return *scan;
	};

	auto make_dyn = [&]() {
		auto fd = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(10));
		return CreateDynamicFilterExpression(fd, LogicalType::INTEGER);
	};

	auto make_cmp = [&]() {
		return BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
		                                         make_uniq<BoundConstantExpression>(Value::INTEGER(5)));
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		auto check_single_col = [&](unique_ptr<Expression> expr, bool expect_ok) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_scan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expr)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			if (expect_ok) {
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			} else {
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		};

		// list_filter (ListLambdaBindData) hiding DynamicFilter and SelectivityOptionalFilter(n_vectors=10).
		for (const bool use_sel_opt : {false, true}) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_scan(
			    "SELECT l FROM read_parquet('" + pq_path + "') WHERE len(list_filter(l, lambda x: x > 5)) > 0", phys);
			REQUIRE(scan.table_filters != nullptr);
			BoundFunctionExpression *lf = nullptr;
			std::function<void(Expression &)> find_fn = [&](Expression &e) {
				if (e.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
					auto &fn = e.Cast<BoundFunctionExpression>();
					if (StringUtil::Lower(fn.Function().GetName().GetIdentifierName()) == "list_filter") {
						lf = &fn;
						return;
					}
					for (auto &c : fn.GetChildrenMutable()) {
						if (c) {
							find_fn(*c);
						}
					}
				}
			};
			for (auto &entry : *scan.table_filters) {
				find_fn(*entry.Filter().Cast<ExpressionFilter>().expr);
			}
			REQUIRE(lf != nullptr);
			auto make_payload = [&]() -> unique_ptr<Expression> {
				return use_sel_opt
				           ? CreateSelectivityOptionalFilterExpression(make_cmp(), LogicalType::INTEGER, 0.5f, 10)
				           : make_dyn();
			};
			lf->BindInfoMutable()->Cast<ListLambdaBindData>().lambda_expr = make_payload();
			lf->GetChildrenMutable()[1]->Cast<BoundLambdaExpression>().LambdaExprMutable() = make_payload();
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// invoke (LambdaInvokeData) hiding DynamicFilter inside lambda body (and verified round-trip).
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan =
			    build_scan("SELECT k FROM read_parquet('" + pq_path + "') WHERE invoke(lambda x: x > 5, k)", phys);
			REQUIRE(scan.table_filters != nullptr);
			auto &filter_expr = *(*scan.table_filters->begin()).Filter().Cast<ExpressionFilter>().expr;
			REQUIRE(filter_expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION);
			auto &invoke_fn = filter_expr.Cast<BoundFunctionExpression>();
			REQUIRE(StringUtil::Lower(invoke_fn.Function().GetName().GetIdentifierName()) == "invoke");
			// Replace BoundLambdaExpression child and re-bind via Invoke's bind callback so LambdaInvokeData carries
			// the hidden DynamicFilter across serialization.
			auto bad_lambda =
			    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, make_dyn(), idx_t(1));
			invoke_fn.GetChildrenMutable()[0] = std::move(bad_lambda);
			vector<unique_ptr<Expression>> bind_args;
			for (auto &c : invoke_fn.GetChildren()) {
				bind_args.push_back(c->Copy());
			}
			BindScalarFunctionInput bind_in(*con.context, invoke_fn.FunctionMutable(), bind_args);
			invoke_fn.BindInfoMutable() = invoke_fn.Function().GetBindCallback()(bind_in);
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// BoundLambdaExpression hiding DynamicFilter inside Captures().
		{
			auto lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA,
			                                               make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), 1);
			lambda->CapturesMutable().push_back(make_dyn());
			auto op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
			op->GetChildrenMutable().push_back(std::move(lambda));
			check_single_col(std::move(op), false);
		}

		// SelectivityOptionalFilter validation on non-snapshot read_parquet scan.
		check_single_col(CreateSelectivityOptionalFilterExpression(make_cmp(), LogicalType::INTEGER, 0.5f, 6), true);
		check_single_col(CreateSelectivityOptionalFilterExpression(make_cmp(), LogicalType::INTEGER, 0.5f, 10), false);
		{
			auto zero = CreateSelectivityOptionalFilterExpression(make_cmp(), LogicalType::INTEGER, 0.5f, 6);
			zero->Cast<BoundFunctionExpression>().GetChildrenMutable().clear();
			check_single_col(std::move(zero), false);
		}
		{
			auto non_bool_child = CreateSelectivityOptionalFilterExpression(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::INTEGER, 0.5f, 6);
			check_single_col(std::move(non_bool_child), false);
		}
		{
			auto non_ref_input = CreateSelectivityOptionalFilterExpression(make_cmp(), LogicalType::INTEGER, 0.5f, 6);
			non_ref_input->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    BoundCastExpression::AddDefaultCastToType(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                              LogicalType::BIGINT);
			check_single_col(std::move(non_ref_input), false);
		}

		// OptionalFilter validation on non-snapshot read_parquet scan.
		check_single_col(CreateOptionalFilterExpression(make_cmp(), LogicalType::INTEGER), true);
		{
			auto zero = CreateOptionalFilterExpression(make_cmp(), LogicalType::INTEGER);
			zero->Cast<BoundFunctionExpression>().GetChildrenMutable().clear();
			check_single_col(std::move(zero), false);
		}
		{
			auto non_bool_child = CreateOptionalFilterExpression(
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0), LogicalType::INTEGER);
			check_single_col(std::move(non_bool_child), false);
		}
		{
			auto non_ref_input = CreateOptionalFilterExpression(make_cmp(), LogicalType::INTEGER);
			non_ref_input->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    BoundCastExpression::AddDefaultCastToType(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                              LogicalType::BIGINT);
			check_single_col(std::move(non_ref_input), false);
		}
		// Nested under OPERATOR_NOT in a single-column scan filter, OptionalFilter must still enforce BoundRef(0)
		// because ExpressionFilter::EvaluateWithConstant unwraps OptionalFilter at any depth.
		{
			auto nested_cmp = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			    make_uniq<BoundConstantExpression>(Value::BIGINT(5)));
			auto non_ref_opt = CreateOptionalFilterExpression(std::move(nested_cmp), LogicalType::BIGINT);
			non_ref_opt->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    BoundCastExpression::AddDefaultCastToType(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                              LogicalType::BIGINT);
			auto not_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
			not_op->GetChildrenMutable().push_back(std::move(non_ref_opt));
			check_single_col(std::move(not_op), false);
		}

		// BloomFilter and PrefixRange validation on non-snapshot read_parquet scan.
		for (const bool is_bloom : {true, false}) {
			auto make_rf = [&](const LogicalType &arg_type, const LogicalType &key_type) {
				vector<unique_ptr<Expression>> args;
				args.push_back(make_uniq<BoundReferenceExpression>(arg_type, 0));
				if (is_bloom) {
					return make_uniq<BoundFunctionExpression>(
					    BoundScalarFunction(BloomFilterScalarFun::GetFunction(key_type)), std::move(args),
					    make_uniq<BloomFilterFunctionData>(shared_ptr<const BloomFilter>(), false, "k", key_type, 0.5f,
					                                       idx_t(6)));
				}
				return make_uniq<BoundFunctionExpression>(
				    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(key_type)), std::move(args),
				    make_uniq<PrefixRangeFunctionData>(nullptr, true, "k", key_type, 0.5f, idx_t(6)));
			};
			check_single_col(make_rf(LogicalType::INTEGER, LogicalType::INTEGER), true);
			// 0 children.
			{
				auto zero = make_rf(LogicalType::INTEGER, LogicalType::INTEGER);
				zero->GetChildrenMutable().clear();
				check_single_col(std::move(zero), false);
			}
			// Execute context (NOT(rf)).
			{
				auto not_op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
				not_op->GetChildrenMutable().push_back(make_rf(LogicalType::INTEGER, LogicalType::INTEGER));
				check_single_col(std::move(not_op), false);
			}
			// Non-concrete key_type (LogicalType::UNKNOWN) survives RestoreLogicalSignature and fails type check.
			check_single_col(make_rf(LogicalType::INTEGER, LogicalType::UNKNOWN), false);
		}
	});
}

TEST_CASE("DecodePlan binds BoundReferenceExpression types in non-snapshot PhysicalTableScan filters "
          "(DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][decode_plan_scan_types]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	const auto pq_path = dir.Path("scan_types.parquet");
	Run(con, "COPY (SELECT printf('s%04d', i) AS s, i::INT AS k, "
	         "{'a': i::INT, 'b': printf('b%04d', i)} AS st "
	         "FROM range(0, 200) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 50)");
	const auto var_pq_path = dir.Path("scan_variant.parquet");
	Run(con, "COPY (SELECT {a: i::INT, b: printf('v%04d', i)}::VARIANT AS v, i::INT AS k "
	         "FROM range(0, 50) t(i)) TO '" +
	             var_pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 25)");

	// Positive controls: struct pushdown extract filter, VARIANT pushdown extract filter, filename virtual column
	// filter, TopN cast-chain pushdown, and multi-column filter all run cleanly under distributed execution.
	for (const auto &sql : vector<string> {
	         "SELECT st.a FROM read_parquet('" + pq_path + "') WHERE st.a > 190",
	         "SELECT v.a::INT FROM read_parquet('" + var_pq_path + "') WHERE v.a::INT > 40",
	         "SELECT k FROM read_parquet('" + pq_path +
	             "', filename=true) WHERE filename LIKE '%scan_types%' AND k < 5",
	         "SELECT k FROM read_parquet('" + pq_path + "') ORDER BY CAST(k AS BIGINT) ASC LIMIT 3",
	         "SELECT k FROM read_parquet('" + pq_path + "') ORDER BY CAST(k AS BIGINT) DESC LIMIT 3",
	         "SELECT s, k FROM read_parquet('" + pq_path + "') WHERE k + length(s) > 200",
	     }) {
		Run(con, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*con.Query(sql));
		REQUIRE(!expected.empty());
		REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
	}

	auto build_plan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		return *scan;
	};

	Run(con, "SET duckskein_execution = 'off'");
	con.context->RunFunctionInTransaction([&]() {
		// read_parquet (s VARCHAR, k INTEGER) + TopN(ORDER BY k) with
		// OptionalFilter(BoundRef(VARCHAR, 0), DynamicFilter(top_n.dynamic_filter, BoundRef(INTEGER, 0))) on column 0.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT s, k FROM read_parquet('" + pq_path + "') ORDER BY k ASC LIMIT 3", phys);
			std::function<PhysicalTopN *(PhysicalOperator &)> find_topn = [&](PhysicalOperator &op) -> PhysicalTopN * {
				if (op.type == PhysicalOperatorType::TOP_N) {
					return &op.Cast<PhysicalTopN>();
				}
				for (auto &child : op.children) {
					if (auto *found = find_topn(child.get())) {
						return found;
					}
				}
				return nullptr;
			};
			auto *top_n_ptr = find_topn(phys->Root());
			REQUIRE(top_n_ptr != nullptr);
			auto &top_n = *top_n_ptr;
			REQUIRE(top_n.dynamic_filter != nullptr);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
			        CreateDynamicFilterExpression(top_n.dynamic_filter, LogicalType::INTEGER), LogicalType::VARCHAR)));
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// INTEGER column k with OptionalFilter(BoundRef(INT, 0), DynamicFilter(fd_bigint, BoundRef(BIGINT, 0))).
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
			auto fd_bigint = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(50));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
			        CreateDynamicFilterExpression(fd_bigint, LogicalType::BIGINT), LogicalType::INTEGER)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Direct DynamicFilter(fd_int, BoundRef(INTEGER, 0)) attached to VARCHAR column 0.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT s FROM read_parquet('" + pq_path + "')", phys);
			auto fd_int = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(50));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(CreateDynamicFilterExpression(fd_int, LogicalType::INTEGER)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Multi-column filter referencing wrong column type or OOB index.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT s, k FROM read_parquet('" + pq_path + "')", phys);
			auto bad_cmp = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
			    std::move(bad_cmp), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT s, k FROM read_parquet('" + pq_path + "')", phys);
			auto oob_cmp = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushMultiColumnFilter(make_uniq<ExpressionFilter>(
			    std::move(oob_cmp), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Non-BOOLEAN ExpressionFilter on read_parquet scan.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(
			    ProjectionIndex(0),
			    make_uniq<ExpressionFilter>(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
		}

		// Malformed ColumnIndex cases on non-snapshot read_parquet with table_filters.
		auto test_col_idx = [&](ColumnIndex bad_col, unique_ptr<Expression> filter_expr, bool expect_ok) {
			unique_ptr<PhysicalPlan> phys;
			auto &scan = build_plan("SELECT st FROM read_parquet('" + pq_path + "')", phys);
			scan.column_ids = {std::move(bad_col)};
			scan.table_filters = make_uniq<TableFilterSet>();
			scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(filter_expr)));
			const auto encoded = EncodePlan(*con.context, scan);
			PhysicalPlan restored(Allocator::Get(*con.context));
			if (expect_ok) {
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			} else {
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		};

		auto make_int_filter = []() {
			return BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
			                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
			                                         make_uniq<BoundConstantExpression>(Value::INTEGER(5)));
		};

		// Unknown virtual column ID.
		test_col_idx(ColumnIndex(VIRTUAL_COLUMN_START + 999), make_int_filter(), false);
		// FULL_READ column_id carrying SetType.
		{
			ColumnIndex typed_full(1);
			typed_full.SetType(LogicalType::VARCHAR);
			test_col_idx(std::move(typed_full), make_int_filter(), false);
		}
		// PUSHDOWN_EXTRACT with out-of-bounds STRUCT field index.
		{
			ColumnIndex bad_field(2, {ColumnIndex(99)});
			bad_field.SetType(LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
			bad_field.SetPushdownExtract();
			bad_field.GetChildIndex(0).SetType(LogicalType::INTEGER);
			test_col_idx(std::move(bad_field), make_int_filter(), false);
		}
		// PUSHDOWN_EXTRACT with empty children (bypass SetPushdownExtract check by clearing children after).
		{
			ColumnIndex empty_pe(2, {ColumnIndex(0)});
			empty_pe.SetType(LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
			empty_pe.SetPushdownExtract();
			empty_pe.GetChildIndexesMutable().clear();
			test_col_idx(std::move(empty_pe), make_int_filter(), false);
		}
		// Named PUSHDOWN_EXTRACT on a non-VARIANT column.
		{
			ColumnIndex bad_var(2, {ColumnIndex("a")});
			bad_var.SetType(LogicalType::VARIANT());
			bad_var.SetPushdownExtract();
			bad_var.GetChildIndex(0).SetType(LogicalType::INTEGER);
			test_col_idx(std::move(bad_var), make_int_filter(), false);
		}
		// Valid named PUSHDOWN_EXTRACT on a real VARIANT Parquet column.
		{
			unique_ptr<PhysicalPlan> phys;
			auto &scan =
			    build_plan("SELECT v.a::INT FROM read_parquet('" + var_pq_path + "') WHERE v.a::INT > 40", phys);
			REQUIRE(scan.table_filters != nullptr);
			bool has_named_variant_extract = false;
			for (const auto &col_idx : scan.column_ids) {
				if (col_idx.IsPushdownExtract() && col_idx.GetChildIndexes().size() == 1 &&
				    !col_idx.GetChildIndexes()[0].HasPrimaryIndex()) {
					has_named_variant_extract = true;
				}
			}
			REQUIRE(has_named_variant_extract);
			const auto encoded = EncodePlan(*con.context, phys->Root());
			PhysicalPlan restored(Allocator::Get(*con.context));
			REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
		}
		// PUSHDOWN_EXTRACT leaf lacking type info.
		{
			ColumnIndex no_leaf_type(2, {ColumnIndex(0)});
			no_leaf_type.SetType(LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}));
			no_leaf_type.SetPushdownExtract();
			test_col_idx(std::move(no_leaf_type), make_int_filter(), false);
		}
	});
}

TEST_CASE("DecodePlan validates scan type info, bind_data consistency, and BoundConjunctionExpression invariants "
          "(DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][decode_plan_scan_and_conjunction]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto pq_path = dir.Path("bind_check.parquet");
	Run(con, "COPY (SELECT printf('s%04d', i) AS s, i::INT AS k, "
	         "{'a': i::INT, 'b': printf('b%04d', i)} AS st "
	         "FROM range(0, 60) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 30)");

	std::filesystem::create_directories(dir.Path("hive/p=1"));
	std::filesystem::create_directories(dir.Path("hive/p=2"));
	Run(con, "COPY (SELECT printf('a%02d', i) AS s, i::INT AS k FROM range(0, 20) t(i)) TO '" +
	             dir.Path("hive/p=1/part1.parquet") + "' (FORMAT parquet)");
	Run(con,
	    "COPY (SELECT printf('b%02d', i) AS s, i::INT AS k, (i * 10)::BIGINT AS extra FROM range(20, 40) t(i)) TO '" +
	        dir.Path("hive/p=2/part2.parquet") + "' (FORMAT parquet)");
	const auto hive_glob = dir.Path("hive/**/*.parquet");

	Run(con, "SET duckskein_execution = 'off'");
	Run(con, "CREATE TABLE local_scan_t(s VARCHAR, k INT, g INT GENERATED ALWAYS AS (k + 1) VIRTUAL, "
	         "st STRUCT(a INT, b VARCHAR))");
	Run(con, "INSERT INTO local_scan_t(s, k, st) SELECT printf('r%02d', i), i::INT, "
	         "{'a': i::INT, 'b': printf('v%02d', i)} FROM range(0, 40) t(i)");

	auto build_plan = [&](const string &sql, unique_ptr<PhysicalPlan> &phys_out) -> PhysicalTableScan & {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		phys_out = PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(phys_out->Root());
		REQUIRE(scan != nullptr);
		return *scan;
	};

	auto make_int_filter = []() {
		return BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
		                                         make_uniq<BoundConstantExpression>(Value::INTEGER(5)));
	};

	SECTION("Bare STRUCT in scan returned_types or virtual_columns is rejected before StructType access") {
		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			// Root bare STRUCT(INVALID_TYPE_INFO) in returned_types/bind_data with PUSHDOWN_EXTRACT.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT st FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				const LogicalType bare_struct(LogicalTypeId::STRUCT);
				scan.returned_types[2] = bare_struct;
				mf_bind.types[2] = bare_struct;
				mf_bind.columns[2].type = bare_struct;
				ColumnIndex pe(2, {ColumnIndex(0)});
				pe.SetType(LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
				pe.SetPushdownExtract();
				pe.GetChildIndex(0).SetType(LogicalType::INTEGER);
				scan.column_ids = {std::move(pe)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Nested STRUCT(outer STRUCT) where outer lacks STRUCT_TYPE_INFO, traversed by 2-level PUSHDOWN_EXTRACT.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT st FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				const LogicalType bare_struct(LogicalTypeId::STRUCT);
				const LogicalType nested_bad = LogicalType::STRUCT({{"outer", bare_struct}});
				scan.returned_types[2] = nested_bad;
				mf_bind.types[2] = nested_bad;
				mf_bind.columns[2].type = nested_bad;
				ColumnIndex leaf(0);
				leaf.SetType(LogicalType::INTEGER);
				ColumnIndex mid(0, {std::move(leaf)});
				mid.SetType(LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
				mid.SetPushdownExtract();
				ColumnIndex root_pe(2, {std::move(mid)});
				root_pe.SetType(LogicalType::STRUCT({{"outer", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})}}));
				root_pe.SetPushdownExtract();
				scan.column_ids = {std::move(root_pe)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Bare STRUCT in scan.virtual_columns (also mirrored in bind_data.virtual_columns).
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				const column_t custom_vcol = VIRTUAL_COLUMN_START + 100;
				const LogicalType bare_struct(LogicalTypeId::STRUCT);
				scan.virtual_columns[custom_vcol] = TableColumn("bad_struct_vcol", bare_struct);
				mf_bind.virtual_columns[custom_vcol] = TableColumn("bad_struct_vcol", bare_struct);
				scan.column_ids = {ColumnIndex(custom_vcol)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		});
	}

	SECTION(
	    "Scan returned_types and virtual_columns are cross-checked against MultiFileBindData and TableScanBindData") {
		// Distributed positive controls: hive_partitioning, union_by_name, filename, file_row_number, and schema.
		for (const auto &sql : vector<string> {
		         "SELECT p, s, k, extra, file_row_number FROM read_parquet('" + hive_glob +
		             "', hive_partitioning=true, union_by_name=true, filename=true, file_row_number=true) "
		             "WHERE p = 2 AND k >= 25 AND filename LIKE '%part2%' AND file_row_number >= 5",
		         "SELECT s, k, file_row_number FROM read_parquet('" + pq_path +
		             "', schema=MAP {'s': {'name': 's', 'type': 'VARCHAR', 'default_value': NULL}, "
		             "'k': {'name': 'k', 'type': 'INTEGER', 'default_value': NULL}}, "
		             "filename=true, file_row_number=true) "
		             "WHERE k > 40 AND filename LIKE '%bind_check%' AND file_row_number >= 0",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(!expected.empty());
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
		}

		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			// Positive plan-codec roundtrips for seq_scan (regular column, rowid virtual column, STRUCT extract).
			for (const auto &sql : vector<string> {
			         "SELECT s, k FROM local_scan_t WHERE k > 20",
			         "SELECT rowid, k FROM local_scan_t WHERE rowid > 10 AND k > 5",
			         "SELECT st.a FROM local_scan_t WHERE st.a > 25",
			     }) {
				unique_ptr<PhysicalPlan> phys;
				(void)build_plan(sql, phys);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}

			// Tampered scan.returned_types[0] = INTEGER on read_parquet (s VARCHAR, k INT), both with DynamicFilter
			// and without table_filters (protecting runtime filter pushdown via JoinKeyFilter::PushInto).
			for (const bool with_filter : {true, false}) {
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT s FROM read_parquet('" + pq_path + "')", phys);
				scan.returned_types[0] = LogicalType::INTEGER;
				if (with_filter) {
					auto fd_int =
					    make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(50));
					scan.table_filters = make_uniq<TableFilterSet>();
					scan.table_filters->PushFilter(
					    ProjectionIndex(0),
					    make_uniq<ExpressionFilter>(CreateDynamicFilterExpression(fd_int, LogicalType::INTEGER)));
				}
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Tampered scan.returned_types[0] + bind_data.types[0] = INTEGER while bind_data.columns[0].type stays
			// VARCHAR.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT s FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				scan.returned_types[0] = LogicalType::INTEGER;
				mf_bind.types[0] = LogicalType::INTEGER;
				auto fd_int = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(50));
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(
				    ProjectionIndex(0),
				    make_uniq<ExpressionFilter>(CreateDynamicFilterExpression(fd_int, LogicalType::INTEGER)));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Tampered reader_bind.schema: truncated shorter than non-generated column or mismatched schema column
			// type.
			for (const bool truncate_schema : {true, false}) {
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				mf_bind.reader_bind.schema.clear();
				mf_bind.reader_bind.schema.emplace_back("s", LogicalType::VARCHAR);
				if (!truncate_schema) {
					mf_bind.reader_bind.schema.emplace_back("k", LogicalType::VARCHAR);
				}
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Tampered generated column types: filename_idx != VARCHAR, file_row_number_idx != BIGINT,
			// file_row_number_idx missing virtual column, and hive_partitioning_indexes mismatching GetHiveLogicalType.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				mf_bind.reader_bind.filename_idx = 1;
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				mf_bind.reader_bind.file_row_number_idx = 1;
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan(
				    "SELECT file_row_number FROM read_parquet('" + pq_path + "', file_row_number=true)", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				mf_bind.virtual_columns.erase(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0),
				                               make_uniq<ExpressionFilter>(BoundComparisonExpression::Create(
				                                   ExpressionType::COMPARE_GREATERTHAN,
				                                   make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
				                                   make_uniq<BoundConstantExpression>(Value::BIGINT(0)))));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				mf_bind.reader_bind.hive_partitioning_indexes.emplace_back("p", 1);
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Tampered scan.virtual_columns vs bind_data.virtual_columns on MultiFileBindData.
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT filename FROM read_parquet('" + pq_path + "')", phys);
				scan.virtual_columns[MultiFileReader::COLUMN_IDENTIFIER_FILENAME] =
				    TableColumn("filename", LogicalType::INTEGER);
				scan.column_ids = {ColumnIndex(MultiFileReader::COLUMN_IDENTIFIER_FILENAME)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Tampered canonical virtual column types in both scan.virtual_columns and bind_data.virtual_columns.
			for (const column_t canonical_id : vector<column_t> {
			         MultiFileReader::COLUMN_IDENTIFIER_FILENAME,
			         MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX,
			         MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
			         COLUMN_IDENTIFIER_EMPTY,
			         COLUMN_IDENTIFIER_ROW_ID,
			         COLUMN_IDENTIFIER_ROW_NUMBER,
			     }) {
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				scan.virtual_columns[canonical_id] = TableColumn("tampered_vcol", LogicalType::INTEGER);
				mf_bind.virtual_columns[canonical_id] = TableColumn("tampered_vcol", LogicalType::INTEGER);
				scan.column_ids = {ColumnIndex(canonical_id)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Tampered TableScanBindData (seq_scan): returned_types mismatch, OOB logical col, generated col, and
			// tampered virtual_columns (wrong type and unknown virtual column).
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT s FROM local_scan_t", phys);
				scan.returned_types[0] = LogicalType::INTEGER;
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM local_scan_t", phys);
				const idx_t oob_idx = scan.returned_types.size();
				scan.returned_types.push_back(LogicalType::INTEGER);
				scan.names.push_back("bogus");
				scan.column_ids = {ColumnIndex(oob_idx)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM local_scan_t", phys);
				// Column index 2 is VIRTUAL generated column `g`.
				scan.column_ids = {ColumnIndex(2)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT rowid FROM local_scan_t", phys);
				scan.virtual_columns[COLUMN_IDENTIFIER_ROW_ID] = TableColumn("rowid", LogicalType::INTEGER);
				scan.column_ids = {ColumnIndex(COLUMN_IDENTIFIER_ROW_ID)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				unique_ptr<PhysicalPlan> phys;
				auto &scan = build_plan("SELECT k FROM local_scan_t", phys);
				const column_t bogus_vcol = VIRTUAL_COLUMN_START + 200;
				scan.virtual_columns[bogus_vcol] = TableColumn("bogus", LogicalType::INTEGER);
				scan.column_ids = {ColumnIndex(bogus_vcol)};
				scan.table_filters = make_uniq<TableFilterSet>();
				scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_int_filter()));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		});
	}

	SECTION("BoundConjunctionExpression invariants are enforced in PhysicalFilter and table_filters") {
		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			auto test_conjunction = [&](std::function<unique_ptr<Expression>()> make_expr, bool expect_ok) {
				// On non-snapshot read_parquet table_filters.
				{
					unique_ptr<PhysicalPlan> phys;
					auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
					scan.table_filters = make_uniq<TableFilterSet>();
					scan.table_filters->PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(make_expr()));
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					if (expect_ok) {
						REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
					} else {
						REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
					}
				}
				// On PhysicalFilter over read_parquet scan.
				{
					unique_ptr<PhysicalPlan> phys;
					auto &scan = build_plan("SELECT k FROM read_parquet('" + pq_path + "')", phys);
					vector<unique_ptr<Expression>> filter_list;
					filter_list.push_back(make_expr());
					auto &filter = phys->Make<PhysicalFilter>(scan.types, std::move(filter_list), 1);
					filter.children.push_back(scan);
					const auto encoded = EncodePlan(*con.context, filter);
					PhysicalPlan restored(Allocator::Get(*con.context));
					if (expect_ok) {
						REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
					} else {
						REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
					}
				}
			};

			// Positive controls: valid CONJUNCTION_AND and CONJUNCTION_OR with two BOOLEAN children.
			for (const auto conj_type : {ExpressionType::CONJUNCTION_AND, ExpressionType::CONJUNCTION_OR}) {
				test_conjunction(
				    [conj_type]() {
					    return make_uniq<BoundConjunctionExpression>(
					        conj_type, make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
					        make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
				    },
				    true);
			}
			// Null child {true, nullptr}.
			test_conjunction(
			    []() {
				    auto conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				    conj->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
				    conj->GetChildrenMutable().push_back(nullptr);
				    return conj;
			    },
			    false);
			// 0 children.
			test_conjunction([]() { return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND); },
			                 false);
			// 1 child.
			test_conjunction(
			    []() {
				    auto conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
				    conj->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
				    return conj;
			    },
			    false);
			// Non-BOOLEAN children {BoundRef(INTEGER, 0), BoundRef(INTEGER, 0)}.
			test_conjunction(
			    []() {
				    return make_uniq<BoundConjunctionExpression>(
				        ExpressionType::CONJUNCTION_AND, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
				        make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
			    },
			    false);
			// Invalid ExpressionType on BoundConjunctionExpression.
			for (const auto bad_type : {ExpressionType::INVALID, ExpressionType::COMPARE_EQUAL}) {
				test_conjunction(
				    [bad_type]() {
					    return make_uniq<BoundConjunctionExpression>(
					        bad_type, make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
					        make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
				    },
				    false);
			}
		});
	}
}

TEST_CASE("DecodePlan validates canonical virtual columns, unfiltered scans, join filter pushdown, and FULL_READ "
          "column children (DSK-SOURCE-018, DSK-IR-009)",
          "[lakehouse][hardening][decode_plan_full_validation]") {
	constexpr column_t FILE_ROW_GROUP_NUMBER_ID = UINT64_C(9223372036854775820);

	TestCluster cluster;
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto pq_path = dir.Path("probe.parquet");
	Run(con, "COPY (SELECT printf('s%04d', i) AS s, i::INT AS k, "
	         "{'a': i::INT, 'b': {'c': (i * 2)::INT, 'd': printf('d%04d', i)}} AS st "
	         "FROM range(0, 5000) t(i)) TO '" +
	             pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");

	const auto build_pq_path = dir.Path("build.parquet");
	Run(con, "COPY (SELECT i::INT AS bk, i::BIGINT AS bk_big, printf('b%04d', i) AS bs "
	         "FROM range(0, 60) t(i)) TO '" +
	             build_pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 20)");

	const auto var_pq_path = dir.Path("variant_full.parquet");
	Run(con, "COPY (SELECT i::INT AS id, {'a': i::INT, 'b': printf('v%03d', i)}::VARIANT AS v "
	         "FROM range(0, 60) t(i)) TO '" +
	             var_pq_path + "' (FORMAT parquet, ROW_GROUP_SIZE 20)");

	std::filesystem::create_directories(dir.Path("hive2/p=1"));
	std::filesystem::create_directories(dir.Path("hive2/p=2"));
	Run(con, "COPY (SELECT printf('a%02d', i) AS s, i::INT AS k FROM range(0, 20) t(i)) TO '" +
	             dir.Path("hive2/p=1/part1.parquet") + "' (FORMAT parquet)");
	Run(con,
	    "COPY (SELECT printf('b%02d', i) AS s, i::INT AS k, (i * 10)::BIGINT AS extra FROM range(20, 40) t(i)) TO '" +
	        dir.Path("hive2/p=2/part2.parquet") + "' (FORMAT parquet)");
	const auto hive_glob = dir.Path("hive2/**/*.parquet");

	Run(con, "SET duckskein_execution = 'off'");
	Run(con, "CREATE TABLE local_full_t(s VARCHAR, k INT, g INT GENERATED ALWAYS AS (k + 1) VIRTUAL, "
	         "st STRUCT(a INT, b STRUCT(c INT, d VARCHAR)))");
	Run(con, "INSERT INTO local_full_t(s, k, st) SELECT printf('r%02d', i), i::INT, "
	         "{'a': i::INT, 'b': {'c': (i * 2)::INT, 'd': printf('v%02d', i)}} FROM range(0, 40) t(i)");

	auto plan_query = [&](const string &sql) -> unique_ptr<PhysicalPlan> {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto optimized = optimizer.Optimize(std::move(planner.plan));
		return PhysicalPlanGenerator(*con.context).Plan(std::move(optimized));
	};

	auto find_scan_in = [&](PhysicalOperator &root) -> PhysicalTableScan & {
		std::function<PhysicalTableScan *(PhysicalOperator &)> find_scan =
		    [&](PhysicalOperator &op) -> PhysicalTableScan * {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				return &op.Cast<PhysicalTableScan>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_scan(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *scan = find_scan(root);
		REQUIRE(scan != nullptr);
		return *scan;
	};

	auto find_join_in = [&](PhysicalOperator &root) -> PhysicalHashJoin & {
		std::function<PhysicalHashJoin *(PhysicalOperator &)> find_join =
		    [&](PhysicalOperator &op) -> PhysicalHashJoin * {
			if (op.type == PhysicalOperatorType::HASH_JOIN) {
				return &op.Cast<PhysicalHashJoin>();
			}
			for (auto &child : op.children) {
				if (auto *found = find_join(child.get())) {
					return found;
				}
			}
			return nullptr;
		};
		auto *join = find_join(root);
		REQUIRE(join != nullptr);
		return *join;
	};

	SECTION("Canonical file_row_group_number virtual column type is enforced on read_parquet and snapshot_scan") {
		// Positive control: distributed query selecting file_row_group_number (UBIGINT) from read_parquet.
		{
			const string sql = "SELECT file_row_group_number, count(*), min(k), max(k) FROM read_parquet('" + pq_path +
			                   "') GROUP BY file_row_group_number ORDER BY file_row_group_number";
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(expected.size() == 3);
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
		}

		// Register a lakehouse table to test duckskein_snapshot_scan as well.
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(pq_path)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR),
		                MultiFileColumnDefinition("k", LogicalType::INTEGER)};
		RegisterLakehouseTable(cluster.Instance(0), "lake_vcol_check", spec);

		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			// Positive control: filtered read_parquet selecting file_row_group_number round-trips cleanly.
			{
				auto phys = plan_query("SELECT file_row_group_number, k FROM read_parquet('" + pq_path +
				                       "') WHERE file_row_group_number >= 1");
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// Negative: tampered COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER typed as VARCHAR or INTEGER on read_parquet
			// (both filtered and unfiltered).
			for (const auto &bad_type : {LogicalType::VARCHAR, LogicalType::INTEGER}) {
				for (const bool with_filter : {true, false}) {
					auto phys = plan_query("SELECT k FROM read_parquet('" + pq_path + "')");
					auto &scan = find_scan_in(phys->Root());
					auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
					scan.virtual_columns[FILE_ROW_GROUP_NUMBER_ID] = TableColumn("file_row_group_number", bad_type);
					mf_bind.virtual_columns[FILE_ROW_GROUP_NUMBER_ID] = TableColumn("file_row_group_number", bad_type);
					scan.column_ids = {ColumnIndex(FILE_ROW_GROUP_NUMBER_ID)};
					if (with_filter) {
						scan.table_filters = make_uniq<TableFilterSet>();
						const Value cmp_val = bad_type == LogicalType::VARCHAR ? Value("a") : Value::INTEGER(1);
						scan.table_filters->PushFilter(
						    ProjectionIndex(0),
						    make_uniq<ExpressionFilter>(BoundComparisonExpression::Create(
						        ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(bad_type, 0),
						        make_uniq<BoundConstantExpression>(cmp_val))));
					}
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
			// Negative & positive on duckskein_snapshot_scan for FILE_ROW_GROUP_NUMBER and ROW_NUMBER.
			{
				auto phys = plan_query("SELECT s, k FROM lake_vcol_check()");
				auto &scan = find_scan_in(phys->Root());
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
				REQUIRE(obstacle.empty());
				scan.function = frozen.function;

				// Positive: valid UBIGINT file_row_group_number in snapshot scan.
				{
					FrozenSnapshotScan ok = frozen;
					ok.virtual_columns[FILE_ROW_GROUP_NUMBER_ID] =
					    TableColumn("file_row_group_number", LogicalType::UBIGINT);
					auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {ok.entries[0].file});
					scan.virtual_columns[FILE_ROW_GROUP_NUMBER_ID] =
					    TableColumn("file_row_group_number", LogicalType::UBIGINT);
					scan.bind_data = MakeSnapshotBindData(ok, part_list);
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
				// Negative: tampered FILE_ROW_GROUP_NUMBER (VARCHAR and INTEGER) and ROW_NUMBER (VARCHAR).
				for (const auto &bad_entry : vector<pair<column_t, LogicalType>> {
				         {FILE_ROW_GROUP_NUMBER_ID, LogicalType::VARCHAR},
				         {FILE_ROW_GROUP_NUMBER_ID, LogicalType::INTEGER},
				         {COLUMN_IDENTIFIER_ROW_NUMBER, LogicalType::VARCHAR},
				     }) {
					FrozenSnapshotScan bad = frozen;
					bad.virtual_columns[bad_entry.first] = TableColumn("tampered", bad_entry.second);
					auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {bad.entries[0].file});
					scan.virtual_columns[bad_entry.first] = TableColumn("tampered", bad_entry.second);
					scan.bind_data = MakeSnapshotBindData(bad, part_list);
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}
			}
		});
	}

	SECTION("Unfiltered PhysicalTableScan without table_filters still enforces bind, type, and column_ids checks") {
		// Positive controls: unfiltered read_parquet with hive_partitioning, union_by_name, filename,
		// file_row_number, and explicit schema.
		for (const auto &sql : vector<string> {
		         "SELECT p, s, k, extra, filename, file_row_number FROM read_parquet('" + hive_glob +
		             "', hive_partitioning=true, union_by_name=true, filename=true, file_row_number=true) "
		             "ORDER BY p, k",
		         "SELECT s, k, filename, file_row_number FROM read_parquet('" + pq_path +
		             "', schema=MAP {'s': {'name': 's', 'type': 'VARCHAR', 'default_value': NULL}, "
		             "'k': {'name': 'k', 'type': 'INTEGER', 'default_value': NULL}}, "
		             "filename=true, file_row_number=true) ORDER BY k",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(!expected.empty());
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
		}

		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			// Positive control: unfiltered seq_scan on table containing a VIRTUAL generated column `g`.
			{
				auto phys = plan_query("SELECT s, k FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// Negative (a): unfiltered read_parquet where returned_types[0] == mf_bind.types[0] == INTEGER while
			// mf_bind.columns[0].type stays VARCHAR.
			{
				auto phys = plan_query("SELECT s FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				scan.returned_types[0] = LogicalType::INTEGER;
				mf_bind.types[0] = LogicalType::INTEGER;
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (b): unfiltered read_parquet with bare STRUCT in unprojected returned_types[2] + mf_bind.
			{
				auto phys = plan_query("SELECT k FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				const LogicalType bare_struct(LogicalTypeId::STRUCT);
				scan.returned_types[2] = bare_struct;
				mf_bind.types[2] = bare_struct;
				mf_bind.columns[2].type = bare_struct;
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (c): unfiltered read_parquet with bare STRUCT in unreferenced mf_bind.virtual_columns and
			// tampered generated column metadata on an unprojected column.
			{
				auto phys = plan_query("SELECT s FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				mf_bind.virtual_columns[VIRTUAL_COLUMN_START + 101] =
				    TableColumn("bad_v", LogicalType(LogicalTypeId::STRUCT));
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT s FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				auto &mf_bind = scan.bind_data->Cast<MultiFileBindData>();
				// Column 1 is `k INTEGER` (unprojected); marking it as filename_idx must be rejected unconditionally.
				mf_bind.reader_bind.filename_idx = 1;
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (d): unfiltered seq_scan with tampered returned_types[0], projected VIRTUAL generated column,
			// OOB ColumnIndex, and tampered unreferenced virtual_columns entry.
			{
				auto phys = plan_query("SELECT s FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				scan.returned_types[0] = LogicalType::INTEGER;
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT k FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				scan.column_ids = {ColumnIndex(2)}; // VIRTUAL generated column `g`.
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT k FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				const idx_t oob_idx = scan.returned_types.size();
				scan.returned_types.push_back(LogicalType::INTEGER);
				scan.names.push_back("bogus");
				scan.column_ids = {ColumnIndex(oob_idx)};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT k FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				REQUIRE(scan.table_filters == nullptr);
				scan.virtual_columns[COLUMN_IDENTIFIER_ROW_ID] = TableColumn("rowid", LogicalType::INTEGER);
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		});
	}

	SECTION("PhysicalComparisonJoin filter_pushdown probe_info, join_condition, and min_max_aggregates are validated") {
		// Distributed positive controls: join with runtime filter pushdown and integral/VARIANT cast chains.
		for (const auto &sql : vector<string> {
		         "SELECT p.s, p.k, b.bs FROM read_parquet('" + pq_path + "') p JOIN read_parquet('" + build_pq_path +
		             "') b ON p.k = b.bk WHERE b.bk < 10 ORDER BY p.k",
		         "SELECT p.s, p.k, b.bk_big FROM read_parquet('" + pq_path + "') p JOIN read_parquet('" +
		             build_pq_path + "') b ON p.k::BIGINT = b.bk_big WHERE b.bk_big < 10 ORDER BY p.k",
		         "SELECT p.id, b.bs FROM read_parquet('" + var_pq_path + "') p JOIN read_parquet('" + build_pq_path +
		             "') b ON p.v.a::INT = b.bk WHERE b.bk < 10 ORDER BY p.id",
		     }) {
			Run(con, "SET duckskein_execution = 'off'");
			const auto expected = Rows(*con.Query(sql));
			REQUIRE(!expected.empty());
			REQUIRE(Rows(*cluster.RunDistributed(sql)) == expected);
		}

		const string join_sql = "SELECT p.s, p.k, b.bs FROM read_parquet('" + pq_path + "') p JOIN read_parquet('" +
		                        build_pq_path + "') b ON p.k = b.bk WHERE b.bk < 10";
		const string cast_join_sql = "SELECT p.s, p.k, b.bk_big FROM read_parquet('" + pq_path +
		                             "') p JOIN read_parquet('" + build_pq_path +
		                             "') b ON p.k::BIGINT = b.bk_big WHERE b.bk_big < 10";

		Run(con, "SET duckskein_execution = 'off'");
		con.context->RunFunctionInTransaction([&]() {
			// Positive control: genuine self-contained PhysicalHashJoin with filter_pushdown->probe_info round-trips.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				REQUIRE(join.filter_pushdown != nullptr);
				REQUIRE(!join.filter_pushdown->probe_info.empty());
				REQUIRE(!join.filter_pushdown->probe_info[0].columns.empty());
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// Positive control: genuine cast-chain PhysicalHashJoin (INT -> BIGINT) round-trips.
			{
				auto phys = plan_query(cast_join_sql);
				auto &join = find_join_in(phys->Root());
				REQUIRE(join.filter_pushdown != nullptr);
				REQUIRE(!join.filter_pushdown->probe_info.empty());
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// Positive control: genuine STORAGE_ONLY join (CAST(CAST(k AS VARIANT) AS INT) = bk) round-trips.
			{
				auto phys =
				    plan_query("SELECT p.s, p.k FROM read_parquet('" + pq_path + "') p JOIN read_parquet('" +
				               build_pq_path + "') b ON CAST(CAST(p.k AS VARIANT) AS INT) = b.bk WHERE b.bk < 10");
				auto &join = find_join_in(phys->Root());
				REQUIRE(join.filter_pushdown != nullptr);
				REQUIRE(!join.filter_pushdown->probe_info.empty());
				REQUIRE(join.filter_pushdown->probe_info[0].columns[0].mode == JoinFilterPushdownMode::STORAGE_ONLY);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// Positive control: empty probe_info with valid join_condition & min_max_aggregates (cross-stage join).
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				REQUIRE(join.filter_pushdown != nullptr);
				join.filter_pushdown->probe_info.clear();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}

			// Negative (a): probe_column_index points to `s VARCHAR` while storage_type is INTEGER.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto &probe_scan = find_scan_in(join.children[0].get());
				REQUIRE(probe_scan.column_ids.size() >= 2);
				// Find the column_ids position of `s` (primary index 0, VARCHAR).
				idx_t s_pos = DConstants::INVALID_INDEX;
				for (idx_t i = 0; i < probe_scan.column_ids.size(); i++) {
					if (probe_scan.column_ids[i].GetPrimaryIndex() == 0) {
						s_pos = i;
						break;
					}
				}
				REQUIRE(s_pos != DConstants::INVALID_INDEX);
				join.filter_pushdown->probe_info[0].columns[0].probe_column_index.column_index = ProjectionIndex(s_pos);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (b): OOB join_filter_idx.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->probe_info[0].columns[0].join_filter_idx =
				    join.filter_pushdown->join_condition.size();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (c): OOB join_condition[0].
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->join_condition[0] = join.conditions.size();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (d): OOB probe_column_index and invalid ProjectionIndex().
			for (const ProjectionIndex bad_probe_idx : {ProjectionIndex(99), ProjectionIndex()}) {
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->probe_info[0].columns[0].probe_column_index.column_index = bad_probe_idx;
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (e): mismatched min_max_aggregates.size() and empty join_condition.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->min_max_aggregates.pop_back();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->join_condition.clear();
				join.filter_pushdown->min_max_aggregates.clear();
				join.filter_pushdown->probe_info.clear();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (f): tampered min_max_aggregates (wrong function at min slot, wrong type, wrong arity).
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				// Put `max` in the `min` slot (index 0).
				join.filter_pushdown->min_max_aggregates[0] = join.filter_pushdown->min_max_aggregates[1]->Copy();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto str_phys = plan_query("SELECT p.s FROM read_parquet('" + pq_path + "') p JOIN read_parquet('" +
				                           pq_path + "') b ON p.s = b.s WHERE b.k < 10");
				auto &str_join = find_join_in(str_phys->Root());
				REQUIRE(str_join.filter_pushdown != nullptr);
				// Replace INTEGER min aggregate with VARCHAR min aggregate.
				join.filter_pushdown->min_max_aggregates[0] = str_join.filter_pushdown->min_max_aggregates[0]->Copy();
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (g): bare STRUCT in storage_type and in runtime_filter_casts target_type.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->probe_info[0].columns[0].storage_type = LogicalType(LogicalTypeId::STRUCT);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->probe_info[0].columns[0].runtime_filter_casts.emplace_back(
				    LogicalType(LogicalTypeId::STRUCT), RuntimeFilterCastMode::DEFAULT_CAST);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Negative (h): unmatched / orphan target.dynamic_filters not owned by any decoded PhysicalTableScan.
			// Encode a join with two distinct scan dynamic_filters (id 0 and id 1) where probe_info references id 0,
			// and compare with probe_info referencing id 1 to locate the exact serialized dynamic_filters id byte,
			// then rewrite it to id 2 (causing DeserializeDynamicFilters to synthesize an orphan
			// DynamicTableFilterSet).
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto &probe_scan = find_scan_in(join.children[0].get());
				auto &build_scan = find_scan_in(join.children[1].get());
				REQUIRE(probe_scan.dynamic_filters != nullptr);
				build_scan.dynamic_filters = make_shared_ptr<DynamicTableFilterSet>();
				const auto enc_ref0 = EncodePlan(*con.context, phys->Root());
				join.filter_pushdown->probe_info[0].dynamic_filters = build_scan.dynamic_filters;
				const auto enc_ref1 = EncodePlan(*con.context, phys->Root());
				REQUIRE(enc_ref0.size() == enc_ref1.size());
				idx_t diff_pos = DConstants::INVALID_INDEX;
				for (idx_t i = 0; i < enc_ref0.size(); i++) {
					if (enc_ref0[i] != enc_ref1[i]) {
						REQUIRE(diff_pos == DConstants::INVALID_INDEX);
						diff_pos = i;
					}
				}
				REQUIRE(diff_pos != DConstants::INVALID_INDEX);
				string enc_orphan = enc_ref0;
				enc_orphan[diff_pos] = static_cast<char>(2);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, enc_orphan, restored), SerializationException);
			}
			// Negative (i): invalid mode, STORAGE_ONLY with non-empty casts, STORAGE_ONLY with NOT_DISTINCT_FROM,
			// mismatched RECONSTRUCT_EXPRESSION cast target type, non-integral cast step, and LHS/RHS type mismatch.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->probe_info[0].columns[0].mode = static_cast<JoinFilterPushdownMode>(99);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto &col = join.filter_pushdown->probe_info[0].columns[0];
				col.mode = JoinFilterPushdownMode::STORAGE_ONLY;
				col.runtime_filter_casts.emplace_back(LogicalType::BIGINT, RuntimeFilterCastMode::DEFAULT_CAST);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT p.s, p.k FROM read_parquet('" + pq_path + "') p JOIN read_parquet('" +
				                       build_pq_path + "') b ON p.k IS NOT DISTINCT FROM b.bk WHERE b.bk < 10");
				auto &join = find_join_in(phys->Root());
				REQUIRE(join.filter_pushdown != nullptr);
				REQUIRE(!join.filter_pushdown->probe_info.empty());
				join.filter_pushdown->probe_info[0].columns[0].mode = JoinFilterPushdownMode::STORAGE_ONLY;
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				join.filter_pushdown->probe_info[0].columns[0].runtime_filter_casts.emplace_back(
				    LogicalType::BIGINT, RuntimeFilterCastMode::DEFAULT_CAST);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto &casts = join.filter_pushdown->probe_info[0].columns[0].runtime_filter_casts;
				casts.emplace_back(LogicalType::VARCHAR, RuntimeFilterCastMode::DEFAULT_CAST);
				casts.emplace_back(LogicalType::INTEGER, RuntimeFilterCastMode::DEFAULT_CAST);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				// Tamper condition LHS expression return type so LHS != RHS.
				join.conditions[0].LeftReference() = make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				// Tamper condition comparison type to unsupported COMPARE_NOTEQUAL.
				join.conditions[0] =
				    JoinCondition(join.conditions[0].GetLHS().Copy(), join.conditions[0].GetRHS().Copy(),
				                  ExpressionType::COMPARE_NOTEQUAL);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			// Positive boundary control: 64 alternating {BIGINT, INTEGER} cast steps (== MAX_DYNAMIC_FILTER_DEPTH).
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto &casts = join.filter_pushdown->probe_info[0].columns[0].runtime_filter_casts;
				casts.clear();
				for (idx_t step = 0; step < 32; step++) {
					casts.emplace_back(LogicalType::BIGINT, RuntimeFilterCastMode::DEFAULT_CAST);
					casts.emplace_back(LogicalType::INTEGER, RuntimeFilterCastMode::DEFAULT_CAST);
				}
				REQUIRE(casts.size() == 64);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			// Negative: 66 alternating {BIGINT, INTEGER} cast steps (> MAX_DYNAMIC_FILTER_DEPTH) must be rejected.
			{
				auto phys = plan_query(join_sql);
				auto &join = find_join_in(phys->Root());
				auto &casts = join.filter_pushdown->probe_info[0].columns[0].runtime_filter_casts;
				casts.clear();
				for (idx_t step = 0; step < 33; step++) {
					casts.emplace_back(LogicalType::BIGINT, RuntimeFilterCastMode::DEFAULT_CAST);
					casts.emplace_back(LogicalType::INTEGER, RuntimeFilterCastMode::DEFAULT_CAST);
				}
				REQUIRE(casts.size() == 66);
				const auto encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
		});
	}

	SECTION("FULL_READ ColumnIndex::GetChildIndexes() is recursively validated on seq_scan, read_parquet, and "
	        "snapshot_scan") {
		const auto nested_dup_pq = dir.Path("nested_dup_check.parquet");
		Run(con, "SET duckskein_execution = 'off'");
		Run(con, "COPY (SELECT {'a': 1::INT, 'b': {'c': 2::INT, 'd': 'x'}} AS st, "
		         "{'a': 1::INT, 'b': 'y'}::VARIANT AS v, [1::INT, 2::INT] AS ls, "
		         "MAP {'k': 1::INT} AS mp) TO '" +
		             nested_dup_pq + "' (FORMAT parquet)");
		con.context->RunFunctionInTransaction([&]() {
			// Positive controls: valid FULL_READ partial struct (nested + leaf with HasType set, plus distinct
			// multiple children) on seq_scan and read_parquet, and valid FULL_READ VARIANT named children on
			// read_parquet.
			{
				auto phys = plan_query("SELECT st FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				ColumnIndex leaf(0);
				leaf.SetType(LogicalType::INTEGER);
				ColumnIndex nested_b(1, {std::move(leaf)});
				scan.column_ids = {ColumnIndex(3, {ColumnIndex(0), std::move(nested_b)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			{
				auto phys = plan_query("SELECT st FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(3, {ColumnIndex(0), ColumnIndex(1)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			{
				auto phys = plan_query("SELECT st FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(2, {ColumnIndex(0)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}
			{
				auto phys = plan_query("SELECT v FROM read_parquet('" + var_pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(1, {ColumnIndex("a", {ColumnIndex("nested")}), ColumnIndex("b")})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
			}

			// Negative cases on seq_scan (`local_full_t`: col 1 is `k INT`, col 3 is `st STRUCT(a, b)`):
			auto test_seq_col_idx = [&](ColumnIndex col_idx) {
				auto phys = plan_query("SELECT st FROM local_full_t");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {std::move(col_idx)};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			};
			// OOB STRUCT child index.
			test_seq_col_idx(ColumnIndex(3, {ColumnIndex(99)}));
			// Named child on STRUCT.
			test_seq_col_idx(ColumnIndex(3, {ColumnIndex("a")}));
			// FULL_READ STRUCT with PUSHDOWN_EXTRACT child.
			{
				ColumnIndex pe_leaf(0);
				pe_leaf.SetType(LogicalType::INTEGER);
				ColumnIndex pe_child(1, {std::move(pe_leaf)});
				pe_child.SetType(LogicalType::STRUCT({{"c", LogicalType::INTEGER}, {"d", LogicalType::VARCHAR}}));
				pe_child.SetPushdownExtract();
				test_seq_col_idx(ColumnIndex(3, {std::move(pe_child)}));
			}
			// Child with bare STRUCT type under FULL_READ.
			{
				ColumnIndex bad_child(0);
				bad_child.SetType(LogicalType(LogicalTypeId::STRUCT));
				test_seq_col_idx(ColumnIndex(3, {std::move(bad_child)}));
			}
			// Child under scalar column `k`.
			test_seq_col_idx(ColumnIndex(1, {ColumnIndex(0)}));
			// Child under virtual column `rowid`.
			test_seq_col_idx(ColumnIndex(COLUMN_IDENTIFIER_ROW_ID, {ColumnIndex(0)}));
			// Duplicate STRUCT child primary index (top-level and nested).
			test_seq_col_idx(ColumnIndex(3, {ColumnIndex(0), ColumnIndex(0)}));
			test_seq_col_idx(ColumnIndex(3, {ColumnIndex(1, {ColumnIndex(0), ColumnIndex(0)})}));

			// Negative cases on read_parquet: OOB STRUCT child, named STRUCT child, numeric VARIANT child,
			// duplicate VARIANT named children (top-level and nested), excessive FULL_READ nesting depth on VARIANT,
			// and child under virtual column.
			{
				auto phys = plan_query("SELECT st FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(2, {ColumnIndex(99)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT v FROM read_parquet('" + var_pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(1, {ColumnIndex(0)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT v FROM read_parquet('" + var_pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(1, {ColumnIndex("a"), ColumnIndex("a")})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT v FROM read_parquet('" + var_pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(1, {ColumnIndex("a", {ColumnIndex("x"), ColumnIndex("x")})})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT v FROM read_parquet('" + var_pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				ColumnIndex deep("leaf");
				for (idx_t d = 0; d < 70; d++) {
					deep = ColumnIndex("f", {std::move(deep)});
				}
				scan.column_ids = {ColumnIndex(1, {std::move(deep)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}
			{
				auto phys = plan_query("SELECT filename FROM read_parquet('" + pq_path + "')");
				auto &scan = find_scan_in(phys->Root());
				scan.column_ids = {ColumnIndex(MultiFileReader::COLUMN_IDENTIFIER_FILENAME, {ColumnIndex(0)})};
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}

			// Negative on duckskein_snapshot_scan: virtual column of STRUCT type with child index.
			{
				auto spec = make_shared_ptr<LakehouseTableSpec>();
				spec->files = {OpenFileInfo(pq_path)};
				spec->mapping = MultiFileColumnMappingMode::BY_NAME;
				spec->schema = {MultiFileColumnDefinition("s", LogicalType::VARCHAR),
				                MultiFileColumnDefinition("k", LogicalType::INTEGER)};
				RegisterLakehouseTable(cluster.Instance(0), "lake_vcol_child_check", spec);
				auto phys = plan_query("SELECT s, k FROM lake_vcol_child_check()");
				auto &scan = find_scan_in(phys->Root());
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
				const column_t custom_vcol = VIRTUAL_COLUMN_START + 250;
				const LogicalType st_type = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
				frozen.virtual_columns[custom_vcol] = TableColumn("struct_vcol", st_type);
				scan.virtual_columns[custom_vcol] = TableColumn("struct_vcol", st_type);
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.function = frozen.function;
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.column_ids = {ColumnIndex(custom_vcol, {ColumnIndex(0)})};
				scan.table_filters.reset();
				const auto encoded = EncodePlan(*con.context, scan);
				PhysicalPlan restored(Allocator::Get(*con.context));
				REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
			}

			// Positive & negative duplicate child checks on duckskein_snapshot_scan (STRUCT, VARIANT, LIST, MAP).
			{
				const LogicalType inner_st =
				    LogicalType::STRUCT({{"c", LogicalType::INTEGER}, {"d", LogicalType::VARCHAR}});
				const LogicalType outer_st = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", inner_st}});
				MultiFileColumnDefinition col_mp("mp", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER));
				col_mp.children.emplace_back("key", LogicalType::VARCHAR);
				col_mp.children.emplace_back("value", LogicalType::INTEGER);

				auto spec = make_shared_ptr<LakehouseTableSpec>();
				spec->files = {OpenFileInfo(nested_dup_pq)};
				spec->mapping = MultiFileColumnMappingMode::BY_NAME;
				spec->schema = {
				    MultiFileColumnDefinition::CreateNested("st", outer_st),
				    MultiFileColumnDefinition("v", LogicalType::VARIANT()),
				    MultiFileColumnDefinition::CreateNested("ls", LogicalType::LIST(LogicalType::INTEGER)),
				    std::move(col_mp),
				};
				RegisterLakehouseTable(cluster.Instance(0), "lake_dup_col_check", spec);
				auto phys = plan_query("SELECT st, v, ls, mp FROM lake_dup_col_check()");
				auto &scan = find_scan_in(phys->Root());
				FrozenSnapshotScan frozen;
				string obstacle;
				REQUIRE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
				auto part_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {frozen.entries[0].file});
				scan.function = frozen.function;
				scan.bind_data = MakeSnapshotBindData(frozen, part_list);
				scan.projection_ids.clear();
				scan.table_filters.reset();

				// Positive controls: distinct children on STRUCT, VARIANT, LIST, and MAP pass validation.
				scan.column_ids = {
				    ColumnIndex(0, {ColumnIndex(0), ColumnIndex(1)}),
				    ColumnIndex(1, {ColumnIndex("a"), ColumnIndex("b")}),
				};
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));
				{
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, encoded, restored));
				}
				scan.column_ids = {
				    ColumnIndex(2, {ColumnIndex(0)}),
				    ColumnIndex(3, {ColumnIndex(0), ColumnIndex(1)}),
				};
				REQUIRE_NOTHROW(ValidateDecodedSnapshotScan(*con.context, scan));

				// Negative: duplicate STRUCT child index (top-level and nested) rejected by ValidateDecodedSnapshotScan
				// and DecodePlan.
				for (auto bad_st : vector<ColumnIndex> {
				         ColumnIndex(0, {ColumnIndex(0), ColumnIndex(0)}),
				         ColumnIndex(0, {ColumnIndex(1, {ColumnIndex(0), ColumnIndex(0)})}),
				     }) {
					scan.column_ids = {std::move(bad_st)};
					REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}

				// Negative: duplicate VARIANT field name (top-level and nested) rejected by ValidateDecodedSnapshotScan
				// and DecodePlan.
				for (auto bad_v : vector<ColumnIndex> {
				         ColumnIndex(1, {ColumnIndex("a"), ColumnIndex("a")}),
				         ColumnIndex(1, {ColumnIndex("a", {ColumnIndex("x"), ColumnIndex("x")})}),
				     }) {
					scan.column_ids = {std::move(bad_v)};
					REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
					const auto encoded = EncodePlan(*con.context, scan);
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}

				// Negative: duplicate LIST and MAP child indices rejected by ValidateDecodedSnapshotScan.
				scan.column_ids = {ColumnIndex(2, {ColumnIndex(0), ColumnIndex(0)})};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				scan.column_ids = {ColumnIndex(3, {ColumnIndex(0), ColumnIndex(0)})};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
				scan.column_ids = {ColumnIndex(3, {ColumnIndex(1), ColumnIndex(1)})};
				REQUIRE_THROWS_AS(ValidateDecodedSnapshotScan(*con.context, scan), SerializationException);
			}
		});
	}
}

TEST_CASE("A3: PhysicalDP recognizes custom lakehouse MultiFileReader scans as Worker-partitioned "
          "(DSK-OPT-026, DSK-SOURCE-018)",
          "[lakehouse][dp_optimizer]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	vector<OpenFileInfo> files_a;
	vector<OpenFileInfo> files_b;
	for (int p = 0; p < 4; p++) {
		const string pa = dir.Path("dp_lake_a_" + to_string(p) + ".parquet");
		const string pb = dir.Path("dp_lake_b_" + to_string(p) + ".parquet");
		Run(con, "COPY (SELECT (i % 400)::BIGINT AS k, i::BIGINT AS v FROM range(" + to_string(p * 1500) + ", " +
		             to_string((p + 1) * 1500) + ") t(i)) TO '" + pa + "' (FORMAT PARQUET)");
		Run(con, "COPY (SELECT (i % 400)::BIGINT AS k, (i * 2)::BIGINT AS w FROM range(" + to_string(p * 1500) + ", " +
		             to_string((p + 1) * 1500) + ") t(i)) TO '" + pb + "' (FORMAT PARQUET)");
		files_a.emplace_back(pa);
		files_b.emplace_back(pb);
	}
	const string ps = dir.Path("dp_lake_small.parquet");
	Run(con,
	    "COPY (SELECT i::BIGINT AS k, (i % 10)::BIGINT AS tag FROM range(200) t(i)) TO '" + ps + "' (FORMAT PARQUET)");

	auto make_spec = [](vector<OpenFileInfo> files, const string &val_name) {
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = std::move(files);
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {
		    MultiFileColumnDefinition("k", LogicalType::BIGINT),
		    MultiFileColumnDefinition(val_name, LogicalType::BIGINT),
		};
		return spec;
	};
	RegisterLakehouseTable(cluster.Instance(0), "dp_lake_a", make_spec(files_a, "v"));
	RegisterLakehouseTable(cluster.Instance(0), "dp_lake_b", make_spec(files_b, "w"));
	RegisterLakehouseTable(cluster.Instance(0), "dp_lake_small", make_spec({OpenFileInfo(ps)}, "tag"));

	// Multi-way CTE self-join on custom lakehouse scan must keep CTE materialized on Workers with DP hash alignment.
	const string cte_sql = "WITH c AS MATERIALIZED (SELECT k, sum(v) AS sv FROM dp_lake_a() GROUP BY k) "
	                       "SELECT count(*), sum(c1.sv + c2.sv) FROM c c1 JOIN c c2 ON c1.k = c2.k";
	cluster.Compare(cte_sql);
	const string cte_plan = GetPlan(*Run(con, "EXPLAIN " + cte_sql));
	INFO(cte_plan);
	REQUIRE(StringUtil::Contains(cte_plan, "Kind: MATERIALIZED"));
	REQUIRE(StringUtil::Contains(cte_plan, "Kind: REPARTITION"));

	// Window + join on custom lakehouse tables executes distributed on Workers and matches local oracle.
	const string join_sql = "SELECT count(*), sum(a.v + b.w + s.tag) "
	                        "FROM dp_lake_a() a "
	                        "JOIN dp_lake_b() b ON a.k = b.k "
	                        "JOIN dp_lake_small() s ON a.k = s.k";
	cluster.Compare(join_sql);
	const string join_plan = GetPlan(*Run(con, "EXPLAIN " + join_sql));
	INFO(join_plan);
	REQUIRE(StringUtil::Contains(join_plan, "Exchange:"));

	// Repeated small custom lakehouse scan across UNION branches triggers shared broadcast / Worker execution cleanly.
	const string shared_sql = "SELECT sum(x) FROM ("
	                          "  SELECT a.v + s.tag AS x FROM dp_lake_a() a JOIN dp_lake_small() s ON a.k = s.k "
	                          "  UNION ALL "
	                          "  SELECT b.w + s.tag AS x FROM dp_lake_b() b JOIN dp_lake_small() s ON b.k = s.k"
	                          ") u";
	cluster.Compare(shared_sql);
}

TEST_CASE("M5-A10: Failed TryFreezeSnapshotScan leaves MultiFileBindData unmutated for Coordinator fallback "
          "(DSK-SOURCE-018, DSK-SOURCE-019)",
          "[lakehouse]") {
	TestCluster cluster(3);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const string f0 = dir.Path("m5a10_0.parquet");
	const string f1 = dir.Path("m5a10_1.parquet");
	Run(con, "COPY (SELECT i::BIGINT AS id, i * 10 AS v FROM range(50) t(i)) TO '" + f0 + "' (FORMAT PARQUET)");
	Run(con, "COPY (SELECT (i + 50)::BIGINT AS id, (i + 50) * 10 AS v FROM range(50) t(i)) TO '" + f1 +
	             "' (FORMAT PARQUET)");

	auto fail_now = make_shared_ptr<std::atomic<bool>>(false);
	auto make_fail_spec = [&](bool throw_on_second_file) {
		auto spec = make_shared_ptr<LakehouseTableSpec>();
		spec->files = {OpenFileInfo(f0), OpenFileInfo(f1)};
		spec->mapping = MultiFileColumnMappingMode::BY_NAME;
		spec->schema = {
		    MultiFileColumnDefinition("id", LogicalType::BIGINT),
		    MultiFileColumnDefinition("v", LogicalType::BIGINT),
		};
		if (throw_on_second_file) {
			spec->enrich_file = [fail_now](const OpenFileInfo &file, idx_t file_idx) -> OpenFileInfo {
				if (file_idx == 1 && fail_now->load()) {
					throw IOException("simulated transient CreateReader failure on file 1");
				}
				return file;
			};
		} else {
			// Valid locally in DuckDB, rejected by TryFreezeSnapshotScan after reading file 0 (custom mapping expr).
			spec->populate_union_readers = true;
			spec->custom_mapping_expr = true;
		}
		return spec;
	};

	auto plan_scan = [&](const string &table_name, unique_ptr<PhysicalPlan> &out_plan) -> PhysicalTableScan & {
		auto &ctx = *con.context;
		Parser parser(ctx);
		parser.ParseQuery("SELECT id, v FROM " + table_name + "()");
		Planner planner(ctx);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, ctx);
		auto logical = optimizer.Optimize(std::move(planner.plan));
		PhysicalPlanGenerator gen(ctx);
		out_plan = gen.Plan(std::move(logical));
		PhysicalTableScan *found = nullptr;
		std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
			if (op.type == PhysicalOperatorType::TABLE_SCAN) {
				found = &op.Cast<PhysicalTableScan>();
				return;
			}
			for (auto &ch : op.children) {
				walk(ch.get());
			}
		};
		walk(out_plan->Root());
		REQUIRE(found != nullptr);
		return *found;
	};

	SECTION("Non-throwing freeze rejection preserves MultiFileBindData state and local fallback succeeds") {
		RegisterLakehouseTable(cluster.Instance(0), "lake_fail_clean", make_fail_spec(/*throw_on_second_file=*/false));
		Run(con, "SET duckskein_execution = 'off'");
		con.BeginTransaction();
		unique_ptr<PhysicalPlan> phys;
		auto &scan = plan_scan("lake_fail_clean", phys);
		const auto &mbd = scan.bind_data->Cast<MultiFileBindData>();
		const auto *orig_initial_reader = mbd.initial_reader.get();
		const auto *orig_file_list = mbd.file_list.get();
		const idx_t orig_union_readers = mbd.union_readers.size();

		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE_FALSE(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle));
		REQUIRE(!obstacle.empty());
		// Original MultiFileBindData must be completely untouched.
		REQUIRE(mbd.initial_reader.get() == orig_initial_reader);
		REQUIRE(mbd.file_list.get() == orig_file_list);
		REQUIRE(mbd.union_readers.size() == orig_union_readers);
		con.Rollback();

		// End-to-end query in duckskein_execution = 'on' falls back cleanly to Coordinator local execution!
		Run(con, "SET duckskein_execution = 'on'");
		const auto res_on = Run(con, "SELECT count(*), sum(id), sum(v) FROM lake_fail_clean()");
		Run(con, "SET duckskein_execution = 'off'");
		const auto res_off = Run(con, "SELECT count(*), sum(id), sum(v) FROM lake_fail_clean()");
		Run(con, "SET duckskein_execution = 'on'");
		REQUIRE(res_on->ToString() == res_off->ToString());
		REQUIRE(StringUtil::Contains(res_on->ToString(), "100"));
	}

	SECTION("Exception mid-freeze restores borrowed multi_file_reader via RAII guard") {
		fail_now->store(false);
		auto spec = make_fail_spec(/*throw_on_second_file=*/true);
		spec->disable_reader_copy = true;
		RegisterLakehouseTable(cluster.Instance(0), "lake_fail_throw", std::move(spec));
		Run(con, "SET duckskein_execution = 'off'");
		con.BeginTransaction();
		unique_ptr<PhysicalPlan> phys;
		auto &scan = plan_scan("lake_fail_throw", phys);
		const auto &mbd = scan.bind_data->Cast<MultiFileBindData>();
		const auto *orig_reader = mbd.multi_file_reader.get();
		const auto *orig_initial_reader = mbd.initial_reader.get();
		const auto *orig_file_list = mbd.file_list.get();
		const idx_t orig_union_readers = mbd.union_readers.size();

		fail_now->store(true);
		FrozenSnapshotScan frozen;
		string obstacle;
		REQUIRE_THROWS_AS(TryFreezeSnapshotScan(*con.context, scan, frozen, obstacle), IOException);
		fail_now->store(false);
		// RAII guard restored borrowed multi_file_reader and left original bind_data unmutated across throw.
		REQUIRE(mbd.multi_file_reader.get() == orig_reader);
		REQUIRE(mbd.initial_reader.get() == orig_initial_reader);
		REQUIRE(mbd.file_list.get() == orig_file_list);
		REQUIRE(mbd.union_readers.size() == orig_union_readers);
		con.Rollback();
		Run(con, "SET duckskein_execution = 'on'");
	}
}
