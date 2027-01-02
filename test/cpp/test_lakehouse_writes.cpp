#include "test_certificates.hpp"
#include "test_cluster.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/cast/bound_cast_data.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/cast/cast_statistics.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/fragmenter.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <set>
#include <thread>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

vector<string> SortedFiles(const string &path) {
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

idx_t CountSubstring(const string &haystack, const string &needle) {
	idx_t count = 0;
	for (size_t pos = haystack.find(needle); pos != string::npos; pos = haystack.find(needle, pos + needle.size())) {
		count++;
	}
	return count;
}

struct WriteRemoteFsAudit {
	std::mutex lock;
	idx_t authenticated_opens = 0;
	idx_t rejected_opens = 0;
	idx_t authenticated_removes = 0;
};

class WriteSecretRemoteFS : public FileSystem {
public:
	WriteSecretRemoteFS(string prefix_p, string backing_dir_p, string expected_key_id_p, string expected_secret_p,
	                    shared_ptr<WriteRemoteFsAudit> audit_p)
	    : prefix(std::move(prefix_p)), backing_dir(std::move(backing_dir_p)),
	      expected_key_id(std::move(expected_key_id_p)), expected_secret(std::move(expected_secret_p)),
	      audit(std::move(audit_p)) {
	}

	bool CanHandleFile(const string &fpath) override {
		return StringUtil::StartsWith(NormalizeRemote(fpath), prefix);
	}
	string GetName() const override {
		return "WriteSecretRemoteFS";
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
		VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/false);
		local_fs.CreateDirectoriesRecursive(ToLocal(directory));
	}
	bool CreateDirectoryExtended(const string &directory, const CreateDirectoryOptions &,
	                             optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/false);
		const auto local_dir = ToLocal(directory);
		const bool existed = local_fs.DirectoryExists(local_dir);
		local_fs.CreateDirectoriesRecursive(local_dir);
		return !existed;
	}
	void RemoveDirectory(const string &directory, optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/true);
		local_fs.RemoveDirectory(ToLocal(directory));
	}
	bool RemoveDirectoryExtended(const string &directory, const RemoveDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(directory), opener, /*is_remove=*/true);
		return local_fs.RemoveDirectoryExtended(ToLocal(directory), options, opener);
	}
	void RemoveFile(const string &filename, optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(filename), opener, /*is_remove=*/true);
		local_fs.RemoveFile(ToLocal(filename));
	}
	bool TryRemoveFile(const string &filename, optional_ptr<FileOpener> opener) override {
		VerifySecret(OpenFileInfo(filename), opener, /*is_remove=*/true);
		return local_fs.TryRemoveFile(ToLocal(filename));
	}
	bool ListFiles(const string &directory, const std::function<void(const string &, bool)> &callback,
	               FileOpener *opener) override {
		return local_fs.ListFiles(ToLocal(directory), callback, opener);
	}
	vector<OpenFileInfo> Glob(const string &path, FileOpener *opener) override {
		const auto matches = local_fs.Glob(ToLocal(path), opener);
		vector<OpenFileInfo> result;
		for (auto match : matches) {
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
		return backing_dir + "/" + NormalizeRemote(remote).substr(prefix.size());
	}
	void VerifySecret(const OpenFileInfo &file, optional_ptr<FileOpener> opener, bool is_remove) {
		if (!opener) {
			std::lock_guard<std::mutex> guard(audit->lock);
			audit->rejected_opens++;
			throw PermissionException("missing FileOpener for storage secret validation");
		}
		OpenFileInfo normalized = file;
		normalized.path = NormalizeRemote(file.path);
		FileOpenerInfo info(normalized);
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
	}

	LocalFileSystem local_fs;
	string prefix;
	string backing_dir;
	string expected_key_id;
	string expected_secret;
	shared_ptr<WriteRemoteFsAudit> audit;
};

void RegisterWriteTestSecretType(DuckDB &db, const string &type_name) {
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
// Mock Lakehouse Subclass Harness (models IcebergCopyToFile & IcebergInsert)
//===--------------------------------------------------------------------===//

struct MockIcebergCatalogState {
	std::mutex lock;
	bool active = false;
	bool deferred_ctas = false;
	bool fail_create_table = false;
	bool fail_in_finalize = false;
	bool leave_path_empty_on_materialize = false;
	bool clear_bind_data_on_materialize = false;
	bool add_encryption_on_materialize = false;
	bool add_session_path_expr_on_materialize = false;
	bool add_unaligned_order_on_materialize = false;
	bool add_oob_partition_on_materialize = false;
	bool change_return_types_on_materialize = false;
	bool change_return_type_enum_on_materialize = false;
	bool add_volatile_path_expr_on_materialize = false;
	bool change_path_expr_on_materialize = false;
	bool add_order_at_plan_time = false;
	bool add_partition_path_expr_at_plan_time = false;
	bool partition_path_expr_uses_session = false;
	bool partition_path_expr_is_lossy = false;
	bool partition_path_expr_is_volatile = false;
	bool partition_path_expr_is_oob = false;
	bool set_overwrite_at_plan_time = false;
	bool set_error_on_conflict_at_plan_time = false;
	bool set_write_empty_file_at_plan_time = false;
	bool force_changed_rows_subclass = false;
	bool clear_bind_data_at_plan_time = false;
	bool create_unknown_subclass = false;
	bool use_non_uuid_pattern_on_materialize = false;
	bool switch_to_overwrite_on_materialize = false;
	bool switch_to_overwrite_or_ignore_on_materialize = false;
	bool mutate_partition_cols_on_materialize = false;
	bool mutate_expected_types_on_materialize = false;
	bool mutate_query_names_on_materialize = false;
	bool set_use_tmp_file_on_materialize = false;
	bool keep_preset_path_for_deferred = false;
	bool add_custom_cast_order_at_plan_time = false;
	bool partition_path_expr_unnormalized_collision = false;
	bool partition_path_expr_dot_names = false;
	string deferred_target_path;
	// Optional per-table secret registered inside EnsureTableCreated (models Iceberg PrepareIcebergScanFromEntry).
	string secret_scope;
	string secret_key_id;
	string secret_value;
	string table_name = "iceberg_tbl";

	idx_t create_table_calls = 0;
	vector<string> committed_files;
	idx_t committed_rows = 0;
	string committed_table_name;
};

// Models upstream IcebergCopyToFile: inherits PhysicalCopyToFile (typeid != PhysicalCopyToFile), creates the table and
// resolves target path / bind_data / per-table credentials lazily inside GetGlobalSinkState() when CTAS is active.
class MockIcebergCopyToFile : public PhysicalCopyToFile {
public:
	MockIcebergCopyToFile(PhysicalPlan &physical_plan, vector<LogicalType> types_p, CopyFunction function_p,
	                      unique_ptr<FunctionData> bind_data_p, idx_t estimated_cardinality_p,
	                      shared_ptr<MockIcebergCatalogState> catalog_p, bool is_ctas_p)
	    : PhysicalCopyToFile(physical_plan, std::move(types_p), std::move(function_p), std::move(bind_data_p),
	                         estimated_cardinality_p),
	      catalog(std::move(catalog_p)), is_ctas(is_ctas_p), mutable_self(*this) {
	}

	string GetName() const override {
		return is_ctas ? "CREATE TABLE & COPY TO FILE" : PhysicalCopyToFile::GetName();
	}

	const string &GetCreatedTableName() const {
		return created_table_name;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		if (is_ctas) {
			EnsureTableCreated(context);
		}
		auto &fs = FileSystem::GetFileSystem(context);
		if (!file_path.empty() && !fs.IsRemoteFile(file_path)) {
			try {
				fs.CreateDirectoriesRecursive(file_path);
			} catch (const std::exception &) {
			}
		}
		return PhysicalCopyToFile::GetGlobalSinkState(context);
	}

private:
	void EnsureTableCreated(ClientContext &context) const {
		std::lock_guard<std::mutex> guard(create_lock);
		if (!created_table_name.empty()) {
			return;
		}
		{
			std::lock_guard<std::mutex> cguard(catalog->lock);
			catalog->create_table_calls++;
		}
		if (catalog->fail_create_table) {
			throw CatalogException("simulated Iceberg CTAS: table already exists");
		}
		auto &self = mutable_self.get();
		if (!catalog->secret_scope.empty()) {
			auto &sm = SecretManager::Get(context);
			auto secret = make_uniq<KeyValueSecret>(vector<string> {catalog->secret_scope}, "s3", "config",
			                                        "iceberg_table_secret");
			secret->secret_map["key_id"] = Value(catalog->secret_key_id);
			secret->secret_map["secret"] = Value(catalog->secret_value);
			secret->redact_keys.insert("secret");
			sm.RegisterSecret(CatalogTransaction::GetSystemCatalogTransaction(context), std::move(secret),
			                  OnCreateConflict::REPLACE_ON_CONFLICT, SecretPersistType::TEMPORARY,
			                  SecretManager::TEMPORARY_STORAGE_NAME);
		}
		if (!catalog->leave_path_empty_on_materialize) {
			self.file_path = catalog->deferred_target_path;
		}
		if (catalog->clear_bind_data_on_materialize) {
			self.bind_data.reset();
		}
		if (catalog->add_encryption_on_materialize) {
			auto info = make_uniq<CopyInfo>();
			info->file_path = self.file_path;
			info->format = "parquet";
			info->is_from = false;
			info->options["encryption_config"].push_back(Value::STRUCT({{"footer_key", Value("ice_enc_key")}}));
			CopyFunctionBindInput bind_input(*info);
			self.bind_data = self.function.copy_to_bind(context, bind_input, self.names, self.expected_types);
		}
		if (catalog->add_session_path_expr_on_materialize) {
			FunctionBinder binder(context);
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundConstantExpression>(Value("threads")));
			ErrorData err;
			self.partition_path_expression =
			    binder.BindScalarFunction(DEFAULT_SCHEMA, "current_setting", std::move(args), err);
		}
		if (catalog->add_unaligned_order_on_materialize) {
			self.order_columns.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                                make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
		}
		if (catalog->add_oob_partition_on_materialize) {
			self.partition_output = true;
			self.partition_columns = {self.expected_types.size()};
			self.expected_types.push_back(LogicalType::BIGINT);
			self.names.emplace_back("extra_p");
		}
		if (catalog->change_return_types_on_materialize) {
			self.types = {LogicalType::BIGINT};
		}
		if (catalog->change_return_type_enum_on_materialize) {
			self.return_type = CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES;
		}
		if (catalog->add_volatile_path_expr_on_materialize) {
			FunctionBinder binder(context);
			vector<unique_ptr<Expression>> args;
			ErrorData err;
			auto rnd = binder.BindScalarFunction(DEFAULT_SCHEMA, "random", std::move(args), err);
			self.partition_path_expression =
			    BoundCastExpression::AddCastToType(context, std::move(rnd), LogicalType::VARCHAR);
		}
		if (catalog->change_path_expr_on_materialize) {
			FunctionBinder binder(context);
			vector<unique_ptr<Expression>> args;
			args.push_back(make_uniq<BoundConstantExpression>(Value("alt_")));
			args.push_back(BoundCastExpression::AddCastToType(
			    context, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0), LogicalType::VARCHAR));
			ErrorData err;
			self.partition_path_expression = binder.BindScalarFunction(DEFAULT_SCHEMA, "concat", std::move(args), err);
		}
		if (catalog->use_non_uuid_pattern_on_materialize) {
			self.filename_pattern = FilenamePattern();
			self.overwrite_mode = CopyOverwriteMode::COPY_APPEND;
		}
		if (catalog->switch_to_overwrite_on_materialize) {
			self.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE;
		}
		if (catalog->switch_to_overwrite_or_ignore_on_materialize) {
			self.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
		}
		if (catalog->mutate_partition_cols_on_materialize && !self.partition_columns.empty()) {
			self.partition_columns[0] = (self.partition_columns[0] == 0) ? 1 : 0;
		}
		if (catalog->mutate_expected_types_on_materialize && !self.expected_types.empty()) {
			self.expected_types[0] = LogicalType::VARCHAR;
		}
		if (catalog->mutate_query_names_on_materialize) {
			self.query_names.emplace_back("extra_mismatched_name");
		}
		if (catalog->set_use_tmp_file_on_materialize) {
			self.use_tmp_file = true;
		}
		created_table_name = catalog->table_name;
	}

	shared_ptr<MockIcebergCatalogState> catalog;
	bool is_ctas = false;
	reference<MockIcebergCopyToFile> mutable_self;
	mutable std::mutex create_lock;
	mutable string created_table_name;
};

class UnknownCustomCopyToFile : public PhysicalCopyToFile {
public:
	UnknownCustomCopyToFile(PhysicalPlan &physical_plan, vector<LogicalType> types_p, CopyFunction function_p,
	                        unique_ptr<FunctionData> bind_data_p, idx_t estimated_cardinality_p)
	    : PhysicalCopyToFile(physical_plan, std::move(types_p), std::move(function_p), std::move(bind_data_p),
	                         estimated_cardinality_p) {
	}
	string GetName() const override {
		return "UNKNOWN_CUSTOM_COPY";
	}
};

class PhysicalMockIcebergInsert : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	PhysicalMockIcebergInsert(PhysicalPlan &plan, vector<LogicalType> types_p,
	                          shared_ptr<MockIcebergCatalogState> catalog_p,
	                          optional_ptr<MockIcebergCopyToFile> ctas_copy_p)
	    : PhysicalOperator(plan, TYPE, std::move(types_p), 1), catalog(std::move(catalog_p)),
	      ctas_copy_op(ctas_copy_p) {
	}

	string GetName() const override {
		return "MOCK_ICEBERG_INSERT";
	}
	bool IsSink() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}

	struct State : public GlobalSinkState {
		State(ClientContext &context, const vector<LogicalType> &types) : rows(context, types) {
		}
		ColumnDataCollection rows;
		vector<string> files;
		idx_t total_rows = 0;
	};
	struct SourceState : public GlobalSourceState {
		ColumnDataScanState scan_state;
		bool initialized = false;
	};

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<State>(context, types);
	}
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		return make_uniq<SourceState>();
	}
	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		if (ctas_copy_op && ctas_copy_op->GetCreatedTableName().empty()) {
			throw InternalException("MockIcebergInsert::Sink saw uncreated CTAS table");
		}
		auto &state = input.global_state.Cast<State>();
		state.rows.Append(chunk);
		for (idx_t r = 0; r < chunk.size(); r++) {
			const auto fn = chunk.GetValue(0, r);
			if (!fn.IsNull()) {
				state.files.push_back(fn.GetValue<string>());
				state.total_rows += chunk.GetValue(1, r).GetValue<idx_t>();
			}
		}
		return SinkResultType::NEED_MORE_INPUT;
	}
	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &, OperatorSinkFinalizeInput &input) const override {
		if (ctas_copy_op && ctas_copy_op->GetCreatedTableName().empty()) {
			throw InternalException("MockIcebergInsert::Finalize saw uncreated CTAS table");
		}
		if (catalog->fail_in_finalize) {
			throw TransactionException("simulated Iceberg snapshot commit conflict");
		}
		auto &state = input.global_state.Cast<State>();
		std::lock_guard<std::mutex> guard(catalog->lock);
		catalog->committed_files.insert(catalog->committed_files.end(), state.files.begin(), state.files.end());
		catalog->committed_rows += state.total_rows;
		catalog->committed_table_name = ctas_copy_op ? ctas_copy_op->GetCreatedTableName() : catalog->table_name;
		return SinkFinalizeType::READY;
	}
	SourceResultType GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const override {
		const auto &sink = sink_state->Cast<State>();
		auto &source = input.global_state.Cast<SourceState>();
		if (!source.initialized) {
			sink.rows.InitializeScan(source.scan_state);
			source.initialized = true;
		}
		sink.rows.Scan(source.scan_state, chunk);
		return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
	}

private:
	shared_ptr<MockIcebergCatalogState> catalog;
	optional_ptr<MockIcebergCopyToFile> ctas_copy_op;
};

class LogicalMockIcebergWrite : public LogicalExtensionOperator {
public:
	LogicalMockIcebergWrite(unique_ptr<LogicalOperator> copy_op, shared_ptr<MockIcebergCatalogState> catalog_p)
	    : catalog(std::move(catalog_p)) {
		children.push_back(std::move(copy_op));
	}

	string GetName() const override {
		return "LOGICAL_MOCK_ICEBERG_WRITE";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}
	bool SupportSerialization() const override {
		return false;
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &base_copy_op = planner.CreatePlan(*children[0]);
		auto &base_copy = base_copy_op.Cast<PhysicalCopyToFile>();
		auto &phys = planner.PlanRef();

		if (catalog->create_unknown_subclass) {
			auto &unknown =
			    phys.Make<UnknownCustomCopyToFile>(base_copy.types, base_copy.function, std::move(base_copy.bind_data),
			                                       base_copy.estimated_cardinality)
			        .Cast<UnknownCustomCopyToFile>();
			unknown.names = base_copy.names;
			unknown.expected_types = base_copy.expected_types;
			unknown.file_path = base_copy.file_path;
			unknown.filename_pattern = base_copy.filename_pattern;
			unknown.file_extension = base_copy.file_extension;
			unknown.parallel = base_copy.parallel;
			unknown.per_thread_output = base_copy.per_thread_output;
			unknown.batch_size = base_copy.batch_size;
			unknown.batch_size_bytes = base_copy.batch_size_bytes;
			unknown.batches_per_file = base_copy.batches_per_file;
			unknown.file_size_bytes = base_copy.file_size_bytes;
			unknown.use_tmp_file = base_copy.use_tmp_file;
			unknown.overwrite_mode = base_copy.overwrite_mode;
			unknown.return_type = base_copy.return_type;
			unknown.query_names = base_copy.query_names;
			unknown.query_types = base_copy.query_types;
			unknown.write_empty_file = base_copy.write_empty_file;
			unknown.partition_columns = base_copy.partition_columns;
			unknown.partition_output = base_copy.partition_output;
			unknown.write_partition_columns = base_copy.write_partition_columns;
			unknown.hive_file_pattern = base_copy.hive_file_pattern;
			unknown.children.push_back(base_copy.children[0]);
			auto &insert = phys.Make<PhysicalMockIcebergInsert>(types, catalog, nullptr);
			insert.children.push_back(unknown);
			return insert;
		}

		auto &ice_copy =
		    phys.Make<MockIcebergCopyToFile>(base_copy.types, base_copy.function, std::move(base_copy.bind_data),
		                                     base_copy.estimated_cardinality, catalog, catalog->deferred_ctas)
		        .Cast<MockIcebergCopyToFile>();
		ice_copy.names = base_copy.names;
		ice_copy.expected_types = base_copy.expected_types;
		ice_copy.file_path =
		    (catalog->deferred_ctas && !catalog->keep_preset_path_for_deferred) ? string() : base_copy.file_path;
		ice_copy.filename_pattern = base_copy.filename_pattern;
		ice_copy.file_extension = base_copy.file_extension;
		ice_copy.parallel = true;
		ice_copy.per_thread_output = base_copy.per_thread_output;
		ice_copy.batch_size = base_copy.batch_size;
		ice_copy.batch_size_bytes = base_copy.batch_size_bytes;
		ice_copy.batches_per_file = base_copy.batches_per_file;
		ice_copy.file_size_bytes = base_copy.file_size_bytes;
		ice_copy.use_tmp_file = false;
		ice_copy.overwrite_mode = base_copy.overwrite_mode;
		ice_copy.return_type = base_copy.return_type;
		ice_copy.query_names = base_copy.query_names;
		ice_copy.query_types = base_copy.query_types;
		ice_copy.write_empty_file = base_copy.write_empty_file;
		ice_copy.partition_columns = base_copy.partition_columns;
		ice_copy.partition_output = base_copy.partition_output;
		ice_copy.write_partition_columns = base_copy.write_partition_columns;
		ice_copy.hive_file_pattern = base_copy.hive_file_pattern;
		if (catalog->set_overwrite_at_plan_time) {
			ice_copy.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE;
		}
		if (catalog->set_error_on_conflict_at_plan_time) {
			ice_copy.overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
		}
		if (catalog->set_write_empty_file_at_plan_time) {
			ice_copy.write_empty_file = true;
		}
		if (catalog->force_changed_rows_subclass) {
			ice_copy.return_type = CopyFunctionReturnType::CHANGED_ROWS;
		}
		if (catalog->clear_bind_data_at_plan_time) {
			ice_copy.bind_data.reset();
		}
		if (catalog->add_order_at_plan_time) {
			ice_copy.order_columns.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                                    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
		}
		if (catalog->add_custom_cast_order_at_plan_time) {
			// Models upstream Iceberg's CastFloatingSortKey custom BoundCastInfo callback, which CastFunctionSerialize
			// cannot preserve across Workers.
			auto custom_fn = [](Vector &source, Vector &result, idx_t count, CastParameters &) -> bool {
				const auto src = source.Values<int64_t>();
				auto dst = FlatVector::Writer<uint64_t>(result, count);
				for (idx_t i = 0; i < count; i++) {
					if (src[i].IsValid()) {
						dst.WriteValue(static_cast<uint64_t>(src[i].GetValue()) ^ (1ULL << 63));
					} else {
						dst.WriteNull();
					}
				}
				return true;
			};
			auto custom_cast = BoundCastExpression::Create(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			                                               LogicalType::UBIGINT, BoundCastInfo(custom_fn));
			ice_copy.order_columns.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                                    std::move(custom_cast));
		}
		if (catalog->add_partition_path_expr_at_plan_time) {
			FunctionBinder binder(context);
			ErrorData err;
			if (catalog->partition_path_expr_uses_session) {
				vector<unique_ptr<Expression>> args;
				args.push_back(make_uniq<BoundConstantExpression>(Value("threads")));
				ice_copy.partition_path_expression =
				    binder.BindScalarFunction(DEFAULT_SCHEMA, "current_setting", std::move(args), err);
			} else if (catalog->partition_path_expr_is_lossy) {
				ice_copy.partition_path_expression = make_uniq<BoundConstantExpression>(Value("shared"));
				ice_copy.hive_file_pattern = false;
			} else if (catalog->partition_path_expr_unnormalized_collision) {
				// Distinct partition values map to un-normalized equivalent paths: 'dir/sub', 'dir//sub', 'dir/./sub',
				// './dir/sub/'.
				auto make_case = make_uniq<BoundCaseExpression>(LogicalType::VARCHAR);
				const vector<string> colliding {"dir/sub", "dir//sub", "dir/./sub", "./dir/sub/"};
				for (idx_t k = 0; k < colliding.size(); k++) {
					BoundCaseCheck check;
					check.when_expr = BoundComparisonExpression::Create(
					    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
					    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(k))));
					check.then_expr = make_uniq_base<Expression, BoundConstantExpression>(Value(colliding[k]));
					make_case->CaseChecksMutable().push_back(std::move(check));
				}
				vector<unique_ptr<Expression>> else_args;
				else_args.push_back(make_uniq<BoundConstantExpression>(Value("other_")));
				else_args.push_back(BoundCastExpression::AddCastToType(
				    context, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0), LogicalType::VARCHAR));
				make_case->ElseMutable() =
				    binder.BindScalarFunction(DEFAULT_SCHEMA, "concat", std::move(else_args), err);
				ice_copy.partition_path_expression = std::move(make_case);
				ice_copy.hive_file_pattern = false;
			} else if (catalog->partition_path_expr_dot_names) {
				// Distinct directory names containing dots ('.p_0', 'p_1.', 'a.b_2') must never collide.
				vector<unique_ptr<Expression>> args;
				args.push_back(make_uniq<BoundConstantExpression>(Value("dir/.p_")));
				args.push_back(BoundCastExpression::AddCastToType(
				    context, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0), LogicalType::VARCHAR));
				ice_copy.partition_path_expression =
				    binder.BindScalarFunction(DEFAULT_SCHEMA, "concat", std::move(args), err);
				ice_copy.hive_file_pattern = false;
			} else if (catalog->partition_path_expr_is_volatile) {
				vector<unique_ptr<Expression>> args;
				auto rnd = binder.BindScalarFunction(DEFAULT_SCHEMA, "random", std::move(args), err);
				ice_copy.partition_path_expression =
				    BoundCastExpression::AddCastToType(context, std::move(rnd), LogicalType::VARCHAR);
				ice_copy.hive_file_pattern = false;
			} else if (catalog->partition_path_expr_is_oob) {
				ice_copy.partition_path_expression = BoundCastExpression::AddCastToType(
				    context, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 99), LogicalType::VARCHAR);
				ice_copy.hive_file_pattern = false;
			} else {
				// Relative partition directory: 'part_' || p::VARCHAR
				vector<unique_ptr<Expression>> args;
				args.push_back(make_uniq<BoundConstantExpression>(Value("part_")));
				args.push_back(BoundCastExpression::AddCastToType(
				    context, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0), LogicalType::VARCHAR));
				ice_copy.partition_path_expression =
				    binder.BindScalarFunction(DEFAULT_SCHEMA, "concat", std::move(args), err);
				ice_copy.hive_file_pattern = false;
			}
		}
		// Attach a BaseStatistics entry on partition_stats when partitioned to exercise cloning in MakePlainCopyToFile.
		if (ice_copy.partition_output && !ice_copy.partition_columns.empty()) {
			for (const auto col : ice_copy.partition_columns) {
				auto stat = BaseStatistics::CreateUnknown(ice_copy.expected_types[col]);
				ice_copy.partition_stats.push_back(stat.ToUnique());
			}
		}
		ice_copy.children.push_back(base_copy.children[0]);

		auto &insert = phys.Make<PhysicalMockIcebergInsert>(
		    types, catalog, catalog->deferred_ctas ? optional_ptr<MockIcebergCopyToFile>(&ice_copy) : nullptr);
		insert.children.push_back(ice_copy);
		return insert;
	}

protected:
	void ResolveTypes() override {
		children[0]->ResolveOperatorTypes();
		types = children[0]->types;
	}

private:
	shared_ptr<MockIcebergCatalogState> catalog;
};

struct MockIcebergOptInfo : public OptimizerExtensionInfo {
	explicit MockIcebergOptInfo(shared_ptr<MockIcebergCatalogState> catalog_p) : catalog(std::move(catalog_p)) {
	}
	shared_ptr<MockIcebergCatalogState> catalog;
};

void AttachMockIcebergWrite(DuckDB &db, shared_ptr<MockIcebergCatalogState> catalog) {
	OptimizerExtension ext;
	ext.optimizer_info = make_shared_ptr<MockIcebergOptInfo>(std::move(catalog));
	ext.pre_optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		auto &cat = static_cast<MockIcebergOptInfo &>(*input.info).catalog;
		if (!cat->active) {
			return;
		}
		if (plan->type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
			plan = make_uniq<LogicalMockIcebergWrite>(std::move(plan), cat);
		} else if (plan->type == LogicalOperatorType::LOGICAL_EXPLAIN && !plan->children.empty() &&
		           plan->children[0]->type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
			plan->children[0] = make_uniq<LogicalMockIcebergWrite>(std::move(plan->children[0]), cat);
		}
	};
	OptimizerExtension::Register(DBConfig::GetConfig(*db.instance), std::move(ext));
}

// Minimal custom MultiFileReader that forces Fragmenter's SnapshotScan (frozen_scans) path without custom catalog deps.
struct MinimalSnapshotSpec {
	vector<OpenFileInfo> files;
	vector<MultiFileColumnDefinition> schema;
};

class MinimalSnapshotMultiFileReader : public MultiFileReader {
public:
	explicit MinimalSnapshotMultiFileReader(shared_ptr<MinimalSnapshotSpec> spec_p) : spec(std::move(spec_p)) {
		function_name = "minimal_snapshot_scan";
	}
	bool Bind(MultiFileOptions &, MultiFileList &, vector<LogicalType> &return_types, vector<Identifier> &names,
	          MultiFileReaderBindData &bind_data) override {
		for (const auto &col : spec->schema) {
			names.push_back(col.name);
			return_types.push_back(col.type);
			bind_data.schema.push_back(col);
		}
		return true;
	}
	unique_ptr<MultiFileReader> Copy() const override {
		return make_uniq<MinimalSnapshotMultiFileReader>(spec);
	}
	shared_ptr<MinimalSnapshotSpec> spec;
};

struct MinimalSnapshotInfo : public TableFunctionInfo {
	MinimalSnapshotInfo(shared_ptr<MinimalSnapshotSpec> spec_p, shared_ptr<TableFunctionMultiFileInfo> parquet_info_p)
	    : spec(std::move(spec_p)), parquet_info(std::move(parquet_info_p)) {
	}
	shared_ptr<MinimalSnapshotSpec> spec;
	shared_ptr<TableFunctionMultiFileInfo> parquet_info;
};

void RegisterMinimalSnapshotScan(DuckDB &db, const string &name, shared_ptr<MinimalSnapshotSpec> spec) {
	ExtensionLoader loader(*db.instance, "test_lakehouse_writes");
	const auto &parquet_fn = *loader.GetTableFunction("parquet_scan").functions.GetFunctionByOffset(0);
	auto parquet_info = shared_ptr_cast<TableFunctionInfo, TableFunctionMultiFileInfo>(parquet_fn.function_info);
	auto info = make_shared_ptr<MinimalSnapshotInfo>(std::move(spec), std::move(parquet_info));

	auto bind_fn = [](ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
	                  vector<Identifier> &names) -> unique_ptr<FunctionData> {
		auto &fn_info = input.info->Cast<MinimalSnapshotInfo>();
		auto reader = make_uniq<MinimalSnapshotMultiFileReader>(fn_info.spec);
		auto file_list = make_shared_ptr<SimpleMultiFileList>(fn_info.spec->files);
		auto interface =
		    make_uniq<TableFunctionMultiFileWrapper>(fn_info.parquet_info->function, fn_info.parquet_info->settings);
		MultiFileOptions file_options;
		interface->InitializeFileOptions(file_options);
		auto options = interface->InitializeOptions(context, nullptr);
		return MultiFileFunction<TableFunctionMultiFileWrapper>::MultiFileBindInternal(
		    context, std::move(reader), std::move(file_list), return_types, names, std::move(file_options),
		    std::move(options), std::move(interface));
	};
	TableFunction tf(Identifier(name), {}, parquet_fn.function, bind_fn, parquet_fn.init_global, parquet_fn.init_local);
	tf.cardinality = parquet_fn.cardinality;
	tf.projection_pushdown = true;
	tf.filter_pushdown = true;
	tf.get_virtual_columns = MultiFileFunction<TableFunctionMultiFileWrapper>::MultiFileGetVirtualColumns;
	tf.function_info = std::move(info);
	loader.RegisterFunction(tf);
}

// Local FileSystem wrapper that lets CreateDirectoriesRecursive succeed on parents but fails on the exact target leaf,
// deterministically exercising BeginCopyLocked's parent-directory rollback path.
class FailingLeafDirFS : public FileSystem {
public:
	explicit FailingLeafDirFS(string fail_leaf_p) : fail_leaf(std::move(fail_leaf_p)) {
	}
	bool CanHandleFile(const string &fpath) override {
		return fpath == fail_leaf || StringUtil::StartsWith(fail_leaf, fpath + "/");
	}
	string GetName() const override {
		return "FailingLeafDirFS";
	}
	bool IsLocalFileSystem() const override {
		return true;
	}
	bool DirectoryExists(const string &directory, optional_ptr<FileOpener>) override {
		return local_fs.DirectoryExists(directory);
	}
	bool FileExists(const string &filename, optional_ptr<FileOpener>) override {
		return local_fs.FileExists(filename);
	}
	void CreateDirectory(const string &directory, optional_ptr<FileOpener>) override {
		if (directory == fail_leaf) {
			throw IOException("simulated leaf directory creation failure");
		}
		local_fs.CreateDirectory(directory);
	}
	void CreateDirectoriesRecursive(const string &path, optional_ptr<FileOpener>) override {
		if (path == fail_leaf) {
			throw IOException("simulated leaf directory creation failure");
		}
		local_fs.CreateDirectoriesRecursive(path);
	}
	void RemoveDirectory(const string &directory, optional_ptr<FileOpener>) override {
		local_fs.RemoveDirectory(directory);
	}
	bool RemoveDirectoryExtended(const string &directory, const RemoveDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener) override {
		return local_fs.RemoveDirectoryExtended(directory, options, opener);
	}
	bool ListFiles(const string &directory, const std::function<void(const string &, bool)> &callback,
	               FileOpener *opener) override {
		return local_fs.ListFiles(directory, callback, opener);
	}

private:
	LocalFileSystem local_fs;
	string fail_leaf;
};

} // namespace

//===--------------------------------------------------------------------===//
// DSK-WRITE-022: DuckLake-style File Rotation, UUIDv7 & Partition Path Expr
//===--------------------------------------------------------------------===//

TEST_CASE("DuckLake-style rotating UUIDv7 writes and partition_path_expression run on Workers (DSK-WRITE-022)",
          "[lakehouse][copy][lakehouse_writes]") {
	TestCluster cluster(3, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS id, range %% 6 AS p, 'payload_' || range AS s FROM range(%llu, %llu)) "
		             "TO '%s' (FORMAT parquet)",
		             i * 2000, (i + 1) * 2000, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	SECTION("Unpartitioned FILE_SIZE_BYTES rotation with ducklake-{uuidv7} and OVERWRITE_OR_IGNORE") {
		const auto target = dir.Path("ducklake_unpart");
		const string sql =
		    "COPY (FROM src) TO '" + target +
		    "' (FORMAT parquet, FILENAME_PATTERN 'ducklake-{uuidv7}', FILE_SIZE_BYTES '32KB', ROW_GROUP_SIZE 2048, "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS, FIELD_IDS {id: 1, p: 2, s: 3})";
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));

		auto res = cluster.RunDistributed(sql);
		idx_t total_rows = 0;
		vector<string> files;
		for (const auto &row : *res) {
			const auto path = row.GetValue<string>(0);
			REQUIRE(StringUtil::StartsWith(StringUtil::GetFileName(path), "ducklake-"));
			files.push_back(path);
			total_rows += row.GetValue<idx_t>(1);
		}
		REQUIRE(total_rows == 12000);
		REQUIRE(files.size() >= 3);
		std::sort(files.begin(), files.end());
		REQUIRE(files == SortedFiles(target));
		Run(con, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(con, "SELECT count(*), sum(id) FROM read_parquet('" + target + "/ducklake-*.parquet')") ==
		        "12000 | 71994000");
		REQUIRE(GetText(con, "SELECT count(DISTINCT field_id) FROM parquet_schema('" + target +
		                         "/ducklake-*.parquet') WHERE field_id IS NOT NULL") == "3");
	}

	SECTION("Partitioned lakehouse write with partition_path_expression runs on Workers; session expr stays local") {
		auto catalog = make_shared_ptr<MockIcebergCatalogState>();
		AttachMockIcebergWrite(cluster.Instance(0), catalog);
		const auto target = dir.Path("custom_part_path");
		const string sql = "COPY (FROM src) TO '" + target +
		                   "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                   "FILENAME_PATTERN 'ducklake-{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";

		catalog->active = true;
		catalog->add_partition_path_expr_at_plan_time = true;
		catalog->partition_path_expr_uses_session = false;
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));
		auto res = cluster.RunDistributed(sql);
		REQUIRE(catalog->committed_rows == 12000);
		REQUIRE(catalog->committed_files.size() == 6);
		for (const auto &file : catalog->committed_files) {
			REQUIRE(StringUtil::Contains(file, "/part_"));
		}

		// Session-dependent partition_path_expression must stay on the Coordinator.
		const auto local_target = dir.Path("session_part_path");
		const string local_sql = "COPY (FROM src) TO '" + local_target +
		                         "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                         "FILENAME_PATTERN 'ducklake-{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->partition_path_expr_uses_session = true;
		const auto local_plan = Rows(*cluster.RunDistributed("EXPLAIN " + local_sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(local_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(local_plan, "Distributed Copy"));
		catalog->partition_path_expr_uses_session = false;

		// Volatile and out-of-bounds partition_path_expression must also stay on the Coordinator.
		catalog->partition_path_expr_is_volatile = true;
		const auto vol_plan = Rows(*cluster.RunDistributed("EXPLAIN " + local_sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(vol_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(vol_plan, "Distributed Copy"));
		catalog->partition_path_expr_is_volatile = false;

		catalog->partition_path_expr_is_oob = true;
		const auto oob_plan = Rows(*cluster.RunDistributed("EXPLAIN " + local_sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(oob_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(oob_plan, "Distributed Copy"));
		catalog->partition_path_expr_is_oob = false;

		// Lossy PARTITION_PATH (multiple partitions mapping to the same directory) must hash-colocate colliding
		// partitions on one Worker and raise the same collision error as single-node DuckDB.
		const auto lossy_target = dir.Path("lossy_part_path");
		const string lossy_sql = "COPY (FROM src) TO '" + lossy_target +
		                         "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                         "FILENAME_PATTERN 'ducklake-{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->partition_path_expr_is_lossy = true;
		const auto lossy_plan = Rows(*cluster.RunDistributed("EXPLAIN " + lossy_sql))[0];
		REQUIRE((StringUtil::Contains(lossy_plan, "DISTRIBUTED_COPY") ||
		         StringUtil::Contains(lossy_plan, "Distributed Copy")));
		REQUIRE(StringUtil::Contains(lossy_plan, "REPARTITION"));
		const auto lossy_err = cluster.FailDistributed(lossy_sql);
		REQUIRE_THAT(lossy_err, Catch::Matchers::Contains("same directory"));
		REQUIRE_FALSE(std::filesystem::exists(lossy_target));
		catalog->partition_path_expr_is_lossy = false;
		catalog->active = false;
	}

	SECTION("TagCopyFilenamePattern preserves prefixes/UUID variants and blocks forged FILE_CREATED on RETURN_STATS") {
		LocalFileSystem lfs;
		const string tag = "tag1234";
		// Non-UUID pattern
		FilenamePattern plain;
		const auto tagged_plain = TagCopyFilenamePattern(plain, tag);
		REQUIRE(tagged_plain.HasUUID());
		const auto plain_name = StringUtil::GetFileName(tagged_plain.CreateFilename(lfs, "/tmp", "parquet", 0));
		REQUIRE(StringUtil::StartsWith(plain_name, "data_" + tag + "_"));

		// Legacy single-UUID pattern with prefix and suffix
		FilenamePattern legacy;
		legacy.SetFilenamePattern("part_{uuid}_end");
		const auto tagged_legacy = TagCopyFilenamePattern(legacy, tag);
		REQUIRE(tagged_legacy.HasUUID());
		const auto legacy_name = StringUtil::GetFileName(tagged_legacy.CreateFilename(lfs, "/tmp", "parquet", 0));
		REQUIRE(StringUtil::StartsWith(legacy_name, "part_" + tag + "_"));
		REQUIRE(StringUtil::EndsWith(legacy_name, "_end.parquet"));

		// Modern UUIDv7 pattern (DuckLake style)
		FilenamePattern v7;
		v7.SetFilenamePattern("ducklake-{uuidv7}");
		const auto tagged_v7 = TagCopyFilenamePattern(v7, tag);
		REQUIRE(tagged_v7.HasUUID());
		const auto v7_name = StringUtil::GetFileName(tagged_v7.CreateFilename(lfs, "/tmp", "parquet", 0));
		REQUIRE(StringUtil::StartsWith(v7_name, "ducklake-" + tag + "_"));

		// End-to-end anti-forgery: pre-existing committed lakehouse table file must survive forged FILE_CREATED!
		const auto table_dir = dir.Path("forged_table");
		std::filesystem::create_directories(table_dir);
		const auto committed_v1 = table_dir + "/ducklake-committed-v1.parquet";
		Run(con,
		    "COPY (SELECT -1::BIGINT AS id, 0::BIGINT AS p, 'v1' AS s) TO '" + committed_v1 + "' (FORMAT parquet)");

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		std::thread rogue([&]() {
			while (auto stream = listener.Accept()) {
				try {
					Frame f;
					while (stream->ReadFrame(Allocator::DefaultAllocator(), f, Link::DEFAULT_TIMEOUT_MS)) {
						const auto t = static_cast<MessageType>(f.type);
						if (t == MessageType::HELLO) {
							HelloReply reply;
							reply.build_id = LocalBuildId();
							const auto msg = EncodeMessage(reply);
							stream->WriteFrame(static_cast<uint16_t>(MessageType::HELLO_REPLY), msg->GetData(),
							                   msg->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
						} else if (t == MessageType::START_QUERY) {
							const auto fc = EncodeMessage(FileCreatedMessage {committed_v1});
							stream->WriteFrame(static_cast<uint16_t>(MessageType::FILE_CREATED), fc->GetData(),
							                   fc->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
							stream->WriteFrame(static_cast<uint16_t>(MessageType::QUERY_READY), nullptr, 0,
							                   Link::DEFAULT_TIMEOUT_MS);
							Frame run_f;
							stream->ReadFrame(Allocator::DefaultAllocator(), run_f, Link::DEFAULT_TIMEOUT_MS);
							return;
						}
					}
				} catch (const std::exception &) {
				}
			}
		});
		struct RogueGuard {
			TcpListener &l;
			std::thread &t;
			~RogueGuard() {
				l.Stop();
				if (t.joinable()) {
					t.join();
				}
			}
		} guard {listener, rogue};

		Run(con, "CALL duckskein_add_worker('test', '" + listener.BoundEndpoint().ToString() + "')");
		const string sql = "COPY (FROM src) TO '" + table_dir +
		                   "' (FORMAT parquet, FILENAME_PATTERN 'ducklake-{uuidv7}', FILE_SIZE_BYTES '1MB', "
		                   "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		REQUIRE_THAT(cluster.FailDistributed(sql), Catch::Matchers::Contains("WORKER_LOST"));
		Run(con, "CALL duckskein_remove_worker('test', '" + listener.BoundEndpoint().ToString() + "')");
		REQUIRE(SortedFiles(table_dir) == vector<string> {committed_v1});
	}
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-023: Partition-Aligned Writes & DP Shuffle Elimination
//===--------------------------------------------------------------------===//

TEST_CASE("Partition-aligned distributed writes avoid small-file explosion and redundant shuffles (DSK-WRITE-023)",
          "[lakehouse][copy][lakehouse_writes]") {
	// 1 thread per Worker makes per-partition file counts deterministic (1 file per partition per owning Worker).
	TestCluster cluster(3, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format(
		             "COPY (SELECT range AS id, CASE WHEN range %% 13 = 12 THEN NULL ELSE range %% 12 END AS p, "
		             "range %% 5 AS q, range * 2 AS v FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
		             i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	SECTION("Unaligned scan repartitions by partition_columns so every partition (including NULL) has 1 file") {
		const auto target = dir.Path("aligned_out");
		const string sql = "COPY (SELECT id, p, v FROM src) TO '" + target +
		                   "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, RETURN_STATS)";
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));
		REQUIRE(StringUtil::Contains(plan, "REPARTITION"));

		auto res = cluster.RunDistributed(sql);
		// 12 non-null partitions (0..11) + 1 NULL partition = 13 partitions, 1 file each (not 39 = 3 * 13!).
		REQUIRE(res->RowCount() == 13);
		REQUIRE(SortedFiles(target).size() == 13);

		Run(con, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(con, "SELECT count(*), sum(id), sum(v), count(*) FILTER (WHERE p IS NULL) FROM read_parquet('" +
		                         target + "/**/*.parquet', hive_partitioning = false)") ==
		        GetText(con, "SELECT count(*), sum(id), sum(v), count(*) FILTER (WHERE p IS NULL) FROM src"));
	}

	SECTION("Physical DP narrows GROUP BY (p, q) to HASH(p) so PARTITION_BY (p) needs no second shuffle") {
		const auto target = dir.Path("dp_narrow_out");
		const string sql = "COPY (SELECT p, q, count(*) AS cnt, sum(v)::BIGINT AS total FROM src WHERE p IS NOT NULL "
		                   "GROUP BY p, q) TO '" +
		                   target + "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, RETURN_STATS)";
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));
		// Only 1 REPARTITION (for the aggregate), zero second shuffle before COPY_TO_FILE.
		REQUIRE(CountSubstring(plan, "REPARTITION") == 1);

		auto res = cluster.RunDistributed(sql);
		REQUIRE(res->RowCount() == 12);
		REQUIRE(SortedFiles(target).size() == 12);

		Run(con, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(con, "SELECT count(*), sum(cnt), sum(total) FROM read_parquet('" + target +
		                         "/**/*.parquet', hive_partitioning = false)") ==
		        GetText(con, "SELECT count(*), sum(cnt), sum(total) FROM "
		                     "(SELECT p, q, count(*) AS cnt, sum(v)::BIGINT AS total FROM src WHERE p IS NOT NULL "
		                     "GROUP BY p, q)"));
	}

	SECTION("Hive-partitioned scan aligns directly to PARTITION_BY (p) with zero REPARTITION shuffle") {
		const auto hive_src = dir.Path("hive_src");
		Run(con, "SET duckskein_execution = 'off'");
		Run(con, "COPY (SELECT id, p, v FROM src WHERE p IS NOT NULL) TO '" + hive_src +
		             "' (FORMAT parquet, PARTITION_BY (p))");
		Run(con, "CREATE VIEW hive_v AS FROM read_parquet('" + hive_src + "/**/*.parquet', hive_partitioning = true)");

		const auto target = dir.Path("hive_aligned_out");
		const string sql = "COPY (SELECT id, p, v FROM hive_v) TO '" + target +
		                   "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, RETURN_STATS)";
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));
		REQUIRE_FALSE(StringUtil::Contains(plan, "REPARTITION"));

		auto res = cluster.RunDistributed(sql);
		REQUIRE(res->RowCount() == 12);
		REQUIRE(SortedFiles(target).size() == 12);
	}

	SECTION("Constant and boolean-only partition columns skip skewing repartition") {
		const auto const_target = dir.Path("const_part_out");
		const string const_sql = "COPY (SELECT id, '2026-01-01' AS dt FROM src) TO '" + const_target +
		                         "' (FORMAT parquet, PARTITION_BY (dt), WRITE_PARTITION_COLUMNS)";
		const auto const_plan = Rows(*cluster.RunDistributed("EXPLAIN " + const_sql))[0];
		REQUIRE((StringUtil::Contains(const_plan, "DISTRIBUTED_COPY") ||
		         StringUtil::Contains(const_plan, "Distributed Copy")));
		REQUIRE_FALSE(StringUtil::Contains(const_plan, "REPARTITION"));
		cluster.RunDistributed(const_sql);
		REQUIRE(SortedFiles(const_target).size() == 3);

		const auto bool_target = dir.Path("bool_part_out");
		const string bool_sql = "COPY (SELECT id, (id % 2 = 0) AS flag FROM src) TO '" + bool_target +
		                        "' (FORMAT parquet, PARTITION_BY (flag), WRITE_PARTITION_COLUMNS)";
		const auto bool_plan = Rows(*cluster.RunDistributed("EXPLAIN " + bool_sql))[0];
		REQUIRE((StringUtil::Contains(bool_plan, "DISTRIBUTED_COPY") ||
		         StringUtil::Contains(bool_plan, "Distributed Copy")));
		REQUIRE_FALSE(StringUtil::Contains(bool_plan, "REPARTITION"));
		cluster.RunDistributed(bool_sql);
		REQUIRE(SortedFiles(bool_target).size() == 6);

		// Mixed constant + boolean partition columns passing through a non-pushable FILTER + PROJECTION skip
		// repartition (exercises IsConstantOutputColumn across FILTER + PROJECTION).
		const auto mixed_target = dir.Path("mixed_narrow_out");
		const string mixed_sql =
		    "COPY (SELECT id, dt, flag FROM (SELECT id, '2026-01-01' AS dt, (id % 2 = 0) AS flag FROM src) "
		    "WHERE (id % 3) >= 0) TO '" +
		    mixed_target + "' (FORMAT parquet, PARTITION_BY (dt, flag), WRITE_PARTITION_COLUMNS)";
		const auto mixed_plan = Rows(*cluster.RunDistributed("EXPLAIN " + mixed_sql))[0];
		REQUIRE((StringUtil::Contains(mixed_plan, "DISTRIBUTED_COPY") ||
		         StringUtil::Contains(mixed_plan, "Distributed Copy")));
		REQUIRE_FALSE(StringUtil::Contains(mixed_plan, "REPARTITION"));
		cluster.RunDistributed(mixed_sql);
		REQUIRE(SortedFiles(mixed_target).size() == 6);

		// Unsplittable single-file COPY on a grouped query exercises DP's !can_split GatherCost path cleanly.
		const auto single_file = dir.Path("single_grouped.parquet");
		const string single_sql =
		    "COPY (SELECT p, count(*) AS cnt FROM src GROUP BY p) TO '" + single_file + "' (FORMAT parquet)";
		const auto single_plan = Rows(*cluster.RunDistributed("EXPLAIN " + single_sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(single_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(single_plan, "Distributed Copy"));
		cluster.RunDistributed(single_sql);
		REQUIRE(std::filesystem::exists(single_file));
	}

	SECTION("Single-Worker cluster runs partitioned COPY locally in on mode and refuses in force mode") {
		TestCluster single(1, 1);
		auto &scon = single.Coordinator();
		Run(scon, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
		const auto target = dir.Path("single_worker_part");
		const string sql = "COPY (SELECT id, p, v FROM src WHERE p IS NOT NULL) TO '" + target +
		                   "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, RETURN_STATS)";
		REQUIRE_THAT(single.FailDistributed(sql), Catch::Matchers::Contains("NO_DISTRIBUTED_PLAN"));
		Run(scon, "SET duckskein_execution = 'on'");
		auto res = Run(scon, sql);
		REQUIRE(res->RowCount() == 12);
		REQUIRE(SortedFiles(target).size() == 12);
	}
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-024: Partitioned SORTED BY Parallel Writes
//===--------------------------------------------------------------------===//

TEST_CASE("Partitioned SORTED BY lakehouse writes sort each partition independently in parallel (DSK-WRITE-024)",
          "[lakehouse][copy][lakehouse_writes]") {
	TestCluster cluster(3, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	auto catalog = make_shared_ptr<MockIcebergCatalogState>();
	AttachMockIcebergWrite(cluster.Instance(0), catalog);

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		// Intentionally reverse-ordered ids across files so unsorted writes would violate ASC order.
		Run(con, StringUtil::Format("COPY (SELECT (100000 - range) AS id, range %% 6 AS p, (range %% 2 = 0) AS b "
		                            "FROM range(%llu, %llu)) TO '%s' (FORMAT parquet)",
		                            i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	SECTION("Partitioned SORTED BY runs on Workers and produces strictly sorted Parquet files per partition") {
		const auto target = dir.Path("sorted_part_out");
		const string sql = "COPY (SELECT id, p FROM src) TO '" + target +
		                   "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                   "FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->add_order_at_plan_time = true;

		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));
		REQUIRE(StringUtil::Contains(plan, "REPARTITION"));

		auto res = cluster.RunDistributed(sql);
		catalog->active = false;
		REQUIRE(catalog->committed_rows == 6000);
		REQUIRE(catalog->committed_files.size() == 6);

		Run(con, "SET duckskein_execution = 'off'");
		// Verify every file is strictly sorted by id ASC and contains exactly one partition value.
		for (const auto &file : catalog->committed_files) {
			REQUIRE(GetText(con, "SELECT count(DISTINCT p) FROM read_parquet('" + file + "')") == "1");
			REQUIRE(GetText(con, "SELECT count(*) FROM ("
			                     "SELECT id, lag(id) OVER () AS prev_id FROM read_parquet('" +
			                         file + "')) WHERE prev_id IS NOT NULL AND id < prev_id") == "0");
		}
		REQUIRE(GetText(con, "SELECT count(*), sum(id) FROM read_parquet('" + target +
		                         "/**/*.parquet', hive_partitioning = false)") ==
		        GetText(con, "SELECT count(*), sum(id) FROM src"));
	}

	SECTION("Boolean-partitioned SORTED BY still enforces mandatory repartition; unpartitioned SORTED BY stays local") {
		const auto bool_target = dir.Path("sorted_bool_out");
		const string bool_sql = "COPY (SELECT id, b FROM src) TO '" + bool_target +
		                        "' (FORMAT parquet, PARTITION_BY (b), WRITE_PARTITION_COLUMNS, "
		                        "FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->add_order_at_plan_time = true;
		const auto bool_plan = Rows(*cluster.RunDistributed("EXPLAIN " + bool_sql))[0];
		REQUIRE((StringUtil::Contains(bool_plan, "DISTRIBUTED_COPY") ||
		         StringUtil::Contains(bool_plan, "Distributed Copy")));
		REQUIRE(StringUtil::Contains(bool_plan, "REPARTITION"));
		cluster.RunDistributed(bool_sql);
		REQUIRE(catalog->committed_files.size() == 2);

		// Unpartitioned order_columns must remain on the Coordinator.
		const auto unpart_target = dir.Path("sorted_unpart_out");
		const string unpart_sql = "COPY (SELECT id, p FROM src) TO '" + unpart_target +
		                          "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', "
		                          "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		const auto unpart_plan = Rows(*cluster.RunDistributed("EXPLAIN " + unpart_sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(unpart_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(unpart_plan, "Distributed Copy"));
		catalog->active = false;
	}
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-025: PhysicalCopyToFile Subclass Support & Recursive Parent Dirs
//===--------------------------------------------------------------------===//

TEST_CASE("Iceberg-style PhysicalCopyToFile subclass runs on Workers with parent dir creation and rollback "
          "(DSK-WRITE-025)",
          "[lakehouse][copy][lakehouse_writes]") {
	TestCluster cluster(3, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();
	auto catalog = make_shared_ptr<MockIcebergCatalogState>();
	AttachMockIcebergWrite(cluster.Instance(0), catalog);

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con, StringUtil::Format("COPY (SELECT range AS id, range %% 4 AS p FROM range(%llu, %llu)) TO '%s'",
		                            i * 1500, (i + 1) * 1500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	SECTION("Non-CTAS IcebergCopyToFile subclass creates nested warehouse dirs and commits atomically") {
		const auto nested_target = dir.Path("wh/ns/tbl/data");
		const string sql = "COPY (FROM src) TO '" + nested_target +
		                   "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', "
		                   "OVERWRITE_OR_IGNORE, RETURN_STATS, FIELD_IDS {id: 10, p: 20})";
		catalog->active = true;
		catalog->deferred_ctas = false;
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE((StringUtil::Contains(plan, "DISTRIBUTED_COPY") || StringUtil::Contains(plan, "Distributed Copy")));

		auto res = cluster.RunDistributed(sql);
		catalog->active = false;
		REQUIRE(catalog->committed_rows == 9000);
		REQUIRE(catalog->committed_files.size() >= 3);
		REQUIRE(SortedFiles(nested_target).size() == catalog->committed_files.size());
		Run(con, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(con, "SELECT count(*), sum(id) FROM read_parquet('" + nested_target + "/*.parquet')") ==
		        "9000 | 40495500");
		REQUIRE(GetText(con, "SELECT count(DISTINCT field_id) FROM parquet_schema('" + nested_target +
		                         "/*.parquet') WHERE field_id IS NOT NULL") == "2");
	}

	SECTION("Failed or rolled-back subclass write cleans up newly created files and empty ancestor dirs") {
		const auto wh_root = dir.Path("rollback_wh");
		const auto nested_target = wh_root + "/ns/tbl/data";
		const string sql = "COPY (FROM src) TO '" + nested_target +
		                   "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', "
		                   "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->fail_in_finalize = true;
		const auto err = cluster.FailDistributed(sql);
		catalog->fail_in_finalize = false;
		REQUIRE_THAT(err, Catch::Matchers::Contains("simulated Iceberg snapshot commit conflict"));
		REQUIRE_FALSE(std::filesystem::exists(wh_root));

		// Pre-existing sibling metadata directory must survive ROLLBACK untouched.
		const auto sibling_meta = wh_root + "/ns/tbl/metadata";
		std::filesystem::create_directories(sibling_meta);
		Run(con, "BEGIN");
		cluster.RunDistributed(sql);
		REQUIRE(SortedFiles(nested_target).size() >= 3);
		Run(con, "ROLLBACK");
		REQUIRE_FALSE(std::filesystem::exists(nested_target));
		REQUIRE(std::filesystem::exists(sibling_meta));

		// Sibling file created inside a newly created ancestor directory stops RemoveEmptyAncestors cleanly without
		// touching the non-empty ancestor.
		const auto partial_root = dir.Path("partial_ancestor_wh");
		const auto partial_target = partial_root + "/ns/tbl/data";
		const string partial_sql = "COPY (FROM src) TO '" + partial_target +
		                           "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', "
		                           "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		Run(con, "BEGIN");
		cluster.RunDistributed(partial_sql);
		const auto sibling_keep = partial_root + "/ns/keep.txt";
		{
			std::ofstream out(sibling_keep);
			out << "keep_ancestor";
		}
		Run(con, "ROLLBACK");
		catalog->active = false;
		REQUIRE_FALSE(std::filesystem::exists(partial_root + "/ns/tbl"));
		REQUIRE(std::filesystem::exists(sibling_keep));
	}

	SECTION("Unknown PhysicalCopyToFile subclass is never mirrored and stays on the Coordinator") {
		const auto target = dir.Path("unknown_sub_out");
		const string sql = "COPY (FROM src) TO '" + target +
		                   "' (FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN '{uuidv7}', "
		                   "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->create_unknown_subclass = true;
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(plan, "Distributed Copy"));
		cluster.RunDistributed(sql);
		catalog->create_unknown_subclass = false;
		REQUIRE(catalog->committed_rows == 9000);

		// A vetted subclass with non-WRITTEN_FILE_STATISTICS return_type or missing bind_data also stays local.
		catalog->force_changed_rows_subclass = true;
		const auto changed_plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(changed_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(changed_plan, "Distributed Copy"));
		catalog->force_changed_rows_subclass = false;

		catalog->clear_bind_data_at_plan_time = true;
		const auto null_bind_plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(null_bind_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(null_bind_plan, "Distributed Copy"));
		catalog->clear_bind_data_at_plan_time = false;
		catalog->active = false;
	}
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-026: Deferred CTAS Materialization, Per-Table Secrets & Rollback
//===--------------------------------------------------------------------===//

TEST_CASE("Deferred CTAS creates table on execution, forwards per-table secrets, and cleans up on failure "
          "(DSK-WRITE-026)",
          "[lakehouse][copy][lakehouse_writes][secrets]") {
	TestCertificates certs;
	TestDirectory dir;
	const string prefix = "s3://iceberg-ctas-bucket/";
	const string key_id = "ICE_CTAS_KEY";
	const string secret_val = "ICE_CTAS_SECRET";

	std::filesystem::create_directories(dir.Path("src"));
	{
		DuckDB prep(nullptr);
		Connection pcon(prep);
		for (idx_t i = 0; i < 6; i++) {
			Run(pcon, StringUtil::Format(
			              "COPY (SELECT range AS id, range %% 6 AS p, 'v_' || range AS s FROM range(%llu, %llu)) "
			              "TO '%s' (FORMAT parquet)",
			              i * 1500, (i + 1) * 1500, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
		}
	}

	TestCluster cluster(3, 1, certs.Node());
	vector<shared_ptr<WriteRemoteFsAudit>> audits;
	for (idx_t i = 0; i < 3; i++) {
		RegisterWriteTestSecretType(cluster.Instance(i), "s3");
		auto audit = make_shared_ptr<WriteRemoteFsAudit>();
		audits.push_back(audit);
		FileSystem::GetFileSystem(*cluster.Instance(i).instance)
		    .RegisterSubSystem(make_uniq<WriteSecretRemoteFS>(prefix, dir.Path("remote"), key_id, secret_val, audit));
	}

	auto &con = cluster.Coordinator();
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
	auto catalog = make_shared_ptr<MockIcebergCatalogState>();
	AttachMockIcebergWrite(cluster.Instance(0), catalog);

	const string placeholder_sql =
	    "COPY (FROM src) TO '" + dir.Path("unused_placeholder") +
	    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
	    "OVERWRITE_OR_IGNORE, RETURN_STATS, FIELD_IDS {id: 1, p: 2, s: 3})";

	SECTION("EXPLAIN has zero side effects; execution creates table once, loads S3 secret, and commits atomically") {
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = prefix + "ns/ctas_tbl/data";
		catalog->secret_scope = prefix;
		catalog->secret_key_id = key_id;
		catalog->secret_value = secret_val;
		catalog->table_name = "ctas_remote_tbl";

		const auto explain = Rows(*cluster.RunDistributed("EXPLAIN " + placeholder_sql))[0];
		REQUIRE(
		    (StringUtil::Contains(explain, "DISTRIBUTED_COPY") || StringUtil::Contains(explain, "Distributed Copy")));
		REQUIRE(StringUtil::Contains(explain, "<deferred>"));
		// EXPLAIN must NEVER invoke EnsureTableCreated!
		REQUIRE(catalog->create_table_calls == 0);

		// Now execute: per-table S3 secret does NOT exist until EnsureTableCreated registers it!
		auto res = cluster.RunDistributed(placeholder_sql);
		catalog->active = false;
		REQUIRE(catalog->create_table_calls == 1);
		REQUIRE(catalog->committed_table_name == "ctas_remote_tbl");
		REQUIRE(catalog->committed_rows == 9000);
		REQUIRE(catalog->committed_files.size() == 6);
		REQUIRE(audits[0]->rejected_opens == 0);
		REQUIRE(audits[1]->rejected_opens == 0);
		REQUIRE(audits[2]->rejected_opens == 0);
		REQUIRE(SortedFiles(dir.Path("remote/ns/ctas_tbl/data")).size() == 6);

		Run(con, "SET duckskein_execution = 'off'");
		REQUIRE(GetText(con, "SELECT count(*), sum(id) FROM read_parquet('" + dir.Path("remote/ns/ctas_tbl/data") +
		                         "/**/*.parquet', hive_partitioning = false)") == "9000 | 40495500");
	}

	SECTION("Deferred CTAS joining a Coordinator local table materializes once before Workers start") {
		Run(con, "CREATE TABLE coord_filter AS SELECT range::BIGINT AS p FROM range(6)");
		const string join_sql =
		    "COPY (SELECT src.id, src.p, src.s FROM src JOIN coord_filter USING (p)) TO '" +
		    dir.Path("unused_join_placeholder") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = dir.Path("local_join_ctas/data");
		catalog->table_name = "ctas_join_tbl";

		auto res = cluster.RunDistributed(join_sql);
		catalog->active = false;
		REQUIRE(catalog->create_table_calls == 1);
		REQUIRE(catalog->committed_table_name == "ctas_join_tbl");
		REQUIRE(catalog->committed_rows == 9000);
		REQUIRE(SortedFiles(dir.Path("local_join_ctas/data")).size() == 6);
	}

	SECTION("Deferred CTAS with 0 rows creates table once and commits empty table cleanly") {
		const string empty_sql =
		    "COPY (SELECT id, p, s FROM src WHERE id < 0) TO '" + dir.Path("unused_empty_placeholder") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = dir.Path("empty_ctas/data");
		catalog->table_name = "ctas_empty_tbl";

		auto res = cluster.RunDistributed(empty_sql);
		catalog->active = false;
		REQUIRE(catalog->create_table_calls == 1);
		REQUIRE(catalog->committed_table_name == "ctas_empty_tbl");
		REQUIRE(catalog->committed_rows == 0);
		REQUIRE(catalog->committed_files.empty());
		REQUIRE(SortedFiles(dir.Path("empty_ctas/data")).empty());
	}

	SECTION("Deferred CTAS failure in table creation, Finalize conflict, and ROLLBACK leave zero remote orphans") {
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = prefix + "ns/fail_tbl/data";
		catalog->secret_scope = prefix;
		catalog->secret_key_id = key_id;
		catalog->secret_value = secret_val;

		// 1. Table creation failure stops before starting Workers.
		catalog->fail_create_table = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql),
		             Catch::Matchers::Contains("simulated Iceberg CTAS: table already exists"));
		catalog->fail_create_table = false;
		REQUIRE(SortedFiles(dir.Path("remote/ns/fail_tbl/data")).empty());

		// 2. Finalize snapshot conflict deletes all newly written remote Parquet files.
		catalog->fail_in_finalize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql),
		             Catch::Matchers::Contains("simulated Iceberg snapshot commit conflict"));
		catalog->fail_in_finalize = false;
		REQUIRE(SortedFiles(dir.Path("remote/ns/fail_tbl/data")).empty());

		// 3. Explicit transaction ROLLBACK deletes all newly written remote Parquet files.
		Run(con, "BEGIN");
		cluster.RunDistributed(placeholder_sql);
		REQUIRE(SortedFiles(dir.Path("remote/ns/fail_tbl/data")).size() == 6);
		Run(con, "ROLLBACK");
		catalog->active = false;
		REQUIRE(SortedFiles(dir.Path("remote/ns/fail_tbl/data")).empty());
		REQUIRE(audits[0]->rejected_opens == 0);
		REQUIRE(audits[1]->rejected_opens == 0);
		REQUIRE(audits[2]->rejected_opens == 0);
	}

	SECTION("Deferred CTAS materialization validation rejects unsplittable, encrypted, and mismatched configs") {
		Run(con, "PRAGMA add_parquet_key('ice_enc_key', '0123456789012345')");
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = dir.Path("val_ctas/data");

		catalog->leave_path_empty_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->leave_path_empty_on_materialize = false;

		catalog->clear_bind_data_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->clear_bind_data_on_materialize = false;

		catalog->add_encryption_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_encryption_on_materialize = false;

		catalog->add_session_path_expr_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_session_path_expr_on_materialize = false;

		catalog->add_oob_partition_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_oob_partition_on_materialize = false;

		catalog->change_return_types_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->change_return_types_on_materialize = false;

		catalog->change_return_type_enum_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->change_return_type_enum_on_materialize = false;

		catalog->add_volatile_path_expr_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_volatile_path_expr_on_materialize = false;

		catalog->change_path_expr_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->change_path_expr_on_materialize = false;

		// Validation rejections on preset non-existent local deferred CTAS clean up the newly created empty directory;
		// standard empty-path CTAS preserves directories whose pre-existence could not be proven before the probe.
		const auto preset_val_dir = dir.Path("preset_val_ctas/data");
		const string preset_val_sql =
		    "COPY (FROM src) TO '" + preset_val_dir +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->keep_preset_path_for_deferred = true;
		catalog->deferred_target_path = preset_val_dir;
		catalog->add_encryption_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(preset_val_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_encryption_on_materialize = false;
		catalog->keep_preset_path_for_deferred = false;
		REQUIRE_FALSE(std::filesystem::exists(preset_val_dir));
		catalog->deferred_target_path = dir.Path("val_ctas/data");

		// Unpartitioned deferred CTAS adding order_columns on materialization must be rejected.
		const string unpart_sql = "COPY (FROM src) TO '" + dir.Path("unused_unpart") +
		                          "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', "
		                          "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->add_unaligned_order_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(unpart_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		// Boolean-partitioned deferred CTAS skipped partition alignment at plan time, so adding order_columns on
		// materialization must also be rejected cleanly (planned_partition_output == false).
		const string bool_order_sql =
		    "COPY (SELECT id, (p % 2 = 0) AS flag, s FROM src) TO '" + dir.Path("unused_bool_order") +
		    "' (FORMAT parquet, PARTITION_BY (flag), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		REQUIRE_THAT(cluster.FailDistributed(bool_order_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_unaligned_order_on_materialize = false;

		// Non-UUID pattern on materialize gets tagged cleanly and still succeeds!
		catalog->use_non_uuid_pattern_on_materialize = true;
		catalog->deferred_target_path = dir.Path("tagged_ctas/data");
		cluster.RunDistributed(placeholder_sql);
		REQUIRE(SortedFiles(dir.Path("tagged_ctas/data")).size() == 6);
		catalog->use_non_uuid_pattern_on_materialize = false;

		// Local deferred target when query reads ONLY remote files must be refused cleanly.
		Run(con, "CREATE SECRET s3_read (TYPE s3, SCOPE '" + prefix + "', KEY_ID '" + key_id + "', SECRET '" +
		             secret_val + "')");
		{
			std::filesystem::create_directories(dir.Path("remote/in"));
			DuckDB prep(nullptr);
			Connection pcon(prep);
			for (idx_t i = 0; i < 3; i++) {
				Run(pcon, StringUtil::Format(
				              "COPY (SELECT range AS id, range %% 4 AS p, 'r' AS s FROM range(%llu, %llu)) TO '%s'",
				              i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("remote/in/%llu.parquet", i))));
			}
		}
		const string remote_to_local_sql =
		    "COPY (FROM '" + prefix + "in/*.parquet') TO '" + dir.Path("unused_r2l") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->deferred_target_path = dir.Path("local_only_ctas/data");
		REQUIRE_THAT(cluster.FailDistributed(remote_to_local_sql),
		             Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		REQUIRE(SortedFiles(dir.Path("local_only_ctas/data")).empty());
		catalog->active = false;
	}

	SECTION("Probe guard suppresses eager file creation on rotating write_empty_file and protects COPY_OVERWRITE") {
		// 1. Unpartitioned rotating deferred CTAS with write_empty_file = true must never leak an eager file during
		// materialization probing on remote storage.
		const string unpart_rot_sql =
		    "COPY (FROM src) TO '" + dir.Path("unused_rot_placeholder") +
		    "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->set_write_empty_file_at_plan_time = true;
		catalog->deferred_target_path = prefix + "ns/rot_empty_tbl/data";
		catalog->secret_scope = prefix;
		catalog->secret_key_id = key_id;
		catalog->secret_value = secret_val;
		catalog->table_name = "ctas_rot_empty";
		catalog->committed_files.clear();
		catalog->committed_rows = 0;

		cluster.RunDistributed(unpart_rot_sql);
		catalog->set_write_empty_file_at_plan_time = false;
		REQUIRE(catalog->committed_rows == 9000);
		REQUIRE(catalog->committed_files.size() >= 3);
		REQUIRE(SortedFiles(dir.Path("remote/ns/rot_empty_tbl/data")).size() == catalog->committed_files.size());

		// 2. COPY_OVERWRITE deferred CTAS must NOT delete pre-existing files during materialization probe when
		// validation fails or when the transaction rolls back, and MUST replace them on commit.
		const auto ow_dir = dir.Path("overwrite_ctas/data");
		std::filesystem::create_directories(ow_dir);
		const auto pre_file = ow_dir + "/preexisting.parquet";
		{
			DuckDB prep(nullptr);
			Connection pcon(prep);
			Run(pcon,
			    "COPY (SELECT -99::BIGINT AS id, 0::BIGINT AS p, 'old' AS s) TO '" + pre_file + "' (FORMAT parquet)");
		}
		catalog->secret_scope.clear();
		catalog->deferred_target_path = ow_dir;
		catalog->set_overwrite_at_plan_time = true;

		// Validation failure leaves preexisting.parquet intact.
		catalog->add_encryption_on_materialize = true;
		Run(con, "PRAGMA add_parquet_key('ice_enc_key', '0123456789012345')");
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->add_encryption_on_materialize = false;
		REQUIRE(SortedFiles(ow_dir) == vector<string> {pre_file});

		// Explicit ROLLBACK leaves preexisting.parquet intact and cleans up newly written files.
		Run(con, "BEGIN");
		cluster.RunDistributed(placeholder_sql);
		REQUIRE(SortedFiles(ow_dir).size() == 7);
		Run(con, "ROLLBACK");
		REQUIRE(SortedFiles(ow_dir) == vector<string> {pre_file});

		// Committed COPY_OVERWRITE replaces preexisting.parquet atomically after commit.
		cluster.RunDistributed(placeholder_sql);
		catalog->set_overwrite_at_plan_time = false;
		catalog->active = false;
		REQUIRE_FALSE(std::filesystem::exists(pre_file));
		REQUIRE(SortedFiles(ow_dir).size() == 6);
	}

	SECTION("Local deferred CTAS cleans up newly created preset dirs while preserving pre-existing empty/non-empty "
	        "dirs") {
		catalog->active = true;
		catalog->deferred_ctas = true;

		// 1. Standard empty-path deferred CTAS resolving to a pre-existing empty local directory preserves the
		// pre-existing empty directory on Finalize conflict and ROLLBACK while removing all newly written files.
		const auto pre_empty_dir = dir.Path("pre_empty_local_ctas/data");
		std::filesystem::create_directories(pre_empty_dir);
		catalog->deferred_target_path = pre_empty_dir;
		catalog->fail_in_finalize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql),
		             Catch::Matchers::Contains("simulated Iceberg snapshot commit conflict"));
		catalog->fail_in_finalize = false;
		REQUIRE(std::filesystem::exists(pre_empty_dir));
		REQUIRE(SortedFiles(pre_empty_dir).empty());

		Run(con, "BEGIN");
		cluster.RunDistributed(placeholder_sql);
		REQUIRE(SortedFiles(pre_empty_dir).size() == 6);
		Run(con, "ROLLBACK");
		REQUIRE(std::filesystem::exists(pre_empty_dir));
		REQUIRE(SortedFiles(pre_empty_dir).empty());

		// 2. Preset non-existent local deferred CTAS (non-existence proven before probe) removes both files and empty
		// directory on Finalize conflict and explicit ROLLBACK.
		catalog->keep_preset_path_for_deferred = true;
		const auto fin_dir = dir.Path("fin_local_ctas/data");
		const string fin_sql =
		    "COPY (FROM src) TO '" + fin_dir +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->deferred_target_path = fin_dir;
		catalog->fail_in_finalize = true;
		REQUIRE_THAT(cluster.FailDistributed(fin_sql),
		             Catch::Matchers::Contains("simulated Iceberg snapshot commit conflict"));
		catalog->fail_in_finalize = false;
		REQUIRE_FALSE(std::filesystem::exists(fin_dir));

		const auto rb_dir = dir.Path("rb_local_ctas/data");
		const string rb_sql =
		    "COPY (FROM src) TO '" + rb_dir +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->deferred_target_path = rb_dir;
		Run(con, "BEGIN");
		cluster.RunDistributed(rb_sql);
		REQUIRE(SortedFiles(rb_dir).size() == 6);
		Run(con, "ROLLBACK");
		REQUIRE_FALSE(std::filesystem::exists(rb_dir));
		catalog->keep_preset_path_for_deferred = false;

		// 3. Pre-existing non-empty local directory survives Finalize failure untouched.
		const auto keep_dir = dir.Path("nonempty_local_ctas/data");
		std::filesystem::create_directories(keep_dir);
		const auto keep_file = keep_dir + "/keep.txt";
		{
			std::ofstream out(keep_file);
			out << "do_not_delete";
		}
		catalog->deferred_target_path = keep_dir;
		catalog->fail_in_finalize = true;
		REQUIRE_THAT(cluster.FailDistributed(placeholder_sql),
		             Catch::Matchers::Contains("simulated Iceberg snapshot commit conflict"));
		catalog->fail_in_finalize = false;
		catalog->active = false;
		REQUIRE(SortedFiles(keep_dir) == vector<string> {keep_file});
	}

	SECTION("Single-flight materialization calls EnsureTableCreated once across multi-pipeline failures") {
		Run(con, "CREATE TABLE coord_join_keys AS SELECT range::BIGINT AS p FROM range(6)");
		const string join_sql =
		    "COPY (SELECT src.id, src.p, src.s FROM src JOIN coord_join_keys USING (p)) TO '" +
		    dir.Path("unused_sf_placeholder") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->deferred_ctas = true;

		// 1. Table creation error is latched so CoordinatorStageSink + DistributedCopy never retry EnsureTableCreated.
		catalog->create_table_calls = 0;
		catalog->fail_create_table = true;
		REQUIRE_THAT(cluster.FailDistributed(join_sql),
		             Catch::Matchers::Contains("simulated Iceberg CTAS: table already exists"));
		catalog->fail_create_table = false;
		REQUIRE(catalog->create_table_calls == 1);

		// 2. Post-materialization BeginCopyForPlan error (COPY_ERROR_ON_CONFLICT on non-empty dir) calls
		// EnsureTableCreated once and latches the start failure cleanly.
		const auto conflict_dir = dir.Path("sf_conflict/data");
		std::filesystem::create_directories(conflict_dir);
		{
			std::ofstream out(conflict_dir + "/existing.parquet");
			out << "existing";
		}
		catalog->create_table_calls = 0;
		catalog->deferred_target_path = conflict_dir;
		catalog->set_error_on_conflict_at_plan_time = true;
		const auto conflict_err = cluster.FailDistributed(join_sql);
		REQUIRE(!conflict_err.empty());
		catalog->set_error_on_conflict_at_plan_time = false;
		catalog->active = false;
		REQUIRE(catalog->create_table_calls == 1);
	}

	SECTION("Unpartitioned deferred CTAS handles multi-file + replicated scans and RETURN_COLUMN_TYPES with 0 rows") {
		// Create a 1-file small dimension Parquet file (REPLICATED scan: lists.size() == 1) alongside multi-file src
		// (lists.size() == worker_count) and run an unpartitioned deferred CTAS so both scan_bindings paths execute.
		const auto dim_pq = dir.Path("dim.parquet");
		{
			DuckDB prep(nullptr);
			Connection pcon(prep);
			Run(pcon, "COPY (SELECT range::BIGINT AS p, 'd_' || range AS tag FROM range(6)) TO '" + dim_pq +
			              "' (FORMAT parquet)");
		}
		const string unpart_join_sql =
		    "COPY (SELECT src.id, src.p, d.tag FROM src JOIN read_parquet('" + dim_pq + "') d USING (p)) TO '" +
		    dir.Path("unused_direct_ctas") +
		    "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = dir.Path("direct_ctas/data");
		catalog->table_name = "ctas_direct_tbl";
		catalog->committed_rows = 0;
		catalog->committed_files.clear();

		cluster.RunDistributed(unpart_join_sql);
		REQUIRE(catalog->committed_rows == 9000);
		REQUIRE(catalog->committed_files.size() >= 3);
		REQUIRE(SortedFiles(dir.Path("direct_ctas/data")).size() == catalog->committed_files.size());

		// Empty deferred CTAS with RETURN_STATS + RETURN_COLUMN_TYPES emits a single NULL-filename row with column
		// types populated from EffectiveQueryNames / EffectiveQueryTypes.
		const string empty_types_sql =
		    "COPY (SELECT id, p, s FROM src WHERE id < 0) TO '" + dir.Path("unused_types_ctas") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS, RETURN_COLUMN_TYPES)";
		catalog->deferred_target_path = dir.Path("empty_types_ctas/data");
		catalog->committed_rows = 0;
		catalog->committed_files.clear();
		auto res = cluster.RunDistributed(empty_types_sql);
		catalog->active = false;
		REQUIRE(res->RowCount() == 1);
		auto chunk = res->Fetch();
		REQUIRE(chunk != nullptr);
		REQUIRE(chunk->GetValue(0, 0).IsNull());
		REQUIRE(chunk->ColumnCount() >= 4);
		REQUIRE_FALSE(chunk->GetValue(chunk->ColumnCount() - 1, 0).IsNull());

		// Lakehouse-to-lakehouse deferred CTAS reading from a custom MultiFileReader (frozen SnapshotScan binding).
		auto snap_spec = make_shared_ptr<MinimalSnapshotSpec>();
		for (idx_t i = 0; i < 6; i++) {
			snap_spec->files.emplace_back(dir.Path(StringUtil::Format("src/%llu.parquet", i)));
		}
		snap_spec->schema.emplace_back("id", LogicalType::BIGINT);
		snap_spec->schema.emplace_back("p", LogicalType::BIGINT);
		snap_spec->schema.emplace_back("s", LogicalType::VARCHAR);
		RegisterMinimalSnapshotScan(cluster.Instance(0), "minimal_snapshot_src", snap_spec);
		const string snap_ctas_sql =
		    "COPY (SELECT id, p, s FROM minimal_snapshot_src()) TO '" + dir.Path("unused_snap_ctas") +
		    "' (FORMAT parquet, FILE_SIZE_BYTES '1MB', FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = dir.Path("snap_ctas/data");
		catalog->table_name = "ctas_from_snapshot";
		catalog->committed_rows = 0;
		catalog->committed_files.clear();
		cluster.RunDistributed(snap_ctas_sql);
		catalog->active = false;
		REQUIRE(catalog->committed_table_name == "ctas_from_snapshot");
		REQUIRE(catalog->committed_rows == 9000);
		REQUIRE(SortedFiles(dir.Path("snap_ctas/data")).size() == catalog->committed_files.size());
	}

	SECTION("Deferred CTAS falls back cleanly to local execution on a 1-Worker cluster in on mode") {
		TestCluster single_worker(1, 1);
		auto &scon = single_worker.Coordinator();
		Run(scon, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");
		auto scat = make_shared_ptr<MockIcebergCatalogState>();
		AttachMockIcebergWrite(single_worker.Instance(0), scat);
		scat->active = true;
		scat->deferred_ctas = true;
		scat->deferred_target_path = dir.Path("single_worker_ctas/data");
		scat->table_name = "local_fallback_tbl";

		Run(scon, "SET duckskein_execution = 'on'");
		Run(scon, placeholder_sql);
		scat->active = false;
		REQUIRE(scat->create_table_calls == 1);
		REQUIRE(scat->committed_table_name == "local_fallback_tbl");
		REQUIRE(scat->committed_rows == 9000);
	}
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-027: Multi-Target COPY & CopyTarget Validation
//===--------------------------------------------------------------------===//

TEST_CASE("Multi-target distributed COPY prepares and rolls back independent targets cleanly (DSK-WRITE-027)",
          "[lakehouse][copy][lakehouse_writes]") {
	TestCluster cluster(3, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	const auto target_a = dir.Path("multi/a/data");
	const auto target_b = dir.Path("multi/b/data");

	auto plan = make_shared_ptr<DistributedPlan>();
	plan->cluster_name = "test";
	plan->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
	plan->copy_targets.push_back({target_a, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tagA", true, true});
	plan->copy_targets.push_back({target_b, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tagB", true, true});

	con.context->RunFunctionInTransaction([&]() {
		auto state = CoordinatorState::Get(*con.context);
		const auto id0 = state->BeginCopyForPlan(*con.context, plan, 0);
		const auto id1 = state->BeginCopyForPlan(*con.context, plan, 1);
		REQUIRE(id0 == 0);
		REQUIRE(id1 == 1);
		REQUIRE(std::filesystem::exists(target_a));
		REQUIRE(std::filesystem::exists(target_b));
		// Invalid copy_index throws cleanly.
		REQUIRE_THROWS(state->BeginCopyForPlan(*con.context, plan, 99));
		// Simulate files written to both targets, then fail statement to verify both targets & parents clean up.
		const auto file_a = target_a + "/data_tagA_1.parquet";
		const auto file_b = target_b + "/data_tagB_1.parquet";
		{
			DuckDB prep(nullptr);
			Connection pcon(prep);
			Run(pcon, "COPY (SELECT 1 AS x) TO '" + file_a + "' (FORMAT parquet)");
			Run(pcon, "COPY (SELECT 2 AS x) TO '" + file_b + "' (FORMAT parquet)");
		}
		state->MarkCopyProduced(id0, {file_a});
		state->MarkCopyProduced(id1, {file_b});
		ErrorData err(ExceptionType::TRANSACTION, "abort multi copy");
		state->StatementEnd(*con.context, &err);
	});
	REQUIRE_FALSE(std::filesystem::exists(dir.Path("multi")));

	SECTION("Empty directory, failed parent setup, overlapping targets, and partial discard behave safely") {
		const auto base_dir = dir.Path("overlap");
		const auto nested_dir = base_dir + "/nested";
		const auto blocked_parent = dir.Path("blocked_parent/child/data");

		auto plan2 = make_shared_ptr<DistributedPlan>();
		plan2->cluster_name = "test";
		plan2->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
		plan2->copy_targets.push_back({base_dir, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tagBase", false, true});
		plan2->copy_targets.push_back(
		    {nested_dir, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tagNested", false, true});
		plan2->copy_targets.push_back(
		    {blocked_parent, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tagBlock", false, true});

		// 1. Empty directory is rejected cleanly with INVALID_COPY_DIRECTORY.
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			REQUIRE_THROWS_WITH(
			    state->BeginCopy(*con.context, "", CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tag", false),
			    Catch::Matchers::Contains("INVALID_COPY_DIRECTORY"));
		});

		// 2. When PrepareOutputDirectory throws after create_parents created ancestor dirs, empty parent directories
		// created by BeginCopyLocked are rolled back cleanly by RemoveEmptyAncestors.
		const auto rollback_root = dir.Path("rollback_created_parent");
		const auto rollback_leaf = rollback_root + "/sub/data";
		FileSystem::GetFileSystem(*cluster.Instance(0).instance)
		    .RegisterSubSystem(make_uniq<FailingLeafDirFS>(rollback_leaf));
		plan2->copy_targets[2].directory = rollback_leaf;
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			REQUIRE_THROWS_WITH(state->BeginCopyForPlan(*con.context, plan2, 2),
			                    Catch::Matchers::Contains("simulated leaf directory creation failure"));
		});
		REQUIRE_FALSE(std::filesystem::exists(rollback_root));

		// 2b. Repeated GetQuery calls on a plan whose pre-preparation failed rethrow the latched query_start_error.
		auto fail_start_plan = make_shared_ptr<DistributedPlan>();
		fail_start_plan->cluster_name = "test";
		fail_start_plan->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
		fail_start_plan->copy_targets.push_back(
		    {rollback_leaf, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tagFail", false, true});
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			REQUIRE_THROWS_WITH(state->GetQuery(*con.context, fail_start_plan),
			                    Catch::Matchers::Contains("simulated leaf directory creation failure"));
			// Second call immediately rethrows latched query_start_error without retrying directory setup.
			REQUIRE_THROWS_WITH(state->GetQuery(*con.context, fail_start_plan),
			                    Catch::Matchers::Contains("simulated leaf directory creation failure"));
			ErrorData err(ExceptionType::IO, "latched");
			state->StatementEnd(*con.context, &err);
		});

		// 2c. Repeated BeginCopyForPlan calls on a deferred plan whose materialization failed rethrow the latched
		// materialization_error without invoking EnsureTableCreated a second time.
		auto fail_cat = make_shared_ptr<MockIcebergCatalogState>();
		fail_cat->fail_create_table = true;
		PhysicalPlan temp_phys(Allocator::Get(*con.context));
		CopyFunction dummy_fn("parquet");
		auto &fail_copy = temp_phys
		                      .Make<MockIcebergCopyToFile>(vector<LogicalType> {LogicalType::VARCHAR}, dummy_fn,
		                                                   nullptr, 1, fail_cat, true)
		                      .Cast<MockIcebergCopyToFile>();
		auto fail_def_plan = make_shared_ptr<DistributedPlan>();
		fail_def_plan->cluster_name = "test";
		fail_def_plan->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
		fail_def_plan->copy_targets.push_back(
		    {string(), CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, string(), true, true, false});
		fail_def_plan->deferred_copies.push_back(make_shared_ptr<DeferredCopyPlan>(
		    0, 0, fail_copy, fail_copy, vector<idx_t>(), false, CopyFunctionReturnType::WRITTEN_FILE_STATISTICS,
		    nullptr, true, vector<DeferredCopyScanBinding>()));
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			REQUIRE_THROWS_WITH(state->BeginCopyForPlan(*con.context, fail_def_plan, 0),
			                    Catch::Matchers::Contains("simulated Iceberg CTAS: table already exists"));
			REQUIRE_THROWS_WITH(state->BeginCopyForPlan(*con.context, fail_def_plan, 0),
			                    Catch::Matchers::Contains("simulated Iceberg CTAS: table already exists"));
			ErrorData err(ExceptionType::CATALOG, "latched");
			state->StatementEnd(*con.context, &err);
		});
		REQUIRE(fail_cat->create_table_calls == 1);

		// 3. Partial discard on overlapping targets: Target 0 produced, Target 1 NOT produced.
		// Target 0's file MUST survive and commit while Target 1's nested file and nested dir are discarded!
		const auto file_base = base_dir + "/data_tagBase_1.parquet";
		const auto file_nested = nested_dir + "/data_tagNested_1.parquet";
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			const auto id0 = state->BeginCopyForPlan(*con.context, plan2, 0);
			const auto id1 = state->BeginCopyForPlan(*con.context, plan2, 1);
			{
				DuckDB prep(nullptr);
				Connection pcon(prep);
				Run(pcon, "COPY (SELECT 1 AS x) TO '" + file_base + "' (FORMAT parquet)");
				Run(pcon, "COPY (SELECT 2 AS x) TO '" + file_nested + "' (FORMAT parquet)");
			}
			state->MarkCopyProduced(id0, {file_base});
			// Target 1 intentionally NOT marked produced.
			state->StatementEnd(*con.context, nullptr);
			state->QueryEnd(*con.context, nullptr);
		});
		REQUIRE(std::filesystem::exists(file_base));
		REQUIRE_FALSE(std::filesystem::exists(file_nested));
		REQUIRE_FALSE(std::filesystem::exists(nested_dir));

		// 4. Full discard of overlapping targets with non-empty parent removes nested first in LIFO order.
		const auto lifo_base = dir.Path("lifo_overlap");
		const auto lifo_nested = lifo_base + "/sub/nested";
		auto plan3 = make_shared_ptr<DistributedPlan>();
		plan3->cluster_name = "test";
		plan3->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
		plan3->copy_targets.push_back({lifo_base, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "t0", true, true});
		plan3->copy_targets.push_back({lifo_nested, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "t1", true, true});
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			const auto id0 = state->BeginCopyForPlan(*con.context, plan3, 0);
			const auto id1 = state->BeginCopyForPlan(*con.context, plan3, 1);
			state->MarkCopyProduced(id0, {});
			state->MarkCopyProduced(id1, {});
			ErrorData err(ExceptionType::TRANSACTION, "abort overlapping");
			state->StatementEnd(*con.context, &err);
		});
		REQUIRE_FALSE(std::filesystem::exists(lifo_base));
	}
}

//===--------------------------------------------------------------------===//
// DSK-WRITE-028: Custom Cast Safety, Normalized PARTITION_PATH, Output Path
//                Validation & Deferred CTAS Hardening
//===--------------------------------------------------------------------===//

TEST_CASE("Custom BoundCastInfo stays local, normalized PARTITION_PATH catches collisions, and COPY output paths "
          "are validated (DSK-WRITE-028)",
          "[lakehouse][copy][lakehouse_writes]") {
	TestCluster cluster(3, 1);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	std::filesystem::create_directories(dir.Path("src"));
	for (idx_t i = 0; i < 6; i++) {
		Run(con,
		    StringUtil::Format("COPY (SELECT range AS id, range %% 6 AS p, 'v_' || range AS s FROM range(%llu, %llu)) "
		                       "TO '%s' (FORMAT parquet)",
		                       i * 1000, (i + 1) * 1000, dir.Path(StringUtil::Format("src/%llu.parquet", i))));
	}
	Run(con, "CREATE VIEW src AS FROM '" + dir.Path("src/*.parquet") + "'");

	auto catalog = make_shared_ptr<MockIcebergCatalogState>();
	AttachMockIcebergWrite(cluster.Instance(0), catalog);

	SECTION("Custom unregistered BoundCastInfo in order_columns stays safely on Coordinator") {
		const auto target = dir.Path("custom_cast_out");
		const string sql = "COPY (SELECT id, p FROM src) TO '" + target +
		                   "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                   "FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->add_custom_cast_order_at_plan_time = true;
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
		REQUIRE_FALSE(StringUtil::Contains(plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(plan, "Distributed Copy"));
		// Must still execute cleanly on the Coordinator in 'on' mode.
		Run(con, "SET duckskein_execution = 'on'");
		Run(con, sql);
		catalog->add_custom_cast_order_at_plan_time = false;
		catalog->active = false;
		REQUIRE(catalog->committed_rows == 6000);

		// Nested container casts wrapping custom child BoundCastInfo (List/Array/Struct/Map/StructToMap),
		// stability/cast-data mismatches, and child expressions wrapping custom casts must be rejected by
		// FindExpressionObstacle even when the outer BoundCastInfo matches the built-in cast identically.
		con.context->RunFunctionInTransaction([&]() {
			auto custom_child = [](Vector &source, Vector &result, idx_t count, CastParameters &) -> bool {
				const auto src = source.Values<int64_t>();
				auto dst = FlatVector::Writer<uint64_t>(result, count);
				for (idx_t i = 0; i < count; i++) {
					if (src[i].IsValid()) {
						dst.WriteValue(static_cast<uint64_t>(src[i].GetValue()) ^ (1ULL << 63));
					} else {
						dst.WriteNull();
					}
				}
				return true;
			};
			struct DummyBoundCastData : public BoundCastData {
				unique_ptr<BoundCastData> Copy() const override {
					return make_uniq<DummyBoundCastData>();
				}
			};
			auto bind_builtin = [&](const LogicalType &src, const LogicalType &dst) {
				GetCastFunctionInput input(*con.context);
				return CastFunctionSet::Get(*con.context).GetCastFunction(src, dst, input);
			};
			auto check_cast_obstacle = [&](const LogicalType &src, const LogicalType &dst, BoundCastInfo info) {
				auto cast_expr =
				    BoundCastExpression::Create(make_uniq<BoundReferenceExpression>(src, 0), dst, std::move(info));
				PhysicalPlan phys(Allocator::Get(*con.context));
				vector<unique_ptr<Expression>> proj_list;
				proj_list.push_back(std::move(cast_expr));
				auto &proj = phys.Make<PhysicalProjection>(vector<LogicalType> {dst}, std::move(proj_list), 1);
				return FindExpressionObstacle(*con.context, proj);
			};

			// 1. ListBoundCastData: built-in passes, custom child cast rejected recursively.
			const auto list_src = LogicalType::LIST(LogicalType::BIGINT);
			const auto list_dst = LogicalType::LIST(LogicalType::UBIGINT);
			REQUIRE(check_cast_obstacle(list_src, list_dst, bind_builtin(list_src, list_dst)).empty());
			{
				auto info = bind_builtin(list_src, list_dst);
				info.GetCastData()->Cast<ListBoundCastData>().child_cast_info = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(list_src, list_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
			// Outer function/statistics/init_local_state/stability match built-in LIST cast, but BoundCastData typeid
			// differs.
			{
				BoundCastInfo info(ListCast::ListToListCast, make_uniq<DummyBoundCastData>(),
				                   ListBoundCastData::InitListLocalState);
				info.SetStatisticsCallback(CastStatistics::Propagate);
				REQUIRE_THAT(check_cast_obstacle(list_src, list_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}

			// 2. ArrayBoundCastData: built-in passes, custom child cast rejected recursively.
			const auto arr_src = LogicalType::ARRAY(LogicalType::BIGINT, 2);
			const auto arr_dst = LogicalType::ARRAY(LogicalType::UBIGINT, 2);
			REQUIRE(check_cast_obstacle(arr_src, arr_dst, bind_builtin(arr_src, arr_dst)).empty());
			{
				auto info = bind_builtin(arr_src, arr_dst);
				info.GetCastData()->Cast<ArrayBoundCastData>().child_cast_info = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(arr_src, arr_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}

			// 3. StructBoundCastData: built-in passes, custom child cast and mutated source_indexes rejected.
			const auto struct_src = LogicalType::STRUCT({{"a", LogicalType::BIGINT}, {"b", LogicalType::BIGINT}});
			const auto struct_dst = LogicalType::STRUCT({{"a", LogicalType::UBIGINT}, {"b", LogicalType::UBIGINT}});
			REQUIRE(check_cast_obstacle(struct_src, struct_dst, bind_builtin(struct_src, struct_dst)).empty());
			{
				auto info = bind_builtin(struct_src, struct_dst);
				info.GetCastData()->Cast<StructBoundCastData>().child_cast_info[0] = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(struct_src, struct_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
			{
				auto info = bind_builtin(struct_src, struct_dst);
				info.GetCastData()->Cast<StructBoundCastData>().source_indexes = {1, 0};
				REQUIRE_THAT(check_cast_obstacle(struct_src, struct_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}

			// 4. MapBoundCastData (VARCHAR -> MAP): built-in passes, custom key_cast and value_cast rejected.
			const auto map_dst = LogicalType::MAP(LogicalType::BIGINT, LogicalType::BIGINT);
			REQUIRE(check_cast_obstacle(LogicalType::VARCHAR, map_dst, bind_builtin(LogicalType::VARCHAR, map_dst))
			            .empty());
			{
				auto info = bind_builtin(LogicalType::VARCHAR, map_dst);
				info.GetCastData()->Cast<MapBoundCastData>().key_cast = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(LogicalType::VARCHAR, map_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
			{
				auto info = bind_builtin(LogicalType::VARCHAR, map_dst);
				info.GetCastData()->Cast<MapBoundCastData>().value_cast = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(LogicalType::VARCHAR, map_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}

			// 5. StructToMapBoundCastData: built-in passes, custom key_cast and value_casts rejected.
			const auto s2m_src = LogicalType::STRUCT({{"k1", LogicalType::BIGINT}, {"k2", LogicalType::BIGINT}});
			const auto s2m_dst = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::UBIGINT);
			REQUIRE(check_cast_obstacle(s2m_src, s2m_dst, bind_builtin(s2m_src, s2m_dst)).empty());
			{
				auto info = bind_builtin(s2m_src, s2m_dst);
				info.GetCastData()->Cast<StructToMapBoundCastData>().key_cast = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(s2m_src, s2m_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
			{
				auto info = bind_builtin(s2m_src, s2m_dst);
				info.GetCastData()->Cast<StructToMapBoundCastData>().value_casts[0] = BoundCastInfo(custom_child);
				REQUIRE_THAT(check_cast_obstacle(s2m_src, s2m_dst, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}

			// 6. Stability mismatch, cast_data nullability mismatch, and child expression wrapping a custom cast.
			{
				auto info = bind_builtin(LogicalType::BIGINT, LogicalType::UBIGINT);
				info.SetStability(FunctionStability::VOLATILE);
				REQUIRE_THAT(check_cast_obstacle(LogicalType::BIGINT, LogicalType::UBIGINT, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
			{
				BoundCastInfo info(DefaultCasts::NopCast, make_uniq<DummyBoundCastData>());
				REQUIRE_THAT(check_cast_obstacle(LogicalType::BIGINT, LogicalType::BIGINT, std::move(info)),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
			{
				auto custom_cast =
				    BoundCastExpression::Create(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
				                                LogicalType::UBIGINT, BoundCastInfo(custom_child));
				auto cmp = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(custom_cast),
				                                             make_uniq<BoundConstantExpression>(Value::UBIGINT(0)));
				PhysicalPlan phys(Allocator::Get(*con.context));
				vector<unique_ptr<Expression>> proj_list;
				proj_list.push_back(std::move(cmp));
				auto &proj =
				    phys.Make<PhysicalProjection>(vector<LogicalType> {LogicalType::BOOLEAN}, std::move(proj_list), 1);
				REQUIRE_THAT(FindExpressionObstacle(*con.context, proj),
				             Catch::Matchers::Contains("custom function that Workers cannot restore"));
			}
		});

		// Built-in nested casts (LIST, ARRAY, STRUCT, MAP->MAP, VARCHAR->MAP MapBoundCastData, STRUCT->MAP) must
		// distribute on Workers (verified via split UNGROUPED_AGGREGATE in EXPLAIN) with exact results.
		const string nested_sql =
		    "SELECT count(*), sum(len([id]::VARCHAR[]) + len(([id, p]::BIGINT[2])::VARCHAR[2]) + "
		    "len((struct_pack(a := id, b := p)::STRUCT(a VARCHAR, b VARCHAR)).a) + "
		    "cardinality(MAP {id: p}::MAP(VARCHAR, VARCHAR)) + "
		    "cardinality(('{' || id::VARCHAR || '=' || p::VARCHAR || '}')::MAP(BIGINT, BIGINT)) + "
		    "cardinality(struct_pack(k1 := id, k2 := p)::MAP(VARCHAR, VARCHAR))) FROM src";
		const auto nested_plan = Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + nested_sql))[0];
		UNSCOPED_INFO(nested_plan);
		REQUIRE(CountSubstring(nested_plan, "UNGROUPED_AGGREGATE") >= 2);
		cluster.Compare(nested_sql, /*ordered=*/false);
	}

	SECTION("Normalized PARTITION_PATH hashing detects un-normalized collisions and preserves dot-segment names") {
		const auto coll_target = dir.Path("norm_coll_out");
		const string coll_sql = "COPY (FROM src) TO '" + coll_target +
		                        "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                        "FILENAME_PATTERN 'ducklake-{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->active = true;
		catalog->add_partition_path_expr_at_plan_time = true;
		catalog->partition_path_expr_unnormalized_collision = true;
		const auto coll_plan = Rows(*cluster.RunDistributed("EXPLAIN " + coll_sql))[0];
		REQUIRE((StringUtil::Contains(coll_plan, "DISTRIBUTED_COPY") ||
		         StringUtil::Contains(coll_plan, "Distributed Copy")));
		REQUIRE(StringUtil::Contains(coll_plan, "REPARTITION"));
		REQUIRE_THAT(cluster.FailDistributed(coll_sql), Catch::Matchers::Contains("same directory"));
		REQUIRE_FALSE(std::filesystem::exists(coll_target));
		catalog->partition_path_expr_unnormalized_collision = false;

		// Distinct dot-prefixed directory names ('dir/.p_0' .. 'dir/.p_5') do NOT collide.
		const auto dot_target = dir.Path("norm_dot_out");
		const string dot_sql = "COPY (FROM src) TO '" + dot_target +
		                       "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, "
		                       "FILENAME_PATTERN 'ducklake-{uuidv7}', OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->partition_path_expr_dot_names = true;
		catalog->committed_rows = 0;
		catalog->committed_files.clear();
		cluster.RunDistributed(dot_sql);
		catalog->partition_path_expr_dot_names = false;
		catalog->add_partition_path_expr_at_plan_time = false;
		catalog->active = false;
		REQUIRE(catalog->committed_rows == 6000);
		REQUIRE(catalog->committed_files.size() == 6);
	}

	SECTION("ScopedProbeGuard preserves explicit COPY_OVERWRITE_OR_IGNORE and rejects unsafe CTAS mutations") {
		const string base_sql =
		    "COPY (FROM src) TO '" + dir.Path("unused_r2_placeholder") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";

		// 1. Starting COPY_OVERWRITE and switching to COPY_OVERWRITE_OR_IGNORE in EnsureTableCreated must NOT be
		// clobbered back to COPY_OVERWRITE by ~ScopedProbeGuard(), so pre-existing file survives COMMIT!
		const auto keep_ow_dir = dir.Path("keep_ow_ctas/data");
		std::filesystem::create_directories(keep_ow_dir);
		const auto keep_existing = keep_ow_dir + "/committed_keep.parquet";
		Run(con,
		    "COPY (SELECT -1::BIGINT AS id, 0::BIGINT AS p, 'keep' AS s) TO '" + keep_existing + "' (FORMAT parquet)");
		catalog->active = true;
		catalog->deferred_ctas = true;
		catalog->deferred_target_path = keep_ow_dir;
		catalog->set_overwrite_at_plan_time = true;
		catalog->switch_to_overwrite_or_ignore_on_materialize = true;
		cluster.RunDistributed(base_sql);
		catalog->set_overwrite_at_plan_time = false;
		catalog->switch_to_overwrite_or_ignore_on_materialize = false;
		REQUIRE(std::filesystem::exists(keep_existing));
		REQUIRE(SortedFiles(keep_ow_dir).size() == 7);

		// 2. Switching from COPY_OVERWRITE_OR_IGNORE to COPY_OVERWRITE during materialization is rejected.
		catalog->deferred_target_path = dir.Path("bad_ow_ctas/data");
		catalog->switch_to_overwrite_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(base_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->switch_to_overwrite_on_materialize = false;

		// 3. Mutating expected_types, query_names, or use_tmp_file during materialization is rejected.
		catalog->deferred_target_path = dir.Path("bad_schema_ctas/data");
		catalog->mutate_expected_types_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(base_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->mutate_expected_types_on_materialize = false;

		const string col_types_sql =
		    "COPY (FROM src) TO '" + dir.Path("unused_r2_ct") +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS, RETURN_COLUMN_TYPES)";
		catalog->mutate_query_names_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(col_types_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->mutate_query_names_on_materialize = false;

		catalog->set_use_tmp_file_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(base_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->set_use_tmp_file_on_materialize = false;

		// 4. Mutating partition_columns while keeping partition_path_expression structurally equal is rejected.
		catalog->add_partition_path_expr_at_plan_time = true;
		catalog->mutate_partition_cols_on_materialize = true;
		REQUIRE_THAT(cluster.FailDistributed(base_sql), Catch::Matchers::Contains("DEFERRED_COPY_UNSPLITTABLE"));
		catalog->mutate_partition_cols_on_materialize = false;
		catalog->add_partition_path_expr_at_plan_time = false;

		// 5. Pre-existing empty local directory when file_path was preset before probe survives failure untouched!
		const auto preset_empty = dir.Path("preset_empty_dir");
		std::filesystem::create_directories(preset_empty);
		const string preset_sql =
		    "COPY (FROM src) TO '" + preset_empty +
		    "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS, FILENAME_PATTERN '{uuidv7}', "
		    "OVERWRITE_OR_IGNORE, RETURN_STATS)";
		catalog->keep_preset_path_for_deferred = true;
		catalog->deferred_target_path = preset_empty;
		catalog->fail_in_finalize = true;
		REQUIRE_THAT(cluster.FailDistributed(preset_sql),
		             Catch::Matchers::Contains("simulated Iceberg snapshot commit conflict"));
		catalog->fail_in_finalize = false;
		catalog->keep_preset_path_for_deferred = false;
		catalog->active = false;
		REQUIRE(std::filesystem::exists(preset_empty));
	}

	SECTION("ValidateCopyFiles and DistributedCopy::Sink reject forged paths and NULL report fields") {
		const auto target = dir.Path("val_copy_files");
		std::filesystem::create_directories(target);
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			const auto cid =
			    state->BeginCopy(*con.context, target, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "qtag99", true);
			// Valid tagged file inside target passes.
			REQUIRE_NOTHROW(state->ValidateCopyFiles(cid, {target + "/ducklake-qtag99_abc.parquet"}));
			// Untagged pre-existing file inside target is rejected with MALFORMED_MESSAGE.
			REQUIRE_THROWS_WITH(state->ValidateCopyFiles(cid, {target + "/committed_v1.parquet"}),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));
			// Foreign file outside target is rejected.
			REQUIRE_THROWS_WITH(state->ValidateCopyFiles(cid, {dir.Path("other/ducklake-qtag99_abc.parquet")}),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));
			// Oversized path > 4096 bytes is rejected.
			REQUIRE_THROWS_WITH(state->ValidateCopyFiles(cid, {target + "/qtag99_" + string(4100, 'x') + ".parquet"}),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));
			// Unknown copy_id is rejected.
			REQUIRE_THROWS_WITH(state->ValidateCopyFiles(999, {}), Catch::Matchers::Contains("MALFORMED_MESSAGE"));

			// DistributedCopy::Sink rejects NULL row count, NULL file list, or NULL path element cleanly.
			PhysicalPlan phys(Allocator::Get(*con.context));
			CopyFunction fn("parquet");
			auto &dummy_copy = phys.Make<PhysicalCopyToFile>(DistributedCopy::ReportTypes(), fn, nullptr, 1)
			                       .Cast<PhysicalCopyToFile>();
			dummy_copy.file_path = target;
			dummy_copy.return_type = CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST;
			auto &dist_copy = phys.Make<DistributedCopy>(dummy_copy, "qtag99").Cast<DistributedCopy>();
			auto gstate = dist_copy.GetGlobalSinkState(*con.context);
			ThreadContext thread_ctx(*con.context);
			ExecutionContext exec_ctx(*con.context, thread_ctx, nullptr);
			LocalSinkState lstate;
			InterruptState istate;
			OperatorSinkInput sink_in {*gstate, lstate, istate};

			DataChunk null_count_chunk;
			null_count_chunk.Initialize(*con.context, DistributedCopy::ReportTypes());
			null_count_chunk.data[0].Append(Value(LogicalType::BIGINT));
			null_count_chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, {}));
			null_count_chunk.CheckCardinality(1);
			REQUIRE_THROWS_WITH(dist_copy.Sink(exec_ctx, null_count_chunk, sink_in),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));

			DataChunk null_elem_chunk;
			null_elem_chunk.Initialize(*con.context, DistributedCopy::ReportTypes());
			null_elem_chunk.data[0].Append(Value::BIGINT(1));
			null_elem_chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, {Value(LogicalType::VARCHAR)}));
			null_elem_chunk.CheckCardinality(1);
			REQUIRE_THROWS_WITH(dist_copy.Sink(exec_ctx, null_elem_chunk, sink_in),
			                    Catch::Matchers::Contains("MALFORMED_MESSAGE"));

			ErrorData err(ExceptionType::INVALID, "cleanup");
			state->StatementEnd(*con.context, &err);
		});

		// EnsureMaterializedPlan clears stale materialization_error when switching to a new plan, and BeginCopyForPlan
		// latches BeginCopyLocked failures for sibling tasks.
		const auto fail_leaf = dir.Path("latch_begin_copy/sub/data");
		FileSystem::GetFileSystem(*cluster.Instance(0).instance)
		    .RegisterSubSystem(make_uniq<FailingLeafDirFS>(fail_leaf));
		auto bad_begin_plan = make_shared_ptr<DistributedPlan>();
		bad_begin_plan->cluster_name = "test";
		bad_begin_plan->workers = {cluster.Endpoint(1), cluster.Endpoint(2)};
		bad_begin_plan->copy_targets.push_back(
		    {fail_leaf, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, "tLatch", false, true});
		con.context->RunFunctionInTransaction([&]() {
			auto state = CoordinatorState::Get(*con.context);
			REQUIRE_THROWS_WITH(state->BeginCopyForPlan(*con.context, bad_begin_plan, 0),
			                    Catch::Matchers::Contains("simulated leaf directory creation failure"));
			REQUIRE_THROWS_WITH(state->BeginCopyForPlan(*con.context, bad_begin_plan, 0),
			                    Catch::Matchers::Contains("simulated leaf directory creation failure"));
			ErrorData err(ExceptionType::IO, "cleanup");
			state->StatementEnd(*con.context, &err);
		});

		// PhysicalDPPlanner gates local COPY over remote-only scans as non-shared (stays cleanly on Coordinator).
		const string remote_prefix = "s3://dp-gate-bucket/";
		RegisterWriteTestSecretType(cluster.Instance(0), "s3");
		auto dp_audit = make_shared_ptr<WriteRemoteFsAudit>();
		FileSystem::GetFileSystem(*cluster.Instance(0).instance)
		    .RegisterSubSystem(
		        make_uniq<WriteSecretRemoteFS>(remote_prefix, dir.Path("dp_remote"), "K1", "S1", dp_audit));
		Run(con, "CREATE SECRET dp_s3 (TYPE s3, SCOPE '" + remote_prefix + "', KEY_ID 'K1', SECRET 'S1')");
		std::filesystem::create_directories(dir.Path("dp_remote/a"));
		for (idx_t i = 0; i < 3; i++) {
			Run(con,
			    StringUtil::Format("COPY (SELECT range AS id, range %% 4 AS p FROM range(%llu, %llu)) TO '%s'", i * 500,
			                       (i + 1) * 500, dir.Path(StringUtil::Format("dp_remote/a/%llu.parquet", i))));
		}
		const auto local_out = dir.Path("dp_local_out");
		const string remote_to_local = "COPY ((SELECT p, count(*) AS c FROM '" + remote_prefix +
		                               "a/*.parquet' GROUP BY p) UNION ALL " + "(SELECT p, count(*) AS c FROM '" +
		                               remote_prefix + "a/*.parquet' GROUP BY p)) TO '" + local_out +
		                               "' (FORMAT parquet, PARTITION_BY (p), WRITE_PARTITION_COLUMNS)";
		Run(con, "SET duckskein_execution = 'on'");
		const auto dp_plan = Rows(*Run(con, "EXPLAIN " + remote_to_local))[0];
		REQUIRE_FALSE(StringUtil::Contains(dp_plan, "DISTRIBUTED_COPY"));
		REQUIRE_FALSE(StringUtil::Contains(dp_plan, "Distributed Copy"));
	}
}
