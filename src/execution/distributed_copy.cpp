#include "duckskein/execution/distributed_copy.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <set>
#include <typeinfo>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_COPY_REPORTED_FILES = 65536;
constexpr idx_t MAX_COPY_REPORTED_PATH_BYTES = 4096;

void ValidateNonNegativeStatColumn(const Value &val, const char *label, bool allow_null) {
	if (val.IsNull()) {
		if (allow_null) {
			return;
		}
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
		                    StringUtil::Format("worker COPY statistics contained NULL %s", label));
	}
	switch (val.type().id()) {
	case LogicalTypeId::BIGINT:
		if (BigIntValue::Get(val) < 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    StringUtil::Format("worker COPY statistics contained negative %s", label));
		}
		break;
	case LogicalTypeId::UBIGINT:
		break;
	default:
		break;
	}
}

class DistributedCopyState : public GlobalSinkState {
public:
	DistributedCopyState(ClientContext &context, const vector<LogicalType> &types, bool collects_stats, idx_t copy_id_p)
	    : copy_id(copy_id_p) {
		if (collects_stats) {
			stats_rows = make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), types);
		}
	}

	void RecordWrittenFile(string path) {
		if (path.empty() || path.size() > MAX_COPY_REPORTED_PATH_BYTES) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "worker COPY report contained an empty or oversized file path");
		}
		if (written_files.size() >= MAX_COPY_REPORTED_FILES) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "worker COPY report exceeded the maximum number of files");
		}
		if (!seen_files.insert(path).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "duplicate file path '" + path + "' reported by COPY Workers");
		}
		written_files.push_back(std::move(path));
	}

	idx_t copy_id;
	int64_t rows = 0;
	vector<Value> files;
	vector<string> written_files;
	unordered_set<string> seen_files;
	unique_ptr<ColumnDataCollection> stats_rows;
};

class DistributedCopySourceState : public GlobalSourceState {
public:
	ColumnDataScanState scan_state;
	bool scan_initialized = false;
	bool emitted = false;
};

// Whether the names of the files are left to DuckDB. A user can write the default pattern out, which means the same.
bool HasDefaultNames(const FilenamePattern &pattern) {
	const FilenamePattern standard;
	return !pattern.HasUUID() && pattern.SerializeBase() == standard.SerializeBase() &&
	       pattern.SerializePos() == standard.SerializePos();
}

bool SupportsReturnType(CopyFunctionReturnType return_type) {
	switch (return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS:
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS:
	case CopyFunctionReturnType::CHANGED_ROWS_AND_COLUMN_TYPES:
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST_AND_COLUMN_TYPES:
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES:
		return true;
	default:
		return false;
	}
}

bool HasCopyEncryptionConfig(const PhysicalCopyToFile &copy) {
	if (!copy.bind_data) {
		return false;
	}
	return HasSerializedEncryptionConfig(
	    [&](Serializer &serializer) { copy.function.serialize(serializer, *copy.bind_data, copy.function); });
}

bool IsLocalPath(const string &path) {
	return !FileSystem::IsRemoteFile(path) && Path::FromString(path).IsLocal();
}

bool IsConstantOutputColumn(const PhysicalOperator &op, idx_t col) {
	const PhysicalOperator *cursor = &op;
	idx_t current_col = col;
	while (cursor) {
		if (cursor->type == PhysicalOperatorType::FILTER || cursor->type == PhysicalOperatorType::SECURE_VIEW) {
			if (cursor->children.empty()) {
				return false;
			}
			cursor = &cursor->children[0].get();
			continue;
		}
		if (cursor->type == PhysicalOperatorType::PROJECTION) {
			const auto &proj = cursor->Cast<PhysicalProjection>();
			if (current_col >= proj.select_list.size()) {
				return false;
			}
			const auto &expr = *proj.select_list[current_col];
			if (expr.IsFoldable()) {
				return true;
			}
			if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF && !proj.children.empty()) {
				current_col = expr.Cast<BoundReferenceExpression>().Index();
				cursor = &proj.children[0].get();
				continue;
			}
			return false;
		}
		return false;
	}
	return false;
}

} // namespace

bool CanSplitCopy(const PhysicalCopyToFile &copy) {
	const bool writes_several_files = copy.per_thread_output || copy.partition_output || copy.Rotate();
	// Workers put a UUID into default names. A repeated COPY would then add files instead of replacing its own.
	const bool replaces_files = copy.overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	const bool has_unique_names =
	    copy.filename_pattern.HasUUID() || (HasDefaultNames(copy.filename_pattern) && !replaces_files);
	// An unpartitioned sorted COPY has a global row order across files, whereas a partitioned COPY sorts within each
	// partition independently (exact once rows are hash-partitioned by partition_columns).
	const bool has_partition_keys = copy.partition_output && !copy.partition_columns.empty();
	const bool is_ordered = !copy.ParallelSink() || (!copy.order_columns.empty() && !has_partition_keys);
	return writes_several_files && !copy.use_tmp_file && SupportsReturnType(copy.return_type) && has_unique_names &&
	       !is_ordered && copy.function.serialize && copy.function.deserialize && !HasCopyEncryptionConfig(copy);
}

bool IsSupportedCopyOperator(const PhysicalCopyToFile &copy) {
	if (typeid(copy) == typeid(PhysicalCopyToFile)) {
		return true;
	}
	// Only mirror vetted lakehouse subclasses (specifically IcebergCopyToFile) that use PhysicalCopyToFile's base
	// Sink/Finalize/GetData contract and return WRITTEN_FILE_STATISTICS to a Coordinator commit operator. Arbitrary
	// third-party subclasses stay on the Coordinator so custom Sink/Finalize logic is never silently skipped.
	if (GetCopyFunctionBaseReturnType(copy.return_type) != CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
		return false;
	}
	if (!StringUtil::Contains(typeid(copy).name(), "IcebergCopyToFile")) {
		return false;
	}
	const auto name = copy.GetName();
	return name == "COPY_TO_FILE" || name == "CREATE TABLE & COPY TO FILE";
}

bool IsDeferredCopy(const PhysicalCopyToFile &copy) {
	return typeid(copy) != typeid(PhysicalCopyToFile) && IsSupportedCopyOperator(copy) &&
	       copy.GetName() == "CREATE TABLE & COPY TO FILE";
}

bool CanDistributeCopy(ClientContext &context, const PhysicalCopyToFile &copy) {
	if (!IsSupportedCopyOperator(copy) || !CanSplitCopy(copy)) {
		return false;
	}
	if (!FindExpressionObstacle(context, copy).empty()) {
		return false;
	}
	if (copy.partition_path_expression && copy.partition_path_expression->IsVolatile()) {
		return false;
	}
	return IsDeferredCopy(copy) || (!copy.file_path.empty() && copy.bind_data != nullptr);
}

vector<idx_t> GetCopyPartitionAlignmentColumns(const PhysicalCopyToFile &copy, const PhysicalOperator &child) {
	if (!copy.partition_output || copy.partition_columns.empty() || copy.partition_path_expression) {
		return {};
	}
	vector<idx_t> cols;
	cols.reserve(copy.partition_columns.size());
	for (const auto col : copy.partition_columns) {
		if (col >= child.types.size()) {
			return {};
		}
		if (std::find(cols.begin(), cols.end(), col) == cols.end()) {
			cols.push_back(col);
		}
	}
	if (cols.empty()) {
		return {};
	}
	// Partitioned SORTED BY requires every row of a partition to reach the same Worker regardless of cardinality.
	if (!copy.order_columns.empty()) {
		return cols;
	}
	const bool all_narrow = std::all_of(cols.begin(), cols.end(), [&](idx_t col) {
		return child.types[col].id() == LogicalTypeId::BOOLEAN || IsConstantOutputColumn(child, col);
	});
	if (all_narrow) {
		return {};
	}
	return cols;
}

unique_ptr<Expression> RemapPartitionPathExpression(const PhysicalCopyToFile &copy, const PhysicalOperator &child) {
	if (!copy.partition_output || !copy.partition_path_expression) {
		return nullptr;
	}
	auto remapped = copy.partition_path_expression->Copy();
	bool valid = true;
	std::function<void(unique_ptr<Expression> &)> rewrite = [&](unique_ptr<Expression> &expr) {
		if (!valid || !expr) {
			return;
		}
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			const auto &ref = expr->Cast<BoundReferenceExpression>();
			const idx_t part_idx = ref.Index();
			if (part_idx >= copy.partition_columns.size() || copy.partition_columns[part_idx] >= child.types.size()) {
				valid = false;
				return;
			}
			expr = make_uniq<BoundReferenceExpression>(ref.GetReturnType(), copy.partition_columns[part_idx]);
			return;
		}
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child_expr) { rewrite(child_expr); });
	};
	rewrite(remapped);
	return valid ? std::move(remapped) : nullptr;
}

FilenamePattern TagCopyFilenamePattern(const FilenamePattern &pattern, const string &tag) {
	if (!pattern.HasUUID()) {
		FilenamePattern tagged;
		tagged.SetFilenamePattern("data_" + tag + "_{uuid}");
		return tagged;
	}
	vector<FileNameSegment> segments = pattern.SerializeSegments();
	if (segments.empty()) {
		// Legacy single-UUID_V4 pattern: reconstruct segments from SerializeBase() + SerializePos().
		const auto base = pattern.SerializeBase();
		const auto pos = MinValue<idx_t>(pattern.SerializePos(), base.size());
		if (pos > 0) {
			segments.emplace_back(base.substr(0, pos));
		}
		segments.emplace_back(FileNameSegmentType::UUID_V4);
		if (pos < base.size()) {
			segments.emplace_back(base.substr(pos));
		}
	}
	vector<FileNameSegment> tagged_segments;
	tagged_segments.reserve(segments.size() + 1);
	bool inserted = false;
	for (auto &seg : segments) {
		if (!inserted && (seg.type == FileNameSegmentType::UUID_V4 || seg.type == FileNameSegmentType::UUID_V7)) {
			tagged_segments.emplace_back(tag + "_");
			inserted = true;
		}
		tagged_segments.push_back(std::move(seg));
	}
	return FilenamePattern(string(), 0, false, std::move(tagged_segments));
}

PhysicalCopyToFile &MakePlainCopyToFile(PhysicalPlan &plan, const PhysicalCopyToFile &source, PhysicalOperator &child) {
	auto &plain = plan.Make<PhysicalCopyToFile>(source.types, source.function, nullptr, source.estimated_cardinality)
	                  .Cast<PhysicalCopyToFile>();
	plain.names = source.names;
	plain.expected_types = source.expected_types;
	plain.file_path = source.file_path;
	plain.filename_pattern = source.filename_pattern;
	plain.file_extension = source.file_extension;
	plain.parallel = source.parallel;
	plain.per_thread_output = source.per_thread_output;
	plain.batch_size = source.batch_size;
	plain.batch_size_bytes = source.batch_size_bytes;
	plain.batches_per_file = source.batches_per_file;
	plain.file_size_bytes = source.file_size_bytes;
	plain.use_tmp_file = source.use_tmp_file;
	plain.overwrite_mode = source.overwrite_mode;
	plain.return_type = source.return_type;
	plain.query_names = source.query_names;
	plain.query_types = source.query_types;
	plain.write_empty_file = source.write_empty_file;
	plain.partition_columns = source.partition_columns;
	plain.partition_output = source.partition_output;
	plain.write_partition_columns = source.write_partition_columns;
	plain.hive_file_pattern = source.hive_file_pattern;
	if (source.partition_path_expression) {
		plain.partition_path_expression = source.partition_path_expression->Copy();
	}
	plain.partition_stats.reserve(source.partition_stats.size());
	for (const auto &stat : source.partition_stats) {
		plain.partition_stats.push_back(stat ? stat->ToUnique() : nullptr);
	}
	plain.order_columns.reserve(source.order_columns.size());
	for (const auto &order : source.order_columns) {
		plain.order_columns.push_back(order.Copy());
	}
	plain.children.push_back(child);
	return plain;
}

void DeleteCopiedFiles(FileSystem &fs, const vector<string> &files, const string &new_directory) {
	const auto ignore_errors = [](const std::function<void()> &remove) {
		try {
			remove();
		} catch (const std::exception &) {
		}
	};
	// each one before its parent
	std::set<string, std::greater<string>> directories;
	for (const auto &file : files) {
		ignore_errors([&]() { fs.TryRemoveFile(file); });
		if (new_directory.empty() || !IsLocalPath(file)) {
			continue;
		}
		for (auto directory = StringUtil::GetFilePath(file); directory == new_directory ||
		                                                     StringUtil::StartsWith(directory, new_directory + "/") ||
		                                                     StringUtil::StartsWith(directory, new_directory + "\\");) {
			directories.insert(directory);
			auto parent = StringUtil::GetFilePath(directory);
			if (parent == directory) {
				break;
			}
			directory = std::move(parent);
		}
	}
	for (const auto &directory : directories) {
		ignore_errors([&]() { fs.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE}); });
	}
}

vector<LogicalType> DistributedCopy::ReportTypes() {
	return GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST);
}

DistributedCopy::DistributedCopy(PhysicalPlan &plan, const PhysicalCopyToFile &copy, string file_tag_p,
                                 optional_idx copy_index_p, bool deferred_p)
    : PhysicalOperator(plan, TYPE, copy.types, copy.estimated_cardinality), directory(copy.file_path),
      overwrite_mode(copy.overwrite_mode), return_type(copy.return_type), query_names(copy.query_names),
      query_types(copy.query_types), file_tag(std::move(file_tag_p)), copy_index(copy_index_p), deferred(deferred_p),
      source_copy(deferred_p ? optional_ptr<const PhysicalCopyToFile>(&copy) : nullptr) {
}

InsertionOrderPreservingMap<string> DistributedCopy::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	if (deferred) {
		result["Directory"] = (source_copy && !source_copy->file_path.empty()) ? source_copy->file_path : "<deferred>";
	} else {
		result["Directory"] = directory;
	}
	return result;
}

CopyFunctionReturnType DistributedCopy::EffectiveReturnType() const {
	return (deferred && source_copy) ? source_copy->return_type : return_type;
}

const vector<Identifier> &DistributedCopy::EffectiveQueryNames() const {
	return (deferred && source_copy) ? source_copy->query_names : query_names;
}

const vector<LogicalType> &DistributedCopy::EffectiveQueryTypes() const {
	return (deferred && source_copy) ? source_copy->query_types : query_types;
}

unique_ptr<GlobalSinkState> DistributedCopy::GetGlobalSinkState(ClientContext &context) const {
	// The Workers start when the exchange below is opened, which comes after this.
	idx_t copy_id = 0;
	if (distributed_plan && copy_index.IsValid()) {
		copy_id = CoordinatorState::Get(context)->BeginCopyForPlan(context, distributed_plan, copy_index.GetIndex());
	} else {
		const bool collects_stats =
		    GetCopyFunctionBaseReturnType(return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
		copy_id =
		    CoordinatorState::Get(context)->BeginCopy(context, directory, overwrite_mode, file_tag, collects_stats);
	}
	// Read return_type after BeginCopyForPlan so deferred CTAS sees the materialized value.
	const bool collects_stats =
	    GetCopyFunctionBaseReturnType(EffectiveReturnType()) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
	return make_uniq<DistributedCopyState>(context, types, collects_stats, copy_id);
}

SinkResultType DistributedCopy::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	if (chunk.size() == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &state = input.global_state.Cast<DistributedCopyState>();
	if (GetCopyFunctionBaseReturnType(EffectiveReturnType()) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
		const auto filenames = chunk.data[0].Values<string_t>();
		SelectionVector non_null_rows;
		idx_t non_null_count = 0;
		bool has_null = false;
		for (idx_t row = 0; row < chunk.size(); row++) {
			const auto entry = filenames[row];
			if (!entry.IsValid()) {
				// Empty Workers emit a placeholder NULL-filename row under RETURN_COLUMN_TYPES; discard it here and
				// synthesize a single placeholder only if no Worker wrote any file.
				if (!has_null) {
					has_null = true;
					non_null_rows.Initialize(chunk.size());
					for (idx_t prev = 0; prev < row; prev++) {
						non_null_rows.set_index(prev, prev);
					}
				}
				continue;
			}
			string filename = entry.GetValue().GetString();
			state.RecordWrittenFile(std::move(filename));
			if (chunk.ColumnCount() >= 2) {
				ValidateNonNegativeStatColumn(chunk.GetValue(1, row), "row count", /*allow_null=*/false);
			}
			if (chunk.ColumnCount() >= 3) {
				ValidateNonNegativeStatColumn(chunk.GetValue(2, row), "file size", /*allow_null=*/true);
			}
			if (has_null) {
				non_null_rows.set_index(non_null_count, row);
			}
			non_null_count++;
		}
		if (!has_null) {
			state.stats_rows->Append(chunk);
		} else if (non_null_count > 0) {
			DataChunk filtered;
			filtered.InitializeEmpty(chunk.GetTypes());
			filtered.Slice(chunk, non_null_rows, non_null_count);
			state.stats_rows->Append(filtered);
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	for (idx_t row = 0; row < chunk.size(); row++) {
		const auto count_val = chunk.GetValue(0, row);
		const auto files = chunk.GetValue(1, row);
		if (count_val.IsNull() || files.IsNull()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "worker COPY report contained a NULL row count or file list");
		}
		const auto row_count = count_val.GetValue<int64_t>();
		if (row_count < 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "worker COPY report contained a negative row count");
		}
		if (!TryAddOperator::Operation(state.rows, row_count, state.rows)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "worker COPY row count overflow");
		}
		const auto &paths = ListValue::GetChildren(files);
		for (const auto &path : paths) {
			if (path.IsNull()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
				                    "worker COPY report contained a NULL file path");
			}
			auto path_str = path.GetValue<string>();
			state.RecordWrittenFile(std::move(path_str));
			state.files.push_back(path);
		}
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType DistributedCopy::Finalize(Pipeline &, Event &, ClientContext &context,
                                           OperatorSinkFinalizeInput &input) const {
	auto &state = input.global_state.Cast<DistributedCopyState>();
	auto coord_state = CoordinatorState::Get(context);
	coord_state->ValidateCopyFiles(state.copy_id, state.written_files);
	auto &fs = FileSystem::GetFileSystem(context);
	for (const auto &path : state.written_files) {
		if (IsLocalPath(path) && !fs.FileExists(path)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_NOT_FOUND",
			                    "a worker has written '" + path +
			                        "', which this node cannot see; local files must be on storage that all workers "
			                        "share");
		}
	}
	coord_state->MarkCopyProduced(state.copy_id, state.written_files);
	return SinkFinalizeType::READY;
}

unique_ptr<GlobalSourceState> DistributedCopy::GetGlobalSourceState(ClientContext &) const {
	return make_uniq<DistributedCopySourceState>();
}

SourceResultType DistributedCopy::GetDataInternal(ExecutionContext &, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	const auto &state = sink_state->Cast<DistributedCopyState>();
	auto &source_state = input.global_state.Cast<DistributedCopySourceState>();
	const auto effective_return = EffectiveReturnType();
	const auto base_type = GetCopyFunctionBaseReturnType(effective_return);
	const bool returns_column_types = CopyFunctionReturnsColumnTypes(effective_return);

	if (base_type == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
		if (state.stats_rows->Count() > 0) {
			if (!source_state.scan_initialized) {
				state.stats_rows->InitializeScan(source_state.scan_state);
				source_state.scan_initialized = true;
			}
			if (state.stats_rows->Scan(source_state.scan_state, chunk)) {
				return SourceResultType::HAVE_MORE_OUTPUT;
			}
			return SourceResultType::FINISHED;
		}
		if (returns_column_types && !source_state.emitted) {
			source_state.emitted = true;
			PhysicalCopyToFile::ReturnNoFileStatistics(chunk);
			PhysicalCopyToFile::ReturnColumnTypes(chunk, EffectiveQueryNames(), EffectiveQueryTypes());
		}
		return SourceResultType::FINISHED;
	}

	chunk.data[0].Append(Value::BIGINT(state.rows));
	if (base_type == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST) {
		chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, state.files));
	}
	if (returns_column_types) {
		PhysicalCopyToFile::ReturnColumnTypes(chunk, EffectiveQueryNames(), EffectiveQueryTypes());
	}
	return SourceResultType::FINISHED;
}

} // namespace duckskein
} // namespace duckdb
