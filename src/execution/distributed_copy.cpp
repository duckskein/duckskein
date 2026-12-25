#include "duckskein/execution/distributed_copy.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <set>

namespace duckdb {
namespace duckskein {

namespace {

class DistributedCopyState : public GlobalSinkState {
public:
	DistributedCopyState(ClientContext &context, const vector<LogicalType> &types, bool collects_stats, idx_t copy_id_p)
	    : copy_id(copy_id_p) {
		if (collects_stats) {
			stats_rows = make_uniq<ColumnDataCollection>(BufferAllocator::Get(context), types);
		}
	}

	idx_t copy_id;
	int64_t rows = 0;
	vector<Value> files;
	vector<string> written_files;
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

} // namespace

bool CanSplitCopy(const PhysicalCopyToFile &copy) {
	const bool writes_several_files = copy.per_thread_output || copy.partition_output || copy.Rotate();
	// Workers put a UUID into default names. A repeated COPY would then add files instead of replacing its own.
	const bool replaces_files = copy.overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	const bool has_unique_names =
	    copy.filename_pattern.HasUUID() || (HasDefaultNames(copy.filename_pattern) && !replaces_files);
	// The files of a sorted COPY follow each other.
	const bool is_ordered = !copy.ParallelSink() || !copy.order_columns.empty();
	return writes_several_files && SupportsReturnType(copy.return_type) && has_unique_names && !is_ordered &&
	       copy.function.serialize && !HasCopyEncryptionConfig(copy);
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

DistributedCopy::DistributedCopy(PhysicalPlan &plan, const PhysicalCopyToFile &copy, string file_tag_p)
    : PhysicalOperator(plan, TYPE, copy.types, copy.estimated_cardinality), directory(copy.file_path),
      overwrite_mode(copy.overwrite_mode), return_type(copy.return_type), query_names(copy.query_names),
      query_types(copy.query_types), file_tag(std::move(file_tag_p)) {
}

InsertionOrderPreservingMap<string> DistributedCopy::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Directory"] = directory;
	return result;
}

unique_ptr<GlobalSinkState> DistributedCopy::GetGlobalSinkState(ClientContext &context) const {
	const bool collects_stats =
	    GetCopyFunctionBaseReturnType(return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
	// The Workers start when the exchange below is opened, which comes after this.
	const idx_t copy_id =
	    CoordinatorState::Get(context)->BeginCopy(context, directory, overwrite_mode, file_tag, collects_stats);
	return make_uniq<DistributedCopyState>(context, types, collects_stats, copy_id);
}

SinkResultType DistributedCopy::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	if (chunk.size() == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &state = input.global_state.Cast<DistributedCopyState>();
	if (GetCopyFunctionBaseReturnType(return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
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
			state.written_files.push_back(entry.GetValue().GetString());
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
		state.rows += chunk.GetValue(0, row).GetValue<int64_t>();
		const auto files = chunk.GetValue(1, row);
		const auto &paths = ListValue::GetChildren(files);
		for (const auto &path : paths) {
			state.files.push_back(path);
			state.written_files.push_back(path.GetValue<string>());
		}
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType DistributedCopy::Finalize(Pipeline &, Event &, ClientContext &context,
                                           OperatorSinkFinalizeInput &input) const {
	auto &state = input.global_state.Cast<DistributedCopyState>();
	auto &fs = FileSystem::GetFileSystem(context);
	for (const auto &path : state.written_files) {
		if (IsLocalPath(path) && !fs.FileExists(path)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_NOT_FOUND",
			                    "a worker has written '" + path +
			                        "', which this node cannot see; local files must be on storage that all workers "
			                        "share");
		}
	}
	CoordinatorState::Get(context)->MarkCopyProduced(state.copy_id, state.written_files);
	return SinkFinalizeType::READY;
}

unique_ptr<GlobalSourceState> DistributedCopy::GetGlobalSourceState(ClientContext &) const {
	return make_uniq<DistributedCopySourceState>();
}

SourceResultType DistributedCopy::GetDataInternal(ExecutionContext &, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	const auto &state = sink_state->Cast<DistributedCopyState>();
	auto &source_state = input.global_state.Cast<DistributedCopySourceState>();
	const auto base_type = GetCopyFunctionBaseReturnType(return_type);
	const bool returns_column_types = CopyFunctionReturnsColumnTypes(return_type);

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
			PhysicalCopyToFile::ReturnColumnTypes(chunk, query_names, query_types);
		}
		return SourceResultType::FINISHED;
	}

	chunk.data[0].Append(Value::BIGINT(state.rows));
	if (base_type == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST) {
		chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, state.files));
	}
	if (returns_column_types) {
		PhysicalCopyToFile::ReturnColumnTypes(chunk, query_names, query_types);
	}
	return SourceResultType::FINISHED;
}

} // namespace duckskein
} // namespace duckdb
