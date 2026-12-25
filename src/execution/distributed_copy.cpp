#include "duckskein/execution/distributed_copy.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/execution/coordinator_query.hpp"

#include <set>

namespace duckdb {
namespace duckskein {

namespace {

class DistributedCopyState : public GlobalSinkState {
public:
	int64_t rows = 0;
	vector<Value> files;
};

// Whether the names of the files are left to DuckDB. A user can write the default pattern out, which means the same.
bool HasDefaultNames(const FilenamePattern &pattern) {
	const FilenamePattern standard;
	return !pattern.HasUUID() && pattern.SerializeBase() == standard.SerializeBase() &&
	       pattern.SerializePos() == standard.SerializePos();
}

} // namespace

bool CanSplitCopy(const PhysicalCopyToFile &copy) {
	const bool writes_several_files = copy.per_thread_output || copy.partition_output || copy.Rotate();
	const bool returns_counts = copy.return_type == CopyFunctionReturnType::CHANGED_ROWS ||
	                            copy.return_type == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST;
	// Workers put a UUID into default names. A repeated COPY would then add files instead of replacing its own.
	const bool replaces_files = copy.overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	const bool has_unique_names =
	    copy.filename_pattern.HasUUID() || (HasDefaultNames(copy.filename_pattern) && !replaces_files);
	// The files of a sorted COPY follow each other.
	const bool is_ordered = !copy.ParallelSink() || !copy.order_columns.empty();
	return writes_several_files && returns_counts && has_unique_names && !is_ordered && copy.function.serialize;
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
		if (new_directory.empty() || FileSystem::IsRemoteFile(file)) {
			continue;
		}
		for (auto directory = StringUtil::GetFilePath(file); directory.size() >= new_directory.size();
		     directory = StringUtil::GetFilePath(directory)) {
			directories.insert(directory);
		}
	}
	for (const auto &directory : directories) {
		ignore_errors([&]() { fs.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE}); });
	}
}

vector<LogicalType> DistributedCopy::ReportTypes() {
	return GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST);
}

DistributedCopy::DistributedCopy(PhysicalPlan &plan, const PhysicalCopyToFile &copy)
    : PhysicalOperator(plan, TYPE, copy.types, copy.estimated_cardinality), directory(copy.file_path),
      overwrite_mode(copy.overwrite_mode) {
}

InsertionOrderPreservingMap<string> DistributedCopy::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Directory"] = directory;
	return result;
}

unique_ptr<GlobalSinkState> DistributedCopy::GetGlobalSinkState(ClientContext &context) const {
	// The Workers start when the exchange below is opened, which comes after this.
	CoordinatorState::Get(context)->BeginCopy(context, directory, overwrite_mode);
	return make_uniq<DistributedCopyState>();
}

SinkResultType DistributedCopy::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &state = input.global_state.Cast<DistributedCopyState>();
	for (idx_t row = 0; row < chunk.size(); row++) {
		state.rows += chunk.GetValue(0, row).GetValue<int64_t>();
		const auto files = chunk.GetValue(1, row);
		const auto &paths = ListValue::GetChildren(files);
		state.files.insert(state.files.end(), paths.begin(), paths.end());
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType DistributedCopy::Finalize(Pipeline &, Event &, ClientContext &context,
                                           OperatorSinkFinalizeInput &input) const {
	auto &fs = FileSystem::GetFileSystem(context);
	for (const auto &file : input.global_state.Cast<DistributedCopyState>().files) {
		const auto path = file.GetValue<string>();
		if (!FileSystem::IsRemoteFile(path) && !fs.FileExists(path)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_NOT_FOUND",
			                    "a worker has written '" + path +
			                        "', which this node cannot see; local files must be on storage that all workers "
			                        "share");
		}
	}
	CoordinatorState::Get(context)->CommitCopy(context);
	return SinkFinalizeType::READY;
}

SourceResultType DistributedCopy::GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &) const {
	const auto &state = sink_state->Cast<DistributedCopyState>();
	chunk.data[0].Append(Value::BIGINT(state.rows));
	if (chunk.ColumnCount() > 1) {
		chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, state.files));
	}
	return SourceResultType::FINISHED;
}

} // namespace duckskein
} // namespace duckdb
