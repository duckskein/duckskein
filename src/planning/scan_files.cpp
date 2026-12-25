#include "duckskein/planning/scan_files.hpp"

#include "duckskein/common/error.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <cmath>

namespace duckdb {
namespace duckskein {

namespace {

// The part of its share by which a Worker may read more or less before a file is cut for it.
constexpr double MAX_UNEVENNESS = 0.1;
// Bounds for keeping partition-aligned file assignment balanced across Workers (relative to an equal share, and as a
// fraction of total bytes so small clusters never assign almost all data to one Worker).
constexpr double MAX_PARTITION_SKEW = 2.0;
constexpr double MAX_PARTITION_SHARE = 0.75;

bool IsLocalPath(const string &path) {
	return !FileSystem::IsRemoteFile(path) && Path::FromString(path).IsLocal();
}

bool ReadsVirtualColumn(const PhysicalTableScan &scan, column_t virtual_column) {
	return std::any_of(scan.column_ids.begin(), scan.column_ids.end(), [&](const ColumnIndex &column) {
		return column.HasPrimaryIndex() && column.GetPrimaryIndex() == virtual_column;
	});
}

class CountRowGroupsTask : public BaseExecutorTask {
public:
	CountRowGroupsTask(TaskExecutor &executor, ClientContext &context_p, const PhysicalTableScan &scan_p,
	                   const OpenFileInfo &file_p, idx_t &count_p)
	    : BaseExecutorTask(executor), context(context_p), scan(scan_p), file(file_p), count(count_p) {
	}

	void ExecuteTask() override {
		// The function of the scan describes the files of a scan only if all their metadata is cached. The function
		// that it wraps describes any one file.
		auto &bind_data = scan.bind_data->Cast<MultiFileBindData>();
		auto &options = bind_data.bind_data->Cast<TableFunctionMultiFileData>().options;
		const auto reader = bind_data.interface->CreateReader(context, file, options, bind_data.file_options);
		auto *file_reader = dynamic_cast<TableFunctionFileReader *>(reader.get());
		if (!file_reader || !file_reader->GetFunction().get_partition_stats) {
			count = 1;
			return;
		}
		const BoundTableFunction function(file_reader->GetFunction());
		GetPartitionStatsInput input(function, file_reader->bind_data.get());
		count = MaxValue<idx_t>(1, function.get_partition_stats(context, input).size());
	}
	string TaskType() const override {
		return "CountRowGroupsTask";
	}

private:
	ClientContext &context;
	const PhysicalTableScan &scan;
	const OpenFileInfo &file;
	idx_t &count;
};

bool TryMakeHivePartitionColumn(ClientContext &context, const BoundTableFunction &function,
                                const MultiFileBindData &bind_data, const ColumnIndex &col_index, idx_t out_col,
                                const LogicalType &out_type, HivePartitionColumn &out) {
	if (!col_index.HasPrimaryIndex() || col_index.HasChildren()) {
		return false;
	}
	const column_t base_col = col_index.GetPrimaryIndex();
	const auto &hive = bind_data.reader_bind.hive_partitioning_indexes;
	const auto hp = std::find_if(hive.begin(), hive.end(),
	                             [base_col](const HivePartitioningIndex &e) { return e.index == base_col; });
	if (hp == hive.end()) {
		return false;
	}
	const vector<column_t> partition_ids {base_col};
	TableFunctionPartitionInput input(&bind_data, partition_ids);
	if (function.get_partition_info(context, input) != TablePartitionInfo::SINGLE_VALUE_PARTITIONS ||
	    bind_data.file_options.GetHiveLogicalType(hp->value) != out_type) {
		return false;
	}
	out = {out_col, hp->value, out_type};
	return true;
}

} // namespace

bool ResolveScanFiles(ClientContext &context, const PhysicalTableScan &scan, const MultiFileBindData &bind_data,
                      vector<ScanFile> &files) {
	const bool reads_file_name =
	    bind_data.file_options.filename || ReadsVirtualColumn(scan, MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
	auto &opener = *ClientData::Get(context).file_opener;
	LocalFileSystem local_fs;
	for (auto &file : bind_data.file_list->GetAllFiles()) {
		uint64_t size_bytes = UNKNOWN_FILE_BYTES;
		const bool has_size = file.extended_info && file.extended_info->TryGetOption("file_size", size_bytes);
		ScanFile scan_file {file, MaxValue<uint64_t>(size_bytes, 1)};
		if (IsLocalPath(file.path)) {
			// DuckDB lists the size of every regular file, but not of a pipe, which only one process can read.
			if (!has_size) {
				return false;
			}
			auto absolute_path = local_fs.MakePathAbsolute(file.path, &opener);
			if (absolute_path != file.path) {
				if (reads_file_name) {
					return false;
				}
				// The directories above a relative path must not add or change partition values.
				if (bind_data.file_options.hive_partitioning &&
				    HivePartitioning::Parse(absolute_path) != HivePartitioning::Parse(file.path)) {
					return false;
				}
				scan_file.file.path = std::move(absolute_path);
			}
		}
		// Each Worker only knows its part of the list.
		scan_file.file.file_index = files.size();
		files.push_back(std::move(scan_file));
	}
	return true;
}

void EstimateRowsByFileSize(ClientContext &context, const LogicalGet &scan) {
	auto &bind_data = scan.bind_data->Cast<MultiFileBindData>();
	auto *tf_data = dynamic_cast<TableFunctionMultiFileData *>(bind_data.bind_data.get());
	if (!tf_data || !bind_data.file_list) {
		return;
	}
	// Never overwrite catalog-provided or explicitly supplied row counts.
	if (bind_data.file_list->GetCardinality(context)) {
		return;
	}
	const auto explicit_entry = tf_data->options.named_parameters.find(Identifier("explicit_cardinality"));
	if (explicit_entry != tf_data->options.named_parameters.end() && !explicit_entry->second.IsNull() &&
	    explicit_entry->second.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>() > 0) {
		return;
	}
	const auto reader = dynamic_cast<const TableFunctionFileReader *>(bind_data.initial_reader.get());
	if (!reader || !reader->GetCardinality().IsValid()) {
		return;
	}
	const auto files = bind_data.file_list->GetAllFiles();
	if (files.size() <= 1) {
		return;
	}
	uint64_t opened_bytes = 0;
	double bytes = 0;
	for (const auto &file : files) {
		uint64_t file_bytes = 0;
		if (!file.extended_info || !file.extended_info->TryGetOption("file_size", file_bytes)) {
			return;
		}
		bytes += static_cast<double>(file_bytes);
		if (file.path == reader->GetFileName()) {
			opened_bytes = file_bytes;
		}
	}
	if (opened_bytes == 0) {
		return;
	}
	const auto opened_rows = static_cast<double>(reader->GetCardinality().GetIndex());
	double row_bytes = 0;
	if (opened_rows > 0) {
		row_bytes = static_cast<double>(opened_bytes) / opened_rows;
	} else {
		// An empty file says nothing about the others.
		for (const auto &type : bind_data.types) {
			row_bytes += EstimateValueBytes(type);
		}
	}
	const double rows_per_file = row_bytes > 0 ? (bytes / row_bytes / static_cast<double>(files.size())) : -1.0;
	if (rows_per_file <= 0 || !std::isfinite(rows_per_file)) {
		return;
	}
	const double rounded = std::round(rows_per_file);
	// 2^64 is exact in IEEE 754 double; any value >= 2^64 would overflow idx_t (UB on cast).
	constexpr double IDX_UPPER_BOUND = 18446744073709551616.0;
	tf_data->cardinality =
	    rounded >= IDX_UPPER_BOUND ? NumericLimits<idx_t>::Maximum() : MaxValue<idx_t>(1, static_cast<idx_t>(rounded));
}

vector<idx_t> CountRowGroups(ClientContext &context, const PhysicalTableScan &scan, const vector<OpenFileInfo> &files) {
	vector<idx_t> counts(files.size(), 1);
	if (!scan.function.get_partition_stats) {
		return counts;
	}
	const auto &bind_data = scan.bind_data->Cast<MultiFileBindData>();
	if (!dynamic_cast<TableFunctionMultiFileData *>(bind_data.bind_data.get()) || !bind_data.interface) {
		return counts;
	}
	TaskExecutor executor(context);
	for (idx_t i = 0; i < files.size(); i++) {
		executor.ScheduleTask(make_uniq<CountRowGroupsTask>(executor, context, scan, files[i], counts[i]));
	}
	executor.WorkOnTasks();
	return counts;
}

vector<shared_ptr<MultiFileList>>
SplitScanFiles(vector<ScanFile> files, uint32_t worker_count, bool ordered,
               const std::function<vector<idx_t>(const vector<OpenFileInfo> &)> &count_row_groups) {
	if (!ordered) {
		// Neighbors in this list are `worker_count` files apart, and then it is split like any other.
		vector<ScanFile> in_turns;
		for (idx_t first = 0; first < worker_count; first++) {
			for (idx_t i = first; i < files.size(); i += worker_count) {
				in_turns.push_back(std::move(files[i]));
			}
		}
		files = std::move(in_turns);
	}
	// Where each file starts, and where the last one ends
	vector<double> starts {0};
	for (const auto &file : files) {
		starts.push_back(starts.back() + static_cast<double>(file.size_bytes));
	}
	const double share = starts.back() / worker_count;
	// Whether the end of a share lies in the file, and so far from both ends of the file that a cut there matters
	const auto needs_cut = [&](idx_t file) {
		const double tolerance = MAX_UNEVENNESS * share;
		return std::floor((starts[file] + tolerance) / share) < std::floor((starts[file + 1] - tolerance) / share);
	};
	vector<idx_t> cut;
	vector<OpenFileInfo> cut_files;
	for (idx_t i = 0; i < files.size(); i++) {
		if (needs_cut(i)) {
			cut.push_back(i);
			cut_files.push_back(files[i].file);
		}
	}
	// A row group, or a file that is not cut
	vector<idx_t> unit_counts(files.size(), 1);
	if (!cut.empty()) {
		const auto row_group_counts = count_row_groups(cut_files);
		for (idx_t i = 0; i < cut.size(); i++) {
			unit_counts[cut[i]] = row_group_counts[i];
		}
	}

	vector<vector<OpenFileInfo>> parts(worker_count);
	for (idx_t i = 0; i < files.size(); i++) {
		const auto unit_count = unit_counts[i];
		const double unit_bytes = static_cast<double>(files[i].size_bytes) / static_cast<double>(unit_count);
		// A unit goes to the part that holds its middle.
		const auto part_of = [&](idx_t unit) {
			const double middle = starts[i] + (static_cast<double>(unit) + 0.5) * unit_bytes;
			return MinValue<idx_t>(static_cast<idx_t>(middle / share), worker_count - 1);
		};
		for (idx_t begin = 0; begin < unit_count;) {
			const idx_t part = part_of(begin);
			idx_t end = begin + 1;
			while (end < unit_count && part_of(end) == part) {
				end++;
			}
			parts[part].push_back(files[i].file);
			if (end - begin < unit_count) {
				parts[part].back().row_groups = RowGroupRange {begin, end};
			}
			begin = end;
		}
	}

	vector<shared_ptr<MultiFileList>> lists;
	lists.reserve(worker_count);
	for (auto &part : parts) {
		lists.push_back(make_shared_ptr<SimpleMultiFileList>(std::move(part)));
	}
	return lists;
}

vector<HivePartitionColumn> FindHivePartitionColumns(ClientContext &context, const PhysicalTableScan &scan,
                                                     const MultiFileBindData &bind_data) {
	vector<HivePartitionColumn> result;
	if (!scan.function.get_partition_info || bind_data.reader_bind.hive_partitioning_indexes.empty()) {
		return result;
	}
	for (idx_t out_col = 0; out_col < scan.types.size(); out_col++) {
		const idx_t col_pos = scan.projection_ids.empty() ? out_col : scan.projection_ids[out_col];
		D_ASSERT(col_pos < scan.column_ids.size());
		HivePartitionColumn col;
		if (TryMakeHivePartitionColumn(context, scan.function, bind_data, scan.column_ids[col_pos], out_col,
		                               scan.types[out_col], col)) {
			result.push_back(std::move(col));
		}
	}
	return result;
}

bool SplitScanFilesByPartition(ClientContext &context, const MultiFileBindData &bind_data,
                               const vector<ScanFile> &files, const vector<HivePartitionColumn> &columns,
                               uint32_t worker_count, vector<shared_ptr<MultiFileList>> &split,
                               vector<uint64_t> &worker_bytes) {
	D_ASSERT(!columns.empty() && worker_count > 0 && worker_bytes.size() == worker_count);
	vector<vector<Value>> column_values(columns.size());
	for (auto &vals : column_values) {
		vals.reserve(files.size());
	}
	for (const auto &file : files) {
		const auto parsed = HivePartitioning::Parse(file.file.path);
		for (idx_t c = 0; c < columns.size(); c++) {
			const auto entry = parsed.find(columns[c].key);
			if (entry == parsed.end()) {
				return false;
			}
			auto value = bind_data.file_options.GetHivePartitionValue(entry->second, columns[c].key, context);
			if (value.type() != columns[c].type) {
				return false;
			}
			column_values[c].push_back(std::move(value));
		}
	}

	vector<LogicalType> types;
	vector<bool> widened;
	types.reserve(columns.size());
	widened.reserve(columns.size());
	for (const auto &col : columns) {
		types.push_back(col.type);
		widened.push_back(NeedsWidenedHash(col.type));
	}

	auto &allocator = BufferAllocator::Get(context);
	DataChunk chunk;
	chunk.Initialize(allocator, types);
	DataChunk widened_chunk;
	widened_chunk.Initialize(allocator, {LogicalType::BIGINT});
	Vector hashes(LogicalType::HASH);

	vector<vector<OpenFileInfo>> parts(worker_count);
	for (idx_t offset = 0; offset < files.size(); offset += STANDARD_VECTOR_SIZE) {
		const idx_t batch_size = MinValue<idx_t>(STANDARD_VECTOR_SIZE, files.size() - offset);
		chunk.Reset();
		for (idx_t c = 0; c < columns.size(); c++) {
			for (idx_t row = 0; row < batch_size; row++) {
				chunk.data[c].SetValue(row, column_values[c][offset + row]);
			}
		}
		chunk.SetChildCardinality(batch_size);

		for (idx_t c = 0; c < columns.size(); c++) {
			if (widened[c]) {
				widened_chunk.Reset();
				VectorOperations::DefaultCast(chunk.data[c], widened_chunk.data[0], batch_size);
			}
			const auto &keys = widened[c] ? widened_chunk.data[0] : chunk.data[c];
			if (c == 0) {
				VectorOperations::Hash(keys, hashes, batch_size);
			} else {
				VectorOperations::CombineHash(hashes, keys, batch_size);
			}
		}
		UnifiedVectorFormat format;
		hashes.ToUnifiedFormat(format);
		const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(format);
		for (idx_t row = 0; row < batch_size; row++) {
			const idx_t worker = SelectPartitionConsumer(hash_data[format.sel->get_index(row)], worker_count);
			parts[worker].push_back(files[offset + row].file);
			worker_bytes[worker] += files[offset + row].size_bytes;
		}
	}

	split.clear();
	split.reserve(worker_count);
	for (auto &part : parts) {
		split.push_back(make_shared_ptr<SimpleMultiFileList>(std::move(part)));
	}
	return true;
}

bool IsPartitionSplitBalanced(const vector<uint64_t> &worker_bytes) {
	idx_t active_workers = 0;
	double total_bytes = 0;
	double max_bytes = 0;
	for (const auto bytes : worker_bytes) {
		if (bytes > 0) {
			active_workers++;
			total_bytes += static_cast<double>(bytes);
			max_bytes = MaxValue(max_bytes, static_cast<double>(bytes));
		}
	}
	if (active_workers < 2 || total_bytes <= 0) {
		return false;
	}
	const double share = total_bytes / static_cast<double>(worker_bytes.size());
	const double limit = MinValue(MAX_PARTITION_SKEW * share, MAX_PARTITION_SHARE * total_bytes);
	return max_bytes <= limit + 1e-9;
}

vector<vector<ColumnBinding>> FindBalancedLogicalPartitions(ClientContext &context, const LogicalGet &scan,
                                                            uint32_t worker_count) {
	vector<vector<ColumnBinding>> result;
	if (worker_count < 2 || !scan.function.get_partition_info ||
	    !TableFunctionMultiFileWrapper::CanSerializeBindData(scan.bind_data.get())) {
		return result;
	}
	const auto &bind_data = scan.bind_data->Cast<MultiFileBindData>();
	const auto &hive = bind_data.reader_bind.hive_partitioning_indexes;
	if (hive.empty()) {
		return result;
	}
	vector<ScanFile> files;
	for (const auto &file : bind_data.file_list->GetAllFiles()) {
		uint64_t size_bytes = UNKNOWN_FILE_BYTES;
		if (file.extended_info) {
			file.extended_info->TryGetOption("file_size", size_bytes);
		}
		files.push_back({file, MaxValue<uint64_t>(size_bytes, 1)});
	}
	if (files.size() < 2) {
		return result;
	}

	vector<pair<ColumnBinding, HivePartitionColumn>> candidates;
	const auto &column_ids = scan.GetColumnIds();
	for (idx_t i = 0; i < column_ids.size(); i++) {
		HivePartitionColumn col;
		if (TryMakeHivePartitionColumn(context, scan.function, bind_data, column_ids[i], i,
		                               scan.GetColumnType(column_ids[i]), col)) {
			candidates.push_back({ColumnBinding(scan.table_index, ProjectionIndex(i)), std::move(col)});
		}
	}

	const auto test_set = [&](const vector<pair<ColumnBinding, HivePartitionColumn>> &subset) {
		vector<HivePartitionColumn> cols;
		vector<ColumnBinding> bindings;
		for (const auto &entry : subset) {
			bindings.push_back(entry.first);
			cols.push_back(entry.second);
		}
		vector<shared_ptr<MultiFileList>> split;
		vector<uint64_t> worker_bytes(worker_count, 0);
		if (SplitScanFilesByPartition(context, bind_data, files, cols, worker_count, split, worker_bytes) &&
		    IsPartitionSplitBalanced(worker_bytes)) {
			result.push_back(std::move(bindings));
		}
	};
	for (const auto &candidate : candidates) {
		test_set({candidate});
	}
	if (candidates.size() > 1) {
		test_set(candidates);
	}
	return result;
}

void VerifyScanFiles(ClientContext &context, const MultiFileBindData &bind_data) {
	auto &fs = FileSystem::GetFileSystem(context);
	for (auto &file : bind_data.file_list->GetAllFiles()) {
		if (!file.extended_info || !IsLocalPath(file.path)) {
			continue;
		}
		auto handle = fs.OpenFile(file.path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
		if (!handle) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_NOT_FOUND",
			                    "the worker has no file '" + file.path +
			                        "'; local files must be on storage that all workers share");
		}
		// The user can state the size of a file, right or wrong, and can turn its validation off. Only the file system
		// adds both the size and the modification time.
		idx_t planned_size = 0;
		timestamp_t planned_time;
		if (!file.extended_info->TryGetOption("last_modified", planned_time) ||
		    !file.extended_info->TryGetOption("file_size", planned_size)) {
			continue;
		}
		bool validate = true;
		if (file.extended_info->TryGetOption("validate_external_file_cache", validate) && !validate) {
			continue;
		}
		if (planned_size != static_cast<idx_t>(fs.GetFileSize(*handle)) ||
		    planned_time != fs.GetLastModifiedTime(*handle)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_CHANGED",
			                    "the file '" + file.path +
			                        "' on the worker differs in size or modification time from the one that the "
			                        "coordinator planned with");
		}
	}
}

} // namespace duckskein
} // namespace duckdb
