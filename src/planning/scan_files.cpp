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
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <algorithm>
#include <cmath>

namespace duckdb {
namespace duckskein {

namespace {

// The part of its share by which a Worker may read more or less before a file is cut for it.
constexpr double MAX_UNEVENNESS = 0.1;

bool IsLocalPath(const string &path) {
	return !FileSystem::IsRemoteFile(path) && Path::FromString(path).IsLocal();
}

bool ReadsVirtualColumn(const PhysicalTableScan &scan, column_t virtual_column) {
	return std::any_of(scan.column_ids.begin(), scan.column_ids.end(), [&](const ColumnIndex &column) {
		return column.HasPrimaryIndex() && column.GetPrimaryIndex() == virtual_column;
	});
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

void EstimateRowsByFileSize(const LogicalGet &scan) {
	auto &bind_data = scan.bind_data->Cast<MultiFileBindData>();
	const auto reader = dynamic_cast<const TableFunctionFileReader *>(bind_data.initial_reader.get());
	if (!reader || !reader->GetCardinality().IsValid()) {
		return;
	}
	const auto files = bind_data.file_list->GetAllFiles();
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
	const auto rows_per_file = bytes / row_bytes / static_cast<double>(files.size());
	bind_data.bind_data->Cast<TableFunctionMultiFileData>().cardinality = static_cast<idx_t>(std::round(rows_per_file));
}

idx_t CountRowGroups(ClientContext &context, const PhysicalTableScan &scan, const OpenFileInfo &file) {
	if (!scan.function.get_partition_stats) {
		return 1;
	}
	// The function of the scan describes the files of a scan only if all their metadata is cached. The function that
	// it wraps describes any one file.
	auto &bind_data = scan.bind_data->Cast<MultiFileBindData>();
	auto &options = bind_data.bind_data->Cast<TableFunctionMultiFileData>().options;
	auto reader = bind_data.interface->CreateReader(context, file, options, bind_data.file_options);
	auto &file_reader = reader->Cast<TableFunctionFileReader>();
	const BoundTableFunction function(file_reader.GetFunction());
	GetPartitionStatsInput input(function, file_reader.bind_data.get());
	return MaxValue<idx_t>(1, function.get_partition_stats(context, input).size());
}

vector<shared_ptr<MultiFileList>> SplitScanFiles(const vector<ScanFile> &files, uint32_t worker_count,
                                                 const std::function<idx_t(const OpenFileInfo &)> &count_row_groups) {
	double total = 0;
	for (auto &file : files) {
		total += static_cast<double>(file.size_bytes);
	}

	const double share = total / worker_count;
	// Whether the end of a share lies in the file, and so far from both ends of the file that a cut there matters
	const auto needs_cut = [&](double begin, double end) {
		const double tolerance = MAX_UNEVENNESS * share;
		return std::floor((begin + tolerance) / share) < std::floor((end - tolerance) / share);
	};

	vector<vector<OpenFileInfo>> parts(worker_count);
	double file_start = 0;
	for (auto &file : files) {
		const double file_end = file_start + static_cast<double>(file.size_bytes);
		const idx_t unit_count = needs_cut(file_start, file_end) ? count_row_groups(file.file) : 1;
		const double unit_bytes = (file_end - file_start) / static_cast<double>(unit_count);
		// A row group, or a file that has only one, goes to the part that holds its middle.
		const auto part_of = [&](idx_t unit) {
			const double middle = file_start + (static_cast<double>(unit) + 0.5) * unit_bytes;
			return MinValue<idx_t>(static_cast<idx_t>(middle / share), worker_count - 1);
		};
		for (idx_t begin = 0; begin < unit_count;) {
			const idx_t part = part_of(begin);
			idx_t end = begin + 1;
			while (end < unit_count && part_of(end) == part) {
				end++;
			}
			parts[part].push_back(file.file);
			if (end - begin < unit_count) {
				parts[part].back().row_groups = RowGroupRange {begin, end};
			}
			begin = end;
		}
		file_start = file_end;
	}

	vector<shared_ptr<MultiFileList>> lists;
	lists.reserve(worker_count);
	for (auto &part : parts) {
		lists.push_back(make_shared_ptr<SimpleMultiFileList>(std::move(part)));
	}
	return lists;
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
