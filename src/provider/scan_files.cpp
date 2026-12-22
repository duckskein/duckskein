#include "duckskein/provider/scan_files.hpp"

#include "duckskein/error.hpp"

#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/client_data.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

namespace {

bool IsLocalPath(const string &path) {
	return !FileSystem::IsRemoteFile(path) && Path::FromString(path).IsLocal();
}

bool ReadsFileName(const PhysicalTableScan &scan, const MultiFileBindData &bind_data) {
	return bind_data.file_options.filename ||
	       std::any_of(scan.column_ids.begin(), scan.column_ids.end(), [](const ColumnIndex &column) {
		       return column.HasPrimaryIndex() &&
		              column.GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILENAME;
	       });
}

} // namespace

bool ResolveScanFiles(ClientContext &context, const PhysicalTableScan &scan, const MultiFileBindData &bind_data,
                      vector<ScanFile> &files) {
	const bool reads_file_name = ReadsFileName(scan, bind_data);
	auto &opener = *ClientData::Get(context).file_opener;
	LocalFileSystem local_fs;
	for (auto &file : bind_data.file_list->GetAllFiles()) {
		ScanFile scan_file;
		scan_file.file = file;
		const bool has_size = file.extended_info && file.extended_info->TryGetOption("file_size", scan_file.size_bytes);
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
		files.push_back(std::move(scan_file));
	}
	return true;
}

vector<shared_ptr<SealedFileList>> SplitScanFiles(const vector<ScanFile> &files, uint32_t worker_count) {
	const auto weight = [](const ScanFile &file) {
		return static_cast<double>(file.size_bytes > 0 ? file.size_bytes : UNKNOWN_FILE_BYTES);
	};
	double total = 0;
	for (auto &file : files) {
		total += weight(file);
	}

	vector<vector<SealedFileEntry>> parts(worker_count);
	double file_start = 0;
	for (auto &file : files) {
		const idx_t unit_count = MaxValue<idx_t>(1, file.row_group_count);
		const double unit_weight = weight(file) / static_cast<double>(unit_count);
		// A row group, or a file that has only one, goes to the part that holds its middle.
		const auto part_of = [&](idx_t unit) {
			const double middle = file_start + (static_cast<double>(unit) + 0.5) * unit_weight;
			return MinValue<idx_t>(static_cast<idx_t>(middle / total * worker_count), worker_count - 1);
		};
		for (idx_t begin = 0; begin < unit_count;) {
			const idx_t part = part_of(begin);
			idx_t end = begin + 1;
			while (end < unit_count && part_of(end) == part) {
				end++;
			}
			if (begin == 0 && end == unit_count) {
				parts[part].emplace_back(file.file);
			} else {
				parts[part].emplace_back(file.file, begin, end);
			}
			begin = end;
		}
		file_start += weight(file);
	}

	vector<shared_ptr<SealedFileList>> lists;
	lists.reserve(worker_count);
	for (auto &part : parts) {
		lists.push_back(make_shared_ptr<SealedFileList>(std::move(part)));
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
