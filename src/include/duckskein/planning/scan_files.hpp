#pragma once

#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/column_binding.hpp"

#include <functional>

namespace duckdb {

class ClientContext;
class FileOpener;
class LocalFileSystem;
class LogicalGet;
class PhysicalTableScan;
struct MultiFileBindData;

namespace duckskein {

// Resolves a local path to an absolute path while preserving `..` segments verbatim (never lexically collapsing
// `symlink/..`), stripping only redundant `.` segments and extra separators in relative suffixes.
string ResolveAbsoluteLocalPath(LocalFileSystem &local_fs, FileOpener &opener, const string &path);

struct ScanFile {
	OpenFileInfo file;
	// A guess if the file system does not tell it, and never 0
	uint64_t size_bytes;
};

// A Hive partition column on a multi-file scan where every file has a single constant value.
struct HivePartitionColumn {
	idx_t output_column;
	string key;
	LogicalType type;
};

static constexpr uint64_t UNKNOWN_FILE_BYTES = 1024ULL * 1024ULL;

// Lists the files of a scan in a form that every worker can open: the paths of local files become absolute. Returns
// false if the scan has to stay on the coordinator, because an input is not a regular file, or because the query can
// see that its paths are relative.
bool ResolveScanFiles(ClientContext &context, const PhysicalTableScan &scan, const MultiFileBindData &bind_data,
                      vector<ScanFile> &files);

// Improves the number of rows that DuckDB expects from a scan of several files. DuckDB takes all files to have as many
// rows as the one that it has opened, which can be far off. This also takes their sizes into account, while preserving
// catalog- or user-supplied cardinalities when present.
void EstimateRowsByFileSize(ClientContext &context, const LogicalGet &scan);

// Reads the number of row groups of each file from its metadata, of several files at once. It is 1 if the format has no
// row groups to split by.
vector<idx_t> CountRowGroups(ClientContext &context, const PhysicalTableScan &scan, const vector<OpenFileInfo> &files);

// Splits a scan into `workers.size()` parts of about the same number of bytes. If `ordered`, reading the parts one
// after the other gives the rows in the order of a local scan. Otherwise, files are assigned to Workers by bounded-load
// Rendezvous (HRW) hashing keyed on each file's path and each Worker's endpoint so that cache locality survives file
// subsetting, appends, and cluster membership changes while keeping every Worker's byte share bounded.
// Some parts are empty if there is not enough to split. Cuts lie between files, or between the row groups of files
// that would otherwise make the parts too uneven. Only those files are passed to `count_row_groups`, which has to open
// them.
vector<shared_ptr<MultiFileList>>
SplitScanFiles(const vector<ScanFile> &files, const vector<string> &workers, bool ordered,
               const std::function<vector<idx_t>(const vector<OpenFileInfo> &)> &count_row_groups);

// Returns the output columns of `scan` whose value is a single Hive partition constant per file.
vector<HivePartitionColumn> FindHivePartitionColumns(ClientContext &context, const PhysicalTableScan &scan,
                                                     const MultiFileBindData &bind_data);

// Assigns whole files of a Hive-partitioned scan to Workers using the same hash as ExchangeSink on `columns`,
// accumulating bytes per Worker into `worker_bytes` (must already have size `worker_count`). Returns false if any file
// lacks a partition key or its value cannot be converted to the column's type.
bool SplitScanFilesByPartition(ClientContext &context, const MultiFileBindData &bind_data,
                               const vector<ScanFile> &files, const vector<HivePartitionColumn> &columns,
                               uint32_t worker_count, vector<shared_ptr<MultiFileList>> &split,
                               vector<uint64_t> &worker_bytes);

// Whether a partition-aligned byte assignment keeps work balanced across at least two Workers.
bool IsPartitionSplitBalanced(const vector<uint64_t> &worker_bytes);

// Returns balanced Hive partition key sets of a logical file scan as column bindings, for join-order search.
vector<vector<ColumnBinding>> FindBalancedLogicalPartitions(ClientContext &context, const LogicalGet &scan,
                                                            uint32_t worker_count);

// Fails with SNAPSHOT_INVALID if a local file on this worker is not the one that the coordinator planned with. Remote
// files need no check here: their entity tag travels with the plan, and the file system compares it when it reads.
void VerifyScanFiles(ClientContext &context, const MultiFileBindData &bind_data);

} // namespace duckskein
} // namespace duckdb
