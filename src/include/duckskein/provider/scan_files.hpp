#pragma once

#include "duckdb/common/multi_file/sealed_file_list.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;
class PhysicalTableScan;
struct MultiFileBindData;

namespace duckskein {

// One file of a distributed scan, and what is needed to split the scan evenly.
struct ScanFile {
	OpenFileInfo file;
	// 0 if unknown; the file then counts as UNKNOWN_FILE_BYTES.
	uint64_t size_bytes = 0;
	// Cuts may lie between the row groups of a file that has more than one.
	idx_t row_group_count = 1;
};

static constexpr uint64_t UNKNOWN_FILE_BYTES = 1024ULL * 1024ULL;

// Lists the files of a scan in a form that every worker can open: the paths of local files become absolute. Returns
// false if the scan has to stay on the coordinator, because an input is not a regular file, or because the query can
// see that its paths are relative.
bool ResolveScanFiles(ClientContext &context, const PhysicalTableScan &scan, const MultiFileBindData &bind_data,
                      vector<ScanFile> &files);

// Splits a scan into `worker_count` contiguous parts of about the same number of bytes. Reading the parts one after the
// other gives the rows in the order of a local scan. Some parts are empty if there is not enough to split.
vector<shared_ptr<SealedFileList>> SplitScanFiles(const vector<ScanFile> &files, uint32_t worker_count);

// Fails with SNAPSHOT_INVALID if a local file on this worker is not the one that the coordinator planned with. Remote
// files need no check here: their entity tag travels with the plan, and the file system compares it when it reads.
void VerifyScanFiles(ClientContext &context, const MultiFileBindData &bind_data);

} // namespace duckskein
} // namespace duckdb
