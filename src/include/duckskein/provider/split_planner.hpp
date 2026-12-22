#pragma once

#include "duckskein/error.hpp"

#include "duckdb/common/multi_file/sealed_file_list.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
namespace duckskein {

// File-count threshold above which SplitPlanner emits O(W) byte-ordered FilenameRangeSlice descriptors (design doc 10
// section 6.3).
static constexpr idx_t FILENAME_RANGE_THRESHOLD = 1024ULL;
// Upper bound on per-file row groups accepted during deterministic split enumeration (prevents OOM & INVALID_INDEX).
static constexpr uint64_t MAX_SPLIT_ROW_GROUPS_PER_FILE = 1000000ULL;

// Immutable snapshot binding frozen on the Coordinator for a distributed scan (design doc 10 section 5).
struct ReadViewToken {
	string source_id;
	string snapshot_id;
	string schema_fingerprint;
	uint64_t expires_at_ms = 0;
};

// Metadata for one data file entering deterministic split enumeration.
struct FileSplitSpec {
	string path;
	uint64_t file_size_bytes = 0;
	uint64_t row_group_count = 0;
	bool has_key_range = false;
	int64_t min_key = 0;
	int64_t max_key = 0;
};

// Compact byte-ordered filename range covering a contiguous slice of a sorted sealed manifest.
struct FilenameRangeSlice {
	string start_path_inclusive;
	string end_path_inclusive;
	uint64_t file_count = 0;
	uint64_t total_bytes = 0;
};

// Static, sealed split assignment owned exclusively by one cohort worker position (no work stealing).
struct WorkerSplitAssignment {
	uint32_t worker_position = 0;
	vector<SealedFileEntry> entries;
	vector<FilenameRangeSlice> compact_ranges;
	uint64_t estimated_bytes = 0;
	bool uses_compact_filename_ranges = false;
	bool source_partition_aligned = false;
};

// Deterministic split planner producing order-preserving, compact-range, and clustered co-split assignments
// compatible with Core Seam #11 (SealedFileList).
class SplitPlanner {
public:
	static constexpr idx_t COMPACT_FILENAME_RANGE_THRESHOLD = FILENAME_RANGE_THRESHOLD;
	// Fallback weight used for balancing when a file reports unknown/zero size (design doc 10 section 6.1).
	static constexpr uint64_t FALLBACK_FILE_WEIGHT_BYTES = 1024ULL * 1024ULL;

	// Splits files (and multi-row-group files when <= 1024 files) into contiguous byte-balanced slices in manifest
	// order. When files.size() > 1024, sorts into a byte-ordered manifest and emits compact O(W) FilenameRangeSlice
	// descriptors.
	static vector<WorkerSplitAssignment> AssignOrderPreserving(const vector<FileSplitSpec> &files,
	                                                           uint32_t worker_count);

	// Returns true iff both file sets are non-empty, carry valid key ranges, and are internally non-overlapping.
	static bool CanCoSplitClustered(const vector<FileSplitSpec> &left, const vector<FileSplitSpec> &right);

	// Partitions clustered key-range space into disjoint intervals so matching (left, right) ranges land on the same
	// worker.
	static pair<vector<WorkerSplitAssignment>, vector<WorkerSplitAssignment>>
	AssignClusteredCoSplits(const vector<FileSplitSpec> &left, const vector<FileSplitSpec> &right,
	                        uint32_t worker_count);

	// Materializes a WorkerSplitAssignment into a Core Seam #11 SealedFileList (validating all entries).
	static shared_ptr<SealedFileList> ToSealedFileList(const WorkerSplitAssignment &assignment);
};

} // namespace duckskein
} // namespace duckdb
