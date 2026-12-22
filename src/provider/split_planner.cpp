#include "duckskein/provider/split_planner.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"

#include <algorithm>
#include <limits>

namespace duckdb {
namespace duckskein {

namespace {

uint64_t AddSaturatingU64(uint64_t a, uint64_t b) {
	if (b > std::numeric_limits<uint64_t>::max() - a) {
		return std::numeric_limits<uint64_t>::max();
	}
	return a + b;
}

bool IsValidRowGroupCount(uint64_t row_group_count) {
	return row_group_count != DConstants::INVALID_INDEX && row_group_count <= MAX_SPLIT_ROW_GROUPS_PER_FILE;
}

void ValidateRowGroupCountsOrThrow(const vector<FileSplitSpec> &files) {
	for (const auto &spec : files) {
		if (!IsValidRowGroupCount(spec.row_group_count)) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ROW_GROUP_COUNT",
			    StringUtil::Format("file '%s' has invalid row_group_count (%llu); maximum allowed is %llu", spec.path,
			                       spec.row_group_count, MAX_SPLIT_ROW_GROUPS_PER_FILE));
		}
	}
}

// Overflow-free 128-bit prefix-sum cut computation: cut_k = smallest i >= cut_{k-1} with prefix[i] >= floor(k * total /
// W).
vector<idx_t> ComputeBalancedCuts(const vector<uint64_t> &weights, uint32_t worker_count) {
	const idx_t n = weights.size();
	vector<__uint128_t> prefix(n + 1, 0);
	for (idx_t i = 0; i < n; i++) {
		prefix[i + 1] = prefix[i] + static_cast<__uint128_t>(weights[i]);
	}
	const __uint128_t total_weight = prefix[n];
	const __uint128_t w_count = static_cast<__uint128_t>(worker_count);
	const __uint128_t quotient = total_weight / w_count;
	const __uint128_t remainder = total_weight % w_count;

	vector<idx_t> cuts(worker_count + 1, 0ULL);
	cuts[0] = 0;
	cuts[worker_count] = n;
	idx_t cursor = 0;
	for (uint32_t w = 1; w < worker_count; w++) {
		const __uint128_t w128 = static_cast<__uint128_t>(w);
		const __uint128_t target = w128 * quotient + (w128 * remainder) / w_count;
		while (cursor < n && prefix[cursor] < target) {
			cursor++;
		}
		cuts[w] = cursor;
	}
	return cuts;
}

void ValidateFileSpecs(const vector<FileSplitSpec> &files) {
	unordered_set<string> seen_paths;
	seen_paths.reserve(files.size());
	for (const auto &spec : files) {
		if (spec.path.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_SPLIT_PATH",
			                    "file split path must be non-empty");
		}
		if (!seen_paths.insert(spec.path).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_SPLIT_PATH",
			                    "duplicate file split path '" + spec.path + "'");
		}
		if (spec.has_key_range && spec.min_key > spec.max_key) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_KEY_RANGE",
			                    StringUtil::Format("file '%s' has min_key (%lld) > max_key (%lld)", spec.path,
			                                       spec.min_key, spec.max_key));
		}
		if (!IsValidRowGroupCount(spec.row_group_count)) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ROW_GROUP_COUNT",
			    StringUtil::Format("file '%s' has invalid row_group_count (%llu); maximum allowed is %llu", spec.path,
			                       spec.row_group_count, MAX_SPLIT_ROW_GROUPS_PER_FILE));
		}
	}
}

bool ValidateInternallyDisjointClustered(const vector<FileSplitSpec> &files) {
	if (files.empty()) {
		return false;
	}
	unordered_set<string> seen_paths;
	seen_paths.reserve(files.size());
	vector<const FileSplitSpec *> sorted;
	sorted.reserve(files.size());

	for (const auto &spec : files) {
		if (spec.path.empty() || !spec.has_key_range || spec.min_key > spec.max_key ||
		    !IsValidRowGroupCount(spec.row_group_count)) {
			return false;
		}
		if (!seen_paths.insert(spec.path).second) {
			return false;
		}
		sorted.push_back(&spec);
	}

	std::sort(sorted.begin(), sorted.end(), [](const FileSplitSpec *a, const FileSplitSpec *b) {
		if (a->min_key != b->min_key) {
			return a->min_key < b->min_key;
		}
		if (a->max_key != b->max_key) {
			return a->max_key < b->max_key;
		}
		return a->path < b->path;
	});

	for (idx_t i = 1; i < sorted.size(); i++) {
		if (sorted[i - 1]->max_key >= sorted[i]->min_key) {
			return false;
		}
	}
	return true;
}

SealedFileEntry MakeWholeOrRangeEntry(const FileSplitSpec &spec) {
	if (spec.row_group_count > 1) {
		return SealedFileEntry(spec.path, 0, spec.row_group_count);
	}
	return SealedFileEntry(spec.path);
}

struct AtomicSplitUnit {
	idx_t file_index = 0;
	bool has_row_group = false;
	idx_t row_group_index = 0;
	uint64_t actual_bytes = 0;
	uint64_t balance_weight = 0;
};

struct TaggedClusteredFile {
	const FileSplitSpec *spec = nullptr;
	bool is_left = false;
};

struct ClusteredCoSplitGroup {
	int64_t min_key = 0;
	int64_t max_key = 0;
	vector<const FileSplitSpec *> left_files;
	vector<const FileSplitSpec *> right_files;
	uint64_t total_weight = 0;
};

} // namespace

vector<WorkerSplitAssignment> SplitPlanner::AssignOrderPreserving(const vector<FileSplitSpec> &files,
                                                                  uint32_t worker_count) {
	if (worker_count == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WORKER_COUNT",
		                    "worker_count must be strictly positive (> 0)");
	}
	ValidateFileSpecs(files);

	vector<WorkerSplitAssignment> assignments(worker_count);
	for (uint32_t w = 0; w < worker_count; w++) {
		assignments[w].worker_position = w;
	}
	if (files.empty()) {
		return assignments;
	}

	// For large manifests (> 1024 files), freeze a byte-ordered file list and emit O(W) FilenameRangeSlice descriptors.
	if (files.size() > COMPACT_FILENAME_RANGE_THRESHOLD) {
		vector<const FileSplitSpec *> sorted_files;
		sorted_files.reserve(files.size());
		for (const auto &spec : files) {
			sorted_files.push_back(&spec);
		}
		std::sort(sorted_files.begin(), sorted_files.end(),
		          [](const FileSplitSpec *a, const FileSplitSpec *b) { return a->path < b->path; });

		vector<uint64_t> weights;
		weights.reserve(sorted_files.size());
		for (const auto *spec : sorted_files) {
			weights.push_back(spec->file_size_bytes > 0 ? spec->file_size_bytes : FALLBACK_FILE_WEIGHT_BYTES);
		}
		const auto cuts = ComputeBalancedCuts(weights, worker_count);

		for (uint32_t w = 0; w < worker_count; w++) {
			auto &assignment = assignments[w];
			assignment.uses_compact_filename_ranges = true;
			const idx_t start = cuts[w];
			const idx_t end = cuts[w + 1];
			if (start >= end) {
				continue;
			}
			assignment.entries.reserve(end - start);
			uint64_t total_bytes = 0;
			for (idx_t i = start; i < end; i++) {
				const auto &spec = *sorted_files[i];
				assignment.entries.push_back(MakeWholeOrRangeEntry(spec));
				total_bytes = AddSaturatingU64(total_bytes, spec.file_size_bytes);
			}
			assignment.estimated_bytes = total_bytes;
			FilenameRangeSlice slice;
			slice.start_path_inclusive = sorted_files[start]->path;
			slice.end_path_inclusive = sorted_files[end - 1]->path;
			slice.file_count = static_cast<uint64_t>(end - start);
			slice.total_bytes = total_bytes;
			assignment.compact_ranges.push_back(std::move(slice));
		}
		return assignments;
	}

	// Expand multi-row-group files into atomic ordered units so cuts can balance bytes inside large files.
	vector<AtomicSplitUnit> units;
	for (idx_t i = 0; i < files.size(); i++) {
		const auto &spec = files[i];
		const uint64_t file_weight = spec.file_size_bytes > 0 ? spec.file_size_bytes : FALLBACK_FILE_WEIGHT_BYTES;
		if (spec.row_group_count > 1) {
			const uint64_t rg_count = spec.row_group_count;
			const uint64_t base_bytes = spec.file_size_bytes / rg_count;
			const uint64_t rem_bytes = spec.file_size_bytes % rg_count;
			const uint64_t base_weight = file_weight / rg_count;
			const uint64_t rem_weight = file_weight % rg_count;
			for (uint64_t rg = 0; rg < rg_count; rg++) {
				AtomicSplitUnit unit;
				unit.file_index = i;
				unit.has_row_group = true;
				unit.row_group_index = rg;
				unit.actual_bytes = base_bytes + (rg < rem_bytes ? 1ULL : 0ULL);
				unit.balance_weight = std::max<uint64_t>(1ULL, base_weight + (rg < rem_weight ? 1ULL : 0ULL));
				units.push_back(unit);
			}
		} else {
			AtomicSplitUnit unit;
			unit.file_index = i;
			unit.has_row_group = false;
			unit.actual_bytes = spec.file_size_bytes;
			unit.balance_weight = file_weight;
			units.push_back(unit);
		}
	}

	vector<uint64_t> weights;
	weights.reserve(units.size());
	for (const auto &unit : units) {
		weights.push_back(unit.balance_weight);
	}
	const auto cuts = ComputeBalancedCuts(weights, worker_count);

	for (uint32_t w = 0; w < worker_count; w++) {
		auto &assignment = assignments[w];
		const idx_t start = cuts[w];
		const idx_t end = cuts[w + 1];
		idx_t i = start;
		while (i < end) {
			const auto &unit = units[i];
			const auto &spec = files[unit.file_index];
			if (!unit.has_row_group) {
				assignment.entries.emplace_back(spec.path);
				assignment.estimated_bytes = AddSaturatingU64(assignment.estimated_bytes, unit.actual_bytes);
				i++;
				continue;
			}

			// Coalesce contiguous row groups of the same file into one half-open [rg_start, rg_end) SealedFileEntry.
			const idx_t rg_start = unit.row_group_index;
			idx_t rg_end = rg_start + 1;
			uint64_t slice_bytes = unit.actual_bytes;
			i++;
			while (i < end && units[i].has_row_group && units[i].file_index == unit.file_index &&
			       units[i].row_group_index == rg_end) {
				rg_end++;
				slice_bytes = AddSaturatingU64(slice_bytes, units[i].actual_bytes);
				i++;
			}
			assignment.entries.emplace_back(spec.path, rg_start, rg_end);
			assignment.estimated_bytes = AddSaturatingU64(assignment.estimated_bytes, slice_bytes);
		}
	}

	return assignments;
}

bool SplitPlanner::CanCoSplitClustered(const vector<FileSplitSpec> &left, const vector<FileSplitSpec> &right) {
	return ValidateInternallyDisjointClustered(left) && ValidateInternallyDisjointClustered(right);
}

pair<vector<WorkerSplitAssignment>, vector<WorkerSplitAssignment>>
SplitPlanner::AssignClusteredCoSplits(const vector<FileSplitSpec> &left, const vector<FileSplitSpec> &right,
                                      uint32_t worker_count) {
	if (worker_count == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WORKER_COUNT",
		                    "worker_count must be strictly positive (> 0)");
	}
	ValidateRowGroupCountsOrThrow(left);
	ValidateRowGroupCountsOrThrow(right);
	if (!CanCoSplitClustered(left, right)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CANNOT_COSPLIT_CLUSTERED",
		                    "clustered co-splitting requires non-empty, internally disjoint key-range file lists");
	}

	vector<TaggedClusteredFile> tagged;
	tagged.reserve(left.size() + right.size());
	for (const auto &spec : left) {
		tagged.push_back({&spec, true});
	}
	for (const auto &spec : right) {
		tagged.push_back({&spec, false});
	}
	std::sort(tagged.begin(), tagged.end(), [](const TaggedClusteredFile &a, const TaggedClusteredFile &b) {
		if (a.spec->min_key != b.spec->min_key) {
			return a.spec->min_key < b.spec->min_key;
		}
		if (a.spec->max_key != b.spec->max_key) {
			return a.spec->max_key < b.spec->max_key;
		}
		if (a.is_left != b.is_left) {
			return a.is_left;
		}
		return a.spec->path < b.spec->path;
	});

	// Sweep-line merge overlapping cross-side intervals into indivisible key-disjoint co-split groups so every
	// matching join key from left and right is guaranteed to reside on the exact same worker position.
	vector<ClusteredCoSplitGroup> groups;
	for (const auto &item : tagged) {
		const uint64_t weight =
		    item.spec->file_size_bytes > 0 ? item.spec->file_size_bytes : FALLBACK_FILE_WEIGHT_BYTES;
		if (groups.empty() || item.spec->min_key > groups.back().max_key) {
			ClusteredCoSplitGroup group;
			group.min_key = item.spec->min_key;
			group.max_key = item.spec->max_key;
			group.total_weight = weight;
			if (item.is_left) {
				group.left_files.push_back(item.spec);
			} else {
				group.right_files.push_back(item.spec);
			}
			groups.push_back(std::move(group));
		} else {
			auto &group = groups.back();
			group.max_key = std::max(group.max_key, item.spec->max_key);
			group.total_weight = AddSaturatingU64(group.total_weight, weight);
			if (item.is_left) {
				group.left_files.push_back(item.spec);
			} else {
				group.right_files.push_back(item.spec);
			}
		}
	}

	vector<uint64_t> group_weights;
	group_weights.reserve(groups.size());
	for (const auto &group : groups) {
		group_weights.push_back(group.total_weight);
	}
	const auto cuts = ComputeBalancedCuts(group_weights, worker_count);

	vector<WorkerSplitAssignment> left_assignments(worker_count);
	vector<WorkerSplitAssignment> right_assignments(worker_count);
	for (uint32_t w = 0; w < worker_count; w++) {
		left_assignments[w].worker_position = w;
		left_assignments[w].source_partition_aligned = true;
		right_assignments[w].worker_position = w;
		right_assignments[w].source_partition_aligned = true;

		for (idx_t g = cuts[w]; g < cuts[w + 1]; g++) {
			for (const auto *spec : groups[g].left_files) {
				left_assignments[w].entries.push_back(MakeWholeOrRangeEntry(*spec));
				left_assignments[w].estimated_bytes =
				    AddSaturatingU64(left_assignments[w].estimated_bytes, spec->file_size_bytes);
			}
			for (const auto *spec : groups[g].right_files) {
				right_assignments[w].entries.push_back(MakeWholeOrRangeEntry(*spec));
				right_assignments[w].estimated_bytes =
				    AddSaturatingU64(right_assignments[w].estimated_bytes, spec->file_size_bytes);
			}
		}
	}

	return {std::move(left_assignments), std::move(right_assignments)};
}

shared_ptr<SealedFileList> SplitPlanner::ToSealedFileList(const WorkerSplitAssignment &assignment) {
	return make_shared_ptr<SealedFileList>(assignment.entries);
}

} // namespace duckskein
} // namespace duckdb
