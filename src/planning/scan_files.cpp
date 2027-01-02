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
#include "duckdb/common/types/hash.hpp"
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

// The part of its share by which a Worker may read more or less before a file is cut for an ordered scan.
constexpr double MAX_UNEVENNESS = 0.1;
// Maximum load above an equal share before bounded-load Rendezvous hashing spills a unit or slices row groups.
constexpr double MAX_BOUNDED_LOAD_SKEW = 0.15;
// Floating-point comparison slack for byte-budget checks.
constexpr double LOAD_EPSILON = 1e-9;
// Bounds for keeping partition-aligned file assignment balanced across Workers (relative to an equal share, and as a
// fraction of total bytes so small clusters never assign almost all data to one Worker).
constexpr double MAX_PARTITION_SKEW = 2.0;
constexpr double MAX_PARTITION_SHARE = 0.75;

uint64_t SplitMix64(uint64_t x) {
	x += 0x9e3779b97f4a7c15ULL;
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
	x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
	return x ^ (x >> 31);
}

// Hashes a file or row-group slice by stable identity (path and slice bounds), never by input list position.
// Whole files pass (0, 0), which cannot collide with any slice since slices satisfy rg_end > 0.
uint64_t HashScanUnit(const string &path, idx_t rg_start, idx_t rg_end) {
	uint64_t h = SplitMix64(Hash(path.data(), path.size()));
	h = SplitMix64(h ^ static_cast<uint64_t>(rg_start));
	return SplitMix64(h ^ (static_cast<uint64_t>(rg_end) * 0x9e3779b97f4a7c15ULL));
}

// Hashes each Worker endpoint string independently of vector order. Distinct endpoints keep occurrence 0 so
// permuting or shrinking `workers` never perturbs surviving Workers' hashes; duplicate endpoints still spread evenly.
vector<uint64_t> HashWorkers(const vector<string> &workers) {
	vector<uint64_t> hashes;
	hashes.reserve(workers.size());
	unordered_map<string, uint64_t> seen;
	seen.reserve(workers.size());
	for (const auto &endpoint : workers) {
		const uint64_t occurrence = seen[endpoint]++;
		uint64_t h = SplitMix64(Hash(endpoint.data(), endpoint.size()));
		if (occurrence > 0) {
			h = SplitMix64(h ^ (occurrence * 0x9e3779b97f4a7c15ULL));
		}
		hashes.push_back(h);
	}
	return hashes;
}

uint64_t RendezvousScore(uint64_t unit_hash, uint64_t worker_hash) {
	return SplitMix64(unit_hash ^ (worker_hash * 0x9e3779b97f4a7c15ULL));
}

struct ScanUnit {
	idx_t orig_file_idx;
	idx_t rg_start;
	// 0 marks an unsplit whole file; otherwise [rg_start, rg_end) is a slice of row groups.
	idx_t rg_end;
	double bytes;
	uint64_t hash;
};

struct BoundedLoadAssignment {
	vector<idx_t> unit_worker;
	vector<double> worker_loads;
	vector<idx_t> worker_unit_counts;
	vector<bool> overflowed_files;
	bool overflowed = false;
};

// Assigns `units` (in deterministic LPT order) to the highest-score Worker whose load stays within `capacity`.
// Overflowing units are placed on the least-loaded Worker (tie-broken by HRW score) and flagged for Pass 2 slicing.
BoundedLoadAssignment AssignBoundedLoad(const vector<ScanUnit> &units, idx_t file_count, const vector<string> &workers,
                                        const vector<uint64_t> &worker_hashes, double capacity) {
	const idx_t worker_count = workers.size();
	BoundedLoadAssignment result;
	result.unit_worker.resize(units.size(), 0);
	result.worker_loads.assign(worker_count, 0.0);
	result.worker_unit_counts.assign(worker_count, 0);
	result.overflowed_files.assign(file_count, false);

	const auto beats = [&](uint64_t score, idx_t w, uint64_t best_score, idx_t best_w) {
		return score > best_score || (score == best_score && workers[w] < workers[best_w]);
	};

	for (idx_t u = 0; u < units.size(); u++) {
		const auto &unit = units[u];
		idx_t chosen = DConstants::INVALID_INDEX;
		uint64_t best_score = 0;
		for (idx_t w = 0; w < worker_count; w++) {
			if (result.worker_loads[w] + unit.bytes <= capacity + LOAD_EPSILON) {
				const uint64_t score = RendezvousScore(unit.hash, worker_hashes[w]);
				if (chosen == DConstants::INVALID_INDEX || beats(score, w, best_score, chosen)) {
					chosen = w;
					best_score = score;
				}
			}
		}
		if (chosen == DConstants::INVALID_INDEX) {
			// Anchor ties to the exact minimum load so fallback selection is independent of Worker order.
			const double min_load = *std::min_element(result.worker_loads.begin(), result.worker_loads.end());
			for (idx_t w = 0; w < worker_count; w++) {
				if (result.worker_loads[w] <= min_load + LOAD_EPSILON) {
					const uint64_t score = RendezvousScore(unit.hash, worker_hashes[w]);
					if (chosen == DConstants::INVALID_INDEX || beats(score, w, best_score, chosen)) {
						chosen = w;
						best_score = score;
					}
				}
			}
			result.overflowed = true;
			result.overflowed_files[unit.orig_file_idx] = true;
		}
		result.unit_worker[u] = chosen;
		result.worker_loads[chosen] += unit.bytes;
		result.worker_unit_counts[chosen]++;
	}
	return result;
}

// Picks the largest power-of-2 row-group stride keeping each slice within MAX_BOUNDED_LOAD_SKEW * share (or one row
// group when a single row group already exceeds that threshold), guaranteeing slices pack within the bounded ceiling.
idx_t ChooseRowGroupStride(idx_t rg_count, double file_bytes, double share) {
	const double rg_bytes = file_bytes / static_cast<double>(rg_count);
	const double max_slice_bytes = MaxValue(rg_bytes, share * MAX_BOUNDED_LOAD_SKEW);
	idx_t stride = 1;
	while (stride <= (rg_count - 1) / 2 &&
	       static_cast<double>(stride * 2) * rg_bytes <= max_slice_bytes + LOAD_EPSILON) {
		stride *= 2;
	}
	return stride;
}

vector<ScanUnit> BuildScanUnits(const vector<ScanFile> &files, const vector<double> &file_bytes,
                                const vector<idx_t> &row_groups, double share) {
	vector<ScanUnit> units;
	units.reserve(files.size());
	for (idx_t i = 0; i < files.size(); i++) {
		const idx_t rgs = row_groups[i];
		if (rgs <= 1) {
			units.push_back(ScanUnit {i, 0, 0, file_bytes[i], HashScanUnit(files[i].file.path, 0, 0)});
			continue;
		}
		const idx_t stride = ChooseRowGroupStride(rgs, file_bytes[i], share);
		const double rg_bytes = file_bytes[i] / static_cast<double>(rgs);
		for (idx_t start = 0; start < rgs;) {
			const idx_t end = (rgs - start > stride) ? (start + stride) : rgs;
			const double slice_bytes = static_cast<double>(end - start) * rg_bytes;
			units.push_back(ScanUnit {i, start, end, slice_bytes, HashScanUnit(files[i].file.path, start, end)});
			start = end;
		}
	}
	// Deterministic LPT order (largest first, path tie-break) makes assignment invariant to input file list order.
	std::sort(units.begin(), units.end(), [&](const ScanUnit &a, const ScanUnit &b) {
		if (a.bytes != b.bytes) {
			return a.bytes > b.bytes;
		}
		if (files[a.orig_file_idx].file.path != files[b.orig_file_idx].file.path) {
			return files[a.orig_file_idx].file.path < files[b.orig_file_idx].file.path;
		}
		return a.rg_start < b.rg_start;
	});
	return units;
}

bool InspectRowGroups(const vector<ScanFile> &files, const vector<idx_t> &candidates,
                      const std::function<vector<idx_t>(const vector<OpenFileInfo> &)> &count_row_groups,
                      vector<idx_t> &row_groups) {
	vector<OpenFileInfo> cut_files;
	cut_files.reserve(candidates.size());
	for (const idx_t idx : candidates) {
		cut_files.push_back(files[idx].file);
	}
	const auto counts = count_row_groups(cut_files);
	D_ASSERT(counts.size() == candidates.size());
	bool any_splittable = false;
	for (idx_t i = 0; i < candidates.size(); i++) {
		const idx_t count = MaxValue<idx_t>(1, counts[i]);
		row_groups[candidates[i]] = count;
		if (count > 1) {
			any_splittable = true;
		}
	}
	return any_splittable;
}

bool HasSplittableOverflow(const BoundedLoadAssignment &assignment, double capacity) {
	for (idx_t w = 0; w < assignment.worker_loads.size(); w++) {
		if (assignment.worker_loads[w] > capacity + LOAD_EPSILON && assignment.worker_unit_counts[w] > 1) {
			return true;
		}
	}
	return false;
}

vector<shared_ptr<MultiFileList>>
SplitScanFilesOrdered(const vector<ScanFile> &files, idx_t worker_count,
                      const std::function<vector<idx_t>(const vector<OpenFileInfo> &)> &count_row_groups) {
	// Where each file starts, and where the last one ends
	vector<double> starts {0};
	for (const auto &file : files) {
		starts.push_back(starts.back() + static_cast<double>(MaxValue<uint64_t>(file.size_bytes, 1)));
	}
	const double share = starts.back() / static_cast<double>(worker_count);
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
		const double unit_bytes =
		    static_cast<double>(MaxValue<uint64_t>(files[i].size_bytes, 1)) / static_cast<double>(unit_count);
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
				parts[part].back().SetRowGroups(RowGroupRange {begin, end});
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

vector<shared_ptr<MultiFileList>>
SplitScanFilesUnordered(const vector<ScanFile> &files, const vector<string> &workers,
                        const std::function<vector<idx_t>(const vector<OpenFileInfo> &)> &count_row_groups) {
	const idx_t worker_count = workers.size();
	vector<double> file_bytes;
	file_bytes.reserve(files.size());
	double total_bytes = 0.0;
	for (const auto &file : files) {
		const double bytes = static_cast<double>(MaxValue<uint64_t>(file.size_bytes, 1));
		file_bytes.push_back(bytes);
		total_bytes += bytes;
	}
	const double share = total_bytes / static_cast<double>(worker_count);
	const double capacity = share * (1.0 + MAX_BOUNDED_LOAD_SKEW);
	const auto worker_hashes = HashWorkers(workers);

	// Pass 1: whole-file bounded-load Rendezvous assignment (zero file opens in the common case).
	vector<idx_t> row_groups(files.size(), 1);
	auto units = BuildScanUnits(files, file_bytes, row_groups, share);
	auto assignment = AssignBoundedLoad(units, files.size(), workers, worker_hashes, capacity);

	// Pass 2: slice row groups only for files needed to resolve capacity overflow.
	if (assignment.overflowed) {
		vector<idx_t> candidates;
		vector<bool> inspected(files.size(), false);
		for (idx_t i = 0; i < files.size(); i++) {
			if (file_bytes[i] > capacity + LOAD_EPSILON || assignment.overflowed_files[i]) {
				candidates.push_back(i);
				inspected[i] = true;
			}
		}
		if (InspectRowGroups(files, candidates, count_row_groups, row_groups)) {
			units = BuildScanUnits(files, file_bytes, row_groups, share);
			assignment = AssignBoundedLoad(units, files.size(), workers, worker_hashes, capacity);
		}
		if (HasSplittableOverflow(assignment, capacity)) {
			vector<idx_t> more_candidates;
			for (idx_t i = 0; i < files.size(); i++) {
				if (!inspected[i] && file_bytes[i] > share * MAX_BOUNDED_LOAD_SKEW) {
					more_candidates.push_back(i);
				}
			}
			if (!more_candidates.empty() && InspectRowGroups(files, more_candidates, count_row_groups, row_groups)) {
				units = BuildScanUnits(files, file_bytes, row_groups, share);
				assignment = AssignBoundedLoad(units, files.size(), workers, worker_hashes, capacity);
			}
		}
	}

	// Post-pass: group by Worker, restore input file order, and coalesce adjacent row-group slices.
	vector<vector<ScanUnit>> worker_units(worker_count);
	for (idx_t u = 0; u < units.size(); u++) {
		worker_units[assignment.unit_worker[u]].push_back(units[u]);
	}

	vector<shared_ptr<MultiFileList>> lists;
	lists.reserve(worker_count);
	for (idx_t w = 0; w < worker_count; w++) {
		auto &assigned = worker_units[w];
		std::sort(assigned.begin(), assigned.end(), [](const ScanUnit &a, const ScanUnit &b) {
			if (a.orig_file_idx != b.orig_file_idx) {
				return a.orig_file_idx < b.orig_file_idx;
			}
			return a.rg_start < b.rg_start;
		});
		vector<OpenFileInfo> part;
		part.reserve(assigned.size());
		for (idx_t i = 0; i < assigned.size();) {
			const idx_t file_idx = assigned[i].orig_file_idx;
			const idx_t start = assigned[i].rg_start;
			idx_t end = assigned[i].rg_end;
			i++;
			if (end > 0) {
				while (i < assigned.size() && assigned[i].orig_file_idx == file_idx && assigned[i].rg_start == end) {
					end = assigned[i].rg_end;
					i++;
				}
			}
			part.push_back(files[file_idx].file);
			if (end > 0 && !(start == 0 && end == row_groups[file_idx])) {
				part.back().SetRowGroups(RowGroupRange {start, end});
			} else {
				part.back().SetRowGroups(optional<RowGroupRange>());
			}
		}
		lists.push_back(make_shared_ptr<SimpleMultiFileList>(std::move(part)));
	}
	return lists;
}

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

string ResolveAbsoluteLocalPath(LocalFileSystem &local_fs, FileOpener &opener, const string &path) {
	// Preserve `..` segments verbatim rather than lexically collapsing `symlink/..` via MakePathAbsolute or
	// JoinPath, so Workers resolve symlinks in the kernel exactly like single-node DuckDB.
	auto expanded_path = local_fs.ExpandPath(path, &opener);
	if (local_fs.IsPathAbsolute(expanded_path)) {
		return expanded_path;
	}
	auto cwd = local_fs.GetWorkingDirectory();
	const auto sep = local_fs.PathSeparator(cwd);
	const char sep_char = sep.empty() ? '/' : sep[0];
	// On POSIX, backslash is a literal filename character, never a path separator.
	const auto is_sep = [sep_char](char c) {
		return c == '/' || (sep_char == '\\' && c == '\\');
	};
	string rel;
	rel.reserve(expanded_path.size());
	idx_t i = 0;
	while (i < expanded_path.size()) {
		while (i < expanded_path.size() && is_sep(expanded_path[i])) {
			i++;
		}
		if (i >= expanded_path.size()) {
			break;
		}
		idx_t next = i;
		while (next < expanded_path.size() && !is_sep(expanded_path[next])) {
			next++;
		}
		const idx_t len = next - i;
		if (!(len == 1 && expanded_path[i] == '.')) {
			if (!rel.empty()) {
				rel += sep_char;
			}
			rel.append(expanded_path, i, len);
		}
		i = next;
	}
	if (rel.empty()) {
		return cwd;
	}
	if (!cwd.empty() && !is_sep(cwd.back())) {
		cwd += sep_char;
	}
	return cwd + rel;
}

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
			auto absolute_path = ResolveAbsoluteLocalPath(local_fs, opener, file.path);
			// Stat the resolved path without blocking open() (e.g. FIFOs); reject non-regular files because only
			// seekable regular files on shared storage can be distributed across Workers.
			optional<FileMetadata> stats;
			try {
				stats = local_fs.GetStatsIfExists(OpenFileInfo(absolute_path), &opener);
			} catch (const IOException &) {
				return false;
			}
			if (!stats || stats->file_type != FileType::FILE_TYPE_REGULAR || stats->file_size < 0) {
				return false;
			}
			if (!has_size) {
				size_bytes = NumericCast<uint64_t>(stats->file_size);
				scan_file.size_bytes = MaxValue<uint64_t>(size_bytes, 1);
				auto info = scan_file.file.extended_info
				                ? make_shared_ptr<ExtendedOpenFileInfo>(*scan_file.file.extended_info)
				                : make_shared_ptr<ExtendedOpenFileInfo>();
				info->options["file_size"] = Value::UBIGINT(size_bytes);
				info->options["last_modified"] = Value::TIMESTAMP(stats->last_modification_time);
				scan_file.file.extended_info = std::move(info);
			}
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
		scan_file.file.SetFileIndex(files.size());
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
SplitScanFiles(const vector<ScanFile> &files, const vector<string> &workers, bool ordered,
               const std::function<vector<idx_t>(const vector<OpenFileInfo> &)> &count_row_groups) {
	const idx_t worker_count = workers.size();
	if (worker_count == 0) {
		return {};
	}
	if (files.empty()) {
		vector<shared_ptr<MultiFileList>> empty_lists;
		empty_lists.reserve(worker_count);
		for (idx_t w = 0; w < worker_count; w++) {
			empty_lists.push_back(make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {}));
		}
		return empty_lists;
	}
	if (worker_count == 1) {
		vector<OpenFileInfo> all;
		all.reserve(files.size());
		for (const auto &file : files) {
			all.push_back(file.file);
		}
		return {make_shared_ptr<SimpleMultiFileList>(std::move(all))};
	}
	if (ordered) {
		return SplitScanFilesOrdered(files, worker_count, count_row_groups);
	}
	return SplitScanFilesUnordered(files, workers, count_row_groups);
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
		if (!IsLocalPath(file.path)) {
			continue;
		}
		auto stats = fs.GetStatsIfExists(file);
		if (!stats || stats->file_type != FileType::FILE_TYPE_REGULAR || stats->file_size < 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_NOT_FOUND",
			                    "the worker has no file '" + file.path +
			                        "'; local files must be on storage that all workers share");
		}
		if (!file.extended_info) {
			continue;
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
		if (planned_size != static_cast<idx_t>(stats->file_size) || planned_time != stats->last_modification_time) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "FILE_CHANGED",
			                    "the file '" + file.path +
			                        "' on the worker differs in size or modification time from the one that the "
			                        "coordinator planned with");
		}
	}
}

} // namespace duckskein
} // namespace duckdb
