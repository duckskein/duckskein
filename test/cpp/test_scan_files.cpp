#include "catch.hpp"
#include "test_cluster.hpp"

#include "duckskein/planning/scan_files.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <map>
#include <numeric>
#include <random>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// A database whose working directory is a new directory, `<temp>/year=2020`, with one file, `data/region=EU/f.parquet`.
class ScanFixture {
public:
	ScanFixture() : previous_dir(std::filesystem::current_path()), db(nullptr), con(db) {
		const auto unique = std::chrono::steady_clock::now().time_since_epoch().count();
		root = std::filesystem::canonical(std::filesystem::temp_directory_path()) /
		       ("duckskein_scan_files_" + std::to_string(unique));
		std::filesystem::create_directories(root / "year=2020" / "data" / "region=EU");
		std::filesystem::current_path(root / "year=2020");
		auto result = con.Query("COPY (SELECT i, i % 3 AS j FROM range(100) t(i)) TO 'data/region=EU/f.parquet'");
		REQUIRE_FALSE(result->HasError());
	}
	~ScanFixture() {
		std::error_code ignored;
		std::filesystem::current_path(previous_dir, ignored);
		std::filesystem::remove_all(root, ignored);
	}

	string AbsolutePath() const {
		return (root / "year=2020" / "data" / "region=EU" / "f.parquet").string();
	}

	// Plans `sql` and calls `check` with its only table scan.
	template <class FN>
	void WithScan(const string &sql, FN &&check) {
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery(sql);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto plan = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
			reference<PhysicalOperator> op = plan->Root();
			while (op.get().type != PhysicalOperatorType::TABLE_SCAN) {
				REQUIRE(op.get().children.size() == 1);
				op = op.get().children[0];
			}
			auto &scan = op.get().Cast<PhysicalTableScan>();
			check(scan, scan.bind_data->Cast<MultiFileBindData>());
		});
	}

	std::filesystem::path previous_dir;
	std::filesystem::path root;
	DuckDB db;
	Connection con;
};

} // namespace

TEST_CASE("Local files of a scan are resolved to absolute paths (DSK-SOURCE-003)", "[duckskein][provider]") {
	ScanFixture fixture;
	const auto resolve = [&](const string &sql, vector<ScanFile> &files) {
		bool resolved = false;
		fixture.WithScan(sql, [&](PhysicalTableScan &scan, MultiFileBindData &bind_data) {
			resolved = ResolveScanFiles(*fixture.con.context, scan, bind_data, files);
		});
		return resolved;
	};
	const string no_hive = ", hive_partitioning = false)";

	SECTION("Relative paths and globs become absolute and keep the identity of the file") {
		for (const string path : {"data/region=EU/f.parquet", "./data/region=EU/f.parquet", "data/**/*.parquet"}) {
			INFO(path);
			vector<ScanFile> files;
			REQUIRE(resolve("SELECT sum(i) FROM read_parquet('" + path + "'" + no_hive, files));
			REQUIRE(files.size() == 1);
			REQUIRE(files[0].file.path == fixture.AbsolutePath());
			REQUIRE(files[0].size_bytes == std::filesystem::file_size(fixture.AbsolutePath()));
			REQUIRE(files[0].file.extended_info->options.count("last_modified") == 1);
		}
#ifndef _WIN32
		// On POSIX, a literal backslash in a filename is part of the name, not a directory separator.
		REQUIRE_FALSE(fixture.con.Query("COPY (SELECT i FROM range(10) t(i)) TO 'data/a\\b.parquet'")->HasError());
		vector<ScanFile> backslash_files;
		REQUIRE(resolve("SELECT sum(i) FROM read_parquet('data/a\\b.parquet'" + no_hive, backslash_files));
		REQUIRE(backslash_files.size() == 1);
		REQUIRE(backslash_files[0].file.path == (fixture.root / "year=2020" / "data" / "a\\b.parquet").string());
#endif
	}
	SECTION("A query that sees the relative path stays local, but not one with an absolute path") {
		vector<ScanFile> files;
		REQUIRE_FALSE(resolve("SELECT filename, i FROM read_parquet('data/region=EU/f.parquet'" + no_hive, files));
		REQUIRE_FALSE(
		    resolve("SELECT * FROM read_parquet('data/region=EU/f.parquet', filename = true" + no_hive, files));
		REQUIRE(resolve("SELECT filename, i FROM read_parquet('" + fixture.AbsolutePath() + "'" + no_hive, files));
	}
	SECTION("Partition values must not come from the directories above a relative path") {
		vector<ScanFile> files;
		REQUIRE_FALSE(
		    resolve("SELECT region, i FROM read_parquet('data/**/*.parquet', hive_partitioning = true)", files));
		REQUIRE(resolve("SELECT region, year, i FROM read_parquet('" + fixture.AbsolutePath() +
		                    "', hive_partitioning = true)",
		                files));
	}
	SECTION("A local input without a size is not a regular file") {
		fixture.WithScan("SELECT sum(i) FROM 'data/region=EU/f.parquet'", [&](PhysicalTableScan &scan,
		                                                                      MultiFileBindData &bind_data) {
			vector<ScanFile> files;
			bind_data.file_list =
			    make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo("/dev/stdin")});
			REQUIRE_FALSE(ResolveScanFiles(*fixture.con.context, scan, bind_data, files));
		});
	}
	SECTION("Remote paths stay as they are") {
		fixture.WithScan("SELECT sum(i) FROM 'data/region=EU/f.parquet'", [&](PhysicalTableScan &scan,
		                                                                      MultiFileBindData &bind_data) {
			vector<ScanFile> files;
			bind_data.file_list =
			    make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo("s3://bucket/a.parquet")});
			REQUIRE(ResolveScanFiles(*fixture.con.context, scan, bind_data, files));
			REQUIRE(files[0].file.path == "s3://bucket/a.parquet");
			REQUIRE(files[0].size_bytes == UNKNOWN_FILE_BYTES);
			// the reader compares the entity tag of a remote file
			VerifyScanFiles(*fixture.con.context, bind_data);
		});
	}
}

TEST_CASE("A worker refuses a file that is not the planned one (DSK-SOURCE-003)", "[duckskein][provider]") {
	ScanFixture fixture;
	fixture.WithScan("SELECT sum(i) FROM 'data/region=EU/f.parquet'", [&](PhysicalTableScan &,
	                                                                      MultiFileBindData &data) {
		auto &context = *fixture.con.context;
		const auto path = fixture.AbsolutePath();
		VerifyScanFiles(context, data);

		const auto time = std::filesystem::last_write_time(path);
		std::filesystem::last_write_time(path, time - std::chrono::hours(1));
		REQUIRE_THROWS_WITH(VerifyScanFiles(context, data),
		                    Catch::Matchers::Contains("SNAPSHOT_INVALID") && Catch::Matchers::Contains("FILE_CHANGED"));

		std::filesystem::resize_file(path, std::filesystem::file_size(path) - 1);
		std::filesystem::last_write_time(path, time);
		REQUIRE_THROWS_WITH(VerifyScanFiles(context, data), Catch::Matchers::Contains("FILE_CHANGED"));

		std::filesystem::remove(path);
		REQUIRE_THROWS_WITH(VerifyScanFiles(context, data), Catch::Matchers::Contains("FILE_NOT_FOUND"));
	});
}

TEST_CASE("What the user stated about a file is not checked (DSK-SOURCE-003)", "[duckskein][provider]") {
	ScanFixture fixture;
	for (const string options : {"'file_size': 7", "'file_size': 7, 'last_modified': '2024-01-01'::TIMESTAMP, "
	                                               "'validate_external_file_cache': false"}) {
		fixture.WithScan("SELECT sum(i) FROM read_parquet([{'filename': 'data/region=EU/f.parquet', " + options + "}])",
		                 [&](PhysicalTableScan &, MultiFileBindData &data) {
			                 auto file = data.file_list->GetFirstFile();
			                 idx_t size = 0;
			                 REQUIRE(file.extended_info->TryGetOption("file_size", size));
			                 REQUIRE(size == 7);
			                 VerifyScanFiles(*fixture.con.context, data);
		                 });
	}
}

TEST_CASE("Scans are split into parts of about equal size (DSK-SOURCE-006, DSK-SOURCE-016, DSK-SOURCE-021)",
          "[duckskein][provider]") {
	const auto file = [](const string &path, uint64_t size_bytes) {
		return ScanFile {OpenFileInfo(path), size_bytes};
	};
	// The files whose metadata was read. A file without an entry in `row_groups` has one row group.
	vector<string> opened;
	unordered_map<string, idx_t> row_groups;
	const auto make_workers = [](uint32_t count) {
		vector<string> workers;
		workers.reserve(count);
		for (uint32_t i = 0; i < count; i++) {
			workers.push_back("127.0.0.1:" + std::to_string(40000 + i));
		}
		return workers;
	};
	const auto split = [&](const vector<ScanFile> &files, uint32_t worker_count, bool ordered = true) {
		return SplitScanFiles(files, make_workers(worker_count), ordered, [&](const vector<OpenFileInfo> &cut_files) {
			vector<idx_t> counts;
			for (const auto &info : cut_files) {
				opened.push_back(info.path);
				const auto entry = row_groups.find(info.path);
				counts.push_back(entry == row_groups.end() ? 1 : entry->second);
			}
			return counts;
		});
	};
	// One line per part: "path" for a whole file, "path[begin,end)" for a range of row groups.
	const auto describe = [](const vector<shared_ptr<MultiFileList>> &lists) {
		vector<string> parts;
		for (auto &list : lists) {
			vector<string> entries;
			for (auto &entry : list->GetAllFiles()) {
				entries.push_back(entry.path);
				const auto rg = entry.GetRowGroups();
				if (rg) {
					entries.back() += StringUtil::Format("[%llu,%llu)", rg->start, rg->end);
				}
			}
			parts.push_back(StringUtil::Join(entries, " "));
		}
		return parts;
	};

	SECTION("Files of equal size, in the order of the list") {
		REQUIRE(describe(split({file("z", 5), file("a", 5), file("m", 5), file("b", 5)}, 2)) ==
		        vector<string> {"z a", "m b"});
	}
	SECTION("The sizes decide, not the number of files") {
		REQUIRE(describe(split({file("a", 60), file("b", 10), file("c", 10), file("d", 40)}, 2)) ==
		        vector<string> {"a", "b c d"});
	}
	SECTION("Cuts between row groups") {
		row_groups["big"] = 12;
		REQUIRE(describe(split({file("big", 1200)}, 4)) ==
		        vector<string> {"big[0,3)", "big[3,6)", "big[6,9)", "big[9,12)"});
		row_groups["big"] = 3;
		REQUIRE(describe(split({file("a", 100), file("big", 300)}, 2)) == vector<string> {"a big[0,1)", "big[1,3)"});
		REQUIRE(opened == vector<string> {"big", "big"});
	}
	SECTION("A file is opened only if a cut in it makes the parts more even") {
		row_groups = {{"a", 10}, {"b", 10}, {"c", 10}, {"d", 10}};
		// The cuts already lie between the files, or almost.
		REQUIRE(describe(split({file("a", 50), file("b", 50), file("c", 50), file("d", 50)}, 2)) ==
		        vector<string> {"a b", "c d"});
		REQUIRE(describe(split({file("a", 52), file("b", 52), file("c", 48), file("d", 48)}, 2)) ==
		        vector<string> {"a b", "c d"});
		REQUIRE(opened.empty());
		// Three shares of four files end in the second and in the third file.
		REQUIRE(describe(split({file("a", 30), file("b", 30), file("c", 30), file("d", 30)}, 3)) ==
		        vector<string> {"a b[0,3)", "b[3,10) c[0,7)", "c[7,10) d"});
		REQUIRE(opened == vector<string> {"b", "c"});
	}
	SECTION("Without an order, files spread across workers with bounded byte balance") {
		vector<ScanFile> files;
		for (idx_t i = 0; i < 12; i++) {
			files.push_back(file("f_" + std::to_string(i) + ".parquet", 100));
		}
		const auto parts = split(files, 3, /*ordered=*/false);
		REQUIRE(parts.size() == 3);
		REQUIRE(opened.empty());
		std::set<string> seen;
		for (const auto &part : parts) {
			const auto entries = part->GetAllFiles();
			REQUIRE(entries.size() >= 3);
			REQUIRE(entries.size() <= 4);
			for (const auto &entry : entries) {
				REQUIRE_FALSE(entry.GetRowGroups().has_value());
				REQUIRE(seen.insert(entry.path).second);
			}
		}
		REQUIRE(seen.size() == 12);
	}
	SECTION("Fewer files than workers and boundary worker counts") {
		auto parts = describe(split({file("a", 10), file("b", 10)}, 5));
		REQUIRE(parts.size() == 5);
		REQUIRE(StringUtil::Join(parts, "") == "ab");
		opened.clear();
		REQUIRE(describe(split({}, 2)) == vector<string> {"", ""});
		REQUIRE(describe(split({}, 2, /*ordered=*/false)) == vector<string> {"", ""});
		REQUIRE(split({file("a", 10)}, 0, /*ordered=*/true).empty());
		REQUIRE(split({file("a", 10)}, 0, /*ordered=*/false).empty());
		REQUIRE(describe(split({file("a", 10), file("b", 20)}, 1, /*ordered=*/true)) == vector<string> {"a b"});
		REQUIRE(describe(split({file("a", 10), file("b", 20)}, 1, /*ordered=*/false)) == vector<string> {"a b"});
		REQUIRE(opened.empty());
	}
	SECTION("Thousands of files keep their order, and no part exceeds its share by more than one file") {
		constexpr idx_t FILE_COUNT = 5000;
		constexpr uint32_t WORKERS = 7;
		vector<ScanFile> files;
		uint64_t total = 0;
		uint64_t largest = 0;
		for (idx_t i = 0; i < FILE_COUNT; i++) {
			const uint64_t size = 1000 + (i * 7919) % 5000;
			files.push_back(file("part" + std::to_string(FILE_COUNT - i), size));
			total += size;
			largest = MaxValue(largest, size);
		}
		idx_t next = 0;
		for (auto &list : split(files, WORKERS)) {
			uint64_t part_bytes = 0;
			for (auto &entry : list->GetAllFiles()) {
				REQUIRE(entry.path == files[next].file.path);
				part_bytes += files[next].size_bytes;
				next++;
			}
			REQUIRE(part_bytes <= total / WORKERS + largest);
		}
		REQUIRE(next == FILE_COUNT);
	}
}

namespace {

idx_t EstimateRowsPerFile(ScanFixture &fixture, const string &files) {
	const auto plan = fixture.con.ExtractPlan("FROM read_parquet(" + files + ")");
	idx_t rows = 0;
	fixture.con.context->RunFunctionInTransaction([&]() {
		reference<LogicalOperator> op = *plan;
		while (op.get().type != LogicalOperatorType::LOGICAL_GET) {
			op = *op.get().children[0];
		}
		auto &get = op.get().Cast<LogicalGet>();
		EstimateRowsByFileSize(*fixture.con.context, get);
		const auto &scan = get.bind_data->Cast<MultiFileBindData>();
		rows = scan.bind_data->Cast<TableFunctionMultiFileData>().cardinality.GetIndex();
	});
	return rows;
}

} // namespace

TEST_CASE("The rows of files with the same size are estimated exactly (DSK-OPT-004)", "[duckskein][provider]") {
	ScanFixture fixture;
	for (idx_t rows = 1; rows <= 50; rows++) {
		const auto write = [&](const string &name) {
			const auto sql =
			    StringUtil::Format("COPY (SELECT 'key_' || range AS k FROM range(%d)) TO '%s'", rows, name);
			REQUIRE_FALSE(fixture.con.Query(sql)->HasError());
		};
		write("a.parquet");
		write("b.parquet");
		for (const string files : {"'a.parquet'", "['a.parquet', 'b.parquet']"}) {
			INFO(rows << " rows in each of " << files);
			REQUIRE(EstimateRowsPerFile(fixture, files) == rows);
		}
	}
}

TEST_CASE("An empty first file does not make a scan look empty (DSK-OPT-004)", "[duckskein][provider]") {
	ScanFixture fixture;
	for (const string rows : {"0", "1000000"}) {
		REQUIRE_FALSE(fixture.con
		                  .Query("COPY (SELECT hash(range) AS k, 'v' || range AS v FROM range(" + rows + ")) TO '" +
		                         rows + ".parquet' (COMPRESSION uncompressed)")
		                  ->HasError());
	}
	// DuckDB has only opened the first file. The estimate for one of two files is half of the rows.
	const auto estimate = EstimateRowsPerFile(fixture, "['0.parquet', '1000000.parquet']");
	REQUIRE(estimate > 500000 / 4);
	REQUIRE(estimate < 500000 * 4);
	// A single empty Parquet file must preserve its exact cardinality of 0 rather than estimating from footer bytes.
	REQUIRE(EstimateRowsPerFile(fixture, "'0.parquet'") == 0);
}

TEST_CASE(
    "Multi-file size estimate handles wide first file and small other files without rounding to zero (DSK-OPT-004)",
    "[duckskein][provider]") {
	ScanFixture fixture;
	// File 0 has 1 very wide row (~100KB); files 1 and 2 are small (1 narrow row each, ~600B).
	// Previously `bytes / row_bytes / 3` (~0.34) rounded down to 0.
	REQUIRE_FALSE(
	    fixture.con.Query("COPY (SELECT repeat('x', 100000) AS s) TO 'wide0.parquet' (COMPRESSION uncompressed)")
	        ->HasError());
	REQUIRE_FALSE(
	    fixture.con.Query("COPY (SELECT 'a' AS s) TO 'small1.parquet' (COMPRESSION uncompressed)")->HasError());
	REQUIRE_FALSE(
	    fixture.con.Query("COPY (SELECT 'b' AS s) TO 'small2.parquet' (COMPRESSION uncompressed)")->HasError());
	const auto estimate = EstimateRowsPerFile(fixture, "['wide0.parquet', 'small1.parquet', 'small2.parquet']");
	REQUIRE(estimate >= 1);

	// Empty initial file with empty types (zero row_bytes) must leave cardinality untouched without UB.
	REQUIRE_FALSE(fixture.con.Query("COPY (SELECT 1::INT AS a WHERE false) TO 'empty_guard.parquet'")->HasError());
	fixture.con.context->RunFunctionInTransaction([&]() {
		Parser parser(*fixture.con.context);
		parser.ParseQuery("FROM read_parquet(['empty_guard.parquet', 'small1.parquet'])");
		Planner planner(*fixture.con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto *op = planner.plan.get();
		while (op->type != LogicalOperatorType::LOGICAL_GET) {
			op = op->children[0].get();
		}
		auto &get = op->Cast<LogicalGet>();
		auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
		bind_data.types.clear();
		auto &tf_data = bind_data.bind_data->Cast<TableFunctionMultiFileData>();
		tf_data.cardinality = 77;
		EstimateRowsByFileSize(*fixture.con.context, get);
		REQUIRE(tf_data.cardinality == 77);
	});
}

namespace {

ScanFile MakeScanFile(const string &path, uint64_t size_bytes, idx_t file_index = DConstants::INVALID_INDEX) {
	OpenFileInfo info(path);
	if (file_index != DConstants::INVALID_INDEX) {
		info.SetFileIndex(file_index);
	}
	return ScanFile {std::move(info), size_bytes};
}

// Maps each whole file path to its assigned Worker endpoint string, verifying no duplicates or partial slices.
std::map<string, string> MapWholeFilesToEndpoints(const vector<shared_ptr<MultiFileList>> &parts,
                                                  const vector<string> &workers) {
	REQUIRE(parts.size() == workers.size());
	std::map<string, string> mapping;
	for (idx_t w = 0; w < parts.size(); w++) {
		for (const auto &entry : parts[w]->GetAllFiles()) {
			REQUIRE_FALSE(entry.GetRowGroups().has_value());
			REQUIRE(mapping.emplace(entry.path, workers[w]).second);
		}
	}
	return mapping;
}

// Verifies exact coverage of every file and row group across all Workers, strict non-adjacency of same-file ranges on
// each Worker (coalescing invariant), and no redundant full-file RowGroupRange. Returns each Worker's byte load.
vector<double> VerifySplitCoverage(const vector<ScanFile> &files, const vector<shared_ptr<MultiFileList>> &parts,
                                   const unordered_map<string, idx_t> &row_groups) {
	unordered_map<string, uint64_t> file_sizes;
	unordered_map<string, idx_t> file_rgs;
	for (const auto &f : files) {
		file_sizes[f.file.path] = f.size_bytes;
		const auto it = row_groups.find(f.file.path);
		file_rgs[f.file.path] = it == row_groups.end() ? 1 : it->second;
	}
	unordered_map<string, vector<bool>> covered;
	for (const auto &kv : file_rgs) {
		covered[kv.first].assign(kv.second, false);
	}
	vector<double> worker_bytes(parts.size(), 0.0);
	for (idx_t w = 0; w < parts.size(); w++) {
		const auto entries = parts[w]->GetAllFiles();
		for (idx_t e = 0; e < entries.size(); e++) {
			const auto &entry = entries[e];
			REQUIRE(file_rgs.count(entry.path) == 1);
			const idx_t total_rgs = file_rgs[entry.path];
			idx_t start = 0;
			idx_t end = total_rgs;
			const auto rg = entry.GetRowGroups();
			if (rg.has_value()) {
				start = rg->start;
				end = rg->end;
				REQUIRE(start < end);
				REQUIRE(end <= total_rgs);
				// A full-file range must be emitted without row_groups.
				REQUIRE_FALSE((start == 0 && end == total_rgs));
			}
			// Adjacent ranges of the same file on the same Worker must have been coalesced.
			if (e > 0 && entries[e - 1].path == entry.path) {
				const auto prev_rg = entries[e - 1].GetRowGroups();
				REQUIRE(prev_rg.has_value());
				REQUIRE(rg.has_value());
				REQUIRE(prev_rg->end < start);
			}
			for (idx_t rg = start; rg < end; rg++) {
				REQUIRE_FALSE(covered[entry.path][rg]);
				covered[entry.path][rg] = true;
			}
			worker_bytes[w] += static_cast<double>(file_sizes[entry.path]) * static_cast<double>(end - start) /
			                   static_cast<double>(total_rgs);
		}
	}
	for (const auto &kv : covered) {
		for (idx_t rg = 0; rg < kv.second.size(); rg++) {
			INFO(kv.first << " rg=" << rg);
			REQUIRE(kv.second[rg]);
		}
	}
	return worker_bytes;
}

// Maps each (path, rg) to its assigned Worker endpoint string for order-invariance checks on sliced splits.
std::map<pair<string, idx_t>, string> MapRowGroupsToEndpoints(const vector<shared_ptr<MultiFileList>> &parts,
                                                              const vector<string> &workers,
                                                              const unordered_map<string, idx_t> &row_groups) {
	REQUIRE(parts.size() == workers.size());
	std::map<pair<string, idx_t>, string> mapping;
	for (idx_t w = 0; w < parts.size(); w++) {
		for (const auto &entry : parts[w]->GetAllFiles()) {
			const auto it = row_groups.find(entry.path);
			const idx_t total_rgs = it == row_groups.end() ? 1 : it->second;
			const auto rg = entry.GetRowGroups();
			const idx_t start = rg ? rg->start : 0;
			const idx_t end = rg ? rg->end : total_rgs;
			for (idx_t rg = start; rg < end; rg++) {
				REQUIRE(mapping.emplace(make_pair(entry.path, rg), workers[w]).second);
			}
		}
	}
	return mapping;
}

} // namespace

TEST_CASE("Unordered scans use bounded-load Rendezvous hashing (DSK-SOURCE-006, DSK-SOURCE-016, DSK-SOURCE-021)",
          "[duckskein][provider]") {
	vector<string> opened;
	unordered_map<string, idx_t> row_groups;
	const auto run_split = [&](const vector<ScanFile> &files, const vector<string> &workers) {
		opened.clear();
		return SplitScanFiles(files, workers, /*ordered=*/false, [&](const vector<OpenFileInfo> &cut_files) {
			vector<idx_t> counts;
			counts.reserve(cut_files.size());
			for (const auto &info : cut_files) {
				opened.push_back(info.path);
				const auto it = row_groups.find(info.path);
				counts.push_back(it == row_groups.end() ? 1 : it->second);
			}
			return counts;
		});
	};
	const auto make_heterogeneous_files = [](idx_t count, idx_t start_id = 0) {
		vector<ScanFile> files;
		files.reserve(count);
		for (idx_t i = 0; i < count; i++) {
			const idx_t id = start_id + i;
			const uint64_t size = (1000000ULL) * (1ULL + ((id * 7919ULL + 13ULL) % 10ULL));
			files.push_back(MakeScanFile("s3://lake/table/part_" + std::to_string(id) + ".parquet", size, i));
		}
		return files;
	};
	const vector<string> four_workers {"10.0.0.1:4000", "10.0.0.2:4000", "10.0.0.3:4000", "10.0.0.4:4000"};

	SECTION("Input file shuffling and Worker list permutations preserve the exact endpoint mapping") {
		auto files = make_heterogeneous_files(120);
		const auto base_parts = run_split(files, four_workers);
		REQUIRE(opened.empty());
		const auto base_map = MapWholeFilesToEndpoints(base_parts, four_workers);
		REQUIRE(base_map.size() == 120);

		// Intra-worker entries preserve their relative input order and original file_index.
		for (const auto &part : base_parts) {
			idx_t prev_idx = 0;
			bool first = true;
			for (const auto &entry : part->GetAllFiles()) {
				const auto fi = entry.GetFileIndex();
				REQUIRE(fi.IsValid());
				if (!first) {
					REQUIRE(fi.GetIndex() > prev_idx);
				}
				prev_idx = fi.GetIndex();
				first = false;
			}
		}

		// Reversed input files keep the exact same Worker endpoint assignment.
		auto reversed = files;
		std::reverse(reversed.begin(), reversed.end());
		REQUIRE(MapWholeFilesToEndpoints(run_split(reversed, four_workers), four_workers) == base_map);

		// Shuffled input files with reassigned file_index values keep the exact same Worker endpoint assignment.
		auto shuffled = files;
		std::mt19937 rng(42);
		std::shuffle(shuffled.begin(), shuffled.end(), rng);
		for (idx_t i = 0; i < shuffled.size(); i++) {
			shuffled[i].file.SetFileIndex(i);
		}
		REQUIRE(MapWholeFilesToEndpoints(run_split(shuffled, four_workers), four_workers) == base_map);

		// Permuting the Worker list keeps every file on the exact same Worker endpoint.
		const vector<string> permuted_a {"10.0.0.3:4000", "10.0.0.1:4000", "10.0.0.4:4000", "10.0.0.2:4000"};
		const vector<string> permuted_b {"10.0.0.4:4000", "10.0.0.3:4000", "10.0.0.2:4000", "10.0.0.1:4000"};
		REQUIRE(MapWholeFilesToEndpoints(run_split(files, permuted_a), permuted_a) == base_map);
		REQUIRE(MapWholeFilesToEndpoints(run_split(files, permuted_b), permuted_b) == base_map);
	}

	SECTION("Dropping 20% of files preserves >= 85% locality for surviving files") {
		const auto full = make_heterogeneous_files(400);
		const auto full_map = MapWholeFilesToEndpoints(run_split(full, four_workers), four_workers);
		REQUIRE(opened.empty());

		// Prefix drop (first 81 files pruned, intentionally not a multiple of worker count).
		vector<ScanFile> drop_prefix(full.begin() + 81, full.end());
		const auto prefix_map = MapWholeFilesToEndpoints(run_split(drop_prefix, four_workers), four_workers);
		REQUIRE(opened.empty());
		idx_t prefix_kept = 0;
		for (const auto &kv : prefix_map) {
			if (full_map.at(kv.first) == kv.second) {
				prefix_kept++;
			}
		}
		const double prefix_ratio = static_cast<double>(prefix_kept) / static_cast<double>(prefix_map.size());
		INFO("prefix drop locality = " << prefix_ratio);
		REQUIRE(prefix_ratio >= 0.85);

		// Strided drop (every 5th file pruned).
		vector<ScanFile> drop_strided;
		for (idx_t i = 0; i < full.size(); i++) {
			if (i % 5 != 0) {
				drop_strided.push_back(full[i]);
			}
		}
		const auto strided_map = MapWholeFilesToEndpoints(run_split(drop_strided, four_workers), four_workers);
		REQUIRE(opened.empty());
		idx_t strided_kept = 0;
		for (const auto &kv : strided_map) {
			if (full_map.at(kv.first) == kv.second) {
				strided_kept++;
			}
		}
		const double strided_ratio = static_cast<double>(strided_kept) / static_cast<double>(strided_map.size());
		INFO("strided drop locality = " << strided_ratio);
		REQUIRE(strided_ratio >= 0.85);
	}

	SECTION("Appending 20% new files preserves >= 85% locality for existing files") {
		const auto initial = make_heterogeneous_files(400, 0);
		const auto initial_map = MapWholeFilesToEndpoints(run_split(initial, four_workers), four_workers);
		REQUIRE(opened.empty());

		auto extended = initial;
		const auto appended = make_heterogeneous_files(100, 400);
		extended.insert(extended.end(), appended.begin(), appended.end());
		const auto extended_map = MapWholeFilesToEndpoints(run_split(extended, four_workers), four_workers);
		REQUIRE(opened.empty());

		idx_t kept = 0;
		for (const auto &kv : initial_map) {
			if (extended_map.at(kv.first) == kv.second) {
				kept++;
			}
		}
		const double ratio = static_cast<double>(kept) / static_cast<double>(initial_map.size());
		INFO("append locality = " << ratio);
		REQUIRE(ratio >= 0.85);
	}

	SECTION("Removing any Worker (including a middle Worker) preserves >= 85% locality on surviving Workers") {
		const auto files = make_heterogeneous_files(400);
		const auto full_map = MapWholeFilesToEndpoints(run_split(files, four_workers), four_workers);
		double total_bytes = 0.0;
		for (const auto &f : files) {
			total_bytes += static_cast<double>(f.size_bytes);
		}
		const double share_3 = total_bytes / 3.0;

		for (idx_t removed = 0; removed < four_workers.size(); removed++) {
			vector<string> reduced;
			for (idx_t w = 0; w < four_workers.size(); w++) {
				if (w != removed) {
					reduced.push_back(four_workers[w]);
				}
			}
			const auto reduced_parts = run_split(files, reduced);
			REQUIRE(opened.empty());
			const auto reduced_map = MapWholeFilesToEndpoints(reduced_parts, reduced);
			const auto loads = VerifySplitCoverage(files, reduced_parts, row_groups);
			for (const double load : loads) {
				REQUIRE(load <= share_3 * 1.15 + 1e-6);
			}

			idx_t surviving_total = 0;
			idx_t surviving_kept = 0;
			for (const auto &kv : full_map) {
				if (kv.second == four_workers[removed]) {
					REQUIRE(reduced_map.at(kv.first) != four_workers[removed]);
				} else {
					surviving_total++;
					if (reduced_map.at(kv.first) == kv.second) {
						surviving_kept++;
					}
				}
			}
			const double ratio = static_cast<double>(surviving_kept) / static_cast<double>(surviving_total);
			INFO("removed worker index " << removed << " surviving locality = " << ratio);
			REQUIRE(ratio >= 0.85);
		}
	}

	SECTION("Adding a Worker (3 -> 4) moves ~25% of files and preserves >= 70% locality") {
		const vector<string> three_workers {"10.0.0.1:4000", "10.0.0.2:4000", "10.0.0.3:4000"};
		const auto files = make_heterogeneous_files(400);
		const auto before_map = MapWholeFilesToEndpoints(run_split(files, three_workers), three_workers);
		const auto after_parts = run_split(files, four_workers);
		REQUIRE(opened.empty());
		const auto after_map = MapWholeFilesToEndpoints(after_parts, four_workers);

		idx_t kept = 0;
		idx_t moved_to_new = 0;
		for (const auto &kv : before_map) {
			if (after_map.at(kv.first) == kv.second) {
				kept++;
			} else if (after_map.at(kv.first) == four_workers[3]) {
				moved_to_new++;
			}
		}
		const double kept_ratio = static_cast<double>(kept) / static_cast<double>(before_map.size());
		const double new_ratio = static_cast<double>(moved_to_new) / static_cast<double>(before_map.size());
		INFO("scale-out kept = " << kept_ratio << ", moved_to_new = " << new_ratio);
		REQUIRE(kept_ratio >= 0.70);
		REQUIRE(new_ratio >= 0.15);
		REQUIRE(new_ratio <= 0.35);
	}

	SECTION("Bounded load balance across 500 heterogeneous files (10x size variation) and 5 Workers with zero opens") {
		const vector<string> five_workers {"10.0.0.1:4000", "10.0.0.2:4000", "10.0.0.3:4000", "10.0.0.4:4000",
		                                   "10.0.0.5:4000"};
		const auto files = make_heterogeneous_files(500);
		const auto parts = run_split(files, five_workers);
		REQUIRE(opened.empty());
		const auto loads = VerifySplitCoverage(files, parts, row_groups);
		const double total = std::accumulate(loads.begin(), loads.end(), 0.0);
		const double share = total / 5.0;
		for (const double load : loads) {
			REQUIRE(load <= share * 1.15 + 1e-6);
		}
	}

	SECTION("Oversized single file and multi-RG files slice, balance, and coalesce cleanly") {
		// 1 huge file with 16 row groups across 4 Workers -> exact 4 RGs each.
		row_groups = {{"big.parquet", 16}};
		const vector<ScanFile> one_big {MakeScanFile("big.parquet", 1600)};
		const auto parts_16 = run_split(one_big, four_workers);
		REQUIRE(opened == vector<string> {"big.parquet"});
		const auto loads_16 = VerifySplitCoverage(one_big, parts_16, row_groups);
		for (const double load : loads_16) {
			REQUIRE(load == Approx(400.0));
		}

		// 1 huge file with 104 row groups across 3 Workers -> tests power-of-2 stride > 1 without overflow.
		const vector<string> three_workers {"10.0.0.1:4000", "10.0.0.2:4000", "10.0.0.3:4000"};
		row_groups = {{"huge.parquet", 104}};
		const vector<ScanFile> one_huge {MakeScanFile("huge.parquet", 10400)};
		const auto parts_104 = run_split(one_huge, three_workers);
		REQUIRE(opened == vector<string> {"huge.parquet"});
		const auto loads_104 = VerifySplitCoverage(one_huge, parts_104, row_groups);
		const double share_104 = 10400.0 / 3.0;
		for (const double load : loads_104) {
			REQUIRE(load <= share_104 * 1.15 + 1e-6);
		}

		// 4 equal files of 30 MB (10 RGs each) across 3 Workers -> opens ONLY 1 overflowing file, stays
		// order-invariant.
		row_groups = {{"a.parquet", 10}, {"b.parquet", 10}, {"c.parquet", 10}, {"d.parquet", 10}};
		const vector<ScanFile> four_files {MakeScanFile("a.parquet", 30000000), MakeScanFile("b.parquet", 30000000),
		                                   MakeScanFile("c.parquet", 30000000), MakeScanFile("d.parquet", 30000000)};
		const auto parts_4 = run_split(four_files, three_workers);
		REQUIRE(opened.size() == 1);
		const auto loads_4 = VerifySplitCoverage(four_files, parts_4, row_groups);
		for (const double load : loads_4) {
			REQUIRE(load <= 40000000.0 * 1.15 + 1e-6);
		}
		auto four_reversed = four_files;
		std::reverse(four_reversed.begin(), four_reversed.end());
		REQUIRE(MapRowGroupsToEndpoints(run_split(four_reversed, three_workers), three_workers, row_groups) ==
		        MapRowGroupsToEndpoints(parts_4, three_workers, row_groups));

		// Mixed unsplittable + splittable: overflowing file has 1 RG while the other 3 have 10 RGs.
		const string first_opened = opened[0];
		row_groups[first_opened] = 1;
		const auto parts_mixed = run_split(four_files, three_workers);
		REQUIRE(opened.size() == 4);
		const auto loads_mixed = VerifySplitCoverage(four_files, parts_mixed, row_groups);
		for (const double load : loads_mixed) {
			REQUIRE(load <= 40000000.0 * 1.15 + 1e-6);
		}
	}

	SECTION("Whole-file coalescing clears row_groups when all slices of a file land on one Worker") {
		// Force a 2-RG file to be sliced across 2 Workers; across several seeds at least one file has both slices on
		// the same Worker and must be emitted without a RowGroupRange.
		const vector<string> two_workers {"10.0.0.1:4000", "10.0.0.2:4000"};
		bool observed_whole_coalesce = false;
		for (idx_t trial = 0; trial < 32 && !observed_whole_coalesce; trial++) {
			const string p0 = "t" + std::to_string(trial) + "_a.parquet";
			const string p1 = "t" + std::to_string(trial) + "_b.parquet";
			const string p2 = "t" + std::to_string(trial) + "_c.csv";
			row_groups = {{p0, 2}, {p1, 2}, {p2, 1}};
			// 3 files of 30 MB across 2 Workers (share=45, cap=51.75): third file overflows; if it is p2 (1 RG),
			// Round 2 slices p0 and p1 into 2 slices of 15 MB each.
			const vector<ScanFile> files {MakeScanFile(p0, 30), MakeScanFile(p1, 30), MakeScanFile(p2, 30)};
			const auto parts = run_split(files, two_workers);
			VerifySplitCoverage(files, parts, row_groups);
			for (const auto &part : parts) {
				for (const auto &entry : part->GetAllFiles()) {
					if ((entry.path == p0 || entry.path == p1) && !entry.GetRowGroups().has_value()) {
						observed_whole_coalesce = true;
					}
				}
			}
		}
		REQUIRE(observed_whole_coalesce);
	}

	SECTION("Unsplittable fallbacks and duplicate Worker endpoints behave deterministically") {
		// Fewer unsplittable files than Workers (2 files across 5 Workers).
		const vector<string> five_workers {"w0", "w1", "w2", "w3", "w4"};
		const vector<ScanFile> two_csvs {MakeScanFile("a.csv", 100), MakeScanFile("b.csv", 100)};
		const auto parts_few = run_split(two_csvs, five_workers);
		REQUIRE(parts_few.size() == 5);
		const auto loads_few = VerifySplitCoverage(two_csvs, parts_few, row_groups);
		idx_t non_empty = 0;
		for (const double load : loads_few) {
			if (load > 0.0) {
				non_empty++;
				REQUIRE(load == Approx(100.0));
			}
		}
		REQUIRE(non_empty == 2);

		// 1 giant unsplittable file (500 MB) + 20 small files (1 MB) across 4 Workers: only giant file is opened.
		vector<ScanFile> giant_plus_small {MakeScanFile("giant.csv", 500000000)};
		for (idx_t i = 0; i < 20; i++) {
			giant_plus_small.push_back(MakeScanFile("small_" + std::to_string(i) + ".parquet", 1000000));
		}
		const auto parts_giant = run_split(giant_plus_small, four_workers);
		REQUIRE(opened == vector<string> {"giant.csv"});
		const auto loads_giant = VerifySplitCoverage(giant_plus_small, parts_giant, row_groups);
		idx_t giant_workers = 0;
		for (const double load : loads_giant) {
			if (load >= 500000000.0) {
				REQUIRE(load == Approx(500000000.0));
				giant_workers++;
			} else {
				REQUIRE(load <= 20000000.0);
			}
		}
		REQUIRE(giant_workers == 1);

		// 4 equal unsplittable files (30 MB each) across 3 Workers: falls back without dropping any file.
		const vector<string> three_workers {"10.0.0.1:4000", "10.0.0.2:4000", "10.0.0.3:4000"};
		const vector<ScanFile> four_csvs {MakeScanFile("c0.csv", 30), MakeScanFile("c1.csv", 30),
		                                  MakeScanFile("c2.csv", 30), MakeScanFile("c3.csv", 30)};
		const auto parts_csvs = run_split(four_csvs, three_workers);
		auto loads_csvs = VerifySplitCoverage(four_csvs, parts_csvs, row_groups);
		std::sort(loads_csvs.begin(), loads_csvs.end());
		REQUIRE(loads_csvs[0] == Approx(30.0));
		REQUIRE(loads_csvs[1] == Approx(30.0));
		REQUIRE(loads_csvs[2] == Approx(60.0));

		// Duplicate Worker endpoint strings still distribute files across every slot.
		const vector<string> dup_workers {"dup:4000", "dup:4000", "dup:4000"};
		const auto dup_files = make_heterogeneous_files(120);
		const auto dup_parts = run_split(dup_files, dup_workers);
		REQUIRE(opened.empty());
		const auto dup_loads = VerifySplitCoverage(dup_files, dup_parts, row_groups);
		const double dup_total = std::accumulate(dup_loads.begin(), dup_loads.end(), 0.0);
		for (const double load : dup_loads) {
			REQUIRE(load <= (dup_total / 3.0) * 1.15 + 1e-6);
		}
	}

	SECTION("Overflow fallback stays strictly invariant across Worker permutations under 1-ULP load ties") {
		const vector<string> five_workers {"10.0.0.1:4000", "10.0.0.2:4000", "10.0.0.3:4000", "10.0.0.4:4000",
		                                   "10.0.0.5:4000"};
		// 8 files totaling 41,600,000 B across 5 Workers (share = 8,320,000, capacity = 9,568,000).
		// When the 3 slices of lo_rg (5,333,332 B / 3) pair with pad_lo (2,666,668 B) and the 3 slices of hi_rg
		// (5,333,333 B / 3) pair with pad_hi (2,666,667 B), Worker loads become 8,000,000 - 2^-30, 8,000,000 (x3),
		// and 8,000,000 + 2^-30 before the final 1,600,000 B file overflows.
		idx_t verified_1ulp_trials = 0;
		for (idx_t trial = 0; trial < 256; trial++) {
			const string prefix = "ulp_t" + std::to_string(trial) + "_";
			const string pad_lo = prefix + "pad_lo.parquet";
			const string pad_hi = prefix + "pad_hi.parquet";
			const string lo_rg = prefix + "lo_rg.parquet";
			const string hi_rg = prefix + "hi_rg.parquet";
			row_groups = {{lo_rg, 3}, {hi_rg, 3}};
			const vector<ScanFile> files {
			    MakeScanFile(prefix + "big0.parquet", 8000000),
			    MakeScanFile(prefix + "big1.parquet", 8000000),
			    MakeScanFile(prefix + "big2.parquet", 8000000),
			    MakeScanFile(pad_lo, 2666668),
			    MakeScanFile(pad_hi, 2666667),
			    MakeScanFile(lo_rg, 5333332),
			    MakeScanFile(hi_rg, 5333333),
			    MakeScanFile(prefix + "tail.parquet", 1600000),
			};
			const auto base_parts = run_split(files, five_workers);
			VerifySplitCoverage(files, base_parts, row_groups);
			const auto base_map = MapRowGroupsToEndpoints(base_parts, five_workers, row_groups);

			const string lo_worker = base_map.at({pad_lo, 0});
			const string hi_worker = base_map.at({pad_hi, 0});
			const bool is_1ulp_case = lo_worker != hi_worker && base_map.at({lo_rg, 0}) == lo_worker &&
			                          base_map.at({lo_rg, 1}) == lo_worker && base_map.at({lo_rg, 2}) == lo_worker &&
			                          base_map.at({hi_rg, 0}) == hi_worker && base_map.at({hi_rg, 1}) == hi_worker &&
			                          base_map.at({hi_rg, 2}) == hi_worker;
			if (!is_1ulp_case) {
				continue;
			}
			verified_1ulp_trials++;
			vector<string> perm = five_workers;
			while (std::next_permutation(perm.begin(), perm.end())) {
				const auto perm_parts = run_split(files, perm);
				INFO("trial=" << trial << " perm=" << StringUtil::Join(perm, ","));
				REQUIRE(MapRowGroupsToEndpoints(perm_parts, perm, row_groups) == base_map);
			}
		}
		REQUIRE(verified_1ulp_trials > 0);
	}

	SECTION("Row-group slicing handles NumericLimits<idx_t>::Maximum() without unsigned wraparound") {
		const idx_t max_rgs = NumericLimits<idx_t>::Maximum();
		const vector<ScanFile> huge_file {MakeScanFile("huge.parquet", 1000)};
		const vector<string> two_workers {"w0", "w1"};
		idx_t opens = 0;
		const auto parts =
		    SplitScanFiles(huge_file, two_workers, /*ordered=*/false, [&](const vector<OpenFileInfo> &cut_files) {
			    opens += cut_files.size();
			    return vector<idx_t>(cut_files.size(), max_rgs);
		    });
		REQUIRE(opens == 1);
		REQUIRE(parts.size() == 2);
		vector<pair<idx_t, idx_t>> ranges;
		for (idx_t w = 0; w < parts.size(); w++) {
			const auto entries = parts[w]->GetAllFiles();
			REQUIRE_FALSE(entries.empty());
			for (idx_t e = 0; e < entries.size(); e++) {
				REQUIRE(entries[e].path == "huge.parquet");
				const auto rg_opt = entries[e].GetRowGroups();
				REQUIRE(rg_opt.has_value());
				const auto rg = *rg_opt;
				REQUIRE(rg.start < rg.end);
				if (e > 0) {
					REQUIRE(entries[e - 1].GetRowGroups()->end < rg.start);
				}
				ranges.emplace_back(rg.start, rg.end);
			}
		}
		std::sort(ranges.begin(), ranges.end());
		REQUIRE_FALSE(ranges.empty());
		REQUIRE(ranges.front().first == 0);
		REQUIRE(ranges.back().second == max_rgs);
		for (idx_t i = 1; i < ranges.size(); i++) {
			REQUIRE(ranges[i - 1].second == ranges[i].first);
		}

		// Reversed Worker order preserves the exact per-endpoint slice assignment.
		const vector<string> rev_workers {"w1", "w0"};
		const auto rev_parts =
		    SplitScanFiles(huge_file, rev_workers, /*ordered=*/false, [&](const vector<OpenFileInfo> &cut_files) {
			    return vector<idx_t>(cut_files.size(), max_rgs);
		    });
		const auto extract_ranges = [](const shared_ptr<MultiFileList> &list) {
			vector<pair<idx_t, idx_t>> out;
			for (const auto &entry : list->GetAllFiles()) {
				const auto rg = entry.GetRowGroups();
				REQUIRE(rg.has_value());
				out.emplace_back(rg->start, rg->end);
			}
			return out;
		};
		REQUIRE(extract_ranges(rev_parts[0]) == extract_ranges(parts[1]));
		REQUIRE(extract_ranges(rev_parts[1]) == extract_ranges(parts[0]));
	}
}

TEST_CASE(
    "Distributed cluster scans match local DuckDB with Rendezvous file assignment (DSK-SOURCE-006, DSK-SOURCE-016)",
    "[duckskein][provider]") {
	TestCluster cluster(4, 2);
	TestDirectory dir;
	auto &con = cluster.Coordinator();

	// 12 heterogeneous Parquet files for unordered and ordered multi-file scans.
	for (idx_t f = 0; f < 12; f++) {
		const idx_t rows = 200 + (f % 4) * 300;
		Run(con, StringUtil::Format(
		             "COPY (SELECT %llu * 10000 + i AS id, (i %% 17) AS grp, 'val_' || i AS s FROM range(%llu) r(i)) "
		             "TO '%s'",
		             f, rows, dir.Path("multi_" + std::to_string(f) + ".parquet")));
	}
	// Single multi-row-group Parquet file for unordered row-group slicing across Workers.
	Run(con, StringUtil::Format("COPY (SELECT i AS id, i %% 11 AS grp, 'rg_' || i AS s FROM range(40000) r(i)) "
	                            "TO '%s' (ROW_GROUP_SIZE 2500)",
	                            dir.Path("single_multi_rg.parquet")));

	// Hive-partitioned datasets for verifying partition-aligned joins remain untouched.
	for (idx_t p = 0; p < 6; p++) {
		const auto pdir_a = dir.Path("hive_a/p=" + std::to_string(p));
		const auto pdir_b = dir.Path("hive_b/p=" + std::to_string(p));
		std::filesystem::create_directories(pdir_a);
		std::filesystem::create_directories(pdir_b);
		Run(con, StringUtil::Format("COPY (SELECT i AS k, i * 2 AS va FROM range(%llu * 100, %llu * 100 + 100) r(i)) "
		                            "TO '%s/part.parquet'",
		                            p, p, pdir_a));
		Run(con, StringUtil::Format("COPY (SELECT i AS k, i * 3 AS vb FROM range(%llu * 100, %llu * 100 + 100) r(i)) "
		                            "TO '%s/part.parquet'",
		                            p, p, pdir_b));
	}

	const string multi = "'" + dir.Path("multi_*.parquet") + "'";
	const string single_rg = "'" + dir.Path("single_multi_rg.parquet") + "'";
	const string hive_a = "read_parquet('" + dir.Path("hive_a/**/*.parquet") + "', hive_partitioning = true)";
	const string hive_b = "read_parquet('" + dir.Path("hive_b/**/*.parquet") + "', hive_partitioning = true)";

	// Unordered aggregates, ORDER BY, and LIMIT over multi-file dataset.
	cluster.Compare("SELECT count(*), sum(id), min(s), max(s) FROM read_parquet(" + multi + ")");
	cluster.Compare("SELECT grp, count(*), sum(id) FROM read_parquet(" + multi + ") GROUP BY grp");
	cluster.Compare("SELECT id, s FROM read_parquet(" + multi + ") ORDER BY id DESC LIMIT 25", /*ordered=*/true);

	// Ordered scan (PreserveInsertionOrder = true) must keep exact local order.
	cluster.Compare("SELECT id, s FROM read_parquet(" + multi + ")", /*ordered=*/true);

	// Single multi-row-group Parquet file under unordered execution.
	cluster.Compare("SELECT grp, count(*), sum(id) FROM read_parquet(" + single_rg + ") GROUP BY grp");
	cluster.Compare("SELECT id, s FROM read_parquet(" + single_rg + ") ORDER BY id LIMIT 30", /*ordered=*/true);

	// Explicit preserve_insertion_order = false unordered scan.
	Run(con, "SET preserve_insertion_order = false");
	cluster.Compare("SELECT id, grp, s FROM read_parquet(" + multi + ")");
	cluster.Compare("SELECT id, grp FROM read_parquet(" + single_rg + ")");
	Run(con, "SET preserve_insertion_order = true");

	// Hive-partitioned colocated join (SplitScanFilesByPartition remains intact).
	cluster.Compare("SELECT a.p, count(*), sum(a.va + b.vb) FROM " + hive_a + " a JOIN " + hive_b +
	                " b ON a.p = b.p AND a.k = b.k GROUP BY a.p");
}
