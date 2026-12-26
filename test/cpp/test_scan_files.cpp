#include "catch.hpp"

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

#include <chrono>
#include <filesystem>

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
	const auto split = [&](const vector<ScanFile> &files, uint32_t worker_count, bool ordered = true) {
		return SplitScanFiles(files, worker_count, ordered, [&](const vector<OpenFileInfo> &cut_files) {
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
				if (entry.row_groups) {
					entries.back() += StringUtil::Format("[%llu,%llu)", entry.row_groups->start, entry.row_groups->end);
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
	SECTION("Without an order, every part has files from the whole list") {
		vector<ScanFile> files;
		for (idx_t i = 0; i < 12; i++) {
			files.push_back(file(std::to_string(i), 100));
		}
		REQUIRE(describe(split(files, 3, /*ordered=*/false)) == vector<string> {"0 3 6 9", "1 4 7 10", "2 5 8 11"});
		REQUIRE(opened.empty());
		// The sizes still decide how much a part has.
		row_groups = {{"6", 10}, {"11", 10}};
		files.resize(8);
		files[0].size_bytes = 200;
		REQUIRE(describe(split(files, 3, /*ordered=*/false)) == vector<string> {"0 3", "6 1 4", "7 2 5"});
		files[6].size_bytes = 400;
		REQUIRE(describe(split(files, 3, /*ordered=*/false)) == vector<string> {"0 3 6[0,2)", "6[2,10) 1", "4 7 2 5"});
		REQUIRE(describe(split({file("a", 10), file("b", 10)}, 5, /*ordered=*/false)) ==
		        describe(split({file("a", 10), file("b", 10)}, 5)));
	}
	SECTION("Fewer files than workers") {
		auto parts = describe(split({file("a", 10), file("b", 10)}, 5));
		REQUIRE(parts.size() == 5);
		REQUIRE(StringUtil::Join(parts, "") == "ab");
		REQUIRE(describe(split({}, 2)) == vector<string> {"", ""});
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
