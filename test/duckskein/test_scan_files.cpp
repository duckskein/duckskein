#include "catch.hpp"

#include "duckskein/provider/scan_files.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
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
			REQUIRE(files[0].size_bytes == 0);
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

TEST_CASE("Scans are split into contiguous parts of about equal size (DSK-SOURCE-003)", "[duckskein][provider]") {
	const auto file = [](const string &path, uint64_t size_bytes, idx_t row_group_count = 1) {
		ScanFile result;
		result.file = OpenFileInfo(path);
		result.size_bytes = size_bytes;
		result.row_group_count = row_group_count;
		return result;
	};
	// One line per part: "path" for a whole file, "path[begin,end)" for a range of row groups.
	const auto describe = [](const vector<shared_ptr<SealedFileList>> &lists) {
		vector<string> parts;
		for (auto &list : lists) {
			vector<string> entries;
			for (auto &entry : list->GetSealedEntries()) {
				entries.push_back(entry.file.path);
				if (entry.has_row_group_range) {
					entries.back() += StringUtil::Format("[%llu,%llu)", entry.row_group_range.row_group_start,
					                                     entry.row_group_range.row_group_end);
				}
			}
			parts.push_back(StringUtil::Join(entries, " "));
		}
		return parts;
	};

	SECTION("Files of equal size, in the order of the list") {
		REQUIRE(describe(SplitScanFiles({file("z", 5), file("a", 5), file("m", 5), file("b", 5)}, 2)) ==
		        vector<string> {"z a", "m b"});
	}
	SECTION("The sizes decide, not the number of files") {
		REQUIRE(describe(SplitScanFiles({file("a", 60), file("b", 10), file("c", 10), file("d", 40)}, 2)) ==
		        vector<string> {"a", "b c d"});
	}
	SECTION("Cuts between row groups") {
		REQUIRE(describe(SplitScanFiles({file("big", 1200, 12)}, 4)) ==
		        vector<string> {"big[0,3)", "big[3,6)", "big[6,9)", "big[9,12)"});
		REQUIRE(describe(SplitScanFiles({file("a", 100), file("big", 300, 3)}, 2)) ==
		        vector<string> {"a big[0,1)", "big[1,3)"});
	}
	SECTION("Fewer files than workers") {
		auto parts = describe(SplitScanFiles({file("a", 10), file("b", 10)}, 5));
		REQUIRE(parts.size() == 5);
		REQUIRE(StringUtil::Join(parts, "") == "ab");
		REQUIRE(describe(SplitScanFiles({}, 2)) == vector<string> {"", ""});
	}
	SECTION("Files of unknown size count as UNKNOWN_FILE_BYTES") {
		REQUIRE(describe(SplitScanFiles({file("a", 0), file("b", UNKNOWN_FILE_BYTES), file("c", 0), file("d", 0)},
		                                2)) == vector<string> {"a b", "c d"});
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
		for (auto &list : SplitScanFiles(files, WORKERS)) {
			uint64_t part_bytes = 0;
			for (auto &entry : list->GetSealedEntries()) {
				REQUIRE(entry.file.path == files[next].file.path);
				part_bytes += files[next].size_bytes;
				next++;
			}
			REQUIRE(part_bytes <= total / WORKERS + largest);
		}
		REQUIRE(next == FILE_COUNT);
	}
}
