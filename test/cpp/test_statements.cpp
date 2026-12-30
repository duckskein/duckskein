#include "test_cluster.hpp"

#include <filesystem>
#include <regex>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

TEST_CASE("Workers read the row groups of one large file (DSK-SOURCE-001, DSK-SOURCE-016)", "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	const auto large = directory.Path("large.parquet");
	Run(coordinator, "COPY (SELECT range AS i, range % 7 AS g, 'row ' || range AS s FROM range(40000)) TO '" + large +
	                     "' (ROW_GROUP_SIZE 2048)");
	Run(coordinator, "CREATE VIEW large AS FROM '" + large + "'");

	cluster.Compare("SELECT count(*), sum(i), min(s), max(s) FROM large");
	cluster.Compare("SELECT g, count(*), sum(i) FROM large GROUP BY g");
	// The parts are in the order of the file, and rows keep their numbers in it.
	cluster.Compare("SELECT i, s FROM large", true);
	cluster.Compare("SELECT i, file_row_number FROM read_parquet('" + large + "', file_row_number = true)", true);
	cluster.Compare("SELECT i, s FROM large WHERE i BETWEEN 19000 AND 21000", true);

	SECTION("Next to small files") {
		Run(coordinator, "COPY (SELECT range + 40000 AS i, 1 AS g, 'small' AS s FROM range(100)) TO '" +
		                     directory.Path("small.parquet") + "'");
		const auto files = "read_parquet('" + directory.Path("*.parquet") + "', filename = true)";
		cluster.Compare("SELECT i, s, filename, file_index FROM " + files, true);
		cluster.Compare("SELECT filename, count(*), sum(i) FROM " + files + " GROUP BY filename");
	}
	SECTION("After the filter has removed all other files") {
		for (const auto *part : {"1", "2"}) {
			Run(coordinator, StringUtil::Format("COPY (SELECT i FROM large WHERE i %% %s = 0) TO '%s' "
			                                    "(ROW_GROUP_SIZE 2048)",
			                                    part, directory.Path(string("part_") + part + ".parquet")));
		}
		cluster.Compare("SELECT count(*), sum(i) FROM read_parquet('" + directory.Path("part_*.parquet") +
		                "', filename = true) WHERE filename LIKE '%part_2.parquet'");
	}
}

TEST_CASE("EXPLAIN ANALYZE reports what the stages have sent (DSK-IFACE-003)", "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	for (idx_t file = 0; file < 6; file++) {
		Run(coordinator, StringUtil::Format("COPY (SELECT range AS i, range %% 50 AS g FROM range(5000)) TO '%s'",
		                                    directory.Path(StringUtil::Format("%d.parquet", file))));
	}
	const auto analyze = [&](const string &query) {
		return Rows(*cluster.RunDistributed("EXPLAIN ANALYZE " + query))[0];
	};
	const auto files = "'" + directory.Path("*.parquet") + "'";

	SECTION("Several stages") {
		const auto text = analyze("SELECT g, sum(i) FROM " + files + " GROUP BY g");
		INFO(text);
		// Each Worker sends its 50 groups to the Workers that own them.
		REQUIRE(StringUtil::Contains(text, "3 Workers, 150 rows"));
		REQUIRE(StringUtil::Contains(text, "3 Workers, 50 rows"));
	}
	SECTION("The Workers have different amounts of work") {
		// The first file has almost all rows, and one of its groups has almost all of them.
		Run(coordinator, "COPY (SELECT range AS i, if(range < 90000, 1, range) AS g FROM range(100000)) TO '" +
		                     directory.Path("a.parquet") + "'");
		Run(coordinator, "COPY (SELECT range AS i, range AS g FROM range(1000)) TO '" + directory.Path("b.parquet") +
		                     "' (ROW_GROUP_SIZE 100000, COMPRESSION uncompressed)");
		const auto text = analyze("SELECT i, row_number() OVER (PARTITION BY g) FROM read_parquet(['" +
		                          directory.Path("a.parquet") + "', '" + directory.Path("b.parquet") + "'])");
		INFO(text);
		const std::regex skew("Stage 0: [^,]*, 101000 rows, [^,]*, at most (\\d+) rows by one and (\\d+) to one");
		std::smatch most;
		REQUIRE(std::regex_search(text, most, skew));
		REQUIRE(std::stoi(most[1]) == 100000);
		REQUIRE(std::stoi(most[2]) > 90000);
		REQUIRE(std::stoi(most[2]) < 101000);
	}
	SECTION("The stages inside of a secure view are its secret") {
		Run(coordinator, "CREATE SECURE VIEW totals AS SELECT g, sum(i) AS total FROM " + files + " GROUP BY g");
		const string query = "SELECT max(total) FROM totals";
		cluster.Compare(query);
		const auto text = analyze(query);
		INFO(text);
		// The Workers aggregate above the view as well.
		REQUIRE(StringUtil::Contains(text, "3 Workers, 3 rows"));
		REQUIRE(!StringUtil::Contains(text, "Stage 0"));
	}
	SECTION("A query that stops early does not wait for its stages") {
		const auto text = analyze("SELECT i FROM " + files + " LIMIT 1");
		INFO(text);
		REQUIRE(!text.empty());
	}
}

TEST_CASE("Workers do what they can before they send rows (DSK-OPT-025)", "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	for (idx_t file = 0; file < 6; file++) {
		Run(coordinator, StringUtil::Format("COPY (SELECT range AS i, range %% 50 AS g, 'x' || range AS s, "
		                                    "TIMESTAMP '2020-01-01' + INTERVAL (range) MINUTE AS ts "
		                                    "FROM range(5000)) TO '%s'",
		                                    directory.Path(StringUtil::Format("%d.parquet", file))));
	}
	Run(coordinator, "CREATE VIEW numbers AS FROM '" + directory.Path("*.parquet") + "'");
	Run(coordinator, "COPY (SELECT range * 100 AS i, 'one' AS s, TIMESTAMP '2020-01-01' + INTERVAL (range) DAY AS ts "
	                 "FROM range(10)) TO '" +
	                     directory.Path("small") + "' (FORMAT parquet)");
	Run(coordinator, "CREATE VIEW small AS FROM read_parquet('" + directory.Path("small") + "')");

	// The rows that the Coordinator receives, which are those of the last stage
	const auto received = [&](const string &query) {
		const auto text = Rows(*cluster.RunDistributed("EXPLAIN ANALYZE " + query))[0];
		const auto end = text.find(" rows", text.find(" Workers, "));
		INFO(text);
		REQUIRE(end != string::npos);
		const auto start = text.rfind(' ', end - 1) + 1;
		return std::stoull(text.substr(start, end - start));
	};
	// states that contain strings or lists, but do not grow with the rows
	REQUIRE(received("SELECT any_value(s), arg_max(s, i) FROM numbers") == 3);
	REQUIRE(received("SELECT approx_count_distinct(i), approx_quantile(i, 0.5) FROM numbers") == 3);
	// This state holds all rows.
	REQUIRE(received("SELECT length(string_agg(s, ',')) FROM numbers") == 30000);
	// DuckDB turns this into an aggregation of groups.
	REQUIRE(received("SELECT count(DISTINCT i), sum(DISTINCT i) FROM numbers") == 3);
	// every Worker finds at most 50 groups
	REQUIRE(received("SELECT DISTINCT g FROM numbers LIMIT 100") == 150);
	// a few rows more in a UNION ALL
	REQUIRE(received("SELECT sum(i) FROM (SELECT i FROM numbers UNION ALL SELECT i FROM small)") == 3);
	REQUIRE(received("SELECT sum(i) FROM (SELECT i FROM numbers UNION ALL (SELECT i FROM small ORDER BY i LIMIT 2))") ==
	        3);
	// AsOf joins, with and without a key
	REQUIRE(received("SELECT count(n.i), max(m.s) FROM numbers n ASOF JOIN small m ON n.ts >= m.ts") == 3);
	REQUIRE(received("SELECT count(n.i), max(m.s) FROM numbers n ASOF JOIN numbers m ON n.g = m.g AND n.ts > m.ts") ==
	        3);

	// The Coordinator sends the few rows that only it can read, rather than getting all others.
	Run(coordinator, "SET duckskein_execution = 'off'");
	Run(coordinator, "CREATE TABLE stored AS SELECT range AS i, 'name ' || range AS name FROM range(20)");
	REQUIRE(received("SELECT count(*), max(name) FROM numbers JOIN stored USING (i)") == 3);
	REQUIRE(received("SELECT count(*) FROM numbers WHERE i IN (FROM (SELECT i FROM stored))") == 3);
	REQUIRE(received("SELECT g, count(name) FROM numbers LEFT JOIN stored USING (i) GROUP BY g") == 50);
	// All rows of the table are needed only once.
	REQUIRE(received("SELECT count(*) FROM numbers RIGHT JOIN stored USING (i)") > 100);
}

TEST_CASE("Workers read a large file in parts even if few rows pass the filter (DSK-SOURCE-016)", "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	const auto large = directory.Path("large.parquet");
	Run(coordinator,
	    "COPY (SELECT range AS i, 'row ' || range AS s FROM range(20000)) TO '" + large + "' (ROW_GROUP_SIZE 2048)");
	const auto sql = "SELECT i FROM '" + large + "' WHERE s LIKE '%7' AND s LIKE '%77' AND s LIKE '%777' AND i > 50";
	const auto text = Rows(*cluster.RunDistributed("EXPLAIN " + sql))[0];
	INFO(text);
	REQUIRE(StringUtil::Contains(text, "Workers: 3"));
	cluster.Compare(sql);
}

TEST_CASE("All Workers have work if a filter only passes neighboring files (DSK-SOURCE-021)", "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	// 180 sorted files of 50 rows each (9,000 rows total). Under contiguous ordered splits, the middle third
	// (60 neighboring files, 3,000 rows) would fall entirely on one Worker; Rendezvous hashing spreads them across
	// all 3 Workers so every Worker shares the scan work.
	Run(coordinator, "COPY (SELECT i, i % 50 AS g, printf('%03d', i // 50) AS bucket FROM range(9000) t(i)) TO '" +
	                     directory.Path("data") + "' (FORMAT PARQUET, PARTITION_BY (bucket))");
	const auto files = "read_parquet('" + directory.Path("data/**/*.parquet") + "', hive_partitioning = false)";
	const string filter = " WHERE i >= 3000 AND i < 6000";
	const auto text = Rows(*cluster.RunDistributed(
	    "EXPLAIN (ANALYZE, FORMAT json) SELECT i, count(*) OVER (PARTITION BY g) FROM " + files + filter))[0];
	INFO(text);
	// Match the scan stage (sends 3,000 rows to the window stage, not to the single Coordinator).
	const std::regex scan_stage(
	    R"("Stage \d+": "3 Workers, 3000 rows, [^"]+?, at most (\d+) rows by one and (\d+) to one")");
	bool found_scan_stage = false;
	for (auto it = std::sregex_iterator(text.begin(), text.end(), scan_stage); it != std::sregex_iterator(); ++it) {
		const idx_t by_one = std::stoull((*it)[1].str());
		const idx_t to_one = std::stoull((*it)[2].str());
		if (to_one < 3000) {
			found_scan_stage = true;
			// Contiguous splitting puts all 3,000 rows on one Worker; Rendezvous hashing spreads the 60 files across
			// all 3 Workers (expected 1,000 each, P(max > 1,900) < 1e-6).
			REQUIRE(by_one > 0);
			REQUIRE(by_one <= 1900);
		}
	}
	REQUIRE(found_scan_stage);
	cluster.Compare("SELECT i, count(*) OVER (PARTITION BY g) FROM " + files + filter);
	// These depend on the order of the files.
	cluster.Compare("SELECT * FROM " + files + filter, /*ordered=*/true);
	cluster.Compare("SELECT i, row_number() OVER () FROM " + files, /*ordered=*/true);
	cluster.Compare("SELECT count(*), sum(i) FROM (FROM " + files + " LIMIT 1700 OFFSET 1300)");
}

TEST_CASE("The user decides whether statements use a cluster (DSK-OPT-023)", "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	for (idx_t file = 0; file < 3; file++) {
		Run(coordinator, StringUtil::Format("COPY (SELECT range AS i, range %% 50 AS g FROM range(5000)) TO '%s'",
		                                    directory.Path(StringUtil::Format("%d.parquet", file))));
	}
	Run(coordinator, "CREATE VIEW numbers AS FROM '" + directory.Path("*.parquet") + "'");
	const auto is_distributed = [&](const string &query) {
		return StringUtil::Contains(StringUtil::Upper(Rows(*Run(coordinator, "EXPLAIN " + query))[0]), "EXCHANGE");
	};
	const string aggregate = "SELECT g, count(*) FROM numbers GROUP BY g";

	Run(coordinator, "SET duckskein_execution = 'off'");
	REQUIRE(!is_distributed(aggregate));

	// It is on by default.
	Run(coordinator, "RESET duckskein_execution");
	REQUIRE(is_distributed(aggregate));
	REQUIRE(is_distributed("FROM numbers"));
	REQUIRE(is_distributed("CREATE TABLE stored AS FROM numbers"));

	// Only one Worker would do something.
	const auto few = directory.Path("few");
	Run(coordinator, "COPY (FROM range(100)) TO '" + few + "' (FORMAT parquet)");
	const auto read_few = "SELECT count(*) FROM read_parquet('" + few + "') WHERE range > 5";
	REQUIRE(!is_distributed(read_few));
	Run(coordinator, "SET duckskein_execution = 'force'");
	REQUIRE(is_distributed(read_few));

	// Single unsplittable files (CSV or single-row-group Parquet) stay local in 'on' mode and use 1 Worker in 'force'.
	const auto single_csv = directory.Path("single.csv");
	const auto single_rg = directory.Path("single_rg.parquet");
	Run(coordinator, "SET duckskein_execution = 'off'");
	Run(coordinator, "SET threads = 1");
	Run(coordinator, "COPY (SELECT range AS i, range % 50 AS g FROM range(20000)) TO '" + single_csv + "' (HEADER)");
	Run(coordinator,
	    "COPY (SELECT range AS i, range % 50 AS g FROM range(20000)) TO '" + single_rg + "' (ROW_GROUP_SIZE 100000)");
	REQUIRE(GetText(coordinator, "SELECT count(DISTINCT row_group_id) FROM parquet_metadata('" + single_rg + "')") ==
	        "1");
	Run(coordinator, "RESET threads");
	Run(coordinator, "RESET duckskein_execution");
	for (const auto &path : {single_csv, single_rg}) {
		Run(coordinator, "RESET duckskein_execution");
		const auto scan_sql = "SELECT g, count(*) FROM '" + path + "' GROUP BY g";
		INFO(path);
		REQUIRE(!is_distributed(scan_sql));
		Run(coordinator, "SET duckskein_execution = 'force'");
		const auto forced_plan = Rows(*Run(coordinator, "EXPLAIN " + scan_sql))[0];
		INFO(forced_plan);
		REQUIRE(StringUtil::Contains(forced_plan, "Workers: 1"));
		REQUIRE(!StringUtil::Contains(forced_plan, "Workers: 3"));
		Run(coordinator, "RESET duckskein_execution");
		// Joined with a multi-file partitioned view, the query still distributes across 3 Workers.
		const auto join_sql = "SELECT count(*), sum(a.i) FROM numbers a JOIN '" + path + "' b USING (i)";
		REQUIRE(is_distributed(join_sql));
		cluster.Compare(join_sql);
	}
}

TEST_CASE("Relative exchange spool URIs resolve against the Coordinator working directory (DSK-EXCHANGE-009)",
          "[statements]") {
	TestCluster cluster;
	TestDirectory directory;
	auto &coordinator = cluster.Coordinator();
	for (idx_t file = 0; file < 3; file++) {
		Run(coordinator, StringUtil::Format("COPY (SELECT range AS i, range %% 50 AS g FROM range(2000)) TO '%s'",
		                                    directory.Path(StringUtil::Format("%d.parquet", file))));
	}
	const auto previous = std::filesystem::current_path();
	std::filesystem::current_path(directory.Path(""));
	try {
		Run(coordinator, "SET duckskein_exchange_mode = 'object_store'");
		Run(coordinator, "SET duckskein_exchange_spool_uri = 'rel_spool'");
		cluster.Compare("SELECT g, sum(i) FROM '" + directory.Path("*.parquet") + "' GROUP BY g");
		REQUIRE(std::filesystem::exists(directory.Path("rel_spool")));
		REQUIRE(std::filesystem::is_empty(directory.Path("rel_spool")));
	} catch (...) {
		std::filesystem::current_path(previous);
		throw;
	}
	std::filesystem::current_path(previous);
}

TEST_CASE("EXPLAIN shows the stages and runs nothing (DSK-IFACE-002, DSK-IFACE-010)", "[statements]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Run(connection, "CREATE TABLE stored (i BIGINT)");
	const auto target = fixture.directory.Path("target");
	const string statement =
	    GENERATE_COPY(as<string>(), "SELECT a, sum(i) FROM fact GROUP BY a", "INSERT INTO stored SELECT i FROM fact",
	                  "COPY fact TO '" + target + "' (FORMAT parquet, PER_THREAD_OUTPUT)");
	INFO(statement);
	const auto json = GetPlan(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + statement));
	const auto quoted = "'" + StringUtil::Replace(json, "'", "''") + "'";
	REQUIRE(GetText(connection, "SELECT json_valid(" + quoted + ")") == "true");
	REQUIRE_THAT(json, Contains("DUCKSKEIN_EXCHANGE") && Contains("\"Workers\": \"3\""));
	for (const auto *format : {"text", "html", "graphviz", "yaml", "mermaid"}) {
		REQUIRE_THAT(StringUtil::Lower(Rows(
		                 *fixture.cluster.RunDistributed("EXPLAIN (FORMAT " + string(format) + ") " + statement))[0]),
		             Contains("exchange"));
	}
	Run(connection, "SET duckskein_execution = 'off'");
	REQUIRE(GetText(connection, "SELECT count(*) FROM stored") == "0");
	REQUIRE(!std::filesystem::exists(target));
}

TEST_CASE("EXPLAIN shows what the EXECUTE of a prepared statement does (DSK-IFACE-002)", "[statements]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Run(connection, "PREPARE totals AS SELECT a, sum(i) FROM fact WHERE i < $1 GROUP BY a");
	REQUIRE_THAT(GetPlan(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) EXECUTE totals(5000)")),
	             Contains("DUCKSKEIN_EXCHANGE") && Contains("\"Workers\": \"3\""));
	REQUIRE(GetText(connection, "SELECT count(*) FROM duckskein_queries()") == "0");
	REQUIRE_THAT(Rows(*fixture.cluster.RunDistributed("EXPLAIN (ANALYZE, FORMAT json) EXECUTE totals(5000)"))[0],
	             Contains("\"Stage 0\": \"3 Workers"));

	// Statements that DuckDB does not plan again
	Run(connection, "SET duckskein_execution = 'on'");
	Run(connection, "CREATE TABLE names(id INTEGER, name VARCHAR)");
	Run(connection, "PREPARE add_name AS INSERT INTO names VALUES ($1, $2)");
	REQUIRE_THAT(GetPlan(*Run(connection, "EXPLAIN EXECUTE add_name(1, 'a')")), Contains("Insert"));
	REQUIRE(GetText(connection, "SELECT count(*) FROM names") == "0");
	Run(connection, "EXPLAIN ANALYZE EXECUTE add_name(1, 'a')");
	REQUIRE(GetText(connection, "SELECT name FROM names") == "a");
}
