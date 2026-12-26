#include "test_cluster.hpp"

#include "duckdb/common/local_file_system.hpp"

#include <algorithm>
#include <filesystem>
#include <future>
#include <mutex>
#include <thread>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

constexpr idx_t ROW_COUNT = 30000;

// A cluster with a view `source` of six files
class CopyFixture {
public:
	CopyFixture() {
		std::filesystem::create_directories(directory.Path("source"));
		for (idx_t file = 0; file < 6; file++) {
			Run(cluster.Coordinator(),
			    StringUtil::Format("COPY (SELECT range AS i, range %% 4 AS p, 'row ' || range AS s FROM range(%d, %d)) "
			                       "TO '%s'",
			                       file * ROW_COUNT / 6, (file + 1) * ROW_COUNT / 6,
			                       directory.Path(StringUtil::Format("source/%d.parquet", file))));
		}
		Run(cluster.Coordinator(), "CREATE VIEW source AS FROM '" + directory.Path("source/*.parquet") + "'");
	}

	string Target() const {
		return directory.Path("target");
	}
	// The files below a directory, by their paths
	vector<string> Files(const string &path) const {
		vector<string> files;
		if (std::filesystem::exists(path)) {
			for (const auto &entry : std::filesystem::recursive_directory_iterator(path)) {
				if (entry.is_regular_file()) {
					files.push_back(entry.path().string());
				}
			}
		}
		std::sort(files.begin(), files.end());
		return files;
	}
	string CopyTo(const string &options, const string &query = "FROM source") const {
		return "COPY (" + query + ") TO '" + Target() + "' (FORMAT parquet, " + options + ")";
	}
	bool WorkersWrite(const string &copy) {
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + copy))[0];
		return StringUtil::Contains(plan, "Distributed Copy") || StringUtil::Contains(plan, "DISTRIBUTED_COPY");
	}
	void CheckTarget() {
		const auto summary = [&](const string &from) {
			return GetText(cluster.Coordinator(),
			               "SELECT count(*), sum(i), count(DISTINCT s), sum(i * p) FROM " + from);
		};
		Run(cluster.Coordinator(), "SET duckskein_execution = 'off'");
		REQUIRE(summary("'" + Target() + "/**/*.parquet'") == summary("source"));
	}

	TestCluster cluster;
	TestDirectory directory;
};

// The local storage of another machine: files of `directory` are really in `other_directory`.
class OtherMachine : public LocalFileSystem {
public:
	OtherMachine(string directory_p, string other_directory_p)
	    : directory(std::move(directory_p)), other_directory(std::move(other_directory_p)) {
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		return LocalFileSystem::OpenFile(other_directory + path.substr(directory.size()), flags, opener);
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "OtherMachine";
	}

private:
	const string directory;
	const string other_directory;
};

// The storage of a process that is killed: it cannot delete anything any more.
class DyingMachine : public LocalFileSystem {
public:
	explicit DyingMachine(string directory_p) : directory(std::move(directory_p)) {
	}

	bool TryRemoveFile(const string &, optional_ptr<FileOpener>) override {
		return false;
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "DyingMachine";
	}

private:
	const string directory;
};

// Storage that creates files only after `may_open`, and says when the first one is asked for.
class SlowStorage : public LocalFileSystem {
public:
	SlowStorage(string directory_p, std::promise<void> &asked_p, std::shared_future<void> may_open_p)
	    : directory(std::move(directory_p)), asked(asked_p), may_open(std::move(may_open_p)) {
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		std::call_once(first, [this]() { asked.set_value(); });
		may_open.wait();
		return LocalFileSystem::OpenFile(path, flags, opener);
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "SlowStorage";
	}

private:
	const string directory;
	std::once_flag first;
	std::promise<void> &asked;
	const std::shared_future<void> may_open;
};

} // namespace

TEST_CASE("Workers write the files of a COPY to a directory (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	const auto rows = std::to_string(ROW_COUNT);
	string options;
	SECTION("One file per thread") {
		options = "PER_THREAD_OUTPUT";
	}
	SECTION("Partitions") {
		options = "PARTITION_BY (p)";
	}
	SECTION("Files of a limited size") {
		options = "FILE_SIZE_BYTES '20KB', ROW_GROUP_SIZE 2048";
	}
	SECTION("Names with an identifier that the user asked for") {
		options = "PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{uuid}'";
	}
	const auto copy = fixture.CopyTo(options);
	REQUIRE(fixture.WorkersWrite(copy));
	REQUIRE(fixture.Files(fixture.Target()).empty());
	REQUIRE(Rows(*fixture.cluster.RunDistributed(copy)) == vector<string> {rows});
	REQUIRE(fixture.Files(fixture.Target()).size() >= 3);
	fixture.CheckTarget();
}

TEST_CASE("Workers write files with the options of the user (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	// A value that has to be the same for all files, and the one of a local COPY
	struct Option {
		string option;
		string query;
	};
	const Option option = GENERATE(
	    Option {"FIELD_IDS {i: 101, p: 102, s: 103}", "SELECT DISTINCT name, field_id FROM parquet_schema('%s')"},
	    Option {"KV_METADATA {owner: 'x'}",
	            "SELECT key::VARCHAR, value::VARCHAR, count(DISTINCT file_name) = (SELECT count(*) FROM glob('%s')) "
	            "FROM parquet_kv_metadata('%s') GROUP BY ALL"},
	    Option {"PARQUET_VERSION 'V2'", "SELECT DISTINCT path_in_schema, encodings FROM parquet_metadata('%s')"},
	    Option {"COMPRESSION zstd, COMPRESSION_LEVEL 3", "SELECT DISTINCT compression FROM parquet_metadata('%s')"},
	    Option {"FILE_EXTENSION 'pq'", "SELECT DISTINCT parse_filename(file, false)[-3:] FROM glob('%s')"});
	INFO(option.option);
	const auto describe = [&]() {
		return Rows(*Run(connection, "SELECT * FROM (" +
		                                 StringUtil::Replace(option.query, "%s", fixture.Target() + "/*") +
		                                 ") ORDER BY ALL"));
	};
	const auto copy = fixture.CopyTo("PER_THREAD_OUTPUT, " + option.option);
	Run(connection, "SET duckskein_execution = 'off'");
	Run(connection, copy);
	const auto expected = describe();
	REQUIRE(!expected.empty());
	std::filesystem::remove_all(fixture.Target());

	REQUIRE(fixture.WorkersWrite(copy));
	fixture.cluster.RunDistributed(copy);
	REQUIRE(describe() == expected);
	REQUIRE(GetText(connection, "SELECT count(*) FROM read_parquet('" + fixture.Target() + "/*')") ==
	        std::to_string(ROW_COUNT));
}

TEST_CASE("Workers write the rows of any query (DSK-WRITE-009, DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	if (GENERATE(false, true)) {
		Run(connection, "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path("spool") + "'");
	}
	const string query =
	    GENERATE("SELECT p AS k, count(*) AS c, max(i) AS x FROM source GROUP BY p",
	             "SELECT s.p AS k, s.i, t.s FROM source s JOIN source t ON s.i = t.i WHERE t.p = 1",
	             "SELECT p AS k, i FROM source WHERE i < 0", "SELECT p AS k, i FROM source ORDER BY i DESC LIMIT 5");
	const string options = GENERATE("PER_THREAD_OUTPUT", "PARTITION_BY (k), WRITE_PARTITION_COLUMNS");
	INFO(query << " with " << options);
	const auto rows = [&](const string &from) {
		Run(connection, "SET duckskein_execution = 'off'");
		return Rows(*Run(connection, "SELECT * FROM (" + from + ") ORDER BY ALL"));
	};
	const auto expected = rows(query);
	Run(connection, "BEGIN");
	REQUIRE(Rows(*fixture.cluster.RunDistributed(fixture.CopyTo(options, query))) ==
	        vector<string> {std::to_string(expected.size())});
	Run(connection, "COMMIT");
	// Without rows, there are no partitions, but one file with the columns.
	const bool has_files = !expected.empty() || options == "PER_THREAD_OUTPUT";
	REQUIRE(fixture.Files(fixture.Target()).empty() != has_files);
	if (has_files) {
		REQUIRE(rows("FROM read_parquet('" + fixture.Target() + "/**/*.parquet', hive_partitioning = false)") ==
		        expected);
	}
}

TEST_CASE("The Coordinator writes what has to be in one piece (DSK-WRITE-017)", "[copy]") {
	CopyFixture fixture;
	string options;
	string query = "FROM source";
	SECTION("Names that several Workers would use") {
		options = "PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{i}'";
	}
	SECTION("Files that follow the order of the rows") {
		options = "FILE_SIZE_BYTES '20KB', ROW_GROUP_SIZE 2048";
		query += " ORDER BY s";
	}
	SECTION("Files that the same COPY must find again") {
		options = "PER_THREAD_OUTPUT, OVERWRITE_OR_IGNORE";
		// The second COPY replaces the files of the first one, if it writes as many.
		Run(fixture.cluster.Coordinator(), "SET threads = 1");
		fixture.cluster.RunDistributed(fixture.CopyTo(options));
	}
	SECTION("Statistics of the files") {
		options = "PER_THREAD_OUTPUT, RETURN_STATS";
	}
	const auto copy = fixture.CopyTo(options, query);
	REQUIRE(!fixture.WorkersWrite(copy));
	fixture.cluster.RunDistributed(copy);
	fixture.CheckTarget();
}

TEST_CASE("A COPY to one file keeps the order of the rows (DSK-WRITE-017)", "[copy]") {
	CopyFixture fixture;
	auto &cluster = fixture.cluster;
	const auto file = fixture.directory.Path("target.parquet");
	REQUIRE(Rows(*cluster.RunDistributed("COPY source TO '" + file + "'")) ==
	        vector<string> {std::to_string(ROW_COUNT)});
	Run(cluster.Coordinator(), "SET duckskein_execution = 'off'");
	REQUIRE(Rows(*Run(cluster.Coordinator(), "FROM '" + file + "'")) ==
	        Rows(*Run(cluster.Coordinator(), "FROM source")));
}

TEST_CASE("A distributed COPY returns the names of its files (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	auto result = fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, RETURN_FILES"));
	vector<string> files;
	for (const auto &row : *result) {
		REQUIRE(row.GetValue<idx_t>(0) == ROW_COUNT);
		const auto list = row.GetBaseValue(1);
		for (const auto &file : ListValue::GetChildren(list)) {
			files.push_back(file.GetValue<string>());
		}
	}
	std::sort(files.begin(), files.end());
	REQUIRE(files.size() >= 3);
	REQUIRE(files == fixture.Files(fixture.Target()));
}

TEST_CASE("A distributed COPY treats files in the directory like a local one (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	const auto old_file = fixture.directory.Path("target/old.parquet");
	std::filesystem::create_directories(fixture.Target());
	Run(fixture.cluster.Coordinator(), "COPY (SELECT 1 AS i, 1 AS p, 'old' AS s) TO '" + old_file + "'");

	SECTION("It fails") {
		const auto error = fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT"));
		REQUIRE_THAT(error, Catch::Matchers::Contains("is not empty! Enable OVERWRITE option"));
		REQUIRE(fixture.Files(fixture.Target()) == vector<string> {old_file});
	}
	SECTION("OVERWRITE deletes them") {
		fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE"));
		REQUIRE(!std::filesystem::exists(old_file));
		fixture.CheckTarget();
	}
	SECTION("OVERWRITE deletes them only when the new files are complete") {
		const auto last = std::to_string(ROW_COUNT - 1);
		fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE",
		                                               "SELECT i, p, CASE WHEN i = " + last +
		                                                   " THEN error('the last row') ELSE s END AS s FROM source"));
		REQUIRE(fixture.Files(fixture.Target()) == vector<string> {old_file});
	}
	SECTION("OVERWRITE can replace the files that it reads") {
		std::filesystem::remove(old_file);
		fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT"));
		const auto files = fixture.Files(fixture.Target());
		fixture.cluster.RunDistributed(
		    fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE", "FROM '" + fixture.Target() + "/*.parquet'"));
		for (const auto &file : files) {
			REQUIRE(!std::filesystem::exists(file));
		}
		fixture.CheckTarget();
	}
	SECTION("APPEND keeps them") {
		fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, APPEND"));
		REQUIRE(std::filesystem::exists(old_file));
		std::filesystem::remove(old_file);
		fixture.CheckTarget();
	}
}

TEST_CASE("A distributed COPY that fails leaves nothing behind (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	// Only the last Worker meets the row with the error. The others may have finished.
	const auto last = std::to_string(ROW_COUNT - 1);
	string options;
	SECTION("One file per thread") {
		options = "PER_THREAD_OUTPUT";
	}
	SECTION("Partitions") {
		options = "PARTITION_BY (p)";
	}
	const auto error = fixture.cluster.FailDistributed(fixture.CopyTo(
	    options, "SELECT i, p, CASE WHEN i = " + last + " THEN error('the last row') ELSE s END AS s FROM source"));
	REQUIRE_THAT(error, Catch::Matchers::Contains("the last row"));
	REQUIRE(!std::filesystem::exists(fixture.Target()));

	fixture.cluster.RunDistributed(fixture.CopyTo(options));
	fixture.CheckTarget();
}

TEST_CASE("Workers must write to storage that the Coordinator can see (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	const auto other_machine = fixture.directory.Path("other machine");
	std::filesystem::create_directories(other_machine);
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<OtherMachine>(fixture.Target(), other_machine));

	REQUIRE_THAT(fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT")),
	             Catch::Matchers::Contains("FILE_NOT_FOUND"));
	REQUIRE(!fixture.Files(other_machine).empty());
	REQUIRE(!std::filesystem::exists(fixture.Target()));
}

TEST_CASE("A distributed COPY that fails keeps the directories of others (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	const vector<string> partitions {"p=0", "p=1/nested"};
	for (const auto &partition : partitions) {
		std::filesystem::create_directories(fixture.directory.Path("target/" + partition));
	}
	const auto last = std::to_string(ROW_COUNT - 1);
	const auto error = fixture.cluster.FailDistributed(
	    fixture.CopyTo("PARTITION_BY (p), APPEND", "SELECT i, p, CASE WHEN i = " + last +
	                                                   " THEN error('the last row') ELSE s END AS s FROM source"));
	REQUIRE_THAT(error, Catch::Matchers::Contains("the last row"));
	REQUIRE(fixture.Files(fixture.Target()).empty());
	for (const auto &partition : partitions) {
		REQUIRE(std::filesystem::exists(fixture.directory.Path("target/" + partition)));
	}
}

TEST_CASE("A distributed COPY that is stopped leaves nothing behind (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Connection observer(fixture.cluster.Instance(0));
	// Each Worker writes its first rows at once, but the join has far too many to finish.
	const auto copy = fixture.CopyTo("PER_THREAD_OUTPUT, ROW_GROUP_SIZE 2048, FILE_SIZE_BYTES '1MB'",
	                                 "SELECT x.i, y.s FROM source x JOIN source y USING (p) JOIN source z USING (p)");
	Run(connection, "SET duckskein_execution = 'force'");
	BackgroundQuery running(connection, copy);
	while (running.IsRunning() && fixture.Files(fixture.Target()).size() < 6) {
		std::this_thread::yield();
	}
	string expected;
	SECTION("By the user") {
		connection.Interrupt();
		expected = "Interrupted";
	}
	SECTION("By its id") {
		const auto query_id = GetText(observer, "SELECT query_id FROM duckskein_queries()");
		Run(observer, "CALL duckskein_cancel_query('" + query_id + "')");
		expected = "Interrupted";
	}
	SECTION("Because a Worker is lost") {
		Connection remote(fixture.cluster.Instance(1));
		Run(remote, "CALL duckskein_stop_worker()");
		expected = "WORKER_LOST";
	}
	REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains(expected));
	// The other Workers may still be deleting their files when the statement ends.
	while (GetText(observer, "SELECT sum(active_queries) FROM duckskein_workers()") != "0") {
	}
	REQUIRE(fixture.Files(fixture.Target()).empty());
	fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT"));
	fixture.CheckTarget();
}

TEST_CASE("The files of a lost Worker are deleted from a directory with other files (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Connection observer(fixture.cluster.Instance(0));
	// The directory stays because of it.
	const auto old_file = fixture.directory.Path("target/old.parquet");
	std::filesystem::create_directories(fixture.Target());
	Run(connection, "COPY (SELECT 1 AS i, 1 AS p, 'old' AS s) TO '" + old_file + "'");
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<DyingMachine>(fixture.Target()));

	string options;
	SECTION("Default names") {
		options = "PER_THREAD_OUTPUT";
	}
	SECTION("Names of the user") {
		options = "PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{uuid}'";
	}
	SECTION("Partitions") {
		options = "PARTITION_BY (p)";
	}
	const auto copy =
	    fixture.CopyTo(options + ", OVERWRITE, ROW_GROUP_SIZE 2048",
	                   "SELECT x.i, y.p, y.s FROM source x JOIN source y USING (p) JOIN source z USING (p)");
	Run(connection, "SET duckskein_execution = 'force'");
	BackgroundQuery running(connection, copy);
	while (running.IsRunning() && fixture.Files(fixture.Target()).size() < 5) {
		std::this_thread::yield();
	}
	Connection remote(fixture.cluster.Instance(1));
	Run(remote, "CALL duckskein_stop_worker()");
	REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains("WORKER_LOST"));
	// Empty directories of partitions may be left, as the directory is older than the statement.
	REQUIRE(fixture.Files(fixture.Target()) == vector<string> {old_file});
}

TEST_CASE("A lost Worker deletes the files that it creates after the others have stopped (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	std::promise<void> asked;
	std::promise<void> may_open;
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<SlowStorage>(fixture.Target(), asked, may_open.get_future().share()));
	string copy;
	bool existed = true;
	SECTION("Files with rows") {
		copy = fixture.CopyTo("PARTITION_BY (p)");
	}
	SECTION("The file of a Worker without rows, which DuckDB creates at the end") {
		copy = fixture.CopyTo("PER_THREAD_OUTPUT", "FROM source WHERE hash(i) = 0");
	}
	SECTION("In a directory that the statement has created") {
		copy = fixture.CopyTo("PER_THREAD_OUTPUT", "FROM source WHERE hash(i) = 0");
		existed = false;
	}
	if (existed) {
		std::filesystem::create_directories(fixture.Target());
	}
	Run(connection, "SET duckskein_execution = 'force'");
	BackgroundQuery running(connection, copy);
	asked.get_future().wait();
	Connection remote(fixture.cluster.Instance(1));
	BackgroundQuery stopping(remote, "CALL duckskein_stop_worker()");
	REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains("WORKER_LOST"));
	may_open.set_value();
	// waits for the end of the query on the Worker
	REQUIRE(stopping.WaitForError().empty());
	REQUIRE(fixture.Files(fixture.Target()).empty());
	REQUIRE(std::filesystem::exists(fixture.Target()) == existed);
}

TEST_CASE("The key of an encrypted COPY stays on the Coordinator (DSK-WRITE-019)", "[copy]") {
	CopyFixture fixture;
	const string refusal = "the keys of an encrypted file are only known to the Coordinator";
	Run(fixture.cluster.Coordinator(), "PRAGMA add_parquet_key('key', '0123456789012345')");
	const auto error =
	    fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, ENCRYPTION_CONFIG {footer_key: 'key'}"));
	REQUIRE_THAT(error, Catch::Matchers::Contains(refusal));

	// The crypto library of DuckDB itself is only good enough for tests.
	Run(fixture.cluster.Coordinator(), "SET GLOBAL force_mbedtls_unsafe = true");
	Run(fixture.cluster.Coordinator(), "SET duckskein_execution = 'on'");
	Run(fixture.cluster.Coordinator(), fixture.CopyTo("PER_THREAD_OUTPUT, ENCRYPTION_CONFIG {footer_key: 'key'}"));
	REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM read_parquet('" + fixture.Target() +
	                                                   "/*.parquet', encryption_config = {footer_key: 'key'})") ==
	        std::to_string(ROW_COUNT));
	const auto unreadable = fixture.cluster.Coordinator().Query("FROM '" + fixture.Target() + "/*.parquet'");
	REQUIRE(unreadable->HasError());

	Run(fixture.cluster.Coordinator(), "CREATE TABLE loaded AS FROM source LIMIT 0");
	const auto load = "COPY loaded FROM '" + fixture.Target() +
	                  "/*.parquet' (FORMAT parquet, ENCRYPTION_CONFIG {footer_key_value: '0123456789012345'})";
	REQUIRE_THAT(fixture.cluster.FailDistributed(load), Catch::Matchers::Contains(refusal));
	Run(fixture.cluster.Coordinator(), "SET duckskein_execution = 'on'");
	Run(fixture.cluster.Coordinator(), load);
	REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM loaded") == std::to_string(ROW_COUNT));
}

TEST_CASE("A distributed COPY joining a Coordinator table prepares its directory before Workers start (DSK-WRITE-016)",
          "[copy]") {
	CopyFixture fixture;
	auto &coordinator = fixture.cluster.Coordinator();
	Run(coordinator, "CREATE TABLE local_filter AS SELECT i % 5 AS p FROM range(5) r(i)");

	SECTION("OVERWRITE preserves all newly written Worker files") {
		const auto old_file = fixture.directory.Path("target/old.parquet");
		std::filesystem::create_directories(fixture.Target());
		Run(coordinator, "COPY (SELECT 1 AS i, 1 AS p, 'old' AS s) TO '" + old_file + "'");
		const auto copy = fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE",
		                                 "SELECT source.i, source.p, source.s FROM source JOIN local_filter USING (p)");
		REQUIRE(fixture.WorkersWrite(copy));
		for (int round = 0; round < 5; round++) {
			fixture.cluster.RunDistributed(copy);
			REQUIRE(!std::filesystem::exists(old_file));
			fixture.CheckTarget();
		}
	}
	SECTION("Failed COPY into a new directory with trailing slash cleans up the directory") {
		const auto target_slash = fixture.directory.Path("new_trailing") + "/";
		const auto copy = "COPY (SELECT source.i, source.p, CASE WHEN source.i = 500 THEN error('boom') ELSE source.s "
		                  "END AS s FROM source JOIN local_filter USING (p)) TO '" +
		                  target_slash + "' (FORMAT parquet, PER_THREAD_OUTPUT)";
		REQUIRE_THAT(fixture.cluster.FailDistributed(copy), Catch::Matchers::Contains("boom"));
		REQUIRE(!std::filesystem::exists(fixture.directory.Path("new_trailing")));
	}
}
