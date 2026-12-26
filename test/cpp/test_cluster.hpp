#pragma once

#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckskein/common/settings.hpp"

#include <future>

namespace duckdb {
namespace duckskein {

// Runs a statement that has to succeed.
unique_ptr<QueryResult> Run(Connection &connection, const string &sql);

// The rows of a result as text
vector<string> Rows(QueryResult &result);

// The result of a statement that returns one value
string GetText(Connection &connection, const string &sql);

// What EXPLAIN returns for a statement, without the kind of the plan
string GetPlan(QueryResult &explained);

// A statement that runs while the test goes on. It is interrupted at the latest when the test ends.
class BackgroundQuery {
public:
	BackgroundQuery(Connection &connection, const string &sql);
	~BackgroundQuery();

	bool IsRunning() const {
		return result.wait_for(std::chrono::seconds(0)) != std::future_status::ready;
	}
	bool EndsWithin(std::chrono::seconds limit) const {
		return result.wait_for(limit) == std::future_status::ready;
	}
	// Waits for the end of the statement, and returns its error, or an empty string if it has none.
	string WaitForError() {
		const auto ended = result.get();
		return ended->HasError() ? ended->GetError() : string();
	}

private:
	Connection &connection;
	std::future<unique_ptr<QueryResult>> result;
};

// A directory that is deleted at the end of the test
class TestDirectory {
public:
	TestDirectory();
	~TestDirectory();

	string Path(const string &name = "") const {
		return name.empty() ? path : path + "/" + name;
	}

private:
	string path;
};

// Several database instances in this process, each with a Worker. The first one is the Coordinator.
class TestCluster {
public:
	explicit TestCluster(idx_t workers = 3, idx_t threads = 2, const TransportSettings &transport = {});

	Connection &Coordinator() {
		return *coordinator;
	}
	DuckDB &Instance(idx_t worker) {
		return *instances[worker];
	}
	const string &Endpoint(idx_t worker) const {
		return endpoints[worker];
	}

	// Closes the database of a Worker. It stays open while it is still in use.
	void Close(idx_t worker) {
		instances[worker].reset();
	}

	// Runs a query on the cluster and checks that a local run gives the same rows.
	void Compare(const string &sql, bool ordered = false);
	// Runs the statement on the cluster.
	unique_ptr<QueryResult> RunDistributed(const string &sql);
	// Returns the message of the error that the statement fails with on the cluster.
	string FailDistributed(const string &sql);

private:
	vector<unique_ptr<DuckDB>> instances;
	vector<string> endpoints;
	unique_ptr<Connection> coordinator;
};

// A cluster with views of files, to see which rows go through the exchanges
class TestTables {
public:
	// Creates a view of `files` files with the rows 0 to `rows` - 1. The columns are expressions of `i`.
	void Create(const string &name, idx_t rows, const string &columns, idx_t files = 3);

	TestCluster &Cluster() {
		return cluster;
	}
	const TestDirectory &Directory() const {
		return directory;
	}

	// What EXPLAIN ANALYZE says about a run on the cluster, in one line
	string Analyze(const string &query);
	// The number of rows that each stage has sent. A stage has a higher number than those that it reads from.
	vector<idx_t> RowsSent(const string &query);

private:
	TestCluster cluster;
	TestDirectory directory;
};

// A cluster with the views `fact` (six files), `dim` (three files) and `small` (one file, which every Worker reads)
class QueryFixture {
public:
	QueryFixture();

	string Files(const string &name) const {
		return "'" + directory.Path(name + "_*.parquet") + "'";
	}
	// Compares the results of the queries with those of a local run.
	void CompareAll(const vector<string> &queries, bool ordered = false);

	TestCluster cluster;
	TestDirectory directory;

private:
	void Write(const string &name, idx_t files, const string &query);
};

} // namespace duckskein
} // namespace duckdb
