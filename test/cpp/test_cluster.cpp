#include "test_cluster.hpp"

#include "duckdb/common/types/uuid.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <filesystem>
#include <map>
#include <regex>

namespace duckdb {
namespace duckskein {

unique_ptr<QueryResult> Run(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	INFO(sql);
	if (result->HasError()) {
		FAIL(result->GetError());
	}
	return result;
}

vector<string> Rows(QueryResult &result) {
	vector<string> rows;
	for (const auto &row : result) {
		string text;
		for (idx_t column = 0; column < result.ColumnCount(); column++) {
			text += (column == 0 ? "" : " | ") + row.GetBaseValue(column).ToString();
		}
		rows.push_back(std::move(text));
	}
	return rows;
}

string GetText(Connection &connection, const string &sql) {
	const auto rows = Rows(*Run(connection, sql));
	INFO(sql);
	REQUIRE(rows.size() == 1);
	return rows[0];
}

string GetPlan(QueryResult &explained) {
	return explained.Collection().GetValue(1, 0).ToString();
}

BackgroundQuery::BackgroundQuery(Connection &connection_p, const string &sql)
    : connection(connection_p),
      result(std::async(std::launch::async, [this, sql]() { return connection.Query(sql); })) {
}

BackgroundQuery::~BackgroundQuery() {
	while (result.valid() && IsRunning()) {
		connection.Interrupt();
	}
}

TestDirectory::TestDirectory()
    : path((std::filesystem::canonical(std::filesystem::temp_directory_path()) /
            ("duckskein_" + UUID::ToString(UUID::GenerateRandomUUID())))
               .string()) {
	std::filesystem::create_directories(path);
}

TestDirectory::~TestDirectory() {
	std::error_code ignored;
	std::filesystem::remove_all(path, ignored);
}

TestCluster::TestCluster(idx_t workers, idx_t threads, const TransportSettings &transport) {
	for (idx_t i = 0; i < workers; i++) {
		DBConfig config;
		config.SetOptionByName("threads", Value::UBIGINT(threads));
		instances.push_back(make_uniq<DuckDB>(nullptr, &config));
		instances.back()->LoadStaticExtension<DuckskeinExtension>();
		Connection connection(*instances.back());
		Run(connection, "SET GLOBAL duckskein_tls_cert_path = '" + transport.tls_cert_path + "'");
		Run(connection, "SET GLOBAL duckskein_tls_key_path = '" + transport.tls_key_path + "'");
		Run(connection, "SET GLOBAL duckskein_tls_ca_path = '" + transport.tls_ca_path + "'");
		endpoints.push_back(GetText(connection, "CALL duckskein_start_worker('127.0.0.1:0')"));
	}
	coordinator = make_uniq<Connection>(*instances[0]);
	Run(*coordinator, "CALL duckskein_create_cluster('test')");
	for (idx_t i = 1; i < workers; i++) {
		Run(*coordinator, "CALL duckskein_add_worker('test', '" + endpoints[i] + "')");
	}
}

unique_ptr<QueryResult> TestCluster::RunDistributed(const string &sql) {
	Run(*coordinator, "SET duckskein_execution = 'force'");
	return Run(*coordinator, sql);
}

string TestCluster::FailDistributed(const string &sql) {
	Run(*coordinator, "SET duckskein_execution = 'force'");
	const auto result = coordinator->Query(sql);
	INFO(sql);
	REQUIRE(result->HasError());
	return result->GetError();
}

void TestCluster::Compare(const string &sql, bool ordered) {
	Run(*coordinator, "SET duckskein_execution = 'off'");
	auto local = Run(*coordinator, sql);
	auto distributed = RunDistributed(sql);
	INFO(sql);
	REQUIRE(distributed->GetNames() == local->GetNames());
	REQUIRE(distributed->GetTypes() == local->GetTypes());
	auto expected = Rows(*local);
	auto actual = Rows(*distributed);
	if (!ordered) {
		std::sort(expected.begin(), expected.end());
		std::sort(actual.begin(), actual.end());
	}
	REQUIRE(actual == expected);
}

void TestTables::Create(const string &name, idx_t rows, const string &columns, idx_t files) {
	for (idx_t file = 0; file < files; file++) {
		Run(cluster.Coordinator(),
		    StringUtil::Format("COPY (SELECT %s FROM range(%d) r(i) WHERE i %% %d = %d) TO '%s'", columns, rows, files,
		                       file, directory.Path(name + "_" + std::to_string(file) + ".parquet")));
	}
	Run(cluster.Coordinator(), "CREATE VIEW " + name + " AS FROM '" + directory.Path(name + "_*.parquet") + "'");
}

string TestTables::Analyze(const string &query) {
	auto text = Rows(*cluster.RunDistributed("EXPLAIN (ANALYZE, FORMAT json) " + query))[0];
	std::replace(text.begin(), text.end(), '\n', ' ');
	return text;
}

vector<idx_t> TestTables::RowsSent(const string &query) {
	const auto text = Analyze(query);
	UNSCOPED_INFO(text);
	std::map<idx_t, idx_t> rows;
	const std::regex stage("\"Stage (\\d+)\": \"[^,\"]*, (\\d+) rows");
	for (auto match = std::sregex_iterator(text.begin(), text.end(), stage); match != std::sregex_iterator(); ++match) {
		rows[std::stoull((*match)[1])] = std::stoull((*match)[2]);
	}
	vector<idx_t> result;
	for (const auto &entry : rows) {
		result.push_back(entry.second);
	}
	return result;
}

QueryFixture::QueryFixture() {
	Write("fact", 6,
	      "SELECT i, i %% 13 AS a, i %% 7 AS b, CASE WHEN i %% 11 <> 0 THEN i %% 101 END AS n, "
	      "'s' || i %% 50 AS s, (i * 37 %% 1000)::DECIMAL(10, 2) AS d, [i, i + 1] AS l, "
	      "{'x': i %% 3, 'y': 'v' || i %% 5} AS st, TIMESTAMP '2020-01-01' + INTERVAL (i) MINUTE AS ts "
	      "FROM range(%d * 2000, %d * 2000 + 2000) r(i)");
	Write("dim", 3,
	      "SELECT i AS k, 'name' || i AS name, i %% 4 AS category, "
	      "TIMESTAMP '2020-01-01' + INTERVAL (i * 100) MINUTE AS since FROM range(%d * 40, %d * 40 + 40) r(i)");
	Write("small", 1, "SELECT i AS k, i * 10 AS v FROM range(%d, %d + 5) r(i)");
}

void QueryFixture::Write(const string &name, idx_t files, const string &query) {
	for (idx_t file = 0; file < files; file++) {
		Run(cluster.Coordinator(), "COPY (" + StringUtil::Format(query, file, file) + ") TO '" +
		                               directory.Path(name + "_" + std::to_string(file) + ".parquet") + "'");
	}
	Run(cluster.Coordinator(), "CREATE VIEW " + name + " AS FROM " + Files(name));
}

void QueryFixture::CompareAll(const vector<string> &queries, bool ordered) {
	for (const auto &query : queries) {
		cluster.Compare(query, ordered);
	}
}

} // namespace duckskein
} // namespace duckdb
