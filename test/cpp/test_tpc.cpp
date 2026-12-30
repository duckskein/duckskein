#include "test_cluster.hpp"

#include "duckdb/common/local_file_system.hpp"

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// Writes the tables of a benchmark to Parquet files, several per table if it is large, and makes views of them.
void ExportTables(TestCluster &cluster, const TestDirectory &directory, const string &generate) {
	DuckDB generator(nullptr);
	Connection source(generator);
	Run(source, generate);
	auto tables = Run(source, "SELECT table_name, estimated_size FROM duckdb_tables() ORDER BY table_name");
	for (const auto &row : *tables) {
		const auto table = row.GetValue<string>(0);
		const auto path = directory.Path(table);
		LocalFileSystem().CreateDirectory(path);
		const auto files = row.GetValue<idx_t>(1) > 100 ? 6 : 1;
		Run(source, "CREATE TABLE numbered AS SELECT *, row_number() OVER () AS number FROM " + table);
		for (idx_t file = 0; file < files; file++) {
			Run(source, StringUtil::Format("COPY (SELECT * EXCLUDE (number) FROM numbered WHERE number %% %d = %d "
			                               "ORDER BY number) TO '%s/%d.parquet'",
			                               files, file, path, file));
		}
		Run(source, "DROP TABLE numbered");
		Run(cluster.Coordinator(), "CREATE VIEW " + table + " AS FROM '" + path + "/*.parquet'");
	}
}

// `ordered`: whether the ORDER BY of the queries leaves no choice
void CompareQueries(TestCluster &cluster, const string &list, bool ordered) {
	auto queries = Run(cluster.Coordinator(), list);
	for (const auto &row : *queries) {
		INFO("query " << row.GetValue<int32_t>(0));
		cluster.Compare(row.GetValue<string>(1), ordered);
	}
}

void CheckDistributedPlans(TestCluster &cluster, const string &list, idx_t min_distributed_queries) {
	Run(cluster.Coordinator(), "SET duckskein_execution = 'on'");
	auto queries = Run(cluster.Coordinator(), list);
	idx_t distributed = 0;
	vector<int32_t> local_queries;
	for (const auto &row : *queries) {
		const auto query_nr = row.GetValue<int32_t>(0);
		const auto plan = Rows(*Run(cluster.Coordinator(), "EXPLAIN " + row.GetValue<string>(1)))[0];
		if (StringUtil::Contains(plan, "Exchange:") && StringUtil::Contains(plan, "Workers: 3")) {
			distributed++;
		} else {
			local_queries.push_back(query_nr);
		}
	}
	UNSCOPED_INFO("distributed=" << distributed << ", non-3-worker=" << local_queries.size());
	REQUIRE(distributed >= min_distributed_queries);
}

} // namespace

TEST_CASE("Distributed TPC-H gives the results of a local run (DSK-DIFF-004)", "[tpch]") {
	TestCluster cluster;
	TestDirectory directory;
	ExportTables(cluster, directory, "CALL dbgen(sf = 0.05)");
	SECTION("rows go through the network") {
		// Every query runs on all Workers, and the keys of selective joins filter the scans of other stages.
		CheckDistributedPlans(cluster, "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr", 22);
		for (const int32_t query_nr : {5, 7, 8, 9, 18, 21}) {
			const auto sql =
			    GetText(cluster.Coordinator(),
			            StringUtil::Format("SELECT query FROM tpch_queries() WHERE query_nr = %d", query_nr));
			const auto analyze = Rows(*cluster.RunDistributed("EXPLAIN ANALYZE " + sql))[0];
			INFO("TPC-H Q" << query_nr << "\n" << analyze);
			REQUIRE(StringUtil::Contains(analyze, "Runtime Filter 0"));
		}
	}
	SECTION("rows go through files") {
		Run(cluster.Coordinator(), "SET duckskein_exchange_mode = 'object_store'");
		Run(cluster.Coordinator(), "SET duckskein_exchange_spool_uri = '" + directory.Path("spool") + "'");
	}
	SECTION("little credit") {
		Run(cluster.Coordinator(), "SET duckskein_exchange_credit_bytes = 1048576");
	}
	CompareQueries(cluster, "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr", /*ordered=*/true);
}

TEST_CASE("Distributed TPC-DS gives the results of a local run (DSK-DIFF-004)", "[tpcds]") {
	TestCluster cluster;
	TestDirectory directory;
	ExportTables(cluster, directory, "CALL dsdgen(sf = 0.02)");
	CheckDistributedPlans(cluster, "SELECT query_nr, query FROM tpcds_queries() ORDER BY query_nr", 95);
	CompareQueries(cluster, "SELECT query_nr, query FROM tpcds_queries() ORDER BY query_nr", /*ordered=*/true);

	// Some queries with many stages, unions, grouping sets and windows
	Run(cluster.Coordinator(), "SET duckskein_exchange_mode = 'object_store'");
	Run(cluster.Coordinator(), "SET duckskein_exchange_spool_uri = '" + directory.Path("spool") + "'");
	CompareQueries(cluster,
	               "SELECT query_nr, query FROM tpcds_queries() "
	               "WHERE query_nr IN (1, 5, 12, 18, 36, 38, 51, 87, 97) ORDER BY query_nr",
	               /*ordered=*/true);
}
