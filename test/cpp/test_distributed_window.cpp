#include "test_cluster.hpp"

#include "duckdb/planner/expression/bound_parameter_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/execution/window_exchange.hpp"

#include <cmath>
#include <filesystem>
#include <limits>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

string CoordinatorPlanPrefix(const string &plan) {
	const auto pos = plan.find("DUCKSKEIN_EXCHANGE");
	return pos == string::npos ? plan : plan.substr(0, pos);
}

vector<vector<Value>> CollectRows(const ColumnDataCollection &coll, Allocator &allocator) {
	vector<vector<Value>> out;
	ColumnDataScanState state;
	coll.InitializeScan(state);
	DataChunk chunk;
	coll.InitializeScanChunk(allocator, chunk);
	while (coll.Scan(state, chunk)) {
		for (idx_t r = 0; r < chunk.size(); r++) {
			vector<Value> row;
			row.reserve(chunk.ColumnCount());
			for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
				row.push_back(chunk.GetValue(c, r));
			}
			out.push_back(std::move(row));
		}
	}
	return out;
}

} // namespace

TEST_CASE("Distributed Class A whole-table aggregate windows (DSK-OPT-030)", "[window]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();

	const string whole_table =
	    "SELECT i, sum(i) OVER (), count(*) OVER (), count(n) OVER (), avg(d) OVER (), min(s) OVER (), max(s) OVER () "
	    "FROM fact";
	const auto plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + whole_table))[0];
	INFO(plan);
	REQUIRE(StringUtil::Contains(plan, "MATERIALIZED"));
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(plan), "WINDOW"));

	fixture.CompareAll({
	    whole_table,
	    // With FILTER clause.
	    "SELECT i, sum(i) FILTER (WHERE a > 5) OVER (), count(*) FILTER (WHERE n IS NOT NULL) OVER () FROM fact",
	    // All NULLs.
	    "SELECT i, sum(CASE WHEN i >= 0 THEN NULL::BIGINT END) OVER (), "
	    "avg(CASE WHEN i >= 0 THEN NULL::DOUBLE END) OVER (), count(CASE WHEN i >= 0 THEN NULL::INT END) OVER () "
	    "FROM fact WHERE i < 1000",
	    // Empty input returns 0 rows.
	    "SELECT i, sum(i) OVER (), count(*) OVER () FROM fact WHERE i < 0",
	    // Used inside expression & downstream aggregate.
	    "SELECT a, round(sum(i / total_i), 10) FROM (SELECT a, i, sum(i) OVER ()::DOUBLE AS total_i FROM fact) "
	    "GROUP BY a",
	});

	SECTION("Class A preserves insertion order across multi-file Parquet") {
		Run(connection, "SET preserve_insertion_order = true");
		const string lim_sql = "SELECT i, sum(i) OVER () FROM fact LIMIT 10";
		const auto lim_plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + lim_sql))[0];
		INFO(lim_plan);
		REQUIRE_FALSE(StringUtil::Contains(lim_plan, "STREAMING_LIMIT"));
		fixture.cluster.Compare(lim_sql, /*ordered=*/true);
		fixture.cluster.Compare("SELECT i, sum(i) OVER () FROM fact", /*ordered=*/true);
		fixture.cluster.Compare("SELECT i, sum(i) OVER (), ntile(4) OVER () FROM fact", /*ordered=*/true);
		// Also verify ordered scalar BROADCAST works with spooled exchanges.
		const auto spool = fixture.directory.Path("class_a_spool");
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + spool + "'");
		fixture.cluster.Compare(lim_sql, /*ordered=*/true);
		REQUIRE(std::filesystem::is_empty(spool));
	}
}

TEST_CASE("Distributed Class B unpartitioned prefix, ranking, and running-aggregate windows (DSK-OPT-030)",
          "[window]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();

	const string ranking_sql =
	    "SELECT i, a, row_number() OVER (ORDER BY a, i), rank() OVER (ORDER BY a), "
	    "dense_rank() OVER (ORDER BY a), ntile(7) OVER (ORDER BY a, i), "
	    "percent_rank() OVER (ORDER BY a), cume_dist() OVER (ORDER BY a) FROM fact ORDER BY a, i";
	const auto plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + ranking_sql))[0];
	INFO(plan);
	REQUIRE(StringUtil::Contains(plan, "RANGE"));
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(plan), "WINDOW"));

	// Verify unordered ROW_NUMBER() OVER () stays distributed too.
	const string unordered_rn = "SELECT i, row_number() OVER () FROM fact";
	const auto rn_plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + unordered_rn))[0];
	INFO(rn_plan);
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(rn_plan), "WINDOW"));

	const vector<string> queries = {
	    // Unordered ROW_NUMBER() OVER ().
	    unordered_rn,
	    // Ordered ranking functions with ties.
	    "SELECT i, a, row_number() OVER (ORDER BY a, i), rank() OVER (ORDER BY a, i), "
	    "dense_rank() OVER (ORDER BY a, i), ntile(5) OVER (ORDER BY a, i), "
	    "percent_rank() OVER (ORDER BY a, i), cume_dist() OVER (ORDER BY a, i) FROM fact",
	    // Pure tie-heavy ordering key (many peers per key).
	    "SELECT a, rank() OVER (ORDER BY a), dense_rank() OVER (ORDER BY a), "
	    "percent_rank() OVER (ORDER BY a), cume_dist() OVER (ORDER BY a) FROM fact",
	    // NTILE with more buckets than rows, 1 bucket, exact divisor, non-divisor.
	    "SELECT i, ntile(1) OVER (ORDER BY i), ntile(4) OVER (ORDER BY i), ntile(13) OVER (ORDER BY i) FROM fact",
	    "SELECT i, ntile(50) OVER (ORDER BY i) FROM fact WHERE i < 7",
	    // Running aggregates with ROWS frame.
	    "SELECT i, sum(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "count(*) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "count(n) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "min(n) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "max(s) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "round(avg(d) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) FROM fact",
	    // Running aggregates with RANGE frame (ties included per peer group!).
	    "SELECT a, sum(i) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "count(n) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "min(n) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "max(i) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
	    "round(avg(i) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) FROM fact",
	    // Running aggregates with FILTER and NULLs (prefix non-NULL meets local NULL!).
	    "SELECT i, sum(CASE WHEN i < 4000 THEN i ELSE NULL END) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
	    "sum(i) FILTER (WHERE a % 2 = 0) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
	    "min(CASE WHEN i > 5000 THEN n END) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
	    "max(CASE WHEN i < 5000 THEN n END) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
	    "round(avg(n) FILTER (WHERE b = 1) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), 6) FROM fact",
	    // QUALIFY on patched row_number.
	    "SELECT i, a FROM fact QUALIFY row_number() OVER (ORDER BY a DESC, i ASC) <= 25",
	    // Empty input and single row (including PERCENT_RANK edge case: 1 row -> 0.0).
	    "SELECT i, row_number() OVER (ORDER BY i), percent_rank() OVER (ORDER BY i), cume_dist() OVER (ORDER BY i), "
	    "sum(i) OVER (ORDER BY i) FROM fact WHERE i < 0",
	    "SELECT i, row_number() OVER (ORDER BY i), rank() OVER (ORDER BY i), dense_rank() OVER (ORDER BY i), "
	    "ntile(3) OVER (ORDER BY i), percent_rank() OVER (ORDER BY i), cume_dist() OVER (ORDER BY i), "
	    "sum(i) OVER (ORDER BY i) FROM fact WHERE i = 42",
	    // Mixed NULLs in ORDER BY key (NULLS FIRST and NULLS LAST).
	    "SELECT i, n, rank() OVER (ORDER BY n ASC NULLS FIRST), dense_rank() OVER (ORDER BY n ASC NULLS FIRST), "
	    "cume_dist() OVER (ORDER BY n ASC NULLS FIRST) FROM fact",
	    "SELECT i, n, rank() OVER (ORDER BY n DESC NULLS LAST), dense_rank() OVER (ORDER BY n DESC NULLS LAST), "
	    "percent_rank() OVER (ORDER BY n DESC NULLS LAST) FROM fact",
	    // All-identical keys (forces empty Workers on peer-preserving RANGE!).
	    "SELECT i, rank() OVER (ORDER BY 1), dense_rank() OVER (ORDER BY 1), "
	    "cume_dist() OVER (ORDER BY 1), percent_rank() OVER (ORDER BY 1) FROM fact WHERE i < 1000",
	    // Unordered ranking functions (PASSTHROUGH patch ops).
	    "SELECT i, rank() OVER (), dense_rank() OVER (), percent_rank() OVER (), cume_dist() OVER () FROM fact WHERE i "
	    "< 500",
	    // Running SUM across DOUBLE, DECIMAL, UBIGINT (UHUGEINT), and BIGINT (HUGEINT) with NULLs.
	    "SELECT i, round(sum(CASE WHEN i % 4 = 0 THEN NULL ELSE i::DOUBLE END) OVER (ORDER BY i ROWS UNBOUNDED "
	    "PRECEDING), 6), "
	    "sum(CASE WHEN i % 5 = 0 THEN NULL ELSE d END) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
	    "sum(CASE WHEN i % 3 = 0 THEN NULL ELSE i::UBIGINT END) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) FROM fact "
	    "WHERE i < 3000",
	    // Running AVG over DOUBLE with all-NULL prefix and non-NULL suffix.
	    "SELECT i, round(avg(CASE WHEN i > 6000 THEN i::DOUBLE ELSE NULL END) OVER (ORDER BY i ROWS UNBOUNDED "
	    "PRECEDING), 6) FROM fact",
	};

	Run(connection, "SET preserve_insertion_order = true");
	fixture.cluster.Compare(unordered_rn, /*ordered=*/true);
	fixture.CompareAll(queries);

	SECTION("With preserve_insertion_order = false") {
		Run(connection, "SET preserve_insertion_order = false");
		// Compare multisets of (i, window_value) pairs: without an outer ORDER BY and with
		// preserve_insertion_order=false, DuckDB's multi-threaded window output collector may emit chunks out of order,
		// while exact (i, row_number/ntile) pairs still strictly verify that the inner ORDER BY i DESC fixed_order was
		// preserved into the window.
		fixture.CompareAll({
		    "SELECT i, row_number() OVER (ORDER BY i) FROM fact",
		    "SELECT i, row_number() OVER () FROM (SELECT i FROM fact ORDER BY i DESC)",
		    "SELECT i, ntile(4) OVER () FROM (SELECT i FROM fact ORDER BY i DESC)",
		    "SELECT i, sum(d) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
		    "round(avg(d) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), 6) FROM fact",
		    // Unpartitioned window followed by LIMIT/GROUP BY/expression-partitioned window under
		    // preserve_insertion_order = false.
		    "SELECT count(*) FROM (SELECT i, row_number() OVER (ORDER BY i) AS rn FROM fact LIMIT 25)",
		    "SELECT a, sum(rn) FROM (SELECT i, a, row_number() OVER (ORDER BY i) AS rn FROM fact) GROUP BY a",
		    "SELECT i, rn, sum(i) OVER (PARTITION BY a + b) FROM "
		    "(SELECT i, a, b, row_number() OVER (ORDER BY i) AS rn FROM fact)",
		});
		// Class A window over LEFT JOIN with NULL keys -> GROUP BY promotes upstream NullKeys::ANYWHERE -> TOGETHER.
		TestTables null_tables;
		null_tables.Create("wl", 6000, "CASE WHEN i % 3 = 0 THEN NULL ELSE i % 40 END AS k, i AS v");
		null_tables.Create("wr", 6000, "CASE WHEN i % 4 = 0 THEN NULL ELSE i % 40 END AS k, i AS w");
		null_tables.Cluster().Compare(
		    "SELECT k, count(*), sum(tot) FROM "
		    "(SELECT wl.k, sum(wl.v) OVER () AS tot FROM wl LEFT JOIN wr USING (k)) GROUP BY k");
	}

	SECTION("DECIMAL(38, s) running SUM overflow, DECIMAL running AVG, and volatile AVG expressions") {
		// DECIMAL(38, 0) running SUM must match DuckDB's OutOfRangeException at +-10^38 on 2 and 3 Workers.
		for (idx_t workers : {idx_t(2), idx_t(3)}) {
			TestCluster cluster(workers, 2);
			TestDirectory dir;
			auto &conn = cluster.Coordinator();
			for (idx_t f = 0; f < workers; f++) {
				Run(conn, StringUtil::Format(
				              "COPY (SELECT %llu::BIGINT AS k, 60000000000000000000000000000000000000::DECIMAL(38,0) "
				              "AS v) TO '%s'",
				              f, dir.Path(StringUtil::Format("pos_%llu.parquet", f))));
				Run(conn, StringUtil::Format(
				              "COPY (SELECT %llu::BIGINT AS k, -60000000000000000000000000000000000000::DECIMAL(38,0) "
				              "AS v) TO '%s'",
				              f, dir.Path(StringUtil::Format("neg_%llu.parquet", f))));
			}
			Run(conn, "CREATE VIEW pos_dec AS FROM '" + dir.Path("pos_*.parquet") + "'");
			Run(conn, "CREATE VIEW neg_dec AS FROM '" + dir.Path("neg_*.parquet") + "'");
			REQUIRE_THAT(cluster.FailDistributed(
			                 "SELECT k, sum(v) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM pos_dec ORDER BY k"),
			             Contains("Overflow"));
			REQUIRE_THAT(cluster.FailDistributed(
			                 "SELECT k, sum(v) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM neg_dec ORDER BY k"),
			             Contains("Overflow"));
		}

		// DECIMAL(38, 0) running AVG near 1.2e38 must succeed like DuckDB (falls back instead of spurious overflow).
		{
			TestCluster cluster(2, 2);
			TestDirectory dir;
			auto &conn = cluster.Coordinator();
			Run(conn, "COPY (SELECT 0::BIGINT AS k, 60000000000000000000000000000000000000::DECIMAL(38,0) AS v "
			          "UNION ALL SELECT 1::BIGINT, 60000000000000000000000000000000000000::DECIMAL(38,0)) TO '" +
			              dir.Path("a_0.parquet") + "'");
			Run(conn, "COPY (SELECT 2::BIGINT AS k, 0::DECIMAL(38,0) AS v) TO '" + dir.Path("a_1.parquet") + "'");
			Run(conn, "CREATE VIEW avg_dec AS FROM '" + dir.Path("a_*.parquet") + "'");
			cluster.Compare("SELECT k, avg(v) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM avg_dec ORDER BY k",
			                /*ordered=*/true);
		}

		// Small-width DECIMAL(15, 2) running AVG and SUM, plus BIGINT running SUM stay distributed and match DuckDB.
		const string dec15_avg =
		    "SELECT i, round(avg(d) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), 6) FROM fact ORDER BY i";
		const auto dec15_plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + dec15_avg))[0];
		REQUIRE(StringUtil::Contains(dec15_plan, "RANGE"));
		REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(dec15_plan), "WINDOW"));
		fixture.cluster.Compare(dec15_avg, /*ordered=*/true);

		const string int64_dec15_sum = "SELECT i, sum(i) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), "
		                               "sum(d) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) FROM fact ORDER BY i";
		const auto sum_plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + int64_dec15_sum))[0];
		REQUIRE(StringUtil::Contains(sum_plan, "RANGE"));
		REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(sum_plan), "WINDOW"));
		fixture.cluster.Compare(int64_dec15_sum, /*ordered=*/true);

		// Opposite-sign DECIMAL(38, 0) and HUGEINT running SUM / AVG must NOT throw spurious local partial overflow
		// when earlier Workers keep the true global running sum in range.
		{
			TestCluster cluster(2, 2);
			TestDirectory dir;
			auto &conn = cluster.Coordinator();
			Run(conn, "COPY (SELECT r::BIGINT AS k, "
			          "CASE WHEN r = 0 THEN 80000000000000000000000000000000000000::DECIMAL(38,0) "
			          "ELSE 0::DECIMAL(38,0) END AS vd, "
			          "CASE WHEN r = 0 THEN 100000000000000000000000000000000000000::HUGEINT "
			          "ELSE 0::HUGEINT END AS vh "
			          "FROM range(0, 1000) t(r)) TO '" +
			              dir.Path("c0.parquet") + "'");
			Run(conn, "COPY (SELECT r::BIGINT AS k, "
			          "CASE WHEN r >= 1998 THEN -60000000000000000000000000000000000000::DECIMAL(38,0) "
			          "ELSE 0::DECIMAL(38,0) END AS vd, "
			          "CASE WHEN r >= 1998 THEN -100000000000000000000000000000000000000::HUGEINT "
			          "ELSE 0::HUGEINT END AS vh "
			          "FROM range(1000, 2000) t(r)) TO '" +
			              dir.Path("c1.parquet") + "'");
			Run(conn, "CREATE VIEW cancel_128 AS FROM '" + dir.Path("c*.parquet") + "'");
			cluster.Compare("SELECT k, sum(vd) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM cancel_128 ORDER BY k",
			                /*ordered=*/true);
			cluster.Compare("SELECT k, sum(vd) OVER (ORDER BY k) FROM cancel_128 ORDER BY k", /*ordered=*/true);
			cluster.Compare("SELECT k, sum(vh) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM cancel_128 ORDER BY k",
			                /*ordered=*/true);
			cluster.Compare("SELECT k, sum(vh) OVER (ORDER BY k) FROM cancel_128 ORDER BY k", /*ordered=*/true);
			cluster.Compare("SELECT k, avg(vh) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM cancel_128 ORDER BY k",
			                /*ordered=*/true);
		}

		// Volatile argument or FILTER in running AVG must fall back cleanly instead of duplicating random().
		const auto vol_arg =
		    Rows(*fixture.cluster.RunDistributed("SELECT count(*), min(a), max(a) FROM ("
		                                         "  SELECT avg(CASE WHEN random() < 0.01 THEN 100.0 ELSE NULL END) "
		                                         "  OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) AS a FROM fact"
		                                         ") WHERE a IS NOT NULL"))[0];
		REQUIRE(StringUtil::Contains(vol_arg, "| 100.0 | 100.0"));

		const auto vol_filter =
		    Rows(*fixture.cluster.RunDistributed("SELECT count(*), min(a), max(a) FROM ("
		                                         "  SELECT avg(100.0) FILTER (WHERE random() < 0.01) "
		                                         "  OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) AS a FROM fact"
		                                         ") WHERE a IS NOT NULL"))[0];
		REQUIRE(StringUtil::Contains(vol_filter, "| 100.0 | 100.0"));
	}

	SECTION("With spooled exchanges") {
		const auto spool = fixture.directory.Path("spool");
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + spool + "'");
		fixture.CompareAll({
		    "SELECT i, row_number() OVER (ORDER BY a, i), dense_rank() OVER (ORDER BY a, i), "
		    "sum(i) OVER (ORDER BY a, i ROWS UNBOUNDED PRECEDING) FROM fact",
		});
		REQUIRE(std::filesystem::is_empty(spool));
	}
}

TEST_CASE("Distributed Class C sliding and neighbor unpartitioned windows (DSK-OPT-030)", "[window]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();

	const string lag_lead = "SELECT i, lag(i, 1, -1) OVER (ORDER BY i), lead(i, 1, -1) OVER (ORDER BY i), "
	                        "lag(s, 5, 'none') OVER (ORDER BY i), lead(s, 5, 'none') OVER (ORDER BY i) FROM fact";
	const auto plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + lag_lead))[0];
	INFO(plan);
	REQUIRE(StringUtil::Contains(plan, "RANGE"));
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(plan), "WINDOW"));

	const string range_win = "SELECT i, sum(i) OVER (ORDER BY i RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING), "
	                         "count(*) OVER (ORDER BY i RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) FROM fact";
	const auto range_plan = Rows(*fixture.cluster.RunDistributed("EXPLAIN (FORMAT json) " + range_win))[0];
	INFO(range_plan);
	REQUIRE(StringUtil::Contains(range_plan, "RANGE"));
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(range_plan), "WINDOW"));

	fixture.CompareAll({
	    lag_lead,
	    // LAG/LEAD with default offset 1 and no default value (NULL).
	    "SELECT i, lag(n) OVER (ORDER BY i DESC), lead(n) OVER (ORDER BY i DESC) FROM fact",
	    // FIRST_VALUE / LAST_VALUE / NTH_VALUE with unbounded and bounded frames.
	    "SELECT i, first_value(s) OVER (ORDER BY i), last_value(s) OVER (ORDER BY i), "
	    "nth_value(s, 3) OVER (ORDER BY i) FROM fact",
	    "SELECT i, first_value(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
	    "last_value(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM fact",
	    "SELECT i, first_value(i) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), "
	    "last_value(i) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), "
	    "nth_value(i, 4) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) FROM fact",
	    // Bounded ROWS frame with aggregates, EXCLUDE CURRENT ROW, FILTER, MEDIAN.
	    "SELECT i, sum(i) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), "
	    "round(avg(d) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), 6), "
	    "median(i) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM fact",
	    "SELECT i, sum(i) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW), "
	    "count(*) FILTER (WHERE a % 2 = 0) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) FROM fact",
	    // Bounded RANGE frames: numeric ASC, numeric DESC, INTERVAL on TIMESTAMP.
	    range_win,
	    "SELECT i, sum(i) OVER (ORDER BY i DESC RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) FROM fact",
	    "SELECT i, sum(i) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 3 HOUR PRECEDING AND INTERVAL 3 HOUR FOLLOWING) "
	    "FROM fact WHERE i < 3000",
	    "SELECT i, count(*) OVER (ORDER BY ts DESC RANGE BETWEEN INTERVAL 2 HOUR PRECEDING AND INTERVAL 1 HOUR "
	    "FOLLOWING) "
	    "FROM fact WHERE i < 3000",
	    // RANGE frame with NULL order keys.
	    "SELECT i, n, count(*) OVER (ORDER BY n ASC NULLS FIRST RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) FROM fact",
	    "SELECT i, n, count(*) OVER (ORDER BY n DESC NULLS LAST RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) FROM fact",
	    // Empty input and single row.
	    "SELECT i, lag(i, 2) OVER (ORDER BY i), sum(i) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) "
	    "FROM fact WHERE i < 0",
	    "SELECT i, lag(i, 2, -1) OVER (ORDER BY i), lead(i, 2, -1) OVER (ORDER BY i), "
	    "sum(i) OVER (ORDER BY i RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) FROM fact WHERE i = 42",
	    // Negative and NULL constant offsets for LAG/LEAD, NTH_VALUE from CURRENT ROW to UNBOUNDED FOLLOWING.
	    "SELECT i, lag(i, -2, -1) OVER (ORDER BY i), lead(i, -2, -1) OVER (ORDER BY i), "
	    "lag(i, NULL::INT, -1) OVER (ORDER BY i), "
	    "nth_value(i, 2) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM fact WHERE i < 2000",
	    // One-sided ROWS and RANGE frames (PRECEDING..PRECEDING and FOLLOWING..FOLLOWING).
	    "SELECT i, sum(i) OVER (ORDER BY i ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING), "
	    "sum(i) OVER (ORDER BY i ROWS BETWEEN 2 FOLLOWING AND 4 FOLLOWING), "
	    "sum(i) OVER (ORDER BY i RANGE BETWEEN 10 PRECEDING AND 5 PRECEDING), "
	    "sum(i) OVER (ORDER BY i RANGE BETWEEN 5 FOLLOWING AND 10 FOLLOWING) FROM fact WHERE i < 2000",
	    // All-NULL RANGE order key with both NULLS FIRST and NULLS LAST.
	    "SELECT i, count(*) OVER (ORDER BY CASE WHEN i >= 0 THEN NULL::BIGINT END ASC NULLS FIRST "
	    "RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING), "
	    "count(*) OVER (ORDER BY CASE WHEN i >= 0 THEN NULL::BIGINT END DESC NULLS LAST "
	    "RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) FROM fact WHERE i < 500",
	    // Mixed Class A + Class B + Class C (ROWS, GLOBAL, RANGE) buckets in one SELECT.
	    "SELECT i, sum(i) OVER (), row_number() OVER (ORDER BY i), lag(i, 2, -1) OVER (ORDER BY i), "
	    "first_value(s) OVER (ORDER BY i), sum(i) OVER (ORDER BY i RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) "
	    "FROM fact WHERE i < 2000",
	});

	SECTION("Multi-hop halo spanning tiny and empty Workers") {
		TestTables tiny;
		// Only 10 rows spread across 3 files/Workers; offset 7 must cross multiple Workers (including possibly empty
		// ones).
		tiny.Create("sparse", 10, "i AS k, i * 10 AS v");
		tiny.Cluster().Compare("SELECT k, lag(v, 7, -1) OVER (ORDER BY k), lead(v, 7, -1) OVER (ORDER BY k), "
		                       "sum(v) OVER (ORDER BY k ROWS BETWEEN 6 PRECEDING AND 6 FOLLOWING), "
		                       "sum(v) OVER (ORDER BY k RANGE BETWEEN 6 PRECEDING AND 6 FOLLOWING) FROM sparse",
		                       /*ordered=*/true);

		// 3 rows across 3 Workers: Worker 0 has fewer than n rows, so unbounded NTH_VALUE(v, n) needs trailing rows
		// in order and must never conflate them with LAST_VALUE(v)'s global-last halo.
		tiny.Create("three_rows", 3, "i AS k, chr(65 + i::INT) AS v");
		tiny.Cluster().Compare(
		    "SELECT k, nth_value(v, 2) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
		    "FROM three_rows",
		    /*ordered=*/true);
		tiny.Cluster().Compare(
		    "SELECT k, nth_value(v, 3) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
		    "FROM three_rows",
		    /*ordered=*/true);
		tiny.Cluster().Compare(
		    "SELECT k, "
		    "first_value(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
		    "nth_value(v, 2) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
		    "nth_value(v, 3) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
		    "last_value(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
		    "FROM three_rows",
		    /*ordered=*/true);
		tiny.Cluster().Compare(
		    "SELECT k, "
		    "nth_value(v, 5) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
		    "nth_value(v, 8) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
		    "last_value(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
		    "FROM sparse",
		    /*ordered=*/true);
	}

	SECTION("Heavy-tie Class C ROWS and RANGE windows preserve exact S2 halo order") {
		TestCluster cluster(3, 4);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		for (idx_t f = 0; f < 6; f++) {
			Run(conn,
			    StringUtil::Format(
			        "COPY (SELECT (i %% 3) AS k, i AS v FROM range(%llu * 4000, %llu * 4000 + 4000) r(i)) TO '%s'", f,
			        f, dir.Path(StringUtil::Format("t_%llu.parquet", f))));
		}
		Run(conn, "CREATE VIEW tied AS FROM '" + dir.Path("t_*.parquet") + "'");

		for (int iter = 0; iter < 3; iter++) {
			REQUIRE(GetText(conn, "SET duckskein_execution = 'force'; "
			                      "SELECT count(DISTINCT fv) FROM ("
			                      "  SELECT first_value(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING "
			                      "  AND UNBOUNDED FOLLOWING) AS fv FROM tied)") == "1");
			REQUIRE(GetText(conn, "SET duckskein_execution = 'force'; "
			                      "SELECT count(DISTINCT lv) FROM ("
			                      "  SELECT last_value(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING "
			                      "  AND UNBOUNDED FOLLOWING) AS lv FROM tied)") == "1");
			REQUIRE(GetText(conn, "SET duckskein_execution = 'force'; "
			                      "SELECT count(DISTINCT nv) FROM ("
			                      "  SELECT nth_value(v, 5) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING "
			                      "  AND UNBOUNDED FOLLOWING) AS nv FROM tied)") == "1");
			REQUIRE(GetText(conn, "SET duckskein_execution = 'force'; "
			                      "SELECT count(DISTINCT lg) FROM ("
			                      "  SELECT lag(v, 1) OVER (ORDER BY k) AS lg FROM tied)") == "23999");
			REQUIRE(GetText(conn, "SET duckskein_execution = 'force'; "
			                      "SELECT count(DISTINCT ld) FROM ("
			                      "  SELECT lead(v, 1) OVER (ORDER BY k) AS ld FROM tied)") == "23999");
			REQUIRE(GetText(conn, "SET duckskein_execution = 'force'; "
			                      "SELECT count(DISTINCT fv) FROM ("
			                      "  SELECT first_value(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING "
			                      "  AND UNBOUNDED FOLLOWING) AS fv FROM tied)") == "1");
		}
		// RANGE frames with heavy ties must still group all equal `k` peers together (row_seq does not break peers).
		cluster.Compare("SELECT k, v, sum(v) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
		                "count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING), "
		                "sum(v) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) "
		                "FROM tied");
	}

	SECTION("Multi-source range halo exceeding 64 MiB streams cleanly in batches") {
		TestCluster cluster(4, 2);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		// 2500 rows (> STANDARD_VECTOR_SIZE) * ~9.3 KB = ~23 MiB per Worker (> 16 MiB slice batch, > 64 MiB combined).
		for (idx_t f = 0; f < 4; f++) {
			Run(conn, StringUtil::Format("COPY (SELECT (%llu * 10 + (r %% 10))::BIGINT AS k, "
			                             "string_agg(md5((r * 1000 + g + %llu * 1000000)::VARCHAR), '') AS pad "
			                             "FROM range(2500) t1(r), range(290) t2(g) GROUP BY r) TO '%s'",
			                             f, f, dir.Path(StringUtil::Format("h_%llu.parquet", f))));
		}
		Run(conn, "CREATE VIEW wide_halo AS FROM '" + dir.Path("h_*.parquet") + "'");
		cluster.Compare("SELECT k, length(pad), count(*) OVER (ORDER BY k RANGE BETWEEN 100 PRECEDING AND CURRENT ROW) "
		                "FROM wide_halo ORDER BY k, length(pad)",
		                /*ordered=*/true);
	}

	SECTION("Wide-row WINDOW_HALO_INFO exceeding 64 MiB streams cleanly in batches") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		// 1500 rows * ~27.2 KB => ~41 MiB head + ~41 MiB tail = ~82 MiB WINDOW_HALO_INFO per Worker.
		for (idx_t f = 0; f < 2; f++) {
			Run(conn, StringUtil::Format("COPY (SELECT (%llu * 1500 + r)::BIGINT AS k, "
			                             "string_agg(md5((r * 1000 + g + %llu * 1000000)::VARCHAR), '') AS pad "
			                             "FROM range(1500) t1(r), range(850) t2(g) GROUP BY r) TO '%s'",
			                             f, f, dir.Path(StringUtil::Format("w_%llu.parquet", f))));
		}
		Run(conn, "CREATE VIEW wide_rows AS FROM '" + dir.Path("w_*.parquet") + "'");
		cluster.Compare(
		    "SELECT k, length(pad), count(*) OVER (ORDER BY k ROWS BETWEEN 1500 PRECEDING AND 1500 FOLLOWING) "
		    "FROM wide_rows ORDER BY k",
		    /*ordered=*/true);
	}

	SECTION("CLASS_C_RANGE normalizes INTERVAL sort keys across month/day and day/hour boundaries") {
		TestCluster cluster(2, 2);
		TestDirectory dir;
		auto &conn = cluster.Coordinator();
		Run(conn, "COPY (SELECT INTERVAL '29 days' AS iv, 1::BIGINT AS v FROM range(2000)) TO '" +
		              dir.Path("m0.parquet") + "'");
		Run(conn, "COPY (SELECT INTERVAL '1 month' AS iv, 10::BIGINT AS v FROM range(2000)) TO '" +
		              dir.Path("m1.parquet") + "'");
		Run(conn, "CREATE VIEW iv_month AS FROM '" + dir.Path("m*.parquet") + "'");

		Run(conn, "COPY (SELECT INTERVAL '23 hours' AS iv, 1::BIGINT AS v FROM range(2000)) TO '" +
		              dir.Path("d0.parquet") + "'");
		Run(conn, "COPY (SELECT INTERVAL '1 day' AS iv, 10::BIGINT AS v FROM range(2000)) TO '" +
		              dir.Path("d1.parquet") + "'");
		Run(conn, "CREATE VIEW iv_day AS FROM '" + dir.Path("d*.parquet") + "'");

		// Prepared INTERVAL range parameters bind as BOUND_CONSTANT and enter distributed CLASS_C_RANGE.
		Run(conn, "PREPARE q_iv_month_asc AS SELECT iv, count(*), min(s), max(s) FROM ("
		          "  SELECT iv, sum(v) OVER (ORDER BY iv ASC RANGE BETWEEN $1 PRECEDING AND $1 FOLLOWING) AS s "
		          "  FROM iv_month"
		          ") GROUP BY iv ORDER BY iv");
		Run(conn, "PREPARE q_iv_month_desc AS SELECT iv, count(*), min(s), max(s) FROM ("
		          "  SELECT iv, sum(v) OVER (ORDER BY iv DESC RANGE BETWEEN $1 PRECEDING AND $1 FOLLOWING) AS s "
		          "  FROM iv_month"
		          ") GROUP BY iv ORDER BY iv");
		Run(conn, "PREPARE q_iv_day AS SELECT iv, count(*), min(s), max(s) FROM ("
		          "  SELECT iv, sum(v) OVER (ORDER BY iv ASC RANGE BETWEEN $1 PRECEDING AND $1 FOLLOWING) AS s "
		          "  FROM iv_day"
		          ") GROUP BY iv ORDER BY iv");

		cluster.Compare("EXECUTE q_iv_month_asc(INTERVAL '2 days')", /*ordered=*/true);
		cluster.Compare("EXECUTE q_iv_month_desc(INTERVAL '2 days')", /*ordered=*/true);
		cluster.Compare("EXECUTE q_iv_day(INTERVAL '2 hours')", /*ordered=*/true);
		REQUIRE(Rows(*cluster.RunDistributed("EXECUTE q_iv_month_asc(INTERVAL '2 days')")) ==
		        vector<string> {"29 days | 2000 | 22000 | 22000", "1 month | 2000 | 22000 | 22000"});
		REQUIRE(Rows(*cluster.RunDistributed("EXECUTE q_iv_day(INTERVAL '2 hours')")) ==
		        vector<string> {"23:00:00 | 2000 | 22000 | 22000", "1 day | 2000 | 22000 | 22000"});
	}

	SECTION("With spooled exchanges") {
		const auto spool = fixture.directory.Path("spool");
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + spool + "'");
		fixture.CompareAll({lag_lead, range_win});
		REQUIRE(std::filesystem::is_empty(spool));
	}

	SECTION("Unsupported unpartitioned windows fall back cleanly to Coordinator") {
		fixture.CompareAll({
		    // IGNORE NULLS
		    "SELECT i, lag(n IGNORE NULLS) OVER (ORDER BY i), first_value(n IGNORE NULLS) OVER (ORDER BY i) "
		    "FROM fact WHERE i < 2000",
		    // Unbounded non-decomposable aggregate (MEDIAN)
		    "SELECT i, median(i) OVER (ORDER BY i) FROM fact WHERE i < 2000",
		    // Dynamic LAG / NTILE / NTH_VALUE / ROWS / RANGE offsets
		    "SELECT i, lag(i, b) OVER (ORDER BY i) FROM fact WHERE i < 2000",
		    "SELECT i, ntile(b + 1) OVER (ORDER BY i) FROM fact WHERE i < 500",
		    "SELECT i, nth_value(i, b + 1) OVER (ORDER BY i) FROM fact WHERE i < 500",
		    "SELECT i, sum(i) OVER (ORDER BY i ROWS BETWEEN b PRECEDING AND CURRENT ROW) FROM fact WHERE i < 500",
		    "SELECT i, sum(i) OVER (ORDER BY i RANGE BETWEEN b PRECEDING AND CURRENT ROW) FROM fact WHERE i < 500",
		    // FIRST_VALUE with bounded preceding + unbounded following
		    "SELECT i, first_value(i) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) FROM fact "
		    "WHERE i < 500",
		    // Collated VARCHAR and nested LIST MIN/MAX, non-numeric AVG, constant-NULL NTILE
		    "SELECT i, min(s COLLATE NOCASE) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) FROM fact WHERE i < 500",
		    "SELECT i, min([i]) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) FROM fact WHERE i < 500",
		    "SELECT i, avg(INTERVAL 1 DAY) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING) FROM fact WHERE i < 500",
		    "SELECT i, ntile(NULL::INT) OVER (ORDER BY i) FROM fact WHERE i < 500",
		    // Unordered bounded ROWS frame (not Class A, not Class B, not Class C)
		    "SELECT i, sum(i) OVER (ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM fact WHERE i < 500",
		    // Huge LAG offset exceeding MAX_CLASS_C_HALO_ROWS
		    "SELECT i, lag(i, 200000, -1) OVER (ORDER BY i) FROM fact WHERE i < 500",
		    // RANGE ORDER BY expressions with disallowed expression classes (BOUND_LAMBDA, BOUND_COMPARISON)
		    "SELECT i, count(*) OVER (ORDER BY list_transform([i], lambda x: x + 1)[1] "
		    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM fact WHERE i < 200",
		    "SELECT i, count(*) OVER (ORDER BY CASE WHEN i > 50 THEN i ELSE -i END "
		    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM fact WHERE i < 200",
		});
		// NTILE(0) fails identically to DuckDB.
		REQUIRE_THAT(fixture.cluster.FailDistributed("SELECT i, ntile(0) OVER (ORDER BY i) FROM fact WHERE i < 10"),
		             Contains("greater than zero"));

		// Volatile window arguments and FILTER expressions in Class C must fall back cleanly to Coordinator
		// instead of re-evaluating random() independently per Worker on shared halo rows.
		const string vol_fv = "SELECT count(DISTINCT fv) FROM ("
		                      "  SELECT first_value(random()) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING "
		                      "  AND UNBOUNDED FOLLOWING) AS fv FROM fact)";
		REQUIRE(Rows(*fixture.cluster.RunDistributed(vol_fv)) == vector<string> {"1"});
		const string vol_c_filter = "SELECT count(DISTINCT s) FROM ("
		                            "  SELECT sum(1) FILTER (WHERE random() < 0.5) OVER ("
		                            "    ORDER BY i ROWS BETWEEN 10000 PRECEDING AND 10000 FOLLOWING) AS s "
		                            "  FROM fact WHERE i < 5000)";
		REQUIRE(Rows(*fixture.cluster.RunDistributed(vol_c_filter)) == vector<string> {"1"});
	}

	SECTION("Multi-bucket wide-row Class C windows release halo append pins under tight memory_limit") {
		TestCluster cluster(2, 1);
		TestDirectory dir;
		TestDirectory spill_dir;
		auto &conn = cluster.Coordinator();
		for (idx_t f = 0; f < 2; f++) {
			Run(conn, StringUtil::Format(
			              "COPY (SELECT (range + %llu * 1000)::BIGINT AS k, repeat('a', 12000) AS s FROM range(1000)) "
			              "TO '%s'",
			              f, dir.Path(StringUtil::Format("wide_spill_%llu.parquet", f))));
		}
		Run(conn, "CREATE VIEW wide_spill AS FROM '" + dir.Path("wide_spill_*.parquet") + "'");
		const string sql =
		    "SELECT count(*), sum(c1 + c2 + c3 + length(s)) FROM ("
		    "  SELECT k, s, "
		    "         count(*) OVER (ORDER BY k ASC ROWS BETWEEN 1000 PRECEDING AND 1000 FOLLOWING) AS c1, "
		    "         count(*) OVER (ORDER BY k DESC ROWS BETWEEN 1000 PRECEDING AND 1000 FOLLOWING) AS c2, "
		    "         count(*) OVER (ORDER BY k + 1 ASC ROWS BETWEEN 1000 PRECEDING AND 1000 FOLLOWING) AS c3 "
		    "  FROM wide_spill"
		    ")";
		// Compute local reference first, then enforce a tight memory_limit + temp_directory on Coordinator and Worker.
		Run(conn, "SET duckskein_execution = 'off'");
		const auto expected = Rows(*Run(conn, sql));
		Run(conn, "SET duckskein_execution = 'on'");
		for (idx_t w = 0; w < 2; w++) {
			Connection wconn(cluster.Instance(w));
			Run(wconn, "SET temp_directory = '" + spill_dir.Path(StringUtil::Format("w%llu", w)) + "'");
			Run(wconn, "SET memory_limit = '80MB'");
		}
		const auto actual = Rows(*cluster.RunDistributed(sql));
		REQUIRE(actual == expected);
	}
}

TEST_CASE("WindowPatch and WindowHalo helpers validate specs, handle overflows, and span empty Workers (DSK-OPT-030)",
          "[window]") {
	DuckDB db(nullptr);
	Connection conn(db);
	auto &allocator = Allocator::DefaultAllocator();
	auto &bm = BufferManager::GetBufferManager(*db.instance);

	SECTION("WindowPatchSpec::Validate rejects mismatched specifications") {
		WindowPatchSpec spec;
		spec.enabled = true;
		spec.input_column_count = 1;
		spec.stage_types = {LogicalType::BIGINT, LogicalType::BIGINT};
		spec.ops = {{WindowPatchKind::ADD_PREFIX_ROWS, 1, 0, 0}};
		REQUIRE_NOTHROW(spec.Validate({LogicalType::BIGINT, LogicalType::BIGINT}));
		// Wrong output count
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT}), SerializationException);
		// Input type mismatch
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::VARCHAR, LogicalType::BIGINT}), SerializationException);
		// stage_col out of range
		spec.ops[0].stage_col = 99;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::BIGINT}), SerializationException);
		spec.ops[0].stage_col = 1;
		// PASSTHROUGH mismatch
		spec.ops[0].kind = WindowPatchKind::PASSTHROUGH;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::VARCHAR}), SerializationException);
		// ADD_PREFIX_ROWS mismatch
		spec.ops[0].kind = WindowPatchKind::ADD_PREFIX_ROWS;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::DOUBLE}), SerializationException);
		// NTILE invalid bucket count
		spec.ops[0].kind = WindowPatchKind::NTILE;
		spec.ops[0].ntile_buckets = 0;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::BIGINT}), SerializationException);
		// PERCENT_RANK mismatch
		spec.ops[0].kind = WindowPatchKind::PERCENT_RANK;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::BIGINT}), SerializationException);
		// RUNNING_SUM unsupported type
		spec.stage_types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		spec.ops[0].kind = WindowPatchKind::RUNNING_SUM;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::VARCHAR}), SerializationException);
		// RUNNING_MIN unsupported nested type
		spec.stage_types = {LogicalType::BIGINT, LogicalType::LIST(LogicalType::INTEGER)};
		spec.ops[0].kind = WindowPatchKind::RUNNING_MIN;
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::LIST(LogicalType::INTEGER)}),
		                  SerializationException);
		// RUNNING_AVG bad aux col
		spec.stage_types = {LogicalType::BIGINT, LogicalType::HUGEINT};
		spec.ops[0] = {WindowPatchKind::RUNNING_AVG, 1, 99, 0};
		REQUIRE_THROWS_AS(spec.Validate({LogicalType::BIGINT, LogicalType::DOUBLE}), SerializationException);
	}

	SECTION("Running SUM BIGINT, overflows, and ComputeWindowPatches/ApplyWindowPatch validation") {
		WindowPatchSpec spec;
		spec.enabled = true;
		spec.input_column_count = 0;
		spec.stage_types = {LogicalType::BIGINT,  LogicalType::HUGEINT, LogicalType::UHUGEINT, LogicalType::BIGINT,
		                    LogicalType::VARCHAR, LogicalType::DOUBLE,  LogicalType::BIGINT};
		spec.ops = {
		    {WindowPatchKind::RUNNING_SUM, 0, 0, 0}, {WindowPatchKind::RUNNING_SUM, 1, 0, 0},
		    {WindowPatchKind::RUNNING_SUM, 2, 0, 0}, {WindowPatchKind::RUNNING_COUNT, 3, 0, 0},
		    {WindowPatchKind::RUNNING_MIN, 4, 0, 0}, {WindowPatchKind::RUNNING_AVG, 5, 6, 0},
		};
		const vector<LogicalType> out_types = {LogicalType::BIGINT, LogicalType::HUGEINT, LogicalType::UHUGEINT,
		                                       LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::DOUBLE};

		// Valid running sum/count/min/avg patching: Row 0 has NULL locals (prefix carries forward), Row 1 combines.
		auto coll = make_uniq<ColumnDataCollection>(allocator, spec.stage_types);
		auto res =
		    Run(conn, "SELECT NULL::BIGINT, NULL::HUGEINT, NULL::UHUGEINT, 0::BIGINT, NULL::VARCHAR, "
		              "NULL::DOUBLE, 0::BIGINT "
		              "UNION ALL SELECT 10::BIGINT, 10::HUGEINT, 10::UHUGEINT, 1::BIGINT, 'b'::VARCHAR, 2.0::DOUBLE, "
		              "1::BIGINT");
		while (auto c = res->Fetch()) {
			coll->Append(*c);
		}

		WindowSummaryData s0;
		s0.row_count = 1;
		s0.agg_totals = {Value::BIGINT(5), Value::HUGEINT(5),  Value::UHUGEINT(5), Value::BIGINT(1),
		                 Value("a"),       Value::DOUBLE(4.0), Value::BIGINT(1)};
		WindowSummaryData s1 = ExtractWindowSummary(*coll, spec);
		const auto patches = ComputeWindowPatches(spec, {s0, s1});

		// Worker 0 identity fast path: zero/NULL prefix preserves values and evaluates RUNNING_AVG directly.
		auto patched0 = ApplyWindowPatch(*coll, out_types, spec, patches[0], bm);
		const auto rows0 = CollectRows(*patched0, allocator);
		REQUIRE(rows0.size() == 2);
		REQUIRE(rows0[0][0].IsNull());
		REQUIRE(rows0[0][3] == Value::BIGINT(0));
		REQUIRE(rows0[0][5].IsNull());
		REQUIRE(rows0[1][0] == Value::BIGINT(10));
		REQUIRE(rows0[1][3] == Value::BIGINT(1));
		REQUIRE(rows0[1][4] == Value("b"));
		REQUIRE(rows0[1][5] == Value::DOUBLE(2.0));

		// Worker 1 exact patched values across every column and both rows.
		auto patched = ApplyWindowPatch(*coll, out_types, spec, patches[1], bm);
		const auto rows1 = CollectRows(*patched, allocator);
		REQUIRE(rows1.size() == 2);
		REQUIRE(rows1[0][0] == Value::BIGINT(5));
		REQUIRE(rows1[0][1] == Value::HUGEINT(5));
		REQUIRE(rows1[0][2] == Value::UHUGEINT(5));
		REQUIRE(rows1[0][3] == Value::BIGINT(1));
		REQUIRE(rows1[0][4] == Value("a"));
		REQUIRE(rows1[0][5] == Value::DOUBLE(4.0));
		REQUIRE(rows1[1][0] == Value::BIGINT(15));
		REQUIRE(rows1[1][1] == Value::HUGEINT(15));
		REQUIRE(rows1[1][2] == Value::UHUGEINT(15));
		REQUIRE(rows1[1][3] == Value::BIGINT(2));
		REQUIRE(rows1[1][4] == Value("a"));
		REQUIRE(rows1[1][5] == Value::DOUBLE(3.0));

		// Overflow checks on BIGINT, HUGEINT, UHUGEINT, and DECIMAL(38, 0) (positive & negative).
		WindowPatchSpec bi_spec {true, {LogicalType::BIGINT}, 0, {{WindowPatchKind::RUNNING_SUM, 0, 0, 0}}};
		REQUIRE_THROWS_AS(ComputeWindowPatches(bi_spec, {{1, 0, {Value::BIGINT(NumericLimits<int64_t>::Maximum())}},
		                                                 {1, 0, {Value::BIGINT(1)}}}),
		                  OutOfRangeException);
		WindowPatchSpec hi_spec {true, {LogicalType::HUGEINT}, 0, {{WindowPatchKind::RUNNING_SUM, 0, 0, 0}}};
		REQUIRE_THROWS_AS(ComputeWindowPatches(hi_spec, {{1, 0, {Value::HUGEINT(NumericLimits<hugeint_t>::Maximum())}},
		                                                 {1, 0, {Value::HUGEINT(1)}}}),
		                  OutOfRangeException);
		WindowPatchSpec uhi_spec {true, {LogicalType::UHUGEINT}, 0, {{WindowPatchKind::RUNNING_SUM, 0, 0, 0}}};
		REQUIRE_THROWS_AS(
		    ComputeWindowPatches(uhi_spec, {{1, 0, {Value::UHUGEINT(NumericLimits<uhugeint_t>::Maximum())}},
		                                    {1, 0, {Value::UHUGEINT(1)}}}),
		    OutOfRangeException);
		{
			const auto dec38 = LogicalType::DECIMAL(38, 0);
			const auto six_e37 = Value::DECIMAL(Hugeint::POWERS_OF_TEN[37] * hugeint_t(6), 38, 0);
			const auto neg_six_e37 = Value::DECIMAL(-Hugeint::POWERS_OF_TEN[37] * hugeint_t(6), 38, 0);
			const auto illegal_dec = Value::DECIMAL(Hugeint::POWERS_OF_TEN[38], 38, 0);
			WindowPatchSpec dec_spec {true, {dec38}, 0, {{WindowPatchKind::RUNNING_SUM, 0, 0, 0}}};
			REQUIRE_THROWS_AS(ComputeWindowPatches(dec_spec, {{1, 0, {six_e37}}, {1, 0, {six_e37}}}),
			                  OutOfRangeException);
			REQUIRE_THROWS_AS(ComputeWindowPatches(dec_spec, {{1, 0, {neg_six_e37}}, {1, 0, {neg_six_e37}}}),
			                  OutOfRangeException);
			REQUIRE_THROWS_AS(ComputeWindowPatches(dec_spec, {{1, 0, {illegal_dec}}}), SerializationException);

			auto dec_coll = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {dec38});
			dec_coll->Append(*Run(conn, "SELECT 60000000000000000000000000000000000000::DECIMAL(38,0)")->Fetch());
			REQUIRE_THROWS_AS(ApplyWindowPatch(*dec_coll, {dec38}, dec_spec, WindowPatchData {2, 1, 0, {six_e37}}, bm),
			                  OutOfRangeException);
			REQUIRE_THROWS_AS(
			    ApplyWindowPatch(*dec_coll, {dec38}, dec_spec, WindowPatchData {2, 1, 0, {illegal_dec}}, bm),
			    SerializationException);
		}

		// Wire hardening: NTILE total_rows=0, idx_t overflows, negative counts, cnt>0 with NULL sum, MinMax allowlist.
		{
			WindowPatchSpec ntile_spec {true, {LogicalType::BIGINT}, 0, {{WindowPatchKind::NTILE, 0, 0, 4}}};
			auto one_row = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
			one_row->Append(*Run(conn, "SELECT 1::BIGINT")->Fetch());
			REQUIRE_THROWS_AS(ApplyWindowPatch(*one_row, {LogicalType::BIGINT}, ntile_spec, {0, 0, 0, {}}, bm),
			                  SerializationException);

			WindowPatchSpec add_spec {true, {LogicalType::BIGINT}, 0, {{WindowPatchKind::ADD_PREFIX_ROWS, 0, 0, 0}}};
			const auto max_u64 = NumericLimits<idx_t>::Maximum();
			REQUIRE_THROWS_AS(ApplyWindowPatch(*one_row, {LogicalType::BIGINT}, add_spec, {1, max_u64, 0, {}}, bm),
			                  SerializationException);
			REQUIRE_THROWS_AS(ApplyWindowPatch(*one_row, {LogicalType::BIGINT}, add_spec, {max_u64, 0, 0, {}}, bm),
			                  SerializationException);
			REQUIRE_THROWS_AS(ApplyWindowPatch(*one_row, {LogicalType::BIGINT}, add_spec, {1, 0, max_u64, {}}, bm),
			                  SerializationException);
			REQUIRE_THROWS_AS(ComputeWindowPatches(add_spec, {{max_u64, 0, {}}, {1, 0, {}}}), SerializationException);
			REQUIRE_THROWS_AS(ComputeWindowPatches(add_spec, {{1, max_u64, {}}, {1, 1, {}}}), SerializationException);

			WindowPatchSpec cnt_spec {true, {LogicalType::BIGINT}, 0, {{WindowPatchKind::RUNNING_COUNT, 0, 0, 0}}};
			REQUIRE_THROWS_AS(ApplyWindowPatch(*one_row, {LogicalType::BIGINT}, cnt_spec,
			                                   {1, 0, 0, {Value(LogicalType::BIGINT)}}, bm),
			                  SerializationException);
			REQUIRE_THROWS_AS(
			    ApplyWindowPatch(*one_row, {LogicalType::BIGINT}, cnt_spec, {1, 0, 0, {Value::BIGINT(-1)}}, bm),
			    SerializationException);
			REQUIRE_THROWS_AS(ComputeWindowPatches(cnt_spec, {{1, 0, {Value::BIGINT(-1)}}}), SerializationException);

			WindowPatchSpec avg_spec {
			    true, {LogicalType::DOUBLE, LogicalType::BIGINT}, 0, {{WindowPatchKind::RUNNING_AVG, 0, 1, 0}}};
			REQUIRE_THROWS_AS(ComputeWindowPatches(avg_spec, {{1, 0, {Value(LogicalType::DOUBLE), Value::BIGINT(1)}}}),
			                  SerializationException);
			auto avg_row = make_uniq<ColumnDataCollection>(
			    allocator, vector<LogicalType> {LogicalType::DOUBLE, LogicalType::BIGINT});
			avg_row->Append(*Run(conn, "SELECT 1.0::DOUBLE, 1::BIGINT")->Fetch());
			REQUIRE_THROWS_AS(ApplyWindowPatch(*avg_row, {LogicalType::DOUBLE}, avg_spec,
			                                   {2, 1, 0, {Value(LogicalType::DOUBLE), Value::BIGINT(1)}}, bm),
			                  SerializationException);

			// IsSupportedWindowMinMaxType explicit allowlist.
			const vector<LogicalType> ok_types = {LogicalType::BOOLEAN,
			                                      LogicalType::TINYINT,
			                                      LogicalType::SMALLINT,
			                                      LogicalType::INTEGER,
			                                      LogicalType::BIGINT,
			                                      LogicalType::UTINYINT,
			                                      LogicalType::USMALLINT,
			                                      LogicalType::UINTEGER,
			                                      LogicalType::UBIGINT,
			                                      LogicalType::HUGEINT,
			                                      LogicalType::UHUGEINT,
			                                      LogicalType::FLOAT,
			                                      LogicalType::DOUBLE,
			                                      LogicalType::DECIMAL(18, 2),
			                                      LogicalType::VARCHAR,
			                                      LogicalType::BLOB,
			                                      LogicalType::DATE,
			                                      LogicalType::TIME,
			                                      LogicalType::TIME_NS,
			                                      LogicalType::TIMESTAMP,
			                                      LogicalType::TIMESTAMP_S,
			                                      LogicalType::TIMESTAMP_MS,
			                                      LogicalType::TIMESTAMP_NS,
			                                      LogicalType::TIMESTAMP_TZ,
			                                      LogicalType::TIMESTAMP_TZ_NS,
			                                      LogicalType::INTERVAL,
			                                      LogicalType::UUID};
			for (const auto &ok : ok_types) {
				REQUIRE(IsSupportedWindowMinMaxType(ok));
			}
			REQUIRE_FALSE(IsSupportedWindowMinMaxType(LogicalType::POINTER));
			REQUIRE_FALSE(IsSupportedWindowMinMaxType(LogicalType::INVALID));
			REQUIRE_FALSE(IsSupportedWindowMinMaxType(LogicalType::SQLNULL));
			REQUIRE_FALSE(IsSupportedWindowMinMaxType(LogicalType(LogicalTypeId::DECIMAL)));
			REQUIRE_FALSE(IsSupportedWindowMinMaxType(LogicalType::VARCHAR_COLLATION("nocase")));
			REQUIRE_FALSE(IsSupportedWindowMinMaxType(LogicalType::LIST(LogicalType::INTEGER)));

			// Parameterless DECIMAL (PhysicalType::INVALID) is rejected by WindowPatchSpec::Validate.
			const LogicalType bare_decimal(LogicalTypeId::DECIMAL);
			WindowPatchSpec bare_dec_spec {true, {bare_decimal}, 0, {{WindowPatchKind::RUNNING_MIN, 0, 0, 0}}};
			REQUIRE_THROWS_AS(bare_dec_spec.Validate({bare_decimal}), SerializationException);
			WindowPatchSpec bare_stage_spec {
			    true, {LogicalType::BIGINT, bare_decimal}, 1, {{WindowPatchKind::PASSTHROUGH, 0, 0, 0}}};
			REQUIRE_THROWS_AS(bare_stage_spec.Validate({LogicalType::BIGINT, LogicalType::BIGINT}),
			                  SerializationException);
		}

		// Vectorized PatchRunningMinMaxVector across scalar types, monotonic fast path, NaN, and generic INTERVAL.
		{
			const vector<LogicalType> mm_types = {LogicalType::BOOLEAN, LogicalType::TINYINT, LogicalType::INTEGER,
			                                      LogicalType::BIGINT,  LogicalType::HUGEINT, LogicalType::DOUBLE,
			                                      LogicalType::VARCHAR, LogicalType::INTERVAL};
			WindowPatchSpec mm_spec;
			mm_spec.enabled = true;
			mm_spec.input_column_count = 0;
			mm_spec.stage_types = mm_types;
			for (idx_t c = 0; c < mm_types.size(); c++) {
				mm_spec.ops.push_back({WindowPatchKind::RUNNING_MIN, c, 0, 0});
				mm_spec.ops.push_back({WindowPatchKind::RUNNING_MAX, c, 0, 0});
			}
			vector<LogicalType> mm_out;
			for (const auto &t : mm_types) {
				mm_out.push_back(t);
				mm_out.push_back(t);
			}
			auto mm_coll = make_uniq<ColumnDataCollection>(allocator, mm_types);
			// Row 0: NULLs; Row 1: mid values; Row 2: triggers monotonic fast path (smaller than prefix min / larger
			// than prefix max, plus NaN for DOUBLE).
			auto mm_res = Run(
			    conn,
			    "SELECT NULL::BOOL, NULL::TINYINT, NULL::INT, NULL::BIGINT, NULL::HUGEINT, NULL::DOUBLE, "
			    "NULL::VARCHAR, NULL::INTERVAL "
			    "UNION ALL SELECT true, 5::TINYINT, 5::INT, 5::BIGINT, 5::HUGEINT, 5.0::DOUBLE, 'm', INTERVAL 5 DAY "
			    "UNION ALL SELECT false, 1::TINYINT, 1::INT, 1::BIGINT, 1::HUGEINT, 'nan'::DOUBLE, 'a', INTERVAL 1 "
			    "DAY");
			while (auto c = mm_res->Fetch()) {
				mm_coll->Append(*c);
			}
			WindowPatchData mm_patch;
			mm_patch.total_rows = 4;
			mm_patch.prefix_rows = 1;
			// Prefix values = (true/false, 3, 3, 3, 3, 3.0, 'g', 3 days) for min and max respectively.
			const vector<Value> pvals = {
			    Value::BOOLEAN(true), Value::TINYINT(3),  Value::INTEGER(3), Value::BIGINT(3),
			    Value::HUGEINT(3),    Value::DOUBLE(3.0), Value("g"),        Value::INTERVAL(0, 3, 0),
			};
			for (const auto &v : pvals) {
				mm_patch.prefix_agg_values.push_back(v);
				mm_patch.prefix_agg_values.push_back(v);
			}
			auto mm_patched = ApplyWindowPatch(*mm_coll, mm_out, mm_spec, mm_patch, bm);
			const auto mm_rows = CollectRows(*mm_patched, allocator);
			REQUIRE(mm_rows.size() == 3);
			// Row 0 (NULL local): takes prefix for all columns.
			REQUIRE(mm_rows[0][4] == Value::INTEGER(3));
			REQUIRE(mm_rows[0][5] == Value::INTEGER(3));
			REQUIRE(mm_rows[0][14] == Value::INTERVAL(0, 3, 0));
			// Row 1 (local 5 vs prefix 3): min=3, max=5.
			REQUIRE(mm_rows[1][4] == Value::INTEGER(3));
			REQUIRE(mm_rows[1][5] == Value::INTEGER(5));
			REQUIRE(mm_rows[1][10] == Value::DOUBLE(3.0));
			REQUIRE(mm_rows[1][11] == Value::DOUBLE(5.0));
			REQUIRE(mm_rows[1][12] == Value("g"));
			REQUIRE(mm_rows[1][13] == Value("m"));
			// Row 2 (local 1 / NaN / 'a' vs prefix 3 / 3.0 / 'g'): min=1/'a'/3.0, max=3/'g'/NaN.
			REQUIRE(mm_rows[2][0] == Value::BOOLEAN(false));
			REQUIRE(mm_rows[2][4] == Value::INTEGER(1));
			REQUIRE(mm_rows[2][5] == Value::INTEGER(3));
			REQUIRE(mm_rows[2][10] == Value::DOUBLE(3.0));
			REQUIRE(std::isnan(DoubleValue::Get(mm_rows[2][11])));
			REQUIRE(mm_rows[2][12] == Value("a"));
			REQUIRE(mm_rows[2][13] == Value("g"));
			REQUIRE(mm_rows[2][14] == Value::INTERVAL(0, 1, 0));
			REQUIRE(mm_rows[2][15] == Value::INTERVAL(0, 3, 0));
		}

		// Mismatched summary/patch value errors.
		REQUIRE_THROWS_AS(ComputeWindowPatches(bi_spec, {{1, 0, {}}}), SerializationException);
		REQUIRE_THROWS_AS(ComputeWindowPatches(bi_spec, {{1, 0, {Value("bad")}}}), SerializationException);
		WindowPatchSpec cnt_spec {true, {LogicalType::BIGINT}, 0, {{WindowPatchKind::RUNNING_COUNT, 0, 0, 0}}};
		REQUIRE_THROWS_AS(ComputeWindowPatches(cnt_spec, {{1, 0, {Value(LogicalType::BIGINT)}}}),
		                  SerializationException);
		WindowPatchSpec min_spec {true, {LogicalType::VARCHAR}, 0, {{WindowPatchKind::RUNNING_MIN, 0, 0, 0}}};
		REQUIRE_THROWS_AS(ComputeWindowPatches(min_spec, {{1, 0, {Value::BIGINT(1)}}}), SerializationException);
		WindowPatchSpec avg_spec {
		    true, {LogicalType::DOUBLE, LogicalType::BIGINT}, 0, {{WindowPatchKind::RUNNING_AVG, 0, 1, 0}}};
		REQUIRE_THROWS_AS(ComputeWindowPatches(avg_spec, {{1, 0, {Value::DOUBLE(1.0), Value(LogicalType::BIGINT)}}}),
		                  SerializationException);
		REQUIRE_THROWS_AS(ApplyWindowPatch(*coll, out_types, spec, WindowPatchData {2, 0, 0, {}}, bm),
		                  SerializationException);

		// NULL stage outputs in ranking/count ops must throw SerializationException (never D_ASSERT or
		// InternalException).
		{
			auto null_rank_coll = make_uniq<ColumnDataCollection>(
			    allocator, vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT});
			null_rank_coll->Append(*Run(conn, "SELECT 1::BIGINT, NULL::BIGINT")->Fetch());

			WindowPatchSpec grp_spec {
			    true, {LogicalType::BIGINT, LogicalType::BIGINT}, 1, {{WindowPatchKind::ADD_PREFIX_GROUPS, 1, 0, 0}}};
			REQUIRE_THROWS_AS(ExtractWindowSummary(*null_rank_coll, grp_spec), SerializationException);

			const vector<pair<WindowPatchOp, LogicalType>> null_cases = {
			    {{WindowPatchKind::ADD_PREFIX_ROWS, 1, 0, 0}, LogicalType::BIGINT},
			    {{WindowPatchKind::ADD_PREFIX_GROUPS, 1, 0, 0}, LogicalType::BIGINT},
			    {{WindowPatchKind::NTILE, 1, 0, 4}, LogicalType::BIGINT},
			    {{WindowPatchKind::PERCENT_RANK, 1, 0, 0}, LogicalType::DOUBLE},
			    {{WindowPatchKind::CUME_DIST, 1, 0, 0}, LogicalType::DOUBLE},
			    {{WindowPatchKind::RUNNING_COUNT, 1, 0, 0}, LogicalType::BIGINT},
			};
			for (const auto &entry : null_cases) {
				WindowPatchSpec null_spec;
				null_spec.enabled = true;
				null_spec.input_column_count = 1;
				null_spec.stage_types = {LogicalType::BIGINT, LogicalType::BIGINT};
				null_spec.ops = {entry.first};
				WindowPatchData null_patch;
				null_patch.total_rows = 2;
				null_patch.prefix_rows = 1;
				null_patch.prefix_groups = 1;
				if (entry.first.kind == WindowPatchKind::RUNNING_COUNT) {
					null_patch.prefix_agg_values = {Value::BIGINT(1)};
				}
				REQUIRE_THROWS_AS(
				    ApplyWindowPatch(*null_rank_coll, {LogicalType::BIGINT, entry.second}, null_spec, null_patch, bm),
				    SerializationException);
			}
		}
	}

	SECTION("WindowHaloSpec::Validate, DecodeWindowExpression, and empty-worker multi-hop halos") {
		WindowHaloSpec hspec;
		hspec.enabled = true;
		hspec.input_types = {LogicalType::BIGINT};
		const vector<LogicalType> valid_halo_types = {LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::BIGINT};
		REQUIRE_NOTHROW(hspec.Validate(valid_halo_types));
		REQUIRE_THROWS_AS(hspec.Validate({LogicalType::BIGINT}), SerializationException);
		REQUIRE_THROWS_AS(hspec.Validate({LogicalType::BIGINT, LogicalType::BOOLEAN}), SerializationException);
		REQUIRE_THROWS_AS(hspec.Validate({LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::BIGINT}),
		                  SerializationException);
		REQUIRE_THROWS_AS(hspec.Validate({LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::VARCHAR}),
		                  SerializationException);
		hspec.rows_preceding = 200000;
		REQUIRE_THROWS_AS(hspec.Validate(valid_halo_types), SerializationException);
		hspec.rows_preceding = 1;
		hspec.has_range_halo = true;
		REQUIRE_THROWS_AS(hspec.Validate(valid_halo_types), SerializationException);
		hspec.rows_preceding = 0;
		REQUIRE_THROWS_AS(hspec.Validate(valid_halo_types), SerializationException);
		// global_first_needs_trailing requires global_first_rows > 1 and no conflicting halo modes.
		hspec.has_range_halo = false;
		hspec.global_first_needs_trailing = true;
		hspec.global_first_rows = 1;
		REQUIRE_THROWS_AS(hspec.Validate(valid_halo_types), SerializationException);
		hspec.global_first_rows = 3;
		hspec.global_last_rows = 1;
		REQUIRE_THROWS_AS(hspec.Validate(valid_halo_types), SerializationException);
		hspec.global_last_rows = 0;
		REQUIRE_NOTHROW(hspec.Validate(valid_halo_types));
		// Parameterless DECIMAL (PhysicalType::INVALID) is rejected by WindowHaloSpec::Validate.
		{
			const LogicalType bare_decimal(LogicalTypeId::DECIMAL);
			WindowHaloSpec bare_hspec;
			bare_hspec.enabled = true;
			bare_hspec.input_types = {bare_decimal};
			REQUIRE_THROWS_AS(bare_hspec.Validate({bare_decimal, LogicalType::BOOLEAN, LogicalType::BIGINT}),
			                  SerializationException);
		}

		// Trailing bytes, OOB column refs, type mismatches, and disallowed expression classes are rejected.
		const auto expr_bytes = EncodeWindowExpression(*conn.context, BoundReferenceExpression(LogicalType::BIGINT, 0));
		REQUIRE_THROWS_AS(DecodeWindowExpression(*conn.context, expr_bytes + "trailing", {LogicalType::BIGINT}),
		                  SerializationException);
		const auto oob_bytes =
		    EncodeWindowExpression(*conn.context, BoundReferenceExpression(LogicalType::BIGINT, 999));
		REQUIRE_THROWS_AS(DecodeWindowExpression(*conn.context, oob_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		const auto wrong_type_bytes =
		    EncodeWindowExpression(*conn.context, BoundReferenceExpression(LogicalType::VARCHAR, 0));
		REQUIRE_THROWS_AS(DecodeWindowExpression(*conn.context, wrong_type_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		const auto param_bytes = EncodeWindowExpression(*conn.context, BoundParameterExpression("p"));
		REQUIRE_THROWS_AS(DecodeWindowExpression(*conn.context, param_bytes, {LogicalType::BIGINT}),
		                  SerializationException);

		// ComputeRangeHaloRequests returns empty when !has_range_halo; ExtractRangeHaloSlices handles empty & all-NULL.
		WindowHaloSpec no_range;
		no_range.enabled = true;
		no_range.input_types = {LogicalType::BIGINT};
		REQUIRE(ComputeRangeHaloRequests(no_range, {{}, {}})[0].empty());
		auto empty_coll = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
		WindowHaloSpec range_spec;
		range_spec.enabled = true;
		range_spec.input_types = {LogicalType::BIGINT};
		range_spec.has_range_halo = true;
		range_spec.range_order_expr = expr_bytes;
		REQUIRE(ExtractRangeHaloSlices(*conn.context, *empty_coll, range_spec, {WindowHaloRangeSliceRequest {}},
		                               allocator)[0]
		            .empty());
		auto null_coll = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
		null_coll->Append(*Run(conn, "SELECT NULL::BIGINT")->Fetch());
		REQUIRE(ExtractRangeHaloSlices(*conn.context, *null_coll, range_spec, {WindowHaloRangeSliceRequest {}},
		                               allocator)[0]
		            .empty());

		// Multi-hop row-count, global_first, and global_last halos skipping an empty middle Worker [rows, empty, rows].
		const auto decode_collection = [&](const vector<string> &chunks, const vector<LogicalType> &types_p) {
			auto coll = make_uniq<ColumnDataCollection>(bm, types_p);
			ColumnDataAppendState append_state;
			coll->InitializeAppend(append_state);
			for (const auto &raw : chunks) {
				DataChunk decoded;
				ChunkCodec::DecodeRows(const_data_ptr_cast(raw.data()), raw.size(), types_p, decoded, allocator);
				if (decoded.size() > 0) {
					coll->Append(append_state, decoded);
				}
			}
			return coll;
		};
		const auto compute_all_deliveries = [&](const WindowHaloSpec &spec_p, const vector<WindowHaloInfoData> &infos) {
			vector<idx_t> row_counts(infos.size());
			vector<unique_ptr<ColumnDataCollection>> heads;
			vector<unique_ptr<ColumnDataCollection>> tails;
			for (idx_t p = 0; p < infos.size(); p++) {
				row_counts[p] = infos[p].row_count;
				heads.push_back(decode_collection(infos[p].head_chunks, spec_p.input_types));
				tails.push_back(decode_collection(infos[p].tail_chunks, spec_p.input_types));
			}
			vector<WindowHaloDelivery> deliveries(infos.size());
			for (idx_t t = 0; t < infos.size(); t++) {
				deliveries[t] = ComputeRowHaloDelivery(spec_p, t, row_counts, heads, tails, allocator);
			}
			return deliveries;
		};
		const auto decode_bigint_chunks = [&](const vector<string> &chunks) {
			vector<int64_t> values;
			for (const auto &raw : chunks) {
				DataChunk chunk;
				ChunkCodec::DecodeRows(const_data_ptr_cast(raw.data()), raw.size(), {LogicalType::BIGINT}, chunk,
				                       allocator);
				for (idx_t r = 0; r < chunk.size(); r++) {
					values.push_back(BigIntValue::Get(chunk.GetValue(0, r)));
				}
			}
			return values;
		};

		auto row_coll_0 = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
		row_coll_0->Append(*Run(conn, "SELECT range::BIGINT FROM range(0, 3)")->Fetch());
		auto row_coll_2 = make_uniq<ColumnDataCollection>(allocator, vector<LogicalType> {LogicalType::BIGINT});
		row_coll_2->Append(*Run(conn, "SELECT range::BIGINT FROM range(10, 13)")->Fetch());

		WindowHaloSpec prec_foll;
		prec_foll.enabled = true;
		prec_foll.input_types = {LogicalType::BIGINT};
		prec_foll.rows_preceding = 2;
		prec_foll.rows_following = 2;
		const auto i0 = ExtractWindowHaloInfo(*conn.context, *row_coll_0, prec_foll, allocator);
		const auto i1 = ExtractWindowHaloInfo(*conn.context, *empty_coll, prec_foll, allocator);
		const auto i2 = ExtractWindowHaloInfo(*conn.context, *row_coll_2, prec_foll, allocator);
		const auto d_pf = compute_all_deliveries(prec_foll, {i0, i1, i2});
		REQUIRE(decode_bigint_chunks(d_pf[0].leading_chunks).empty());
		REQUIRE(decode_bigint_chunks(d_pf[0].trailing_chunks) == vector<int64_t> {10, 11});
		REQUIRE(decode_bigint_chunks(d_pf[1].leading_chunks).empty());
		REQUIRE(decode_bigint_chunks(d_pf[1].trailing_chunks).empty());
		REQUIRE(decode_bigint_chunks(d_pf[2].leading_chunks) == vector<int64_t> {1, 2});
		REQUIRE(decode_bigint_chunks(d_pf[2].trailing_chunks).empty());

		WindowHaloSpec glob;
		glob.enabled = true;
		glob.input_types = {LogicalType::BIGINT};
		glob.global_first_rows = 2;
		glob.global_last_rows = 2;
		const auto g0 = ExtractWindowHaloInfo(*conn.context, *empty_coll, glob, allocator);
		const auto g1 = ExtractWindowHaloInfo(*conn.context, *row_coll_0, glob, allocator);
		const auto g2 = ExtractWindowHaloInfo(*conn.context, *empty_coll, glob, allocator);
		const auto g3 = ExtractWindowHaloInfo(*conn.context, *row_coll_2, glob, allocator);
		const auto d_glob = compute_all_deliveries(glob, {g0, g1, g2, g3});
		REQUIRE(decode_bigint_chunks(d_glob[3].leading_chunks) == vector<int64_t> {0, 1});
		REQUIRE(decode_bigint_chunks(d_glob[1].trailing_chunks) == vector<int64_t> {11, 12});
		const auto d_glob2 = compute_all_deliveries(glob, {g1, g2, g3, g0});
		REQUIRE(decode_bigint_chunks(d_glob2[0].trailing_chunks) == vector<int64_t> {11, 12});

		// global_first_needs_trailing delivers ordered trailing rows across an empty intermediate Worker.
		WindowHaloSpec nth_spec;
		nth_spec.enabled = true;
		nth_spec.input_types = {LogicalType::BIGINT};
		nth_spec.global_first_rows = 5;
		nth_spec.global_first_needs_trailing = true;
		const auto n0 = ExtractWindowHaloInfo(*conn.context, *row_coll_0, nth_spec, allocator);
		const auto n1 = ExtractWindowHaloInfo(*conn.context, *empty_coll, nth_spec, allocator);
		const auto n2 = ExtractWindowHaloInfo(*conn.context, *row_coll_2, nth_spec, allocator);
		const auto d_nth = compute_all_deliveries(nth_spec, {n0, n1, n2});
		REQUIRE(decode_bigint_chunks(d_nth[0].leading_chunks).empty());
		REQUIRE(decode_bigint_chunks(d_nth[0].trailing_chunks) == vector<int64_t> {10, 11});
		REQUIRE(decode_bigint_chunks(d_nth[2].leading_chunks) == vector<int64_t> {0, 1, 2});
		REQUIRE(decode_bigint_chunks(d_nth[2].trailing_chunks).empty());

		// AssembleWindowHaloCollection sets `is_local` and strictly monotonic `row_seq`.
		auto leading_2 = decode_collection(d_pf[2].leading_chunks, {LogicalType::BIGINT});
		auto trailing_2 = decode_collection(d_pf[2].trailing_chunks, {LogicalType::BIGINT});
		auto assembled = AssembleWindowHaloCollection(*row_coll_2, *leading_2, *trailing_2, valid_halo_types, bm);
		const auto assembled_rows = CollectRows(*assembled, allocator);
		REQUIRE(assembled_rows.size() == 5);
		const vector<int64_t> expected_vals = {1, 2, 10, 11, 12};
		const vector<bool> expected_local = {false, false, true, true, true};
		for (idx_t r = 0; r < 5; r++) {
			REQUIRE(assembled_rows[r][0] == Value::BIGINT(expected_vals[r]));
			REQUIRE(assembled_rows[r][1] == Value::BOOLEAN(expected_local[r]));
			REQUIRE(assembled_rows[r][2] == Value::BIGINT(static_cast<int64_t>(r)));
		}

		// ValidateHaloFrameChunks, ShouldFlushHaloBatch, and ExceedsHaloQuota boundary checks.
		REQUIRE_NOTHROW(ValidateHaloFrameChunks({"1234567890"}, {}, "test", /*max_multi=*/8, /*max_single=*/16));
		REQUIRE_THROWS_AS(
		    ValidateHaloFrameChunks({"12345678901234567"}, {}, "test", /*max_multi=*/8, /*max_single=*/16),
		    SerializationException);
		REQUIRE_THROWS_AS(ValidateHaloFrameChunks({"12345"}, {"6789"}, "test", /*max_multi=*/8, /*max_single=*/16),
		                  SerializationException);
		REQUIRE_FALSE(ShouldFlushHaloBatch(0, 0, 100, 16));
		REQUIRE(ShouldFlushHaloBatch(1, 1, 100, 16));
		REQUIRE(ShouldFlushHaloBatch(1, 100, 1, 16));
		REQUIRE(ShouldFlushHaloBatch(1, 10, NumericLimits<idx_t>::Maximum(), 16));
		REQUIRE_FALSE(ExceedsHaloQuota(0, 1, 100, 0, 100));
		REQUIRE(ExceedsHaloQuota(0, 1, 100, 1, 100));
		REQUIRE(ExceedsHaloQuota(0, 1, 200, 1, 100));
		REQUIRE(ExceedsHaloQuota(0, 1, 200, 0, 100));
		REQUIRE(ExceedsHaloQuota(MAX_HALO_TOTAL_CHUNKS, 1, 0, 0, 100));
		REQUIRE(ExceedsHaloQuota(MAX_HALO_TOTAL_CHUNKS + 1, 0, 0, 0, 100));
		REQUIRE(ExceedsHaloQuota(MAX_HALO_TOTAL_CHUNKS + 1, 1, 0, 0, 100));
	}
}

TEST_CASE("Stacked Hive-partitioned windows strip unsupported partition_columns on Workers (DSK-OPT-030)", "[window]") {
	TestCluster cluster(2, 2);
	TestDirectory dir;
	auto &conn = cluster.Coordinator();

	const auto hive_dir = dir.Path("hive_win");
	// Use 16 balanced Hive partitions so SplitScanFilesByPartition co-locates the scan across 2 Workers without a
	// REPARTITION exchange (keeping child.inputs empty in PlaceWindow).
	Run(conn, "COPY ("
	          "  SELECT r::BIGINT AS id, (r % 16)::BIGINT AS g, ((r * 37) % 19 - 9)::BIGINT AS i "
	          "  FROM range(0, 1600) t(r)"
	          ") TO '" +
	              hive_dir + "' (FORMAT parquet, PARTITION_BY (g))");
	Run(conn, "CREATE VIEW hive_win AS SELECT id, g, i FROM read_parquet('" + hive_dir +
	              "/*/*.parquet', hive_types = {'g': 'BIGINT'})");

	// Single partitioned window over a Hive-partitioned scan preserves file partitioning and stays co-located.
	const string single_sql = "SELECT id, g, count(DISTINCT i) OVER (PARTITION BY g ORDER BY id) AS c1 "
	                          "FROM hive_win ORDER BY id";
	const auto single_plan = Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + single_sql))[0];
	INFO(single_plan);
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(single_plan), "WINDOW"));
	REQUIRE_FALSE(StringUtil::Contains(single_plan, "\"REPARTITION\""));
	cluster.Compare(single_sql, /*ordered=*/true);

	// Co-located GROUP BY g followed by WINDOW PARTITION BY g has empty inputs and no file partition_columns.
	const string grp_win_sql = "SELECT g, grp_sum, sum(grp_sum) OVER (PARTITION BY g) "
	                           "FROM (SELECT g, sum(i) AS grp_sum FROM hive_win GROUP BY g) ORDER BY g";
	const auto grp_win_plan = Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + grp_win_sql))[0];
	INFO(grp_win_plan);
	REQUIRE_FALSE(StringUtil::Contains(grp_win_plan, "\"REPARTITION\""));
	cluster.Compare(grp_win_sql, /*ordered=*/true);

	// Independent oracle: evaluate each window in its own single-window subquery joined on unique id, avoiding
	// DuckDB's stacked Hive-partitioned PhysicalWindow bug.
	const string oracle_sql = "SELECT w1.id, w1.g, w1.c1, w2.c2, w3.c3 "
	                          "FROM ("
	                          "  SELECT id, g, count(DISTINCT i) OVER (PARTITION BY g ORDER BY id) AS c1 FROM hive_win"
	                          ") w1 "
	                          "JOIN ("
	                          "  SELECT id, round(cume_dist() OVER (PARTITION BY g ORDER BY i) * 4) / 4 AS c2 "
	                          "  FROM hive_win"
	                          ") w2 USING (id) "
	                          "JOIN ("
	                          "  SELECT id, sum(i) OVER (PARTITION BY g ORDER BY id DESC) AS c3 FROM hive_win"
	                          ") w3 USING (id) "
	                          "ORDER BY w1.id";
	Run(conn, "SET duckskein_execution = 'off'");
	const auto expected = Rows(*Run(conn, oracle_sql));
	REQUIRE(expected.size() == 1600);
	const auto expected_summary = Rows(*Run(conn, "SELECT count(*), sum(i) FROM hive_win"));
	Run(conn, "SET duckskein_execution = 'on'");

	const string stacked_sql = "SELECT id, g, "
	                           "       count(DISTINCT i) OVER (PARTITION BY g ORDER BY id) AS c1, "
	                           "       round(cume_dist() OVER (PARTITION BY g ORDER BY i) * 4) / 4 AS c2, "
	                           "       sum(i) OVER (PARTITION BY g ORDER BY id DESC) AS c3 "
	                           "FROM hive_win ORDER BY id";
	const auto stacked_plan = Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + stacked_sql))[0];
	INFO(stacked_plan);
	REQUIRE_FALSE(StringUtil::Contains(CoordinatorPlanPrefix(stacked_plan), "WINDOW"));
	REQUIRE_FALSE(StringUtil::Contains(stacked_plan, "\"REPARTITION\""));

	REQUIRE(Rows(*cluster.RunDistributed(stacked_sql)) == expected);

	Run(conn, "SET preserve_insertion_order = false");
	Run(conn, "SET debug_force_external = true");
	REQUIRE(Rows(*cluster.RunDistributed(stacked_sql)) == expected);

	// Workers must remain healthy (not invalidated) for subsequent distributed queries.
	REQUIRE(Rows(*cluster.RunDistributed("SELECT count(*), sum(i) FROM hive_win")) == expected_summary);
}
