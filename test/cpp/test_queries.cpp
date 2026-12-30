#include "test_cluster.hpp"

#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

#include <filesystem>
#include <regex>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

void PlusOne(DataChunk &arguments, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, int64_t>(arguments.data[0], result, arguments.size(),
	                                         [](int64_t value) { return value + 1; });
}

// Like the function of the shell with this name, which DuckDB itself does not have
void EnvironmentVariable(DataChunk &arguments, ExpressionState &, Vector &result) {
	result.Reference(arguments.data[0]);
}

// Registers lambda_plus_one, which only runs in this process, as the functions of the Python client do.
void RegisterClientFunction(Connection &connection) {
	scalar_function_t add = PlusOne;
	CreateScalarFunctionInfo info(ScalarFunction(
	    "lambda_plus_one", {LogicalType::BIGINT}, LogicalType::BIGINT,
	    [add](DataChunk &arguments, ExpressionState &state, Vector &result) { add(arguments, state, result); }));
	connection.context->RegisterFunction(info);
}

void CPlusOne(duckdb_function_info, duckdb_data_chunk input, duckdb_vector output) {
	const auto *values = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(input, 0)));
	auto *result = static_cast<int64_t *>(duckdb_vector_get_data(output));
	for (idx_t row = 0; row < duckdb_data_chunk_get_size(input); row++) {
		result[row] = values[row] + 1;
	}
}

} // namespace

TEST_CASE("Distributed aggregates give the results of a local run (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	fixture.CompareAll({
	    "SELECT count(*), count(n), sum(n), min(s), max(s), avg(d), bool_and(n > 0) FROM fact",
	    "SELECT a, count(*), sum(d), avg(n), min(ts), round(stddev(i), 6) FROM fact GROUP BY a",
	    "SELECT a, b, count(*) FROM fact GROUP BY a, b",
	    "SELECT a, count(*) FILTER (WHERE n > 50), sum(i) FILTER (WHERE b = 1) FROM fact GROUP BY a",
	    "SELECT count(*) FILTER (WHERE n > 50), max(i) FILTER (WHERE b = 1) FROM fact",
	    "SELECT s, sum(i) FILTER (WHERE a > 5) FROM fact GROUP BY s",
	    "SELECT a, count(DISTINCT s), count(*) FROM fact GROUP BY a",
	    "SELECT count(DISTINCT n), sum(DISTINCT a) FROM fact",
	    "SELECT count(DISTINCT n) FROM fact",
	    "SELECT count(DISTINCT n), sum(DISTINCT n), avg(DISTINCT n) FROM fact",
	    "SELECT count(DISTINCT n), count(n), sum(i), max(s) FROM fact",
	    "SELECT count(DISTINCT n) FILTER (WHERE b < 3), count(*) FROM fact",
	    "SELECT count(DISTINCT (a, b)), count(DISTINCT s) FROM fact",
	    "SELECT count(DISTINCT s) FROM fact WHERE i < 0",
	    "SELECT string_agg(DISTINCT s, ',' ORDER BY s), median(DISTINCT n) FROM fact",
	    "SELECT count(DISTINCT i % 3 = 0) FROM fact",
	    "SELECT count(DISTINCT a) FROM (SELECT a, sum(i) FROM fact GROUP BY a)",
	    "SELECT a, b, grouping(a), grouping(a, b), count(*), sum(i) FROM fact GROUP BY ROLLUP (a, b)",
	    "SELECT a, b, s, count(*) FROM fact GROUP BY GROUPING SETS ((a, b), (s), ())",
	    "SELECT a, b, count(*) FROM fact GROUP BY CUBE (a, b)",
	    "SELECT a, string_agg(s, ',' ORDER BY i) FROM fact GROUP BY a",
	    "SELECT a, median(i), quantile_cont(d, 0.3), mode(b ORDER BY b) FROM fact GROUP BY a",
	    "SELECT a, arg_max(s, i), first(i ORDER BY i), last(i ORDER BY i) FROM fact GROUP BY a",
	    "SELECT a + b AS c, count(*) FROM fact GROUP BY c HAVING count(*) > 100",
	    "SELECT st.x, st.y, count(*) FROM fact GROUP BY ALL",
	    "SELECT st, count(*) FROM fact GROUP BY st",
	    "SELECT DISTINCT a, b FROM fact",
	    "SELECT DISTINCT ON (a) a, i FROM fact ORDER BY a, i",
	    "SELECT count(*) FROM (SELECT DISTINCT s FROM fact LIMIT 7)",
	    "SELECT count(*), count(DISTINCT s) FROM (SELECT DISTINCT s FROM fact LIMIT 7 OFFSET 45)",
	    "SELECT DISTINCT a, b FROM fact LIMIT 1000",
	    "SELECT count(*), min(i % 13 - a) FROM (SELECT DISTINCT ON (a) a, i FROM fact LIMIT 9)",
	    "SELECT count(*) FROM (SELECT DISTINCT a, b FROM fact)",
	    "SELECT s COLLATE NOCASE AS c, count(*) FROM fact GROUP BY c",
	    "SELECT any_value(c) IN ('a', 'A') FROM (SELECT CASE WHEN a < 6 THEN 'a' ELSE 'A' END COLLATE NOCASE AS c "
	    "FROM fact) GROUP BY c",
	    "SELECT count(DISTINCT CASE WHEN a < 6 THEN s ELSE upper(s) END COLLATE NOCASE) FROM fact",
	    "SELECT approx_count_distinct(i), any_value(1), arg_min(s, i), arg_max(l, i) FROM fact",
	    "SELECT a, approx_count_distinct(i) > 0 FROM fact GROUP BY a",
	    "SELECT a, list(i ORDER BY i)[1:3], histogram(b) FROM fact GROUP BY a",
	    "SELECT a, b, grouping(a, b) FROM fact GROUP BY ROLLUP (a, b)",
	    "SELECT sum(v) FROM small",
	    // intervals, narrow types, nested groups
	    "SELECT avg(ts), avg(ts) FILTER (WHERE b = 1) FROM fact",
	    "SELECT a, avg(ts) FROM fact GROUP BY a",
	    "SELECT a, avg(d) FILTER (WHERE b < 3), min(d) FILTER (WHERE b > 5), sum(b::UTINYINT), "
	    "round(avg(n::FLOAT), 3) FROM fact GROUP BY a",
	    "SELECT a::UTINYINT AS t, bit_xor(i), bit_and(i), bit_or(i) FROM fact GROUP BY t",
	    "SELECT [s] AS k, count(*) FROM fact GROUP BY k",
	    "SELECT [s]::VARCHAR[1] AS k, count(*) FROM fact GROUP BY k",
	    "SELECT {'x': s, 'y': s COLLATE NOCASE} AS k, count(*) FROM fact GROUP BY k",
	    "SELECT a + 1 AS x, b, count(*) FROM fact GROUP BY ROLLUP (x, b)",
	    // no rows
	    "SELECT count(*), sum(i), min(s), avg(d), list(i) FROM fact WHERE i < 0",
	    "SELECT a, count(*) FROM fact WHERE i < 0 GROUP BY a",
	});
}

TEST_CASE("Distributed joins give the results of a local run (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	string long_list = "0";
	for (idx_t i = 2; i <= 40000; i += 3) {
		long_list += "," + std::to_string(i);
	}
	fixture.CompareAll({
	    "SELECT count(*), sum(i) FROM fact JOIN dim ON a = k",
	    "SELECT name, count(*) FROM fact LEFT JOIN dim ON n = k GROUP BY name",
	    "SELECT name, count(*) FROM fact RIGHT JOIN dim ON n = k AND a < 5 GROUP BY name",
	    "SELECT count(i), count(k), count(*) FROM fact FULL JOIN dim ON n = k + 60",
	    "SELECT i, name FROM fact, dim WHERE i = k",
	    "SELECT count(*) FROM fact WHERE n IN (SELECT k FROM dim WHERE category = 1)",
	    "SELECT count(*) FROM fact WHERE n NOT IN (SELECT k FROM dim WHERE category = 1)",
	    "SELECT count(*) FROM dim WHERE NOT EXISTS (FROM fact WHERE n = k)",
	    "SELECT a, n IN (SELECT k FROM dim WHERE k > 50) AS m, count(*) FROM fact GROUP BY ALL",
	    "SELECT count(*), sum(v) FROM fact JOIN small ON b = k",
	    "SELECT count(*), sum(v) FROM small RIGHT JOIN fact ON b = k",
	    "SELECT count(*), sum(c) FROM fact JOIN (SELECT k, count(*) AS c FROM small GROUP BY k) ON b = k",
	    "SELECT count(*) FROM fact JOIN (SELECT k, random() AS r FROM small WHERE random() >= 0) ON b = k AND r < 2",
	    "SELECT count(*) FROM fact JOIN (SELECT DISTINCT s, a FROM fact) d ON fact.s = d.s AND d.a = 1",
	    "SELECT count(*) FROM small LEFT JOIN fact ON b = k AND i < 100",
	    "SELECT count(*), sum(k) FROM fact JOIN dim ON i < k",
	    "SELECT count(*) FROM fact JOIN dim ON i < k AND i + 10 > k",
	    "SELECT count(*) FROM fact JOIN dim ON i = k OR a = k",
	    "SELECT count(*) FROM fact LEFT JOIN dim ON i % 100 = k % 100 AND name <> s",
	    "SELECT count(*), sum(small.k) FROM small, dim, (SELECT max(i) AS m FROM fact)",
	    "SELECT count(*) FROM fact f1 JOIN fact f2 USING (i) JOIN dim ON f1.a = k WHERE category < 2",
	    "SELECT f1.i, f2.s FROM fact f1 JOIN fact f2 ON f1.i = f2.i AND f1.s = f2.s WHERE f1.a = 1",
	    "SELECT i, name FROM fact ASOF JOIN dim ON ts >= since WHERE a = 3",
	    "SELECT i, name FROM fact ASOF JOIN dim ON a = category AND ts >= since",
	    "SELECT i, name FROM fact ASOF LEFT JOIN dim ON a = category AND ts > since",
	    "SELECT name, i FROM dim ASOF JOIN fact ON since >= ts",
	    "SELECT name, i FROM dim ASOF LEFT JOIN fact ON category = n AND since <= ts",
	    "SELECT f.i, g.i FROM fact f ASOF JOIN fact g ON f.n = g.a AND f.ts > g.ts",
	    "SELECT count(*) FROM (SELECT s COLLATE NOCASE AS s FROM fact) f JOIN "
	    "(SELECT upper(s) COLLATE NOCASE AS s FROM fact WHERE i < 100) g USING (s)",
	    "SELECT count(*) FROM fact JOIN (VALUES (1, 'one'), (2, 'two')) v(k, name) ON a = v.k",
	    "SELECT count(*) FROM fact JOIN (VALUES (floor(random()) + 1), (2)) v(k) ON a = v.k",
	    "SELECT count(*) FROM fact WHERE i IN (" + long_list + ")",
	    "SELECT count(*) FROM fact WHERE d > (SELECT avg(d) FROM fact)",
	    // correlated subqueries
	    "SELECT i, (SELECT max(k) FROM dim WHERE k < a) FROM fact WHERE i < 3000",
	    "SELECT name, (SELECT count(*) FROM fact WHERE n = k) FROM dim",
	    "SELECT count(*) FROM fact f WHERE d > (SELECT avg(d) FROM fact g WHERE g.a = f.a)",
	    "SELECT name, s FROM dim, LATERAL (SELECT s FROM fact WHERE n = k ORDER BY i LIMIT 2)",
	    // marks and several conditions
	    "SELECT count(*) FROM fact WHERE n IN (SELECT k FROM dim WHERE category = 1) OR i > 11000",
	    "SELECT a, a IN (SELECT k FROM dim WHERE k > 5) FROM (SELECT a, sum(i) FROM fact GROUP BY a)",
	    "SELECT count(*) FROM small WHERE EXISTS (FROM fact WHERE n = k)",
	    "SELECT count(*) FROM fact JOIN dim ON a = k AND n + 1 = category + 1 AND (n + category) % 2 = 0",
	    "SELECT count(*) FROM (SELECT (n / 2)::DOUBLE AS x FROM fact) JOIN (SELECT (k / 2)::DOUBLE AS x FROM dim) "
	    "USING (x)",
	    "SELECT name, total FROM dim JOIN (SELECT a, sum(i) AS total FROM fact GROUP BY a) ON k = a",
	});
}

TEST_CASE("Other distributed operators give the results of a local run (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	const auto files = fixture.Files("fact");
	fixture.CompareAll({
	    "SELECT i, sum(d) OVER (PARTITION BY a ORDER BY i) FROM fact",
	    "SELECT i, row_number() OVER (ORDER BY i DESC), lag(s) OVER (PARTITION BY a, b ORDER BY i) FROM fact",
	    "SELECT i, a FROM fact QUALIFY row_number() OVER (PARTITION BY a ORDER BY i) <= 2",
	    "SELECT i, count(*) OVER () FROM fact WHERE i < 5000",
	    "SELECT i, u FROM fact, unnest(l) t(u) WHERE a = 1",
	    "SELECT unnest(l), i FROM fact WHERE b = 2",
	    "SELECT i FROM fact UNION ALL SELECT k FROM dim",
	    "SELECT a FROM fact UNION SELECT k FROM dim",
	    "SELECT i, count(*) FROM (SELECT i FROM fact UNION ALL SELECT k FROM small) GROUP BY i",
	    "SELECT a, count(*) FROM (SELECT a, i FROM fact UNION ALL SELECT k, v FROM small "
	    "UNION ALL VALUES (1, 2), (NULL, 3)) GROUP BY a",
	    "SELECT a, c FROM ((SELECT a, count(*) AS c FROM fact GROUP BY a) UNION ALL SELECT k, v FROM small) "
	    "JOIN dim ON a = k",
	    "SELECT a FROM fact EXCEPT SELECT k FROM dim WHERE k < 5",
	    "SELECT n FROM fact INTERSECT SELECT k FROM dim",
	    "WITH t AS MATERIALIZED (SELECT a, count(*) AS c FROM fact GROUP BY a) "
	    "SELECT * FROM t t1 JOIN t t2 ON t1.a = t2.a + 1",
	    "WITH RECURSIVE t(k, depth) AS (SELECT k, 0 FROM dim WHERE k < 3 UNION ALL "
	    "SELECT t.k + 3, depth + 1 FROM t WHERE t.k < 30) SELECT * FROM t",
	    "PIVOT (SELECT a, b, i FROM fact) ON b USING sum(i) GROUP BY a",
	    "SELECT list_transform(l, lambda x: x * 2), st.y, strftime(ts, '%Y-%m') FROM fact WHERE a = 2",
	    "SELECT count(*) FROM fact WHERE random() >= 0",
	    "SELECT count(*) FROM fact WHERE now() = transaction_timestamp()",
	    "SELECT a, row_number() OVER (PARTITION BY a ORDER BY x) FROM (SELECT a, sum(i) AS x FROM fact GROUP BY a)",
	    "SELECT i, row_number() OVER (PARTITION BY b + 1 ORDER BY i) FROM fact",
	    "SELECT i, row_number() OVER (PARTITION BY s COLLATE NOCASE ORDER BY i) FROM fact",
	    "SELECT i, sum(n) OVER (PARTITION BY a), count(*) OVER (PARTITION BY b) FROM fact",
	    "SELECT a, unnest([c, c + 1]) FROM (SELECT a, count(*) AS c FROM fact GROUP BY a)",
	    "SELECT i FROM fact UNION ALL SELECT 99999 UNION ALL VALUES (1), (NULL)",
	    "WITH RECURSIVE r(k, depth) AS (SELECT i, 1 FROM fact WHERE i < 10 UNION ALL "
	    "SELECT k + 1, depth + 1 FROM r WHERE depth < 3) FROM r",
	    "WITH RECURSIVE r(k, depth) USING KEY (k) AS (SELECT i, 1 FROM fact WHERE i < 5 UNION "
	    "SELECT k + 100000, depth + 1 FROM r WHERE depth < 3) FROM r",
	});
	Run(fixture.cluster.Coordinator(), "SET duckskein_exchange_credit_bytes = 1048576");
	fixture.CompareAll(
	    {
	        "SELECT i, s FROM fact",
	        "SELECT i FROM fact WHERE a = 3 LIMIT 20 OFFSET 7",
	        "SELECT i, d FROM fact ORDER BY d DESC, i LIMIT 25",
	        "SELECT i, s FROM fact ORDER BY s, i",
	        // more than the consumer gives credit for at once
	        "SELECT i, repeat(s, 1000) FROM fact",
	        "SELECT i FROM fact WHERE a = 1 UNION ALL SELECT k FROM dim",
	        "SELECT i, row_number() OVER () FROM fact",
	        "SELECT filename, file_row_number, i FROM read_parquet(" + files +
	            ", filename = true, file_row_number = true)",
	    },
	    /*ordered=*/true);
	// Disable compression so the repetitive 1000x string payload exceeds the 1 MiB credit window on the wire.
	Run(fixture.cluster.Coordinator(), "SET duckskein_exchange_compression = 'none'");
	fixture.CompareAll({"SELECT i, repeat(s, 1000) FROM fact"}, /*ordered=*/true);
}

TEST_CASE("Workers restore functions as they were bound (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Run(connection, "SET TimeZone = 'UTC'");
	const auto directory = fixture.directory.Path("functions");
	Run(connection, "COPY (SELECT TIMESTAMPTZ '0001-01-01 00:00:00+00' + INTERVAL (range * 37 - 40000) DAY AS ts, "
	                "(range % 19999 - 9999)::DECIMAL(4, 0) AS d FROM range(20000)) TO '" +
	                    directory + "' (FORMAT parquet, PER_THREAD_OUTPUT, ROW_GROUP_SIZE 2048)");
	const auto files = "read_parquet('" + directory + "/*.parquet')";
	fixture.CompareAll({
	    // The filter skips row groups by the bounds of a function that is monotonic for some parts only.
	    "SELECT count(*) FROM " + files + " WHERE date_trunc('era', ts) < TIMESTAMPTZ '0001-01-01 00:00:00+00'",
	    "SELECT count(*) FROM " + files + " WHERE date_trunc('century', ts) >= TIMESTAMPTZ '0001-01-01 00:00:00+00'",
	    "SELECT count(*) FROM " + files + " WHERE date_trunc('month', ts) = TIMESTAMPTZ '0101-03-01 00:00:00+00'",
	    // Rounding casts its argument to a wider type.
	    "SELECT sum(round(d, -1)), min(trunc(d, -2)), max(round_even(d, -1)) FROM " + files,
	    "SELECT round(d * 0.01, 1) AS r, count(*) FROM " + files + " GROUP BY r",
	});
}

TEST_CASE("Workers join files with the tables of the Coordinator (DSK-OPT-025)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Run(connection, "CREATE TABLE names AS SELECT i AS k, 'name ' || i AS name, i % 3 AS part FROM range(13) r(i)");
	Run(connection, "INSERT INTO names VALUES (NULL, 'nobody', 0), (3, 'again', 1)");
	Run(connection, "CREATE TABLE parts AS SELECT i AS part, 'part ' || i AS label FROM range(3) r(i)");
	const vector<string> queries = {
	    "SELECT i, name FROM fact JOIN names ON a = k",
	    "SELECT name, count(*), sum(i) FROM fact JOIN names ON a = k GROUP BY name",
	    "SELECT name, count(*) FROM fact LEFT JOIN names ON n = k GROUP BY name",
	    "SELECT name, count(i) FROM fact RIGHT JOIN names ON n = k AND i < 50 GROUP BY name",
	    "SELECT count(*) FROM fact WHERE n IN (SELECT k FROM names)",
	    "SELECT count(*) FROM fact WHERE n NOT IN (SELECT k FROM names WHERE k IS NOT NULL)",
	    "SELECT count(*) FROM fact WHERE n NOT IN (SELECT k FROM names)",
	    "SELECT count(*), sum(k) FROM fact JOIN names ON i < k",
	    "SELECT count(*), sum(k) FROM fact, names",
	    // two tables of the Coordinator, in one stage and in stages that follow each other
	    "SELECT name, label, count(*) FROM fact JOIN names ON a = k JOIN parts ON b = parts.part GROUP BY ALL",
	    "SELECT label, count(*) FROM fact JOIN names ON a = k JOIN parts USING (part) GROUP BY label",
	    "SELECT c, label FROM (SELECT b, count(*) AS c FROM fact JOIN names ON a = k GROUP BY b) JOIN parts ON b = "
	    "part",
	    // rows that the Workers send, and get back
	    "WITH keys AS MATERIALIZED (SELECT DISTINCT a FROM fact WHERE i < 5) "
	    "SELECT count(*), (SELECT count(*) FROM keys) FROM fact JOIN keys USING (a)",
	    "SELECT count(*) FROM fact f WHERE d > (SELECT 0.5 * avg(d) FROM fact g WHERE g.a = f.a) AND b = 1",
	    // The only copy of the rows is read by both sides.
	    "SELECT count(*) FROM fact JOIN names ON a = k UNION ALL SELECT count(*) FROM dim JOIN names USING (k)",
	    // The Coordinator stops first.
	    "SELECT count(*) FROM (SELECT i FROM fact JOIN names ON a = k LIMIT 5)",
	    "SELECT count(*) FROM fact JOIN (FROM names WHERE k > 100) ON a = k",
	};
	fixture.CompareAll(queries);
	fixture.CompareAll(
	    {"SELECT i, name FROM fact JOIN parts ON b = part JOIN names ON a = k ORDER BY i, name LIMIT 100"},
	    /*ordered=*/true);

	SECTION("With spooled exchanges") {
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path("spool") + "'");
		fixture.CompareAll(queries);
		// Several threads of a Worker read a file, and their LIMIT needs to know the order of its rows.
		fixture.CompareAll({"SELECT count(*), max(k) FROM dim RIGHT JOIN (SELECT sum(1) AS c FROM (SELECT i FROM fact "
		                    "UNION ALL SELECT i FROM fact LIMIT 100 OFFSET 700)) ON k = c"});
	}
	SECTION("In one thread") {
		Run(connection, "SET threads = 1");
		fixture.CompareAll(queries);
	}
	SECTION("More rows than the Workers give credit for at once") {
		Run(connection, "SET duckskein_exchange_credit_bytes = 1048576");
		// Disable compression so repetitive wide payloads exceed the 1 MiB credit window on the wire.
		Run(connection, "SET duckskein_exchange_compression = 'none'");
		Run(connection, "CREATE TABLE wide AS SELECT i AS k, repeat('x', 3000) || i AS pad FROM range(2000) r(i)");
		const string sql =
		    "SELECT count(*), max(pad) FROM (SELECT f.i FROM fact f, fact g WHERE f.a = g.a) JOIN wide ON i = k";
		fixture.CompareAll({sql});
		Run(connection, "SET duckskein_exchange_compression = 'auto'");
		fixture.CompareAll({sql});
	}
	SECTION("A union whose inputs the Workers read one after the other") {
		// With few threads and large inputs, DuckDB does not even build the hash tables of the second input before the
		// first one has ended. Nobody reads the rows of the first input until the Coordinator has sent all of `keys`.
		for (idx_t worker = 0; worker < 3; worker++) {
			Connection session(fixture.cluster.Instance(worker));
			Run(session, "SET threads = 1");
		}
		Run(connection, "SET duckskein_exchange_credit_bytes = 1048576");
		const auto many = fixture.directory.Path("many.parquet");
		Run(connection, "COPY (SELECT range AS i FROM range(2000000)) TO '" + many + "'");
		Run(connection, "CREATE TABLE keys AS SELECT range * 3 AS i FROM range(500000)");
		fixture.CompareAll({"SELECT len(list(i)), max(text) FROM (SELECT i, name AS text FROM '" + many +
		                    "' JOIN names ON i % 13 = k UNION ALL SELECT i, 'key' FROM '" + many +
		                    "' JOIN keys USING (i))"});
	}
	SECTION("An error of the Coordinator's part") {
		const string sql = "SELECT max(x) FROM fact JOIN (SELECT k, name::INTEGER AS x FROM names) ON a = k";
		REQUIRE_THAT(fixture.cluster.FailDistributed(sql), Contains("Could not convert string"));
		fixture.CompareAll({queries[0]});
	}
	SECTION("The rows of a transaction that has not been committed") {
		Run(connection, "BEGIN");
		Run(connection, "INSERT INTO names VALUES (5, 'uncommitted', 0)");
		fixture.CompareAll({queries[1]});
		Run(connection, "ROLLBACK");
	}
}

TEST_CASE("Stages stop when nobody needs their rows (DSK-EXCHANGE-019)", "[queries]") {
	QueryFixture fixture;
	Run(fixture.cluster.Coordinator(), "SET duckskein_exchange_credit_bytes = 1048576");
	// Both joins would have far more rows than there is credit for.
	for (const auto *sql : {
	         "SELECT f1.i, repeat(f2.s, 500) FROM fact f1 JOIN fact f2 ON f1.s = f2.s LIMIT 3",
	         "SELECT f1.i, f3.i FROM fact f1 JOIN fact f2 ON f1.s = f2.s JOIN fact f3 ON f2.i = f3.i LIMIT 3",
	     }) {
		REQUIRE(Rows(*fixture.cluster.RunDistributed(sql)).size() == 3);
	}
	REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT sum(active_queries) FROM duckskein_workers()") == "0");
}

TEST_CASE("The Coordinator evaluates what Workers cannot restore (DSK-IR-004, DSK-DIFF-002)", "[queries]") {
	QueryFixture fixture;
	string sum = "i";
	string condition = "i % 7 <> 0";
	for (idx_t i = 1; i <= 600; i++) {
		sum += " + " + to_string(i) + " * a";
		condition += " AND i <> " + to_string(i) + " * a";
	}
	fixture.CompareAll({
	    // needs a constant argument, which is a column in the physical plan
	    "SELECT approx_top_k(CASE WHEN a = 1 THEN 1 ELSE 2 END, 1) FROM fact",
	    "SELECT a, approx_top_k(1, 2) FROM fact GROUP BY a",
	    // DuckDB allows 1000 levels, a Worker about 500
	    "SELECT max(" + sum + ") FROM fact",
	    "SELECT count(*) FROM fact WHERE " + condition,
	});
}

TEST_CASE("Workers accept the operators that the settings of the user lead to (DSK-IR-004)", "[queries]") {
	TestTables tables;
	// one file, as DuckDB has no statistics about several ones
	const auto file = "'" + tables.Directory().Path("fact.parquet") + "'";
	Run(tables.Cluster().Coordinator(),
	    "COPY (SELECT i, TIMESTAMP '2020-01-01' + to_seconds(i * 1000) AS t FROM range(30000) r(i)) TO " + file +
	        " (ROW_GROUP_SIZE 5000)");
	Run(tables.Cluster().Coordinator(), "SET perfect_ht_threshold = 23");
	// DuckDB knows the ranges of these functions. Together, they take more than 20 bits.
	const string query = "SELECT month(t), hour(t), minute(t), second(t), median(i) FROM " + file + " GROUP BY ALL";
	REQUIRE_THAT(GetPlan(*tables.Cluster().RunDistributed("EXPLAIN " + query)), Contains("Perfect Hash Group By"));
	tables.Cluster().Compare(query);
}

TEST_CASE("Queries end although a Worker needs no rows of one of its inputs (DSK-EXCHANGE-006)", "[queries]") {
	TestTables tables;
	// Each Worker has more rows of `a` and `b` for each other one than there is credit for. All rows of `c` have the
	// same key, so only one Worker needs rows of `a`. Until it has all of them, it does not read `b`, and nobody gets
	// all of `b`. So the stages of the others do not end, although they are done with `a`.
	tables.Create("a", 30000, "i AS k, i % 1000 AS n, repeat('a', 1000) || i AS s");
	tables.Create("b", 60000, "i AS k, repeat('b', 500) || i AS s");
	tables.Create("c", 20000, "7::BIGINT AS k, i AS n, repeat('c', 100) || i AS s");
	auto &coordinator = tables.Cluster().Coordinator();
	Run(coordinator, "SET duckskein_exchange_credit_bytes = 1048576");
	// Disable compression so repetitive padding strings exceed the 1 MiB credit window on every remote pair.
	Run(coordinator, "SET duckskein_exchange_compression = 'none'");
	// The last condition only makes `c` too wide for copies.
	const string inner =
	    "(SELECT a.k, a.s FROM a JOIN c ON a.k = c.k AND a.n = c.n % 1000 AND length(a.s) <> length(c.s)) j USING (k)";
	const string query = GENERATE_COPY("SELECT count(*), max(b.s), max(j.s) FROM b LEFT JOIN " + inner,
	                                   "SELECT count(*), max(b.s), max(j.s) FROM b FULL JOIN " + inner,
	                                   "SELECT count(*), max(b.s) FROM b ANTI JOIN " + inner);
	INFO(GetPlan(*tables.Cluster().RunDistributed("EXPLAIN " + query)));
	{
		BackgroundQuery running(coordinator, query);
		REQUIRE(running.EndsWithin(std::chrono::seconds(60)));
	}
	tables.Cluster().Compare(query);
	Run(coordinator, "SET duckskein_exchange_compression = 'auto'");
	tables.Cluster().Compare(query);
}

TEST_CASE("Statements that change the database read files on the Workers (DSK-WRITE-001)", "[queries]") {
	QueryFixture fixture;
	auto &cluster = fixture.cluster;
	auto &connection = cluster.Coordinator();
	const auto expected = [&](const string &sql) {
		Run(connection, "SET duckskein_execution = 'off'");
		return Rows(*Run(connection, sql));
	};
	const auto rows = [&](const string &sql) {
		Run(connection, "SET duckskein_execution = 'on'");
		return Rows(*Run(connection, sql));
	};

	cluster.RunDistributed("CREATE TABLE stored AS SELECT i, a, s FROM fact");
	REQUIRE(rows("FROM stored") == expected("SELECT i, a, s FROM fact"));

	SECTION("INSERT, UPDATE, DELETE and MERGE") {
		REQUIRE(Rows(*cluster.RunDistributed("INSERT INTO stored SELECT i + 100000, a, s FROM fact WHERE a = 1")) ==
		        expected("SELECT count(*) FROM fact WHERE a = 1"));
		cluster.RunDistributed("UPDATE stored SET s = name FROM dim WHERE stored.a = dim.k");
		REQUIRE(rows("SELECT count(*) FROM stored WHERE s = 'name' || a") == rows("SELECT count(*) FROM stored"));
		cluster.RunDistributed("DELETE FROM stored USING dim WHERE stored.a = dim.k AND category = 0");
		REQUIRE(rows("SELECT count(*) FROM stored WHERE a % 4 = 0") == vector<string> {"0"});
		cluster.RunDistributed("MERGE INTO stored USING (SELECT i, a, s FROM fact) f ON stored.i = f.i "
		                       "WHEN NOT MATCHED THEN INSERT VALUES (f.i, f.a, 'merged')");
		REQUIRE(rows("SELECT count(*) FROM stored WHERE s = 'merged'") ==
		        expected("SELECT count(*) FROM fact WHERE a % 4 = 0"));
	}
	SECTION("In a transaction that is rolled back") {
		Run(connection, "BEGIN");
		cluster.RunDistributed("INSERT INTO stored SELECT i, a, s FROM fact");
		REQUIRE(rows("SELECT count(*) FROM stored") == vector<string> {"24000"});
		Run(connection, "ROLLBACK");
		REQUIRE(rows("SELECT count(*) FROM stored") == vector<string> {"12000"});
	}
	SECTION("Joins with stored and temporary tables") {
		Run(connection, "CREATE TEMP TABLE chosen AS SELECT range AS k FROM range(3)");
		fixture.CompareAll({
		    "SELECT count(*), sum(fact.i) FROM fact JOIN stored USING (i) WHERE stored.a = 1",
		    "SELECT k, count(*) FROM fact JOIN chosen ON a = k GROUP BY k",
		    "SELECT name FROM dim WHERE k IN (FROM chosen)",
		});
	}
	SECTION("An error in the middle") {
		const auto error = cluster.FailDistributed("INSERT INTO stored SELECT i, a, "
		                                           "CASE WHEN i = 11999 THEN error('bad row') ELSE s END FROM fact");
		REQUIRE_THAT(error, Contains("bad row"));
		REQUIRE(rows("SELECT count(*) FROM stored") == vector<string> {"12000"});
	}
}

TEST_CASE("Rows keep their order while all Workers send at once (DSK-EXCHANGE-014)", "[queries]") {
	const auto threads = GENERATE(as<idx_t>(), 1, 2, 16);
	const auto memory_limit = GENERATE(as<string>(), "", "150MB");
	CAPTURE(threads, memory_limit);
	TestCluster cluster(3, threads);
	auto &connection = cluster.Coordinator();
	TestDirectory directory;
	constexpr idx_t ROWS = 900000;
	for (idx_t file = 0; file < 6; file++) {
		Run(connection, StringUtil::Format("COPY (SELECT i, 'text ' || i AS s, hash(i) AS h FROM range(%llu, %llu) "
		                                   "t(i)) TO '%s'",
		                                   file * ROWS / 6, (file + 1) * ROWS / 6,
		                                   directory.Path(std::to_string(file) + ".parquet")));
	}
	if (!memory_limit.empty()) {
		Run(connection, "SET memory_limit = '" + memory_limit + "'");
	}
	// The first Worker is the slowest.
	const auto query = StringUtil::Format("SELECT * FROM '%s' WHERE i %% 10 <> 0 AND (i >= %llu OR sha256(s) <> s)",
	                                      directory.Path("*.parquet"), ROWS / 3);
	const auto require_order = [&](const string &rows) {
		Run(connection, "SET duckskein_execution = 'off'");
		const auto result =
		    Run(connection, "SELECT count(*), sum(i), count(*) FILTER (WHERE i <= previous) FROM (SELECT "
		                    "i, lag(i) OVER (ORDER BY position) AS previous FROM (" +
		                        rows + "))");
		REQUIRE(Rows(*result) == vector<string> {"810000 | 364500000000 | 0"});
	};
	cluster.RunDistributed("CREATE TABLE created AS " + query);
	require_order("SELECT i, rowid AS position FROM created");
	Run(connection, "CREATE TABLE inserted (i BIGINT, s VARCHAR, h UBIGINT)");
	cluster.RunDistributed("INSERT INTO inserted " + query);
	require_order("SELECT i, rowid AS position FROM inserted");
	const auto copy = "'" + directory.Path("copy") + "'";
	cluster.RunDistributed("COPY (" + query + ") TO " + copy + " (FORMAT parquet)");
	require_order("SELECT i, file_row_number AS position FROM read_parquet(" + copy + ", file_row_number = true)");
	const auto limited = cluster.RunDistributed("SELECT i FROM (" + query + ") LIMIT 1000 OFFSET 400000");
	Run(connection, "SET duckskein_execution = 'off'");
	const auto expected =
	    Run(connection, "SELECT i FROM range(900000) t(i) WHERE i % 10 <> 0 LIMIT 1000 OFFSET 400000");
	REQUIRE(Rows(*limited) == Rows(*expected));
}

TEST_CASE("All types of statements and files give what they give locally (DSK-COVERAGE-008)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	const auto csv = "'" + fixture.directory.Path("copied.csv") + "'";
	const auto json = "'" + fixture.directory.Path("copied.json") + "'";
	const auto database = "'" + fixture.directory.Path("other.duckdb") + "'";
	Run(connection, "COPY (SELECT i, a, s FROM fact WHERE i < 3000) TO " + csv);
	Run(connection, "COPY (SELECT i, a, s FROM fact WHERE i < 3000) TO " + json);
	Run(connection, "ATTACH " + database + " AS other");
	Run(connection, "CREATE TABLE other.numbers AS SELECT range AS i FROM range(10)");
	Run(connection, "DETACH other");

	struct Case {
		string statement;
		// Shows what the statement has done.
		string check;
	};
	for (const auto &test : vector<Case> {
	         {"CREATE TABLE t AS SELECT * FROM fact WHERE i < 50", "FROM t"},
	         {"CREATE VIEW v AS SELECT a, count(*) AS c FROM fact GROUP BY a", "FROM v"},
	         {"CREATE MACRO m(x) AS TABLE SELECT count(*) FROM fact WHERE a = x", "FROM m(1)"},
	         {"CREATE TYPE names AS ENUM (SELECT DISTINCT name FROM dim ORDER BY name)",
	          "SELECT enum_range(NULL::names)"},
	         {"SET VARIABLE largest = (SELECT max(i) FROM fact)", "SELECT getvariable('largest')"},
	         {"CREATE TABLE k(i BIGINT PRIMARY KEY, s VARCHAR); INSERT INTO k SELECT i, 'old' FROM range(100) r(i); "
	          "INSERT INTO k BY NAME SELECT s, i FROM fact WHERE i < 200 ON CONFLICT DO UPDATE SET s = excluded.s",
	          "FROM k"},
	         {"CREATE TABLE q AS SELECT i, a FROM fact WHERE i < 300; CREATE INDEX q_i ON q(i)", "FROM q WHERE i = 7"},
	         {"CREATE TABLE c(i BIGINT, a BIGINT, s VARCHAR); COPY c FROM " + csv, "FROM c"},
	         {"CREATE TABLE j(i BIGINT, a BIGINT, s VARCHAR); COPY j FROM " + json + " (FORMAT json)", "FROM j"},
	         {"", "SUMMARIZE SELECT i FROM fact WHERE i < 10"},
	         {"", "DESCRIBE SELECT * FROM fact"},
	         {"", "UNPIVOT (SELECT a, sum(i) AS i, sum(b) AS b FROM fact GROUP BY a) ON i, b"},
	         {"", "PIVOT (SELECT a, b FROM fact) ON b USING count(*) GROUP BY a"},
	         {"", "SELECT a, count(*) FROM read_csv(" + csv + ") GROUP BY a"},
	         {"", "SELECT a, count(*) FROM read_json(" + json + ") GROUP BY a"},
	         {"", "SELECT count(*) FROM read_json_objects(" + json + ") JOIN fact ON (json->>'i')::BIGINT = i"},
	         {"", "SELECT count(*) FROM read_text(" + csv + ") JOIN fact ON size > i"},
	         {"", "SELECT count(*) FROM read_blob(" + csv + ") JOIN fact ON size > i"},
	         {"", "SELECT count(*) FROM read_duckdb(" + database + ") JOIN fact USING (i)"},
	         {"", "SELECT delimiter FROM sniff_csv(" + csv + ")"},
	         {"", "SELECT count(*) FROM parquet_metadata(" + fixture.Files("fact") + ") JOIN fact ON row_group_id = i"},
	         {"", "SELECT count(*) FROM glob(" + fixture.Files("fact") + ") JOIN fact ON length(file) = i"},
	     }) {
		INFO(test.statement + "; " + test.check);
		vector<string> results[2];
		for (const auto *mode : {"off", "on"}) {
			Run(connection, string("SET duckskein_execution = '") + mode + "'");
			Run(connection, "BEGIN");
			if (!test.statement.empty()) {
				Run(connection, test.statement);
			}
			auto &result = results[mode == string("on")];
			result = Rows(*Run(connection, test.check));
			std::sort(result.begin(), result.end());
			Run(connection, "ROLLBACK");
			Run(connection, "RESET VARIABLE largest");
		}
		REQUIRE(!results[0].empty());
		REQUIRE(results[1] == results[0]);
	}
}

TEST_CASE("The states of an aggregate can be larger than the memory of the Workers (DSK-OPT-031)", "[queries]") {
	TestCluster cluster(3);
	auto &connection = cluster.Coordinator();
	TestDirectory directory;
	for (idx_t file = 0; file < 3; file++) {
		// 200000 groups with strings of 800 bytes are 160 MB of states. Each Worker gets a third of them three times.
		Run(connection,
		    StringUtil::Format("COPY (SELECT range AS i, repeat(md5(range::VARCHAR), 25) AS s, %llu AS file "
		                       "FROM range(200000)) TO '%s' (ROW_GROUP_SIZE 10000)",
		                       file, directory.Path(StringUtil::Format("%llu.parquet", file))));
	}
	for (idx_t node = 0; node < 3; node++) {
		Connection client(cluster.Instance(node));
		Run(client, "SET temp_directory = '" + directory.Path(StringUtil::Format("temp%llu", node)) + "'");
		Run(client, "SET memory_limit = '120MB'");
	}
	for (const string aggregate : {"max(s)", "any_value(s)", "arg_max(s, file)"}) {
		const auto result = cluster.RunDistributed(
		    "SELECT count(*), count(*) FILTER (s = repeat(md5(i::VARCHAR), 25)) FROM (SELECT i, " + aggregate +
		    " AS s FROM '" + directory.Path("*.parquet") + "' GROUP BY i)");
		REQUIRE(Rows(*result) == vector<string> {"200000 | 200000"});
	}
}

TEST_CASE("Prepared statements run on the Workers each time (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Run(connection, "SET duckskein_execution = 'force'");
	Run(connection, "PREPARE by_a AS SELECT count(*), sum(i) FROM fact WHERE a = $1 AND s <> $2");
	for (const auto *arguments : {"1, 's1'", "2, 's0'", "1, 's1'", "99, ''"}) {
		const auto actual = Rows(*Run(connection, string("EXECUTE by_a(") + arguments + ")"));
		const auto values = StringUtil::Split(arguments, ", ");
		REQUIRE(actual == Rows(*Run(connection, "SELECT count(*), sum(i) FROM fact WHERE a = " + values[0] +
		                                            " AND s <> " + values[1])));
	}
	auto prepared = connection.Prepare("SELECT max(i) FROM fact WHERE a < ?");
	REQUIRE(!prepared->HasError());
	for (idx_t round = 0; round < 2; round++) {
		auto result = prepared->Execute(5);
		REQUIRE(Rows(*result) == vector<string> {"11999"});
	}
}

TEST_CASE("Statements that Workers cannot run stay local (DSK-COVERAGE-005, DSK-OPT-002)", "[queries]") {
	QueryFixture fixture;
	auto &cluster = fixture.cluster;
	auto &connection = cluster.Coordinator();
	Run(connection, "CREATE SEQUENCE numbers");
	Run(connection, "CREATE TABLE stored AS FROM range(5)");
	const auto csv = fixture.directory.Path("rejects.csv");
	Run(connection, "COPY (SELECT 'x' AS a) TO '" + csv + "' (FORMAT csv)");

	struct Refusal {
		string sql;
		string reason;
	};
	const auto one_file = fixture.directory.Path("fact_0.parquet");
	string relative_directory;
	for (idx_t depth = 0; depth < 32; depth++) {
		relative_directory += "../";
	}
	const auto relative_files = "'" + relative_directory + fixture.directory.Path("fact_*.parquet") + "'";
	for (const auto &refusal : vector<Refusal> {
	         {"FROM stored", "the statement reads no files"},
	         {"FROM read_csv('" + csv + "', columns = {'a': 'INTEGER'}, store_rejects = true)",
	          "read_csv stores rejected rows in temporary tables"},
	         {"COPY stored FROM '" + csv + "' (FORMAT csv, STORE_REJECTS)",
	          "read_csv stores rejected rows in temporary tables"},
	         {"SELECT count(*) FROM read_parquet(['" + one_file + "', '" + one_file + "'])",
	          "a scan reads the same file more than once"},
	         {"SELECT DISTINCT filename FROM read_parquet(" + relative_files + ", filename = true)",
	          "Workers cannot open the files of a scan under the names that the statement uses"},
	         {"SELECT * FROM fact POSITIONAL JOIN dim", "only the Coordinator can run the operator POSITIONAL_SCAN"},
	     }) {
		REQUIRE_THAT(cluster.FailDistributed(refusal.sql),
		             Contains("DuckSkein UNSUPPORTED_STATEMENT") && Contains(refusal.reason));
		Run(connection, "SET duckskein_execution = 'on'");
		Run(connection, refusal.sql);
	}

	SECTION("Functions that cannot be sent to a Worker run above the scans") {
		// binding max() on a list chooses the function that does the work
		fixture.CompareAll({"SELECT a, max(l) FROM fact GROUP BY a"});

		// a function of a client, once with a lambda as the Python client has it, and once with the C API
		RegisterClientFunction(connection);
		auto function = duckdb_create_scalar_function();
		auto bigint = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
		duckdb_scalar_function_set_name(function, "c_plus_one");
		duckdb_scalar_function_add_parameter(function, bigint);
		duckdb_scalar_function_set_return_type(function, bigint);
		duckdb_scalar_function_set_function(function, CPlusOne);
		REQUIRE(duckdb_register_scalar_function(reinterpret_cast<duckdb_connection>(&connection), function) ==
		        DuckDBSuccess);
		duckdb_destroy_logical_type(&bigint);
		duckdb_destroy_scalar_function(&function);
		fixture.CompareAll({
		    "SELECT sum(lambda_plus_one(i)) FROM fact WHERE a = 1",
		    "SELECT sum(c_plus_one(i)) FROM fact WHERE a = 1",
		    "SELECT c_plus_one(a::BIGINT) AS c, count(*) FROM fact GROUP BY c",
		});
	}
	SECTION("Functions with session state run above the scans") {
		REQUIRE(Rows(*cluster.RunDistributed("SELECT count(DISTINCT nextval('numbers')) FROM fact WHERE a = 1")) ==
		        Rows(*cluster.RunDistributed("SELECT count(*) FROM fact WHERE a = 1")));
		REQUIRE(GetText(connection, "SELECT count(*) > 0 FROM fact JOIN (SELECT i FROM fact LIMIT nextval('numbers')) "
		                            "USING (i)") == "true");
		fixture.CompareAll({"SELECT count(*) FROM fact WHERE current_connection_id() > 0 OR a = 1",
		                    "SELECT count(*) FROM fact WHERE contains(current_query(), 'FROM fact') OR a = 1"});
	}
	SECTION("The Workers have other environment variables") {
		CreateScalarFunctionInfo info(
		    ScalarFunction("getenv", {LogicalType::VARCHAR}, LogicalType::VARCHAR, EnvironmentVariable));
		connection.context->RegisterFunction(info);
		REQUIRE_THAT(GetPlan(*cluster.RunDistributed("EXPLAIN (FORMAT json) SELECT max(getenv(s)) FROM fact")),
		             !Contains("EXPORT_STATE"));
	}
	SECTION("Lambdas can use the state of the session, too") {
		const auto in_lambda = [](const string &body) {
			return "list_transform([i], lambda x: " + body + ")[1]";
		};
		REQUIRE(Rows(*cluster.RunDistributed("SELECT count(DISTINCT " + in_lambda("nextval('numbers')") +
		                                     ") FROM fact WHERE a = 1")) ==
		        Rows(*cluster.RunDistributed("SELECT count(*) FROM fact WHERE a = 1")));
		RegisterClientFunction(connection);
		fixture.CompareAll(
		    {"SELECT count(*) FROM fact WHERE contains(" + in_lambda("current_query() || x") + ", 'FROM fact')",
		     "SELECT sum(" + in_lambda("list_transform([x], lambda y: lambda_plus_one(y))[1]") + ") FROM fact"});
	}
	SECTION("Files with relative names") {
		fixture.CompareAll({"SELECT count(*), sum(i) FROM read_parquet(" + relative_files + ")"});
	}
	SECTION("Statistics that answer the query need no Workers") {
		fixture.CompareAll({"SELECT count(*) FROM fact WHERE a > 5"});
	}
	SECTION("A function that the Workers do not have") {
		ExtensionLoader loader(*cluster.Instance(0).instance, "test");
		loader.RegisterFunction(ScalarFunction("plus_one", {LogicalType::BIGINT}, LogicalType::BIGINT, PlusOne));
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(plus_one(i)) FROM fact WHERE a = 1"),
		             Contains("DuckSkein EXECUTION_PROFILE_MISMATCH: [MISSING_ON_WORKER]") &&
		                 Contains("Function with name plus_one does not exist"));
	}
	SECTION("One Worker is not faster than the Coordinator") {
		const auto is_distributed = [&]() {
			return StringUtil::Contains(Rows(*Run(connection, "EXPLAIN SELECT sum(i) FROM fact"))[0], "Exchange");
		};
		Run(connection, "SET duckskein_execution = 'on'");
		REQUIRE(is_distributed());
		for (idx_t worker = 1; worker < 3; worker++) {
			Run(connection, "CALL duckskein_remove_worker('test', '" + cluster.Endpoint(worker) + "')");
		}
		REQUIRE(!is_distributed());
		fixture.CompareAll({"SELECT a, sum(i) FROM fact GROUP BY a"});
	}
	SECTION("Synchronous scans cannot wait") {
		Run(connection, "SET duckskein_execution = 'force'");
		Run(connection, "PREPARE total AS SELECT sum(i) FROM fact");
		Run(connection, "SET debug_physical_table_scan_execution_strategy = 'synchronous'");
		REQUIRE_THAT(cluster.FailDistributed("SELECT sum(i) FROM fact"), Contains("the scans are synchronous"));
		REQUIRE_THAT(cluster.FailDistributed("EXECUTE total"), Contains("the scans are synchronous"));
	}
	SECTION("Internal functions of plans cannot be called") {
		REQUIRE_THAT(cluster.FailDistributed("FROM duckskein_exchange()"),
		             Contains("this function is part of distributed plans and cannot be called"));
	}
	SECTION("Wrong settings") {
		REQUIRE_THAT(cluster.FailDistributed("SET duckskein_execution = 'maybe'"), Contains("INVALID_SETTING_VALUE"));
		REQUIRE_THAT(cluster.FailDistributed("SET duckskein_exchange_credit_bytes = 5"),
		             Contains("INVALID_SETTING_VALUE"));
	}
}

TEST_CASE("Workers join the files that only the Coordinator can read (DSK-COVERAGE-005)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	const auto text = fixture.directory.Path("text.txt");
	const auto database = fixture.directory.Path("other.duckdb");
	Run(connection, "COPY (SELECT 7) TO '" + text + "' (FORMAT csv, HEADER false)");
	Run(connection, "ATTACH '" + database + "' AS other");
	Run(connection, "CREATE TABLE other.numbers AS SELECT range AS i FROM range(10)");
	Run(connection, "DETACH other");
	const vector<string> sources = {
	    "SELECT size AS i FROM read_text('" + text + "')",
	    "SELECT size AS i FROM read_blob('" + text + "')",
	    "SELECT i FROM read_duckdb('" + database + "')",
	};
	for (const auto &source : sources) {
		INFO(source);
		REQUIRE_THAT(fixture.cluster.FailDistributed(source), Contains("DuckSkein UNSUPPORTED_STATEMENT"));
		Run(connection, "SET duckskein_execution = 'on'");
		Run(connection, source);
		fixture.cluster.Compare("SELECT count(*), sum(a) FROM fact JOIN (" + source + ") USING (i)");
	}
}

TEST_CASE("Files that are partitioned by a column keep their partitions (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	const auto path = fixture.directory.Path("hive");
	Run(connection, "SET duckskein_execution = 'off'");
	Run(connection, "COPY (SELECT i, a, b FROM fact) TO '" + path + "' (FORMAT parquet, PARTITION_BY (a))");
	Run(connection, "CREATE VIEW hive AS FROM read_parquet('" + path + "/**/*.parquet', hive_partitioning = true)");
	fixture.CompareAll({
	    "SELECT a, count(*), sum(i) FROM hive GROUP BY a",
	    "SELECT a, b, sum(i) FROM hive GROUP BY a, b",
	    "SELECT i, sum(i) OVER (PARTITION BY a ORDER BY i) FROM hive",
	    "SELECT count(*), sum(i) FROM hive WHERE a = 3",
	    "SELECT h1.a, count(*) FROM hive h1 JOIN hive h2 USING (a, i) GROUP BY h1.a",
	    // DuckDB aggregates each partition of the files on its own. An exchange does not keep the partitions apart.
	    "SELECT a, median(i) FROM hive GROUP BY a",
	    "SELECT a, median(i) FILTER (WHERE b > 2), first(b ORDER BY i) FROM hive GROUP BY a",
	    "SELECT a, count(*) FROM (FROM hive ORDER BY i LIMIT 100) GROUP BY a",
	});

	SECTION("The Coordinator runs what is below the aggregate") {
		RegisterClientFunction(connection);
		fixture.CompareAll({
		    "SELECT a, count(*), sum(i) FILTER (WHERE b > 2) FROM hive WHERE lambda_plus_one(i) % 3 = 0 GROUP BY a",
		    "SELECT a, median(i) FROM hive JOIN dim ON k = b WHERE lambda_plus_one(i) % 3 = 0 GROUP BY a",
		});
	}
}

TEST_CASE("The errors of a distributed query are those of a local run (DSK-DIFF-005)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	for (const string sql : {
	         "SELECT sum(CASE WHEN i = 7000 THEN error('bad row') ELSE i END) FROM fact",
	         "SELECT s::INTEGER FROM fact WHERE i = 7000",
	         "SELECT a, max((s || i)::DATE) FROM fact WHERE i = 7000 GROUP BY a",
	         "SELECT i FROM fact WHERE i = 7000 AND s::INTEGER = 1 ORDER BY i",
	         // looks like an error in the format that the Workers use
	         "SELECT sum(CASE WHEN i = 7000 THEN error('{\"code\": 5}') ELSE i END) FROM fact",
	     }) {
		Run(connection, "SET duckskein_execution = 'off'");
		const auto expected = connection.Query(sql);
		REQUIRE(expected->HasError());
		REQUIRE(fixture.cluster.FailDistributed(sql) == expected->GetError());
	}
}

TEST_CASE("Rows with equal integer keys meet, whatever other rows are NULL (DSK-EXCHANGE-006)", "[queries]") {
	TestTables tables;
	// Each Worker sends many chunks, and only some of them have a NULL.
	const string columns = "if(i % 30000 < 50, NULL, i % 30000)::INTEGER AS k, (i % 30000)::BIGINT AS wide, i AS v";
	tables.Create("a", 90000, columns);
	tables.Create("b", 60000, columns);
	tables.Cluster().Compare("SELECT k, count(*), sum(v) FROM a GROUP BY k");
	tables.Cluster().Compare("SELECT count(*), sum(a.v), sum(b.v) FROM a JOIN b ON a.k = b.wide");
}

TEST_CASE("Workers divide both sides of a join on expressions (DSK-OPT-032)", "[queries]") {
	constexpr idx_t ROWS = 3000;
	TestTables tables;
	const string columns = "i - 5 AS k, 'Key ' || i AS s, i::DOUBLE AS d, DATE '2020-01-01' + i::INTEGER AS day";
	tables.Create("a", ROWS, columns);
	tables.Create("b", ROWS, columns);
	auto &cluster = tables.Cluster();
	const string counts = "SELECT count(a.k), count(b.k), count(*), max(a.s), max(b.s) FROM a ";
	for (const string join : {
	         "JOIN b ON a.k + 1 = b.k + 1",
	         "JOIN b ON lower(a.s) = lower(b.s)",
	         "JOIN b ON a.k = b.k::DECIMAL(18, 0)",
	         "JOIN b ON a.k + 1 = b.k + 1 AND a.s < b.s || 'x' AND a.d >= b.d",
	         "LEFT JOIN b ON a.k + 1 = b.k * 2",
	         "RIGHT JOIN b ON a.k + 1 = b.k * 2",
	         "FULL JOIN b ON a.k + 1 = b.k * 2",
	         "JOIN b ON a.k + 1 IS NOT DISTINCT FROM b.k + 1",
	     }) {
		INFO(join);
		cluster.Compare(counts + join);
		const auto rows = tables.RowsSent(counts + join);
		// Every row goes to one Worker, and the Coordinator gets one row from each.
		REQUIRE(rows == vector<idx_t> {ROWS, ROWS, 3});
	}
	// Nothing is known about where the rows are afterwards.
	cluster.Compare("SELECT a.k, count(*), max(b.s) FROM a JOIN b ON a.k + 1 = b.k + 1 GROUP BY a.k");
	cluster.Compare("SELECT s, k + 1, d FROM a WHERE k + 1 IN (SELECT k + 1 FROM b WHERE d > 7)");
	cluster.Compare("SELECT s, k FROM a WHERE NOT EXISTS (FROM b WHERE b.k * 2 = a.k * 2 AND d > 70)");

	SECTION("An error of a key stays the error of the join") {
		// No row of the other side needs the key.
		cluster.Compare("SELECT count(*) FROM a JOIN (FROM b WHERE d < 0) b ON a.s::INTEGER = b.k + 1");
		REQUIRE_THAT(cluster.FailDistributed("SELECT count(*) FROM a JOIN b ON a.s::INTEGER = b.k + 1"),
		             Contains("Could not convert string"));
	}
	SECTION("Volatile keys are computed once") {
		cluster.Compare("SELECT count(*) FROM a JOIN b ON a.k + (random() * 0)::BIGINT = b.k + 1");
	}
}

TEST_CASE("Workers compute windows that are partitioned by expressions (DSK-OPT-034)", "[queries]") {
	constexpr idx_t ROWS = 3000;
	TestTables tables;
	tables.Create("t", ROWS,
	              "i, i % 100 AS a, if(i % 11 = 0, NULL, i % 7) AS b, if(i % 2 = 0, 'x', 'X') || i % 50 AS s");
	for (const string windows : {
	         "row_number() OVER (PARTITION BY a + 1 ORDER BY i) AS x, 0 AS y",
	         "sum(i) OVER (PARTITION BY lower(s) ORDER BY i) AS x, 0 AS y",
	         "row_number() OVER (PARTITION BY s COLLATE NOCASE ORDER BY i) AS x, 0 AS y",
	         "sum(i) OVER (PARTITION BY b + 1, a ORDER BY i) AS x, count(*) OVER (PARTITION BY a, b + 1) AS y",
	         "sum(i) OVER (PARTITION BY a, b ORDER BY i) AS x, max(i) OVER (PARTITION BY b, a) AS y",
	     }) {
		INFO(windows);
		tables.Cluster().Compare("SELECT i, " + windows + " FROM t");
		// Every row goes to one Worker, and the Coordinator gets one row from each.
		const auto rows = tables.RowsSent("SELECT sum(x), sum(y) FROM (SELECT " + windows + " FROM t)");
		REQUIRE(rows == vector<idx_t> {ROWS, 3});
	}
	// Nothing is known about where the rows are afterwards.
	tables.Cluster().Compare(
	    "SELECT i, sum(i) OVER (PARTITION BY a % 5 ORDER BY i), count(*) OVER (PARTITION BY a % 3), "
	    "max(i) OVER (PARTITION BY a) FROM t");
	REQUIRE_THAT(tables.Cluster().FailDistributed("SELECT count(*) OVER (PARTITION BY s::INTEGER) FROM t"),
	             Contains("Could not convert string"));
}

TEST_CASE("Workers aggregate unions although the last digits depend on the order (DSK-OPT-035)", "[queries]") {
	TestTables tables;
	tables.Create("a", 3000, "i, i / 2 AS d");
	tables.Create("b", 1500, "i, i / 4 AS d");
	const string rows = " FROM (FROM a UNION ALL FROM b)";
	for (const string aggregates : {"sum(d)", "avg(d), count(*)", "round(stddev(d), 6)", "max(d), arg_max(i, d)"}) {
		INFO(aggregates);
		tables.Cluster().Compare("SELECT " + aggregates + rows);
		REQUIRE(tables.RowsSent("SELECT " + aggregates + rows) == vector<idx_t> {3});
	}
	// These get all rows, in the order of the inputs.
	tables.Cluster().Compare("SELECT len(list(d))" + rows);
}

TEST_CASE("Workers aggregate their rows before grouping sets are formed (DSK-OPT-036)", "[queries]") {
	TestTables tables;
	tables.Create("t", 6000, "i, i % 4 AS a, if(i % 5 = 0, NULL, i % 3) AS b, 's' || i % 2 AS c, i / 4 AS d");
	// The groups of the finest set, of which each Worker has all
	constexpr idx_t GROUPS = 16;
	for (const string aggregates : {
	         "count(*), sum(i), avg(d)",
	         "min(i), max(d), stddev(i) IS NULL",
	         "sum(i) FILTER (WHERE i % 7 = 1), grouping(a)",
	     }) {
		for (const string sets : {"ROLLUP (a, b)", "CUBE (a, b)", "GROUPING SETS ((a, b), (b), ())"}) {
			const auto query = "SELECT a, b, " + aggregates + " FROM t GROUP BY " + sets;
			INFO(query);
			tables.Cluster().Compare(query);
			for (const auto rows : tables.RowsSent(query)) {
				REQUIRE(rows <= 3 * GROUPS);
			}
		}
	}
	tables.Cluster().Compare("SELECT a, count(DISTINCT i), sum(i) FROM t GROUP BY ROLLUP (a)");
	tables.Cluster().Compare("SELECT a, median(i), string_agg(c, ',' ORDER BY i) FROM t GROUP BY ROLLUP (a)");
	// DuckDB aggregates below the join.
	tables.Cluster().Compare("SELECT x.a, sum(x.d), count(*) FROM t x JOIN t y USING (b) WHERE y.i < 9 GROUP BY x.a");
}

TEST_CASE("Workers only send rows that a LIMIT can return (DSK-OPT-037)", "[queries]") {
	constexpr idx_t ROWS = 90000;
	TestTables tables;
	tables.Create("t", ROWS, "i, i % 100 AS a, 's' || i AS s");
	auto &cluster = tables.Cluster();
	// Whether the Workers have a limit of their own, below the one for the whole result
	const auto is_divided = [&](const string &query) {
		const auto plan = GetPlan(*cluster.RunDistributed("EXPLAIN " + query));
		INFO(plan);
		const auto last_limit = plan.rfind("Limit: ");
		const auto exchange = plan.find("Exchange: 0");
		REQUIRE(last_limit != string::npos);
		REQUIRE(exchange != string::npos);
		return last_limit > exchange;
	};
	SECTION("In the order of the files") {
		for (const string query : {
		         "SELECT i, s FROM t LIMIT 10",
		         "SELECT i, s FROM t WHERE a = 7 LIMIT 10 OFFSET 500",
		         "SELECT i, s FROM t WHERE i > 80000 LIMIT 10 OFFSET 9990",
		     }) {
			cluster.Compare(query, true);
			REQUIRE(is_divided(query));
		}
		// Every thread of a Worker would keep that many rows.
		const string many_rows = "SELECT i, s FROM t WHERE a < 90 LIMIT 20000 OFFSET 40000";
		cluster.Compare(many_rows, true);
		REQUIRE_FALSE(is_divided(many_rows));
		cluster.Compare("SELECT i, s FROM t OFFSET 89000", true);
	}
	SECTION("In any order") {
		Run(cluster.Coordinator(), "SET preserve_insertion_order = false");
		for (const string limit : {"LIMIT 10", "LIMIT 10 OFFSET 50", "LIMIT 20000 OFFSET 40000", "LIMIT 90000"}) {
			const auto query = "SELECT count(*), count(DISTINCT i) FROM (SELECT i FROM t WHERE a < 90 " + limit + ")";
			cluster.Compare(query);
			REQUIRE(is_divided(query));
		}
	}
	SECTION("Limits that are no constants") {
		for (const string limit : {
		         "LIMIT (SELECT count(*) FROM t WHERE i < 5)",
		         "LIMIT 5 OFFSET (SELECT count(*) FROM t WHERE i < 5)",
		         "LIMIT 1%",
		         "OFFSET 5",
		         "LIMIT 4611686018427387904 OFFSET 5",
		     }) {
			cluster.Compare("SELECT count(*) FROM (FROM t " + limit + ")");
		}
	}
}

TEST_CASE("Rows with NULL as join key do not burden one Worker (DSK-OPT-033)", "[queries]") {
	constexpr idx_t ROWS = 6000;
	TestTables tables;
	// Two of three rows have no key.
	tables.Create("a", ROWS, "if(i % 3 = 0, i // 3, NULL) AS k, if(i % 5 > 0, i % 7, NULL) AS j, i AS v");
	tables.Create("b", ROWS, "if(i % 3 = 0, i // 3, NULL) AS k, if(i % 5 > 0, i % 7, NULL) AS j, i AS w");
	auto &cluster = tables.Cluster();
	const string counts = "SELECT count(a.k), count(b.k), count(*), sum(v), sum(w) FROM a ";
	const auto check = [&](const string &query, idx_t rows, idx_t other_rows) {
		INFO(query);
		cluster.Compare(query);
		const auto text = tables.Analyze(query);
		INFO(text);
		const std::regex stage("Stage [01]\": \"[^,]*, (\\d+) rows, [^,]*, at most \\d+ rows by one and (\\d+) to one");
		std::multiset<idx_t> sent;
		for (auto match = std::sregex_iterator(text.begin(), text.end(), stage); match != std::sregex_iterator();
		     ++match) {
			sent.insert(std::stoull((*match)[1]));
			// No Worker gets many more rows than the others.
			REQUIRE(std::stoull((*match)[2]) < std::stoull((*match)[1]) / 3 * 12 / 10);
		}
		REQUIRE(sent == std::multiset<idx_t> {rows, other_rows});
	};
	check(counts + "JOIN b ON a.k = b.k", ROWS / 3, ROWS / 3);
	check(counts + "LEFT JOIN b ON a.k = b.k", ROWS, ROWS / 3);
	check(counts + "RIGHT JOIN b ON a.k = b.k", ROWS / 3, ROWS);
	check(counts + "FULL JOIN b ON a.k = b.k", ROWS, ROWS);
	check(counts + "FULL JOIN b ON a.k + 1 = b.k + 1", ROWS, ROWS);
	check("SELECT count(k), count(*), sum(v) FROM a ANTI JOIN b USING (k)", ROWS, ROWS / 3);
	// One of the keys is enough.
	check(counts + "FULL JOIN b ON a.k = b.k AND a.j = b.j", ROWS, ROWS);

	// These need the rows with NULL in one place.
	for (const string query : {
	         "SELECT a.k, count(*), sum(w) FROM a LEFT JOIN b ON a.k = b.k GROUP BY a.k",
	         "SELECT a.k, v, count(*) OVER (PARTITION BY a.k), max(w) OVER (PARTITION BY a.k) FROM a LEFT JOIN b ON "
	         "a.k = b.k",
	         "SELECT count(*), sum(w), sum(c) FROM a LEFT JOIN b ON a.k = b.k "
	         "JOIN (SELECT k, count(*) AS c FROM b GROUP BY k) c ON a.k IS NOT DISTINCT FROM c.k",
	         "SELECT a.k, count(*) FROM a LEFT JOIN b ON a.k = b.k LEFT JOIN (FROM b WHERE w > 9) c ON a.k = c.k GROUP "
	         "BY a.k",
	         "SELECT DISTINCT a.k, a.j FROM a FULL JOIN b ON a.k = b.k AND a.j = b.j",
	         "SELECT count(*), sum(w) FROM a JOIN b ON a.k IS NOT DISTINCT FROM b.k AND a.v = b.w",
	         "SELECT count(*), sum(w) FROM a FULL JOIN b ON a.k IS NOT DISTINCT FROM b.k AND a.v = b.w",
	         "SELECT k, count(*) FROM (SELECT a.k FROM a LEFT JOIN b ON a.k = b.k UNION ALL SELECT k FROM b) GROUP BY "
	         "k",
	         "SELECT count(*), sum(v), sum(w) FROM (SELECT a.k, v FROM a LEFT JOIN b ON a.k = b.k) c ASOF LEFT JOIN b "
	         "ON "
	         "c.k = b.k AND v >= w",
	     }) {
		cluster.Compare(query);
	}
}

TEST_CASE("Rows are found again by the number of their file and row (DSK-OPT-016)", "[queries]") {
	QueryFixture fixture;
	const auto files = "read_parquet(" + fixture.Files("fact") + ", filename = true, file_row_number = true)";
	fixture.CompareAll(
	    {
	        "SELECT * FROM fact ORDER BY d DESC, i LIMIT 10",
	        "SELECT d, s, i FROM fact WHERE n > 20 AND i % 7 <> 0 ORDER BY d DESC, i LIMIT 10 OFFSET 7",
	        "SELECT * FROM fact ORDER BY a * 2 + b DESC, i LIMIT 10",
	        "SELECT file_index, i FROM " + files + " ORDER BY d DESC, i LIMIT 10",
	        "SELECT i FROM " + files + " WHERE file_index = 4 ORDER BY i LIMIT 10",
	        "SELECT i FROM " + files + " ORDER BY file_index DESC, i LIMIT 10",
	        "SELECT * FROM fact LIMIT 5",
	    },
	    /*ordered=*/true);
	fixture.CompareAll({
	    "SELECT file_index + 1, count(*) FROM " + files + " GROUP BY ALL",
	    "SELECT count(*), sum(i) FROM " + files +
	        " p SEMI JOIN "
	        "(SELECT file_index FROM " +
	        files + " ORDER BY d DESC, i LIMIT 600) q ON p.file_index = q.file_index",
	    "SELECT count(*), sum(i) FROM " + files +
	        " p SEMI JOIN "
	        "(SELECT file_index, file_row_number FROM " +
	        files +
	        " ORDER BY d DESC, i LIMIT 100) q "
	        "ON p.file_index = q.file_index AND p.file_row_number = q.file_row_number",
	    "SELECT count(*), sum(i) FROM " + files +
	        " p SEMI JOIN "
	        "(SELECT file_index, file_row_number FROM " +
	        files +
	        " ORDER BY d, i LIMIT 100) q "
	        "ON p.file_index = q.file_row_number AND p.file_row_number = q.file_index",
	    "SELECT i, s FROM fact f SEMI JOIN (SELECT i FROM fact ORDER BY i DESC LIMIT 5) g ON f.i = g.i",
	});
}

TEST_CASE("Volatile functions are not evaluated once per Worker (DSK-DIFF-003)", "[queries]") {
	QueryFixture fixture;
	const vector<pair<string, string>> queries {
	    {"SELECT count(*), count(DISTINCT u) FROM fact CROSS JOIN (SELECT uuid() AS u)", "12000 | 1"},
	    {"SELECT count(DISTINCT u) FROM fact CROSS JOIN (VALUES (uuid())) t(u)", "1"},
	    {"SELECT count(DISTINCT u) FROM fact JOIN (SELECT k, uuid() AS u FROM small) ON b = k", "5"},
	    {"SELECT count(DISTINCT u) FROM fact JOIN (SELECT k, min(uuid()) AS u FROM small GROUP BY k) ON b = k", "5"},
	    {"SELECT count(DISTINCT k) FROM fact JOIN (SELECT k FROM small ORDER BY random() LIMIT 2) ON b = k", "2"},
	    {"SELECT count(DISTINCT u) FROM fact JOIN (SELECT k, unnest([uuid()]) AS u FROM small) ON b = k", "5"},
	    {"SELECT count(DISTINCT r) FROM fact JOIN (SELECT k, sum(random()) OVER (PARTITION BY k) AS r FROM small) "
	     "ON b = k",
	     "5"},
	};
	for (const auto &query : queries) {
		INFO(query.first);
		REQUIRE(Rows(*fixture.cluster.RunDistributed(query.first)) == vector<string> {query.second});
	}
}

TEST_CASE("The files of an exchange are gone when the query ends (DSK-EXCHANGE-009)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	const auto spool = fixture.directory.Path("spool");
	Run(connection, "SET duckskein_exchange_mode = 'object_store'");
	Run(connection, "SET duckskein_exchange_spool_uri = '" + spool + "'");
	const string query = "SELECT f.i, max(g.i) FROM fact f JOIN fact g ON f.s = g.s GROUP BY f.i";
	SECTION("after its last row") {
		fixture.CompareAll({query});
	}
	SECTION("after an error") {
		// The error is in the second stage, which reads the files.
		REQUIRE_THAT(fixture.cluster.FailDistributed("SELECT error('sum ' || sum(i)) FROM fact GROUP BY s"),
		             Contains("Invalid Input Error: sum "));
	}
	SECTION("after an early stop") {
		REQUIRE(Rows(*fixture.cluster.RunDistributed(query + " LIMIT 3")).size() == 3);
	}
	SECTION("after its result was closed") {
		Run(connection, "SET duckskein_execution = 'force'");
		{
			QueryResultStream<ChunkFormat> result(connection.Submit(query));
			REQUIRE(result.Fetch());
		}
		Run(connection, "SELECT 1");
	}
	REQUIRE(std::filesystem::exists(spool));
	REQUIRE(std::filesystem::is_empty(spool));
}

TEST_CASE("A query fails if it cannot write the files of an exchange (DSK-EXCHANGE-009)", "[queries]") {
	QueryFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	const string query = "SELECT s, sum(i) FROM fact GROUP BY s";
	Run(connection, "SET duckskein_exchange_mode = 'object_store'");
	Run(connection, "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path("dim_0.parquet") + "'");
	REQUIRE_THAT(fixture.cluster.FailDistributed(query), Contains("dim_0.parquet"));
	Run(connection, "RESET duckskein_exchange_mode");
	Run(connection, "SET duckskein_exchange_spool_uri = ''");
	fixture.CompareAll({query});
}

TEST_CASE("What a Worker has in its own database does not matter (DSK-SOURCE-011)", "[queries]") {
	QueryFixture fixture;
	for (idx_t worker = 1; worker < 3; worker++) {
		Connection connection(fixture.cluster.Instance(worker));
		Run(connection, "CREATE TABLE fact AS SELECT 1 AS i, 1 AS a");
		Run(connection, "CREATE VIEW dim AS SELECT 1 AS k, 'wrong' AS name");
		Run(connection, "CREATE MACRO upper(x) AS 'wrong'");
		Run(connection, "CREATE MACRO main.sum(x) AS 0");
	}
	fixture.CompareAll({
	    "SELECT upper(name), sum(i) FROM fact JOIN dim ON a = k GROUP BY ALL",
	    "SELECT max(upper(s)) FROM fact",
	});
}

TEST_CASE("Workers divide Hive-partitioned files by partition columns to avoid exchanges (DSK-OPT-038)", "[queries]") {
	TestTables tables;
	auto &cluster = tables.Cluster();
	auto &coordinator = cluster.Coordinator();
	const auto dir = [&](const string &sub) {
		return tables.Directory().Path(sub);
	};

	// Helper to write a Hive-partitioned Parquet directory and create a view with hive_partitioning=true.
	const auto create_hive = [&](const string &name, const string &select_sql, const string &partition_by,
	                             const string &extra_copy_opts = "", const string &extra_read_opts = "") {
		const auto root = dir(name);
		Run(coordinator, "COPY (" + select_sql + ") TO '" + root + "' (FORMAT PARQUET, PARTITION_BY (" + partition_by +
		                     ")" + (extra_copy_opts.empty() ? "" : ", " + extra_copy_opts) + ")");
		Run(coordinator, "CREATE VIEW " + name + " AS SELECT * FROM read_parquet('" + root +
		                     "/**/*.parquet', hive_partitioning = true" +
		                     (extra_read_opts.empty() ? "" : ", " + extra_read_opts) + ")");
	};

	// 12 balanced integer partitions (BIGINT vs INTEGER width), plus DATE, VARCHAR, NULL (__HIVE_DEFAULT_PARTITION__),
	// multi-level (p1, p2) in both orders, multiple files per partition, and multi-row-group files.
	create_hive("ha",
	            "SELECT i, (i % 12)::BIGINT AS p, (i % 7)::INT AS q, i * 2 AS v, 'a' || i AS s FROM range(12000) r(i)",
	            "p", "", "hive_types = {'p': 'BIGINT'}");
	create_hive("hb",
	            "SELECT i, (i % 12)::INTEGER AS p, (i % 5)::INT AS q, i * 3 AS v, 'b' || i AS s FROM range(12000) r(i)",
	            "p", "", "hive_types = {'p': 'INTEGER'}");
	tables.Create("unpart", 12000, "i, (i % 12)::BIGINT AS p, i * 5 AS v, 'u' || i AS s");

	SECTION("Two-sided joins of all types and integer widths move zero rows") {
		for (const string query : {
		         "SELECT count(*), sum(a.v + b.v) FROM ha a JOIN hb b ON a.p = b.p AND a.i = b.i",
		         "SELECT count(*), sum(a.v), count(b.v) FROM ha a LEFT JOIN hb b ON a.p = b.p AND a.i = b.i AND b.i < "
		         "6000",
		         "SELECT count(*), count(a.v), sum(b.v) FROM ha a RIGHT JOIN hb b ON a.p = b.p AND a.i = b.i AND a.i < "
		         "6000",
		         "SELECT count(*), count(a.v), count(b.v) FROM ha a FULL JOIN hb b ON a.p = b.p AND a.i = b.i AND a.i "
		         "< 6000",
		         "SELECT count(*), sum(a.v) FROM ha a SEMI JOIN hb b ON a.p = b.p AND a.i = b.i AND b.i < 6000",
		         "SELECT count(*), sum(a.v) FROM ha a ANTI JOIN hb b ON a.p = b.p AND a.i = b.i AND b.i < 6000",
		         "SELECT count(*), sum(a.v + b.v) FROM ha a ASOF JOIN hb b ON a.p = b.p AND a.i >= b.i",
		         "SELECT count(*), sum(a.v), count(b.v) FROM ha a ASOF LEFT JOIN hb b ON a.p = b.p AND a.i >= b.i AND "
		         "b.i < 6000",
		         // Self-join uses two independent scans of the same Hive view.
		         "SELECT count(*), sum(x.v + y.v) FROM ha x JOIN ha y ON x.p = y.p AND x.i = y.i",
		     }) {
			INFO(query);
			cluster.Compare(query);
			// Single stage: only the 3 partial aggregate rows go to the Coordinator, zero join shuffle!
			REQUIRE(tables.RowsSent(query) == vector<idx_t> {3});
		}
	}

	SECTION("One-sided Hive join repartitions only the unpartitioned side") {
		for (const string query : {
		         "SELECT count(*), sum(a.v + u.v) FROM ha a FULL JOIN unpart u ON a.p = u.p AND a.i = u.i",
		         "SELECT count(*), sum(b.v + u.v) FROM hb b FULL JOIN unpart u ON b.p = u.p AND b.i = u.i",
		         "SELECT count(*), sum(a.v + u.v) FROM ha a ASOF JOIN unpart u ON a.p = u.p AND a.i >= u.i",
		     }) {
			INFO(query);
			cluster.Compare(query);
			// Only unpart (12000 rows) is repartitioned; the Hive side stays local!
			REQUIRE(tables.RowsSent(query) == vector<idx_t> {12000, 3});
		}
		// One-sided INNER join when broadcast is disallowed by memory_limit: only the unpartitioned side moves.
		Run(coordinator, "SET memory_limit = '32MB'");
		const string inner_q = "SELECT count(*), max(a.s), max(u.s) FROM ha a JOIN unpart u ON a.p = u.p AND a.i = u.i";
		cluster.Compare(inner_q);
		const auto sent = tables.RowsSent(inner_q);
		REQUIRE(sent.size() == 2);
		REQUIRE(sent[0] == 12000);
		REQUIRE(sent[1] == 3);

		// Already-hashed upstream output joined with a deferred Hive scan on the same key: Hive scan commits at zero
		// cost on either side of the join (`right_matches_left_deferred` and `left_matches_right_deferred`).
		const string hashed_left =
		    "SELECT count(*), sum(a.v + j.c) "
		    "FROM (SELECT p, count(*) AS c FROM unpart GROUP BY p) j LEFT JOIN ha a ON j.p = a.p";
		cluster.Compare(hashed_left);
		const auto hl_rows = tables.RowsSent(hashed_left);
		REQUIRE(hl_rows.size() == 2);
		REQUIRE(hl_rows[0] <= 36); // 2-stage agg states (at most 3 Workers * 12 groups); ha moves 0 rows!
		REQUIRE(hl_rows[1] == 3);

		const string hashed_right =
		    "SELECT count(*), sum(a.v + j.c) "
		    "FROM ha a RIGHT JOIN (SELECT p, count(*) AS c FROM unpart GROUP BY p) j ON a.p = j.p";
		cluster.Compare(hashed_right);
		const auto hr_rows = tables.RowsSent(hashed_right);
		REQUIRE(hr_rows.size() == 2);
		REQUIRE(hr_rows[0] <= 36);
		REQUIRE(hr_rows[1] == 3);

		// Grouping by a non-partition column after projecting away the Hive partition column must fall back cleanly.
		cluster.Compare("SELECT q, median(v) FROM (SELECT q, v FROM ha) GROUP BY q");
	}

	SECTION("DATE vs DATE, VARCHAR vs VARCHAR, and incompatible DATE vs VARCHAR") {
		create_hive("hd1", "SELECT i, DATE '2025-01-01' + (i % 12)::INT AS d, i * 2 AS v FROM range(6000) r(i)", "d",
		            "", "hive_types = {'d': 'DATE'}");
		create_hive("hd2", "SELECT i, DATE '2025-01-01' + (i % 12)::INT AS d, i * 3 AS v FROM range(6000) r(i)", "d",
		            "", "hive_types = {'d': 'DATE'}");
		create_hive(
		    "hs1",
		    "SELECT i, '2025-01-' || lpad(((i % 12) + 1)::VARCHAR, 2, '0') AS d, i * 2 AS v FROM range(6000) r(i)", "d",
		    "", "hive_types = {'d': 'VARCHAR'}");
		create_hive(
		    "hs2",
		    "SELECT i, '2025-01-' || lpad(((i % 12) + 1)::VARCHAR, 2, '0') AS d, i * 3 AS v FROM range(6000) r(i)", "d",
		    "", "hive_types = {'d': 'VARCHAR'}");

		const string q_date = "SELECT count(*), sum(a.v + b.v) FROM hd1 a FULL JOIN hd2 b ON a.d = b.d AND a.i = b.i";
		cluster.Compare(q_date);
		REQUIRE(tables.RowsSent(q_date) == vector<idx_t> {3});

		const string q_str = "SELECT count(*), sum(a.v + b.v) FROM hs1 a FULL JOIN hs2 b ON a.d = b.d AND a.i = b.i";
		cluster.Compare(q_str);
		REQUIRE(tables.RowsSent(q_str) == vector<idx_t> {3});

		// Incompatible DATE vs VARCHAR must NOT mis-hash as co-located; must match local result accurately.
		cluster.Compare("SELECT count(*), sum(a.v + b.v) FROM hd1 a JOIN hs1 b ON a.d = b.d AND a.i = b.i");
		cluster.Compare(
		    "SELECT count(*), count(a.v), count(b.v) FROM hd1 a FULL JOIN hs1 b ON a.d = b.d AND a.i = b.i");
	}

	SECTION("NULL partitions (__HIVE_DEFAULT_PARTITION__) with = and IS NOT DISTINCT FROM") {
		create_hive(
		    "hnull_a",
		    "SELECT i, CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 13)::BIGINT END AS p, i * 2 AS v FROM range(6500) r(i)",
		    "p", "", "hive_types = {'p': 'BIGINT'}");
		create_hive(
		    "hnull_b",
		    "SELECT i, CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 13)::BIGINT END AS p, i * 3 AS v FROM range(6500) r(i)",
		    "p", "", "hive_types = {'p': 'BIGINT'}");
		tables.Create("unpart_null", 6500,
		              "i, CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 13)::BIGINT END AS p, i * 5 AS v");

		for (const string query : {
		         "SELECT count(*), sum(a.v), count(b.v) FROM hnull_a a FULL JOIN hnull_b b ON a.p = b.p AND a.i = b.i",
		         "SELECT count(*), sum(a.v + b.v) FROM hnull_a a JOIN hnull_b b ON a.p IS NOT DISTINCT FROM b.p AND "
		         "a.i = b.i",
		         "SELECT count(*), count(a.v), count(b.v) FROM hnull_a a FULL JOIN hnull_b b ON a.p IS NOT DISTINCT "
		         "FROM b.p AND a.i = b.i",
		     }) {
			INFO(query);
			cluster.Compare(query);
			REQUIRE(tables.RowsSent(query) == vector<idx_t> {3});
		}
		// One-sided IS NOT DISTINCT FROM with NULLs: unpartitioned side hashes NULL identically to Hive scan.
		const string one_sided_ndf = "SELECT count(*), sum(a.v + u.v) FROM hnull_a a FULL JOIN unpart_null u ON a.p IS "
		                             "NOT DISTINCT FROM u.p AND a.i = u.i";
		cluster.Compare(one_sided_ndf);
		REQUIRE(tables.RowsSent(one_sided_ndf) == vector<idx_t> {6500, 3});

		// GROUP BY and WINDOW on NULL-containing Hive partition stay single-stage.
		const string null_med = "SELECT p, median(v) FROM hnull_a GROUP BY p";
		cluster.Compare(null_med);
		REQUIRE(tables.RowsSent(null_med) == vector<idx_t> {13});
		const string null_win =
		    "SELECT count(*), sum(w) FROM (SELECT sum(v) OVER (PARTITION BY p ORDER BY i) AS w FROM hnull_a)";
		cluster.Compare(null_win);
		REQUIRE(tables.RowsSent(null_win) == vector<idx_t> {3});
	}

	SECTION("Multi-level partitions: full keys, reordered keys, and key subsets") {
		create_hive("hm1", "SELECT i, (i % 4)::INT AS p1, (i % 5)::INT AS p2, i * 2 AS v FROM range(8000) r(i)",
		            "p1, p2");
		create_hive("hm2", "SELECT i, (i % 4)::INT AS p1, (i % 5)::INT AS p2, i * 3 AS v FROM range(8000) r(i)",
		            "p2, p1");
		for (const string query : {
		         // Both levels in different directory orders
		         "SELECT count(*), sum(a.v + b.v) FROM hm1 a FULL JOIN hm2 b ON a.p1 = b.p1 AND a.p2 = b.p2 AND a.i = "
		         "b.i",
		         // Subset of partition keys (only p1)
		         "SELECT count(*), sum(a.v + b.v) FROM hm1 a FULL JOIN hm2 b ON a.p1 = b.p1 AND a.i = b.i",
		         // Subset (only p2)
		         "SELECT count(*), sum(a.v + b.v) FROM hm1 a FULL JOIN hm2 b ON a.p2 = b.p2 AND a.i = b.i",
		     }) {
			INFO(query);
			cluster.Compare(query);
			REQUIRE(tables.RowsSent(query) == vector<idx_t> {3});
		}
	}

	SECTION("Multiple files and multiple row groups per partition, plus UNION ALL and broadcast propagation") {
		// Multiple files per partition (PER_THREAD_OUTPUT / FILE_SIZE_BYTES / ROW_GROUP_SIZE)
		create_hive("hmulti", "SELECT i, (i % 9)::INT AS p, repeat('x', 40) AS pad, i * 2 AS v FROM range(9000) r(i)",
		            "p", "ROW_GROUP_SIZE 250, FILE_SIZE_BYTES '16KB'");
		create_hive("hmulti2", "SELECT i, (i % 9)::INT AS p, i * 3 AS v FROM range(9000) r(i)", "p",
		            "ROW_GROUP_SIZE 250");
		const string q_multi =
		    "SELECT count(*), sum(a.v + b.v) FROM hmulti a FULL JOIN hmulti2 b ON a.p = b.p AND a.i = b.i";
		cluster.Compare(q_multi);
		REQUIRE(tables.RowsSent(q_multi) == vector<idx_t> {3});

		// Above UNION ALL of two Hive-partitioned views
		const string q_union_join =
		    "SELECT count(*), sum(u.v + b.v) FROM (SELECT i, p, v FROM ha UNION ALL SELECT i, p, v FROM ha) u "
		    "FULL JOIN hb b ON u.p = b.p AND u.i = b.i";
		cluster.Compare(q_union_join);
		REQUIRE(tables.RowsSent(q_union_join) == vector<idx_t> {3});

		const string q_union_agg =
		    "SELECT p, median(v) FROM (SELECT p, v FROM ha UNION ALL SELECT p, v FROM hb) GROUP BY p";
		cluster.Compare(q_union_agg);
		REQUIRE(tables.RowsSent(q_union_agg) == vector<idx_t> {12});

		// Through a broadcast join with a small replicated file
		tables.Create("tiny", 50, "i AS q, i * 10 AS w", /*files=*/1);
		const string q_thru_bcast = "SELECT count(*), sum(a.v + b.v + t.w) FROM (ha a JOIN tiny t ON a.q = t.q) "
		                            "FULL JOIN hb b ON a.p = b.p AND a.i = b.i";
		cluster.Compare(q_thru_bcast);
		REQUIRE(tables.RowsSent(q_thru_bcast) == vector<idx_t> {3});
	}

	SECTION("Aggregations including median and WINDOW functions run without exchange") {
		const string q_sum = "SELECT p, count(*), sum(v) FROM ha GROUP BY p";
		cluster.Compare(q_sum);
		REQUIRE(tables.RowsSent(q_sum) == vector<idx_t> {12});

		const string q_med = "SELECT p, median(v) FROM ha GROUP BY p";
		cluster.Compare(q_med);
		REQUIRE(tables.RowsSent(q_med) == vector<idx_t> {12});

		const string q_med_sub = "SELECT p, q, median(v) FROM ha GROUP BY p, q";
		cluster.Compare(q_med_sub);
		REQUIRE(tables.RowsSent(q_med_sub) == vector<idx_t> {12 * 7});

		const string q_win =
		    "SELECT count(*), sum(w) FROM (SELECT sum(v) OVER (PARTITION BY p ORDER BY i) AS w FROM ha)";
		cluster.Compare(q_win);
		REQUIRE(tables.RowsSent(q_win) == vector<idx_t> {3});

		const string q_win_sub =
		    "SELECT count(*), sum(w) FROM (SELECT sum(v) OVER (PARTITION BY p, q ORDER BY i) AS w FROM ha)";
		cluster.Compare(q_win_sub);
		REQUIRE(tables.RowsSent(q_win_sub) == vector<idx_t> {3});
	}

	SECTION("Safe fallback on single partition after filter, few partitions, heavy skew, and ordered scans") {
		// Filter leaving 1 partition with multiple row groups (> 1 standard vector per group): must fall back to
		// byte-balanced split across Workers rather than assigning all files of p=1 to a single Worker.
		create_hive("hfilt", "SELECT i, (i % 4)::INT AS p, i * 2 AS v FROM range(48000) r(i)", "p",
		            "ROW_GROUP_SIZE 2048");
		cluster.Compare("SELECT p, median(v) FROM hfilt WHERE p = 1 GROUP BY p");
		// With 1 surviving partition of 12000 rows across 6 row groups, balanced split distributes across Workers,
		// so median shuffles 12000 rows then gathers 1 group.
		REQUIRE(tables.RowsSent("SELECT p, median(v) FROM hfilt WHERE p = 1 GROUP BY p") == vector<idx_t> {12000, 1});

		// Filter leaving 2 partitions: exact results regardless of whether both hash to 2 distinct Workers or 1.
		cluster.Compare("SELECT a.p, count(*), sum(a.v + b.v) FROM ha a JOIN hb b ON a.p = b.p AND a.i = b.i "
		                "WHERE a.p IN (1, 2) AND b.p IN (1, 2) GROUP BY a.p");

		// Fewer partitions than Workers (2 equal partitions on 3 Workers).
		create_hive("htwo_a", "SELECT i, (i % 2)::INT AS p, i * 2 AS v FROM range(6000) r(i)", "p",
		            "ROW_GROUP_SIZE 2048");
		create_hive("htwo_b", "SELECT i, (i % 2)::INT AS p, i * 3 AS v FROM range(6000) r(i)", "p",
		            "ROW_GROUP_SIZE 2048");
		cluster.Compare("SELECT count(*), sum(a.v + b.v) FROM htwo_a a FULL JOIN htwo_b b ON a.p = b.p AND a.i = b.i");

		// Heavy skew: partition 0 has ~92% of bytes, partitions 1..8 are tiny -> must fall back to byte-balanced split!
		create_hive("hskew",
		            "SELECT i, CASE WHEN i < 18000 THEN 0 ELSE 1 + (i % 8) END AS p, repeat('z', 30) AS pad, i AS v "
		            "FROM range(19600) r(i)",
		            "p", "ROW_GROUP_SIZE 2048");
		const string q_skew = "SELECT p, median(v) FROM hskew GROUP BY p";
		cluster.Compare(q_skew);
		// Fallback to balanced split means median must shuffle all 19600 rows across Workers, then gather 9 groups.
		REQUIRE(tables.RowsSent(q_skew) == vector<idx_t> {19600, 9});

		// Order-dependent scan preserves exact order.
		cluster.Compare("SELECT i, p, v FROM ha LIMIT 25", /*ordered=*/true);

		// UNION ALL mixing Hive-partitioned and unpartitioned inputs must not mis-assume partition alignment.
		cluster.Compare("SELECT p, median(v) FROM (SELECT p, v FROM ha UNION ALL SELECT p, v FROM unpart) GROUP BY p");

		// Single relative-path Parquet file with pushed-down strlen/octet_length preserves BYTE_LENGTH on Workers.
		const auto rel_num = "rel_strlen_num.parquet";
		const auto rel_str = "rel_strlen_str.parquet";
		const auto abs_num = dir(rel_num);
		const auto abs_str = dir(rel_str);
		Run(coordinator, "COPY (SELECT (10000 + i)::VARCHAR AS s, encode((10000 + i)::VARCHAR) AS b FROM range(4096) "
		                 "r(i)) TO '" +
		                     abs_num + "' (ROW_GROUP_SIZE 2048)");
		Run(coordinator, "COPY (SELECT 'v' || i AS s, encode('v' || i) AS b FROM range(4096) r(i)) TO '" + abs_str +
		                     "' (ROW_GROUP_SIZE 2048)");
		const auto rel_path_num = std::filesystem::relative(abs_num).string();
		const auto rel_path_str = std::filesystem::relative(abs_str).string();
		cluster.Compare("SELECT sum(strlen(s)), sum(octet_length(b)) FROM '" + rel_path_num + "'");
		cluster.Compare("SELECT sum(strlen(s)), sum(octet_length(b)) FROM '" + rel_path_str + "'");
		// Multi-file Hive scan pruned down to 1 surviving relative-path file also preserves BYTE_LENGTH pushdown.
		const auto hive_rel_dir = dir("rel_strlen_hive");
		Run(coordinator, "COPY (SELECT (i % 2)::BIGINT AS k, (10000 + i)::VARCHAR AS s, "
		                 "encode((10000 + i)::VARCHAR) AS b FROM range(8192) r(i)) TO '" +
		                     hive_rel_dir + "' (FORMAT PARQUET, PARTITION_BY (k), ROW_GROUP_SIZE 2048)");
		const auto rel_hive = std::filesystem::relative(hive_rel_dir).string();
		cluster.Compare("SELECT sum(strlen(s)), sum(octet_length(b)) FROM read_parquet('" + rel_hive +
		                "/**/*.parquet', hive_partitioning = true) WHERE k = 0");
	}
}
