#include "test_cluster.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/database.hpp"
#include "duckskein/exchange/join_key_filter.hpp"

#include <algorithm>

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

shared_ptr<JoinKeyFilter> MakeFilter(idx_t estimated_keys, int64_t begin, int64_t end) {
	auto filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), LogicalType::BIGINT, estimated_keys);
	Vector keys(LogicalType::BIGINT);
	Vector hashes(LogicalType::HASH);
	for (auto key = begin; key < end; key += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<int64_t>(end - key, STANDARD_VECTOR_SIZE);
		keys.Sequence(key, 1, count);
		filter->AddToBloomFilter(keys, hashes, count);
	}
	if (begin < end) {
		filter->AddBounds(Value::BIGINT(begin), Value::BIGINT(end - 1));
	}
	return filter;
}

// Counts the keys between `begin` and `end` that may be in the Bloom filter.
idx_t CountPassing(const JoinKeyFilter &filter, int64_t begin, int64_t end) {
	Vector keys(LogicalType::BIGINT);
	Vector hashes(LogicalType::HASH);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	idx_t result = 0;
	for (auto key = begin; key < end; key += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<int64_t>(end - key, STANDARD_VECTOR_SIZE);
		keys.Sequence(key, 1, count);
		result += filter.Select(keys, hashes, count, selected);
	}
	return result;
}

string ToBytes(const JoinKeyFilter &filter) {
	MemoryStream stream;
	BinarySerializer::Serialize(filter, stream);
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

void RequireMostlyRejected(const JoinKeyFilter &filter) {
	REQUIRE(CountPassing(filter, 10000000, 10100000) < 3000);
}

} // namespace

TEST_CASE("A runtime filter has the size that its keys need (DSK-FILTER-014)", "[runtime_filter]") {
	const idx_t keys = GENERATE(1, 1000, 100000);
	// The estimate can be wrong in both directions.
	const idx_t estimate = GENERATE(0, 1, 100000, 10000000000);
	INFO(keys << " keys, " << estimate << " expected");
	const auto filter = MakeFilter(estimate, 0, NumericCast<int64_t>(keys));
	filter->Shrink(1);
	REQUIRE(filter->HasBloomFilter());
	REQUIRE(filter->EstimateKeyCount() > keys * 9 / 10);
	REQUIRE(filter->EstimateKeyCount() < keys * 11 / 10 + 2);
	REQUIRE(filter->BloomFilterBytes() <= MaxValue<idx_t>(8192, keys * 4));
	REQUIRE(CountPassing(*filter, 0, NumericCast<int64_t>(keys)) == keys);
	RequireMostlyRejected(*filter);
}

TEST_CASE("A Bloom filter that would let most keys pass is dropped (DSK-FILTER-006)", "[runtime_filter]") {
	const auto filter = MakeFilter(0, 0, 3000000);
	filter->Shrink(1);
	REQUIRE_FALSE(filter->HasBloomFilter());
	REQUIRE(filter->Describe() == "the smallest and the largest key");
	// Whatever is merged with it cannot have one, either.
	const auto small = MakeFilter(10, 0, 10);
	const bool into_small = GENERATE(false, true);
	const auto &target = into_small ? small : filter;
	target->Merge(into_small ? *filter : *small);
	REQUIRE_FALSE(target->HasBloomFilter());
	REQUIRE_FALSE(target->IsEmpty());
	target->Shrink(1);
	REQUIRE_FALSE(target->HasBloomFilter());
}

TEST_CASE("Runtime filters of the same join are merged (DSK-FILTER-012)", "[runtime_filter]") {
	const auto small = MakeFilter(100, 0, 100);
	const auto large = MakeFilter(50000, 100, 50100);
	small->Shrink(2);
	large->Shrink(2);
	REQUIRE(small->BloomFilterBytes() < large->BloomFilterBytes());

	SECTION("Their sizes can differ") {
		const bool into_small = GENERATE(false, true);
		auto &merged = into_small ? *small : *large;
		merged.Merge(into_small ? *large : *small);
		merged.Shrink(1);
		REQUIRE(CountPassing(merged, 0, 50100) == 50100);
		RequireMostlyRejected(merged);
		REQUIRE(merged.Describe() == StringUtil::Format("about %llu keys, 128.0 KiB", merged.EstimateKeyCount()));
	}
	SECTION("Without keys, nothing changes") {
		const auto before = CountPassing(*small, 0, 50000);
		small->Merge(*MakeFilter(100, 0, 0));
		REQUIRE(CountPassing(*small, 0, 50000) == before);
		const auto empty = MakeFilter(100, 0, 0);
		empty->Merge(*MakeFilter(5000, 0, 0));
		REQUIRE(empty->IsEmpty());
		REQUIRE(empty->Describe() == "no keys");
	}
	SECTION("The keys must have the same type") {
		const JoinKeyFilter other(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 100);
		REQUIRE_THROWS_WITH(small->Merge(other), Contains("RUNTIME_FILTER_MISMATCH"));
	}
	SECTION("They survive the way through a message") {
		DuckDB db(nullptr);
		small->Merge(*large);
		const auto bytes = ToBytes(*small);
		MemoryStream stream;
		stream.WriteData(const_data_ptr_cast(bytes.data()), bytes.size());
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<DatabaseInstance &>(*db.instance);
		deserializer.Begin();
		const auto restored = JoinKeyFilter::Deserialize(deserializer);
		deserializer.End();
		REQUIRE(ToBytes(*restored) == bytes);

		// A filter whose Bloom table was dropped (word_count == 0) must also round-trip cleanly without nullptr memcpy.
		auto range_only = MakeFilter(0, 0, 3000000);
		range_only->Shrink(1);
		REQUIRE_FALSE(range_only->HasBloomFilter());
		REQUIRE(range_only->Describe() == "the smallest and the largest key");
		const auto range_bytes = ToBytes(*range_only);
		MemoryStream range_stream;
		range_stream.WriteData(const_data_ptr_cast(range_bytes.data()), range_bytes.size());
		range_stream.Rewind();
		BinaryDeserializer range_deserializer(range_stream);
		range_deserializer.Set<DatabaseInstance &>(*db.instance);
		range_deserializer.Begin();
		const auto restored_range = JoinKeyFilter::Deserialize(range_deserializer);
		range_deserializer.End();
		REQUIRE(ToBytes(*restored_range) == range_bytes);
	}
	SECTION("A size that is no power of two is an error") {
		DuckDB db(nullptr);
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty(100, "key_type", LogicalType(LogicalType::BIGINT));
		serializer.WriteProperty(101, "min", Value::BIGINT(1));
		serializer.WriteProperty(102, "max", Value::BIGINT(1));
		serializer.WriteProperty<idx_t>(103, "word_count", 1025);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<DatabaseInstance &>(*db.instance);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(JoinKeyFilter::Deserialize(deserializer), Contains("malformed runtime filter"));
	}
}

namespace {

// Two tables that DuckDB expects to have about as many rows after a filter on `build`, so that it is not worth to copy
// one of them to all Workers
class LargeTables : public TestTables {
public:
	LargeTables() {
		Create("probe", 30000, "i AS k, i::INTEGER AS small_k, i % 100 AS v, 'name ' || i AS s, i::DOUBLE AS d");
		Create("build", 100000, "i AS k, i::INTEGER AS small_k, i % 1000 AS v, 'name ' || i AS s, i::DOUBLE AS d");
	}

	// Checks a query of the shape `SELECT count(*), sum(p.v) FROM <probe> p <join>`. `matches` are the rows of `probe`
	// that `stage` has to send. It may send a few more.
	void RequireFiltered(const string &probe, const string &join, idx_t matches, idx_t stage = 0) {
		const auto query = "SELECT count(*), sum(p.v) FROM " + probe + " p " + join;
		INFO(query);
		Cluster().Compare(query);
		REQUIRE(StringUtil::Contains(Analyze(query), "Runtime Filter 0"));
		const auto sent = RowsSent(query)[stage];
		REQUIRE(sent >= matches);
		REQUIRE(sent <= matches + 600);
	}
};

} // namespace

TEST_CASE("A scan sends the rows that match the build side of a join (DSK-FILTER-015, DSK-FILTER-016)",
          "[runtime_filter]") {
	LargeTables tables;
	auto &coordinator = tables.Cluster().Coordinator();
	// DuckDB expects 20 % of the rows for a condition like this one, but there are 100, and 30 of them match.
	const string filtered = "(FROM build WHERE v + 1 = 4)";

	SECTION("For keys of all kinds") {
		const string key = GENERATE("p.k = b.k", "p.small_k = b.k", "p.k = b.small_k", "p.s = b.s", "p.d = b.d",
		                            "p.k = b.k AND p.s = b.s");
		tables.RequireFiltered("probe", "JOIN " + filtered + " b ON " + key, 30);
	}
	SECTION("For joins that drop rows without a match") {
		tables.RequireFiltered("probe", "SEMI JOIN " + filtered + " b USING (k)", 30);
		tables.RequireFiltered("probe", "RIGHT JOIN " + filtered + " b USING (k)", 30);
	}
	SECTION("If the keys come from a HAVING") {
		tables.RequireFiltered("probe", "JOIN (SELECT k FROM build GROUP BY k HAVING sum(v) = 3) b USING (k)", 30,
		                       /*stage=*/1);
	}
	SECTION("If the rows are aggregated before the join") {
		tables.RequireFiltered("(SELECT k, sum(v) AS v FROM probe GROUP BY k)", "JOIN " + filtered + " b USING (k)",
		                       30);
	}
	SECTION("If the rows come from several scans") {
		tables.RequireFiltered("(FROM probe WHERE k < 20000 UNION ALL FROM probe WHERE k >= 20000)",
		                       "JOIN " + filtered + " b USING (k)", 30);
	}
	SECTION("If the scan cannot filter by the key") {
		tables.RequireFiltered("(SELECT k * 2 AS k, v FROM probe)", "JOIN (FROM build WHERE v + 1 = 5) b USING (k)",
		                       60);
		tables.RequireFiltered("(SELECT k, max(v) AS v FROM probe GROUP BY k)", "JOIN " + filtered + " b ON p.v = b.k",
		                       300, /*stage=*/1);
		Run(coordinator, "COPY probe TO '" + tables.Directory().Path("probe.csv") + "'");
		tables.RequireFiltered("'" + tables.Directory().Path("probe.csv") + "'", "JOIN " + filtered + " b USING (k)",
		                       30);
	}
	SECTION("If the build side is empty") {
		tables.RequireFiltered("probe", "JOIN (FROM build WHERE v + 1 = 0) b USING (k)", 0);
		tables.RequireFiltered("(SELECT k * 2 AS k, v FROM probe)", "JOIN (FROM build WHERE v + 1 = 0) b USING (k)", 0);
	}
	SECTION("If the keys do not fit into the type of the column") {
		tables.RequireFiltered("probe",
		                       "JOIN (SELECT k + 5000000000 AS k FROM build WHERE v + 1 = 4) b ON small_k = b.k", 0);
		tables.RequireFiltered("probe", "JOIN (SELECT k * 1000000 AS k FROM build WHERE v < 200) b ON small_k = b.k",
		                       1);
	}
	SECTION("If the Coordinator has the keys") {
		Run(coordinator, "CREATE TABLE local AS SELECT range * 1000 AS k, range AS w FROM range(100)");
		// The Workers join, and need the table, or the Coordinator joins.
		tables.RequireFiltered("(SELECT k, sum(v) AS v FROM probe GROUP BY k)", "JOIN local USING (k)", 30);
		tables.RequireFiltered("probe", "RIGHT JOIN local USING (k)", 30);
	}
	SECTION("If the exchanges go through files") {
		Run(coordinator, "SET duckskein_exchange_spool_uri = '" + tables.Directory().Path("spool") + "'");
		tables.RequireFiltered("probe", "JOIN (SELECT k FROM build GROUP BY k HAVING sum(v) = 3) b USING (k)", 30,
		                       /*stage=*/1);
	}
}

TEST_CASE("A runtime filter that lets many rows pass is still worth it (DSK-FILTER-016)", "[runtime_filter]") {
	TestTables tables;
	// Three quarters of the rows have a match, which the scans notice after a few thousand rows.
	tables.Create("probe", 100000, "i AS k, i % 100 AS v");
	tables.Create("build", 300000, "i AS k");
	const string query = "SELECT count(*), sum(p.v) FROM probe p JOIN (FROM build WHERE k % 4 <> 0) b USING (k)";
	tables.Cluster().Compare(query);
	REQUIRE(StringUtil::Contains(tables.Analyze(query), "Runtime Filter 0"));
	const auto sent = tables.RowsSent(query)[0];
	REQUIRE(sent >= 75000);
	REQUIRE(sent <= 78000);
}

TEST_CASE("A runtime filter reduces the rows behind another one (DSK-FILTER-016)", "[runtime_filter]") {
	LargeTables tables;
	// Nothing but the filter for `middle` tells that it lacks most keys of `probe`.
	tables.Create("middle", 100000, "i AS k, i % 1000 AS m");
	tables.Create("dimension", 1000, "i AS m, i % 100 AS category");
	const string query = "SELECT count(*), sum(p.v) FROM probe p JOIN middle USING (k) JOIN dimension USING (m) "
	                     "WHERE category + 1 = 4";
	tables.Cluster().Compare(query);
	const auto sent = tables.RowsSent(query);
	REQUIRE(std::count_if(sent.begin(), sent.end(), [](idx_t rows) { return rows > 3000; }) == 0);
}

TEST_CASE("Joins that keep rows without a match do not filter them (DSK-FILTER-002)", "[runtime_filter]") {
	LargeTables tables;
	const string build = "(FROM build WHERE v + 1 < 500) b";
	const string query = GENERATE_COPY("SELECT count(*), sum(p.v) FROM probe p LEFT JOIN " + build + " USING (k)",
	                                   "SELECT count(*), sum(p.v) FROM probe p FULL JOIN " + build + " USING (k)",
	                                   "SELECT count(*), sum(p.v) FROM probe p ANTI JOIN " + build + " USING (k)",
	                                   "SELECT count(*) FROM probe WHERE k NOT IN (SELECT k FROM " + build + ")",
	                                   "SELECT count(*) FROM probe WHERE k IN (SELECT k FROM " + build + ") OR v = 3");
	INFO(query);
	tables.Cluster().Compare(query);
	REQUIRE_FALSE(StringUtil::Contains(tables.Analyze(query), "Runtime Filter"));
}

TEST_CASE("NULL and NaN are join keys like in DuckDB (DSK-FILTER-001)", "[runtime_filter]") {
	TestTables tables;
	const string columns = "if(i % 3 = 0, NULL, i) AS k, if(i % 5 = 0, 'nan'::DOUBLE, if(i % 7 = 0, -0.0, i)) AS d, "
	                       "i % 1000 AS v";
	tables.Create("probe", 30000, columns);
	tables.Create("build", 30000, columns);
	const string key = GENERATE("p.k = b.k", "p.d = b.d", "p.k IS NOT DISTINCT FROM b.k AND p.d = b.d");
	tables.Cluster().Compare("SELECT count(*), sum(p.v) FROM probe p JOIN (FROM build WHERE v + 1 IN (6, 8, 15, 16)) b "
	                         "ON " +
	                         key);
}

TEST_CASE("A stage that waits for a runtime filter ends with the query (DSK-FILTER-003, DSK-FILTER-010)",
          "[runtime_filter]") {
	LargeTables tables;
	const auto error = tables.Cluster().FailDistributed(
	    "SELECT count(*), sum(p.v) FROM probe p JOIN (SELECT CAST(s AS INTEGER) AS k FROM build WHERE v + 1 = 4) b "
	    "USING (k)");
	REQUIRE_THAT(error, Contains("Could not convert string 'name"));
	tables.Cluster().Compare("SELECT count(*) FROM probe");
}
