#include "test_cluster.hpp"

#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/query_messages.hpp"

#include <cstdlib>
#include <fstream>
#include <functional>
#include <random>
#include <sys/resource.h>

// Damages valid data at random and decodes it. It must give an error or a value, but neither crash nor take much
// memory.
//
// DUCKSKEIN_FUZZ_CASES sets the number of cases per kind of data. A failure names the seed of its case. To repeat only
// this case, set DUCKSKEIN_FUZZ_SEED to it and DUCKSKEIN_FUZZ_CASES to 1. Plans contain the names and version tags of
// their files, which differ from run to run, so that a failure also shows the damaged data itself.

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

constexpr uint64_t DEFAULT_CASES = 2000;
constexpr idx_t MAX_MEMORY_BYTES = 256ULL * 1024ULL * 1024ULL;

uint64_t FromEnvironment(const char *name, uint64_t default_value) {
	const auto text = std::getenv(name);
	return text ? std::stoull(text) : default_value;
}

string ToString(const MemoryStream &stream) {
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

// The most memory that this process has used so far
idx_t PeakMemoryBytes() {
	struct rusage usage;
	REQUIRE(getrusage(RUSAGE_SELF, &usage) == 0);
#ifdef __APPLE__
	return NumericCast<idx_t>(usage.ru_maxrss);
#else
	return NumericCast<idx_t>(usage.ru_maxrss) * 1024;
#endif
}

class Mutator {
public:
	explicit Mutator(uint64_t seed) : random(seed) {
	}

	string Mutate(string bytes) {
		for (idx_t changes = 1 + Below(3); changes > 0; changes--) {
			ChangeOnce(bytes);
		}
		return bytes;
	}

private:
	// std::uniform_int_distribution gives other numbers with another standard library
	idx_t Below(idx_t limit) {
		return random() % limit;
	}

	void ChangeOnce(string &bytes) {
		if (bytes.empty()) {
			bytes.push_back(static_cast<char>(Below(256)));
			return;
		}
		const auto position = Below(bytes.size());
		const auto length = MinValue<idx_t>(1 + Below(16), bytes.size() - position);
		switch (Below(8)) {
		case 0:
		case 1:
			bytes[position] = static_cast<char>(bytes[position] ^ (1 << Below(8)));
			break;
		case 2:
			bytes[position] = static_cast<char>(Below(256));
			break;
		case 3:
			OverwriteNumber(bytes, position);
			break;
		case 4:
			bytes.resize(position);
			break;
		case 5:
			bytes.erase(position, length);
			break;
		case 6:
			for (idx_t i = 0; i < length; i++) {
				bytes.insert(bytes.begin() + NumericCast<int64_t>(position), static_cast<char>(Below(256)));
			}
			break;
		default:
			bytes.insert(Below(bytes.size()), bytes.substr(position, length));
			break;
		}
	}

	// Replaces a possible length or count, which is either a varint or has a fixed width.
	void OverwriteNumber(string &bytes, idx_t position) {
		static const vector<string> NUMBERS = {
		    string(4, '\0'),
		    string(8, '\0'),
		    string(4, '\xff'),
		    string(8, '\xff'),
		    string("\xff\xff\xff\x7f", 4),
		    string("\xff\xff\xff\xff\x0f", 5),
		    string("\xff\xff\xff\xff\xff\xff\xff\xff\x7f", 9),
		    string("\x80\x80\x80\x80\x80\x80\x80\x80\x80\x01", 10),
		    string("\0\0\0\0\x01\0\0\0", 8),
		};
		const auto &number = NUMBERS[Below(NUMBERS.size())];
		bytes.replace(position, number.size(), number);
	}

	std::mt19937_64 random;
};

// Decodes damaged copies of the data. Slow decoders get only a part of the cases.
void Fuzz(const string &name, const string &valid, const std::function<void(const string &)> &decode,
          uint64_t slowness = 1) {
	INFO(name);
	REQUIRE_NOTHROW(decode(valid));
	const auto first_seed = FromEnvironment("DUCKSKEIN_FUZZ_SEED", 1);
	const auto cases = MaxValue<uint64_t>(FromEnvironment("DUCKSKEIN_FUZZ_CASES", DEFAULT_CASES) / slowness, 1);
	const auto memory = PeakMemoryBytes();
	idx_t errors = 0;
	for (auto seed = first_seed; seed < first_seed + cases; seed++) {
		const auto damaged = Mutator(seed).Mutate(valid);
		// Catch prints this also after a crash.
		INFO("seed " << seed << ", damaged data " << Blob::ToString(string_t(damaged)));
		try {
			decode(damaged);
		} catch (const std::exception &ex) {
			const ErrorData error(ex);
			INFO(error.Message());
			// An internal error means that nobody has thought of this case, and it invalidates the database.
			REQUIRE(error.Type() != ExceptionType::INTERNAL);
			REQUIRE(error.Type() != ExceptionType::FATAL);
			// The type of what is not an exception of DuckDB
			REQUIRE(error.Type() != ExceptionType::INVALID);
			errors++;
		}
		const auto used = PeakMemoryBytes() - memory;
		INFO("used " << used << " bytes");
		REQUIRE(used < MAX_MEMORY_BYTES);
	}
	REQUIRE((cases == 1 || errors > 0));
}

template <class MESSAGE>
void FuzzMessage(const string &name, const MESSAGE &message, optional_ptr<DatabaseInstance> db = nullptr) {
	Fuzz(name, ToString(*EncodeMessage(message)), [&](const string &bytes) {
		auto payload = Allocator::DefaultAllocator().Allocate(MaxValue<idx_t>(bytes.size(), 1));
		memcpy(payload.get(), bytes.data(), bytes.size());
		DecodeMessage<MESSAGE>(payload, db);
	});
}

shared_ptr<JoinKeyFilter> MakeFilter(const Value &smallest, const Value &largest, idx_t estimated_keys) {
	auto filter = make_shared_ptr<JoinKeyFilter>(Allocator::DefaultAllocator(), smallest.type(), estimated_keys);
	filter->AddBounds(smallest, largest);
	Vector hashes(LogicalType::HASH);
	filter->AddToBloomFilter(Vector(smallest, count_t(1)), hashes, 1);
	filter->Shrink(1);
	return filter;
}

StartQueryMessage MakeStartMessage(Connection &connection) {
	StartQueryMessage start;
	start.query_id = "query";
	start.build_id = LocalBuildId();
	start.position = 1;
	start.workers = {"127.0.0.1:1000", "127.0.0.1:1001"};
	start.session = SessionSemanticsManifest::CaptureFromContext(*connection.context);
	start.exchange_credit_bytes = 1 << 20;
	start.spool_directory = "spool";
	start.tasks.resize(2);
	start.tasks[1].stage = 1;
	start.tasks[1].plan = "plan";
	start.exchanges.resize(2);
	start.exchanges[0].kind = ExchangeKind::REPARTITION;
	start.exchanges[0].hash_columns = {0};
	start.exchanges[0].types = {LogicalType::LIST(LogicalType::STRUCT({{"a", LogicalType::DECIMAL(18, 3)}})),
	                            LogicalType::VARCHAR_COLLATION("nocase")};
	start.exchanges[0].producers = {0, 1};
	start.exchanges[0].consumers = {0, 1};
	start.exchanges[1].id = 1;
	start.exchanges[1].producers = {0, 1};
	start.exchanges[1].consumers = {2};
	start.filters.resize(1);
	start.filters[0].targets = {{1, 0, 2}, {1, optional_idx(), 0}};
	return start;
}

} // namespace

TEST_CASE("Damaged messages about a query are errors (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);

	HelloReply hello;
	hello.build_id = LocalBuildId();
	FuzzMessage("HelloReply", hello);
	FuzzMessage("StartQueryMessage", MakeStartMessage(connection));
	JoinQueryMessage join;
	join.query_id = "query";
	FuzzMessage("JoinQueryMessage", join);
	StageFinishedMessage finished;
	finished.rows = {1000000, 5};
	FuzzMessage("StageFinishedMessage", finished);
	QueryFailedMessage failed;
	failed.error = ErrorData(ExceptionType::CONVERSION, "error");
	FuzzMessage("QueryFailedMessage", failed);
	FuzzMessage("StopQueryMessage", StopQueryMessage());

	// Explicit field bounds on StartQueryMessage: position and task/filter stage indices.
	auto bad_position = MakeStartMessage(connection);
	bad_position.position = bad_position.workers.size();
	{
		const auto bytes = ToString(*EncodeMessage(bad_position));
		auto payload = Allocator::DefaultAllocator().Allocate(bytes.size());
		memcpy(payload.get(), bytes.data(), bytes.size());
		REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}
	auto bad_task = MakeStartMessage(connection);
	bad_task.tasks[0].stage = 99;
	{
		const auto bytes = ToString(*EncodeMessage(bad_task));
		auto payload = Allocator::DefaultAllocator().Allocate(bytes.size());
		memcpy(payload.get(), bytes.data(), bytes.size());
		REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}
}

TEST_CASE("Damaged runtime filters are errors (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	const auto fuzz = [&](const string &name, shared_ptr<JoinKeyFilter> filter) {
		RuntimeFilterMessage message;
		message.id = 1;
		message.filter = std::move(filter);
		FuzzMessage(name, message, *db.instance);
	};
	fuzz("BIGINT", MakeFilter(Value::BIGINT(-1), Value::BIGINT(1000), 10));
	fuzz("VARCHAR", MakeFilter(Value("a"), Value("a longer text, which is not inlined"), 10));
	fuzz("DECIMAL", MakeFilter(Value::DECIMAL(int64_t(1), 18, 3), Value::DECIMAL(int64_t(2), 18, 3), 10));
	fuzz("no keys", MakeFilter(Value(LogicalType::DATE), Value(LogicalType::DATE), 10));
}

TEST_CASE("Damaged rows are errors or other rows (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);
	vector<LogicalType> types;
	const auto decode = [&](const string &bytes) {
		DataChunk rows;
		ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), types, rows);
		// The rows can be read.
		for (idx_t column = 0; column < rows.ColumnCount(); column++) {
			for (idx_t row = 0; row < rows.size(); row++) {
				rows.GetValue(column, row);
			}
		}
	};
	const vector<string> queries = {
	    "FROM test_all_types()",
	    "SELECT i, 42 AS constant, repeat('x', i % 20) AS text, i % 3 AS repeated FROM range(200) t(i)",
	    "SELECT [i, NULL, i + 1] AS list, {'a': i, 'b': [{'c': 'x'}]} AS nested, MAP {i: 'x'} AS map, "
	    "[i, 2]::BIGINT[2] AS fixed FROM range(50) t(i)",
	};
	for (const auto &query : queries) {
		const auto chunk = Run(connection, query)->Fetch();
		types = chunk->GetTypes();
		for (const bool compressed : {false, true}) {
			const auto messages = ChunkCodec::Encode(7, *chunk, compressed, Allocator::DefaultAllocator());
			Fuzz(query + (compressed ? ", compressed" : ""), ToString(*messages[0]), decode);
		}
	}

	// Targeted attack payloads: 10,000-layer nested CONSTANT_VECTOR (~30 KB) and 4 GiB claimed string/byte_data sizes.
	{
		MemoryStream stream;
		stream.Write<uint32_t>(7);
		stream.Write<uint32_t>(1);
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteList(100, "columns", 1, [&](Serializer::List &list, idx_t) {
			list.WriteObject([&](Serializer &) {
				for (idx_t i = 0; i < 10000; i++) {
					stream.Write<field_id_t>(90);
					stream.Write<uint8_t>(static_cast<uint8_t>(VectorType::CONSTANT_VECTOR));
				}
			});
		});
		serializer.End();
		DataChunk rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::INTEGER}, rows),
		    Catch::Matchers::Contains("maximum object nesting depth exceeded"));
	}
	{
		// Claim a 4 GiB VARCHAR byte_data_length in a tiny payload.
		MemoryStream stream;
		stream.Write<uint32_t>(7);
		stream.Write<uint32_t>(1);
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteList(100, "columns", 1, [&](Serializer::List &list, idx_t) {
			list.WriteObject([&](Serializer &obj) {
				obj.WriteProperty(100, "has_validity_mask", false);
				obj.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(idx_t(1ULL << 32)));
				uint32_t len = 1;
				obj.WriteProperty(108, "length_data", reinterpret_cast<const_data_ptr_t>(&len), sizeof(len));
			});
		});
		serializer.End();
		DataChunk rows;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {LogicalType::VARCHAR}, rows),
		    Catch::Matchers::Contains("data size 4294967296 exceeds remaining stream bytes"));
	}
	{
		// Claim a 4 GiB string length in a tiny HelloReply message.
		MemoryStream stream;
		stream.Write<field_id_t>(100);
		const uint8_t varint_4gib[5] = {0xFF, 0xFF, 0xFF, 0xFF, 0x0F};
		stream.WriteData(varint_4gib, sizeof(varint_4gib));
		stream.WriteData(const_data_ptr_cast("abcd"), 4);
		auto payload = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
		memcpy(payload.get(), stream.GetData(), stream.GetPosition());
		REQUIRE_THROWS_WITH(DecodeMessage<HelloReply>(payload), Catch::Matchers::Contains("MALFORMED_MESSAGE"));
	}
}

TEST_CASE("Damaged exchange files are errors (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	TestDirectory directory;
	const auto chunk = Run(connection, "SELECT i, 'text' FROM range(20) t(i)")->Fetch();
	const auto types = chunk->GetTypes();
	auto &allocator = Allocator::DefaultAllocator();
	const auto messages = ChunkCodec::Encode(0, *chunk, true, allocator);
	const auto path = directory.Path("valid");
	SpoolWriter writer(fs, allocator, path);
	writer.Append(*messages[0]);
	writer.Append(*messages[0]);
	writer.Finish();
	std::ifstream file(path, std::ios::binary);
	const string valid((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());

	const auto damaged = directory.Path("damaged");
	const auto decode = [&](const string &bytes) {
		std::ofstream(damaged, std::ios::binary) << bytes;
		SpoolInput input(fs, allocator, {damaged});
		SpoolInput::Position position;
		idx_t rows = 0;
		DataChunk result;
		while (input.Read(position, types, result)) {
			rows += result.size();
			result.Destroy();
		}
		// Checksums protect the rows: what can be read is what was written.
		REQUIRE(rows == 40);
	};
	Fuzz("exchange file", valid, decode, /*slowness=*/10);
}

TEST_CASE("Damaged plans are errors or other plans (DSK-IR-009)", "[fuzz]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &context = *connection.context;
	TestDirectory directory;
	const auto files = "'" + directory.Path("*.parquet") + "'";
	Run(connection, "COPY (SELECT i, i % 7 AS k, 'text' || i AS s, [i] AS l FROM range(1000) t(i)) TO '" +
	                    directory.Path("a.parquet") + "'");
	// It plans CTEs, which only the Coordinator runs.
	Run(connection, "SET disabled_optimizers = 'distinct_aggregate_rewrite'");
	const vector<string> queries = {
	    "SELECT i + 1, upper(s) FROM " + files + " WHERE i > 10 AND s LIKE '%1%' AND k IN (1, 2, 5)",
	    "SELECT k, count(*), sum(DISTINCT i), string_agg(s, ',' ORDER BY i) FILTER (WHERE i > 3) FROM " + files +
	        " GROUP BY k",
	    "SELECT a.s, b.l[1] FROM " + files + " a LEFT JOIN " + files + " b ON a.i = b.k AND a.s < b.s",
	    "SELECT sum(i) OVER (PARTITION BY k ORDER BY i ROWS 3 PRECEDING), list_transform(l, lambda x: x + 1) FROM " +
	        files,
	    "SELECT DISTINCT k, CASE WHEN i > 5 THEN DATE '2024-01-01' END FROM " + files + " ORDER BY ALL LIMIT 5",
	};
	connection.BeginTransaction();
	for (const auto &query : queries) {
		const auto plan = PhysicalPlanGenerator(context).Plan(connection.ExtractPlan(query));
		const auto encoded = EncodePlan(context, plan->Root());
		// Trailing bytes after a valid physical plan must be rejected.
		{
			PhysicalPlan restored(Allocator::Get(context));
			REQUIRE_THROWS_AS(DecodePlan(context, encoded + "extra", restored), SerializationException);
		}
		Fuzz(query, encoded, [&](const string &bytes) {
			PhysicalPlan restored(Allocator::Get(context));
			DecodePlan(context, bytes, restored);
		});
	}
}
