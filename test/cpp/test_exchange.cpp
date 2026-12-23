#include "test_cluster.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/network/link.hpp"

#include <fstream>
#include <future>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

constexpr idx_t WINDOW_BYTES = 100;

template <class FUNCTION>
void RequireError(FUNCTION &&function, const string &expected) {
	string error;
	try {
		function();
	} catch (const std::exception &ex) {
		error = ErrorData(ex).RawMessage();
	}
	INFO(error);
	REQUIRE(StringUtil::Contains(error, expected));
}

// What the producers of an input have been told
struct ProducerLog {
	idx_t credit = 0;
	bool closed = false;
};

ExchangeInput MakeInput(vector<ProducerLog> &log, bool ordered) {
	vector<ExchangeInput::Producer> producers;
	for (auto &entry : log) {
		producers.push_back({[&entry](idx_t bytes) { entry.credit += bytes; },
		                     [&entry]() {
			                     entry.closed = true;
		                     }});
	}
	return ExchangeInput(std::move(producers), WINDOW_BYTES, ordered);
}

// The rows are told apart by their size.
ExchangeRows RowsOf(idx_t bytes) {
	ExchangeRows rows;
	rows.bytes = bytes;
	return rows;
}

// Stands for a task that waits, and says whether it was woken.
class WaitingTask {
public:
	WaitingTask() : signal(make_shared_ptr<Signal>()), state(signal) {
	}
	bool Woken() const {
		return signal->IsDone();
	}

private:
	struct Signal : public InterruptDoneSignalState {
		bool IsDone() {
			annotated_lock_guard<annotated_mutex> guard(lock);
			return done;
		}
	};
	const shared_ptr<Signal> signal;

public:
	const InterruptState state;
};

unique_ptr<DataChunk> Chunk(Connection &connection, const string &sql) {
	return Run(connection, sql)->Fetch();
}

string Dump(const DataChunk &chunk) {
	string result;
	for (idx_t row = 0; row < chunk.size(); row++) {
		for (idx_t column = 0; column < chunk.ColumnCount(); column++) {
			result += chunk.GetValue(column, row).ToString() + "|";
		}
		result += "\n";
	}
	return result;
}

// One value of every type, NULLs, and nested values
constexpr const char *ALL_TYPES = "FROM test_all_types()";
// Vectors that are not flat, and long strings
constexpr const char *MIXED_ROWS =
    "SELECT i, 42 AS constant, repeat('x', i % 50) AS text, [i, NULL, i + 1] AS list, {'a': i, 'b': [{'c': text}]} AS "
    "nested, CASE WHEN i % 3 = 0 THEN NULL ELSE i END AS nullable FROM range(2000) t(i)";

} // namespace

TEST_CASE("An exchange input gives out rows as they arrive", "[exchange]") {
	vector<ProducerLog> log(2);
	auto input = MakeInput(log, /*ordered=*/false);
	WaitingTask consumer;
	ExchangeRows rows;

	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::BLOCKED);
	REQUIRE_FALSE(consumer.Woken());
	input.Push(1, RowsOf(1));
	REQUIRE(consumer.Woken());
	input.Push(1, RowsOf(2));
	input.Push(0, RowsOf(3));

	// The producers take turns.
	vector<idx_t> sizes;
	for (idx_t i = 0; i < 3; i++) {
		REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.sequence == i);
		sizes.push_back(rows.bytes);
	}
	REQUIRE(sizes == vector<idx_t>({3, 1, 2}));

	input.Finish(0);
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Finish(1);
	REQUIRE(consumer.Woken());
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::FINISHED);
}

TEST_CASE("Every message wakes one consumer (DSK-EXCHANGE-001)", "[exchange]") {
	vector<ProducerLog> log(2);
	auto input = MakeInput(log, /*ordered=*/false);
	vector<WaitingTask> consumers(3);
	ExchangeRows rows;
	for (auto &consumer : consumers) {
		REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::BLOCKED);
	}
	const auto count_woken = [&]() {
		return std::count_if(consumers.begin(), consumers.end(),
		                     [](const WaitingTask &consumer) { return consumer.Woken(); });
	};
	input.Push(0, RowsOf(1));
	REQUIRE(count_woken() == 1);
	input.Push(1, RowsOf(2));
	REQUIRE(count_woken() == 2);
	SECTION("The end of one producer wakes the others") {
		input.Finish(0);
	}
	SECTION("If one of them needs no more rows, nobody has to wait") {
		input.Close();
	}
	REQUIRE(count_woken() == 3);
}

TEST_CASE("An ordered exchange input gives out the rows of one producer after the other", "[exchange]") {
	vector<ProducerLog> log(3);
	auto input = MakeInput(log, /*ordered=*/true);
	WaitingTask consumer;
	ExchangeRows rows;
	input.Push(1, RowsOf(10));
	input.Push(2, RowsOf(20));
	input.Finish(2);
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Push(0, RowsOf(1));
	input.Push(0, RowsOf(2));
	input.Finish(0);
	input.Finish(1);
	for (const idx_t expected : {1, 2, 10, 20}) {
		REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.bytes == expected);
	}
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::FINISHED);
}

TEST_CASE("An exchange input returns credit when half of the window is used", "[exchange]") {
	vector<ProducerLog> log(2);
	auto input = MakeInput(log, /*ordered=*/true);
	WaitingTask consumer;
	ExchangeRows rows;
	for (idx_t i = 0; i < 3; i++) {
		input.Push(0, RowsOf(30));
	}
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(log[0].credit == 0);
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(log[0].credit == 60);
	// Nobody waits for the credit of a producer that has finished.
	input.Push(0, RowsOf(100));
	input.Finish(0);
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(log[0].credit == 60);
	REQUIRE(log[1].credit == 0);
}

TEST_CASE("Closing an exchange input stops its producers", "[exchange]") {
	vector<ProducerLog> log(2);
	auto input = MakeInput(log, /*ordered=*/false);
	WaitingTask consumer;
	ExchangeRows rows;
	input.Finish(0);
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Close();
	REQUIRE(consumer.Woken());
	REQUIRE_FALSE(log[0].closed);
	REQUIRE(log[1].closed);
	input.Push(1, RowsOf(1));
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::FINISHED);
}

TEST_CASE("The consumers of an exchange get its first error", "[exchange]") {
	vector<ProducerLog> log(1);
	auto input = MakeInput(log, /*ordered=*/false);
	WaitingTask consumer;
	ExchangeRows rows;
	REQUIRE(input.Pop(rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Fail(ErrorData(InvalidInputException("first")));
	REQUIRE(consumer.Woken());
	input.Fail(ErrorData(InvalidInputException("second")));
	input.Push(0, RowsOf(1));
	RequireError([&]() { input.Pop(rows, consumer.state); }, "first");
	input.Close();
	REQUIRE_FALSE(log[0].closed);
	RequireError([&]() { input.Pop(rows, consumer.state); }, "first");
}

TEST_CASE("An exchange output waits for the slowest consumer", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &allocator = Allocator::DefaultAllocator();
	const auto make_chunk = [&]() {
		return Chunk(connection, "SELECT i FROM range(100) t(i)");
	};
	const auto chunk_bytes = make_chunk()->GetAllocationSize();

	// Two consumers in this process, each with the credit for one chunk
	vector<ProducerLog> log(1);
	vector<shared_ptr<ExchangeInput>> inputs;
	vector<ExchangeOutput::Consumer> consumers(2);
	for (auto &consumer : consumers) {
		vector<ExchangeInput::Producer> producers;
		producers.push_back({[](idx_t) {},
		                     []() {
		                     }});
		inputs.push_back(make_shared_ptr<ExchangeInput>(std::move(producers), chunk_bytes, false));
		consumer.input = inputs.back();
	}
	ExchangeOutput output(0, std::move(consumers), chunk_bytes, allocator);
	REQUIRE(output.ConsumerCount() == 2);

	WaitingTask producer;
	REQUIRE(output.CanSend(producer.state));
	auto chunk = make_chunk();
	output.Send(0, chunk);
	REQUIRE(output.RowsSent() == vector<idx_t> {100, 0});
	// Nothing has left the process.
	REQUIRE(output.BytesSent() == 0);
	REQUIRE_FALSE(output.CanSend(producer.state));
	chunk = make_chunk();
	output.Send(1, chunk);

	output.AddCredit(0, chunk_bytes);
	REQUIRE_FALSE(producer.Woken());
	SECTION("until it has read") {
		output.AddCredit(1, chunk_bytes);
		REQUIRE(producer.Woken());
		REQUIRE(output.CanSend(producer.state));
	}
	SECTION("until it needs no more rows") {
		output.CloseConsumer(1);
		REQUIRE(producer.Woken());
		REQUIRE(output.CanSend(producer.state));
		REQUIRE_FALSE(output.IsClosed());
		output.CloseConsumer(0);
		REQUIRE(output.IsClosed());
		// Rows that were on their way are dropped.
		chunk = make_chunk();
		output.Send(0, chunk);
	}
	SECTION("until more credit than expected arrives") {
		output.AddCredit(1, NumericLimits<idx_t>::Maximum());
		REQUIRE(output.CanSend(producer.state));
	}
	output.Finish();
	for (auto &input : inputs) {
		ExchangeRows rows;
		REQUIRE(input->Pop(rows, producer.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.chunk->size() == 100);
		REQUIRE(input->Pop(rows, producer.state) == ExchangePopResult::FINISHED);
	}
}

TEST_CASE("A cancelled output does not look complete to its consumers", "[exchange]") {
	vector<ExchangeInput::Producer> producers(1);
	const auto input = make_shared_ptr<ExchangeInput>(std::move(producers), WINDOW_BYTES, false);
	vector<ExchangeOutput::Consumer> consumers(1);
	consumers[0].input = input;
	ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/0, Allocator::DefaultAllocator());
	WaitingTask producer;
	REQUIRE_FALSE(output.CanSend(producer.state));
	output.Cancel();
	REQUIRE(producer.Woken());
	REQUIRE(output.IsClosed());
	output.Finish();
	ExchangeRows rows;
	REQUIRE(input->Pop(rows, producer.state) == ExchangePopResult::BLOCKED);
}

TEST_CASE("Rows of all types survive the way through an exchange (DSK-EXCHANGE-001)", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &allocator = Allocator::DefaultAllocator();
	for (const string sql : {ALL_TYPES, MIXED_ROWS, "SELECT 1 WHERE false"}) {
		auto chunk = Chunk(connection, sql);
		if (!chunk) {
			chunk = make_uniq<DataChunk>();
			chunk->Initialize(allocator, {LogicalType::INTEGER});
		}
		for (const bool compressed : {false, true}) {
			const auto messages = ChunkCodec::Encode(7, *chunk, compressed, allocator);
			REQUIRE(messages.size() == 1);
			REQUIRE(ChunkCodec::DecodeExchange(messages[0]->GetData(), messages[0]->GetPosition()) == 7);
			DataChunk decoded;
			ChunkCodec::DecodeRows(messages[0]->GetData(), messages[0]->GetPosition(), chunk->GetTypes(), decoded);
			REQUIRE(Dump(decoded) == Dump(*chunk));
		}
	}
}

TEST_CASE("Rows over the limit of a message are divided", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &allocator = Allocator::DefaultAllocator();
	const auto chunk = Chunk(connection, MIXED_ROWS);
	const auto whole = ChunkCodec::Encode(0, *chunk, false, allocator)[0]->GetPosition();
	const auto messages = ChunkCodec::Encode(0, *chunk, false, allocator, whole / 4);
	REQUIRE(messages.size() >= 4);
	string rows;
	for (const auto &message : messages) {
		REQUIRE(message->GetPosition() <= whole / 4);
		DataChunk decoded;
		ChunkCodec::DecodeRows(message->GetData(), message->GetPosition(), chunk->GetTypes(), decoded);
		rows += Dump(decoded);
	}
	REQUIRE(rows == Dump(*chunk));

	// A row cannot be divided.
	const auto row = Chunk(connection, "SELECT repeat('x', 1000)");
	REQUIRE(ChunkCodec::Encode(0, *row, false, allocator, 10).size() == 1);
}

TEST_CASE("Damaged rows are errors (DSK-EXCHANGE-017)", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	const auto chunk = Chunk(connection, MIXED_ROWS);
	const auto message = ChunkCodec::Encode(0, *chunk, false, Allocator::DefaultAllocator())[0];
	const auto size = message->GetPosition();
	auto types = chunk->GetTypes();
	for (idx_t length = 0; length < size; length += length < 100 ? 1 : 997) {
		INFO(length);
		DataChunk decoded;
		RequireError([&]() { ChunkCodec::DecodeRows(message->GetData(), length, types, decoded); }, "MALFORMED_ROWS");
	}
	auto longer = string(const_char_ptr_cast(message->GetData()), size) + "x";
	const auto require_error = [&](const string &bytes, const string &expected) {
		DataChunk decoded;
		RequireError([&]() { ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), types, decoded); },
		             expected);
	};
	require_error(longer, "MALFORMED_ROWS");
	longer.pop_back();
	// The sender has another number of columns in mind.
	types.push_back(LogicalType::INTEGER);
	require_error(longer, "too few columns");
	types.resize(1);
	require_error(longer, "too many columns");
}

TEST_CASE("Spooled rows are read back, or an error says that the file is damaged", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	TestDirectory directory;
	const auto path = Spool::FilePath(fs, Spool::QueryDirectory(fs, directory.Path(), "query"), 1, 2, 3);
	REQUIRE(path == directory.Path("query/exchange_1_from_2_to_3"));
	fs.CreateDirectory(directory.Path("query"));

	const auto chunk = Chunk(connection, MIXED_ROWS);
	const auto types = chunk->GetTypes();
	auto &allocator = Allocator::DefaultAllocator();
	const auto message = ChunkCodec::Encode(0, *chunk, true, allocator)[0];
	// Two blocks: one is written when it is large enough, the other one at the end.
	const idx_t first_block = (1024 * 1024) / message->GetPosition() + 1;
	const idx_t message_count = first_block + 1;
	{
		SpoolWriter writer(fs, allocator, path);
		REQUIRE_FALSE(fs.FileExists(path));
		for (idx_t i = 0; i < message_count; i++) {
			writer.Append(*message);
		}
		writer.Finish();
	}
	const auto read = [&](const vector<string> &paths) {
		SpoolInput input(fs, allocator, paths);
		SpoolInput::Position position;
		idx_t chunks = 0;
		while (true) {
			DataChunk rows;
			if (!input.Read(position, types, rows)) {
				return chunks;
			}
			REQUIRE(Dump(rows) == Dump(*chunk));
			chunks++;
		}
	};
	REQUIRE(read({path}) == message_count);
	REQUIRE(read({path, path, path}) == 3 * message_count);
	REQUIRE(read({}) == 0);

	// Threads share the files, and every row goes to one of them. DuckDB needs to know the order of the rows.
	SpoolInput shared(fs, allocator, {path, path});
	std::mutex lock;
	std::set<idx_t> blocks;
	vector<std::future<idx_t>> threads;
	for (idx_t thread = 0; thread < 4; thread++) {
		threads.push_back(std::async(std::launch::async, [&]() {
			SpoolInput::Position position;
			DataChunk rows;
			idx_t chunks = 0;
			std::set<idx_t> own_blocks;
			while (shared.Read(position, types, rows)) {
				rows.Destroy();
				chunks++;
				own_blocks.insert(position.sequence);
			}
			std::lock_guard<std::mutex> guard(lock);
			for (const auto block : own_blocks) {
				blocks.insert(block);
			}
			return chunks;
		}));
	}
	idx_t total = 0;
	for (auto &thread : threads) {
		total += thread.get();
	}
	REQUIRE(total == 2 * message_count);
	REQUIRE(blocks == std::set<idx_t> {0, 1, 2, 3});

	std::ifstream file(path, std::ios::binary);
	const string bytes((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
	const auto damaged = directory.Path("damaged");
	const auto check = [&](const string &content) {
		std::ofstream(damaged, std::ios::binary) << content;
		RequireError([&]() { read({damaged}); }, "SPOOL_FILE_DAMAGED");
	};
	constexpr idx_t BLOCK_HEADER_BYTES = 16;
	const auto block_bytes = BLOCK_HEADER_BYTES + first_block * (sizeof(uint64_t) + message->GetPosition());
	check("");
	check(bytes.substr(0, BLOCK_HEADER_BYTES - 1));
	check(bytes.substr(0, block_bytes / 2));
	check(bytes.substr(0, block_bytes));
	check(bytes.substr(0, bytes.size() - 1));
	// One of the two blocks is missing.
	check(bytes.substr(block_bytes));
	auto changed = bytes;
	changed[100] = static_cast<char>(changed[100] ^ 1);
	check(changed);

	// Trailing bytes after the end-of-file footer are rejected.
	check(bytes + "x");

	// A block with a valid checksum whose inner message header is truncated or exceeds the block size is rejected.
	const auto make_block_file = [&](const string &body) {
		string content(BLOCK_HEADER_BYTES, '\0');
		Store<uint64_t>(body.size(), data_ptr_cast(&content[0]));
		Store<uint64_t>(Checksum(const_data_ptr_cast(body.data()), body.size()), data_ptr_cast(&content[8]));
		content += body;
		string footer(BLOCK_HEADER_BYTES, '\0');
		Store<uint64_t>(0, data_ptr_cast(&footer[0]));
		Store<uint64_t>(1, data_ptr_cast(&footer[8]));
		return content + footer;
	};
	check(make_block_file("1234"));
	string oversized(sizeof(uint64_t) + 4, '\0');
	Store<uint64_t>(1000, data_ptr_cast(&oversized[0]));
	check(make_block_file(oversized));
}

TEST_CASE("ChunkCodec accounts decoded and split chunks to the given allocator (DSK-EXCHANGE-004)", "[exchange]") {
	struct TrackingData : public PrivateAllocatorData {
		idx_t allocations = 0;
	};
	DuckDB db(nullptr);
	Connection connection(db);
	const auto chunk = Chunk(connection, "SELECT i, 'payload_' || i FROM range(200) t(i)");
	const auto types = chunk->GetTypes();
	auto data = make_uniq<TrackingData>();
	auto *tracking_data = data.get();
	Allocator tracking(
	    [](PrivateAllocatorData *priv, idx_t size) -> data_ptr_t {
		    static_cast<TrackingData *>(priv)->allocations++;
		    return Allocator::DefaultAllocate(priv, size);
	    },
	    Allocator::DefaultFree,
	    [](PrivateAllocatorData *priv, data_ptr_t pointer, idx_t old_size, idx_t size) -> data_ptr_t {
		    static_cast<TrackingData *>(priv)->allocations++;
		    return Allocator::DefaultReallocate(priv, pointer, old_size, size);
	    },
	    std::move(data));

	// Split encoding uses the caller's allocator for CopyRows halves.
	const auto split = ChunkCodec::Encode(3, *chunk, false, tracking, /*max_message_bytes=*/512);
	REQUIRE(split.size() > 1);
	REQUIRE(tracking_data->allocations > 0);

	// Decoding uses the caller's allocator instead of bypassing memory accounting.
	const auto encoded = ChunkCodec::Encode(3, *chunk, false, Allocator::DefaultAllocator());
	const auto before_decode = tracking_data->allocations;
	DataChunk decoded;
	ChunkCodec::DecodeRows(encoded[0]->GetData(), encoded[0]->GetPosition(), types, decoded, tracking);
	REQUIRE(tracking_data->allocations > before_decode);
	REQUIRE(Dump(decoded) == Dump(*chunk));

	// The loadable extension does not recognize an OutOfMemoryException of DuckDB by its class, only by its type.
	Allocator oom([](PrivateAllocatorData *,
	                 idx_t) -> data_ptr_t { throw Exception(ExceptionType::OUT_OF_MEMORY, "limit reached"); },
	              [](PrivateAllocatorData *, data_ptr_t, idx_t) {}, Allocator::DefaultReallocate, nullptr);
	DataChunk failed;
	try {
		ChunkCodec::DecodeRows(encoded[0]->GetData(), encoded[0]->GetPosition(), types, failed, oom);
		FAIL("there was no memory");
	} catch (const std::exception &ex) {
		REQUIRE(ErrorData(ex).Message() == "Out of Memory Error: limit reached");
	}
}

TEST_CASE("Rows wait for each other, but neither the first nor large ones (DSK-EXCHANGE-001)", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &allocator = Allocator::DefaultAllocator();
	vector<idx_t> batches;
	string rows;
	const RowBatch::send_t send = [&](unique_ptr<DataChunk> &batch) {
		batches.push_back(batch->size());
		rows += Dump(*batch);
		batch->Reset();
	};
	const auto &all = *FlatVector::IncrementalSelectionVector();

	SECTION("small rows") {
		const auto chunk = Chunk(connection, "SELECT i::INTEGER FROM range(100) t(i)");
		const auto types = chunk->GetTypes();
		RowBatch batch(allocator, types);
		string expected;
		for (idx_t i = 0; i < 100; i++) {
			batch.Append(*chunk, all, chunk->size(), send);
			expected += Dump(*chunk);
		}
		batch.Flush(send);
		REQUIRE(rows == expected);
		REQUIRE(batches[0] == 100);
		REQUIRE(batches[1] == 100);
		REQUIRE(batches[2] == 200);
		REQUIRE(batches.size() <= 12);
	}
	SECTION("selected rows") {
		const auto chunk = Chunk(connection, "SELECT i, 'row ' || i FROM range(1000) t(i)");
		const auto types = chunk->GetTypes();
		RowBatch batch(allocator, types);
		SelectionVector odd(500);
		string expected;
		for (idx_t i = 0; i < 500; i++) {
			odd.set_index(i, 2 * i + 1);
			expected +=
			    chunk->GetValue(0, 2 * i + 1).ToString() + "|" + chunk->GetValue(1, 2 * i + 1).ToString() + "|\n";
		}
		batch.Append(*chunk, odd, 500, send);
		batch.Flush(send);
		REQUIRE(rows == expected);
	}
	SECTION("large rows") {
		const auto chunk = Chunk(connection, "SELECT repeat('x', 100000) || i FROM range(2048) t(i)");
		const auto types = chunk->GetTypes();
		RowBatch batch(allocator, types);
		batch.Append(*chunk, all, chunk->size(), send);
		batch.Append(*chunk, all, chunk->size(), send);
		REQUIRE(batches == vector<idx_t>(16, 256));
	}
	SECTION("rows with many columns") {
		// Every thread has a batch for every consumer.
		constexpr idx_t MAX_BATCH_BYTES = 512ULL * 1024ULL;
		string columns = "i";
		for (idx_t column = 1; column < 200; column++) {
			columns += ", i + " + std::to_string(column);
		}
		const auto chunk = Chunk(connection, "SELECT " + columns + " FROM range(2048) t(i)");
		const auto types = chunk->GetTypes();
		RowBatch batch(allocator, types);
		idx_t largest = 0;
		const RowBatch::send_t measure = [&](unique_ptr<DataChunk> &sent) {
			largest = MaxValue(largest, sent->GetAllocationSize());
			send(sent);
		};
		batch.Append(*chunk, all, chunk->size(), measure);
		batch.Flush(measure);
		REQUIRE(rows == Dump(*chunk));
		REQUIRE(largest <= MAX_BATCH_BYTES);
	}
	SECTION("no rows") {
		const auto chunk = Chunk(connection, "SELECT 1");
		const auto types = chunk->GetTypes();
		RowBatch batch(allocator, types);
		batch.Flush(send);
		batch.Append(*chunk, all, 0, send);
		batch.Flush(send);
		REQUIRE(batches.empty());
	}
}

TEST_CASE("Participants only accept messages about their exchanges", "[exchange]") {
	DuckDB db(nullptr);
	// The rows of exchange 0 go from the Workers 0 and 1 to Worker 1, those of exchange 1 to the Coordinator.
	vector<Exchange> plan(2);
	plan[0].producers = {0, 1};
	plan[0].consumers = {1};
	plan[1].id = 1;
	plan[1].producers = {1};
	plan[1].consumers = {2};
	const auto message = [](uint32_t exchange, optional_idx credit = optional_idx()) {
		MemoryStream stream;
		stream.Write(exchange);
		if (credit.IsValid()) {
			stream.Write<uint64_t>(credit.GetIndex());
		}
		auto result = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
		memcpy(result.get(), stream.GetData(), stream.GetPosition());
		return result;
	};

	QueryExchanges worker(*db.instance, 1, 3, plan, 1, "");
	REQUIRE(worker.ExchangesRowsWith(0));
	REQUIRE(worker.ExchangesRowsWith(2));
	QueryExchanges other(*db.instance, 0, 3, plan, 1, "");
	REQUIRE_FALSE(other.ExchangesRowsWith(2));
	REQUIRE(other.GetOutput(0)->ConsumerCount() == 1);
	RequireError([&]() { other.OpenInput(0); }, "UNEXPECTED_MESSAGE");
	RequireError([&]() { other.GetOutput(1); }, "UNEXPECTED_MESSAGE");

	worker.HandleMessage(0, MessageType::EXCHANGE_ROWS, message(0));
	worker.HandleMessage(0, MessageType::EXCHANGE_END, message(0));
	worker.HandleMessage(2, MessageType::EXCHANGE_CREDIT, message(1, 5));
	worker.HandleMessage(2, MessageType::EXCHANGE_CLOSE, message(1));
	REQUIRE(worker.GetOutput(1)->IsClosed());

	const auto refuse = [&](idx_t sender, MessageType type, AllocatedData payload) {
		RequireError([&]() { worker.HandleMessage(sender, type, std::move(payload)); }, "UNEXPECTED_MESSAGE");
	};
	refuse(2, MessageType::EXCHANGE_ROWS, message(0));
	refuse(0, MessageType::EXCHANGE_ROWS, message(1));
	refuse(0, MessageType::EXCHANGE_CREDIT, message(1, 5));
	refuse(0, MessageType::EXCHANGE_END, message(2));
	refuse(2, MessageType::EXCHANGE_CREDIT, message(1));
	refuse(2, MessageType::START_QUERY, message(1));
	RequireError([&]() { worker.HandleMessage(0, MessageType::EXCHANGE_END, AllocatedData()); }, "MALFORMED_ROWS");

	for (idx_t change = 0; change < 4; change++) {
		auto invalid = plan;
		if (change == 0) {
			invalid[1].id = 5;
		} else if (change == 1) {
			invalid[1].producers.clear();
		} else if (change == 2) {
			invalid[1].producers = {3};
		} else {
			invalid[1].consumers = {3};
		}
		RequireError([&]() { QueryExchanges exchanges(*db.instance, 1, 3, invalid, 1, ""); }, "UNEXPECTED_MESSAGE");
	}
}
