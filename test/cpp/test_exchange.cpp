#include "test_cluster.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein_extension.hpp"

#include <fstream>
#include <future>
#include <numeric>
#include <random>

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

vector<ExchangeInput::Producer> MakeProducers(vector<ProducerLog> &log) {
	vector<ExchangeInput::Producer> producers;
	for (auto &entry : log) {
		producers.push_back({[&entry](idx_t bytes) { entry.credit += bytes; },
		                     [&entry]() {
			                     entry.closed = true;
		                     }});
	}
	return producers;
}

// The rows are told apart by their size.
ExchangeRows RowsOf(idx_t bytes, idx_t count = 1) {
	ExchangeRows rows;
	rows.count = count;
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
	UnorderedExchangeInput input(MakeProducers(log), WINDOW_BYTES);
	WaitingTask consumer;
	ExchangeReader reader;
	ExchangeRows rows;

	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::BLOCKED);
	REQUIRE_FALSE(consumer.Woken());
	input.Push(1, RowsOf(1));
	REQUIRE(consumer.Woken());
	input.Push(1, RowsOf(2));
	input.Push(0, RowsOf(3));

	// The producers take turns.
	for (const idx_t expected : {3, 1, 2}) {
		REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.bytes == expected);
	}

	input.Finish(0);
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Finish(1);
	REQUIRE(consumer.Woken());
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::FINISHED);
	REQUIRE(reader.finished);
}

TEST_CASE("A thread reads the rows of a row group before it begins another batch (DSK-EXCHANGE-005)", "[exchange]") {
	vector<ProducerLog> log(1);
	UnorderedExchangeInput input(MakeProducers(log), WINDOW_BYTES);
	WaitingTask consumer;
	vector<ExchangeReader> readers(2);
	ExchangeRows rows;
	const auto read = [&](idx_t reader, idx_t count) {
		input.Push(0, RowsOf(1, count));
		REQUIRE(input.Pop(readers[reader], rows, consumer.state) == ExchangePopResult::ROWS);
		return readers[reader].batch_index;
	};
	REQUIRE(read(0, DEFAULT_ROW_GROUP_SIZE - 10) == 0);
	REQUIRE(read(1, 10) == 1);
	REQUIRE(read(0, 10) == 0);
	REQUIRE(read(0, 10) == 2);
	REQUIRE(read(1, 10) == 1);
}

TEST_CASE("Every message wakes one consumer (DSK-EXCHANGE-001)", "[exchange]") {
	vector<ProducerLog> log(2);
	UnorderedExchangeInput input(MakeProducers(log), WINDOW_BYTES);
	vector<WaitingTask> consumers(3);
	ExchangeReader reader;
	ExchangeRows rows;
	for (auto &consumer : consumers) {
		REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::BLOCKED);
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
		input.Close(reader);
	}
	REQUIRE(count_woken() == 3);
}

TEST_CASE("One thread reads the producers of an ordered exchange one after the other (DSK-EXCHANGE-005)",
          "[exchange]") {
	vector<ProducerLog> log(3);
	OrderedExchangeInput input(MakeProducers(log), WINDOW_BYTES, /*threads=*/1);
	WaitingTask consumer;
	ExchangeReader reader;
	ExchangeRows rows;
	input.Push(1, RowsOf(10));
	input.Push(2, RowsOf(20));
	input.Finish(2);
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Push(0, RowsOf(1));
	REQUIRE(consumer.Woken());
	input.Push(0, RowsOf(2));
	input.Finish(0);
	input.Finish(1);
	for (const idx_t expected : {1, 2, 10, 20}) {
		REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.bytes == expected);
	}
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::FINISHED);
}

TEST_CASE("Several threads read an ordered exchange at once (DSK-EXCHANGE-005, DSK-EXCHANGE-014)", "[exchange]") {
	const auto producer_count = GENERATE(as<idx_t>(), 1, 2, 3, 6);
	const auto threads = GENERATE(as<idx_t>(), 1, 2, 5, 16);
	// Then a sink of DuckDB only takes the rows with the smallest batch index of all threads.
	const auto short_of_memory = GENERATE(false, true);
	const auto seed = GENERATE(range(0, 20));
	CAPTURE(producer_count, threads, short_of_memory, seed);
	std::mt19937 random(static_cast<uint32_t>(seed));

	struct Sender {
		idx_t first_message = 0;
		idx_t messages = 0;
		idx_t sent = 0;
		idx_t sent_bytes = 0;
		bool finished = false;
	};
	struct Thread {
		ExchangeReader reader;
		unique_ptr<WaitingTask> waiting;
		bool in_sink = false;
	};
	vector<ProducerLog> log(producer_count);
	OrderedExchangeInput input(MakeProducers(log), WINDOW_BYTES, threads);
	vector<Sender> senders(producer_count);
	idx_t message_count = 0;
	for (auto &sender : senders) {
		sender.first_message = message_count;
		sender.messages = random() % 40;
		message_count += sender.messages;
	}
	vector<Thread> readers(MinValue(threads, input.MaxReaders()));
	// By batch index: the thread that has read it, and the messages
	map<idx_t, pair<idx_t, vector<idx_t>>> batches;

	const auto send = [&](idx_t producer) {
		auto &sender = senders[producer];
		if (sender.sent == sender.messages) {
			sender.finished = true;
			input.Finish(producer);
			return;
		}
		auto rows = RowsOf(1 + random() % (random() % 10 == 0 ? 2 * WINDOW_BYTES : 20), 1 + random() % 40000);
		rows.message = Allocator::DefaultAllocator().Allocate(sizeof(idx_t));
		Store<idx_t>(sender.first_message + sender.sent++, rows.message.get());
		sender.sent_bytes += rows.bytes;
		input.Push(producer, std::move(rows));
	};
	const auto read = [&](idx_t thread) {
		auto &state = readers[thread];
		const auto previous_index = state.reader.batch_index;
		state.waiting = make_uniq<WaitingTask>();
		ExchangeRows rows;
		if (input.Pop(state.reader, rows, state.waiting->state) != ExchangePopResult::ROWS) {
			return;
		}
		state.waiting.reset();
		state.in_sink = short_of_memory;
		REQUIRE(state.reader.batch_index >= previous_index);
		auto &batch = batches.emplace(state.reader.batch_index, make_pair(thread, vector<idx_t>())).first->second;
		REQUIRE(batch.first == thread);
		batch.second.push_back(Load<idx_t>(rows.message.get()));
	};
	while (true) {
		vector<std::function<void()>> steps;
		for (idx_t producer = 0; producer < producer_count; producer++) {
			const auto &sender = senders[producer];
			if (!sender.finished && sender.sent_bytes - log[producer].credit < WINDOW_BYTES) {
				steps.emplace_back([&send, producer]() { send(producer); });
			}
		}
		auto smallest_index = NumericLimits<idx_t>::Maximum();
		for (const auto &state : readers) {
			if (!state.reader.finished) {
				smallest_index = MinValue(smallest_index, state.reader.batch_index);
			}
		}
		for (idx_t thread = 0; thread < readers.size(); thread++) {
			auto &state = readers[thread];
			if (state.reader.finished) {
				continue;
			}
			if (state.in_sink) {
				if (state.reader.batch_index == smallest_index) {
					steps.emplace_back([&state]() { state.in_sink = false; });
				}
			} else if (!state.waiting || state.waiting->Woken()) {
				steps.emplace_back([&read, thread]() { read(thread); });
			}
		}
		if (steps.empty()) {
			break;
		}
		steps[random() % steps.size()]();
	}

	for (const auto &state : readers) {
		REQUIRE(state.reader.finished);
	}
	vector<idx_t> messages;
	for (const auto &batch : batches) {
		messages.insert(messages.end(), batch.second.second.begin(), batch.second.second.end());
	}
	vector<idx_t> expected(message_count);
	std::iota(expected.begin(), expected.end(), 0);
	REQUIRE(messages == expected);
}

TEST_CASE("The threads of an ordered exchange are divided among its producers (DSK-EXCHANGE-014)", "[exchange]") {
	vector<ProducerLog> log(3);
	OrderedExchangeInput input(MakeProducers(log), WINDOW_BYTES, /*threads=*/6);
	REQUIRE(input.MaxReaders() == 6);
	vector<WaitingTask> tasks(6);
	vector<ExchangeReader> readers(6);
	ExchangeRows rows;
	for (idx_t i = 0; i < readers.size(); i++) {
		REQUIRE(input.Pop(readers[i], rows, tasks[i].state) == ExchangePopResult::BLOCKED);
		REQUIRE(readers[i].producer.GetIndex() == i % 3);
	}
	// The first message wakes one of the threads of its producer, and the second one goes to the same thread.
	input.Push(1, RowsOf(1));
	REQUIRE(tasks[4].Woken());
	input.Push(1, RowsOf(2));
	REQUIRE_FALSE(tasks[1].Woken());
	WaitingTask task;
	for (const idx_t expected : {1, 2}) {
		REQUIRE(input.Pop(readers[4], rows, task.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.bytes == expected);
	}
	// If it keeps up with the producer, it also gets the next batch.
	REQUIRE(input.Pop(readers[4], rows, task.state) == ExchangePopResult::BLOCKED);
	input.Push(1, RowsOf(3, DEFAULT_ROW_GROUP_SIZE));
	REQUIRE(task.Woken());
	REQUIRE_FALSE(tasks[1].Woken());
	const auto previous_index = readers[4].batch_index;
	REQUIRE(input.Pop(readers[4], rows, task.state) == ExchangePopResult::ROWS);
	REQUIRE(readers[4].batch_index == previous_index + 1);
	// If not, another thread begins with it.
	input.Push(1, RowsOf(4));
	REQUIRE(tasks[1].Woken());
	// More threads than the producers can keep busy are not used.
	REQUIRE(OrderedExchangeInput(MakeProducers(log), WINDOW_BYTES, /*threads=*/100).MaxReaders() == 12);
}

TEST_CASE("An exchange input returns credit when half of the window is used", "[exchange]") {
	vector<ProducerLog> log(2);
	OrderedExchangeInput input(MakeProducers(log), WINDOW_BYTES, /*threads=*/1);
	WaitingTask consumer;
	ExchangeReader reader;
	ExchangeRows rows;
	for (idx_t i = 0; i < 3; i++) {
		input.Push(0, RowsOf(30));
	}
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(log[0].credit == 0);
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(log[0].credit == 60);
	// Nobody waits for the credit of a producer that has finished.
	input.Push(0, RowsOf(100));
	input.Finish(0);
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::ROWS);
	REQUIRE(log[0].credit == 60);
	REQUIRE(log[1].credit == 0);
}

TEST_CASE("Closing an exchange input stops its producers", "[exchange]") {
	vector<ProducerLog> log(2);
	UnorderedExchangeInput input(MakeProducers(log), WINDOW_BYTES);
	WaitingTask consumer;
	ExchangeReader reader;
	ExchangeRows rows;
	input.Finish(0);
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::BLOCKED);
	input.Close(reader);
	REQUIRE(consumer.Woken());
	REQUIRE_FALSE(log[0].closed);
	REQUIRE(log[1].closed);
	input.Push(1, RowsOf(1));
	REQUIRE(input.Pop(reader, rows, consumer.state) == ExchangePopResult::FINISHED);
}

TEST_CASE("A thread that ends early only gives up the rows behind its own (DSK-EXCHANGE-014)", "[exchange]") {
	vector<ProducerLog> log(3);
	OrderedExchangeInput input(MakeProducers(log), WINDOW_BYTES, /*threads=*/6);
	WaitingTask consumer;
	vector<ExchangeReader> readers(4);
	ExchangeRows rows;
	const auto pop = [&](idx_t reader) {
		return input.Pop(readers[reader], rows, consumer.state);
	};
	// The threads 0 and 3 have a batch of the first producer each, and thread 1 has one of the second.
	for (idx_t i = 0; i < 3; i++) {
		input.Push(0, RowsOf(1, DEFAULT_ROW_GROUP_SIZE - 1));
		input.Push(0, RowsOf(2));
	}
	input.Push(1, RowsOf(3));
	for (const idx_t reader : {0, 1}) {
		REQUIRE(pop(reader) == ExchangePopResult::ROWS);
	}
	REQUIRE(pop(2) == ExchangePopResult::BLOCKED);
	REQUIRE(pop(3) == ExchangePopResult::ROWS);

	SECTION("A thread that has read nothing knows nothing") {
		ExchangeReader reader;
		input.Close(reader);
		REQUIRE_FALSE((log[0].closed || log[1].closed || log[2].closed));
	}
	SECTION("Those of the producers in front are still needed") {
		input.Close(readers[1]);
		REQUIRE_FALSE(log[0].closed);
		REQUIRE((log[1].closed && log[2].closed));
		REQUIRE(consumer.Woken());
		REQUIRE(pop(2) == ExchangePopResult::FINISHED);
		// a batch and a half
		for (idx_t i = 0; i < 3; i++) {
			REQUIRE(pop(0) == ExchangePopResult::ROWS);
		}
		input.Push(0, RowsOf(4));
		input.Finish(0);
		REQUIRE(pop(0) == ExchangePopResult::ROWS);
		REQUIRE(rows.bytes == 4);
		REQUIRE(pop(0) == ExchangePopResult::FINISHED);
	}
	SECTION("Those of the batches in front are still needed") {
		input.Close(readers[3]);
		REQUIRE((log[0].closed && log[1].closed && log[2].closed));
		REQUIRE(pop(0) == ExchangePopResult::ROWS);
		REQUIRE(rows.bytes == 2);
		REQUIRE(pop(0) == ExchangePopResult::FINISHED);
	}
	SECTION("Nothing is given up at the end of the rows") {
		for (idx_t producer = 0; producer < 3; producer++) {
			input.Finish(producer);
		}
		REQUIRE(pop(2) == ExchangePopResult::FINISHED);
		input.Close(readers[2]);
		for (idx_t i = 0; i < 4; i++) {
			REQUIRE(pop(i < 1 ? 3 : 0) == ExchangePopResult::ROWS);
		}
	}
}

TEST_CASE("The consumers of an exchange get its first error", "[exchange]") {
	const bool ordered = GENERATE(false, true);
	vector<ProducerLog> log(1);
	unique_ptr<ExchangeInput> input;
	if (ordered) {
		input = make_uniq<OrderedExchangeInput>(MakeProducers(log), WINDOW_BYTES, /*threads=*/1);
	} else {
		input = make_uniq<UnorderedExchangeInput>(MakeProducers(log), WINDOW_BYTES);
	}
	WaitingTask consumer;
	ExchangeReader reader;
	ExchangeRows rows;
	REQUIRE(input->Pop(reader, rows, consumer.state) == ExchangePopResult::BLOCKED);
	input->Fail(ErrorData(InvalidInputException("first")));
	REQUIRE(consumer.Woken());
	input->Fail(ErrorData(InvalidInputException("second")));
	input->Push(0, RowsOf(1));
	RequireError([&]() { input->Pop(reader, rows, consumer.state); }, "first");
	input->Close(reader);
	REQUIRE_FALSE(log[0].closed);
	RequireError([&]() { input->Pop(reader, rows, consumer.state); }, "first");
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
		inputs.push_back(make_shared_ptr<UnorderedExchangeInput>(std::move(producers), chunk_bytes));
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
		ExchangeReader reader;
		ExchangeRows rows;
		REQUIRE(input->Pop(reader, rows, producer.state) == ExchangePopResult::ROWS);
		REQUIRE(rows.chunk->size() == 100);
		REQUIRE(input->Pop(reader, rows, producer.state) == ExchangePopResult::FINISHED);
	}
}

TEST_CASE("A cancelled output does not look complete to its consumers", "[exchange]") {
	vector<ExchangeInput::Producer> producers(1);
	const auto input = make_shared_ptr<UnorderedExchangeInput>(std::move(producers), WINDOW_BYTES);
	vector<ExchangeOutput::Consumer> consumers(1);
	consumers[0].input = input;
	ExchangeOutput output(0, std::move(consumers), /*window_bytes=*/0, Allocator::DefaultAllocator());
	WaitingTask producer;
	REQUIRE_FALSE(output.CanSend(producer.state));
	output.Cancel();
	REQUIRE(producer.Woken());
	REQUIRE(output.IsClosed());
	output.Finish();
	ExchangeReader reader;
	ExchangeRows rows;
	REQUIRE(input->Pop(reader, rows, producer.state) == ExchangePopResult::BLOCKED);
}

TEST_CASE("Rows of all types survive the way through an exchange (DSK-EXCHANGE-001)", "[exchange]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &allocator = Allocator::DefaultAllocator();
	for (const string sql : {ALL_TYPES, MIXED_ROWS}) {
		auto chunk = Chunk(connection, sql);
		REQUIRE(chunk != nullptr);
		for (const bool compressed : {false, true}) {
			const auto messages = ChunkCodec::Encode(7, *chunk, compressed, allocator);
			REQUIRE(messages.size() == 1);
			REQUIRE(ChunkCodec::DecodeExchange(messages[0]->GetData(), messages[0]->GetPosition()) == 7);
			REQUIRE(ChunkCodec::DecodeRowCount(messages[0]->GetData(), messages[0]->GetPosition()) == chunk->size());
			DataChunk decoded;
			ChunkCodec::DecodeRows(messages[0]->GetData(), messages[0]->GetPosition(), chunk->GetTypes(), decoded);
			REQUIRE(Dump(decoded) == Dump(*chunk));
		}
	}
	// A zero-row wire frame must be rejected to prevent silent EOF truncation in ExchangeSource.
	DataChunk empty_chunk;
	empty_chunk.Initialize(allocator, {LogicalType::INTEGER});
	for (const bool compressed : {false, true}) {
		const auto messages = ChunkCodec::Encode(7, empty_chunk, compressed, allocator);
		REQUIRE(messages.size() == 1);
		REQUIRE(ChunkCodec::DecodeRowCount(messages[0]->GetData(), messages[0]->GetPosition()) == 0);
		DataChunk decoded;
		RequireError(
		    [&]() {
			    ChunkCodec::DecodeRows(messages[0]->GetData(), messages[0]->GetPosition(), empty_chunk.GetTypes(),
			                           decoded);
		    },
		    "MALFORMED_ROWS");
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
	auto more_rows = longer;
	Store<uint32_t>(STANDARD_VECTOR_SIZE + 1, data_ptr_cast(&more_rows[sizeof(uint32_t)]));
	require_error(more_rows, "too many rows");
	// The sender has another number of columns in mind.
	types.push_back(LogicalType::INTEGER);
	require_error(longer, "too few columns");
	types.resize(1);
	require_error(longer, "too many columns");
}

TEST_CASE("Several threads read the files of an exchange at once (DSK-EXCHANGE-005)", "[exchange]") {
	DuckDB db(nullptr);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto &allocator = Allocator::DefaultAllocator();
	TestDirectory directory;
	const vector<LogicalType> types {LogicalType::UBIGINT, LogicalType::VARCHAR};
	// Every block has one row: its number among all of them.
	vector<string> paths;
	const vector<idx_t> blocks {3, 0, 5, 1};
	idx_t row_count = 0;
	for (const auto count : blocks) {
		paths.push_back(directory.Path(std::to_string(paths.size())));
		SpoolWriter writer(fs, allocator, paths.back());
		for (idx_t i = 0; i < count; i++) {
			DataChunk chunk;
			chunk.Initialize(allocator, types);
			chunk.data[0].Append(Value::UBIGINT(row_count++));
			chunk.data[1].Append(Value(string(1024 * 1024, 'x')));
			chunk.SetChildCardinality(1);
			writer.Append(*ChunkCodec::Encode(0, chunk, false, allocator)[0]);
		}
		writer.Finish();
	}
	SpoolInput input(fs, allocator, paths);

	SECTION("each its own as long as there are enough") {
		vector<SpoolInput::Position> threads(3);
		const auto read = [&](idx_t thread) {
			DataChunk rows;
			REQUIRE(input.Read(threads[thread], types, rows));
			return rows.GetValue(0, 0).GetValue<idx_t>();
		};
		REQUIRE(read(0) == 0);
		// The second file is empty.
		REQUIRE(read(1) == 3);
		REQUIRE(read(2) == 8);
		REQUIRE(read(0) == 1);
		REQUIRE(read(1) == 4);
	}
	SECTION("in the order of the files") {
		std::mt19937 random(0);
		vector<SpoolInput::Position> threads(GENERATE(as<idx_t>(), 1, 2, 3, 7));
		map<idx_t, idx_t> rows_by_index;
		while (!threads.empty()) {
			const auto thread = random() % threads.size();
			auto &position = threads[thread];
			const auto previous_index = position.batch_index;
			DataChunk rows;
			if (!input.Read(position, types, rows)) {
				threads.erase_at(thread);
				continue;
			}
			REQUIRE(position.batch_index >= previous_index);
			REQUIRE(rows_by_index.emplace(position.batch_index, rows.GetValue(0, 0).GetValue<idx_t>()).second);
		}
		REQUIRE(rows_by_index.size() == row_count);
		idx_t expected = 0;
		for (const auto &row : rows_by_index) {
			REQUIRE(row.second == expected++);
		}
	}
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

	// Threads share the files, and every row goes to one of them.
	SpoolInput shared(fs, allocator, {path, path});
	vector<std::future<idx_t>> threads;
	for (idx_t thread = 0; thread < 4; thread++) {
		threads.push_back(std::async(std::launch::async, [&]() {
			SpoolInput::Position position;
			DataChunk rows;
			idx_t chunks = 0;
			while (shared.Read(position, types, rows)) {
				rows.Destroy();
				chunks++;
			}
			return chunks;
		}));
	}
	idx_t total = 0;
	for (auto &thread : threads) {
		total += thread.get();
	}
	REQUIRE(total == 2 * message_count);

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
		idx_t max_batch_bytes = 0;
		const RowBatch::send_t measure = [&](unique_ptr<DataChunk> &sent) {
			max_batch_bytes = MaxValue(max_batch_bytes, sent->GetAllocationSize());
			send(sent);
		};
		batch.Append(*chunk, all, chunk->size(), measure);
		batch.Append(*chunk, all, chunk->size(), measure);
		batch.Flush(measure);
		idx_t total_rows = 0;
		for (const auto n : batches) {
			total_rows += n;
			REQUIRE(n <= 16);
		}
		REQUIRE(total_rows == 4096);
		REQUIRE(max_batch_bytes <= 2 * RowBatch::MAX_BYTES);
	}
	SECTION("wide rows") {
		// Every thread has a batch for every consumer.
		constexpr idx_t MAX_BATCH_BYTES = 512ULL * 1024ULL;
		string columns = "i";
		SECTION("with many columns") {
			for (idx_t column = 1; column < 200; column++) {
				columns += ", i + " + std::to_string(column);
			}
		}
		SECTION("with an array") {
			columns = "i, array_value(" + StringUtil::Repeat("i::FLOAT, ", 511) + "0::FLOAT)";
		}
		SECTION("with an array of structs") {
			columns = "i, array_value(" + StringUtil::Repeat("{'a': i, 'b': [i], 'c': 'c'}, ", 60) + "NULL)";
		}
		SECTION("with a list of wide arrays") {
			columns = "i, [array_value(" + StringUtil::Repeat("i::FLOAT, ", 511) + "0::FLOAT)]";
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
	SECTION("large list batch releases oversized buffer so later rows still batch") {
		const auto big = Chunk(connection, "SELECT range(200000)::BIGINT[] AS l");
		const auto small = Chunk(connection, "SELECT [1::BIGINT] AS l");
		const auto types = big->GetTypes();
		RowBatch batch(allocator, types);
		batch.Append(*big, all, big->size(), send);
		for (idx_t i = 0; i < 1000; i++) {
			batch.Append(*small, all, small->size(), send);
		}
		batch.Flush(send);
		REQUIRE(batches.size() < 20);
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
	SECTION("deeply nested arrays saturate row byte estimate without overflowing") {
		const auto arr1 = LogicalType::ARRAY(LogicalType::BOOLEAN, 65535);
		const auto arr2 = LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BOOLEAN, 65536), 65535);
		const auto arr3 =
		    LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BOOLEAN, 65536), 65536), 65535);
		const auto arr4 = LogicalType::ARRAY(
		    LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BOOLEAN, 65536), 65536), 65536),
		    65535);
		REQUIRE_NOTHROW(RowBatch(allocator, {arr4, arr3, arr2, arr1}));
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
	const auto to_message = [](const MemoryStream &stream) {
		auto result = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
		memcpy(result.get(), stream.GetData(), stream.GetPosition());
		return result;
	};
	const auto message = [&](uint32_t exchange, optional_idx credit = optional_idx()) {
		MemoryStream stream;
		stream.Write(exchange);
		if (credit.IsValid()) {
			stream.Write<uint64_t>(credit.GetIndex());
		}
		return to_message(stream);
	};
	const auto rows = [&](uint32_t exchange) {
		Connection connection(db);
		const auto chunk = Chunk(connection, "SELECT 42");
		return to_message(*ChunkCodec::Encode(exchange, *chunk, false, Allocator::DefaultAllocator())[0]);
	};

	QueryExchanges worker(*db.instance, 1, 3, plan, 1, "");
	REQUIRE(worker.ExchangesRowsWith(0));
	REQUIRE(worker.ExchangesRowsWith(2));
	QueryExchanges other(*db.instance, 0, 3, plan, 1, "");
	REQUIRE_FALSE(other.ExchangesRowsWith(2));
	REQUIRE(other.GetOutput(0)->ConsumerCount() == 1);
	RequireError([&]() { other.OpenInput(0); }, "UNEXPECTED_MESSAGE");
	RequireError([&]() { other.GetOutput(1); }, "UNEXPECTED_MESSAGE");

	worker.HandleMessage(0, MessageType::EXCHANGE_ROWS, rows(0));
	worker.HandleMessage(0, MessageType::EXCHANGE_END, message(0));
	worker.HandleMessage(2, MessageType::EXCHANGE_CREDIT, message(1, 5));
	worker.HandleMessage(2, MessageType::EXCHANGE_CLOSE, message(1));
	REQUIRE(worker.GetOutput(1)->IsClosed());

	const auto refuse = [&](idx_t sender, MessageType type, AllocatedData payload) {
		RequireError([&]() { worker.HandleMessage(sender, type, std::move(payload)); }, "UNEXPECTED_MESSAGE");
	};
	refuse(2, MessageType::EXCHANGE_ROWS, rows(0));
	refuse(0, MessageType::EXCHANGE_ROWS, rows(1));
	refuse(0, MessageType::EXCHANGE_CREDIT, message(1, 5));
	refuse(0, MessageType::EXCHANGE_END, message(2));
	refuse(2, MessageType::EXCHANGE_CREDIT, message(1));
	refuse(2, MessageType::START_QUERY, message(1));
	RequireError([&]() { worker.HandleMessage(0, MessageType::EXCHANGE_END, AllocatedData()); }, "MALFORMED_ROWS");
	RequireError([&]() { worker.HandleMessage(0, MessageType::EXCHANGE_ROWS, message(0)); }, "MALFORMED_ROWS");

	for (idx_t change = 0; change < 5; change++) {
		auto invalid = plan;
		if (change == 0) {
			invalid[1].id = 5;
		} else if (change == 1) {
			invalid[1].producers.clear();
		} else if (change == 2) {
			invalid[1].consumers.clear();
		} else if (change == 3) {
			invalid[1].producers = {3};
		} else {
			invalid[1].consumers = {3};
		}
		RequireError([&]() { QueryExchanges exchanges(*db.instance, 1, 3, invalid, 1, ""); }, "UNEXPECTED_MESSAGE");
	}
	// SendToAll on an ExchangeOutput with no consumers resets the chunk safely without OOB access.
	ExchangeOutput empty_output(0, {}, 1024, BufferAllocator::Get(*db.instance));
	auto one_row = make_uniq<DataChunk>();
	one_row->Initialize(BufferAllocator::Get(*db.instance), {LogicalType::INTEGER});
	one_row->data[0].Append(Value::INTEGER(1));
	one_row->SetChildCardinality(1);
	empty_output.SendToAll(one_row);
	REQUIRE(one_row->size() == 0);
}

TEST_CASE("SpoolWriter releases its block buffer on Finish", "[exchange]") {
	DuckDB db(nullptr);
	TestDirectory dir;
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto &allocator = BufferAllocator::Get(*db.instance);
	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
	const auto before = buffer_manager.GetUsedMemory();
	MemoryStream msg;
	const string payload(2 * 1024 * 1024, 'a');
	msg.WriteData(const_data_ptr_cast(payload.data()), payload.size());
	SpoolWriter writer(fs, allocator, dir.Path("spool_release.bin"));
	writer.Append(msg);
	REQUIRE(buffer_manager.GetUsedMemory() >= before + 2 * 1024 * 1024);
	writer.Finish();
	REQUIRE(buffer_manager.GetUsedMemory() <= before + 64 * 1024);
}

TEST_CASE("duckskein_exchange_compression setting parses valid modes and rejects invalid values",
          "[exchange][compress]") {
	DuckDB db(nullptr);
	db.LoadStaticExtension<DuckskeinExtension>();
	Connection connection(db);
	REQUIRE(GetText(connection, "SELECT current_setting('duckskein_exchange_compression')") == "auto");
	REQUIRE(QuerySettings::Read(*connection.context).exchange_compression);

	Run(connection, "SET duckskein_exchange_compression = 'none'");
	REQUIRE(GetText(connection, "SELECT current_setting('duckskein_exchange_compression')") == "none");
	REQUIRE_FALSE(QuerySettings::Read(*connection.context).exchange_compression);

	Run(connection, "SET duckskein_exchange_compression = 'AUTO'");
	REQUIRE(GetText(connection, "SELECT current_setting('duckskein_exchange_compression')") == "auto");
	REQUIRE(QuerySettings::Read(*connection.context).exchange_compression);

	Run(connection, "SET duckskein_exchange_compression = 'NONE'");
	REQUIRE(GetText(connection, "SELECT current_setting('duckskein_exchange_compression')") == "none");
	REQUIRE_FALSE(QuerySettings::Read(*connection.context).exchange_compression);

	Run(connection, "RESET duckskein_exchange_compression");
	REQUIRE(GetText(connection, "SELECT current_setting('duckskein_exchange_compression')") == "auto");
	REQUIRE(QuerySettings::Read(*connection.context).exchange_compression);

	for (const string &bad : {"'lz4'", "'zstd'", "'on'", "''", "NULL"}) {
		INFO("setting value: " << bad);
		const auto res = connection.Query("SET duckskein_exchange_compression = " + bad);
		REQUIRE(res->HasError());
		REQUIRE(StringUtil::Contains(res->GetError(), "INVALID_SETTING_VALUE"));
	}
}

TEST_CASE("ChunkCodec adaptive LZ4 preserves vector encodings and rejects malformed frames "
          "(DSK-EXCHANGE-001, DSK-EXCHANGE-004, DSK-EXCHANGE-017)",
          "[exchange][compress]") {
	DuckDB db(nullptr);
	Connection connection(db);
	auto &allocator = Allocator::DefaultAllocator();

	struct AccountingData : public PrivateAllocatorData {
		idx_t allocated_bytes = 0;
		idx_t freed_bytes = 0;
		idx_t live_bytes = 0;
		idx_t peak_bytes = 0;
		idx_t limit_bytes = NumericLimits<idx_t>::Maximum();
	};
	const auto make_tracking = [](AccountingData *&out_ptr, idx_t limit = NumericLimits<idx_t>::Maximum()) {
		auto priv = make_uniq<AccountingData>();
		priv->limit_bytes = limit;
		out_ptr = priv.get();
		return Allocator(
		    [](PrivateAllocatorData *p, idx_t size) -> data_ptr_t {
			    auto *d = static_cast<AccountingData *>(p);
			    if (size > d->limit_bytes || d->live_bytes > d->limit_bytes - size) {
				    throw Exception(ExceptionType::OUT_OF_MEMORY, "lz4 budget exceeded");
			    }
			    d->allocated_bytes += size;
			    d->live_bytes += size;
			    d->peak_bytes = MaxValue(d->peak_bytes, d->live_bytes);
			    return Allocator::DefaultAllocate(p, size);
		    },
		    [](PrivateAllocatorData *p, data_ptr_t ptr, idx_t size) {
			    auto *d = static_cast<AccountingData *>(p);
			    d->freed_bytes += size;
			    d->live_bytes -= size;
			    Allocator::DefaultFree(p, ptr, size);
		    },
		    [](PrivateAllocatorData *p, data_ptr_t ptr, idx_t old_size, idx_t new_size) -> data_ptr_t {
			    auto *d = static_cast<AccountingData *>(p);
			    const idx_t base = d->live_bytes - old_size;
			    if (new_size > d->limit_bytes || base > d->limit_bytes - new_size) {
				    throw Exception(ExceptionType::OUT_OF_MEMORY, "lz4 budget exceeded");
			    }
			    d->freed_bytes += old_size;
			    d->allocated_bytes += new_size;
			    d->live_bytes = base + new_size;
			    d->peak_bytes = MaxValue(d->peak_bytes, d->live_bytes);
			    return Allocator::DefaultReallocate(p, ptr, old_size, new_size);
		    },
		    std::move(priv));
	};

	SECTION("highly compressible structured data compresses >3x with CODEC_LZ4 and round-trips bit-for-bit") {
		const auto chunk = Chunk(
		    connection, "SELECT i, 42 AS const_col, repeat('order_status_shipped_', 4) || (i % 10) AS status, "
		                "CASE WHEN i % 5 = 0 THEN NULL ELSE repeat('region_europe_west_', 3) || (i % 4) END AS region, "
		                "[i % 7, NULL, i % 3] AS lst, {'k': i % 8, 'v': repeat('tag_', 6)} AS st, "
		                "MAP {i % 5: repeat('val_', 5)} AS mp "
		                "FROM range(2048) t(i)");
		const auto raw_msgs = ChunkCodec::Encode(9, *chunk, /*compressed=*/false, allocator);
		const auto cmp_msgs = ChunkCodec::Encode(9, *chunk, /*compressed=*/true, allocator);
		REQUIRE(raw_msgs.size() == 1);
		REQUIRE(cmp_msgs.size() == 1);
		REQUIRE(raw_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
		REQUIRE(cmp_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_LZ4);
		REQUIRE(cmp_msgs[0]->GetPosition() * 10 < raw_msgs[0]->GetPosition() * 3);

		for (const auto &msg : {raw_msgs[0], cmp_msgs[0]}) {
			REQUIRE(ChunkCodec::DecodeExchange(msg->GetData(), msg->GetPosition()) == 9);
			REQUIRE(ChunkCodec::DecodeRowCount(msg->GetData(), msg->GetPosition()) == 2048);
			DataChunk decoded;
			ChunkCodec::DecodeRows(msg->GetData(), msg->GetPosition(), chunk->GetTypes(), decoded, allocator);
			REQUIRE(Dump(decoded) == Dump(*chunk));
		}
	}

	SECTION("CONSTANT_VECTOR and DICTIONARY_VECTOR preserve compact encoding and round-trip cleanly") {
		std::mt19937_64 rng(0xC0DECAFEULL);
		const auto random_ascii = [&](idx_t len) {
			string out(len, '\0');
			for (idx_t i = 0; i < len; i++) {
				out[i] = static_cast<char>(0x21 + (rng() % 94));
			}
			return out;
		};

		// High-entropy strings with compressible selection/int columns: CODEC_LZ4 preserves vector types.
		{
			DataChunk chunk;
			chunk.Initialize(allocator, {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT});
			const idx_t count = STANDARD_VECTOR_SIZE;
			chunk.data[0].Reference(Value(random_ascii(120)), count_t(count));
			REQUIRE(chunk.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);

			Vector dict(LogicalType::VARCHAR, 4);
			for (idx_t i = 0; i < 4; i++) {
				dict.Append(Value(random_ascii(80)));
			}
			SelectionVector sel(count);
			for (idx_t i = 0; i < count; i++) {
				sel.set_index(i, i % 4);
			}
			chunk.data[1].Dictionary(dict, 4, sel, count);
			REQUIRE(chunk.data[1].GetVectorType() == VectorType::DICTIONARY_VECTOR);

			auto int_writer = FlatVector::Writer<int64_t>(chunk.data[2], count);
			for (idx_t i = 0; i < count; i++) {
				int_writer.WriteValue(static_cast<int64_t>(i % 16));
			}
			chunk.SetChildCardinality(count);

			const auto raw_msgs = ChunkCodec::Encode(3, chunk, /*compressed=*/false, allocator);
			const auto cmp_msgs = ChunkCodec::Encode(3, chunk, /*compressed=*/true, allocator);
			REQUIRE(raw_msgs.size() == 1);
			REQUIRE(cmp_msgs.size() == 1);
			REQUIRE(cmp_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_LZ4);
			REQUIRE(cmp_msgs[0]->GetPosition() * 10 < raw_msgs[0]->GetPosition());

			DataChunk decoded;
			ChunkCodec::DecodeRows(cmp_msgs[0]->GetData(), cmp_msgs[0]->GetPosition(), chunk.GetTypes(), decoded,
			                       allocator);
			REQUIRE(decoded.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);
			REQUIRE(decoded.data[1].GetVectorType() == VectorType::DICTIONARY_VECTOR);
			REQUIRE(Dump(decoded) == Dump(chunk));
		}

		// LZ4-incompressible high-entropy constant + dictionary + random BIGINT chunk: LZ4 falls back to CODEC_RAW,
		// proving compact vector encoding alone achieves >10x reduction and preserves VectorTypes independent of LZ4.
		{
			DataChunk chunk;
			chunk.Initialize(allocator, {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT});
			const idx_t count = 512;
			chunk.data[0].Reference(Value(random_ascii(2048)), count_t(count));
			REQUIRE(chunk.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);

			constexpr idx_t DICT_ENTRIES = 16;
			Vector dict(LogicalType::VARCHAR, DICT_ENTRIES);
			for (idx_t i = 0; i < DICT_ENTRIES; i++) {
				dict.Append(Value(random_ascii(1536)));
			}
			SelectionVector sel(count);
			for (idx_t i = 0; i < count; i++) {
				sel.set_index(i, rng() % DICT_ENTRIES);
			}
			chunk.data[1].Dictionary(dict, DICT_ENTRIES, sel, count);
			REQUIRE(chunk.data[1].GetVectorType() == VectorType::DICTIONARY_VECTOR);

			auto int_writer = FlatVector::Writer<int64_t>(chunk.data[2], count);
			for (idx_t i = 0; i < count; i++) {
				int_writer.WriteValue(static_cast<int64_t>(rng()));
			}
			chunk.SetChildCardinality(count);

			const auto raw_msgs = ChunkCodec::Encode(4, chunk, /*compressed=*/false, allocator);
			const auto cmp_msgs = ChunkCodec::Encode(4, chunk, /*compressed=*/true, allocator);
			REQUIRE(raw_msgs.size() == 1);
			REQUIRE(cmp_msgs.size() == 1);
			REQUIRE(raw_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
			REQUIRE(cmp_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
			REQUIRE(cmp_msgs[0]->GetPosition() * 10 < raw_msgs[0]->GetPosition());

			DataChunk raw_decoded;
			ChunkCodec::DecodeRows(raw_msgs[0]->GetData(), raw_msgs[0]->GetPosition(), chunk.GetTypes(), raw_decoded,
			                       allocator);
			REQUIRE(raw_decoded.data[0].GetVectorType() == VectorType::FLAT_VECTOR);
			REQUIRE(raw_decoded.data[1].GetVectorType() == VectorType::FLAT_VECTOR);

			DataChunk decoded;
			ChunkCodec::DecodeRows(cmp_msgs[0]->GetData(), cmp_msgs[0]->GetPosition(), chunk.GetTypes(), decoded,
			                       allocator);
			REQUIRE(decoded.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);
			REQUIRE(decoded.data[1].GetVectorType() == VectorType::DICTIONARY_VECTOR);
			REQUIRE(Dump(decoded) == Dump(chunk));
		}
	}

	SECTION("empty, 1-row, and small (< 1024 byte) chunks stay CODEC_RAW") {
		DataChunk empty_chunk;
		empty_chunk.Initialize(allocator, {LogicalType::INTEGER, LogicalType::VARCHAR});
		const auto empty_msgs = ChunkCodec::Encode(5, empty_chunk, /*compressed=*/true, allocator);
		REQUIRE(empty_msgs.size() == 1);
		REQUIRE(empty_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
		DataChunk empty_decoded;
		RequireError(
		    [&]() {
			    ChunkCodec::DecodeRows(empty_msgs[0]->GetData(), empty_msgs[0]->GetPosition(), empty_chunk.GetTypes(),
			                           empty_decoded, allocator);
		    },
		    "MALFORMED_ROWS");

		const auto one_row = Chunk(connection, "SELECT 7, 'tiny'");
		const auto small_chunk = Chunk(connection, "SELECT i::INTEGER FROM range(50) t(i)");

		for (const DataChunk *c : {one_row.get(), small_chunk.get()}) {
			const auto msgs = ChunkCodec::Encode(5, *c, /*compressed=*/true, allocator);
			REQUIRE(msgs.size() == 1);
			REQUIRE(msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
			DataChunk decoded;
			ChunkCodec::DecodeRows(msgs[0]->GetData(), msgs[0]->GetPosition(), c->GetTypes(), decoded, allocator);
			REQUIRE(Dump(decoded) == Dump(*c));
		}
	}

	SECTION("incompressible high-entropy random bytes fall back to CODEC_RAW with zero expansion") {
		DataChunk random_chunk;
		random_chunk.Initialize(allocator, {LogicalType::BLOB});
		std::mt19937_64 rng(0x5A17C0DEULL);
		for (idx_t row = 0; row < 64; row++) {
			string bytes(256, '\0');
			for (idx_t offset = 0; offset < bytes.size(); offset += sizeof(uint64_t)) {
				const uint64_t val = rng();
				memcpy(&bytes[offset], &val, sizeof(uint64_t));
			}
			random_chunk.data[0].Append(Value::BLOB_RAW(bytes));
		}
		random_chunk.SetChildCardinality(64);

		const auto raw_msgs = ChunkCodec::Encode(11, random_chunk, /*compressed=*/false, allocator);
		const auto cmp_msgs = ChunkCodec::Encode(11, random_chunk, /*compressed=*/true, allocator);
		REQUIRE(raw_msgs.size() == 1);
		REQUIRE(cmp_msgs.size() == 1);
		REQUIRE(cmp_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
		REQUIRE(cmp_msgs[0]->GetPosition() == raw_msgs[0]->GetPosition());

		DataChunk decoded;
		ChunkCodec::DecodeRows(cmp_msgs[0]->GetData(), cmp_msgs[0]->GetPosition(), random_chunk.GetTypes(), decoded,
		                       allocator);
		REQUIRE(Dump(decoded) == Dump(random_chunk));
	}

	SECTION("adaptive LZ4 avoids half-splitting when compressed frame fits within max_message_bytes") {
		const auto chunk = Chunk(connection, "SELECT i, repeat('compressible_payload_', 12) FROM range(1024) t(i)");
		const auto raw_size = ChunkCodec::Encode(2, *chunk, /*compressed=*/false, allocator)[0]->GetPosition();
		const idx_t limit = raw_size / 4;
		const auto raw_split = ChunkCodec::Encode(2, *chunk, /*compressed=*/false, allocator, limit);
		const auto cmp_single = ChunkCodec::Encode(2, *chunk, /*compressed=*/true, allocator, limit);
		REQUIRE(raw_split.size() > 1);
		REQUIRE(cmp_single.size() == 1);
		REQUIRE(cmp_single[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_LZ4);
		REQUIRE(cmp_single[0]->GetPosition() <= limit);

		DataChunk decoded;
		ChunkCodec::DecodeRows(cmp_single[0]->GetData(), cmp_single[0]->GetPosition(), chunk->GetTypes(), decoded,
		                       allocator);
		REQUIRE(Dump(decoded) == Dump(*chunk));
	}

	SECTION("LZ4 encode and decode account 100% memory to allocator, release all bytes, and propagate OOM") {
		const auto chunk =
		    Chunk(connection, "SELECT i, repeat('accounting_test_', 10) || (i % 7) FROM range(512) t(i)");
		AccountingData *enc_stats = nullptr;
		auto enc_alloc = make_tracking(enc_stats);
		vector<shared_ptr<const MemoryStream>> encoded;
		{
			encoded = ChunkCodec::Encode(1, *chunk, /*compressed=*/true, enc_alloc);
			REQUIRE(encoded.size() == 1);
			REQUIRE(encoded[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_LZ4);
			REQUIRE(enc_stats->allocated_bytes > 0);
			REQUIRE(enc_stats->live_bytes > 0);
		}

		// Decode with a separate accounting allocator and verify full release on destruction.
		AccountingData *dec_stats = nullptr;
		auto dec_alloc = make_tracking(dec_stats);
		{
			DataChunk decoded;
			ChunkCodec::DecodeRows(encoded[0]->GetData(), encoded[0]->GetPosition(), chunk->GetTypes(), decoded,
			                       dec_alloc);
			REQUIRE(dec_stats->allocated_bytes > 0);
			REQUIRE(Dump(decoded) == Dump(*chunk));
		}
		REQUIRE(dec_stats->live_bytes == 0);
		REQUIRE(dec_stats->allocated_bytes == dec_stats->freed_bytes);

		// OOM during LZ4 decompression propagates OutOfMemoryException with zero leaks.
		AccountingData *oom_dec_stats = nullptr;
		auto oom_dec_alloc = make_tracking(oom_dec_stats, /*limit=*/128);
		{
			DataChunk failed;
			try {
				ChunkCodec::DecodeRows(encoded[0]->GetData(), encoded[0]->GetPosition(), chunk->GetTypes(), failed,
				                       oom_dec_alloc);
				FAIL("expected out-of-memory error");
			} catch (const std::exception &ex) {
				REQUIRE(ErrorData(ex).Type() == ExceptionType::OUT_OF_MEMORY);
			}
		}
		REQUIRE(oom_dec_stats->live_bytes == 0);

		// OOM during LZ4 compression propagates OutOfMemoryException with zero leaks.
		const auto raw_size = ChunkCodec::Encode(1, *chunk, /*compressed=*/false, allocator)[0]->GetPosition();
		AccountingData *oom_enc_stats = nullptr;
		// Allow raw MemoryStream serialization to succeed, then fail during LZ4 scratch buffer allocation.
		auto oom_enc_alloc = make_tracking(oom_enc_stats, NextPowerOfTwo(raw_size) + 128);
		try {
			ChunkCodec::Encode(1, *chunk, /*compressed=*/true, oom_enc_alloc);
			FAIL("expected out-of-memory error");
		} catch (const std::exception &ex) {
			REQUIRE(ErrorData(ex).Type() == ExceptionType::OUT_OF_MEMORY);
		}
		REQUIRE(oom_enc_stats->live_bytes == 0);

		encoded.clear();
		REQUIRE(enc_stats->live_bytes == 0);
		REQUIRE(enc_stats->allocated_bytes == enc_stats->freed_bytes);
	}

	SECTION("malformed CODEC_LZ4 and unknown codec frames are rejected (DSK-EXCHANGE-017)") {
		constexpr idx_t CODEC_HEADER_BYTES = ChunkCodec::HEADER_BYTES + sizeof(uint8_t);
		constexpr idx_t LZ4_HEADER_BYTES = CODEC_HEADER_BYTES + sizeof(uint32_t);

		const auto chunk =
		    Chunk(connection, "SELECT i, repeat('malformed_lz4_test_', 8) || (i % 9) FROM range(256) t(i)");
		const auto types = chunk->GetTypes();
		const auto raw_msgs = ChunkCodec::Encode(7, *chunk, /*compressed=*/false, allocator);
		const auto lz4_msgs = ChunkCodec::Encode(7, *chunk, /*compressed=*/true, allocator);
		REQUIRE(raw_msgs.size() == 1);
		REQUIRE(lz4_msgs.size() == 1);
		REQUIRE(raw_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_RAW);
		REQUIRE(lz4_msgs[0]->GetData()[ChunkCodec::HEADER_BYTES] == ChunkCodec::CODEC_LZ4);

		const string valid_lz4(const_char_ptr_cast(lz4_msgs[0]->GetData()), lz4_msgs[0]->GetPosition());
		const auto orig_uncompressed_size = Load<uint32_t>(const_data_ptr_cast(&valid_lz4[CODEC_HEADER_BYTES]));

		const auto require_malformed = [&](const string &frame, const string &detail, Allocator &alloc) {
			string error;
			try {
				DataChunk decoded;
				ChunkCodec::DecodeRows(const_data_ptr_cast(frame.data()), frame.size(), types, decoded, alloc);
			} catch (const std::exception &ex) {
				error = ErrorData(ex).RawMessage();
			}
			INFO("error: " << error);
			REQUIRE(StringUtil::Contains(error, "MALFORMED_ROWS"));
			REQUIRE(StringUtil::Contains(error, detail));
		};

		// 1. Truncated CODEC_LZ4 header (lengths HEADER_BYTES + 1 through LZ4_HEADER_BYTES).
		for (idx_t len = ChunkCodec::HEADER_BYTES + 1; len <= LZ4_HEADER_BYTES; len++) {
			INFO("truncated length=" << len);
			AccountingData *stats = nullptr;
			auto tracking = make_tracking(stats);
			require_malformed(valid_lz4.substr(0, len), "truncated compressed rows", tracking);
			REQUIRE(stats->allocated_bytes == 0);
			REQUIRE(stats->live_bytes == 0);
		}

		// 2. Invalid uncompressed_size (0 and MAX_UNCOMPRESSED_CHUNK_BYTES + 1) triggers zip-bomb guard before alloc.
		for (const uint32_t bad_size :
		     {uint32_t(0), NumericCast<uint32_t>(ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES + 1)}) {
			INFO("bad_uncompressed_size=" << bad_size);
			string frame = valid_lz4;
			Store<uint32_t>(bad_size, data_ptr_cast(&frame[CODEC_HEADER_BYTES]));
			AccountingData *stats = nullptr;
			auto tracking = make_tracking(stats);
			require_malformed(frame, "invalid compressed rows header", tracking);
			REQUIRE(stats->allocated_bytes == 0);
			REQUIRE(stats->live_bytes == 0);
		}

		// 3a. Corrupted CODEC_LZ4 payload: flipped bytes inside the compressed LZ4 stream.
		{
			string flipped = valid_lz4;
			for (idx_t i = LZ4_HEADER_BYTES; i < flipped.size(); i += 4) {
				flipped[i] = static_cast<char>(flipped[i] ^ 0xFF);
			}
			AccountingData *stats = nullptr;
			auto tracking = make_tracking(stats);
			require_malformed(flipped, "corrupted compressed rows", tracking);
			REQUIRE(stats->live_bytes == 0);
			REQUIRE(stats->allocated_bytes == stats->freed_bytes);
		}

		// 3b. Valid LZ4 payload with mismatched uncompressed_size (+1 and -1).
		for (const uint32_t wrong_size : {orig_uncompressed_size + 1, orig_uncompressed_size - 1}) {
			INFO("mismatched uncompressed_size=" << wrong_size << " orig=" << orig_uncompressed_size);
			string frame = valid_lz4;
			Store<uint32_t>(wrong_size, data_ptr_cast(&frame[CODEC_HEADER_BYTES]));
			AccountingData *stats = nullptr;
			auto tracking = make_tracking(stats);
			require_malformed(frame, "corrupted compressed rows", tracking);
			REQUIRE(stats->live_bytes == 0);
			REQUIRE(stats->allocated_bytes == stats->freed_bytes);
		}

		// 3c. Valid CODEC_LZ4 frame wrapping truncated DuckDB binary payload or trailing garbage byte.
		{
			const auto wrap_lz4_literal = [&](const string &raw_payload) {
				string frame(LZ4_HEADER_BYTES, '\0');
				Store<uint32_t>(7, data_ptr_cast(&frame[0]));
				Store<uint32_t>(NumericCast<uint32_t>(chunk->size()), data_ptr_cast(&frame[sizeof(uint32_t)]));
				frame[ChunkCodec::HEADER_BYTES] = static_cast<char>(ChunkCodec::CODEC_LZ4);
				Store<uint32_t>(NumericCast<uint32_t>(raw_payload.size()), data_ptr_cast(&frame[CODEC_HEADER_BYTES]));
				// Single literal-only LZ4 sequence (last sequence in a block omits the match offset).
				if (raw_payload.size() < 15) {
					frame.push_back(static_cast<char>(raw_payload.size() << 4));
				} else {
					frame.push_back(static_cast<char>(0xF0));
					idx_t rem = raw_payload.size() - 15;
					while (rem >= 255) {
						frame.push_back(static_cast<char>(0xFF));
						rem -= 255;
					}
					frame.push_back(static_cast<char>(rem));
				}
				frame.append(raw_payload);
				return frame;
			};

			const string raw_payload(const_char_ptr_cast(raw_msgs[0]->GetData() + CODEC_HEADER_BYTES),
			                         raw_msgs[0]->GetPosition() - CODEC_HEADER_BYTES);
			// Positive control: unmodified DuckDB binary payload wrapped in a literal-only LZ4 frame decodes cleanly.
			{
				const string valid_wrapped = wrap_lz4_literal(raw_payload);
				DataChunk decoded;
				ChunkCodec::DecodeRows(const_data_ptr_cast(valid_wrapped.data()), valid_wrapped.size(), types, decoded,
				                       allocator);
				REQUIRE(Dump(decoded) == Dump(*chunk));
			}
			// Truncated DuckDB binary payload inside a valid LZ4 frame.
			{
				AccountingData *stats = nullptr;
				auto tracking = make_tracking(stats);
				const string trunc_frame = wrap_lz4_literal(raw_payload.substr(0, raw_payload.size() / 2));
				string error;
				try {
					DataChunk decoded;
					ChunkCodec::DecodeRows(const_data_ptr_cast(trunc_frame.data()), trunc_frame.size(), types, decoded,
					                       tracking);
				} catch (const std::exception &ex) {
					error = ErrorData(ex).RawMessage();
				}
				INFO("error: " << error);
				REQUIRE(StringUtil::Contains(error, "MALFORMED_ROWS"));
				REQUIRE_FALSE(StringUtil::Contains(error, "corrupted compressed rows"));
				REQUIRE(stats->live_bytes == 0);
				REQUIRE(stats->allocated_bytes == stats->freed_bytes);
			}
			// Trailing garbage byte after valid DuckDB binary payload inside a valid LZ4 frame.
			{
				AccountingData *stats = nullptr;
				auto tracking = make_tracking(stats);
				const string trailing_frame = wrap_lz4_literal(raw_payload + "x");
				require_malformed(trailing_frame, "unexpected bytes after the rows", tracking);
				REQUIRE(stats->live_bytes == 0);
				REQUIRE(stats->allocated_bytes == stats->freed_bytes);
			}
		}

		// 4. Unknown codec byte (2 and 255).
		for (const uint8_t bad_codec : {uint8_t(2), uint8_t(255)}) {
			INFO("bad_codec=" << static_cast<int>(bad_codec));
			string frame = valid_lz4;
			frame[ChunkCodec::HEADER_BYTES] = static_cast<char>(bad_codec);
			AccountingData *stats = nullptr;
			auto tracking = make_tracking(stats);
			require_malformed(frame, "unknown chunk compression codec", tracking);
			REQUIRE(stats->allocated_bytes == 0);
			REQUIRE(stats->live_bytes == 0);
		}
	}
}

TEST_CASE("Distributed queries with exchange compression match local and cut TCP bytes >= 3x", "[exchange][compress]") {
	TestCluster cluster;
	TestDirectory dir;
	auto &coord = cluster.Coordinator();
	Run(coord, "SET duckskein_execution = 'off'");
	for (idx_t f = 0; f < 6; f++) {
		const idx_t base = f * 8000;
		Run(coord,
		    StringUtil::Format(
		        "COPY (SELECT i AS id, i %% 200 AS k, repeat('department_analytics_payload_', 3) || (i %% 17) AS "
		        "payload, CASE WHEN i %% 9 = 0 THEN NULL ELSE (i %% 100)::DECIMAL(12, 2) END AS amount "
		        "FROM range(%llu, %llu) t(i)) TO '%s/fact_%llu.parquet' (FORMAT parquet)",
		        base, base + 8000, dir.Path(), f));
	}
	for (idx_t f = 0; f < 2; f++) {
		const idx_t base = f * 100;
		Run(coord, StringUtil::Format("COPY (SELECT i AS k, repeat('dimension_label_', 3) || i AS label "
		                              "FROM range(%llu, %llu) t(i)) TO '%s/dim_%llu.parquet' (FORMAT parquet)",
		                              base, base + 100, dir.Path(), f));
	}
	Run(coord, "CREATE VIEW fact_c AS FROM '" + dir.Path("fact_*.parquet") + "'");
	Run(coord, "CREATE VIEW dim_c AS FROM '" + dir.Path("dim_*.parquet") + "'");

	const vector<string> queries = {
	    "SELECT f.k, d.label, count(*), sum(f.amount), min(f.payload) "
	    "FROM fact_c f JOIN dim_c d ON f.k = d.k GROUP BY f.k, d.label",
	    "SELECT id, payload, sum(amount) OVER (PARTITION BY k ORDER BY id) AS running_amt "
	    "FROM fact_c WHERE k < 30",
	    "WITH cte AS MATERIALIZED (SELECT k, payload, sum(amount) AS s FROM fact_c GROUP BY k, payload) "
	    "SELECT a.k, count(*), sum(a.s + b.s) FROM cte a JOIN cte b ON a.k = b.k GROUP BY a.k",
	};

	for (const string &mode : {"auto", "none"}) {
		Run(coord, "SET duckskein_exchange_compression = '" + mode + "'");
		Run(coord, "RESET duckskein_exchange_mode");
		Run(coord, "RESET duckskein_exchange_spool_uri");
		for (const auto &sql : queries) {
			INFO("mode=" << mode << " tcp sql=" << sql);
			cluster.Compare(sql);
		}
		Run(coord, "SET duckskein_exchange_mode = 'object_store'");
		Run(coord, "SET duckskein_exchange_spool_uri = '" + dir.Path("spool_" + mode) + "'");
		for (const auto &sql : queries) {
			INFO("mode=" << mode << " spool sql=" << sql);
			cluster.Compare(sql);
		}
	}
	Run(coord, "RESET duckskein_exchange_mode");
	Run(coord, "RESET duckskein_exchange_spool_uri");

	// Parse total bytes sent across stages from EXPLAIN ANALYZE and assert >= 3x reduction with 'auto' vs 'none'.
	const auto parse_sent_bytes = [](const string &explain) -> idx_t {
		idx_t total = 0;
		idx_t pos = 0;
		while ((pos = explain.find(" sent,", pos)) != string::npos) {
			const auto comma = explain.rfind(',', pos);
			REQUIRE(comma != string::npos);
			auto token = explain.substr(comma + 1, pos - comma - 1);
			StringUtil::Trim(token);
			const auto space = token.find(' ');
			REQUIRE(space != string::npos);
			const double val = std::stod(token.substr(0, space));
			const string unit = token.substr(space + 1);
			double mult = 1.0;
			if (unit == "KiB" || unit == "KB") {
				mult = 1024.0;
			} else if (unit == "MiB" || unit == "MB") {
				mult = 1024.0 * 1024.0;
			} else if (unit == "GiB" || unit == "GB") {
				mult = 1024.0 * 1024.0 * 1024.0;
			}
			total += static_cast<idx_t>(val * mult);
			pos += 6;
		}
		return total;
	};

	// Wide-string shuffle join (repartition on non-column expression so all rows shuffle over TCP).
	const string bench_sql = "SELECT count(*), min(a.payload), max(b.payload) "
	                         "FROM fact_c a JOIN fact_c b ON a.id + 0 = b.id + 0 WHERE a.k < 80";
	Run(coord, "SET duckskein_exchange_compression = 'none'");
	const auto explain_none = Rows(*cluster.RunDistributed("EXPLAIN ANALYZE " + bench_sql))[0];
	const idx_t bytes_none = parse_sent_bytes(explain_none);

	Run(coord, "SET duckskein_exchange_compression = 'auto'");
	const auto explain_auto = Rows(*cluster.RunDistributed("EXPLAIN ANALYZE " + bench_sql))[0];
	const idx_t bytes_auto = parse_sent_bytes(explain_auto);

	INFO("bytes_none=" << bytes_none << " bytes_auto=" << bytes_auto << "\nNONE:\n"
	                   << explain_none << "\nAUTO:\n"
	                   << explain_auto);
	REQUIRE(bytes_none > 100000);
	REQUIRE(bytes_auto > 0);
	REQUIRE(bytes_auto * 3 <= bytes_none);
}

TEST_CASE("Class C window halo transfers respect exchange compression (DSK-EXCHANGE-001)", "[exchange][compress]") {
	DuckDB db(nullptr);
	Connection conn(db);
	auto &allocator = Allocator::DefaultAllocator();
	const vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::VARCHAR};

	const auto make_collection = [&](idx_t start_id, idx_t count) {
		auto coll = make_uniq<ColumnDataCollection>(allocator, types);
		auto chunk = Chunk(conn, StringUtil::Format("SELECT i::BIGINT, repeat('window_halo_compressible_payload_', 4) "
		                                            "|| (i %% 7) FROM range(%llu, %llu) t(i)",
		                                            start_id, start_id + count));
		coll->Append(*chunk);
		return coll;
	};
	const auto require_codec_and_ids = [&](const vector<string> &chunks, uint8_t expected_codec, idx_t expected_begin,
	                                       idx_t expected_count) {
		REQUIRE_FALSE(chunks.empty());
		vector<int64_t> ids;
		for (const auto &raw : chunks) {
			REQUIRE(raw.size() > ChunkCodec::HEADER_BYTES);
			REQUIRE(static_cast<uint8_t>(raw[ChunkCodec::HEADER_BYTES]) == expected_codec);
			DataChunk decoded;
			ChunkCodec::DecodeRows(const_data_ptr_cast(raw.data()), raw.size(), types, decoded, allocator);
			for (idx_t r = 0; r < decoded.size(); r++) {
				ids.push_back(BigIntValue::Get(decoded.GetValue(0, r)));
			}
		}
		REQUIRE(ids.size() == expected_count);
		for (idx_t i = 0; i < expected_count; i++) {
			REQUIRE(ids[i] == static_cast<int64_t>(expected_begin + i));
		}
	};

	const auto coll0 = make_collection(0, 64);
	const auto coll1 = make_collection(64, 64);

	const auto decode_collection = [&](const vector<string> &chunks, const vector<LogicalType> &types_p) {
		auto coll = make_uniq<ColumnDataCollection>(allocator, types_p);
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
	const auto compute_deliveries = [&](const WindowHaloSpec &spec_p, const vector<WindowHaloInfoData> &infos,
	                                    bool compressed_p) {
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
			deliveries[t] = ComputeRowHaloDelivery(spec_p, t, row_counts, heads, tails, allocator, compressed_p);
		}
		return deliveries;
	};

	for (const bool compressed : {false, true}) {
		const uint8_t expected_codec = compressed ? ChunkCodec::CODEC_LZ4 : ChunkCodec::CODEC_RAW;

		// ExtractWindowHaloInfo + ComputeRowHaloDelivery (rows_preceding / rows_following).
		WindowHaloSpec row_spec;
		row_spec.enabled = true;
		row_spec.input_types = types;
		row_spec.rows_preceding = 32;
		row_spec.rows_following = 32;
		const auto info0 = ExtractWindowHaloInfo(*conn.context, *coll0, row_spec, allocator, compressed);
		const auto info1 = ExtractWindowHaloInfo(*conn.context, *coll1, row_spec, allocator, compressed);
		require_codec_and_ids(info0.head_chunks, expected_codec, 0, 32);
		require_codec_and_ids(info0.tail_chunks, expected_codec, 32, 32);
		require_codec_and_ids(info1.head_chunks, expected_codec, 64, 32);
		require_codec_and_ids(info1.tail_chunks, expected_codec, 96, 32);

		const auto deliveries = compute_deliveries(row_spec, {info0, info1}, compressed);
		REQUIRE(deliveries[0].leading_chunks.empty());
		require_codec_and_ids(deliveries[0].trailing_chunks, expected_codec, 64, 32);
		require_codec_and_ids(deliveries[1].leading_chunks, expected_codec, 32, 32);
		REQUIRE(deliveries[1].trailing_chunks.empty());

		// Global first/last and global_first_needs_trailing paths in ComputeRowHaloDelivery.
		WindowHaloSpec global_spec;
		global_spec.enabled = true;
		global_spec.input_types = types;
		global_spec.global_first_rows = 32;
		global_spec.global_last_rows = 32;
		const auto ginfo0 = ExtractWindowHaloInfo(*conn.context, *coll0, global_spec, allocator, compressed);
		const auto ginfo1 = ExtractWindowHaloInfo(*conn.context, *coll1, global_spec, allocator, compressed);
		const auto gdel = compute_deliveries(global_spec, {ginfo0, ginfo1}, compressed);
		require_codec_and_ids(gdel[0].trailing_chunks, expected_codec, 96, 32);
		require_codec_and_ids(gdel[1].leading_chunks, expected_codec, 0, 32);

		WindowHaloSpec nth_spec;
		nth_spec.enabled = true;
		nth_spec.input_types = types;
		nth_spec.global_first_rows = 96;
		nth_spec.global_first_needs_trailing = true;
		const auto ninfo0 = ExtractWindowHaloInfo(*conn.context, *coll0, nth_spec, allocator, compressed);
		const auto ninfo1 = ExtractWindowHaloInfo(*conn.context, *coll1, nth_spec, allocator, compressed);
		const auto ndel = compute_deliveries(nth_spec, {ninfo0, ninfo1}, compressed);
		require_codec_and_ids(ndel[0].trailing_chunks, expected_codec, 64, 32);
		require_codec_and_ids(ndel[1].leading_chunks, expected_codec, 0, 64);

		// ExtractRangeHaloSlices.
		WindowHaloSpec range_spec;
		range_spec.enabled = true;
		range_spec.input_types = types;
		range_spec.has_range_halo = true;
		range_spec.range_order_expr =
		    EncodeWindowExpression(*conn.context, BoundReferenceExpression(LogicalType::BIGINT, 0));
		WindowHaloRangeSliceRequest req;
		req.target_producer_idx = 1;
		req.is_leading = true;
		const auto slices = ExtractRangeHaloSlices(*conn.context, *coll0, range_spec, {req}, allocator, compressed);
		REQUIRE(slices.size() == 1);
		require_codec_and_ids(slices[0], expected_codec, 0, 64);
	}

	// Live distributed Class C sliding window queries (row-count, global, and range halos) under 'none' and 'auto'.
	TestCluster cluster;
	TestDirectory dir;
	auto &coord = cluster.Coordinator();
	Run(coord, "SET duckskein_execution = 'off'");
	for (idx_t f = 0; f < 4; f++) {
		const idx_t base = f * 300;
		Run(coord, StringUtil::Format("COPY (SELECT i::BIGINT AS id, repeat('sliding_window_payload_', 4) || (i %% 11) "
		                              "AS payload, (i %% 50)::BIGINT AS val FROM range(%llu, %llu) t(i)) TO "
		                              "'%s/win_%llu.parquet' (FORMAT parquet)",
		                              base, base + 300, dir.Path(), f));
	}
	Run(coord, "CREATE VIEW win_c AS FROM '" + dir.Path("win_*.parquet") + "'");

	const vector<string> window_queries = {
	    "SELECT id, payload, lag(payload, 3, 'none') OVER (ORDER BY id), lead(payload, 3, 'none') OVER (ORDER BY id), "
	    "sum(val) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) FROM win_c ORDER BY id",
	    "SELECT id, first_value(payload) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
	    "last_value(payload) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
	    "FROM win_c ORDER BY id",
	    "SELECT id, payload, sum(val) OVER (ORDER BY id RANGE BETWEEN 15 PRECEDING AND 15 FOLLOWING) "
	    "FROM win_c ORDER BY id",
	};
	for (const auto &sql : window_queries) {
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN (FORMAT json) " + sql))[0];
		REQUIRE(StringUtil::Contains(plan, "MATERIALIZED"));
		const auto exchange_pos = plan.find("DUCKSKEIN_EXCHANGE");
		const auto coord_prefix = exchange_pos == string::npos ? plan : plan.substr(0, exchange_pos);
		REQUIRE_FALSE(StringUtil::Contains(coord_prefix, "WINDOW"));
	}
	for (const string &mode : {"none", "auto"}) {
		Run(coord, "SET duckskein_exchange_compression = '" + mode + "'");
		for (const auto &sql : window_queries) {
			INFO("mode=" << mode << " sql=" << sql);
			cluster.Compare(sql, /*ordered=*/true);
		}
	}
}

TEST_CASE("Exchange::GetBatchIndex keeps multi-pipeline ranges bounded (DSK-EXCHANGE-005)", "[exchange]") {
	const auto p0 = Exchange::GetBatchIndex(0, 3, 0);
	const auto p1 = Exchange::GetBatchIndex(1, 3, 0);
	const auto p2 = Exchange::GetBatchIndex(2, 3, 0);
	REQUIRE(p0 < p1);
	REQUIRE(p1 < p2);
	REQUIRE(Exchange::GetBatchIndex(0, 1, 42) == 42);
	// Multi-pipeline sinks such as PipelineBroadcastExchange over UNION ALL sum each branch's max batch index
	// into one BATCH_INCREMENT range, so each branch must consume only a small fraction of BATCH_INCREMENT.
	REQUIRE(p2 * 1000 < PipelineBuildState::BATCH_INCREMENT);

	// Very large producer counts clamp cleanly so result + 1 < BATCH_INCREMENT - 1 (ToPipelinePartitionData bound).
	const idx_t huge_producers = 1000000;
	const auto last_huge = Exchange::GetBatchIndex(huge_producers - 1, huge_producers, 0);
	REQUIRE(last_huge < PipelineBuildState::BATCH_INCREMENT - 2);

	const idx_t max_producers = PipelineBuildState::BATCH_INCREMENT - 2;
	REQUIRE(Exchange::GetBatchIndex(max_producers - 1, max_producers, 0) == max_producers - 1);
	REQUIRE(Exchange::GetBatchIndex(max_producers - 1, max_producers, 0) < PipelineBuildState::BATCH_INCREMENT - 2);

	REQUIRE_THROWS_AS(Exchange::GetBatchIndex(0, 0, 0), InternalException);
	REQUIRE_THROWS_AS(Exchange::GetBatchIndex(3, 3, 0), InternalException);
	REQUIRE_THROWS_AS(Exchange::GetBatchIndex(0, 3, 100000000ULL), InternalException);
	REQUIRE_THROWS_AS(Exchange::GetBatchIndex(0, huge_producers, PipelineBuildState::BATCH_INCREMENT),
	                  InternalException);
	REQUIRE_THROWS_AS(Exchange::GetBatchIndex(0, PipelineBuildState::BATCH_INCREMENT - 1, 0), InternalException);
	REQUIRE_THROWS_AS(Exchange::GetBatchIndex(0, NumericLimits<idx_t>::Maximum(), 0), InternalException);
}
