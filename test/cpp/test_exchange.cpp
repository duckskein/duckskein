#include "test_cluster.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/network/link.hpp"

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
			REQUIRE(ChunkCodec::DecodeRowCount(messages[0]->GetData(), messages[0]->GetPosition()) == chunk->size());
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
		batch.Append(*chunk, all, chunk->size(), send);
		batch.Append(*chunk, all, chunk->size(), send);
		REQUIRE(batches == vector<idx_t>(16, 256));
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
	one_row->SetValue(0, 0, Value::INTEGER(1));
	one_row->SetCardinality(1);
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
