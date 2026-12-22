#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include <functional>
#include <mutex>

namespace duckdb {
namespace duckskein {

// Rows on their way through an exchange, decoded if the producer is in this process.
struct ExchangeRows {
	unique_ptr<DataChunk> chunk;
	// Otherwise, the message that brought them. See ChunkCodec.
	AllocatedData message;
	// What the producer counts against the limit of the consumer.
	idx_t bytes = 0;
	// Rows with a smaller number come first, if the exchange is ordered.
	idx_t sequence = 0;
};

enum class ExchangePopResult : uint8_t { ROWS, BLOCKED, FINISHED };

// The consumer side of an exchange in one participant of a query. The threads of the network add rows, and the threads
// of the stage that reads the exchange take them.
class ExchangeInput {
public:
	// How to reach a producer.
	struct Producer {
		// Allows the producer to send more bytes.
		std::function<void(idx_t bytes)> grant_credit;
		// Tells the producer that no more rows are needed.
		std::function<void()> close;
	};

	// A producer may have `window_bytes` under way. An ordered input returns all rows of a producer before those of the
	// next one.
	ExchangeInput(vector<Producer> producers, idx_t window_bytes, bool ordered);

	void Push(idx_t producer, ExchangeRows rows);
	void Finish(idx_t producer);
	void Fail(ErrorData error);

	// Throws the error if the input has failed. If there are no rows yet, `interrupt_state` is called as soon as it is
	// worth to try again.
	ExchangePopResult Pop(ExchangeRows &rows, const InterruptState &interrupt_state);
	// No more rows are needed.
	void Close();

private:
	struct ProducerState {
		Producer producer;
		deque<ExchangeRows> queue;
		bool finished = false;
		// Bytes that were taken from the queue since the last credit.
		idx_t consumed_bytes = 0;
	};

	bool FindRows(idx_t &producer);
	void WakeConsumers(std::unique_lock<std::mutex> &guard);

	const idx_t window_bytes;
	const bool ordered;

	std::mutex lock;
	vector<ProducerState> producers;
	// Where to look for rows first
	idx_t next_producer = 0;
	idx_t next_sequence = 0;
	bool closed = false;
	ErrorData error;
	vector<InterruptState> blocked_consumers;
};

} // namespace duckskein
} // namespace duckdb
