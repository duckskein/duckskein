#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include <functional>
#include <mutex>

namespace duckdb {
namespace duckskein {

class MetricsRegistry;

// Rows on their way through an exchange, decoded if the producer is in this process.
struct ExchangeRows {
	unique_ptr<DataChunk> chunk;
	// Otherwise, the message that brought them. See ChunkCodec.
	AllocatedData message;
	idx_t count = 0;
	// What the producer counts against the limit of the consumer.
	idx_t bytes = 0;
};

// Successive rows of one producer. The thread that takes the first of them gets all, so that they stay in order.
struct ExchangeBatch {
	idx_t index = 0;
	deque<ExchangeRows> rows;
	// Of all rows that it has got
	idx_t row_count = 0;
	idx_t bytes = 0;
	// The thread, if it waits for more of them
	optional<InterruptState> blocked_reader;
};

// A thread that takes rows from an ExchangeInput
struct ExchangeReader {
	// DuckDB sorts the rows of all threads by this number where it needs their order.
	idx_t batch_index = 0;
	// Whether there is nothing left for it
	bool finished = false;
	// How many rows it has taken with this index, if the exchange has no order
	idx_t row_count = 0;
	// What it reads if the exchange is ordered
	optional_idx producer;
	shared_ptr<ExchangeBatch> batch;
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

	virtual ~ExchangeInput() = default;

	virtual void Push(idx_t producer, ExchangeRows rows) = 0;
	void Finish(idx_t producer);
	void Fail(ErrorData error);

	// Throws the error if the input has failed. If there are no rows for this thread yet, `interrupt_state` is called
	// as soon as it is worth to try again.
	virtual ExchangePopResult Pop(ExchangeReader &reader, ExchangeRows &rows,
	                              const InterruptState &interrupt_state) = 0;
	// Must be called when a thread ends. If it has not taken all rows, nobody needs those that are left.
	virtual void Close(ExchangeReader &reader) = 0;
	// How many threads can take rows at once
	virtual idx_t MaxReaders() const = 0;

protected:
	struct ProducerState {
		Producer producer;
		// Whether no more rows arrive from it, or are needed
		bool finished = false;
		// Bytes that were taken since the last credit
		idx_t consumed_bytes = 0;
	};

	// A producer may have `window_bytes` under way.
	ExchangeInput(vector<Producer> producers, idx_t window_bytes, shared_ptr<MetricsRegistry> metrics = nullptr);

	// Returns the threads that wait for rows of a producer, and forgets that they wait. Must hold the lock.
	virtual vector<InterruptState> TakeBlockedReaders(idx_t producer) = 0;
	// Drops the rows of a producer that no thread has begun to read. Must hold the lock.
	virtual void DropRows(idx_t producer) = 0;
	// Drops the rows of all producers from the given one on, and stops these producers.
	void CloseProducers(idx_t first, std::unique_lock<std::mutex> &guard);
	void ReturnCredit(idx_t producer, idx_t bytes, std::unique_lock<std::mutex> &guard);
	void RecordReceived(const ExchangeRows &rows) const;

	const idx_t window_bytes;
	const shared_ptr<MetricsRegistry> metrics;

	std::mutex lock;
	vector<ProducerState> producers;
	ErrorData error;
};

// Gives any rows to any thread as soon as they arrive.
class UnorderedExchangeInput : public ExchangeInput {
public:
	UnorderedExchangeInput(vector<Producer> producers, idx_t window_bytes,
	                       shared_ptr<MetricsRegistry> metrics = nullptr);

	void Push(idx_t producer, ExchangeRows rows) override;
	ExchangePopResult Pop(ExchangeReader &reader, ExchangeRows &rows, const InterruptState &interrupt_state) override;
	void Close(ExchangeReader &reader) override;
	idx_t MaxReaders() const override;

private:
	vector<InterruptState> TakeBlockedReaders(idx_t producer) override;
	void DropRows(idx_t producer) override;
	optional_idx FindRows();

	// By producer
	vector<deque<ExchangeRows>> queues;
	// Where to look for rows first
	idx_t next_producer = 0;
	idx_t next_batch_index = 0;
	vector<InterruptState> blocked_readers;
};

// Numbers the rows so that those of a producer come before those of the next one. The threads read all producers at the
// same time. DuckDB only takes numbers from a thread that do not become smaller. So a thread that has read everything
// from a producer can only go on with a later one.
class OrderedExchangeInput : public ExchangeInput {
public:
	OrderedExchangeInput(vector<Producer> producers, idx_t window_bytes, idx_t threads,
	                     shared_ptr<MetricsRegistry> metrics = nullptr);

	void Push(idx_t producer, ExchangeRows rows) override;
	ExchangePopResult Pop(ExchangeReader &reader, ExchangeRows &rows, const InterruptState &interrupt_state) override;
	void Close(ExchangeReader &reader) override;
	idx_t MaxReaders() const override;

private:
	struct BatchQueue {
		// Those that no thread has begun to read
		deque<shared_ptr<ExchangeBatch>> batches;
		// The one that the next rows belong to
		shared_ptr<ExchangeBatch> last;
		idx_t batch_count = 0;
		idx_t reader_count = 0;
		// Threads that wait for a batch
		vector<InterruptState> blocked_readers;
	};

	vector<InterruptState> TakeBlockedReaders(idx_t producer) override;
	void DropRows(idx_t producer) override;
	bool HasRoom(const ExchangeBatch &batch, const ExchangeRows &rows) const;
	// Whether all rows of a producer have a thread that reads them
	bool IsTaken(idx_t producer) const;
	// Returns false if there is nothing left for the thread.
	bool SelectProducer(ExchangeReader &reader);

	const idx_t readers_per_producer;
	const idx_t max_batch_bytes;
	// By producer
	vector<BatchQueue> queues;
};

} // namespace duckskein
} // namespace duckdb
