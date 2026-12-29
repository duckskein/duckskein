#include "duckskein/exchange/exchange_input.hpp"

#include "duckdb/storage/storage_info.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/exchange.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// DuckDB makes a row group of a table from every batch, or merges those that are much smaller.
constexpr idx_t MAX_BATCH_ROWS = DEFAULT_ROW_GROUP_SIZE;

// One thread of a Worker sends the rows of an ordered stage. More threads than these would only wait for it.
constexpr idx_t MAX_READERS_PER_PRODUCER = 4;

void WakeReaders(const vector<InterruptState> &readers) {
	for (const auto &reader : readers) {
		reader.Callback();
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// ExchangeInput
//===--------------------------------------------------------------------===//

ExchangeInput::ExchangeInput(vector<Producer> producers_p, idx_t window_bytes_p, shared_ptr<MetricsRegistry> metrics_p)
    : window_bytes(window_bytes_p), metrics(std::move(metrics_p)), producers(producers_p.size()) {
	for (idx_t i = 0; i < producers.size(); i++) {
		producers[i].producer = std::move(producers_p[i]);
	}
}

void ExchangeInput::RecordReceived(const ExchangeRows &rows) const {
	if (metrics && !rows.chunk) {
		metrics->AddExchangeBytesReceived(rows.bytes);
	}
}

void ExchangeInput::Finish(idx_t producer) {
	std::unique_lock<std::mutex> guard(lock);
	producers[producer].finished = true;
	const auto readers = TakeBlockedReaders(producer);
	guard.unlock();
	WakeReaders(readers);
}

void ExchangeInput::Fail(ErrorData error_p) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		return;
	}
	error = std::move(error_p);
	vector<InterruptState> readers;
	for (idx_t producer = 0; producer < producers.size(); producer++) {
		DropRows(producer);
		const auto blocked = TakeBlockedReaders(producer);
		readers.insert(readers.end(), blocked.begin(), blocked.end());
	}
	guard.unlock();
	WakeReaders(readers);
}

void ExchangeInput::CloseProducers(idx_t first, std::unique_lock<std::mutex> &guard) {
	vector<InterruptState> readers;
	vector<idx_t> stopped;
	for (idx_t producer = first; producer < producers.size(); producer++) {
		DropRows(producer);
		if (producers[producer].finished) {
			continue;
		}
		producers[producer].finished = true;
		stopped.push_back(producer);
		const auto blocked = TakeBlockedReaders(producer);
		readers.insert(readers.end(), blocked.begin(), blocked.end());
	}
	guard.unlock();
	WakeReaders(readers);
	for (const auto producer : stopped) {
		producers[producer].producer.close();
	}
}

void ExchangeInput::ReturnCredit(idx_t producer, idx_t bytes, std::unique_lock<std::mutex> &guard) {
	auto &state = producers[producer];
	state.consumed_bytes += bytes;
	// A producer only waits once it has a full window under way, so it can be told about the credit in two steps.
	if (state.finished || state.consumed_bytes < window_bytes / 2) {
		return;
	}
	const auto credit = state.consumed_bytes;
	state.consumed_bytes = 0;
	guard.unlock();
	state.producer.grant_credit(credit);
}

//===--------------------------------------------------------------------===//
// UnorderedExchangeInput
//===--------------------------------------------------------------------===//

UnorderedExchangeInput::UnorderedExchangeInput(vector<Producer> producers_p, idx_t window_bytes,
                                               shared_ptr<MetricsRegistry> metrics_p)
    : ExchangeInput(std::move(producers_p), window_bytes, std::move(metrics_p)), queues(producers.size()) {
}

idx_t UnorderedExchangeInput::MaxReaders() const {
	return NumericLimits<idx_t>::Maximum();
}

void UnorderedExchangeInput::Push(idx_t producer, ExchangeRows rows) {
	std::unique_lock<std::mutex> guard(lock);
	if (producers[producer].finished || error.HasError()) {
		return;
	}
	RecordReceived(rows);
	queues[producer].push_back(std::move(rows));
	if (blocked_readers.empty()) {
		return;
	}
	// The others would find nothing. If this one ends without reading, it closes the input.
	const auto reader = std::move(blocked_readers.back());
	blocked_readers.pop_back();
	guard.unlock();
	reader.Callback();
}

vector<InterruptState> UnorderedExchangeInput::TakeBlockedReaders(idx_t) {
	vector<InterruptState> readers;
	readers.swap(blocked_readers);
	return readers;
}

void UnorderedExchangeInput::DropRows(idx_t producer) {
	queues[producer].clear();
}

// Returns a producer with rows.
optional_idx UnorderedExchangeInput::FindRows() {
	for (idx_t i = 0; i < queues.size(); i++) {
		const auto producer = (next_producer + i) % queues.size();
		if (!queues[producer].empty()) {
			// take turns, so that no producer has to wait for credit while the rows of another one are read
			next_producer = producer + 1;
			return producer;
		}
	}
	return optional_idx();
}

ExchangePopResult UnorderedExchangeInput::Pop(ExchangeReader &reader, ExchangeRows &rows,
                                              const InterruptState &interrupt_state) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		error.Throw();
	}
	const auto producer = FindRows();
	if (!producer.IsValid()) {
		reader.finished =
		    std::all_of(producers.begin(), producers.end(), [](const ProducerState &state) { return state.finished; });
		if (reader.finished) {
			return ExchangePopResult::FINISHED;
		}
		blocked_readers.push_back(interrupt_state);
		return ExchangePopResult::BLOCKED;
	}
	auto &queue = queues[producer.GetIndex()];
	rows = std::move(queue.front());
	queue.pop_front();
	if (reader.row_count == 0 || reader.row_count + rows.count > MAX_BATCH_ROWS) {
		reader.batch_index = next_batch_index++;
		reader.row_count = 0;
	}
	reader.row_count += rows.count;
	ReturnCredit(producer.GetIndex(), rows.bytes, guard);
	return ExchangePopResult::ROWS;
}

void UnorderedExchangeInput::Close(ExchangeReader &reader) {
	std::unique_lock<std::mutex> guard(lock);
	if (!reader.finished && !error.HasError()) {
		CloseProducers(0, guard);
	}
}

//===--------------------------------------------------------------------===//
// OrderedExchangeInput
//===--------------------------------------------------------------------===//

OrderedExchangeInput::OrderedExchangeInput(vector<Producer> producers_p, idx_t window_bytes, idx_t threads,
                                           shared_ptr<MetricsRegistry> metrics_p)
    : ExchangeInput(std::move(producers_p), window_bytes, std::move(metrics_p)),
      readers_per_producer(MinValue((threads + producers.size() - 1) / producers.size(), MAX_READERS_PER_PRODUCER)),
      // If DuckDB is short of memory, a sink only takes the rows with the smallest index of all threads. A thread
      // without a batch still counts with its last index. So a producer must be able to begin a new batch for it, even
      // if the other threads leave the rest of their batches in the window. Half of it may wait for credit to be
      // returned.
      max_batch_bytes(readers_per_producer == 1 ? NumericLimits<idx_t>::Maximum()
                                                : window_bytes / 2 / (readers_per_producer - 1)),
      queues(producers.size()) {
}

idx_t OrderedExchangeInput::MaxReaders() const {
	return readers_per_producer * producers.size();
}

bool OrderedExchangeInput::HasRoom(const ExchangeBatch &batch, const ExchangeRows &rows) const {
	return batch.row_count + rows.count <= MAX_BATCH_ROWS && batch.bytes + rows.bytes <= max_batch_bytes;
}

void OrderedExchangeInput::Push(idx_t producer, ExchangeRows rows) {
	std::unique_lock<std::mutex> guard(lock);
	if (producers[producer].finished || error.HasError()) {
		return;
	}
	RecordReceived(rows);
	auto &queue = queues[producer];
	optional<InterruptState> reader;
	if (queue.last) {
		// It gets the rows, or has to look for another batch, which may be the new one.
		std::swap(reader, queue.last->blocked_reader);
	}
	if (!queue.last || !HasRoom(*queue.last, rows)) {
		queue.last = make_shared_ptr<ExchangeBatch>();
		queue.last->index = queue.batch_count++;
		queue.batches.push_back(queue.last);
		if (!reader && !queue.blocked_readers.empty()) {
			reader = std::move(queue.blocked_readers.back());
			queue.blocked_readers.pop_back();
		}
	}
	auto &batch = *queue.last;
	batch.row_count += rows.count;
	batch.bytes += rows.bytes;
	batch.rows.push_back(std::move(rows));
	guard.unlock();
	if (reader) {
		reader->Callback();
	}
}

vector<InterruptState> OrderedExchangeInput::TakeBlockedReaders(idx_t producer) {
	auto &queue = queues[producer];
	vector<InterruptState> readers;
	readers.swap(queue.blocked_readers);
	if (queue.last && queue.last->blocked_reader) {
		readers.push_back(std::move(*queue.last->blocked_reader));
		queue.last->blocked_reader.reset();
	}
	return readers;
}

void OrderedExchangeInput::DropRows(idx_t producer) {
	queues[producer].batches.clear();
}

bool OrderedExchangeInput::IsTaken(idx_t producer) const {
	return producers[producer].finished && queues[producer].batches.empty();
}

bool OrderedExchangeInput::SelectProducer(ExchangeReader &reader) {
	if (reader.producer.IsValid() && !IsTaken(reader.producer.GetIndex())) {
		return true;
	}
	// Threads only leave a producer when all of its rows are taken, and prefer one that nobody reads. So there is
	// always a thread that can still go to the first producer with rows.
	optional_idx selected;
	auto fewest_readers = readers_per_producer;
	for (idx_t i = reader.producer.IsValid() ? reader.producer.GetIndex() + 1 : 0; i < producers.size(); i++) {
		if (!IsTaken(i) && queues[i].reader_count < fewest_readers) {
			fewest_readers = queues[i].reader_count;
			selected = i;
		}
	}
	if (!selected.IsValid()) {
		return false;
	}
	reader.producer = selected;
	queues[selected.GetIndex()].reader_count++;
	return true;
}

ExchangePopResult OrderedExchangeInput::Pop(ExchangeReader &reader, ExchangeRows &rows,
                                            const InterruptState &interrupt_state) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		error.Throw();
	}
	if (!reader.batch || reader.batch->rows.empty()) {
		if (reader.batch) {
			const auto producer = reader.producer.GetIndex();
			if (reader.batch == queues[producer].last && !producers[producer].finished) {
				reader.batch->blocked_reader = interrupt_state;
				return ExchangePopResult::BLOCKED;
			}
			reader.batch.reset();
		}
		if (!SelectProducer(reader)) {
			reader.finished = true;
			return ExchangePopResult::FINISHED;
		}
		auto &queue = queues[reader.producer.GetIndex()];
		if (queue.batches.empty()) {
			queue.blocked_readers.push_back(interrupt_state);
			return ExchangePopResult::BLOCKED;
		}
		reader.batch = std::move(queue.batches.front());
		queue.batches.pop_front();
		reader.batch_index = Exchange::GetBatchIndex(reader.producer.GetIndex(), producers.size(), reader.batch->index);
	}
	rows = std::move(reader.batch->rows.front());
	reader.batch->rows.pop_front();
	ReturnCredit(reader.producer.GetIndex(), rows.bytes, guard);
	return ExchangePopResult::ROWS;
}

void OrderedExchangeInput::Close(ExchangeReader &reader) {
	std::unique_lock<std::mutex> guard(lock);
	// The other threads may still need the rows in front of those that this one has read.
	if (!reader.finished && reader.producer.IsValid() && !error.HasError()) {
		CloseProducers(reader.producer.GetIndex(), guard);
	}
}

} // namespace duckskein
} // namespace duckdb
