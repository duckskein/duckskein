#include "duckskein/exchange/exchange_input.hpp"

#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/wake_util.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// DuckDB makes a row group of a table from every batch, or merges those that are much smaller.
constexpr idx_t MAX_BATCH_ROWS = DEFAULT_ROW_GROUP_SIZE;

// One thread of a Worker sends the rows of an ordered stage. More threads than these would only wait for it.
constexpr idx_t MAX_READERS_PER_PRODUCER = 4;

void WakeReaders(const vector<InterruptState> &readers) {
	WakeWaiters(readers);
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
		// Collect blocked readers BEFORE DropRows resets `queue.last` (which may hold a blocked_reader).
		const auto blocked = TakeBlockedReaders(producer);
		readers.insert(readers.end(), blocked.begin(), blocked.end());
		DropRows(producer);
	}
	guard.unlock();
	WakeReaders(readers);
}

void ExchangeInput::CloseAll() {
	std::unique_lock<std::mutex> guard(lock);
	if (!error.HasError()) {
		CloseProducers(0, guard);
	}
}

void ExchangeInput::CloseProducers(idx_t first, std::unique_lock<std::mutex> &guard) {
	vector<InterruptState> readers;
	vector<idx_t> stopped;
	for (idx_t producer = first; producer < producers.size(); producer++) {
		// Collect blocked readers BEFORE DropRows resets `queue.last` (which may hold a blocked_reader).
		const auto blocked = TakeBlockedReaders(producer);
		readers.insert(readers.end(), blocked.begin(), blocked.end());
		DropRows(producer);
		producers[producer].closed = true;
		if (producers[producer].finished) {
			continue;
		}
		producers[producer].finished = true;
		stopped.push_back(producer);
	}
	guard.unlock();
	WakeReaders(readers);
	for (const auto producer : stopped) {
		producers[producer].producer.close();
	}
}

void ExchangeInput::ReturnCredit(idx_t producer, idx_t bytes, std::unique_lock<std::mutex> &guard) {
	auto &state = producers[producer];
	state.inflight_bytes -= MinValue(bytes, state.inflight_bytes);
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

void ExchangeInput::ChargeInflightOrFail(idx_t producer, const ExchangeRows &rows,
                                         std::unique_lock<std::mutex> &guard) {
	if (!rows.message.get() || rows.bytes == 0) {
		return;
	}
	auto &state = producers[producer];
	// Allow a single frame whenever the producer still has room under its advertised window (inflight_bytes <
	// window_bytes), so an indivisible wide row sent while credit is open never trips a false positive. Once at or
	// above window_bytes, allow at most 2x window_bytes + 4 MiB total in-flight slack for concurrent producer threads
	// pacing at the window edge.
	constexpr idx_t CONCURRENT_SLACK_BYTES = 4ULL * 1024 * 1024;
	const idx_t double_window =
	    window_bytes > NumericLimits<idx_t>::Maximum() / 2 ? NumericLimits<idx_t>::Maximum() : window_bytes * 2;
	const idx_t max_inflight = double_window > NumericLimits<idx_t>::Maximum() - CONCURRENT_SLACK_BYTES
	                               ? NumericLimits<idx_t>::Maximum()
	                               : double_window + CONCURRENT_SLACK_BYTES;
	const bool exceeds = state.inflight_bytes >= window_bytes &&
	                     (rows.bytes > max_inflight || state.inflight_bytes > max_inflight - rows.bytes);
	if (exceeds) {
		const auto msg = StringUtil::Format("remote producer %llu exceeded exchange credit window (%llu + %llu > %llu)",
		                                    producer, state.inflight_bytes, rows.bytes, max_inflight);
		ErrorData err;
		try {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CREDIT_EXCEEDED", msg);
		} catch (const std::exception &ex) {
			err = ErrorData(ex);
		}
		guard.unlock();
		Fail(err);
		err.Throw();
	}
	state.inflight_bytes += rows.bytes;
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
	ChargeInflightOrFail(producer, rows, guard);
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
	producers[producer].inflight_bytes = 0;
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
                                           shared_ptr<MetricsRegistry> metrics_p,
                                           optional_ptr<BufferManager> buffer_manager_p, vector<LogicalType> types_p)
    : ExchangeInput(std::move(producers_p), window_bytes, std::move(metrics_p)),
      readers_per_producer(MinValue((threads + producers.size() - 1) / producers.size(), MAX_READERS_PER_PRODUCER)),
      // If DuckDB is short of memory, a sink only takes the rows with the smallest index of all threads. A thread
      // without a batch still counts with its last index. So a producer must be able to begin a new batch for it, even
      // if the other threads leave the rest of their batches in the window. Half of it may wait for credit to be
      // returned.
      max_batch_bytes(readers_per_producer == 1 ? NumericLimits<idx_t>::Maximum()
                                                : window_bytes / 2 / (readers_per_producer - 1)),
      buffer_manager(buffer_manager_p), types(std::move(types_p)),
      spill_oom_error(ExceptionType::OUT_OF_MEMORY, "out of memory"), queues(producers.size()) {
}

idx_t OrderedExchangeInput::MaxReaders() const {
	return readers_per_producer * producers.size();
}

bool OrderedExchangeInput::HasRoom(const ExchangeBatch &batch, const ExchangeRows &rows) const {
	return batch.row_count + rows.count <= MAX_BATCH_ROWS && batch.bytes + rows.bytes <= max_batch_bytes;
}

bool OrderedExchangeInput::IsProducerBlockedLocked(idx_t producer) const {
	if (producers[producer].finished) {
		return false;
	}
	const auto &queue = queues[producer];
	return queue.spilling_waiters > 0 || !queue.blocked_readers.empty() ||
	       (queue.last && queue.last->blocked_reader.has_value());
}

bool OrderedExchangeInput::HasBlockedEarlierReaderLocked(idx_t producer) const {
	for (idx_t i = 0; i < producer; i++) {
		if (IsProducerBlockedLocked(i)) {
			return true;
		}
	}
	return false;
}

void OrderedExchangeInput::SpillQueueLocked(idx_t producer, optional<ExchangeRows> extra,
                                            std::unique_lock<std::mutex> &guard) {
	auto &queue = queues[producer];
	if (buffer_manager && !types.empty()) {
		do {
			idx_t total_items = extra.has_value() ? 1 : 0;
			for (const auto &batch : queue.batches) {
				total_items += batch->rows.size();
			}
			if (total_items == 0) {
				return;
			}
			// Pre-reserve BEFORE moving any rows so std::bad_alloc never leaves moved-from rows in `queue.batches`.
			vector<ExchangeRows> to_spill;
			to_spill.reserve(total_items);
			idx_t credit_bytes = 0;
			for (auto &batch : queue.batches) {
				for (auto &existing : batch->rows) {
					if (!existing.early_credited) {
						credit_bytes += existing.bytes;
					}
					to_spill.push_back(std::move(existing));
				}
			}
			queue.batches.clear();
			queue.last.reset();
			queue.uncredited_bytes = 0;
			if (extra.has_value()) {
				credit_bytes += extra->bytes;
				to_spill.push_back(std::move(*extra));
				extra.reset();
			}
			// Reserve batch index 0 exclusively for `queue.spilled` and move `queue.spilled` out BEFORE unlocking so
			// both DecodeRows and BufferManager disk-spill Append() execute strictly outside
			// OrderedExchangeInput::lock.
			queue.batch_count = MaxValue<idx_t>(queue.batch_count, 1);
			queue.spilling = true;
			unique_ptr<ColumnDataCollection> spilled_local = std::move(queue.spilled);
			ColumnDataAppendState append_local = std::move(queue.spill_append);
			queue.spill_append = ColumnDataAppendState {};
			auto &bm = *buffer_manager;
			auto &allocator = bm.GetBufferAllocator();
			guard.unlock();

			auto append_chunk = [&](DataChunk &chunk) {
				if (chunk.size() == 0) {
					return;
				}
				if (!spilled_local) {
					spilled_local = make_uniq<ColumnDataCollection>(bm, types);
					spilled_local->InitializeAppend(append_local);
				}
				spilled_local->Append(append_local, chunk);
			};
			try {
				for (auto &item : to_spill) {
					if (item.chunk) {
						append_chunk(*item.chunk);
					} else if (item.message.GetSize() > 0) {
						DataChunk chunk;
						ChunkCodec::DecodeRows(item.message.get(), item.message.GetSize(), types, chunk, allocator);
						append_chunk(chunk);
					}
					item.chunk.reset();
					item.message.Reset();
				}
			} catch (...) {
				// Release local spill buffers immediately before attempting ErrorData construction.
				to_spill.clear();
				append_local = ColumnDataAppendState {};
				spilled_local.reset();
				ErrorData spill_err;
				try {
					try {
						throw;
					} catch (const std::exception &ex) {
						spill_err = ErrorData(ex);
					} catch (...) {
					}
				} catch (...) {
				}
				guard.lock();
				queue.spilling = false;
				const bool fail_all = !error.HasError();
				if (fail_all) {
					// Fail the exchange so subsequent Pop() calls cannot silently truncate dropped rows; fall back
					// to the pre-allocated OOM ErrorData with zero heap allocation under hard std::bad_alloc.
					error = spill_err.HasError() ? std::move(spill_err) : std::move(spill_oom_error);
				}
				// Wake blocked readers per producer with zero heap allocations so std::bad_alloc cannot lose wakeups.
				const idx_t start_p = fail_all ? 0 : producer;
				const idx_t end_p = fail_all ? producers.size() : producer + 1;
				for (idx_t p = start_p; p < end_p; p++) {
					vector<InterruptState> blocked;
					optional<InterruptState> batch_reader;
					unique_ptr<ColumnDataCollection> drop_spilled;
					auto &pq = queues[p];
					blocked.swap(pq.blocked_readers);
					if (pq.last && pq.last->blocked_reader) {
						std::swap(batch_reader, pq.last->blocked_reader);
					}
					if (fail_all) {
						pq.spill_append = ColumnDataAppendState {};
						drop_spilled = std::move(pq.spilled);
						DropRows(p);
					}
					guard.unlock();
					drop_spilled.reset();
					for (const auto &r : blocked) {
						try {
							r.Callback();
						} catch (...) {
						}
					}
					if (batch_reader) {
						try {
							batch_reader->Callback();
						} catch (...) {
						}
					}
					if (p + 1 < end_p) {
						guard.lock();
					}
				}
				throw;
			}

			guard.lock();
			queue.spilling = false;
			if (producers[producer].closed || error.HasError()) {
				auto readers = TakeBlockedReaders(producer);
				guard.unlock();
				append_local = ColumnDataAppendState {};
				spilled_local.reset();
				WakeReaders(readers);
				guard.lock();
				return;
			}
			// Retain `spilled_local` even if normal Finish(producer) arrived while decoding; only consumer Close/Fail
			// discards unread rows.
			queue.spilled = std::move(spilled_local);
			queue.spill_append = std::move(append_local);
			auto readers = TakeBlockedReaders(producer);
			// Wake blocked readers strictly before ReturnCredit() so an OOM inside grant_credit cannot drop readers.
			if (!readers.empty()) {
				guard.unlock();
				WakeReaders(readers);
				guard.lock();
			}
			if (!producers[producer].closed && !error.HasError()) {
				ReturnCredit(producer, credit_bytes, guard);
			}
			if (!guard.owns_lock()) {
				guard.lock();
			}
		} while (!producers[producer].finished && !error.HasError() && queue.reader_count == 0 && !queue.spill_frozen &&
		         !queue.spilling && queue.uncredited_bytes > 0 &&
		         queue.uncredited_bytes + producers[producer].consumed_bytes >= window_bytes / 2 &&
		         HasBlockedEarlierReaderLocked(producer));
		return;
	}

	// Fallback when constructed without BufferManager (direct unit tests): mark buffered rows early-credited so
	// credit returns without double-granting in Pop().
	idx_t credit_bytes = 0;
	for (auto &batch : queue.batches) {
		for (auto &existing : batch->rows) {
			if (!existing.early_credited) {
				existing.early_credited = true;
				credit_bytes += existing.bytes;
			}
		}
	}
	queue.uncredited_bytes = 0;
	if (extra.has_value()) {
		extra->early_credited = true;
		credit_bytes += extra->bytes;
		if (!queue.last || !HasRoom(*queue.last, *extra)) {
			queue.last = make_shared_ptr<ExchangeBatch>();
			queue.last->index = queue.batch_count++;
			queue.batches.push_back(queue.last);
		}
		queue.last->row_count += extra->count;
		queue.last->bytes += extra->bytes;
		queue.last->rows.push_back(std::move(*extra));
		extra.reset();
	}
	if (credit_bytes > 0) {
		ReturnCredit(producer, credit_bytes, guard);
		if (!guard.owns_lock()) {
			guard.lock();
		}
	}
}

void OrderedExchangeInput::SpillHigherProducersLocked(idx_t blocked_producer,
                                                      const std::function<bool()> &still_waiting,
                                                      std::unique_lock<std::mutex> &guard) {
	queues[blocked_producer].spilling_waiters++;
	struct WaiterGuard {
		OrderedExchangeInput &self;
		idx_t producer;
		std::unique_lock<std::mutex> &guard;
		~WaiterGuard() noexcept {
			if (!guard.owns_lock()) {
				guard.lock();
			}
			self.queues[producer].spilling_waiters--;
		}
	} waiter_guard {*this, blocked_producer, guard};

	for (idx_t q = blocked_producer + 1; q < producers.size(); q++) {
		if (!still_waiting()) {
			break;
		}
		auto &queue = queues[q];
		if (producers[q].finished || queue.reader_count != 0 || queue.spill_frozen || queue.spilling) {
			continue;
		}
		const bool should_spill =
		    (queue.spilled != nullptr && !queue.batches.empty()) ||
		    (queue.uncredited_bytes > 0 && queue.uncredited_bytes + producers[q].consumed_bytes >= window_bytes / 2);
		if (should_spill) {
			SpillQueueLocked(q, optional<ExchangeRows>(), guard);
		}
	}
}

void OrderedExchangeInput::Push(idx_t producer, ExchangeRows rows) {
	std::unique_lock<std::mutex> guard(lock);
	if (producers[producer].finished || error.HasError()) {
		return;
	}
	ChargeInflightOrFail(producer, rows, guard);
	RecordReceived(rows);
	auto &queue = queues[producer];

	// Demand-driven deadlock prevention when consumer_threads < producer_count above a streaming BROADCAST/HASH:
	// spill unread rows for a higher-numbered producer ONLY while an earlier sibling's reader is actually blocked
	// waiting for rows, preserving strict credit backpressure for paused cursors and LIMIT queries.
	const bool blocked_behind_earlier =
	    queue.reader_count == 0 && !queue.spill_frozen && !queue.spilling && HasBlockedEarlierReaderLocked(producer);
	const bool should_spill_or_credit =
	    blocked_behind_earlier &&
	    (queue.spilled != nullptr ||
	     queue.uncredited_bytes + producers[producer].consumed_bytes + rows.bytes >= window_bytes / 2);

	if (should_spill_or_credit) {
		SpillQueueLocked(producer, std::move(rows), guard);
		return;
	}

	queue.uncredited_bytes += rows.bytes;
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
	auto &queue = queues[producer];
	queue.batches.clear();
	queue.last.reset();
	queue.spilled.reset();
	queue.spill_append = ColumnDataAppendState {};
	queue.uncredited_bytes = 0;
	producers[producer].inflight_bytes = 0;
}

bool OrderedExchangeInput::IsTaken(idx_t producer) const {
	const auto &queue = queues[producer];
	return producers[producer].finished && !queue.spilling && !queue.spilled && queue.batches.empty();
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
	auto scan_owned_spilled = [&]() -> bool {
		while (reader.spilled) {
			auto chunk = make_uniq<DataChunk>();
			chunk->Initialize(buffer_manager->GetBufferAllocator(), types);
			if (reader.spilled->Scan(reader.spill_scan, *chunk)) {
				if (chunk->size() == 0) {
					continue;
				}
				rows = ExchangeRows {};
				rows.count = chunk->size();
				rows.bytes = 0;
				rows.early_credited = true;
				rows.chunk = std::move(chunk);
				return true;
			}
			reader.spilled.reset();
		}
		return false;
	};

	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		reader.spilled.reset();
		error.Throw();
	}
	while (reader.spilled || !reader.batch || reader.batch->rows.empty()) {
		if (reader.spilled) {
			// Scan exclusively-owned batch 0 strictly outside `lock` so disk unswizzling never stalls IoReactor
			// Push().
			guard.unlock();
			if (scan_owned_spilled()) {
				return ExchangePopResult::ROWS;
			}
			guard.lock();
			if (error.HasError()) {
				error.Throw();
			}
			continue;
		}
		if (reader.batch) {
			const auto producer = reader.producer.GetIndex();
			if (reader.batch == queues[producer].last && !producers[producer].finished) {
				// Spill higher producers BEFORE publishing `interrupt_state` so IoReactor can never spin on
				// Executor::RescheduleTask while we decode/spill or livelock if SpillQueueLocked throws.
				SpillHigherProducersLocked(
				    producer,
				    [&]() {
					    return !error.HasError() && !producers[producer].finished &&
					           reader.batch == queues[producer].last && reader.batch->rows.empty();
				    },
				    guard);
				if (error.HasError()) {
					reader.spilled.reset();
					error.Throw();
				}
				if (!reader.batch->rows.empty()) {
					break;
				}
				if (reader.batch == queues[producer].last && !producers[producer].finished) {
					reader.batch->blocked_reader = interrupt_state;
					return ExchangePopResult::BLOCKED;
				}
			}
			reader.batch.reset();
		}
		if (!SelectProducer(reader)) {
			reader.finished = true;
			return ExchangePopResult::FINISHED;
		}
		const auto producer = reader.producer.GetIndex();
		auto &queue = queues[producer];
		if (queue.spilling) {
			queue.blocked_readers.push_back(interrupt_state);
			return ExchangePopResult::BLOCKED;
		}
		if (queue.spilled) {
			// Transfer exclusive ownership of spilled batch 0 to this single reader so sibling readers of the same
			// producer advance directly to `queue.batches` (index >= 1) and never emit a duplicate batch_index.
			queue.spill_append = ColumnDataAppendState {};
			queue.spill_frozen = true;
			reader.spilled = std::move(queue.spilled);
			reader.spilled->InitializeScan(reader.spill_scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
			reader.batch_index = Exchange::GetBatchIndex(producer, producers.size(), 0);
			continue;
		}
		if (queue.batches.empty()) {
			SpillHigherProducersLocked(
			    producer,
			    [&]() {
				    return !error.HasError() && !producers[producer].finished && !queues[producer].spilling &&
				           !queues[producer].spilled && queues[producer].batches.empty();
			    },
			    guard);
			if (error.HasError()) {
				reader.spilled.reset();
				error.Throw();
			}
			if (producers[producer].finished || queues[producer].spilling || queues[producer].spilled ||
			    !queues[producer].batches.empty()) {
				continue;
			}
			queues[producer].blocked_readers.push_back(interrupt_state);
			return ExchangePopResult::BLOCKED;
		}
		reader.batch = std::move(queue.batches.front());
		queue.batches.pop_front();
		reader.batch_index = Exchange::GetBatchIndex(producer, producers.size(), reader.batch->index);
	}
	rows = std::move(reader.batch->rows.front());
	reader.batch->rows.pop_front();
	auto &queue = queues[reader.producer.GetIndex()];
	if (!rows.early_credited) {
		queue.uncredited_bytes -= MinValue(queue.uncredited_bytes, rows.bytes);
		ReturnCredit(reader.producer.GetIndex(), rows.bytes, guard);
	}
	return ExchangePopResult::ROWS;
}

void OrderedExchangeInput::Close(ExchangeReader &reader) {
	reader.spilled.reset();
	std::unique_lock<std::mutex> guard(lock);
	// The other threads may still need the rows in front of those that this one has read.
	if (!reader.finished && reader.producer.IsValid() && !error.HasError()) {
		CloseProducers(reader.producer.GetIndex(), guard);
	}
}

} // namespace duckskein
} // namespace duckdb
