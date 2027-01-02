#include "duckskein/exchange/materialized_exchange.hpp"

#include "duckskein/common/wake_util.hpp"

namespace duckdb {
namespace duckskein {

MaterializedExchange::MaterializedExchange(idx_t expected_readers) : remaining_readers(expected_readers) {
}

void MaterializedExchange::WakeReaders(std::unique_lock<std::mutex> &guard) {
	vector<InterruptState> waiting;
	waiting.swap(blocked_readers);
	guard.unlock();
	WakeWaiters(waiting);
}

bool MaterializedExchange::Publish(unique_ptr<ColumnDataCollection> data) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		data.reset();
		published = true;
		WakeReaders(guard);
		return false;
	}
	if (remaining_readers == 0) {
		// No reader will ever observe this collection; drop it immediately.
		data.reset();
		published = true;
		WakeReaders(guard);
		return true;
	}
	collection = shared_ptr<ColumnDataCollection>(std::move(data));
	published = true;
	WakeReaders(guard);
	return true;
}

void MaterializedExchange::Fail(ErrorData error_p) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		return;
	}
	error = std::move(error_p);
	collection.reset();
	WakeReaders(guard);
}

shared_ptr<MaterializedReader> MaterializedExchange::OpenReader() {
	return make_shared_ptr<MaterializedReader>(shared_from_this());
}

bool MaterializedExchange::TryAcquire(shared_ptr<ColumnDataCollection> &out, const InterruptState &interrupt_state) {
	std::lock_guard<std::mutex> guard(lock);
	if (error.HasError()) {
		error.Throw();
	}
	if (!published) {
		blocked_readers.push_back(interrupt_state);
		return false;
	}
	out = collection;
	return true;
}

void MaterializedExchange::ThrowIfFailed() {
	std::lock_guard<std::mutex> guard(lock);
	if (error.HasError()) {
		error.Throw();
	}
}

void MaterializedExchange::ReleaseReader() {
	std::lock_guard<std::mutex> guard(lock);
	if (remaining_readers > 0) {
		remaining_readers--;
	}
	if (remaining_readers == 0) {
		collection.reset();
	}
}

bool MaterializedExchange::HasCollection() {
	std::lock_guard<std::mutex> guard(lock);
	return collection != nullptr;
}

MaterializedReader::MaterializedReader(shared_ptr<MaterializedExchange> exchange_p) : exchange(std::move(exchange_p)) {
}

MaterializedReader::~MaterializedReader() {
	Close();
}

ExchangePopResult MaterializedReader::Pop(ColumnDataLocalScanState &local_state,
                                          shared_ptr<ColumnDataCollection> &pinned_collection, DataChunk &output,
                                          idx_t &batch_index, const InterruptState &interrupt_state) {
	shared_ptr<ColumnDataCollection> local_collection;
	idx_t chunk_index = 0;
	idx_t segment_index = 0;
	idx_t row_index = 0;
	{
		std::lock_guard<std::mutex> guard(scan_lock);
		if (closed) {
			return ExchangePopResult::FINISHED;
		}
		if (!scan_initialized) {
			if (!exchange->TryAcquire(collection, interrupt_state)) {
				return ExchangePopResult::BLOCKED;
			}
			if (collection) {
				collection->InitializeScan(parallel_state);
			}
			scan_initialized = true;
		} else {
			exchange->ThrowIfFailed();
		}
		if (!collection) {
			return ExchangePopResult::FINISHED;
		}
		if (!collection->NextScanIndex(parallel_state.scan_state, chunk_index, segment_index, row_index)) {
			return ExchangePopResult::FINISHED;
		}
		batch_index = next_batch++;
		local_collection = collection;
	}
	// Pin the collection in the caller's thread-local state so zero-copy vectors stay valid until the next Pop.
	pinned_collection = local_collection;
	output.Reset();
	local_collection->ScanAtIndex(parallel_state, local_state, output, chunk_index, segment_index, row_index);
	return ExchangePopResult::ROWS;
}

void MaterializedReader::Close() {
	bool should_release = false;
	{
		std::lock_guard<std::mutex> guard(scan_lock);
		if (!closed) {
			closed = true;
			collection.reset();
			should_release = true;
		}
	}
	if (should_release) {
		exchange->ReleaseReader();
	}
}

} // namespace duckskein
} // namespace duckdb
