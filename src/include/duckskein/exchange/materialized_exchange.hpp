#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckskein/exchange/exchange_input.hpp"

#include <mutex>

namespace duckdb {
namespace duckskein {

class MaterializedExchange;

// An independent cursor over a Worker-local MaterializedExchange. Multiple consumers scan concurrently without
// interfering with each other; closing or destroying the reader decrements the exchange's remaining-reader reference
// count so the materialized collection is freed immediately once all consumers finish.
class MaterializedReader {
public:
	explicit MaterializedReader(shared_ptr<MaterializedExchange> exchange_p);
	~MaterializedReader();

	MaterializedReader(const MaterializedReader &) = delete;
	MaterializedReader &operator=(const MaterializedReader &) = delete;

	ExchangePopResult Pop(ColumnDataLocalScanState &local_state, shared_ptr<ColumnDataCollection> &pinned_collection,
	                      DataChunk &output, idx_t &batch_index, const InterruptState &interrupt_state);
	void Close();

private:
	const shared_ptr<MaterializedExchange> exchange;
	std::mutex scan_lock;
	shared_ptr<ColumnDataCollection> collection;
	ColumnDataParallelScanState parallel_state;
	idx_t next_batch = 0;
	bool scan_initialized = false;
	bool closed = false;
};

// Stores one Worker's materialized partition of a stage in a BufferManager-backed ColumnDataCollection for one or more
// local downstream readers. Never blocks DuckDB executor threads: readers return BLOCKED and wake via InterruptState.
class MaterializedExchange : public enable_shared_from_this<MaterializedExchange> {
public:
	explicit MaterializedExchange(idx_t expected_readers);

	MaterializedExchange(const MaterializedExchange &) = delete;
	MaterializedExchange &operator=(const MaterializedExchange &) = delete;

	// Publishes the finished collection and wakes all blocked readers. Returns false if the exchange has already
	// failed; frees the collection immediately when failed or when no readers remain.
	bool Publish(unique_ptr<ColumnDataCollection> data);
	// Fails the exchange, drops the stored collection, and wakes all blocked readers.
	void Fail(ErrorData error_p);

	shared_ptr<MaterializedReader> OpenReader();

	// Attempts to acquire the published collection. Returns false and registers `interrupt_state` if not yet published.
	// Throws if the exchange has failed.
	bool TryAcquire(shared_ptr<ColumnDataCollection> &out, const InterruptState &interrupt_state);
	void ThrowIfFailed();
	void ReleaseReader();

	// For unit tests and lifecycle verification.
	bool HasCollection();

private:
	void WakeReaders(std::unique_lock<std::mutex> &guard);

	std::mutex lock;
	shared_ptr<ColumnDataCollection> collection;
	bool published = false;
	idx_t remaining_readers = 0;
	ErrorData error;
	vector<InterruptState> blocked_readers;
};

} // namespace duckskein
} // namespace duckdb
