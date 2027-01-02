#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <atomic>

namespace duckdb {
class DatabaseInstance;

namespace duckskein {

struct MetricEntry {
	const char *name;
	const char *type;
	uint64_t value;
};

// Process-local lock-free counters for a DatabaseInstance, exposed alongside live gauges via duckskein_metrics().
class MetricsRegistry : public ObjectCacheEntry {
public:
	static shared_ptr<MetricsRegistry> Get(DatabaseInstance &db);

	void RecordAdaptiveAggBypass() {
		adaptive_agg_bypasses.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordAqeBroadcastSwitch() {
		aqe_broadcast_switches.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordAqeSkewJoin() {
		aqe_skew_joins.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordAqeStageShortCircuited() {
		aqe_stages_short_circuited.fetch_add(1, std::memory_order_relaxed);
	}
	void AddDppFilesPruned(uint64_t files) {
		dpp_files_pruned.fetch_add(files, std::memory_order_relaxed);
	}
	void RecordCoordinatorLocalFallbackNoWorkers() {
		coordinator_local_fallback_no_workers.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordCoordinatorLocalFallbackSingleWorker() {
		coordinator_local_fallback_single_worker.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordCoordinatorLocalFallbackUnsupported() {
		coordinator_local_fallback_unsupported.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordExchangeAutoSpooled() {
		exchange_auto_spooled.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordTransportConnectionOpened() {
		transport_connections_opened.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordTransportConnectionReused() {
		transport_connections_reused.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordCoordinatorQueryStarted() {
		coordinator_queries_started.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordCoordinatorQuerySucceeded() {
		coordinator_queries_succeeded.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordCoordinatorQueryFailed() {
		coordinator_queries_failed.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordCoordinatorQueryCancelled() {
		coordinator_queries_cancelled.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordQueryRetried() {
		queries_retried.fetch_add(1, std::memory_order_relaxed);
	}
	void AddExchangeBytesReceived(uint64_t bytes) {
		exchange_bytes_received.fetch_add(bytes, std::memory_order_relaxed);
	}
	void AddExchangeBytesSent(uint64_t bytes) {
		exchange_bytes_sent.fetch_add(bytes, std::memory_order_relaxed);
	}
	void AddExchangeRowsReceived(uint64_t rows) {
		exchange_rows_received.fetch_add(rows, std::memory_order_relaxed);
	}
	void AddExchangeRowsSent(uint64_t rows) {
		exchange_rows_sent.fetch_add(rows, std::memory_order_relaxed);
	}
	void RecordRuntimeFilterBuilt() {
		runtime_filters_built.fetch_add(1, std::memory_order_relaxed);
	}
	void AddRuntimeFilterBytesSent(uint64_t bytes) {
		runtime_filter_bytes_sent.fetch_add(bytes, std::memory_order_relaxed);
	}
	void RecordWorkerQueryAdmitted() {
		worker_queries_admitted.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordWorkerQueryRejected() {
		worker_queries_rejected.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordWorkerStageStarted() {
		worker_stages_started.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordWorkerStageCompleted() {
		worker_stages_completed.fetch_add(1, std::memory_order_relaxed);
	}
	void RecordWorkerStageFailed() {
		worker_stages_failed.fetch_add(1, std::memory_order_relaxed);
	}

	// Returns all counters and live gauges sorted alphabetically by metric name.
	vector<MetricEntry> Snapshot(DatabaseInstance &db) const;

	static string ObjectType() {
		return "duckskein_metrics";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// never evicted
		return optional_idx();
	}

private:
	std::atomic<uint64_t> adaptive_agg_bypasses {0};
	std::atomic<uint64_t> aqe_broadcast_switches {0};
	std::atomic<uint64_t> aqe_skew_joins {0};
	std::atomic<uint64_t> aqe_stages_short_circuited {0};
	std::atomic<uint64_t> coordinator_local_fallback_no_workers {0};
	std::atomic<uint64_t> coordinator_local_fallback_single_worker {0};
	std::atomic<uint64_t> coordinator_local_fallback_unsupported {0};
	std::atomic<uint64_t> coordinator_queries_cancelled {0};
	std::atomic<uint64_t> coordinator_queries_failed {0};
	std::atomic<uint64_t> coordinator_queries_started {0};
	std::atomic<uint64_t> coordinator_queries_succeeded {0};
	std::atomic<uint64_t> dpp_files_pruned {0};
	std::atomic<uint64_t> exchange_auto_spooled {0};
	std::atomic<uint64_t> exchange_bytes_received {0};
	std::atomic<uint64_t> exchange_bytes_sent {0};
	std::atomic<uint64_t> exchange_rows_received {0};
	std::atomic<uint64_t> exchange_rows_sent {0};
	std::atomic<uint64_t> queries_retried {0};
	std::atomic<uint64_t> runtime_filter_bytes_sent {0};
	std::atomic<uint64_t> runtime_filters_built {0};
	std::atomic<uint64_t> transport_connections_opened {0};
	std::atomic<uint64_t> transport_connections_reused {0};
	std::atomic<uint64_t> worker_queries_admitted {0};
	std::atomic<uint64_t> worker_queries_rejected {0};
	std::atomic<uint64_t> worker_stages_completed {0};
	std::atomic<uint64_t> worker_stages_failed {0};
	std::atomic<uint64_t> worker_stages_started {0};
};

} // namespace duckskein
} // namespace duckdb
