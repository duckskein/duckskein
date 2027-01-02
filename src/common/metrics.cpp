#include "duckskein/common/metrics.hpp"

#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/execution/running_queries.hpp"

namespace duckdb {
namespace duckskein {

shared_ptr<MetricsRegistry> MetricsRegistry::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<MetricsRegistry>(ObjectType());
}

vector<MetricEntry> MetricsRegistry::Snapshot(DatabaseInstance &db) const {
	const auto &buffer_manager = BufferManager::GetBufferManager(db);
	const auto clusters = ClusterManager::Get(db);
	const auto running = RunningQueries::Get(db);
	const auto fallback_no_workers = coordinator_local_fallback_no_workers.load(std::memory_order_relaxed);
	const auto fallback_single_worker = coordinator_local_fallback_single_worker.load(std::memory_order_relaxed);
	const auto fallback_unsupported = coordinator_local_fallback_unsupported.load(std::memory_order_relaxed);
	// Kept in strict alphabetical order by metric name.
	return {
	    {"adaptive_agg_bypasses", "counter", adaptive_agg_bypasses.load(std::memory_order_relaxed)},
	    {"aqe_broadcast_switches", "counter", aqe_broadcast_switches.load(std::memory_order_relaxed)},
	    {"aqe_skew_joins", "counter", aqe_skew_joins.load(std::memory_order_relaxed)},
	    {"aqe_stages_short_circuited", "counter", aqe_stages_short_circuited.load(std::memory_order_relaxed)},
	    {"buffer_memory_limit_bytes", "gauge", buffer_manager.GetMaxMemory()},
	    {"buffer_memory_used_bytes", "gauge", buffer_manager.GetUsedMemory()},
	    {"clusters_configured", "gauge", clusters->ListClusters().size()},
	    {"coordinator_local_fallback_no_workers", "counter", fallback_no_workers},
	    {"coordinator_local_fallback_single_worker", "counter", fallback_single_worker},
	    {"coordinator_local_fallback_unsupported", "counter", fallback_unsupported},
	    {"coordinator_local_fallbacks", "counter", fallback_no_workers + fallback_single_worker + fallback_unsupported},
	    {"coordinator_queries_active", "gauge", running->List().size()},
	    {"coordinator_queries_cancelled", "counter", coordinator_queries_cancelled.load(std::memory_order_relaxed)},
	    {"coordinator_queries_failed", "counter", coordinator_queries_failed.load(std::memory_order_relaxed)},
	    {"coordinator_queries_started", "counter", coordinator_queries_started.load(std::memory_order_relaxed)},
	    {"coordinator_queries_succeeded", "counter", coordinator_queries_succeeded.load(std::memory_order_relaxed)},
	    {"dpp_files_pruned", "counter", dpp_files_pruned.load(std::memory_order_relaxed)},
	    {"exchange_auto_spooled", "counter", exchange_auto_spooled.load(std::memory_order_relaxed)},
	    {"exchange_bytes_received", "counter", exchange_bytes_received.load(std::memory_order_relaxed)},
	    {"exchange_bytes_sent", "counter", exchange_bytes_sent.load(std::memory_order_relaxed)},
	    {"exchange_rows_received", "counter", exchange_rows_received.load(std::memory_order_relaxed)},
	    {"exchange_rows_sent", "counter", exchange_rows_sent.load(std::memory_order_relaxed)},
	    {"queries_retried", "counter", queries_retried.load(std::memory_order_relaxed)},
	    {"runtime_filter_bytes_sent", "counter", runtime_filter_bytes_sent.load(std::memory_order_relaxed)},
	    {"runtime_filters_built", "counter", runtime_filters_built.load(std::memory_order_relaxed)},
	    {"transport_connections_opened", "counter", transport_connections_opened.load(std::memory_order_relaxed)},
	    {"transport_connections_reused", "counter", transport_connections_reused.load(std::memory_order_relaxed)},
	    {"worker_queries_active", "gauge", clusters->ActiveWorkerQueries()},
	    {"worker_queries_admitted", "counter", worker_queries_admitted.load(std::memory_order_relaxed)},
	    {"worker_queries_rejected", "counter", worker_queries_rejected.load(std::memory_order_relaxed)},
	    {"worker_stages_completed", "counter", worker_stages_completed.load(std::memory_order_relaxed)},
	    {"worker_stages_failed", "counter", worker_stages_failed.load(std::memory_order_relaxed)},
	    {"worker_stages_started", "counter", worker_stages_started.load(std::memory_order_relaxed)},
	};
}

} // namespace duckskein
} // namespace duckdb
