#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <list>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {

class ClientContext;

namespace duckskein {

// Cache key identifying one column at a pinned read-view snapshot (design doc 02 §12, DSK-OPT-022).
struct ColumnStatsKey {
	string table_id;
	string snapshot_id;
	string column_id;

	bool operator==(const ColumnStatsKey &other) const {
		return table_id == other.table_id && snapshot_id == other.snapshot_id && column_id == other.column_id;
	}
	bool operator!=(const ColumnStatsKey &other) const {
		return !(*this == other);
	}
};

struct ColumnStatsKeyHash {
	std::size_t operator()(const ColumnStatsKey &key) const noexcept;
};

struct HeavyHitterEntry {
	string key_repr;
	double frequency = 0.0;
};

// Skew factor projection used by the distributed optimizer and EXPLAIN (design doc 12 §8.3).
struct SkewFactorEstimate {
	double f_max = 1.0;
	bool uncertain = true;
};

// Per-column cardinality and skew statistics entry stored in the Coordinator StatisticsCatalog (design doc 02 §12).
struct ColumnStatisticsEntry {
	uint64_t estimated_ndv = 0;
	uint64_t row_count = 0;
	double null_fraction = 0.0;
	// Hottest non-NULL key share in [0.0, 1.0].
	double max_frequency = 0.0;
	bool is_skewed = false;
	vector<HeavyHitterEntry> heavy_hitters;
	bool is_provisional = false;
	// One of: "CATALOG" | "ANALYZE" | "BACKGROUND_SKETCH" | "SAMPLED" | "PROVISIONAL".
	string source = "PROVISIONAL";
	uint64_t sampled_rows = 0;
};

// Thread-safe per-instance Coordinator statistics catalog and bounded planning-time sampling helpers (design doc 02).
class StatisticsCatalog {
public:
	static constexpr idx_t DEFAULT_MAX_ENTRIES = 16384;

	explicit StatisticsCatalog(idx_t max_entries_p = DEFAULT_MAX_ENTRIES);

	// Inserts or replaces the entry for `key`, evicting the least-recently-used entry when at capacity.
	void Put(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry);

	// Inserts the entry only when `key` is absent (design doc 02 §12 concurrent ANALYZE / background sketch semantics).
	// Returns true if inserted, false if an existing entry was preserved.
	bool PutIfAbsent(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry);

	// Inserts when absent, or upgrades an existing provisional entry with a non-provisional entry.
	// Preserves any existing non-provisional entry. Returns true if installed/upgraded.
	bool PutIfAbsentOrProvisional(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry);

	// Returns a thread-safe value copy of the entry for `key`, or nullopt on miss.
	optional<ColumnStatisticsEntry> Lookup(const ColumnStatsKey &key) const;

	// Removes all cached column entries belonging to `table_id` in O(columns_of_table) and returns the count removed.
	idx_t InvalidateTable(const string &table_id);

	idx_t Size() const;
	idx_t MaxEntries() const {
		return max_entries;
	}
	void Clear();

	// Computes {f_max, uncertain} for `worker_count` workers:
	// - absent entry: {1.0 / max(1, W), true}
	// - present entry: {max(entry->max_frequency, 1.0 / max(1, W)), entry->is_provisional}.
	static SkewFactorEstimate ComputeSkewFactor(uint64_t worker_count, const ColumnStatisticsEntry *entry);

	// Estimates NDV via DuckDB HyperLogLog (p=14) and tracks heavy hitters via a bounded Space-Saving sketch.
	// When worker_count == 0, uses threshold > 0.05; otherwise uses max(0.05, 2.0 / worker_count).
	static ColumnStatisticsEntry EstimateNdvFromValues(const vector<Value> &values, uint64_t worker_count = 0);

	// Bounded planning-time column sampling (design doc 02 §7, doc 12 §8.3).
	// Never samples when `is_static_explain` is true, `max_sample_rows == 0`, or `budget_ms == 0`.
	static ColumnStatisticsEntry SampleColumnStats(ClientContext &context, const string &table_sql,
	                                               const string &column_name, uint64_t max_sample_rows,
	                                               uint64_t budget_ms, bool is_static_explain,
	                                               uint64_t worker_count = 0);

private:
	struct StoredEntry {
		ColumnStatisticsEntry stats;
		std::list<ColumnStatsKey>::iterator lru_it;
	};

	void EvictOldestLocked();
	void InsertNewLocked(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry);

	const idx_t max_entries;
	mutable std::mutex mu;
	mutable std::list<ColumnStatsKey> lru_order;
	std::unordered_map<ColumnStatsKey, StoredEntry, ColumnStatsKeyHash> entries;
	std::unordered_map<string, std::unordered_set<ColumnStatsKey, ColumnStatsKeyHash>> keys_by_table;
};

// Non-blocking, deduplicated asynchronous background HLL/NDV sketcher (duckskein_background_ndv_sketch, DSK-OPT-022).
// Owns at most one lazily started worker thread joined deterministically on Shutdown() / destruction.
class BackgroundNdvSketcher {
public:
	static constexpr idx_t DEFAULT_MAX_QUEUE_SIZE = 256;

	explicit BackgroundNdvSketcher(StatisticsCatalog &catalog_p, idx_t max_queue_size_p = DEFAULT_MAX_QUEUE_SIZE);
	~BackgroundNdvSketcher();

	BackgroundNdvSketcher(const BackgroundNdvSketcher &) = delete;
	BackgroundNdvSketcher &operator=(const BackgroundNdvSketcher &) = delete;
	BackgroundNdvSketcher(BackgroundNdvSketcher &&) = delete;
	BackgroundNdvSketcher &operator=(BackgroundNdvSketcher &&) = delete;

	// Never blocks planning:
	// - Non-provisional cache hit: returns cached entry with `out_provisional = false`.
	// - Cache miss or provisional cache entry: returns immediately with `out_provisional = true`, and when
	//   `background_enabled` is true enqueues at most one deduplicated background job per ColumnStatsKey.
	optional<ColumnStatisticsEntry> LookupOrSchedule(const ColumnStatsKey &key, bool background_enabled,
	                                                 std::function<ColumnStatisticsEntry()> compute_fn,
	                                                 bool &out_provisional);

	// Deterministically waits until all queued and active background sketch jobs finish (no sleeps).
	void FlushForTests();

	uint64_t ScheduledJobCount() const;
	uint64_t CompletedJobCount() const;
	uint64_t FailedJobCount() const;

	// Idempotently stops the worker thread and joins it before returning.
	void Shutdown();

private:
	struct SketchJob {
		ColumnStatsKey key;
		std::function<ColumnStatisticsEntry()> compute_fn;
	};

	void WorkerLoop();

	StatisticsCatalog &catalog;
	const idx_t max_queue_size;

	// Lock hierarchy: BackgroundNdvSketcher::mu may nest over StatisticsCatalog::mu (never the reverse).
	mutable std::mutex mu;
	std::condition_variable work_cv;
	std::condition_variable idle_cv;
	std::condition_variable shutdown_cv;
	std::deque<SketchJob> queue;
	std::unordered_set<ColumnStatsKey, ColumnStatsKeyHash> in_flight;
	std::thread worker_thread;
	bool worker_started = false;
	bool worker_exited = false;
	bool stopping = false;
	idx_t active_jobs = 0;
	uint64_t scheduled_jobs = 0;
	uint64_t completed_jobs = 0;
	uint64_t failed_jobs = 0;
};

} // namespace duckskein
} // namespace duckdb

namespace std {

template <>
struct hash<duckdb::duckskein::ColumnStatsKey> {
	std::size_t operator()(const duckdb::duckskein::ColumnStatsKey &key) const noexcept {
		return duckdb::duckskein::ColumnStatsKeyHash {}(key);
	}
};

} // namespace std
