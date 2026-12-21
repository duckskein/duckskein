#include "duckskein/statistics/statistics_catalog.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hyperloglog.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_parameters.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckskein/error.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>

namespace duckdb {
namespace duckskein {

namespace {

static constexpr double BASE_HEAVY_HITTER_THRESHOLD = 0.05;

static string QuoteSqlIdentifier(const string &identifier) {
	string quoted;
	quoted.reserve(identifier.size() + 2);
	quoted.push_back('"');
	for (const char ch : identifier) {
		if (ch == '"') {
			quoted.push_back('"');
		}
		quoted.push_back(ch);
	}
	quoted.push_back('"');
	return quoted;
}

static ColumnStatisticsEntry MakeProvisionalEntry() {
	ColumnStatisticsEntry entry;
	entry.is_provisional = true;
	entry.source = "PROVISIONAL";
	entry.sampled_rows = 0;
	return entry;
}

static std::size_t HashCombine(std::size_t seed, std::size_t value) noexcept {
	return seed ^ (value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
}

} // namespace

//===--------------------------------------------------------------------===//
// ColumnStatsKeyHash
//===--------------------------------------------------------------------===//

std::size_t ColumnStatsKeyHash::operator()(const ColumnStatsKey &key) const noexcept {
	std::size_t h = std::hash<string> {}(key.table_id);
	h = HashCombine(h, std::hash<string> {}(key.snapshot_id));
	h = HashCombine(h, std::hash<string> {}(key.column_id));
	return h;
}

//===--------------------------------------------------------------------===//
// StatisticsCatalog
//===--------------------------------------------------------------------===//

void StatisticsCatalog::Put(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry) {
	std::lock_guard<std::mutex> lock(mu);
	entries[key] = entry;
}

bool StatisticsCatalog::PutIfAbsent(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry) {
	std::lock_guard<std::mutex> lock(mu);
	return entries.emplace(key, entry).second;
}

optional<ColumnStatisticsEntry> StatisticsCatalog::Lookup(const ColumnStatsKey &key) const {
	std::lock_guard<std::mutex> lock(mu);
	const auto it = entries.find(key);
	if (it == entries.end()) {
		return nullopt;
	}
	return it->second;
}

idx_t StatisticsCatalog::InvalidateTable(const string &table_id) {
	std::lock_guard<std::mutex> lock(mu);
	idx_t removed = 0;
	for (auto it = entries.begin(); it != entries.end();) {
		if (it->first.table_id == table_id) {
			it = entries.erase(it);
			removed++;
		} else {
			++it;
		}
	}
	return removed;
}

idx_t StatisticsCatalog::Size() const {
	std::lock_guard<std::mutex> lock(mu);
	return entries.size();
}

void StatisticsCatalog::Clear() {
	std::lock_guard<std::mutex> lock(mu);
	entries.clear();
}

SkewFactorEstimate StatisticsCatalog::ComputeSkewFactor(uint64_t worker_count, const ColumnStatisticsEntry *entry) {
	const uint64_t effective_workers = worker_count == 0 ? 1ULL : worker_count;
	const double uniform_share = 1.0 / static_cast<double>(effective_workers);
	if (entry == nullptr) {
		return SkewFactorEstimate {uniform_share, true};
	}
	double observed_max = entry->max_frequency;
	if (!std::isfinite(observed_max) || observed_max < 0.0) {
		observed_max = 0.0;
	} else if (observed_max > 1.0) {
		observed_max = 1.0;
	}
	return SkewFactorEstimate {std::max(observed_max, uniform_share), entry->is_provisional};
}

ColumnStatisticsEntry StatisticsCatalog::EstimateNdvFromValues(const vector<Value> &values, uint64_t worker_count) {
	ColumnStatisticsEntry entry;
	entry.row_count = static_cast<uint64_t>(values.size());
	entry.sampled_rows = static_cast<uint64_t>(values.size());
	entry.is_provisional = false;
	entry.source = "SAMPLED";

	if (values.empty()) {
		return entry;
	}

	auto hll = make_uniq<HyperLogLogP<14>>();
	std::unordered_map<string, uint64_t> counts;
	uint64_t null_count = 0;

	for (const auto &val : values) {
		if (val.IsNull()) {
			null_count++;
			continue;
		}
		hll->InsertElement(val.Hash());
		counts[val.ToString()]++;
	}

	const double total_rows = static_cast<double>(values.size());
	entry.null_fraction = static_cast<double>(null_count) / total_rows;
	const uint64_t non_null_count = static_cast<uint64_t>(values.size()) - null_count;
	if (non_null_count == 0) {
		return entry;
	}

	entry.estimated_ndv = std::clamp<uint64_t>(static_cast<uint64_t>(hll->Count()), 1ULL, non_null_count);

	const double hh_threshold = worker_count == 0
	                                ? BASE_HEAVY_HITTER_THRESHOLD
	                                : std::max(BASE_HEAVY_HITTER_THRESHOLD, 2.0 / static_cast<double>(worker_count));

	uint64_t max_key_count = 0;
	for (const auto &kv : counts) {
		if (kv.second > max_key_count) {
			max_key_count = kv.second;
		}
		const double freq = static_cast<double>(kv.second) / total_rows;
		if (freq > hh_threshold) {
			entry.heavy_hitters.push_back(HeavyHitterEntry {kv.first, freq});
		}
	}

	entry.max_frequency = static_cast<double>(max_key_count) / total_rows;
	std::sort(entry.heavy_hitters.begin(), entry.heavy_hitters.end(),
	          [](const HeavyHitterEntry &lhs, const HeavyHitterEntry &rhs) {
		          if (lhs.frequency != rhs.frequency) {
			          return lhs.frequency > rhs.frequency;
		          }
		          return lhs.key_repr < rhs.key_repr;
	          });
	// Frequencies > 0.05 sum to <= 1.0, so at most 19 heavy hitters can ever exceed the threshold.
	entry.is_skewed = !entry.heavy_hitters.empty();
	return entry;
}

ColumnStatisticsEntry StatisticsCatalog::SampleColumnStats(ClientContext &context, const string &table_sql,
                                                           const string &column_name, uint64_t max_sample_rows,
                                                           uint64_t budget_ms, bool is_static_explain) {
	// Static EXPLAIN must never trigger planning-time sampling (design doc 02 §14, doc 12 §8.3).
	if (is_static_explain || max_sample_rows == 0 || budget_ms == 0) {
		return MakeProvisionalEntry();
	}
	if (table_sql.empty() || column_name.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
		                    "table_sql and column_name must be non-empty for planning-time column sampling");
	}

	const auto start_time = std::chrono::steady_clock::now();
	const string sample_sql =
	    StringUtil::Format("SELECT %s FROM %s LIMIT %llu", QuoteSqlIdentifier(column_name), table_sql, max_sample_rows);

	auto result = context.Query(sample_sql, QueryParameters());
	if (!result || result->HasError()) {
		return MakeProvisionalEntry();
	}

	vector<Value> sampled_values;
	bool budget_exceeded = false;
	while (sampled_values.size() < max_sample_rows) {
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start_time)
		        .count();
		if (static_cast<uint64_t>(elapsed_ms) >= budget_ms) {
			budget_exceeded = true;
			break;
		}
		auto chunk = result->FetchRaw();
		if (!chunk || chunk->size() == 0 || chunk->ColumnCount() == 0) {
			break;
		}
		const idx_t remaining = static_cast<idx_t>(max_sample_rows) - sampled_values.size();
		const idx_t rows_to_take = std::min<idx_t>(chunk->size(), remaining);
		for (idx_t row_idx = 0; row_idx < rows_to_take; row_idx++) {
			sampled_values.push_back(chunk->GetValue(0, row_idx));
		}
	}

	if (budget_exceeded && sampled_values.empty()) {
		return MakeProvisionalEntry();
	}

	auto entry = EstimateNdvFromValues(sampled_values);
	entry.source = "SAMPLED";
	entry.is_provisional = budget_exceeded;
	return entry;
}

//===--------------------------------------------------------------------===//
// BackgroundNdvSketcher
//===--------------------------------------------------------------------===//

BackgroundNdvSketcher::BackgroundNdvSketcher(StatisticsCatalog &catalog_p, idx_t max_queue_size_p)
    : catalog(catalog_p), max_queue_size(max_queue_size_p == 0 ? 1 : max_queue_size_p) {
}

BackgroundNdvSketcher::~BackgroundNdvSketcher() {
	Shutdown();
}

optional<ColumnStatisticsEntry>
BackgroundNdvSketcher::LookupOrSchedule(const ColumnStatsKey &key, bool background_enabled,
                                        std::function<ColumnStatisticsEntry()> compute_fn, bool &out_provisional) {
	if (auto cached = catalog.Lookup(key)) {
		out_provisional = false;
		return cached;
	}

	out_provisional = true;
	if (!background_enabled || !compute_fn) {
		return nullopt;
	}

	{
		std::lock_guard<std::mutex> lock(mu);
		// Re-check catalog under sketcher lock to close the miss-vs-completion race without inverting lock order.
		if (auto cached = catalog.Lookup(key)) {
			out_provisional = false;
			return cached;
		}
		if (stopping || in_flight.find(key) != in_flight.end() || queue.size() >= max_queue_size) {
			return nullopt;
		}
		in_flight.insert(key);
		queue.push_back(SketchJob {key, std::move(compute_fn)});
		scheduled_jobs++;
		if (!worker_started) {
			worker_started = true;
			worker_thread = std::thread(&BackgroundNdvSketcher::WorkerLoop, this);
		}
	}
	work_cv.notify_one();
	return nullopt;
}

void BackgroundNdvSketcher::FlushForTests() {
	std::unique_lock<std::mutex> lock(mu);
	idle_cv.wait(lock, [this]() { return queue.empty() && active_jobs == 0; });
}

uint64_t BackgroundNdvSketcher::ScheduledJobCount() const {
	std::lock_guard<std::mutex> lock(mu);
	return scheduled_jobs;
}

uint64_t BackgroundNdvSketcher::CompletedJobCount() const {
	std::lock_guard<std::mutex> lock(mu);
	return completed_jobs;
}

uint64_t BackgroundNdvSketcher::FailedJobCount() const {
	std::lock_guard<std::mutex> lock(mu);
	return failed_jobs;
}

void BackgroundNdvSketcher::Shutdown() {
	std::thread thread_to_join;
	{
		std::lock_guard<std::mutex> lock(mu);
		if (stopping) {
			return;
		}
		stopping = true;
		while (!queue.empty()) {
			in_flight.erase(queue.front().key);
			queue.pop_front();
		}
		if (worker_started && worker_thread.joinable()) {
			thread_to_join = std::move(worker_thread);
		}
	}
	work_cv.notify_all();
	if (thread_to_join.joinable()) {
		thread_to_join.join();
	}
	idle_cv.notify_all();
}

void BackgroundNdvSketcher::WorkerLoop() {
	while (true) {
		SketchJob job;
		{
			std::unique_lock<std::mutex> lock(mu);
			work_cv.wait(lock, [this]() { return stopping || !queue.empty(); });
			if (stopping && queue.empty()) {
				return;
			}
			job = std::move(queue.front());
			queue.pop_front();
			active_jobs++;
		}

		bool succeeded = false;
		ColumnStatisticsEntry computed;
		try {
			computed = job.compute_fn();
			computed.is_provisional = false;
			if (computed.source.empty() || computed.source == "PROVISIONAL") {
				computed.source = "BACKGROUND_SKETCH";
			}
			succeeded = true;
		} catch (...) {
			succeeded = false;
		}

		// Install into catalog outside BackgroundNdvSketcher::mu to preserve acyclic lock ordering.
		if (succeeded) {
			catalog.PutIfAbsent(job.key, computed);
		}

		{
			std::lock_guard<std::mutex> lock(mu);
			in_flight.erase(job.key);
			active_jobs--;
			if (succeeded) {
				completed_jobs++;
			} else {
				failed_jobs++;
			}
			if (queue.empty() && active_jobs == 0) {
				idle_cv.notify_all();
			}
		}
	}
}

} // namespace duckskein
} // namespace duckdb
