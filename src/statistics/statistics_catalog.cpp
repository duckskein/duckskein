#include "duckskein/statistics/statistics_catalog.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hyperloglog.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/settings.hpp"
#include "duckskein/error.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <limits>

namespace duckdb {
namespace duckskein {

namespace {

static constexpr double BASE_HEAVY_HITTER_THRESHOLD = 0.05;
static constexpr idx_t SPACE_SAVING_CAPACITY = 64;
static constexpr idx_t MAX_QUALIFIED_TABLE_PARTS = 3;

struct SpaceSavingCounter {
	string key;
	uint64_t count = 0;
	uint64_t error = 0;
};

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

static bool IsSafeUnquotedIdentChar(unsigned char ch) {
	return std::isalnum(ch) != 0 || ch == '_' || ch == '$' || ch >= 0x80;
}

// Parses and quotes a 1-to-3 part SQL table identifier (e.g. tbl, schema.tbl, "my.db"."my""tbl"),
// rejecting arbitrary SQL fragments, comments, semicolons, and malformed quoting.
static string QuoteQualifiedTableIdentifier(const string &table_sql) {
	if (table_sql.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
		                    "table_sql must be non-empty for planning-time column sampling");
	}
	vector<string> parts;
	idx_t pos = 0;
	const idx_t len = table_sql.size();
	while (pos < len) {
		if (parts.size() >= MAX_QUALIFIED_TABLE_PARTS) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
			                    "table_sql exceeds maximum 3-part qualified identifier depth");
		}
		string part;
		if (table_sql[pos] == '"') {
			pos++;
			bool closed = false;
			while (pos < len) {
				const char ch = table_sql[pos++];
				if (ch == '\0') {
					ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
					                    "table_sql contains embedded NUL byte");
				}
				if (ch == '"') {
					if (pos < len && table_sql[pos] == '"') {
						part.push_back('"');
						pos++;
					} else {
						closed = true;
						break;
					}
				} else {
					part.push_back(ch);
				}
			}
			if (!closed || part.empty()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
				                    "table_sql contains an unterminated or empty quoted identifier");
			}
		} else {
			while (pos < len && table_sql[pos] != '.') {
				const unsigned char ch = static_cast<unsigned char>(table_sql[pos]);
				if (!IsSafeUnquotedIdentChar(ch)) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
					                    "table_sql contains disallowed characters outside a qualified identifier");
				}
				part.push_back(table_sql[pos++]);
			}
			if (part.empty()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
				                    "table_sql contains an empty identifier segment");
			}
		}
		parts.push_back(QuoteSqlIdentifier(part));
		if (pos < len) {
			if (table_sql[pos] != '.') {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
				                    "table_sql has unexpected trailing characters after quoted identifier");
			}
			pos++;
			if (pos == len) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
				                    "table_sql must not end with a trailing '.'");
			}
		}
	}
	return StringUtil::Join(parts, ".");
}

// Normalizes SQL-equal values (-0.0/+0.0, NaNs, unnormalized INTERVALs) to a canonical heavy-hitter key string
// consistent with Value::Hash().
static string CanonicalHeavyHitterKey(const Value &val) {
	switch (val.type().id()) {
	case LogicalTypeId::FLOAT: {
		const float f = FloatValue::Get(val);
		if (f == 0.0f) {
			return Value::FLOAT(0.0f).ToString();
		}
		if (std::isnan(f)) {
			return Value::FLOAT(std::numeric_limits<float>::quiet_NaN()).ToString();
		}
		return val.ToString();
	}
	case LogicalTypeId::DOUBLE: {
		const double d = DoubleValue::Get(val);
		if (d == 0.0) {
			return Value::DOUBLE(0.0).ToString();
		}
		if (std::isnan(d)) {
			return Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()).ToString();
		}
		return val.ToString();
	}
	case LogicalTypeId::INTERVAL: {
		const interval_t normalized = IntervalValue::Get(val).Normalize();
		return Value::INTERVAL(normalized).ToString();
	}
	default:
		return val.ToString();
	}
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

StatisticsCatalog::StatisticsCatalog(idx_t max_entries_p) : max_entries(max_entries_p == 0 ? 1 : max_entries_p) {
}

void StatisticsCatalog::EvictOldestLocked() {
	if (lru_order.empty()) {
		return;
	}
	const ColumnStatsKey victim = lru_order.back();
	lru_order.pop_back();
	entries.erase(victim);
	auto table_it = keys_by_table.find(victim.table_id);
	if (table_it != keys_by_table.end()) {
		table_it->second.erase(victim);
		if (table_it->second.empty()) {
			keys_by_table.erase(table_it);
		}
	}
}

void StatisticsCatalog::InsertNewLocked(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry) {
	while (entries.size() >= max_entries) {
		EvictOldestLocked();
	}
	lru_order.push_front(key);
	entries.emplace(key, StoredEntry {entry, lru_order.begin()});
	keys_by_table[key.table_id].insert(key);
}

void StatisticsCatalog::Put(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry) {
	std::lock_guard<std::mutex> lock(mu);
	auto it = entries.find(key);
	if (it != entries.end()) {
		it->second.stats = entry;
		lru_order.splice(lru_order.begin(), lru_order, it->second.lru_it);
		return;
	}
	InsertNewLocked(key, entry);
}

bool StatisticsCatalog::PutIfAbsent(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry) {
	std::lock_guard<std::mutex> lock(mu);
	if (entries.find(key) != entries.end()) {
		return false;
	}
	InsertNewLocked(key, entry);
	return true;
}

bool StatisticsCatalog::PutIfAbsentOrProvisional(const ColumnStatsKey &key, const ColumnStatisticsEntry &entry) {
	std::lock_guard<std::mutex> lock(mu);
	auto it = entries.find(key);
	if (it != entries.end()) {
		if (it->second.stats.is_provisional && !entry.is_provisional) {
			it->second.stats = entry;
			lru_order.splice(lru_order.begin(), lru_order, it->second.lru_it);
			return true;
		}
		return false;
	}
	InsertNewLocked(key, entry);
	return true;
}

optional<ColumnStatisticsEntry> StatisticsCatalog::Lookup(const ColumnStatsKey &key) const {
	std::lock_guard<std::mutex> lock(mu);
	const auto it = entries.find(key);
	if (it == entries.end()) {
		return nullopt;
	}
	lru_order.splice(lru_order.begin(), lru_order, it->second.lru_it);
	return it->second.stats;
}

idx_t StatisticsCatalog::InvalidateTable(const string &table_id) {
	std::lock_guard<std::mutex> lock(mu);
	auto table_it = keys_by_table.find(table_id);
	if (table_it == keys_by_table.end()) {
		return 0;
	}
	idx_t removed = 0;
	for (const auto &key : table_it->second) {
		auto it = entries.find(key);
		if (it != entries.end()) {
			lru_order.erase(it->second.lru_it);
			entries.erase(it);
			removed++;
		}
	}
	keys_by_table.erase(table_it);
	return removed;
}

idx_t StatisticsCatalog::Size() const {
	std::lock_guard<std::mutex> lock(mu);
	return entries.size();
}

void StatisticsCatalog::Clear() {
	std::lock_guard<std::mutex> lock(mu);
	entries.clear();
	lru_order.clear();
	keys_by_table.clear();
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
	// Bounded Space-Saving top-K sketch keeps heavy-hitter memory strictly O(SPACE_SAVING_CAPACITY).
	vector<SpaceSavingCounter> sketch;
	sketch.reserve(SPACE_SAVING_CAPACITY);
	std::unordered_map<string, idx_t> key_to_slot;
	key_to_slot.reserve(SPACE_SAVING_CAPACITY * 2);
	uint64_t null_count = 0;

	for (const auto &val : values) {
		if (val.IsNull()) {
			null_count++;
			continue;
		}
		hll->InsertElement(val.Hash());
		const string key = CanonicalHeavyHitterKey(val);
		auto it = key_to_slot.find(key);
		if (it != key_to_slot.end()) {
			sketch[it->second].count++;
		} else if (sketch.size() < SPACE_SAVING_CAPACITY) {
			const idx_t slot = sketch.size();
			sketch.push_back(SpaceSavingCounter {key, 1, 0});
			key_to_slot.emplace(sketch[slot].key, slot);
		} else {
			idx_t min_slot = 0;
			for (idx_t i = 1; i < sketch.size(); i++) {
				if (sketch[i].count < sketch[min_slot].count ||
				    (sketch[i].count == sketch[min_slot].count && sketch[i].error > sketch[min_slot].error)) {
					min_slot = i;
				}
			}
			key_to_slot.erase(sketch[min_slot].key);
			const uint64_t min_count = sketch[min_slot].count;
			sketch[min_slot] = SpaceSavingCounter {key, min_count + 1, min_count};
			key_to_slot.emplace(sketch[min_slot].key, min_slot);
		}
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
	for (const auto &counter : sketch) {
		const uint64_t guaranteed_count = counter.count - counter.error;
		if (guaranteed_count > max_key_count) {
			max_key_count = guaranteed_count;
		}
		const double freq = static_cast<double>(guaranteed_count) / total_rows;
		if (freq > hh_threshold) {
			entry.heavy_hitters.push_back(HeavyHitterEntry {counter.key, freq});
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
                                                           uint64_t budget_ms, bool is_static_explain,
                                                           uint64_t worker_count) {
	// Static EXPLAIN must never trigger planning-time sampling (design doc 02 §14, doc 12 §8.3).
	if (is_static_explain || max_sample_rows == 0 || budget_ms == 0) {
		return MakeProvisionalEntry();
	}
	if (table_sql.empty() || column_name.empty() || column_name.find('\0') != string::npos) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SAMPLE_TARGET",
		                    "table_sql and column_name must be valid non-empty identifiers for column sampling");
	}
	const string quoted_table = QuoteQualifiedTableIdentifier(table_sql);
	if (!context.db) {
		return MakeProvisionalEntry();
	}

	// Execute on a fresh internal connection so sampling never self-deadlocks on caller's context_lock,
	// never mutates caller's transaction, and cannot recursively re-enter distributed execution.
	auto sample_con = Connection::CreateInternal(*context.db);
	ExtensionOption exec_opt;
	if (DBConfig::GetConfig(*context.db).TryGetExtensionOption("duckskein_execution", exec_opt) &&
	    exec_opt.setting_index.IsValid()) {
		Settings::Set(*sample_con.context, exec_opt.setting_index.GetIndex(), SetScope::SESSION, Value("off"));
	}
	const int64_t clamped_budget_ms =
	    static_cast<int64_t>(std::min<uint64_t>(budget_ms, static_cast<uint64_t>(NumericLimits<int64_t>::Maximum())));
	Settings::Set<MaxExecutionTimeSetting>(*sample_con.context, SetScope::SESSION, Value::BIGINT(clamped_budget_ms));

	const auto start_time = std::chrono::steady_clock::now();
	const string sample_sql = StringUtil::Format("SELECT %s FROM %s LIMIT %llu", QuoteSqlIdentifier(column_name),
	                                             quoted_table, max_sample_rows);

	auto handle = sample_con.Submit(sample_sql);
	if (!handle || handle->HasError()) {
		return MakeProvisionalEntry();
	}

	unique_ptr<QueryResultStream<>> stream;
	try {
		stream = make_uniq<QueryResultStream<>>(std::move(handle));
	} catch (...) {
		return MakeProvisionalEntry();
	}

	vector<Value> sampled_values;
	sampled_values.reserve(std::min<idx_t>(static_cast<idx_t>(max_sample_rows), 4096));
	bool budget_exceeded = false;
	while (sampled_values.size() < max_sample_rows) {
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start_time)
		        .count();
		if (elapsed_ms >= 0 && static_cast<uint64_t>(elapsed_ms) >= budget_ms) {
			budget_exceeded = true;
			sample_con.Interrupt();
			break;
		}
		unique_ptr<DataChunk> chunk;
		try {
			chunk = stream->Fetch();
		} catch (...) {
			budget_exceeded = true;
			break;
		}
		if (stream->HasError()) {
			if (stream->GetErrorType() == ExceptionType::INTERRUPT) {
				budget_exceeded = true;
				break;
			}
			stream->Close();
			return MakeProvisionalEntry();
		}
		if (!chunk || chunk->size() == 0 || chunk->ColumnCount() == 0) {
			break;
		}
		const idx_t remaining = static_cast<idx_t>(max_sample_rows) - sampled_values.size();
		const idx_t rows_to_take = std::min<idx_t>(chunk->size(), remaining);
		for (idx_t row_idx = 0; row_idx < rows_to_take; row_idx++) {
			sampled_values.push_back(chunk->GetValue(0, row_idx));
		}
	}
	stream->Close();

	if (budget_exceeded && sampled_values.empty()) {
		return MakeProvisionalEntry();
	}

	auto entry = EstimateNdvFromValues(sampled_values, worker_count);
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
	auto cached = catalog.Lookup(key);
	if (cached && !cached->is_provisional) {
		out_provisional = false;
		return cached;
	}

	out_provisional = true;
	if (!background_enabled || !compute_fn) {
		return cached;
	}

	{
		std::lock_guard<std::mutex> lock(mu);
		// Re-check catalog under sketcher lock to close the miss-vs-completion race without inverting lock order.
		cached = catalog.Lookup(key);
		if (cached && !cached->is_provisional) {
			out_provisional = false;
			return cached;
		}
		if (stopping || in_flight.find(key) != in_flight.end() || queue.size() >= max_queue_size) {
			return cached;
		}
		SketchJob job {key, std::move(compute_fn)};
		auto inserted = in_flight.insert(key);
		try {
			queue.push_back(std::move(job));
		} catch (...) {
			in_flight.erase(inserted.first);
			throw;
		}
		if (!worker_started) {
			try {
				worker_thread = std::thread(&BackgroundNdvSketcher::WorkerLoop, this);
				worker_started = true;
			} catch (...) {
				queue.pop_back();
				in_flight.erase(inserted.first);
				throw;
			}
		}
		scheduled_jobs++;
	}
	work_cv.notify_one();
	return cached;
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
	bool wait_for_exit = false;
	{
		std::unique_lock<std::mutex> lock(mu);
		if (!stopping) {
			stopping = true;
			while (!queue.empty()) {
				in_flight.erase(queue.front().key);
				queue.pop_front();
			}
			if (worker_started && worker_thread.joinable()) {
				thread_to_join = std::move(worker_thread);
			} else if (!worker_started) {
				worker_exited = true;
			}
		} else {
			// Concurrent callers (including ~BackgroundNdvSketcher) must wait until the worker thread is joined.
			wait_for_exit = worker_started && !worker_exited;
		}
	}
	if (thread_to_join.joinable()) {
		work_cv.notify_all();
		thread_to_join.join();
		{
			std::lock_guard<std::mutex> lock(mu);
			worker_exited = true;
		}
		shutdown_cv.notify_all();
		idle_cv.notify_all();
		return;
	}
	if (wait_for_exit) {
		std::unique_lock<std::mutex> lock(mu);
		shutdown_cv.wait(lock, [this]() { return worker_exited; });
	} else {
		work_cv.notify_all();
		idle_cv.notify_all();
	}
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
			// Never promote a failed/timed-out provisional result into a non-provisional cached entry.
			if (!computed.is_provisional) {
				if (computed.source.empty() || computed.source == "PROVISIONAL") {
					computed.source = "BACKGROUND_SKETCH";
				}
				succeeded = true;
			}
		} catch (...) {
			succeeded = false;
		}

		// Install into catalog outside BackgroundNdvSketcher::mu to preserve acyclic lock ordering.
		if (succeeded) {
			catalog.PutIfAbsentOrProvisional(job.key, computed);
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
