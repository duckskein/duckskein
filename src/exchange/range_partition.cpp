#include "duckskein/exchange/range_partition.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/row_batch.hpp"

#include <algorithm>
#include <cstring>
#include <random>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MIN_PRODUCER_SAMPLES = 256;
constexpr idx_t SAMPLES_PER_CONSUMER = 64;
constexpr idx_t MAX_PRODUCER_SAMPLES = 2048;
// Keep per-producer samples and final splitters well below MAX_RANGE_PAYLOAD_BYTES (16 MiB).
constexpr idx_t MAX_PRODUCER_SAMPLE_BYTES = 2ULL * 1024ULL * 1024ULL;
constexpr idx_t MAX_SPLITTER_BYTES = 8ULL * 1024ULL * 1024ULL;
constexpr idx_t VARSIZE_SAMPLE_BATCH = 64;

vector<OrderModifiers> BuildModifiers(const vector<RangeOrderKey> &keys) {
	vector<OrderModifiers> modifiers;
	modifiers.reserve(keys.size());
	for (const auto &key : keys) {
		modifiers.emplace_back(key.order_type, key.null_order);
	}
	return modifiers;
}

vector<LogicalType> KeyTypes(const vector<LogicalType> &types, const vector<RangeOrderKey> &keys) {
	vector<LogicalType> result;
	result.reserve(keys.size());
	for (const auto &key : keys) {
		result.push_back(types[key.column]);
	}
	return result;
}

void BuildSortKeys(const DataChunk &chunk, const vector<RangeOrderKey> &keys, const vector<OrderModifiers> &modifiers,
                   DataChunk &key_chunk, Vector &sort_keys) {
	key_chunk.Reset();
	for (idx_t i = 0; i < keys.size(); i++) {
		key_chunk.data[i].Reference(chunk.data[keys[i].column]);
	}
	key_chunk.SetChildCardinality(chunk.size());
	CreateSortKeyHelpers::CreateSortKey(key_chunk, modifiers, sort_keys);
}

} // namespace

void RangeOrderKey::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "column", column);
	serializer.WriteProperty(101, "order_type", static_cast<uint8_t>(order_type));
	serializer.WriteProperty(102, "null_order", static_cast<uint8_t>(null_order));
}

RangeOrderKey RangeOrderKey::Deserialize(Deserializer &deserializer) {
	RangeOrderKey result;
	deserializer.ReadProperty(100, "column", result.column);
	const auto raw_order = deserializer.ReadProperty<uint8_t>(101, "order_type");
	if (raw_order != static_cast<uint8_t>(OrderType::ASCENDING) &&
	    raw_order != static_cast<uint8_t>(OrderType::DESCENDING)) {
		throw SerializationException("invalid range order type");
	}
	result.order_type = static_cast<OrderType>(raw_order);
	const auto raw_null = deserializer.ReadProperty<uint8_t>(102, "null_order");
	if (raw_null != static_cast<uint8_t>(OrderByNullType::NULLS_FIRST) &&
	    raw_null != static_cast<uint8_t>(OrderByNullType::NULLS_LAST)) {
		throw SerializationException("invalid range null order type");
	}
	result.null_order = static_cast<OrderByNullType>(raw_null);
	return result;
}

bool UnsignedByteLess(const char *lhs_data, idx_t lhs_size, const char *rhs_data, idx_t rhs_size) {
	const auto common = MinValue(lhs_size, rhs_size);
	if (common > 0) {
		const int cmp = std::memcmp(lhs_data, rhs_data, common);
		if (cmp != 0) {
			return cmp < 0;
		}
	}
	return lhs_size < rhs_size;
}

bool UnsignedByteLess(string_t lhs, string_t rhs) {
	return UnsignedByteLess(lhs.GetData(), lhs.GetSize(), rhs.GetData(), rhs.GetSize());
}

bool UnsignedByteLess(const string &lhs, const string &rhs) {
	return UnsignedByteLess(lhs.data(), lhs.size(), rhs.data(), rhs.size());
}

bool AreValidRangeSplitters(const vector<string> &splitters, idx_t consumer_count, bool preserve_peers) {
	if (consumer_count <= 1) {
		return splitters.empty();
	}
	if (splitters.size() >= consumer_count) {
		return false;
	}
	for (idx_t i = 1; i < splitters.size(); i++) {
		if (preserve_peers) {
			if (!UnsignedByteLess(splitters[i - 1], splitters[i])) {
				return false;
			}
		} else {
			if (UnsignedByteLess(splitters[i], splitters[i - 1])) {
				return false;
			}
		}
	}
	return true;
}

vector<string> SampleRangeKeys(const ColumnDataCollection &collection, const vector<RangeOrderKey> &keys,
                               idx_t consumer_count, uint64_t seed, Allocator &allocator) {
	const idx_t total_rows = collection.Count();
	if (total_rows == 0 || keys.empty()) {
		return {};
	}
	const idx_t target_samples =
	    MinValue(total_rows,
	             MinValue(MAX_PRODUCER_SAMPLES, MaxValue(MIN_PRODUCER_SAMPLES, consumer_count * SAMPLES_PER_CONSUMER)));

	// Algorithm R reservoir sampling over row indices, assigning each sampled row a uniform random priority before
	// sorting by row index for sequential scan. If wide keys exceed MAX_PRODUCER_SAMPLE_BYTES, evicting the highest-
	// priority entries preserves an unbiased uniform random sample within the byte budget.
	struct SamplePos {
		idx_t row = 0;
		uint64_t priority = 0;
	};
	std::mt19937_64 rng(seed);
	vector<SamplePos> chosen;
	chosen.reserve(target_samples);
	if (target_samples == total_rows) {
		for (idx_t i = 0; i < total_rows; i++) {
			chosen.push_back({i, rng()});
		}
	} else {
		for (idx_t i = 0; i < target_samples; i++) {
			chosen.push_back({i, rng()});
		}
		for (idx_t i = target_samples; i < total_rows; i++) {
			const idx_t slot = rng() % (i + 1);
			if (slot < target_samples) {
				chosen[slot] = {i, rng()};
			}
		}
		std::sort(chosen.begin(), chosen.end(),
		          [](const SamplePos &lhs, const SamplePos &rhs) { return lhs.row < rhs.row; });
	}

	const auto modifiers = BuildModifiers(keys);
	const auto key_types = KeyTypes(collection.Types(), keys);
	const bool all_constant_size = std::all_of(key_types.begin(), key_types.end(), [](const LogicalType &type) {
		return TypeIsConstantSize(type.InternalType());
	});
	const idx_t flush_limit = all_constant_size ? STANDARD_VECTOR_SIZE : VARSIZE_SAMPLE_BATCH;
	DataChunk sampled_keys;
	sampled_keys.Initialize(allocator, key_types);
	DataChunk scan_chunk;
	collection.InitializeScanChunk(allocator, scan_chunk);
	ColumnDataScanState scan_state;
	collection.InitializeScan(scan_state);

	struct KeptSample {
		string key;
		uint64_t priority = 0;
	};
	const auto heap_cmp = [](const KeptSample &lhs, const KeptSample &rhs) {
		return lhs.priority < rhs.priority;
	};
	vector<KeptSample> kept;
	kept.reserve(target_samples);
	idx_t kept_bytes = 0;
	vector<uint64_t> pending_priorities;
	pending_priorities.reserve(flush_limit);
	SelectionVector sel(STANDARD_VECTOR_SIZE);

	const auto flush_sampled = [&]() {
		if (sampled_keys.size() == 0) {
			return;
		}
		VectorCache sort_keys_cache(allocator, LogicalType::BLOB, sampled_keys.size());
		Vector sort_keys(sort_keys_cache);
		CreateSortKeyHelpers::CreateSortKey(sampled_keys, modifiers, sort_keys);
		const auto blob_values = sort_keys.Values<string_t>();
		for (idx_t i = 0; i < sampled_keys.size(); i++) {
			const auto blob = blob_values[i].GetValue();
			const idx_t key_size = blob.GetSize();
			const uint64_t prio = pending_priorities[i];
			if (key_size > MAX_PRODUCER_SAMPLE_BYTES) {
				continue;
			}
			if (kept_bytes + key_size > MAX_PRODUCER_SAMPLE_BYTES) {
				if (kept.empty() || prio >= kept.front().priority) {
					continue;
				}
				while (!kept.empty() && kept_bytes + key_size > MAX_PRODUCER_SAMPLE_BYTES &&
				       prio < kept.front().priority) {
					std::pop_heap(kept.begin(), kept.end(), heap_cmp);
					kept_bytes -= kept.back().key.size();
					kept.pop_back();
				}
				if (kept_bytes + key_size > MAX_PRODUCER_SAMPLE_BYTES) {
					continue;
				}
			}
			kept.push_back({string(blob.GetData(), key_size), prio});
			std::push_heap(kept.begin(), kept.end(), heap_cmp);
			kept_bytes += key_size;
		}
		sampled_keys.Reset();
		pending_priorities.clear();
	};

	idx_t row_offset = 0;
	idx_t next_choice = 0;
	while (next_choice < chosen.size() && collection.Scan(scan_state, scan_chunk)) {
		const idx_t chunk_end = row_offset + scan_chunk.size();
		idx_t picked = 0;
		while (next_choice < chosen.size() && chosen[next_choice].row < chunk_end) {
			if (sampled_keys.size() + picked >= flush_limit) {
				if (picked > 0) {
					DataChunk key_slice;
					key_slice.InitializeEmpty(key_types);
					for (idx_t col = 0; col < keys.size(); col++) {
						key_slice.data[col].Reference(scan_chunk.data[keys[col].column]);
					}
					key_slice.SetChildCardinality(scan_chunk.size());
					sampled_keys.Append(key_slice, sel, picked);
					picked = 0;
				}
				flush_sampled();
			}
			sel.set_index(picked++, chosen[next_choice].row - row_offset);
			pending_priorities.push_back(chosen[next_choice].priority);
			next_choice++;
		}
		if (picked > 0) {
			DataChunk key_slice;
			key_slice.InitializeEmpty(key_types);
			for (idx_t col = 0; col < keys.size(); col++) {
				key_slice.data[col].Reference(scan_chunk.data[keys[col].column]);
			}
			key_slice.SetChildCardinality(scan_chunk.size());
			sampled_keys.Append(key_slice, sel, picked);
		}
		row_offset = chunk_end;
	}
	flush_sampled();

	vector<string> result;
	result.reserve(kept.size());
	for (auto &entry : kept) {
		result.push_back(std::move(entry.key));
	}
	return result;
}

vector<string> ComputeRangeSplitters(vector<WeightedRangeSample> &samples, idx_t consumer_count, bool preserve_peers) {
	if (consumer_count <= 1 || samples.empty()) {
		return {};
	}
	std::sort(samples.begin(), samples.end(), [](const WeightedRangeSample &lhs, const WeightedRangeSample &rhs) {
		return UnsignedByteLess(lhs.key, rhs.key);
	});
	double total_weight = 0.0;
	for (const auto &sample : samples) {
		total_weight += sample.weight;
	}
	if (total_weight <= 0.0) {
		return {};
	}

	vector<string> splitters;
	splitters.reserve(consumer_count - 1);
	double cumulative = 0.0;
	idx_t idx = 0;
	idx_t splitter_bytes = 0;
	for (idx_t bucket = 1; bucket < consumer_count; bucket++) {
		const double threshold = total_weight * static_cast<double>(bucket) / static_cast<double>(consumer_count);
		while (idx + 1 < samples.size() && cumulative + samples[idx].weight < threshold) {
			cumulative += samples[idx].weight;
			idx++;
		}
		const auto &candidate = samples[idx].key;
		if (preserve_peers && !splitters.empty() && splitters.back() == candidate) {
			continue;
		}
		if (candidate.size() > MAX_SPLITTER_BYTES - splitter_bytes) {
			continue;
		}
		splitter_bytes += candidate.size();
		splitters.push_back(candidate);
	}
	return splitters;
}

idx_t SelectRangeConsumer(string_t key, const vector<string> &splitters, idx_t consumer_count, bool preserve_peers,
                          idx_t &tie_breaker) {
	if (consumer_count <= 1 || splitters.empty()) {
		return 0;
	}
	const auto less_str_key = [](const string &lhs, string_t rhs) {
		return UnsignedByteLess(lhs.data(), lhs.size(), rhs.GetData(), rhs.GetSize());
	};
	const auto less_key_str = [](string_t lhs, const string &rhs) {
		return UnsignedByteLess(lhs.GetData(), lhs.GetSize(), rhs.data(), rhs.size());
	};
	const auto lo_it = std::lower_bound(splitters.begin(), splitters.end(), key, less_str_key);
	const auto lo = NumericCast<idx_t>(lo_it - splitters.begin());
	if (preserve_peers) {
		return MinValue(lo, consumer_count - 1);
	}
	const auto hi_it = std::upper_bound(lo_it, splitters.end(), key, less_key_str);
	const auto hi = MinValue(NumericCast<idx_t>(hi_it - splitters.begin()), consumer_count - 1);
	if (lo >= hi) {
		return MinValue(lo, consumer_count - 1);
	}
	// Equal keys spanning splitters [lo, hi] spread across those partitions while preserving global order.
	const idx_t span = hi - lo + 1;
	return lo + (tie_breaker++ % span);
}

RangeRouter::RangeRouter(const ColumnDataCollection &collection_p, vector<RangeOrderKey> keys_p,
                         vector<string> splitters_p, bool preserve_peers_p, ExchangeOutput &output_p,
                         Allocator &allocator)
    : collection(collection_p), keys(std::move(keys_p)), splitters(std::move(splitters_p)),
      preserve_peers(preserve_peers_p), output(output_p), consumer_count(output_p.ConsumerCount()),
      modifiers(BuildModifiers(keys)), selections(consumer_count), counts(consumer_count, 0),
      sort_keys_cache(allocator, LogicalType::BLOB, STANDARD_VECTOR_SIZE), sort_keys(sort_keys_cache) {
	if (collection.Count() == 0 || consumer_count == 0) {
		scan_done = true;
		flush_consumer = consumer_count;
		return;
	}
	batches.reserve(consumer_count);
	for (idx_t c = 0; c < consumer_count; c++) {
		batches.emplace_back(allocator, collection.Types());
		selections[c].Initialize(STANDARD_VECTOR_SIZE);
	}
	collection.InitializeScanChunk(allocator, scan_chunk);
	key_chunk.InitializeEmpty(KeyTypes(collection.Types(), keys));
	collection.InitializeScan(scan_state);
}

bool RangeRouter::Step(const InterruptState &interrupt_state, const std::function<bool()> &is_cancelled) {
	if (finished) {
		return true;
	}
	const auto send_batch = [&](idx_t consumer, unique_ptr<DataChunk> &batch) {
		if (output.IsClosed()) {
			// RowBatch::Append requires send() to empty or take `batch`; leaving it full would loop with step = 0.
			batch.reset();
			return;
		}
		output.Send(consumer, batch);
	};

	while ((has_pending_chunk || !scan_done) && !output.IsClosed()) {
		if (is_cancelled && is_cancelled()) {
			throw InterruptException();
		}
		if (!output.CanSend(interrupt_state)) {
			return false;
		}
		if (!has_pending_chunk) {
			if (!collection.Scan(scan_state, scan_chunk)) {
				scan_done = true;
				break;
			}
			if (scan_chunk.size() == 0) {
				continue;
			}
			sort_keys.ResetFromCache(sort_keys_cache);
			BuildSortKeys(scan_chunk, keys, modifiers, key_chunk, sort_keys);
			pending_row_offset = 0;
			has_pending_chunk = true;
		}
		// Pace wide chunks in <= RowBatch::MAX_BYTES slices so a single Step() never blasts multiple uncredited
		// frames past the consumer's credit window.
		const idx_t step = RowBatch::ChooseCreditStepRows(scan_chunk, pending_row_offset, RowBatch::MAX_BYTES);
		const idx_t end = pending_row_offset + step;
		const auto blob_values = sort_keys.Values<string_t>();

		std::fill(counts.begin(), counts.end(), 0);
		for (idx_t row = pending_row_offset; row < end; row++) {
			const idx_t consumer = SelectRangeConsumer(blob_values[row].GetValue(), splitters, consumer_count,
			                                           preserve_peers, tie_breaker);
			selections[consumer].set_index(counts[consumer]++, row);
		}
		for (idx_t c = 0; c < consumer_count; c++) {
			if (output.IsClosed()) {
				break;
			}
			if (counts[c] > 0) {
				batches[c].Append(scan_chunk, selections[c], counts[c],
				                  [&](unique_ptr<DataChunk> &batch) { send_batch(c, batch); });
			}
		}
		pending_row_offset = end;
		if (pending_row_offset >= scan_chunk.size()) {
			has_pending_chunk = false;
		}
	}

	while (flush_consumer < consumer_count && !output.IsClosed()) {
		if (is_cancelled && is_cancelled()) {
			throw InterruptException();
		}
		if (!output.CanSend(interrupt_state)) {
			return false;
		}
		const idx_t c = flush_consumer++;
		batches[c].Flush([&](unique_ptr<DataChunk> &batch) { send_batch(c, batch); });
	}

	output.Finish();
	finished = true;
	return true;
}

void RouteRangeCollection(const ColumnDataCollection &collection, const vector<RangeOrderKey> &keys,
                          const vector<string> &splitters, bool preserve_peers, ExchangeOutput &output,
                          Allocator &allocator, const std::function<bool()> &is_cancelled) {
	RangeRouter router(collection, keys, splitters, preserve_peers, output, allocator);
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	while (!router.Step(InterruptState(signal), is_cancelled)) {
		if (is_cancelled && is_cancelled()) {
			throw InterruptException();
		}
		signal->Await();
	}
}

} // namespace duckskein
} // namespace duckdb
