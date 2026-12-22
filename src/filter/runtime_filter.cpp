#include "duckskein/filter/runtime_filter.hpp"

#include "duckdb/common/string_util.hpp"

#include <algorithm>
#include <limits>

namespace duckdb {
namespace duckskein {

RuntimeFilterCoordinator::RuntimeFilterCoordinator(RuntimeFilterKind kind_p, uint32_t expected_producers_p,
                                                   uint64_t max_bloom_entries_p, FilterWaitPolicy wait_policy_p,
                                                   shared_ptr<ExternalInputGate> pre_init_gate_p)
    : kind(kind_p), expected_producers(expected_producers_p), max_bloom_entries(max_bloom_entries_p),
      wait_policy(wait_policy_p), pre_init_gate(std::move(pre_init_gate_p)),
      received_producers(expected_producers_p, false) {
	if (expected_producers == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RUNTIME_FILTER",
		                    "expected_producers must be strictly positive (> 0)");
	}
	if (kind == RuntimeFilterKind::BLOOM_SET && max_bloom_entries == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RUNTIME_FILTER",
		                    "max_bloom_entries must be strictly positive (> 0) for BLOOM_SET runtime filters");
	}
}

void RuntimeFilterCoordinator::SubmitContribution(const RuntimeFilterContribution &contrib) {
	if (contrib.producer_partition >= expected_producers) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_PRODUCER_PARTITION",
		                    StringUtil::Format("producer_partition %u out of range [0, %u)", contrib.producer_partition,
		                                       expected_producers));
	}
	if (!contrib.overflowed && !contrib.empty) {
		if (kind == RuntimeFilterKind::MIN_MAX && contrib.min_val > contrib.max_val) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CONTRIBUTION_RANGE",
			                    StringUtil::Format("contribution min_val (%lld) exceeds max_val (%lld)",
			                                       contrib.min_val, contrib.max_val));
		}
		if (kind == RuntimeFilterKind::BLOOM_SET && contrib.keys.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_BLOOM_CONTRIBUTION_KEYS",
			                    "non-empty BLOOM_SET contribution must provide keys or set overflowed = true");
		}
	}

	shared_ptr<ExternalInputGate> gate_to_complete;
	{
		lock_guard<mutex> guard(lock);
		if (received_producers[contrib.producer_partition]) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_FILTER_CONTRIBUTION",
			                    StringUtil::Format("duplicate runtime filter contribution for producer_partition %u",
			                                       contrib.producer_partition));
		}
		received_producers[contrib.producer_partition] = true;
		received_count++;

		if (state == FilterPublishState::DISABLED) {
			return;
		}
		D_ASSERT(state == FilterPublishState::NOT_READY);

		if (contrib.overflowed) {
			state = FilterPublishState::DISABLED;
			merged_keys.clear();
			gate_to_complete = pre_init_gate;
		} else if (!contrib.empty) {
			int64_t contrib_min = contrib.min_val;
			int64_t contrib_max = contrib.max_val;
			bool overflow_detected = false;

			if (kind == RuntimeFilterKind::BLOOM_SET) {
				contrib_min = contrib.keys[0];
				contrib_max = contrib.keys[0];
				for (const int64_t key : contrib.keys) {
					contrib_min = std::min(contrib_min, key);
					contrib_max = std::max(contrib_max, key);
					merged_keys.insert(key);
					if (merged_keys.size() > max_bloom_entries) {
						overflow_detected = true;
						break;
					}
				}
			}

			if (overflow_detected) {
				state = FilterPublishState::DISABLED;
				merged_keys.clear();
				gate_to_complete = pre_init_gate;
			} else {
				if (!has_non_empty_bounds) {
					merged_min = contrib_min;
					merged_max = contrib_max;
					has_non_empty_bounds = true;
				} else {
					merged_min = std::min(merged_min, contrib_min);
					merged_max = std::max(merged_max, contrib_max);
				}
			}
		}

		if (state == FilterPublishState::NOT_READY && received_count == expected_producers) {
			state = FilterPublishState::PUBLISHED;
			gate_to_complete = pre_init_gate;
		}
	}

	if (gate_to_complete) {
		gate_to_complete->Complete();
	}
}

void RuntimeFilterCoordinator::CancelFilter() {
	shared_ptr<ExternalInputGate> gate_to_cancel;
	{
		lock_guard<mutex> guard(lock);
		state = FilterPublishState::DISABLED;
		merged_keys.clear();
		gate_to_cancel = pre_init_gate;
	}
	if (gate_to_cancel) {
		gate_to_cancel->Cancel();
	}
}

void RuntimeFilterCoordinator::DisableFilter() {
	shared_ptr<ExternalInputGate> gate_to_complete;
	{
		lock_guard<mutex> guard(lock);
		if (state != FilterPublishState::NOT_READY) {
			return;
		}
		state = FilterPublishState::DISABLED;
		merged_keys.clear();
		gate_to_complete = pre_init_gate;
	}
	if (gate_to_complete) {
		gate_to_complete->Complete();
	}
}

bool RuntimeFilterCoordinator::EvaluateValue(int64_t value) const {
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED) {
		return true;
	}
	if (!has_non_empty_bounds) {
		return false;
	}
	if (value < merged_min || value > merged_max) {
		return false;
	}
	if (kind == RuntimeFilterKind::BLOOM_SET) {
		return merged_keys.find(value) != merged_keys.end();
	}
	return true;
}

bool RuntimeFilterCoordinator::EvaluateRangeOverlap(int64_t rg_min, int64_t rg_max) const {
	if (rg_min > rg_max) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ROW_GROUP_RANGE",
		                    StringUtil::Format("row group min (%lld) exceeds max (%lld)", rg_min, rg_max));
	}
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED) {
		return true;
	}
	if (!has_non_empty_bounds) {
		return false;
	}
	return !(rg_max < merged_min || rg_min > merged_max);
}

FilterPublishState RuntimeFilterCoordinator::GetState() const {
	lock_guard<mutex> guard(lock);
	return state;
}

RuntimeFilterKind RuntimeFilterCoordinator::GetKind() const {
	return kind;
}

FilterWaitPolicy RuntimeFilterCoordinator::GetWaitPolicy() const {
	return wait_policy;
}

uint32_t RuntimeFilterCoordinator::GetExpectedProducers() const {
	return expected_producers;
}

uint32_t RuntimeFilterCoordinator::GetReceivedProducers() const {
	lock_guard<mutex> guard(lock);
	return received_count;
}

uint64_t RuntimeFilterCoordinator::GetMaxBloomEntries() const {
	return max_bloom_entries;
}

bool RuntimeFilterCoordinator::IsCompleteEmptySet() const {
	lock_guard<mutex> guard(lock);
	return state == FilterPublishState::PUBLISHED && !has_non_empty_bounds;
}

bool RuntimeFilterCoordinator::GetMinMaxBounds(int64_t &out_min, int64_t &out_max) const {
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED || !has_non_empty_bounds) {
		return false;
	}
	out_min = merged_min;
	out_max = merged_max;
	return true;
}

idx_t RuntimeFilterCoordinator::GetMergedKeyCount() const {
	lock_guard<mutex> guard(lock);
	return merged_keys.size();
}

shared_ptr<ExternalInputGate> RuntimeFilterCoordinator::GetPreInitGate() const {
	return pre_init_gate;
}

//===--------------------------------------------------------------------===//
// Canonical Cross-Process Hash Helpers & SplitBlockBloomFilter
//===--------------------------------------------------------------------===//

namespace {

// Standard odd 32-bit salt multipliers from Putze et al. (2009) / Parquet / OceanBase ObPxBloomFilter.
constexpr uint32_t SPLIT_BLOCK_SALTS[SplitBlockBloomFilter::WORDS_PER_BLOCK] = {
    0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU, 0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};

constexpr uint64_t FNV1A_64_OFFSET_BASIS = 14695981039346656037ULL;
constexpr uint64_t FNV1A_64_PRIME = 1099511628211ULL;

inline uint64_t SplitMix64(uint64_t x) noexcept {
	x += 0x9e3779b97f4a7c15ULL;
	x = (x ^ (x >> 30U)) * 0xbf58476d1ce4e5b9ULL;
	x = (x ^ (x >> 27U)) * 0x94d049bb133111ebULL;
	return x ^ (x >> 31U);
}

inline bool IsValidBloomBlockCount(uint32_t num_blocks) noexcept {
	return num_blocks >= SplitBlockBloomFilter::MIN_BLOCKS && num_blocks <= SplitBlockBloomFilter::MAX_BLOCKS &&
	       (num_blocks & (num_blocks - 1U)) == 0U;
}

inline uint32_t PopCount32(uint32_t x) noexcept {
#if defined(__GNUC__) || defined(__clang__)
	return static_cast<uint32_t>(__builtin_popcount(x));
#else
	x = x - ((x >> 1U) & 0x55555555U);
	x = (x & 0x33333333U) + ((x >> 2U) & 0x33333333U);
	return (((x + (x >> 4U)) & 0x0F0F0F0FU) * 0x01010101U) >> 24U;
#endif
}

inline uint64_t SaturatingAddU64(uint64_t a, uint64_t b) noexcept {
	if (std::numeric_limits<uint64_t>::max() - a < b) {
		return std::numeric_limits<uint64_t>::max();
	}
	return a + b;
}

} // namespace

const char *AdaptiveFilterModeToString(AdaptiveFilterMode mode) {
	switch (mode) {
	case AdaptiveFilterMode::MIN_MAX:
		return "MIN_MAX";
	case AdaptiveFilterMode::EXACT_IN_SET:
		return "EXACT_IN_SET";
	case AdaptiveFilterMode::SPLIT_BLOCK_BLOOM:
		return "SPLIT_BLOCK_BLOOM";
	case AdaptiveFilterMode::COMPLETE_EMPTY:
		return "COMPLETE_EMPTY";
	case AdaptiveFilterMode::DISABLED:
		return "DISABLED";
	default:
		return "DISABLED";
	}
}

uint64_t RuntimeFilterHashInt64(int64_t v) {
	return SplitMix64(static_cast<uint64_t>(v));
}

uint64_t RuntimeFilterHashUInt64(uint64_t v) {
	return SplitMix64(v);
}

uint64_t RuntimeFilterHashHugeint(int64_t upper, uint64_t lower) {
	const uint64_t hi = SplitMix64(static_cast<uint64_t>(upper));
	const uint64_t lo = SplitMix64(lower ^ 0xd6e8feb86659fd93ULL);
	return SplitMix64(hi ^ (lo + 0x9e3779b97f4a7c15ULL + (hi << 6U) + (hi >> 2U)));
}

uint64_t RuntimeFilterHashBytes(const char *data, idx_t len) {
	uint64_t h = FNV1A_64_OFFSET_BASIS;
	if (data != nullptr) {
		for (idx_t i = 0; i < len; i++) {
			h ^= static_cast<uint8_t>(data[i]);
			h *= FNV1A_64_PRIME;
		}
	}
	return SplitMix64(h);
}

uint32_t SplitBlockBloomFilter::ChooseBlockCount(uint64_t estimated_ndv) {
	// Target ~10-16 bits/key (~0.5-1% FPR) while bounding wire size in [8 KB, 128 KB].
	if (estimated_ndv <= 2048ULL) {
		return 256U;
	}
	if (estimated_ndv <= 8192ULL) {
		return 512U;
	}
	if (estimated_ndv <= 24576ULL) {
		return 1024U;
	}
	if (estimated_ndv <= 49152ULL) {
		return 2048U;
	}
	return MAX_BLOCKS;
}

void SplitBlockBloomFilter::Initialize(uint32_t num_blocks_p) {
	if (!IsValidBloomBlockCount(num_blocks_p)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_BLOOM_BLOCK_COUNT",
		                    StringUtil::Format("SplitBlockBloomFilter num_blocks (%u) must be a power of 2 in [%u, %u]",
		                                       num_blocks_p, MIN_BLOCKS, MAX_BLOCKS));
	}
	num_blocks = num_blocks_p;
	blocks.assign(num_blocks, Block {});
}

void SplitBlockBloomFilter::Reset() {
	num_blocks = 0;
	blocks.clear();
}

void SplitBlockBloomFilter::InsertHash64(uint64_t hash) {
	if (num_blocks == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNINITIALIZED_BLOOM_FILTER",
		                    "SplitBlockBloomFilter::InsertHash64 called before Initialize()");
	}
	// Apply SplitMix64 defensively so even sequential caller hashes distribute uniformly across blocks and lanes.
	const uint64_t mixed = SplitMix64(hash);
	const uint32_t block_idx = static_cast<uint32_t>(mixed >> 32U) & (num_blocks - 1U);
	const uint32_t key = static_cast<uint32_t>(mixed);
	auto &block = blocks[block_idx];
	for (uint32_t i = 0; i < WORDS_PER_BLOCK; i++) {
		const uint32_t bit = (key * SPLIT_BLOCK_SALTS[i]) >> 27U;
		block.words[i] |= (1U << bit);
	}
}

bool SplitBlockBloomFilter::TestHash64(uint64_t hash) const {
	if (num_blocks == 0) {
		return true;
	}
	const uint64_t mixed = SplitMix64(hash);
	const uint32_t block_idx = static_cast<uint32_t>(mixed >> 32U) & (num_blocks - 1U);
	const uint32_t key = static_cast<uint32_t>(mixed);
	const auto &block = blocks[block_idx];
	uint32_t matched = 1U;
	for (uint32_t i = 0; i < WORDS_PER_BLOCK; i++) {
		const uint32_t bit = (key * SPLIT_BLOCK_SALTS[i]) >> 27U;
		matched &= (block.words[i] >> bit) & 1U;
	}
	return matched != 0U;
}

bool SplitBlockBloomFilter::MergeFrom(const SplitBlockBloomFilter &other) {
	if (num_blocks == 0 || other.num_blocks == 0 || num_blocks != other.num_blocks) {
		return false;
	}
	for (uint32_t b = 0; b < num_blocks; b++) {
		for (uint32_t i = 0; i < WORDS_PER_BLOCK; i++) {
			blocks[b].words[i] |= other.blocks[b].words[i];
		}
	}
	return true;
}

double SplitBlockBloomFilter::EstimatedFillRatio() const {
	if (num_blocks == 0) {
		return 0.0;
	}
	uint64_t set_bits = 0;
	for (const auto &block : blocks) {
		for (uint32_t i = 0; i < WORDS_PER_BLOCK; i++) {
			set_bits += PopCount32(block.words[i]);
		}
	}
	const double total_bits = static_cast<double>(num_blocks) * static_cast<double>(WORDS_PER_BLOCK * 32U);
	return static_cast<double>(set_bits) / total_bits;
}

vector<uint8_t> SplitBlockBloomFilter::SerializeBytes() const {
	if (num_blocks == 0) {
		return {};
	}
	vector<uint8_t> out(static_cast<idx_t>(num_blocks) * BYTES_PER_BLOCK);
	idx_t offset = 0;
	for (const auto &block : blocks) {
		for (uint32_t i = 0; i < WORDS_PER_BLOCK; i++) {
			const uint32_t w = block.words[i];
			out[offset + 0] = static_cast<uint8_t>(w & 0xFFU);
			out[offset + 1] = static_cast<uint8_t>((w >> 8U) & 0xFFU);
			out[offset + 2] = static_cast<uint8_t>((w >> 16U) & 0xFFU);
			out[offset + 3] = static_cast<uint8_t>((w >> 24U) & 0xFFU);
			offset += 4;
		}
	}
	return out;
}

bool SplitBlockBloomFilter::DeserializeBytes(const vector<uint8_t> &bytes, SplitBlockBloomFilter &out) {
	const idx_t min_bytes = static_cast<idx_t>(MIN_BLOCKS) * BYTES_PER_BLOCK;
	const idx_t max_bytes = static_cast<idx_t>(MAX_BLOCKS) * BYTES_PER_BLOCK;
	if (bytes.size() < min_bytes || bytes.size() > max_bytes || (bytes.size() % BYTES_PER_BLOCK) != 0) {
		return false;
	}
	const uint32_t block_count = static_cast<uint32_t>(bytes.size() / BYTES_PER_BLOCK);
	if (!IsValidBloomBlockCount(block_count)) {
		return false;
	}
	SplitBlockBloomFilter decoded;
	decoded.Initialize(block_count);
	idx_t offset = 0;
	for (uint32_t b = 0; b < block_count; b++) {
		for (uint32_t i = 0; i < WORDS_PER_BLOCK; i++) {
			decoded.blocks[b].words[i] =
			    static_cast<uint32_t>(bytes[offset + 0]) | (static_cast<uint32_t>(bytes[offset + 1]) << 8U) |
			    (static_cast<uint32_t>(bytes[offset + 2]) << 16U) | (static_cast<uint32_t>(bytes[offset + 3]) << 24U);
			offset += 4;
		}
	}
	out = std::move(decoded);
	return true;
}

//===--------------------------------------------------------------------===//
// AdaptiveRuntimeFilterMerger
//===--------------------------------------------------------------------===//

AdaptiveRuntimeFilterMerger::AdaptiveRuntimeFilterMerger(uint32_t expected_producers_p, uint32_t bloom_num_blocks_p,
                                                         uint32_t in_set_limit_p, uint64_t max_bloom_ndv_p,
                                                         bool supports_min_max_p,
                                                         shared_ptr<ExternalInputGate> pre_init_gate_p)
    : expected_producers(expected_producers_p), bloom_num_blocks(bloom_num_blocks_p), in_set_limit(in_set_limit_p),
      max_bloom_ndv(max_bloom_ndv_p), supports_min_max(supports_min_max_p), pre_init_gate(std::move(pre_init_gate_p)),
      received_producers(expected_producers_p, false) {
	if (expected_producers == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RUNTIME_FILTER",
		                    "AdaptiveRuntimeFilterMerger expected_producers must be strictly positive (> 0)");
	}
	if (!IsValidBloomBlockCount(bloom_num_blocks)) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_BLOOM_BLOCK_COUNT",
		    StringUtil::Format("AdaptiveRuntimeFilterMerger bloom_num_blocks (%u) must be a power of 2 in [%u, %u]",
		                       bloom_num_blocks, SplitBlockBloomFilter::MIN_BLOCKS, SplitBlockBloomFilter::MAX_BLOCKS));
	}
}

void AdaptiveRuntimeFilterMerger::PromoteToBloomLocked() {
	if (using_bloom) {
		return;
	}
	merged_bloom.Initialize(bloom_num_blocks);
	for (int64_t key : merged_int_keys) {
		merged_bloom.InsertHash64(RuntimeFilterHashInt64(key));
	}
	for (const auto &key : merged_string_keys) {
		merged_bloom.InsertHash64(RuntimeFilterHashBytes(key.data(), key.size()));
	}
	merged_int_keys.clear();
	merged_string_keys.clear();
	using_bloom = true;
}

void AdaptiveRuntimeFilterMerger::MarkSaturatedLocked() {
	is_saturated = true;
	using_bloom = false;
	merged_int_keys.clear();
	merged_string_keys.clear();
	merged_bloom.Reset();
}

void AdaptiveRuntimeFilterMerger::SubmitWorkerContribution(const AdaptiveFilterContribution &contrib) {
	if (contrib.producer_partition >= expected_producers) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_PRODUCER_PARTITION",
		                    StringUtil::Format("producer_partition %u out of range [0, %u)", contrib.producer_partition,
		                                       expected_producers));
	}
	if (!contrib.empty && contrib.has_bounds && contrib.min_val > contrib.max_val) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CONTRIBUTION_RANGE",
		    StringUtil::Format("contribution min_val (%lld) exceeds max_val (%lld)", contrib.min_val, contrib.max_val));
	}
	if (!contrib.exact_int_keys.empty() && !contrib.exact_string_keys.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MIXED_RUNTIME_FILTER_KEY_TYPE",
		                    "Worker contribution cannot provide both exact_int_keys and exact_string_keys");
	}
	if (contrib.is_string_key && !contrib.exact_int_keys.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MIXED_RUNTIME_FILTER_KEY_TYPE",
		                    "Worker contribution with is_string_key = true cannot provide exact_int_keys");
	}
	if (!contrib.is_string_key && !contrib.exact_string_keys.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MIXED_RUNTIME_FILTER_KEY_TYPE",
		                    "Worker contribution with is_string_key = false cannot provide exact_string_keys");
	}

	SplitBlockBloomFilter incoming_bloom;
	bool has_incoming_bloom = false;
	if (!contrib.empty && !contrib.saturated && !contrib.bloom_bytes.empty()) {
		if (!SplitBlockBloomFilter::DeserializeBytes(contrib.bloom_bytes, incoming_bloom)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_BLOOM_FILTER",
			                    "Worker contribution contains malformed SplitBlockBloomFilter payload");
		}
		if (incoming_bloom.BlockCount() != bloom_num_blocks) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "BLOOM_BLOCK_COUNT_MISMATCH",
			                    StringUtil::Format("Worker Bloom block count %u does not match merger block count %u",
			                                       incoming_bloom.BlockCount(), bloom_num_blocks));
		}
		has_incoming_bloom = true;
	}

	shared_ptr<ExternalInputGate> gate_to_complete;
	{
		lock_guard<mutex> guard(lock);
		if (received_producers[contrib.producer_partition]) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_FILTER_CONTRIBUTION",
			                    StringUtil::Format("duplicate runtime filter contribution for producer_partition %u",
			                                       contrib.producer_partition));
		}
		const bool contrib_declares_key_type = !contrib.empty || contrib.is_string_key ||
		                                       !contrib.exact_int_keys.empty() || !contrib.exact_string_keys.empty();
		if (contrib_declares_key_type) {
			if (key_type_established && is_string_key != contrib.is_string_key) {
				ThrowDuckSkeinError(
				    DuckSkeinErrorClass::INVALID_ARGUMENT, "MIXED_RUNTIME_FILTER_KEY_TYPE",
				    "Worker contribution key type (is_string_key) conflicts with previously submitted contributions");
			}
			key_type_established = true;
			is_string_key = contrib.is_string_key;
		}
		received_producers[contrib.producer_partition] = true;
		received_count++;

		if (state != FilterPublishState::NOT_READY) {
			return;
		}

		// Handle explicit producer saturation before `!contrib.empty` so `{empty=true, saturated=true}` fails open
		// to DISABLED instead of falsely publishing COMPLETE_EMPTY.
		if (contrib.saturated) {
			MarkSaturatedLocked();
			if (contrib.empty || !contrib.has_bounds) {
				bounds_incomplete = true;
			}
		}

		if (!contrib.empty) {
			any_non_empty = true;

			// Always widen global min/max bounds across every non-empty producer so degraded MIN_MAX is exact.
			if (supports_min_max) {
				if (contrib.has_bounds) {
					if (!has_non_empty_bounds) {
						merged_min = contrib.min_val;
						merged_max = contrib.max_val;
						has_non_empty_bounds = true;
					} else {
						merged_min = std::min(merged_min, contrib.min_val);
						merged_max = std::max(merged_max, contrib.max_val);
					}
				} else {
					// A non-empty contribution lacking bounds makes global [min, max] incomplete.
					bounds_incomplete = true;
				}
			}

			uint64_t contrib_distinct = contrib.distinct_count;
			if (contrib_distinct == 0) {
				contrib_distinct = !contrib.exact_int_keys.empty()
				                       ? static_cast<uint64_t>(contrib.exact_int_keys.size())
				                       : static_cast<uint64_t>(contrib.exact_string_keys.size());
			}
			reported_distinct_sum = SaturatingAddU64(reported_distinct_sum, contrib_distinct);

			if (!is_saturated) {
				if (has_incoming_bloom) {
					PromoteToBloomLocked();
					const bool merged_ok = merged_bloom.MergeFrom(incoming_bloom);
					if (!merged_ok) {
						MarkSaturatedLocked();
					}
				} else if (!contrib.exact_string_keys.empty()) {
					if (using_bloom) {
						for (const auto &key : contrib.exact_string_keys) {
							merged_bloom.InsertHash64(RuntimeFilterHashBytes(key.data(), key.size()));
						}
					} else {
						for (const auto &key : contrib.exact_string_keys) {
							if (!using_bloom) {
								merged_string_keys.insert(key);
								if (merged_string_keys.size() > static_cast<idx_t>(in_set_limit)) {
									PromoteToBloomLocked();
								}
							} else {
								merged_bloom.InsertHash64(RuntimeFilterHashBytes(key.data(), key.size()));
							}
						}
					}
				} else if (!contrib.exact_int_keys.empty()) {
					if (using_bloom) {
						for (int64_t key : contrib.exact_int_keys) {
							merged_bloom.InsertHash64(RuntimeFilterHashInt64(key));
						}
					} else {
						for (int64_t key : contrib.exact_int_keys) {
							if (!using_bloom) {
								merged_int_keys.insert(key);
								if (merged_int_keys.size() > static_cast<idx_t>(in_set_limit)) {
									PromoteToBloomLocked();
								}
							} else {
								merged_bloom.InsertHash64(RuntimeFilterHashInt64(key));
							}
						}
					}
				} else {
					// A non-empty contribution carrying neither exact keys nor a Bloom filter (e.g. bounds-only)
					// cannot safely merge with key/Bloom peers; degrade to MIN_MAX or DISABLED.
					MarkSaturatedLocked();
				}

				if (!is_saturated) {
					const uint64_t distinct_estimate =
					    using_bloom
					        ? reported_distinct_sum
					        : static_cast<uint64_t>(is_string_key ? merged_string_keys.size() : merged_int_keys.size());
					if (distinct_estimate > max_bloom_ndv ||
					    (using_bloom && merged_bloom.EstimatedFillRatio() > MAX_BLOOM_FILL_RATIO)) {
						MarkSaturatedLocked();
					}
				}
			}
		}

		// If saturated and MIN_MAX degradation is impossible, disable immediately so consumers stop waiting.
		if (is_saturated && (!supports_min_max || bounds_incomplete)) {
			state = FilterPublishState::DISABLED;
			effective_mode = AdaptiveFilterMode::DISABLED;
			gate_to_complete = pre_init_gate;
		}

		if (state == FilterPublishState::NOT_READY && received_count == expected_producers) {
			if (is_saturated) {
				if (supports_min_max && has_non_empty_bounds && !bounds_incomplete) {
					state = FilterPublishState::PUBLISHED;
					effective_mode = AdaptiveFilterMode::MIN_MAX;
				} else {
					state = FilterPublishState::DISABLED;
					effective_mode = AdaptiveFilterMode::DISABLED;
				}
			} else if (!any_non_empty) {
				state = FilterPublishState::PUBLISHED;
				effective_mode = AdaptiveFilterMode::COMPLETE_EMPTY;
			} else if (using_bloom) {
				state = FilterPublishState::PUBLISHED;
				effective_mode = AdaptiveFilterMode::SPLIT_BLOCK_BLOOM;
			} else if (!merged_int_keys.empty() || !merged_string_keys.empty()) {
				state = FilterPublishState::PUBLISHED;
				effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
			} else if (supports_min_max && has_non_empty_bounds && !bounds_incomplete) {
				state = FilterPublishState::PUBLISHED;
				effective_mode = AdaptiveFilterMode::MIN_MAX;
			} else {
				state = FilterPublishState::DISABLED;
				effective_mode = AdaptiveFilterMode::DISABLED;
			}
			gate_to_complete = pre_init_gate;
		}
	}

	if (gate_to_complete) {
		gate_to_complete->Complete();
	}
}

void AdaptiveRuntimeFilterMerger::Disable() {
	shared_ptr<ExternalInputGate> gate_to_complete;
	{
		lock_guard<mutex> guard(lock);
		if (state != FilterPublishState::NOT_READY) {
			return;
		}
		state = FilterPublishState::DISABLED;
		effective_mode = AdaptiveFilterMode::DISABLED;
		merged_int_keys.clear();
		merged_string_keys.clear();
		merged_bloom.Reset();
		using_bloom = false;
		gate_to_complete = pre_init_gate;
	}
	if (gate_to_complete) {
		gate_to_complete->Complete();
	}
}

void AdaptiveRuntimeFilterMerger::Cancel() {
	shared_ptr<ExternalInputGate> gate_to_cancel;
	{
		lock_guard<mutex> guard(lock);
		state = FilterPublishState::DISABLED;
		effective_mode = AdaptiveFilterMode::DISABLED;
		merged_int_keys.clear();
		merged_string_keys.clear();
		merged_bloom.Reset();
		using_bloom = false;
		gate_to_cancel = pre_init_gate;
	}
	if (gate_to_cancel) {
		gate_to_cancel->Cancel();
	}
}

FilterPublishState AdaptiveRuntimeFilterMerger::GetState() const {
	lock_guard<mutex> guard(lock);
	return state;
}

AdaptiveFilterMode AdaptiveRuntimeFilterMerger::GetEffectiveMode() const {
	lock_guard<mutex> guard(lock);
	return effective_mode;
}

bool AdaptiveRuntimeFilterMerger::GetMinMaxBounds(int64_t &out_min, int64_t &out_max) const {
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED || !supports_min_max || !has_non_empty_bounds || bounds_incomplete ||
	    effective_mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return false;
	}
	out_min = merged_min;
	out_max = merged_max;
	return true;
}

vector<int64_t> AdaptiveRuntimeFilterMerger::GetExactIntKeys() const {
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED || effective_mode != AdaptiveFilterMode::EXACT_IN_SET) {
		return {};
	}
	vector<int64_t> out(merged_int_keys.begin(), merged_int_keys.end());
	std::sort(out.begin(), out.end());
	return out;
}

vector<string> AdaptiveRuntimeFilterMerger::GetExactStringKeys() const {
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED || effective_mode != AdaptiveFilterMode::EXACT_IN_SET) {
		return {};
	}
	vector<string> out(merged_string_keys.begin(), merged_string_keys.end());
	std::sort(out.begin(), out.end());
	return out;
}

vector<uint8_t> AdaptiveRuntimeFilterMerger::GetBloomBytes() const {
	lock_guard<mutex> guard(lock);
	if (state != FilterPublishState::PUBLISHED || effective_mode != AdaptiveFilterMode::SPLIT_BLOCK_BLOOM) {
		return {};
	}
	return merged_bloom.SerializeBytes();
}

uint64_t AdaptiveRuntimeFilterMerger::GetTotalDistinctCount() const {
	lock_guard<mutex> guard(lock);
	if (effective_mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return 0ULL;
	}
	if (!using_bloom && !is_saturated) {
		const idx_t exact_count = is_string_key ? merged_string_keys.size() : merged_int_keys.size();
		if (exact_count > 0) {
			return static_cast<uint64_t>(exact_count);
		}
	}
	return reported_distinct_sum;
}

uint32_t AdaptiveRuntimeFilterMerger::GetExpectedProducers() const {
	return expected_producers;
}

uint32_t AdaptiveRuntimeFilterMerger::GetReceivedProducers() const {
	lock_guard<mutex> guard(lock);
	return received_count;
}

uint32_t AdaptiveRuntimeFilterMerger::GetBloomBlockCount() const {
	return bloom_num_blocks;
}

bool AdaptiveRuntimeFilterMerger::IsStringKey() const {
	lock_guard<mutex> guard(lock);
	return is_string_key;
}

bool AdaptiveRuntimeFilterMerger::SupportsMinMax() const {
	return supports_min_max;
}

} // namespace duckskein
} // namespace duckdb
