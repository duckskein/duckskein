#pragma once

#include "duckskein/error.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parallel/external_input_event.hpp"

namespace duckdb {
namespace duckskein {

// Portable distributed Runtime Filter representation kinds (design doc 05 section 3).
enum class RuntimeFilterKind : uint8_t { MIN_MAX = 0, BLOOM_SET = 1 };

// Consumer wait policy when the filter is not yet published at scan start (design doc 05 section 2.1).
enum class FilterWaitPolicy : uint8_t { NO_WAIT = 0, WAIT_UP_TO = 1, BARRIER = 2 };

// Monotonic artifact publication state machine: NOT_READY -> PUBLISHED | DISABLED (design doc 05 section 2.1).
enum class FilterPublishState : uint8_t { NOT_READY = 0, PUBLISHED = 1, DISABLED = 2 };

// One build-side partition's complete contribution fragment.
struct RuntimeFilterContribution {
	uint32_t producer_partition = 0;
	bool empty = true;
	int64_t min_val = 0;
	int64_t max_val = 0;
	vector<int64_t> keys;
	bool overflowed = false;
};

// Thread-safe coordinator merging per-partition build contributions into an immutable Runtime Filter
// and releasing an optional Core Seam #7 PRE_INIT ExternalInputGate without holding internal locks.
class RuntimeFilterCoordinator {
public:
	RuntimeFilterCoordinator(RuntimeFilterKind kind_p, uint32_t expected_producers_p, uint64_t max_bloom_entries_p,
	                         FilterWaitPolicy wait_policy_p, shared_ptr<ExternalInputGate> pre_init_gate_p = nullptr);

	// Merges one producer partition's contribution. Transitions to PUBLISHED once all expected producers report,
	// or to DISABLED on overflow, completing any attached ExternalInputGate so consumers never hang.
	void SubmitContribution(const RuntimeFilterContribution &contrib);

	// Cancels the filter on query cancellation/failure, transitioning to DISABLED and cancelling pre_init_gate.
	void CancelFilter();

	// Disables the filter at the artifact level (e.g., wait timeout), transitioning to DISABLED and completing
	// pre_init_gate so consumers proceed safely in PASS_ALL mode.
	void DisableFilter();

	// Late-bound value check: true if row may match (always true when NOT_READY or DISABLED).
	bool EvaluateValue(int64_t value) const;

	// Row-group statistics overlap check: false iff PUBLISHED and [rg_min, rg_max] is disjoint from filter bounds.
	bool EvaluateRangeOverlap(int64_t rg_min, int64_t rg_max) const;

	FilterPublishState GetState() const;
	RuntimeFilterKind GetKind() const;
	FilterWaitPolicy GetWaitPolicy() const;
	uint32_t GetExpectedProducers() const;
	uint32_t GetReceivedProducers() const;
	uint64_t GetMaxBloomEntries() const;
	bool IsCompleteEmptySet() const;
	bool GetMinMaxBounds(int64_t &out_min, int64_t &out_max) const;
	idx_t GetMergedKeyCount() const;
	shared_ptr<ExternalInputGate> GetPreInitGate() const;

private:
	const RuntimeFilterKind kind;
	const uint32_t expected_producers;
	const uint64_t max_bloom_entries;
	const FilterWaitPolicy wait_policy;
	shared_ptr<ExternalInputGate> pre_init_gate;

	// Leaf lock protecting filter state; never held while invoking ExternalInputGate transitions.
	mutable mutex lock;
	FilterPublishState state = FilterPublishState::NOT_READY;
	vector<bool> received_producers;
	uint32_t received_count = 0;
	bool has_non_empty_bounds = false;
	int64_t merged_min = 0;
	int64_t merged_max = 0;
	unordered_set<int64_t> merged_keys;
};

// Effective runtime representation selected by the OceanBase-inspired 3-tier adaptive merger.
enum class AdaptiveFilterMode : uint8_t {
	MIN_MAX = 0,
	EXACT_IN_SET = 1,
	SPLIT_BLOCK_BLOOM = 2,
	COMPLETE_EMPTY = 3,
	DISABLED = 4
};

const char *AdaptiveFilterModeToString(AdaptiveFilterMode mode);

// Deterministic cross-process canonical 64-bit hash helpers (independent of ASLR and std::hash).
uint64_t RuntimeFilterHashInt64(int64_t v);
uint64_t RuntimeFilterHashUInt64(uint64_t v);
uint64_t RuntimeFilterHashHugeint(int64_t upper, uint64_t lower);
uint64_t RuntimeFilterHashBytes(const char *data, idx_t len);

// Cache-line-aligned 256-bit Split-Block Bloom Filter (Putze et al. / OceanBase ObPxBloomFilter).
// Each block holds 8 x uint32_t words (32 bytes = 256 bits) so every probe touches a single cache line.
class SplitBlockBloomFilter {
public:
	static constexpr uint32_t WORDS_PER_BLOCK = 8U;
	static constexpr uint32_t BYTES_PER_BLOCK = WORDS_PER_BLOCK * static_cast<uint32_t>(sizeof(uint32_t));
	static constexpr uint32_t MIN_BLOCKS = 64U;
	static constexpr uint32_t MAX_BLOCKS = 4096U;

	SplitBlockBloomFilter() = default;

	// Selects a power-of-2 block count in [256, 4096] targeting ~10-16 bits/key (~0.5-1% FPR).
	static uint32_t ChooseBlockCount(uint64_t estimated_ndv);

	// Allocates and zeroes `num_blocks_p` 256-bit blocks. Throws INVALID_ARGUMENT unless power-of-2 in [64, 4096].
	void Initialize(uint32_t num_blocks_p);

	// Releases all blocks and resets to the uninitialized state.
	void Reset();

	// Inserts a 64-bit key hash into one 256-bit block (setting 1 bit in each of the 8 lanes).
	void InsertHash64(uint64_t hash);

	// Probes a 64-bit key hash; fails open (returns true) when uninitialized.
	bool TestHash64(uint64_t hash) const;

	// Bitwise-OR merges `other` into this filter. Returns false if either is uninitialized or block counts differ.
	bool MergeFrom(const SplitBlockBloomFilter &other);

	// Fraction of set bits across all blocks in [0.0, 1.0] (0.0 when uninitialized).
	double EstimatedFillRatio() const;

	// Serializes all blocks as little-endian uint32_t words (empty when uninitialized).
	vector<uint8_t> SerializeBytes() const;

	// Validates byte length (power-of-2 block count in [64, 4096]) and decodes little-endian words into `out`.
	static bool DeserializeBytes(const vector<uint8_t> &bytes, SplitBlockBloomFilter &out);

	uint32_t BlockCount() const {
		return num_blocks;
	}
	bool IsInitialized() const {
		return num_blocks > 0;
	}

private:
	struct alignas(32) Block {
		uint32_t words[WORDS_PER_BLOCK] = {0, 0, 0, 0, 0, 0, 0, 0};
	};

	uint32_t num_blocks = 0;
	vector<Block> blocks;
};

// One Worker build-side partition contribution submitted into AdaptiveRuntimeFilterMerger.
struct AdaptiveFilterContribution {
	uint32_t producer_partition = 0;
	bool empty = true;
	bool has_bounds = false;
	int64_t min_val = 0;
	int64_t max_val = 0;
	uint64_t distinct_count = 0;
	bool is_string_key = false;
	vector<int64_t> exact_int_keys;
	vector<string> exact_string_keys;
	vector<uint8_t> bloom_bytes;
	bool saturated = false;
};

// Thread-safe OceanBase-style 2-level adaptive Runtime Filter merger on the Coordinator.
// Seamlessly promotes EXACT_IN_SET -> SPLIT_BLOCK_BLOOM across heterogeneous Worker contributions and
// degrades gracefully to MIN_MAX (when bounds are complete and supported) instead of discarding useful bounds.
class AdaptiveRuntimeFilterMerger {
public:
	static constexpr double MAX_BLOOM_FILL_RATIO = 0.85;

	AdaptiveRuntimeFilterMerger(uint32_t expected_producers_p, uint32_t bloom_num_blocks_p,
	                            uint32_t in_set_limit_p = 1024U, uint64_t max_bloom_ndv_p = 500000ULL,
	                            bool supports_min_max_p = true,
	                            shared_ptr<ExternalInputGate> pre_init_gate_p = nullptr);

	// Merges one Worker partition's contribution. Completes any attached pre_init_gate outside internal locks.
	void SubmitWorkerContribution(const AdaptiveFilterContribution &contrib);

	// Disables the filter (PASS_ALL) and completes any attached pre_init_gate outside internal locks.
	void Disable();

	// Cancels the filter on query abort and cancels any attached pre_init_gate outside internal locks.
	void Cancel();

	FilterPublishState GetState() const;
	AdaptiveFilterMode GetEffectiveMode() const;
	bool GetMinMaxBounds(int64_t &out_min, int64_t &out_max) const;
	vector<int64_t> GetExactIntKeys() const;
	vector<string> GetExactStringKeys() const;
	vector<uint8_t> GetBloomBytes() const;
	uint64_t GetTotalDistinctCount() const;
	uint32_t GetExpectedProducers() const;
	uint32_t GetReceivedProducers() const;
	uint32_t GetBloomBlockCount() const;
	bool IsStringKey() const;
	bool SupportsMinMax() const;

private:
	void PromoteToBloomLocked();
	void MarkSaturatedLocked();

	const uint32_t expected_producers;
	const uint32_t bloom_num_blocks;
	const uint32_t in_set_limit;
	const uint64_t max_bloom_ndv;
	const bool supports_min_max;
	shared_ptr<ExternalInputGate> pre_init_gate;

	// Leaf lock protecting merger state; never held while invoking ExternalInputGate transitions.
	mutable mutex lock;
	FilterPublishState state = FilterPublishState::NOT_READY;
	AdaptiveFilterMode effective_mode = AdaptiveFilterMode::DISABLED;
	vector<bool> received_producers;
	uint32_t received_count = 0;
	bool any_non_empty = false;
	bool has_non_empty_bounds = false;
	bool bounds_incomplete = false;
	int64_t merged_min = 0;
	int64_t merged_max = 0;
	bool key_type_established = false;
	bool is_string_key = false;
	bool using_bloom = false;
	bool is_saturated = false;
	uint64_t reported_distinct_sum = 0;
	unordered_set<int64_t> merged_int_keys;
	unordered_set<string> merged_string_keys;
	SplitBlockBloomFilter merged_bloom;
};

} // namespace duckskein
} // namespace duckdb
