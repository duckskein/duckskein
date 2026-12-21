#pragma once

#include "duckskein/error.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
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

} // namespace duckskein
} // namespace duckdb
