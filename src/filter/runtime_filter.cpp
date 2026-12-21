#include "duckskein/filter/runtime_filter.hpp"

#include "duckdb/common/string_util.hpp"

#include <algorithm>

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

} // namespace duckskein
} // namespace duckdb
