#pragma once

#include "duckdb/common/vector.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace duckdb {
namespace duckskein {

// Invokes every registered wakeup callback outside the caller's mutex.
inline void WakeWaiters(const vector<InterruptState> &waiters) {
	for (const auto &waiter : waiters) {
		waiter.Callback();
	}
}

// Invokes every registered wakeup callback without propagating exceptions (for noexcept cleanup paths).
inline void WakeWaitersNoThrow(const vector<InterruptState> &waiters) noexcept {
	for (const auto &waiter : waiters) {
		try {
			waiter.Callback();
		} catch (...) {
		}
	}
}

} // namespace duckskein
} // namespace duckdb
