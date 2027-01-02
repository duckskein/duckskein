#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/typedefs.hpp"

#include <condition_variable>
#include <mutex>
#include <utility>

namespace duckdb {
namespace duckskein {

// Fence that prevents reactor/stream callbacks from accessing an owning query after teardown begins.
struct CallbackGate {
	std::mutex lock;
	std::condition_variable cv;
	idx_t in_flight = 0;
	bool closed = false;

	struct Guard {
		shared_ptr<CallbackGate> gate;
		bool active = false;

		explicit Guard(shared_ptr<CallbackGate> gate_p) : gate(std::move(gate_p)) {
			std::lock_guard<std::mutex> guard(gate->lock);
			if (!gate->closed) {
				gate->in_flight++;
				active = true;
			}
		}

		~Guard() {
			if (!active) {
				return;
			}
			std::lock_guard<std::mutex> guard(gate->lock);
			gate->in_flight--;
			if (gate->in_flight == 0 && gate->closed) {
				gate->cv.notify_all();
			}
		}

		Guard(const Guard &) = delete;
		Guard &operator=(const Guard &) = delete;
	};

	void CloseAndWait() {
		std::unique_lock<std::mutex> guard(lock);
		closed = true;
		cv.wait(guard, [this]() { return in_flight == 0; });
	}
};

} // namespace duckskein
} // namespace duckdb
