#pragma once

#include "duckdb/execution/physical_operator.hpp"

namespace duckdb {
namespace duckskein {

// Changes a physical plan and takes the changes back in the end, unless they are kept. DuckDB can then still run the
// plan if the Workers cannot.
class PlanChanges {
public:
	PlanChanges() = default;
	PlanChanges(const PlanChanges &) = delete;
	PlanChanges &operator=(const PlanChanges &) = delete;
	~PlanChanges() {
		for (auto change = undo.rbegin(); change != undo.rend(); ++change) {
			(*change)();
		}
	}

	// `target` must stay where it is until the changes are taken back.
	template <class T>
	void Set(T &target, T value) {
		// std::function needs a capture that can be copied
		auto original = make_shared_ptr<T>(std::move(target));
		target = std::move(value);
		undo.emplace_back([&target, original]() { target = std::move(*original); });
	}

	void Keep() {
		undo.clear();
	}

	// Transfers all recorded undo operations to a new PlanChanges so callers can roll back mutations later.
	unique_ptr<PlanChanges> Release() {
		auto released = make_uniq<PlanChanges>();
		released->undo.swap(undo);
		return released;
	}

private:
	vector<std::function<void()>> undo;
};

} // namespace duckskein
} // namespace duckdb
