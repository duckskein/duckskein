#pragma once

#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
namespace duckskein {

inline idx_t SaturatingAdd(idx_t a, idx_t b, bool *overflowed = nullptr) {
	const idx_t max_val = NumericLimits<idx_t>::Maximum();
	if (b > max_val - a) {
		if (overflowed) {
			*overflowed = true;
		}
		return max_val;
	}
	return a + b;
}

inline idx_t SaturatingAddCapped(idx_t a, idx_t b, idx_t cap) {
	const auto capped = MinValue(b, cap);
	return a >= cap - capped ? cap : a + capped;
}

inline idx_t SaturatingMul(idx_t a, idx_t b) {
	if (a == 0 || b == 0) {
		return 0;
	}
	const idx_t max_val = NumericLimits<idx_t>::Maximum();
	return a > max_val / b ? max_val : a * b;
}

} // namespace duckskein
} // namespace duckdb
