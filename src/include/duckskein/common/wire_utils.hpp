#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <functional>

namespace duckdb {
namespace duckskein {

// Objects in frames and envelopes received from peers may not nest deeper than this: decoding them recurses.
static constexpr idx_t MAX_WIRE_NESTING_LEVEL = 512;

// Zero-copy read-only ReadStream over caller-owned immutable bytes without copying or const_cast.
class ConstBytesReadStream final : public ReadStream {
public:
	ConstBytesReadStream(const_data_ptr_t data_p, idx_t size_p) : data(data_p), size(size_p), position(0) {
	}

	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		ReadData(QueryContext(), buffer, read_size);
	}

	void ReadData(QueryContext, data_ptr_t buffer, idx_t read_size) override {
		if (read_size > size - position) {
			throw SerializationException("Failed to deserialize: not enough data in buffer to fulfill read request");
		}
		if (read_size > 0) {
			std::memcpy(buffer, data + position, read_size);
			position += read_size;
		}
	}

	idx_t GetPosition() const {
		return position;
	}

	idx_t Remaining() const {
		return size - position;
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t position;
};

// Non-copyable RAII scope guard executing a cleanup callback on scope exit.
struct ScopeExit {
	explicit ScopeExit(std::function<void()> fn_p) : fn(std::move(fn_p)) {
	}
	~ScopeExit() {
		if (fn) {
			fn();
		}
	}
	ScopeExit(const ScopeExit &) = delete;
	ScopeExit &operator=(const ScopeExit &) = delete;

	std::function<void()> fn;
};

// Formats raw bytes as a lowercase hexadecimal string.
inline string BytesToLowerHex(const_data_ptr_t data, idx_t len) {
	static constexpr char HEX_DIGITS[] = "0123456789abcdef";
	string hex;
	hex.reserve(len * 2);
	for (idx_t i = 0; i < len; i++) {
		const unsigned char byte = static_cast<unsigned char>(data[i]);
		hex.push_back(HEX_DIGITS[byte >> 4U]);
		hex.push_back(HEX_DIGITS[byte & 0x0FU]);
	}
	return hex;
}

inline string BytesToLowerHex(const string &raw) {
	return BytesToLowerHex(reinterpret_cast<const_data_ptr_t>(raw.data()), raw.size());
}

// Clamps uint64_t millisecond timeouts so adding to steady_clock::now() cannot overflow int64_t.
inline std::chrono::milliseconds SafeChronoMilliseconds(uint64_t ms) {
	static constexpr uint64_t MAX_SAFE_TIMEOUT_MS = 1000000000000ULL;
	return std::chrono::milliseconds(static_cast<int64_t>(std::min<uint64_t>(ms, MAX_SAFE_TIMEOUT_MS)));
}

} // namespace duckskein
} // namespace duckdb
