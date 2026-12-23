#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/read_stream.hpp"

namespace duckdb {
namespace duckskein {

// Objects that other processes send may not nest deeper than this, because decoding them recurses.
constexpr idx_t MAX_WIRE_NESTING_LEVEL = 512;

// Reads bytes that belong to somebody else. A MemoryStream of DuckDB would need write access to them.
class BytesReadStream final : public ReadStream {
public:
	BytesReadStream(const_data_ptr_t data_p, idx_t size_p) : data(data_p), size(size_p) {
	}

	void ReadData(data_ptr_t target, idx_t bytes) override {
		if (bytes > size) {
			throw SerializationException("the data ends too early");
		}
		if (bytes > 0) {
			memcpy(target, data, bytes);
		}
		data += bytes;
		size -= bytes;
	}
	void ReadData(QueryContext, data_ptr_t target, idx_t bytes) override {
		ReadData(target, bytes);
	}

	idx_t Remaining() const {
		return size;
	}
	optional_idx RemainingBytes() const override {
		return size;
	}

private:
	const_data_ptr_t data;
	idx_t size;
};

} // namespace duckskein
} // namespace duckdb
