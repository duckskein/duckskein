#include "catch.hpp"

#include "duckskein/common/crc32c.hpp"

#include "duckdb/common/vector.hpp"

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// The definition of CRC32C, one bit at a time.
uint32_t ReferenceCrc32c(const data_t *data, idx_t size) {
	uint32_t crc = 0xFFFFFFFFU;
	for (idx_t i = 0; i < size; i++) {
		crc ^= data[i];
		for (idx_t bit = 0; bit < 8; bit++) {
			crc = (crc & 1U) ? (crc >> 1U) ^ 0x82F63B78U : crc >> 1U;
		}
	}
	return ~crc;
}

} // namespace

TEST_CASE("CRC32C returns the published check values (DSK-EXCHANGE-001)", "[duckskein][exchange]") {
	const string digits = "123456789";
	const vector<data_t> zeros(32, 0x00);
	const vector<data_t> ones(32, 0xFF);
	for (auto crc : {Crc32c, Crc32cSoftware}) {
		REQUIRE(crc(nullptr, 0) == 0U);
		REQUIRE(crc(const_data_ptr_cast(digits.data()), digits.size()) == 0xE3069283U);
		// RFC 3720, appendix B.4
		REQUIRE(crc(zeros.data(), zeros.size()) == 0x8A9136AAU);
		REQUIRE(crc(ones.data(), ones.size()) == 0x62A8AB43U);
	}
}

TEST_CASE("CRC32C is the same on every CPU, length and alignment (DSK-EXCHANGE-001)", "[duckskein][exchange]") {
	vector<data_t> data;
	for (uint32_t i = 0; i < 4096; i++) {
		data.push_back(static_cast<data_t>((i * 2654435761U) >> 24U));
	}
	for (idx_t offset = 0; offset < 8; offset++) {
		for (idx_t size : {idx_t(1), idx_t(7), idx_t(8), idx_t(9), idx_t(63), idx_t(64), idx_t(65), idx_t(4000)}) {
			const auto expected = ReferenceCrc32c(data.data() + offset, size);
			REQUIRE(Crc32c(data.data() + offset, size) == expected);
			REQUIRE(Crc32cSoftware(data.data() + offset, size) == expected);
		}
	}
}
