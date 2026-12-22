#include "duckskein/common/crc32c.hpp"

#include "duckdb/common/array.hpp"
#include "duckdb/common/types.hpp"

#if defined(__x86_64__)
#include <nmmintrin.h>
#elif defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t WORD_SIZE = sizeof(uint64_t);
constexpr uint32_t REVERSED_POLYNOMIAL = 0x82F63B78U;

using crc_tables_t = array<array<uint32_t, 256>, WORD_SIZE>;

// tables[n][b] is the CRC of the byte b followed by n zero bytes.
crc_tables_t BuildTables() {
	crc_tables_t tables;
	for (uint32_t byte = 0; byte < 256; byte++) {
		uint32_t crc = byte;
		for (idx_t bit = 0; bit < 8; bit++) {
			crc = (crc >> 1U) ^ ((crc & 1U) ? REVERSED_POLYNOMIAL : 0U);
		}
		tables[0][byte] = crc;
	}
	for (idx_t n = 1; n < WORD_SIZE; n++) {
		for (idx_t byte = 0; byte < 256; byte++) {
			const uint32_t previous = tables[n - 1][byte];
			tables[n][byte] = (previous >> 8U) ^ tables[0][previous & 0xFFU];
		}
	}
	return tables;
}

#if defined(__x86_64__)
__attribute__((target("sse4.2"))) uint32_t Crc32cHardware(const data_t *data, idx_t size) {
	uint64_t crc = 0xFFFFFFFFU;
	for (; size >= WORD_SIZE; data += WORD_SIZE, size -= WORD_SIZE) {
		crc = _mm_crc32_u64(crc, Load<uint64_t>(data));
	}
	auto tail = static_cast<uint32_t>(crc);
	for (; size > 0; data++, size--) {
		tail = _mm_crc32_u8(tail, *data);
	}
	return ~tail;
}
#elif defined(__ARM_FEATURE_CRC32)
uint32_t Crc32cHardware(const data_t *data, idx_t size) {
	uint32_t crc = 0xFFFFFFFFU;
	for (; size >= WORD_SIZE; data += WORD_SIZE, size -= WORD_SIZE) {
		crc = __crc32cd(crc, Load<uint64_t>(data));
	}
	for (; size > 0; data++, size--) {
		crc = __crc32cb(crc, *data);
	}
	return ~crc;
}
#endif

} // namespace

uint32_t Crc32cSoftware(const data_t *data, idx_t size) {
	static const auto tables = BuildTables();
	uint32_t crc = 0xFFFFFFFFU;
	for (; size >= WORD_SIZE; data += WORD_SIZE, size -= WORD_SIZE) {
		const uint64_t word = Load<uint64_t>(data) ^ crc;
		crc = 0;
		for (idx_t i = 0; i < WORD_SIZE; i++) {
			crc ^= tables[WORD_SIZE - 1 - i][(word >> (8 * i)) & 0xFFU];
		}
	}
	for (; size > 0; data++, size--) {
		crc = (crc >> 8U) ^ tables[0][(crc ^ *data) & 0xFFU];
	}
	return ~crc;
}

uint32_t Crc32c(const data_t *data, idx_t size) {
#if defined(__x86_64__)
	static const bool has_instruction = __builtin_cpu_supports("sse4.2");
	return has_instruction ? Crc32cHardware(data, size) : Crc32cSoftware(data, size);
#elif defined(__ARM_FEATURE_CRC32)
	return Crc32cHardware(data, size);
#else
	return Crc32cSoftware(data, size);
#endif
}

} // namespace duckskein
} // namespace duckdb
