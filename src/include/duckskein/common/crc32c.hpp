#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {
namespace duckskein {

// CRC32C (Castagnoli), which finds transport and storage errors. Uses the instruction of the CPU if there is one.
uint32_t Crc32c(const data_t *data, idx_t size);

// The implementation for other CPUs. Returns the same values.
uint32_t Crc32cSoftware(const data_t *data, idx_t size);

} // namespace duckskein
} // namespace duckdb
