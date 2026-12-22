#pragma once

#include "duckdb/common/string.hpp"

namespace duckdb {
class ExtensionLoader;

namespace duckskein {

// Fails unless the database that loads the extension is the very build that the extension was compiled against. The
// extension calls functions of DuckDB that other builds do not have (design doc 17), and there is no fallback.
void CheckCoreBuild(ExtensionLoader &loader);

// Compares the source ids of the two builds.
void CheckSourceId(const string &compiled, const string &running);

} // namespace duckskein
} // namespace duckdb
