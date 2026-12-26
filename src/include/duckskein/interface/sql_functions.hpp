#pragma once

namespace duckdb {
class ExtensionLoader;

namespace duckskein {

// Registers the functions that manage clusters, Workers and queries (design doc 12).
void RegisterSqlFunctions(ExtensionLoader &loader);

} // namespace duckskein
} // namespace duckdb
