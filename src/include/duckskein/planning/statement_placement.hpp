#pragma once

namespace duckdb {
class ExtensionLoader;

namespace duckskein {

// Makes DuckDB plan statements that read files for the Workers of a cluster.
void RegisterStatementPlacement(ExtensionLoader &loader);

} // namespace duckskein
} // namespace duckdb
