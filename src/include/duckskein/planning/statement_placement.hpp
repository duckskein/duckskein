#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckskein/common/settings.hpp"

namespace duckdb {
class ClientContext;
class ExtensionLoader;

namespace duckskein {

struct Exchange;

// Per-session record of how DuckSkein placed the most recent statement.
struct PlacementRecord {
	// "distributed" or "local"
	string execution_mode;
	// Empty when distributed; otherwise explains why the statement ran locally.
	string reason;
	string cluster_name;
	idx_t workers_used = 0;
	idx_t stages = 0;
	idx_t direct_exchanges = 0;
	idx_t spooled_exchanges = 0;
};

// Records how DuckSkein placed the most recent statement on this ClientContext.
void RecordLastPlacement(ClientContext &context, PlacementRecord record);

// Returns true and fills `out` if this ClientContext has placed at least one statement.
bool TryGetLastPlacement(ClientContext &context, PlacementRecord &out);

// Decides whether an exchange spools via shared storage under `mode` and `spool_uri`.
// Sets `auto_selected` to true when ExchangeMode::AUTO promoted the exchange to spooling.
bool ShouldSpoolExchange(const Exchange &exchange, idx_t estimated_bytes, ExchangeMode mode, const string &spool_uri,
                         idx_t coordinator, bool &auto_selected);

// Makes DuckDB plan statements that read files for the Workers of a cluster.
void RegisterStatementPlacement(ExtensionLoader &loader);

} // namespace duckskein
} // namespace duckdb
