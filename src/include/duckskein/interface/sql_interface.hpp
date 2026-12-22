#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/config.hpp"
#include "duckskein/error.hpp"
#include "duckskein/interface/explain_snapshot.hpp"

#include <deque>
#include <functional>

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class ExtensionLoader;

namespace duckskein {

class WriteCoordinator;

// Row projection for duckskein_queries() (design doc 12 section 8.1).
struct QueryRegistryEntry {
	string query_id;
	string role;
	bool has_connection_id = false;
	uint64_t connection_id = 0;
	string decision;
	string cluster_name;
	string worker_positions;
	string state;
	timestamp_t started_at = timestamp_t::epoch();
	timestamp_t deadline = timestamp_t::epoch();
	uint64_t bytes_exchanged = 0;
	uint64_t tasks_live = 0;
	string primary_error;
	std::function<void()> cancel_callback;
};

// Row projection for duckskein_last_write_outcome() and duckskein_resolve_write() (design doc 12 section 11.1).
struct WriteOutcomeRow {
	string write_request_id;
	string target;
	string outcome;
	bool terminal = true;
	string safe_error_message;
};

using write_resolver_fn_t = std::function<bool(const string &write_request_id, WriteOutcomeRow &out)>;

// Per-ClientContext state tracking the most recent write outcome on the connection.
class DuckSkeinConnectionState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "duckskein_connection_state";

	bool has_last_write_outcome = false;
	uint64_t last_write_seq = 0;
	WriteOutcomeRow last_write_outcome;
};

// Per-DatabaseInstance state stored as a non-evictable ObjectCacheEntry so distinct DuckDB instances are isolated.
class DuckSkeinDatabaseState : public ObjectCacheEntry {
public:
	static constexpr const char *CACHE_KEY = "duckskein_database_state";
	static constexpr idx_t MAX_WRITE_OUTCOMES = 16384ULL;

	explicit DuckSkeinDatabaseState(shared_ptr<WriteCoordinator> write_coordinator_p = nullptr);

	static string ObjectType() {
		return "duckskein_database_state";
	}

	string GetObjectType() override {
		return ObjectType();
	}

	optional_idx GetEstimatedCacheMemory() const override {
		// Invalid index keeps this instance state non-evictable for the DatabaseInstance lifetime.
		return optional_idx();
	}

	LocalClusterManager &GetClusterManager() {
		return cluster_manager;
	}
	const LocalClusterManager &GetClusterManager() const {
		return cluster_manager;
	}

	// Returns true once on the first registration call for this DatabaseInstance.
	bool MarkInterfaceRegistered() {
		return !interface_registered.exchange(true);
	}

	// Active query tracking for duckskein_queries() and duckskein_cancel_query().
	void RegisterQuery(QueryRegistryEntry entry);
	void UpdateQuery(const string &query_id, uint64_t bytes_exchanged, uint64_t tasks_live, const string &state,
	                 const string &primary_error = "");
	void UnregisterQuery(const string &query_id);
	vector<QueryRegistryEntry> ListQueries() const;
	bool CancelQuery(const string &query_id);

	// Write outcome tracking and pluggable Provider resolution hook.
	void RecordWriteOutcome(ClientContext &context, WriteOutcomeRow record);
	bool GetLastWriteOutcome(ClientContext &context, WriteOutcomeRow &out) const;
	void RefreshConnectionLastWriteOutcome(ClientContext &context, const WriteOutcomeRow &resolved);
	void SetWriteResolver(write_resolver_fn_t resolver);
	WriteOutcomeRow ResolveWrite(const string &write_request_id);

	// Pluggable EXPLAIN snapshot enrichment hook wired by coordinator/optimizer subsystems.
	void SetExplainSnapshotHook(explain_snapshot_enrich_fn_t hook);
	void InvokeExplainSnapshotHook(ClientContext &context, const PhysicalPlanFinalizedInfo &info,
	                               DuckSkeinExplainSnapshot &snap) const;

private:
	void StoreWriteOutcomeLocked(const WriteOutcomeRow &record);
	void MirrorToWriteCoordinatorAndConnection(ClientContext &context, WriteOutcomeRow record);
	WriteOutcomeRow CommitResolvedOutcome(const string &write_request_id, const WriteOutcomeRow &resolved);

	LocalClusterManager cluster_manager;
	atomic<bool> interface_registered {false};

	mutable mutex queries_lock;
	unordered_map<string, QueryRegistryEntry> active_queries;

	mutable mutex writes_lock;
	shared_ptr<WriteCoordinator> write_coordinator;
	unordered_map<string, WriteOutcomeRow> write_outcomes;
	std::deque<string> write_outcome_order;
	write_resolver_fn_t write_resolver;

	mutable mutex explain_hook_lock;
	explain_snapshot_enrich_fn_t explain_snapshot_hook;
};

// Returns (creating on demand) the isolated DuckSkeinDatabaseState owned by `db`.
shared_ptr<DuckSkeinDatabaseState> GetDatabaseState(DatabaseInstance &db);

// Reads the 17 connection-scoped and 6 instance-scoped public DuckSkein settings for a context or database.
FrozenQuerySettings ReadFrozenQuerySettings(const ClientContext &context);
GlobalWorkerSettings ReadGlobalWorkerSettings(const DatabaseInstance &db);
GlobalWorkerSettings ReadGlobalWorkerSettings(const ClientContext &context);

// Registers all 23 settings, 7 CALL procedures, 6 table functions, and 2 EXPLAIN formats (design doc 12).
void RegisterDuckSkeinInterface(ExtensionLoader &loader);

} // namespace duckskein
} // namespace duckdb
