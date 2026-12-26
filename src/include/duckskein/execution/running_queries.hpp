#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <mutex>

namespace duckdb {
class ClientContext;
class DatabaseInstance;

namespace duckskein {

struct RunningQuery {
	string id;
	idx_t connection_id = 0;
	string cluster;
	timestamp_t started_at;
	string sql;
	weak_ptr<ClientContext> context;
};

// The distributed queries of all connections to a database instance, for which this process is the Coordinator.
class RunningQueries : public ObjectCacheEntry {
public:
	static shared_ptr<RunningQueries> Get(DatabaseInstance &db);

	void Add(ClientContext &context, const string &id, const string &cluster);
	void Remove(const string &id);
	vector<RunningQuery> List() const;
	// Interrupts the statement. Returns false if there is no such query.
	bool Cancel(const string &id);

	static string ObjectType() {
		return "duckskein_running_queries";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// never evicted
		return optional_idx();
	}

private:
	mutable std::mutex lock;
	unordered_map<string, RunningQuery> queries;
};

} // namespace duckskein
} // namespace duckdb
