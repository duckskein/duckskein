#include "duckskein/execution/running_queries.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {
namespace duckskein {

shared_ptr<RunningQueries> RunningQueries::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<RunningQueries>(ObjectType());
}

void RunningQueries::Add(ClientContext &context, const string &id, const string &cluster) {
	RunningQuery query;
	query.id = id;
	query.connection_id = context.GetConnectionId();
	query.cluster = cluster;
	query.started_at = Timestamp::GetCurrentTimestamp();
	query.sql = context.GetCurrentQuery();
	query.context = context.shared_from_this();
	std::lock_guard<std::mutex> guard(lock);
	queries.emplace(id, std::move(query));
}

void RunningQueries::Remove(const string &id) {
	std::lock_guard<std::mutex> guard(lock);
	queries.erase(id);
}

vector<RunningQuery> RunningQueries::List() const {
	std::lock_guard<std::mutex> guard(lock);
	vector<RunningQuery> result;
	for (const auto &entry : queries) {
		result.push_back(entry.second);
	}
	return result;
}

bool RunningQueries::Cancel(const string &id) {
	// Released after the lock. If this is the last reference, the end of the query calls Remove().
	shared_ptr<ClientContext> context;
	// A query is removed before its statement ends, so with the lock this cannot hit the next statement.
	std::lock_guard<std::mutex> guard(lock);
	const auto query = queries.find(id);
	if (query == queries.end()) {
		return false;
	}
	context = query->second.context.lock();
	if (!context) {
		return false;
	}
	context->Interrupt();
	return true;
}

} // namespace duckskein
} // namespace duckdb
