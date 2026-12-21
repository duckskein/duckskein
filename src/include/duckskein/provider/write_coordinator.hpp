#pragma once

#include "duckskein/error.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <functional>

namespace duckdb {
class AttachedDatabase;
class ClientContext;
class DatabaseInstance;
class MetaTransaction;

namespace duckskein {

// Tri-state distributed commit outcomes plus native Coordinator-local commit (design doc 11 section 9.6 & doc 12
// section 11.1).
enum class WriteOutcomeState : uint8_t { COMMITTED = 0, NOT_COMMITTED = 1, UNKNOWN = 2, NATIVE_LOCAL_COMMIT = 3 };

const char *WriteOutcomeStateToString(WriteOutcomeState state);

// User-visible write outcome projected by duckskein_last_write_outcome() and duckskein_resolve_write().
// safe_error_message is always redacted and strictly never carries raw provider resolution tokens or signed URLs.
struct WriteOutcomeRecord {
	string write_request_id;
	string target;
	WriteOutcomeState outcome = WriteOutcomeState::UNKNOWN;
	bool terminal = false;
	string safe_error_message;
};

using write_outcome_resolver_t = std::function<WriteOutcomeRecord(const string &write_request_id)>;

// Thread-safe per-DatabaseInstance registry tracking connection write outcomes and Provider outcome resolvers.
class WriteCoordinator : public ObjectCacheEntry {
public:
	WriteCoordinator() = default;

	static string ObjectType() {
		return "duckskein_write_coordinator";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	// Non-evictable while the owning DatabaseInstance is alive.
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

	static shared_ptr<WriteCoordinator> Get(DatabaseInstance &db);
	static shared_ptr<WriteCoordinator> Get(ClientContext &context);

	// Generates a unique opaque write_request_id ("dsk-wr-<seq>-<hex>").
	string GenerateWriteRequestId();

	// Registers a Provider outcome resolver matched by longest target prefix (or "*" wildcard).
	void RegisterResolver(const string &target_prefix, write_outcome_resolver_t resolver);

	// Records the most recent write outcome for a connection (redacting any sensitive tokens from safe_error_message).
	void RecordWriteOutcome(connection_t connection_id, const WriteOutcomeRecord &record);

	// Retrieves the most recent write outcome recorded on the given connection.
	bool GetLastWriteOutcome(connection_t connection_id, WriteOutcomeRecord &out_record) const;

	// Resolves a write_request_id from a local terminal receipt or by invoking the matching registered resolver.
	// Throws DuckSkein INVALID_ARGUMENT if write_request_id is empty or no matching resolver exists.
	WriteOutcomeRecord ResolveWrite(const string &write_request_id) const;

	// Redacts raw provider resolution tokens, auth credentials, and signed URL query strings from diagnostics.
	static string SanitizeErrorMessage(const string &raw_message);

private:
	write_outcome_resolver_t FindMatchingResolverLocked(const string &key) const;

	atomic<uint64_t> next_request_seq {1};
	mutable mutex lock;
	unordered_map<string, write_outcome_resolver_t> resolvers;
	unordered_map<connection_t, WriteOutcomeRecord> last_outcome_by_connection;
	unordered_map<string, WriteOutcomeRecord> records_by_request_id;
};

// ClientContextState hooking Core Seam #13 (PROVIDER_TRISTATE_COMMIT) to record UNKNOWN outcomes cleanly
// without rolling back or invalidating the attached database.
class WriteOutcomeContextState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "duckskein_write_outcome_state";

	explicit WriteOutcomeContextState(shared_ptr<WriteCoordinator> coordinator_p);

	static shared_ptr<WriteOutcomeContextState> AttachToContext(ClientContext &context,
	                                                            shared_ptr<WriteCoordinator> coordinator = nullptr);

	void TransactionOutcomeUnknown(MetaTransaction &transaction, ClientContext &context, AttachedDatabase &db,
	                               const string &write_request_id, const ErrorData &error) override;

private:
	shared_ptr<WriteCoordinator> coordinator;
};

} // namespace duckskein
} // namespace duckdb
