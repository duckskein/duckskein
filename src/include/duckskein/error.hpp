#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
namespace duckskein {

// Fixed user-facing error classes defined by design doc 12 section 11.2.
enum class DuckSkeinErrorClass : uint8_t {
	UNSUPPORTED_DUCKDB_BUILD = 0,
	INVALID_ARGUMENT,
	CLUSTER_NOT_FOUND,
	CLUSTER_ALREADY_EXISTS,
	WORKER_ALREADY_EXISTS,
	WORKER_NOT_FOUND,
	LOCAL_WORKER_REQUIRED,
	WORKER_UNAVAILABLE,
	ROLE_ACTIVATION_FAILED,
	CLUSTER_REQUIRED,
	CLUSTER_AMBIGUOUS,
	NO_AVAILABLE_WORKERS,
	EXECUTION_PROFILE_MISMATCH,
	UNSUPPORTED_STATEMENT,
	PLAN_START_PAYLOAD_TOO_LARGE,
	STRICT_DESERIALIZATION_REJECTED,
	FUNCTION_FINGERPRINT_MISMATCH,
	PHYSICAL_PLAN_MISMATCH,
	PIPELINE_GRAPH_DIGEST_MISMATCH,
	WORKER_QUERY_LIMIT,
	CAPTURE_LIMIT_EXCEEDED,
	WORKER_LOST,
	EXCHANGE_FAILED,
	SNAPSHOT_INVALID,
	OWNER_UNREACHABLE,
	QUERY_CANCELLED,
	QUERY_TIMEOUT,
	COMMIT_STATE_UNKNOWN,
	COMMITTED_RESULT_DELIVERY_FAILED,
	OPEN_TRANSACTION_RESULT_DELIVERY_FAILED
};

const char *ErrorClassToString(DuckSkeinErrorClass error_class);

// Formats a diagnostic strictly prefixed with "DuckSkein <CLASS>:" per design doc 12 section 11.2.
string FormatDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail);

// Throws the appropriate typed DuckDB exception carrying a formatted DuckSkein diagnostic message.
[[noreturn]] void ThrowDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail);

// Computes a domain-separated 64-character lowercase hex SHA-256 digest over the supplied bytes.
string ComputeSha256Hex(const string &domain, const void *data, idx_t len);
string ComputeSha256Hex(const string &domain, const string &payload);

} // namespace duckskein
} // namespace duckdb
