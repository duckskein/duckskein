#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
namespace duckskein {

// What an error means to the user (design doc 12 §11.2). The message starts with "DuckSkein <CLASS>:".
enum class DuckSkeinErrorClass : uint8_t {
	UNSUPPORTED_DUCKDB_BUILD,
	INVALID_ARGUMENT,
	CLUSTER_NOT_FOUND,
	CLUSTER_ALREADY_EXISTS,
	CLUSTER_REQUIRED,
	CLUSTER_AMBIGUOUS,
	WORKER_ALREADY_EXISTS,
	WORKER_NOT_FOUND,
	WORKER_UNAVAILABLE,
	WORKER_LOST,
	NO_AVAILABLE_WORKERS,
	ROLE_ACTIVATION_FAILED,
	EXECUTION_PROFILE_MISMATCH,
	UNSUPPORTED_STATEMENT,
	SNAPSHOT_INVALID,
	EXCHANGE_FAILED,
	RESOURCE_EXHAUSTED
};

// Returns the DuckDB error that fits the class. `sub_code` tells apart the reasons within a class, and may be empty.
ErrorData MakeDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail);
bool IsDuckSkeinError(const ErrorData &error, DuckSkeinErrorClass error_class);
[[noreturn]] void ThrowDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail);

} // namespace duckskein
} // namespace duckdb
