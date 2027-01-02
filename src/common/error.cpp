#include "duckskein/common/error.hpp"

#include "duckdb/common/string_util.hpp"

namespace duckdb {
namespace duckskein {

namespace {

const char *ErrorClassToString(DuckSkeinErrorClass error_class) {
	switch (error_class) {
	case DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD:
		return "UNSUPPORTED_DUCKDB_BUILD";
	case DuckSkeinErrorClass::INVALID_ARGUMENT:
		return "INVALID_ARGUMENT";
	case DuckSkeinErrorClass::CLUSTER_NOT_FOUND:
		return "CLUSTER_NOT_FOUND";
	case DuckSkeinErrorClass::CLUSTER_ALREADY_EXISTS:
		return "CLUSTER_ALREADY_EXISTS";
	case DuckSkeinErrorClass::CLUSTER_REQUIRED:
		return "CLUSTER_REQUIRED";
	case DuckSkeinErrorClass::CLUSTER_AMBIGUOUS:
		return "CLUSTER_AMBIGUOUS";
	case DuckSkeinErrorClass::WORKER_ALREADY_EXISTS:
		return "WORKER_ALREADY_EXISTS";
	case DuckSkeinErrorClass::WORKER_NOT_FOUND:
		return "WORKER_NOT_FOUND";
	case DuckSkeinErrorClass::WORKER_UNAVAILABLE:
		return "WORKER_UNAVAILABLE";
	case DuckSkeinErrorClass::WORKER_LOST:
		return "WORKER_LOST";
	case DuckSkeinErrorClass::NO_AVAILABLE_WORKERS:
		return "NO_AVAILABLE_WORKERS";
	case DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED:
		return "ROLE_ACTIVATION_FAILED";
	case DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH:
		return "EXECUTION_PROFILE_MISMATCH";
	case DuckSkeinErrorClass::UNSUPPORTED_STATEMENT:
		return "UNSUPPORTED_STATEMENT";
	case DuckSkeinErrorClass::SNAPSHOT_INVALID:
		return "SNAPSHOT_INVALID";
	case DuckSkeinErrorClass::EXCHANGE_FAILED:
		return "EXCHANGE_FAILED";
	case DuckSkeinErrorClass::RESOURCE_EXHAUSTED:
		return "RESOURCE_EXHAUSTED";
	}
	throw InternalException("unknown error class");
}

ExceptionType GetExceptionType(DuckSkeinErrorClass error_class) {
	switch (error_class) {
	case DuckSkeinErrorClass::WORKER_UNAVAILABLE:
	case DuckSkeinErrorClass::WORKER_LOST:
	case DuckSkeinErrorClass::EXCHANGE_FAILED:
	case DuckSkeinErrorClass::RESOURCE_EXHAUSTED:
		return ExceptionType::IO;
	case DuckSkeinErrorClass::SNAPSHOT_INVALID:
		return ExceptionType::TRANSACTION;
	default:
		return ExceptionType::INVALID_INPUT;
	}
}

} // namespace

ErrorData MakeDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail) {
	return ErrorData(GetExceptionType(error_class),
	                 StringUtil::Format("DuckSkein %s: %s%s", ErrorClassToString(error_class),
	                                    sub_code.empty() ? "" : "[" + sub_code + "] ", detail));
}

bool IsDuckSkeinError(const ErrorData &error, DuckSkeinErrorClass error_class) {
	return error.Type() == GetExceptionType(error_class) &&
	       StringUtil::StartsWith(error.RawMessage(),
	                              StringUtil::Format("DuckSkein %s:", ErrorClassToString(error_class)));
}

void ThrowDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail) {
	MakeDuckSkeinError(error_class, sub_code, detail).Throw();
}

} // namespace duckskein
} // namespace duckdb
