#include "duckskein/config.hpp"
#include "duckskein/error.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "mbedtls_wrapper.hpp"

#include <cstring>

namespace duckdb {
namespace duckskein {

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
	case DuckSkeinErrorClass::WORKER_ALREADY_EXISTS:
		return "WORKER_ALREADY_EXISTS";
	case DuckSkeinErrorClass::WORKER_NOT_FOUND:
		return "WORKER_NOT_FOUND";
	case DuckSkeinErrorClass::LOCAL_WORKER_REQUIRED:
		return "LOCAL_WORKER_REQUIRED";
	case DuckSkeinErrorClass::WORKER_UNAVAILABLE:
		return "WORKER_UNAVAILABLE";
	case DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED:
		return "ROLE_ACTIVATION_FAILED";
	case DuckSkeinErrorClass::CLUSTER_REQUIRED:
		return "CLUSTER_REQUIRED";
	case DuckSkeinErrorClass::CLUSTER_AMBIGUOUS:
		return "CLUSTER_AMBIGUOUS";
	case DuckSkeinErrorClass::NO_AVAILABLE_WORKERS:
		return "NO_AVAILABLE_WORKERS";
	case DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH:
		return "EXECUTION_PROFILE_MISMATCH";
	case DuckSkeinErrorClass::UNSUPPORTED_STATEMENT:
		return "UNSUPPORTED_STATEMENT";
	case DuckSkeinErrorClass::PLAN_START_PAYLOAD_TOO_LARGE:
		return "PLAN_START_PAYLOAD_TOO_LARGE";
	case DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED:
		return "STRICT_DESERIALIZATION_REJECTED";
	case DuckSkeinErrorClass::FUNCTION_FINGERPRINT_MISMATCH:
		return "FUNCTION_FINGERPRINT_MISMATCH";
	case DuckSkeinErrorClass::PHYSICAL_PLAN_MISMATCH:
		return "PHYSICAL_PLAN_MISMATCH";
	case DuckSkeinErrorClass::PIPELINE_GRAPH_DIGEST_MISMATCH:
		return "PIPELINE_GRAPH_DIGEST_MISMATCH";
	case DuckSkeinErrorClass::WORKER_QUERY_LIMIT:
		return "WORKER_QUERY_LIMIT";
	case DuckSkeinErrorClass::CAPTURE_LIMIT_EXCEEDED:
		return "CAPTURE_LIMIT_EXCEEDED";
	case DuckSkeinErrorClass::WORKER_LOST:
		return "WORKER_LOST";
	case DuckSkeinErrorClass::EXCHANGE_FAILED:
		return "EXCHANGE_FAILED";
	case DuckSkeinErrorClass::SNAPSHOT_INVALID:
		return "SNAPSHOT_INVALID";
	case DuckSkeinErrorClass::OWNER_UNREACHABLE:
		return "OWNER_UNREACHABLE";
	case DuckSkeinErrorClass::QUERY_CANCELLED:
		return "QUERY_CANCELLED";
	case DuckSkeinErrorClass::QUERY_TIMEOUT:
		return "QUERY_TIMEOUT";
	case DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN:
		return "COMMIT_STATE_UNKNOWN";
	case DuckSkeinErrorClass::COMMITTED_RESULT_DELIVERY_FAILED:
		return "COMMITTED_RESULT_DELIVERY_FAILED";
	case DuckSkeinErrorClass::OPEN_TRANSACTION_RESULT_DELIVERY_FAILED:
		return "OPEN_TRANSACTION_RESULT_DELIVERY_FAILED";
	}
	return "INVALID_ARGUMENT";
}

string FormatDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail) {
	string result = string("DuckSkein ") + ErrorClassToString(error_class) + ":";
	if (!sub_code.empty()) {
		result += " [" + sub_code + "]";
	}
	if (!detail.empty()) {
		result += " " + detail;
	}
	return result;
}

[[noreturn]] void ThrowDuckSkeinError(DuckSkeinErrorClass error_class, const string &sub_code, const string &detail) {
	const auto message = FormatDuckSkeinError(error_class, sub_code, detail);
	switch (error_class) {
	case DuckSkeinErrorClass::QUERY_CANCELLED:
		throw InterruptException(message);
	case DuckSkeinErrorClass::WORKER_UNAVAILABLE:
	case DuckSkeinErrorClass::WORKER_LOST:
	case DuckSkeinErrorClass::EXCHANGE_FAILED:
	case DuckSkeinErrorClass::OWNER_UNREACHABLE:
		throw IOException("%s", message);
	case DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN:
	case DuckSkeinErrorClass::SNAPSHOT_INVALID:
		throw TransactionException("%s", message);
	case DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED:
		throw SerializationException("%s", message);
	default:
		throw InvalidInputException("%s", message);
	}
}

string ComputeSha256Hex(const string &domain, const void *data, idx_t len) {
	duckdb_mbedtls::MbedTlsWrapper::SHA256State sha;
	const uint64_t domain_len = static_cast<uint64_t>(domain.size());
	sha.AddBytes(const_data_ptr_cast(&domain_len), sizeof(domain_len));
	if (!domain.empty()) {
		sha.AddBytes(const_data_ptr_cast(domain.data()), domain.size());
	}
	const uint64_t payload_len = static_cast<uint64_t>(len);
	sha.AddBytes(const_data_ptr_cast(&payload_len), sizeof(payload_len));
	if (len > 0 && data != nullptr) {
		sha.AddBytes(const_data_ptr_cast(data), len);
	}
	char hex_out[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT];
	sha.FinishHex(hex_out);
	return StringUtil::Lower(string(hex_out, duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT));
}

string ComputeSha256Hex(const string &domain, const string &payload) {
	return ComputeSha256Hex(domain, payload.data(), payload.size());
}

const char *ExecutionModeToString(ExecutionMode mode) {
	switch (mode) {
	case ExecutionMode::OFF:
		return "off";
	case ExecutionMode::AUTO:
		return "auto";
	case ExecutionMode::FORCE:
		return "force";
	}
	return "auto";
}

ExecutionMode ParseExecutionMode(const string &value) {
	const auto lower = StringUtil::Lower(value);
	if (lower == "off") {
		return ExecutionMode::OFF;
	}
	if (lower == "auto") {
		return ExecutionMode::AUTO;
	}
	if (lower == "force") {
		return ExecutionMode::FORCE;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
	                    "duckskein_execution must be one of 'off', 'auto', or 'force'; got '" + value + "'");
}

const char *ExchangeTransportModeToString(ExchangeTransportMode mode) {
	switch (mode) {
	case ExchangeTransportMode::DIRECT:
		return "direct";
	case ExchangeTransportMode::OBJECT_STORE:
		return "object_store";
	case ExchangeTransportMode::AUTO:
		return "auto";
	}
	return "direct";
}

ExchangeTransportMode ParseExchangeTransportMode(const string &value) {
	const auto lower = StringUtil::Lower(value);
	if (lower == "direct") {
		return ExchangeTransportMode::DIRECT;
	}
	if (lower == "object_store") {
		return ExchangeTransportMode::OBJECT_STORE;
	}
	if (lower == "auto") {
		return ExchangeTransportMode::AUTO;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
	                    "duckskein_exchange_mode must be one of 'direct', 'object_store', or 'auto'; got '" + value +
	                        "'");
}

const char *RecursiveCTEModeToString(RecursiveCTEMode mode) {
	switch (mode) {
	case RecursiveCTEMode::AUTO:
		return "auto";
	case RecursiveCTEMode::SINGLE_OWNER:
		return "single_owner";
	case RecursiveCTEMode::ROUNDS:
		return "rounds";
	}
	return "auto";
}

RecursiveCTEMode ParseRecursiveCTEMode(const string &value) {
	const auto lower = StringUtil::Lower(value);
	if (lower == "auto") {
		return RecursiveCTEMode::AUTO;
	}
	if (lower == "single_owner") {
		return RecursiveCTEMode::SINGLE_OWNER;
	}
	if (lower == "rounds") {
		return RecursiveCTEMode::ROUNDS;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_VALUE",
	                    "duckskein_recursive_cte_mode must be one of 'auto', 'single_owner', or 'rounds'; got '" +
	                        value + "'");
}

void FrozenQuerySettings::Validate() const {
	if (max_query_duration_ms == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_max_query_duration must be strictly positive (> 0 ms)");
	}
	if (owner_loss_timeout_ms < MIN_OWNER_LOSS_TIMEOUT_MS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_owner_loss_timeout must be at least 3000 ms");
	}
	if (recursive_assumed_rounds < MIN_RECURSIVE_ASSUMED_ROUNDS ||
	    recursive_assumed_rounds > MAX_RECURSIVE_ASSUMED_ROUNDS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_recursive_assumed_rounds must be in [1, 10000]");
	}
	if (exchange_credit_bytes < MIN_EXCHANGE_CREDIT_BYTES || exchange_credit_bytes > MAX_EXCHANGE_CREDIT_BYTES) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SETTING_RANGE",
		                    "duckskein_exchange_credit_bytes must be in [1 MiB, 1 GiB]");
	}
	if (exchange_mode == ExchangeTransportMode::OBJECT_STORE && exchange_spool_uri.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
		                    "duckskein_exchange_spool_uri must be set when duckskein_exchange_mode = 'object_store'");
	}
	if (race_max_rows < race_min_rows) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RACE_BOUNDS",
		                    "duckskein_race_max_rows must be >= duckskein_race_min_rows");
	}
}

string FrozenQuerySettings::ToCanonicalString() const {
	return StringUtil::Format(
	    "exec=%s;cluster=%s;dur=%llu;olt=%llu;srows=%llu;sbudget=%llu;ppw=%llu;rcte=%s;rrounds=%llu;"
	    "credit=%llu;xmode=%s;xuri=%s;rdelay=%llu;rmin=%llu;rmax=%llu;retries=%llu;bgndv=%d",
	    ExecutionModeToString(execution), cluster, max_query_duration_ms, owner_loss_timeout_ms, planning_sample_rows,
	    planning_sample_budget_ms, partitions_per_worker, RecursiveCTEModeToString(recursive_cte_mode),
	    recursive_assumed_rounds, exchange_credit_bytes, ExchangeTransportModeToString(exchange_mode),
	    exchange_spool_uri, race_delay_ms, race_min_rows, race_max_rows, query_retries, background_ndv_sketch ? 1 : 0);
}

} // namespace duckskein
} // namespace duckdb
