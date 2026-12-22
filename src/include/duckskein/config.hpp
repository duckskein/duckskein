#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
namespace duckskein {

enum class ExecutionMode : uint8_t { OFF = 0, AUTO = 1, FORCE = 2 };

enum class ExchangeTransportMode : uint8_t { DIRECT = 0, OBJECT_STORE = 1, AUTO = 2 };

enum class RecursiveCTEMode : uint8_t { AUTO = 0, SINGLE_OWNER = 1, ROUNDS = 2 };

// Connection-scoped settings frozen at QueryBegin (17 of the 23 public settings in design doc 12 section 9.2).
struct FrozenQuerySettings {
	ExecutionMode execution = ExecutionMode::AUTO;
	string cluster;
	uint64_t max_query_duration_ms = 3600000ULL;
	uint64_t owner_loss_timeout_ms = 10000ULL;
	uint64_t planning_sample_rows = 65536ULL;
	uint64_t planning_sample_budget_ms = 200ULL;
	// 0 means inherit native DuckDB threads count at QueryBegin.
	uint64_t partitions_per_worker = 0ULL;
	RecursiveCTEMode recursive_cte_mode = RecursiveCTEMode::AUTO;
	uint64_t recursive_assumed_rounds = 8ULL;
	uint64_t exchange_credit_bytes = 64ULL * 1024ULL * 1024ULL;
	ExchangeTransportMode exchange_mode = ExchangeTransportMode::DIRECT;
	string exchange_spool_uri;
	uint64_t race_delay_ms = 1000ULL;
	uint64_t race_min_rows = 100000ULL;
	uint64_t race_max_rows = 50000000ULL;
	uint64_t query_retries = 1ULL;
	bool background_ndv_sketch = true;

	// Validates cross-setting invariants (ranges, race_max >= race_min, object_store spool URI).
	void Validate() const;
	// Canonical string representation for environment digest calculation.
	string ToCanonicalString() const;
};

// DatabaseInstance-scoped settings read once at Worker start (6 of the 23 public settings in design doc 12
// section 9.2).
struct GlobalWorkerSettings {
	// 0 means inherit native DuckDB threads count at Worker start.
	uint64_t worker_max_active_queries = 0ULL;
	string spool_directory;
	string tls_cert_path;
	string tls_key_path;
	string tls_ca_path;
	bool insecure_plaintext = false;

	bool HasCompleteTlsConfig() const {
		return !tls_cert_path.empty() && !tls_key_path.empty() && !tls_ca_path.empty();
	}
	bool HasPartialTlsConfig() const {
		const bool any = !tls_cert_path.empty() || !tls_key_path.empty() || !tls_ca_path.empty();
		return any && !HasCompleteTlsConfig();
	}
};

// Legal bounds defined in design doc 12 section 9.2.
static constexpr uint64_t MIN_OWNER_LOSS_TIMEOUT_MS = 3000ULL;
// Upper bound (~31.7 years) preventing signed overflow in chrono/deadline arithmetic.
static constexpr uint64_t MAX_SAFE_DURATION_MS = 1000000000000ULL;
static constexpr uint64_t MIN_RECURSIVE_ASSUMED_ROUNDS = 1ULL;
static constexpr uint64_t MAX_RECURSIVE_ASSUMED_ROUNDS = 10000ULL;
static constexpr uint64_t MIN_EXCHANGE_CREDIT_BYTES = 1ULL * 1024ULL * 1024ULL;
static constexpr uint64_t MAX_EXCHANGE_CREDIT_BYTES = 1024ULL * 1024ULL * 1024ULL;

const char *ExecutionModeToString(ExecutionMode mode);
ExecutionMode ParseExecutionMode(const string &value);

const char *ExchangeTransportModeToString(ExchangeTransportMode mode);
ExchangeTransportMode ParseExchangeTransportMode(const string &value);

const char *RecursiveCTEModeToString(RecursiveCTEMode mode);
RecursiveCTEMode ParseRecursiveCTEMode(const string &value);

} // namespace duckskein
} // namespace duckdb
