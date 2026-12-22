#include "catch.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/enums/pipeline_dependency_mode.hpp"
#include "duckdb/common/enums/set_scope.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/scalar/operator_functions.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/pipeline_graph_view.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckskein/common/wire_utils.hpp"
#include "duckskein/config.hpp"
#include "duckskein/core_seam_manifest.hpp"
#include "duckskein/error.hpp"
#include "duckskein/interface/explain_snapshot.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "duckskein/plan_ir/plan_envelope.hpp"
#include "duckskein/statistics/statistics_catalog.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_set>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

struct PlannedPhysicalQuery {
	unique_ptr<PhysicalPlan> plan;
	PhysicalPlanStartMetadata metadata;
};

PlannedPhysicalQuery
BuildPhysicalPlanForSQL(ClientContext &context, const string &sql,
                        PhysicalPlanCollectorMode collector_mode = PhysicalPlanCollectorMode::DEFAULT_UNORDERED) {
	PlannedPhysicalQuery result;
	Parser parser(context);
	parser.ParseQuery(sql);
	REQUIRE(parser.statements.size() == 1);

	Planner planner(context);
	planner.CreatePlan(std::move(parser.statements[0]));
	result.metadata.query_label = "duckskein_test_query";
	result.metadata.statement_type = StatementType::SELECT_STATEMENT;
	result.metadata.properties = planner.properties;
	result.metadata.names = IdentifiersToStrings(planner.names);
	result.metadata.collector_mode = collector_mode;

	Optimizer optimizer(*planner.binder, context);
	auto logical = optimizer.Optimize(std::move(planner.plan));
	result.plan = PhysicalPlanGenerator(context).Plan(std::move(logical));
	result.metadata.types = result.plan->Root().GetTypes();
	REQUIRE(result.metadata.names.size() == result.metadata.types.size());
	return result;
}

vector<string> CollectResultRows(QueryResult &result, bool sort_rows) {
	vector<string> rows;
	while (true) {
		auto chunk = result.FetchRaw();
		if (!chunk || chunk->size() == 0) {
			break;
		}
		for (idx_t row_idx = 0; row_idx < chunk->size(); row_idx++) {
			string row;
			for (idx_t col_idx = 0; col_idx < chunk->ColumnCount(); col_idx++) {
				row += chunk->GetValue(col_idx, row_idx).ToString() + "|";
			}
			rows.push_back(std::move(row));
		}
	}
	if (sort_rows) {
		std::sort(rows.begin(), rows.end());
	}
	return rows;
}

// Verifies Worker pipeline graph digest matches the sealed envelope at OnPipelinesBuilt.
class WorkerPipelineDigestVerifier final : public ClientContextState {
public:
	explicit WorkerPipelineDigestVerifier(string expected_digest_p) : expected_digest(std::move(expected_digest_p)) {
	}

	PipelineBuildCheckpointAction OnPipelinesBuilt(ClientContext &context, const PipelineGraphView &view) override {
		(void)context;
		pipelines_built_calls++;
		observed_digest = view.ComputeDigest();
		if (observed_digest != expected_digest) {
			return PipelineBuildCheckpointAction::STOP;
		}
		return PipelineBuildCheckpointAction::CONTINUE;
	}

	void OnScheduleCommitted(ClientContext &context) override {
		(void)context;
		schedule_committed_calls++;
	}

	string expected_digest;
	string observed_digest;
	atomic<idx_t> pipelines_built_calls {0};
	atomic<idx_t> schedule_committed_calls {0};
};

bool IsLowercaseHex64(const string &digest) {
	if (digest.size() != 64) {
		return false;
	}
	for (const char ch : digest) {
		const bool is_digit = ch >= '0' && ch <= '9';
		const bool is_lower_hex = ch >= 'a' && ch <= 'f';
		if (!is_digit && !is_lower_hex) {
			return false;
		}
	}
	return true;
}

template <class EXCEPTION_T, class FN>
string ExpectThrowsWithSubstrings(FN &&fn, const vector<string> &required_substrings) {
	try {
		fn();
	} catch (const EXCEPTION_T &ex) {
		const string msg = ex.what();
		for (const auto &needle : required_substrings) {
			INFO("Actual exception message: " << msg);
			INFO("Expected substring: " << needle);
			REQUIRE(StringUtil::Contains(msg, needle));
		}
		return msg;
	}
	FAIL("Expected exception was not thrown");
	return string();
}

void AppendLE32(vector<data_t> &buf, uint32_t value) {
	for (idx_t shift = 0; shift < 32; shift += 8) {
		buf.push_back(static_cast<data_t>((value >> shift) & 0xFFU));
	}
}

void AppendLE64(vector<data_t> &buf, uint64_t value) {
	for (idx_t shift = 0; shift < 64; shift += 8) {
		buf.push_back(static_cast<data_t>((value >> shift) & 0xFFULL));
	}
}

void AppendStringField(vector<data_t> &buf, const string &value) {
	AppendLE64(buf, static_cast<uint64_t>(value.size()));
	for (const char ch : value) {
		buf.push_back(static_cast<data_t>(ch));
	}
}

void PopulateSampleTables(Connection &con) {
	REQUIRE(
	    !con.Query("CREATE TABLE orders (order_id INT, customer_id INT, region VARCHAR, amount DOUBLE)")->HasError());
	REQUIRE(!con.Query("CREATE TABLE customers (id INT, segment VARCHAR)")->HasError());
	REQUIRE(!con.Query("INSERT INTO customers VALUES (1, 'ent'), (2, 'smb'), (3, 'mid'), (4, 'ent')")->HasError());
	REQUIRE(!con.Query("INSERT INTO orders VALUES "
	                   "(10, 1, 'us', 100.0), (11, 1, 'us', 150.5), (12, 2, 'eu', 200.0), "
	                   "(13, 3, 'ap', 50.0), (14, 1, 'us', 75.0), (15, 4, 'eu', 300.0)")
	             ->HasError());
}

PlanEnvelope SealTestEnvelope(Connection &con, const string &sql, const string &query_id,
                              const string &worker_session_id,
                              PhysicalPlanCollectorMode collector_mode = PhysicalPlanCollectorMode::DEFAULT_UNORDERED,
                              uint64_t max_payload_bytes = DEFAULT_MAX_START_PAYLOAD_BYTES) {
	PlanEnvelope sealed;
	FrozenQuerySettings settings;
	con.context->RunFunctionInTransaction([&]() {
		auto planned = BuildPhysicalPlanForSQL(*con.context, sql, collector_mode);
		sealed =
		    PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, query_id, worker_session_id, 0, planned.plan->Root(),
		                                            planned.metadata, settings, 30000ULL, max_payload_bytes);
	});
	return sealed;
}

} // namespace

//===--------------------------------------------------------------------===//
// Core Seam Manifest & Core Build Validation (DSK-CLUSTER-001)
//===--------------------------------------------------------------------===//

TEST_CASE("CorePatchSet and ValidateCoreBuild enforce exact Core build and seam invariants",
          "[duckskein][core_seam_manifest]") {
	const auto &core = CorePatchSet::Get();
	REQUIRE(core.source_id.size() >= 10);
	REQUIRE(!core.upstream_base.empty());
	REQUIRE(!core.upstream_ref.empty());
	REQUIRE(!core.core_patch_set_id.empty());
	REQUIRE(!core.seams.empty());

	REQUIRE(core.HasSeam("NATIVE_DETERMINISTIC_PIPELINE_DEPENDENCIES"));
	REQUIRE(core.HasSeam("NATIVE_PIPELINE_BUILD_CHECKPOINT"));
	REQUIRE(core.HasSeam("NATIVE_PHYSICAL_PLAN_CODEC"));
	REQUIRE(core.HasSeam("NATIVE_PHYSICAL_PLAN_START"));
	REQUIRE(!core.HasSeam("NON_EXISTENT_DUCKSKEIN_SEAM"));
	REQUIRE(core.MissingRequiredSeams().empty());

	// Custom CorePatchSet with no seams reports all required seams as missing.
	CorePatchSet empty_seams_core = core;
	empty_seams_core.seams.clear();
	const auto missing = empty_seams_core.MissingRequiredSeams();
	REQUIRE(!missing.empty());
	REQUIRE(std::find(missing.begin(), missing.end(), "NATIVE_PHYSICAL_PLAN_CODEC") != missing.end());

	// Valid source IDs: exact match, 10-char prefix, and uppercase hex normalization.
	const string prefix10 = core.source_id.substr(0, 10);
	const string upper_prefix10 = StringUtil::Upper(prefix10);
	REQUIRE_NOTHROW(ValidateCoreBuild(core, core.source_id.c_str(), {}));
	REQUIRE_NOTHROW(ValidateCoreBuild(core, prefix10.c_str(), {}));
	REQUIRE_NOTHROW(ValidateCoreBuild(core, upper_prefix10.c_str(), {}));
	REQUIRE_NOTHROW(ValidateCoreBuild(core, DuckDB::SourceID(), {}));

	// Reject nullptr, empty, short, non-hex, overlong, and mismatched source IDs with mandatory DuckSkein prefix.
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateCoreBuild(core, nullptr, {}); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "<unknown>", "LOCAL_BINARY_ABI_MISMATCH"});
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateCoreBuild(core, "", {}); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "<unknown>", "LOCAL_BINARY_ABI_MISMATCH"});
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateCoreBuild(core, "123456789", {}); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "123456789", "LOCAL_BINARY_ABI_MISMATCH"});
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateCoreBuild(core, "012345678g", {}); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "LOCAL_BINARY_ABI_MISMATCH"});
	const string overlong = core.source_id + "00";
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateCoreBuild(core, overlong.c_str(), {}); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "LOCAL_BINARY_ABI_MISMATCH"});

	string mismatched = prefix10;
	mismatched[0] = (mismatched[0] == 'a' || mismatched[0] == 'A') ? 'b' : 'a';
	try {
		ValidateCoreBuild(core, mismatched.c_str(), {});
		FAIL("Expected ValidateCoreBuild to throw on mismatched source_id");
	} catch (const InvalidInputException &ex) {
		const string raw = ErrorData(ex).RawMessage();
		REQUIRE(StringUtil::StartsWith(raw, "DuckSkein UNSUPPORTED_DUCKDB_BUILD:"));
		REQUIRE(StringUtil::Contains(raw, "LOCAL_BINARY_ABI_MISMATCH"));
	}

	// Reject corrupted expected source_id in manifest as well.
	CorePatchSet invalid_expected = core;
	invalid_expected.source_id = "short";
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateCoreBuild(invalid_expected, prefix10.c_str(), {}); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "LOCAL_BINARY_ABI_MISMATCH"});

	// Reject missing required seams loudly with exact seam names and mandatory prefix.
	try {
		ValidateCoreBuild(core, prefix10.c_str(), {"NATIVE_PHYSICAL_PLAN_CODEC", "NATIVE_PHYSICAL_PLAN_START"});
		FAIL("Expected ValidateCoreBuild to throw on missing required seams");
	} catch (const InvalidInputException &ex) {
		const string raw = ErrorData(ex).RawMessage();
		REQUIRE(StringUtil::StartsWith(raw, "DuckSkein UNSUPPORTED_DUCKDB_BUILD:"));
		REQUIRE(StringUtil::Contains(raw, "[MISSING_REQUIRED_CORE_SEAMS]"));
		REQUIRE(StringUtil::Contains(raw, "required Core seam"));
		REQUIRE(StringUtil::Contains(raw, "NATIVE_PHYSICAL_PLAN_CODEC"));
		REQUIRE(StringUtil::Contains(raw, "NATIVE_PHYSICAL_PLAN_START"));
	}

	// The cast function of another copy of DuckDB has other callbacks.
	auto host_cast = CastFun::GetFunction();
	REQUIRE_NOTHROW(ValidateSharedCore(host_cast));
	host_cast.SetDeserializeCallback(nullptr);
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { ValidateSharedCore(host_cast); },
	    {"DuckSkein UNSUPPORTED_DUCKDB_BUILD:", "[PRIVATE_DUCKDB_COPY]", "EXTENSION_STATIC_BUILD=0"});

	// Extension load validates against the host DatabaseInstance's pragma_version() source_id.
	DuckDB host_db(nullptr);
	ExtensionLoader loader(*host_db.instance, "duckskein");
	DuckskeinExtension ext;
	REQUIRE_NOTHROW(ext.Load(loader));
}

//===--------------------------------------------------------------------===//
// Error Formatting, Throwing, SHA-256 & Settings Validation (DSK-IFACE-004)
//===--------------------------------------------------------------------===//

TEST_CASE("DuckSkein error taxonomy, SHA-256 helper, and FrozenQuerySettings cover all cases",
          "[duckskein][error_and_config]") {
	// Verify every error class string matches design doc 12 section 11.2.
	const vector<pair<DuckSkeinErrorClass, string>> all_classes = {
	    {DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD, "UNSUPPORTED_DUCKDB_BUILD"},
	    {DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ARGUMENT"},
	    {DuckSkeinErrorClass::CLUSTER_NOT_FOUND, "CLUSTER_NOT_FOUND"},
	    {DuckSkeinErrorClass::CLUSTER_ALREADY_EXISTS, "CLUSTER_ALREADY_EXISTS"},
	    {DuckSkeinErrorClass::WORKER_ALREADY_EXISTS, "WORKER_ALREADY_EXISTS"},
	    {DuckSkeinErrorClass::WORKER_NOT_FOUND, "WORKER_NOT_FOUND"},
	    {DuckSkeinErrorClass::LOCAL_WORKER_REQUIRED, "LOCAL_WORKER_REQUIRED"},
	    {DuckSkeinErrorClass::WORKER_UNAVAILABLE, "WORKER_UNAVAILABLE"},
	    {DuckSkeinErrorClass::ROLE_ACTIVATION_FAILED, "ROLE_ACTIVATION_FAILED"},
	    {DuckSkeinErrorClass::CLUSTER_REQUIRED, "CLUSTER_REQUIRED"},
	    {DuckSkeinErrorClass::CLUSTER_AMBIGUOUS, "CLUSTER_AMBIGUOUS"},
	    {DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "NO_AVAILABLE_WORKERS"},
	    {DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "EXECUTION_PROFILE_MISMATCH"},
	    {DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "UNSUPPORTED_STATEMENT"},
	    {DuckSkeinErrorClass::PLAN_START_PAYLOAD_TOO_LARGE, "PLAN_START_PAYLOAD_TOO_LARGE"},
	    {DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "STRICT_DESERIALIZATION_REJECTED"},
	    {DuckSkeinErrorClass::FUNCTION_FINGERPRINT_MISMATCH, "FUNCTION_FINGERPRINT_MISMATCH"},
	    {DuckSkeinErrorClass::PHYSICAL_PLAN_MISMATCH, "PHYSICAL_PLAN_MISMATCH"},
	    {DuckSkeinErrorClass::PIPELINE_GRAPH_DIGEST_MISMATCH, "PIPELINE_GRAPH_DIGEST_MISMATCH"},
	    {DuckSkeinErrorClass::WORKER_QUERY_LIMIT, "WORKER_QUERY_LIMIT"},
	    {DuckSkeinErrorClass::CAPTURE_LIMIT_EXCEEDED, "CAPTURE_LIMIT_EXCEEDED"},
	    {DuckSkeinErrorClass::WORKER_LOST, "WORKER_LOST"},
	    {DuckSkeinErrorClass::EXCHANGE_FAILED, "EXCHANGE_FAILED"},
	    {DuckSkeinErrorClass::SNAPSHOT_INVALID, "SNAPSHOT_INVALID"},
	    {DuckSkeinErrorClass::OWNER_UNREACHABLE, "OWNER_UNREACHABLE"},
	    {DuckSkeinErrorClass::QUERY_CANCELLED, "QUERY_CANCELLED"},
	    {DuckSkeinErrorClass::QUERY_TIMEOUT, "QUERY_TIMEOUT"},
	    {DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN, "COMMIT_STATE_UNKNOWN"},
	    {DuckSkeinErrorClass::COMMITTED_RESULT_DELIVERY_FAILED, "COMMITTED_RESULT_DELIVERY_FAILED"},
	    {DuckSkeinErrorClass::OPEN_TRANSACTION_RESULT_DELIVERY_FAILED, "OPEN_TRANSACTION_RESULT_DELIVERY_FAILED"},
	};
	for (const auto &entry : all_classes) {
		REQUIRE(string(ErrorClassToString(entry.first)) == entry.second);
		const auto formatted = FormatDuckSkeinError(entry.first, "SUB", "detail text");
		REQUIRE(formatted == "DuckSkein " + entry.second + ": [SUB] detail text");
	}
	REQUIRE(string(ErrorClassToString(static_cast<DuckSkeinErrorClass>(255))) == "INVALID_ARGUMENT");
	REQUIRE(FormatDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "", "only detail") ==
	        "DuckSkein INVALID_ARGUMENT: only detail");
	REQUIRE(FormatDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "ONLY_SUB", "") ==
	        "DuckSkein INVALID_ARGUMENT: [ONLY_SUB]");
	REQUIRE(FormatDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "", "") == "DuckSkein INVALID_ARGUMENT:");

	// Verify typed exception mapping for every ThrowDuckSkeinError branch.
	ExpectThrowsWithSubstrings<InterruptException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::QUERY_CANCELLED, "USER_CANCEL", "cancelled"); },
	    {"DuckSkein QUERY_CANCELLED:", "[USER_CANCEL]"});
	ExpectThrowsWithSubstrings<IOException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "CONN_REFUSED", "down"); },
	    {"DuckSkein WORKER_UNAVAILABLE:"});
	ExpectThrowsWithSubstrings<IOException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "WORKER_SESSION_MISMATCH", "restarted"); },
	    {"DuckSkein WORKER_LOST:", "[WORKER_SESSION_MISMATCH]"});
	ExpectThrowsWithSubstrings<IOException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "BROKEN_PIPE", "stream lost"); },
	    {"DuckSkein EXCHANGE_FAILED:"});
	ExpectThrowsWithSubstrings<IOException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::OWNER_UNREACHABLE, "HEARTBEAT_TIMEOUT", "lost owner"); },
	    {"DuckSkein OWNER_UNREACHABLE:"});
	ExpectThrowsWithSubstrings<TransactionException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN, "RPC_TIMEOUT", "req-1"); },
	    {"DuckSkein COMMIT_STATE_UNKNOWN:"});
	ExpectThrowsWithSubstrings<TransactionException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::SNAPSHOT_INVALID, "EXPIRED", "snap-1"); },
	    {"DuckSkein SNAPSHOT_INVALID:"});
	ExpectThrowsWithSubstrings<SerializationException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE", "bad"); },
	    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    []() { ThrowDuckSkeinError(DuckSkeinErrorClass::PHYSICAL_PLAN_MISMATCH, "DIGEST", "mismatch"); },
	    {"DuckSkein PHYSICAL_PLAN_MISMATCH:"});

	// Domain-separated SHA-256 invariants (including portable LE length encoding and null-payload guard).
	const string h_ab = ComputeSha256Hex("A", "BC");
	const string h_abc = ComputeSha256Hex("AB", "C");
	const string h_empty = ComputeSha256Hex("", "");
	REQUIRE(IsLowercaseHex64(h_ab));
	REQUIRE(IsLowercaseHex64(h_abc));
	REQUIRE(IsLowercaseHex64(h_empty));
	REQUIRE(h_ab != h_abc);
	REQUIRE(h_ab == ComputeSha256Hex("A", "BC"));
	REQUIRE(ComputeSha256Hex("DOM", nullptr, 0) == ComputeSha256Hex("DOM", ""));
	ExpectThrowsWithSubstrings<InvalidInputException>([]() { (void)ComputeSha256Hex("DOM", nullptr, 4); },
	                                                  {"DuckSkein INVALID_ARGUMENT:", "[NULL_HASH_PAYLOAD]"});

	// Enum string conversions and parsers (case-insensitive + invalid values + fallback cast).
	REQUIRE(string(ExecutionModeToString(ExecutionMode::OFF)) == "off");
	REQUIRE(string(ExecutionModeToString(ExecutionMode::AUTO)) == "auto");
	REQUIRE(string(ExecutionModeToString(ExecutionMode::FORCE)) == "force");
	REQUIRE(string(ExecutionModeToString(static_cast<ExecutionMode>(99))) == "auto");
	REQUIRE(ParseExecutionMode("off") == ExecutionMode::OFF);
	REQUIRE(ParseExecutionMode("AUTO") == ExecutionMode::AUTO);
	REQUIRE(ParseExecutionMode("Force") == ExecutionMode::FORCE);
	ExpectThrowsWithSubstrings<InvalidInputException>([]() { (void)ParseExecutionMode("always"); },
	                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_VALUE"});

	REQUIRE(string(ExchangeTransportModeToString(ExchangeTransportMode::DIRECT)) == "direct");
	REQUIRE(string(ExchangeTransportModeToString(ExchangeTransportMode::OBJECT_STORE)) == "object_store");
	REQUIRE(string(ExchangeTransportModeToString(ExchangeTransportMode::AUTO)) == "auto");
	REQUIRE(string(ExchangeTransportModeToString(static_cast<ExchangeTransportMode>(99))) == "direct");
	REQUIRE(ParseExchangeTransportMode("DIRECT") == ExchangeTransportMode::DIRECT);
	REQUIRE(ParseExchangeTransportMode("object_store") == ExchangeTransportMode::OBJECT_STORE);
	REQUIRE(ParseExchangeTransportMode("Auto") == ExchangeTransportMode::AUTO);
	ExpectThrowsWithSubstrings<InvalidInputException>([]() { (void)ParseExchangeTransportMode("udp"); },
	                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_VALUE"});

	REQUIRE(string(RecursiveCTEModeToString(RecursiveCTEMode::AUTO)) == "auto");
	REQUIRE(string(RecursiveCTEModeToString(RecursiveCTEMode::SINGLE_OWNER)) == "single_owner");
	REQUIRE(string(RecursiveCTEModeToString(RecursiveCTEMode::ROUNDS)) == "rounds");
	REQUIRE(string(RecursiveCTEModeToString(static_cast<RecursiveCTEMode>(99))) == "auto");
	REQUIRE(ParseRecursiveCTEMode("auto") == RecursiveCTEMode::AUTO);
	REQUIRE(ParseRecursiveCTEMode("SINGLE_OWNER") == RecursiveCTEMode::SINGLE_OWNER);
	REQUIRE(ParseRecursiveCTEMode("Rounds") == RecursiveCTEMode::ROUNDS);
	ExpectThrowsWithSubstrings<InvalidInputException>([]() { (void)ParseRecursiveCTEMode("parallel"); },
	                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_VALUE"});

	// FrozenQuerySettings validation and canonical string.
	FrozenQuerySettings valid_settings;
	REQUIRE_NOTHROW(valid_settings.Validate());
	const string canonical_true = valid_settings.ToCanonicalString();
	REQUIRE(StringUtil::Contains(canonical_true, "exec=auto;"));
	REQUIRE(StringUtil::Contains(canonical_true, "bgndv=1"));

	valid_settings.background_ndv_sketch = false;
	valid_settings.exchange_mode = ExchangeTransportMode::OBJECT_STORE;
	valid_settings.exchange_spool_uri = "s3://bucket/spool";
	REQUIRE_NOTHROW(valid_settings.Validate());
	REQUIRE(StringUtil::Contains(valid_settings.ToCanonicalString(), "xmode=object_store;xuri=17:s3://bucket/spool;"));
	REQUIRE(StringUtil::Contains(valid_settings.ToCanonicalString(), "bgndv=0"));

	// Length-prefixed ToCanonicalString prevents cross-field delimiter collision (including embedded NULs).
	{
		FrozenQuerySettings s1;
		s1.cluster = "a;dur=3600000;olt=10000;srows=65536;sbudget=200;ppw=0;rcte=auto;rrounds=8;"
		             "credit=67108864;xmode=direct;xuri=b";
		s1.exchange_spool_uri = "c";

		FrozenQuerySettings s2;
		s2.cluster = "a";
		s2.exchange_spool_uri = "b;rdelay=1000;rmin=100000;rmax=50000000;retries=1;bgndv=1;c";
		REQUIRE(s1.ToCanonicalString() != s2.ToCanonicalString());

		FrozenQuerySettings s3;
		s3.cluster = string("abc\0def", 7);
		FrozenQuerySettings s4;
		s4.cluster = "abc";
		REQUIRE(s3.ToCanonicalString() != s4.ToCanonicalString());

		PlanEnvelope env1;
		env1.query_settings = s1;
		PlanEnvelope env2;
		env2.query_settings = s2;
		REQUIRE(env1.ComputeFrozenEnvironmentDigest() != env2.ComputeFrozenEnvironmentDigest());
		REQUIRE(env1.ComputeEnvelopeChecksum() != env2.ComputeEnvelopeChecksum());
	}

	{
		FrozenQuerySettings boundary_ok;
		boundary_ok.max_query_duration_ms = MAX_SAFE_DURATION_MS;
		boundary_ok.owner_loss_timeout_ms = MAX_SAFE_DURATION_MS;
		boundary_ok.planning_sample_budget_ms = MAX_SAFE_DURATION_MS;
		boundary_ok.race_delay_ms = MAX_SAFE_DURATION_MS;
		REQUIRE_NOTHROW(boundary_ok.Validate());
	}
	{
		FrozenQuerySettings bad;
		bad.max_query_duration_ms = 0;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
		bad.max_query_duration_ms = MAX_SAFE_DURATION_MS + 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
	}
	{
		FrozenQuerySettings bad;
		bad.owner_loss_timeout_ms = MIN_OWNER_LOSS_TIMEOUT_MS - 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
		bad.owner_loss_timeout_ms = MAX_SAFE_DURATION_MS + 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
	}
	{
		FrozenQuerySettings bad;
		bad.planning_sample_budget_ms = MAX_SAFE_DURATION_MS + 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
	}
	{
		FrozenQuerySettings bad;
		bad.race_delay_ms = MAX_SAFE_DURATION_MS + 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
	}
	{
		FrozenQuerySettings bad;
		bad.recursive_assumed_rounds = 0;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
		bad.recursive_assumed_rounds = MAX_RECURSIVE_ASSUMED_ROUNDS + 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
	}
	{
		FrozenQuerySettings bad;
		bad.exchange_credit_bytes = MIN_EXCHANGE_CREDIT_BYTES - 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
		bad.exchange_credit_bytes = MAX_EXCHANGE_CREDIT_BYTES + 1;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_SETTING_RANGE"});
	}
	{
		FrozenQuerySettings bad;
		bad.exchange_mode = ExchangeTransportMode::OBJECT_STORE;
		bad.exchange_spool_uri.clear();
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.Validate(); }, {"DuckSkein INVALID_ARGUMENT:", "MISSING_EXCHANGE_SPOOL_URI"});
		bad.exchange_spool_uri = "   \t\n  ";
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.Validate(); }, {"DuckSkein INVALID_ARGUMENT:", "MISSING_EXCHANGE_SPOOL_URI"});
	}
	{
		FrozenQuerySettings bad;
		bad.race_min_rows = 500;
		bad.race_max_rows = 499;
		ExpectThrowsWithSubstrings<InvalidInputException>([&]() { bad.Validate(); },
		                                                  {"DuckSkein INVALID_ARGUMENT:", "INVALID_RACE_BOUNDS"});
	}

	// GlobalWorkerSettings TLS config helpers.
	GlobalWorkerSettings worker_cfg;
	REQUIRE(!worker_cfg.HasCompleteTlsConfig());
	REQUIRE(!worker_cfg.HasPartialTlsConfig());
	worker_cfg.tls_cert_path = "/tmp/cert.pem";
	REQUIRE(!worker_cfg.HasCompleteTlsConfig());
	REQUIRE(worker_cfg.HasPartialTlsConfig());
	worker_cfg.tls_key_path = "/tmp/key.pem";
	worker_cfg.tls_ca_path = "/tmp/ca.pem";
	REQUIRE(worker_cfg.HasCompleteTlsConfig());
	REQUIRE(!worker_cfg.HasPartialTlsConfig());
}

//===--------------------------------------------------------------------===//
// ExecutionProfile Compatibility & Check Ordering (DSK-IR-009, DSK-IR-010)
//===--------------------------------------------------------------------===//

TEST_CASE("ExecutionProfile enforces deterministic digest and Doc 06 §7.5 check ordering", "[duckskein][plan_ir]") {
	const auto local_full = ExecutionProfile::CurrentLocal(true);
	const auto local_no_tristate = ExecutionProfile::CurrentLocal(false);

	REQUIRE(local_full.ir_version == CURRENT_PLAN_IR_VERSION);
	REQUIRE(!local_full.duckdb_source_id.empty());
	REQUIRE(!local_full.core_patch_set_id.empty());
	REQUIRE(local_full.max_start_payload_bytes == DEFAULT_MAX_START_PAYLOAD_BYTES);
	REQUIRE(std::is_sorted(local_full.required_capabilities.begin(), local_full.required_capabilities.end()));
	REQUIRE(IsLowercaseHex64(local_full.ComputeProfileId()));
	REQUIRE(IsLowercaseHex64(local_no_tristate.ComputeProfileId()));

	// Exact match passes; capability ordering in caller struct is normalized deterministically.
	REQUIRE_NOTHROW(local_full.ValidateCompatibleWith(local_full));
	ExecutionProfile shuffled = local_full;
	std::reverse(shuffled.required_capabilities.begin(), shuffled.required_capabilities.end());
	shuffled.required_capabilities.push_back(local_full.required_capabilities.front());
	REQUIRE(shuffled.ComputeProfileId() == local_full.ComputeProfileId());
	REQUIRE_NOTHROW(shuffled.ValidateCompatibleWith(local_full));

	// Check 1 precedence: IR_VERSION_UNSUPPORTED beats build/capability mismatches.
	{
		ExecutionProfile bad = local_full;
		bad.ir_version = 999;
		bad.duckdb_source_id = "deadbeef00";
		bad.required_capabilities.push_back("FUTURE_CAP");
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.ValidateCompatibleWith(local_full); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[IR_VERSION_UNSUPPORTED]"});
		bad.ir_version = 0;
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.ValidateCompatibleWith(local_full); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[IR_VERSION_UNSUPPORTED]"});
	}

	// Check 2 precedence: DUCKDB_BUILD_MISMATCH beats capability mismatches.
	{
		ExecutionProfile bad = local_full;
		bad.duckdb_source_id = "0000000000";
		bad.required_capabilities.push_back("FUTURE_CAP");
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.ValidateCompatibleWith(local_full); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[DUCKDB_BUILD_MISMATCH]"});

		bad = local_full;
		bad.core_patch_set_id = "different_patch_set";
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.ValidateCompatibleWith(local_full); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[DUCKDB_BUILD_MISMATCH]"});
	}

	// Check 3 precedence: REQUIRED_CAPABILITY_MISSING beats profile ID mismatch.
	{
		ExecutionProfile bad = local_full;
		bad.required_capabilities.push_back("MISSING_SEAM_XYZ");
		bad.max_start_payload_bytes = 1024;
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.ValidateCompatibleWith(local_full); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[REQUIRED_CAPABILITY_MISSING]", "MISSING_SEAM_XYZ"});
	}

	// Check 4: EXECUTION_PROFILE_MISMATCH when profile IDs still differ (e.g. payload limit or subset capability set).
	{
		ExecutionProfile bad = local_full;
		bad.max_start_payload_bytes = local_full.max_start_payload_bytes / 2;
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { bad.ValidateCompatibleWith(local_full); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[EXECUTION_PROFILE_MISMATCH]"});

		if (CorePatchSet::Get().HasSeam("PROVIDER_TRISTATE_COMMIT")) {
			REQUIRE(local_no_tristate.required_capabilities.size() + 1 == local_full.required_capabilities.size());
			ExpectThrowsWithSubstrings<InvalidInputException>(
			    [&]() { local_no_tristate.ValidateCompatibleWith(local_full); },
			    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[EXECUTION_PROFILE_MISMATCH]"});
		}
	}
}

//===--------------------------------------------------------------------===//
// SessionSemanticsManifest Capture & Strict Apply/Verify (DSK-IR-004, DSK-IR-008)
//===--------------------------------------------------------------------===//

TEST_CASE("SessionSemanticsManifest captures, applies, verifies, and rejects corrupted manifests",
          "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection coord(db);
	Connection worker(db);

	// Configure non-default SQL semantic settings (including temporal settings) on Coordinator.
	REQUIRE(!coord.Query("SET default_order = 'DESC'")->HasError());
	REQUIRE(!coord.Query("SET default_null_order = 'NULLS_FIRST'")->HasError());
	REQUIRE(!coord.Query("SET disable_timestamptz_casts = true")->HasError());
	REQUIRE(!coord.Query("SET preserve_insertion_order = false")->HasError());
	REQUIRE(!coord.Query("SET integer_division = true")->HasError());
	REQUIRE(!coord.Query("SET scalar_subquery_error_on_multiple_rows = false")->HasError());
	REQUIRE(!coord.Query("SET ieee_floating_point_ops = false")->HasError());
	REQUIRE(!coord.Query("SET TimeZone = 'America/New_York'")->HasError());
	REQUIRE(!coord.Query("SET Calendar = 'buddhist'")->HasError());

	REQUIRE(!worker.Query("SET TimeZone = 'Asia/Tokyo'")->HasError());
	REQUIRE(!worker.Query("SET Calendar = 'gregorian'")->HasError());
	REQUIRE(!worker.Query("SET disable_timestamptz_casts = false")->HasError());

	const auto coord_manifest = SessionSemanticsManifest::CaptureFromContext(*coord.context);
	const auto default_worker_manifest = SessionSemanticsManifest::CaptureFromContext(*worker.context);

	REQUIRE(IsLowercaseHex64(coord_manifest.ComputeDigest()));
	REQUIRE(coord_manifest.ComputeDigest() != default_worker_manifest.ComputeDigest());
	REQUIRE(coord_manifest.entries.size() == 10);
	REQUIRE(coord_manifest.entries[0] == coord_manifest.entries[0]);
	REQUIRE(coord_manifest.entries[0] != coord_manifest.entries[1]);

	// Apply Coordinator manifest onto Worker and verify read-back matches exact settings.
	REQUIRE_NOTHROW(coord_manifest.ApplyAndVerifyOnWorker(*worker.context));
	REQUIRE(Settings::Get<DefaultOrderSetting>(*worker.context) == OrderType::DESCENDING);
	REQUIRE(Settings::Get<DefaultNullOrderSetting>(*worker.context) == DefaultOrderByNullType::NULLS_FIRST);
	REQUIRE(Settings::Get<DisableTimestamptzCastsSetting>(*worker.context) == true);
	REQUIRE(Settings::Get<PreserveInsertionOrderSetting>(*worker.context) == false);
	REQUIRE(Settings::Get<IntegerDivisionSetting>(*worker.context) == true);
	REQUIRE(Settings::Get<ScalarSubqueryErrorOnMultipleRowsSetting>(*worker.context) == false);
	REQUIRE(Settings::Get<IeeeFloatingPointOpsSetting>(*worker.context) == false);
	Value worker_tz;
	REQUIRE(static_cast<bool>(worker.context->TryGetCurrentSetting("TimeZone", worker_tz)));
	REQUIRE(worker_tz.ToString() == "America/New_York");
	Value worker_cal;
	REQUIRE(static_cast<bool>(worker.context->TryGetCurrentSetting("Calendar", worker_cal)));
	REQUIRE(worker_cal.ToString() == "buddhist");
	// With disable_timestamptz_casts = true synchronized, TIMESTAMP -> TIMESTAMPTZ cast fails identically on Worker.
	REQUIRE(coord.Query("SELECT CAST(TIMESTAMP '2026-01-15 12:00:00' AS TIMESTAMPTZ)")->HasError());
	REQUIRE(worker.Query("SELECT CAST(TIMESTAMP '2026-01-15 12:00:00' AS TIMESTAMPTZ)")->HasError());

	const auto synced_worker_manifest = SessionSemanticsManifest::CaptureFromContext(*worker.context);
	REQUIRE(synced_worker_manifest.ComputeDigest() == coord_manifest.ComputeDigest());

	// End-to-end temporal semantics parity: TimeZone + Calendar + disable_timestamptz_casts = false.
	{
		Connection coord_tz(db);
		Connection worker_tz_con(db);
		REQUIRE(!coord_tz.Query("SET TimeZone = 'America/New_York'")->HasError());
		REQUIRE(!coord_tz.Query("SET Calendar = 'buddhist'")->HasError());
		REQUIRE(!coord_tz.Query("SET disable_timestamptz_casts = false")->HasError());

		REQUIRE(!worker_tz_con.Query("SET TimeZone = 'Asia/Tokyo'")->HasError());
		REQUIRE(!worker_tz_con.Query("SET Calendar = 'gregorian'")->HasError());
		REQUIRE(!worker_tz_con.Query("SET disable_timestamptz_casts = true")->HasError());

		const string temporal_sql = "SELECT CAST(TIMESTAMP '2026-01-15 12:00:00' AS TIMESTAMPTZ) AS ts_tz, "
		                            "CAST(TIMESTAMPTZ '2026-01-15 02:00:00+00' AS DATE) AS local_date, "
		                            "extract('year' FROM TIMESTAMPTZ '2026-01-15 02:00:00+00') AS cal_year";
		auto coord_oracle = coord_tz.Query(temporal_sql);
		REQUIRE(!coord_oracle->HasError());
		const auto expected_rows = CollectResultRows(*coord_oracle, false);
		REQUIRE(expected_rows.size() == 1);
		// Confirm Worker produces DIFFERENT temporal output before synchronization.
		REQUIRE(worker_tz_con.Query(temporal_sql)->HasError());
		REQUIRE(!worker_tz_con.Query("SET disable_timestamptz_casts = false")->HasError());
		auto worker_pre_date = worker_tz_con.Query("SELECT CAST(TIMESTAMPTZ '2026-01-15 02:00:00+00' AS DATE)");
		REQUIRE(!worker_pre_date->HasError());
		REQUIRE(worker_pre_date->Collection().GetValue(0, 0).ToString() == "2026-01-15");
		REQUIRE(!worker_tz_con.Query("SET disable_timestamptz_casts = true")->HasError());

		const auto tz_manifest = SessionSemanticsManifest::CaptureFromContext(*coord_tz.context);
		REQUIRE_NOTHROW(tz_manifest.ApplyAndVerifyOnWorker(*worker_tz_con.context));
		auto worker_after = worker_tz_con.Query(temporal_sql);
		REQUIRE(!worker_after->HasError());
		REQUIRE(CollectResultRows(*worker_after, false) == expected_rows);

		// End-to-end sealed physical plan execution on a divergent Worker restores Coordinator temporal semantics.
		Connection worker_plan_con(db);
		REQUIRE(!worker_plan_con.Query("SET TimeZone = 'Asia/Tokyo'")->HasError());
		REQUIRE(!worker_plan_con.Query("SET Calendar = 'gregorian'")->HasError());
		REQUIRE(!worker_plan_con.Query("SET disable_timestamptz_casts = true")->HasError());
		const string tz_session = "worker-sess-tz";
		const auto tz_sealed = SealTestEnvelope(coord_tz, temporal_sql, "query-tz-01", tz_session);
		const auto tz_decoded = PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(tz_sealed),
		                                                             ExecutionProfile::CurrentLocal(), tz_session);
		PhysicalPlanStartRequest tz_start;
		tz_start.metadata = tz_decoded.plan_metadata;
		tz_start.configure_context = [&tz_decoded](ClientContext &ctx) {
			tz_decoded.session_semantics.ApplyAndVerifyOnWorker(ctx);
			Settings::Set<PipelineDependencyModeSetting>(
			    ctx, SetScope::SESSION, Value(EnumUtil::ToChars(PipelineDependencyMode::FORCE_SATURATION)));
		};
		tz_start.plan_factory = [&tz_decoded](ClientContext &ctx) {
			return PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(ctx, tz_decoded);
		};
		auto tz_exec_res = worker_plan_con.context->ExecutePhysicalPlan(std::move(tz_start));
		REQUIRE(!tz_exec_res->HasError());
		REQUIRE(CollectResultRows(*tz_exec_res, false) == expected_rows);
	}

	// COORDINATOR_ONLY and custom ALREADY_BOUND_IN_PLAN entries are accepted without mutating worker state.
	{
		SessionSemanticsManifest with_extra = coord_manifest;
		with_extra.entries.push_back({"z_client_arrow_offset", SemanticSourceKind::CLIENT_CONVERSION, "VARCHAR",
		                              "REGULAR", SemanticPhaseMask::RESULT_CONVERSION,
		                              SemanticWorkerAction::COORDINATOR_ONLY});
		with_extra.entries.push_back({"zz_statement_timestamp", SemanticSourceKind::STATEMENT_CONSTANT, "TIMESTAMP",
		                              "2026-01-01 00:00:00", SemanticPhaseMask::EXECUTE,
		                              SemanticWorkerAction::ALREADY_BOUND_IN_PLAN});
		REQUIRE_NOTHROW(with_extra.ApplyAndVerifyOnWorker(*worker.context));
	}

	// Reject build compatibility ID mismatch.
	{
		auto bad = coord_manifest;
		bad.duckdb_build_compatibility_id = "0000000000000000";
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_BUILD_MISMATCH]"});
	}

	// Reject empty manifest.
	{
		auto bad = coord_manifest;
		bad.entries.clear();
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_MALFORMED]"});
	}

	// Reject empty semantic_id or canonical_type.
	{
		auto bad = coord_manifest;
		bad.entries[0].semantic_id.clear();
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_MALFORMED]"});
	}

	// Reject unsorted or duplicate entries.
	{
		auto bad = coord_manifest;
		std::swap(bad.entries[0], bad.entries[1]);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_MALFORMED]"});

		bad = coord_manifest;
		bad.entries.insert(bad.entries.begin(), bad.entries[0]);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_MALFORMED]"});
	}

	// Reject invalid enum fields.
	{
		auto bad = coord_manifest;
		bad.entries[0].source_kind = static_cast<SemanticSourceKind>(99);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_MALFORMED]"});
	}

	// Reject non-core APPLY_AND_VERIFY setting.
	{
		auto bad = coord_manifest;
		bad.entries.push_back({"z_ext_setting", SemanticSourceKind::EXTENSION_SETTING, "VARCHAR", "UTC",
		                       SemanticPhaseMask::EXECUTE, SemanticWorkerAction::APPLY_AND_VERIFY});
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[UNKNOWN_SESSION_SEMANTIC]"});
	}

	// Reject unknown core APPLY_AND_VERIFY setting.
	{
		auto bad = coord_manifest;
		bad.entries.push_back({"z_unknown_core_setting", SemanticSourceKind::CORE_SETTING, "VARCHAR", "val",
		                       SemanticPhaseMask::EXECUTE, SemanticWorkerAction::APPLY_AND_VERIFY});
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[UNKNOWN_SESSION_SEMANTIC]"});
	}

	// Reject invalid canonical types and values for VARCHAR and BOOLEAN settings.
	{
		auto bad = coord_manifest;
		for (auto &e : bad.entries) {
			if (e.semantic_id == "default_order") {
				e.canonical_type = "INTEGER";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_TYPE_MISMATCH]"});

		bad = coord_manifest;
		for (auto &e : bad.entries) {
			if (e.semantic_id == "default_order") {
				e.canonical_value = "SIDEWAYS";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INVALID_VALUE]"});

		bad = coord_manifest;
		for (auto &e : bad.entries) {
			if (e.semantic_id == "default_null_order") {
				e.canonical_value = "INVALID";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INVALID_VALUE]"});

		bad = coord_manifest;
		for (auto &e : bad.entries) {
			if (e.semantic_id == "integer_division") {
				e.canonical_type = "VARCHAR";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_TYPE_MISMATCH]"});

		bad = coord_manifest;
		for (auto &e : bad.entries) {
			if (e.semantic_id == "integer_division") {
				e.canonical_value = "1";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INVALID_VALUE]"});
	}

	// Reject downgrading worker_action or spoofing source_kind on execution-applied core and temporal settings.
	{
		for (const auto &action :
		     {SemanticWorkerAction::COORDINATOR_ONLY, SemanticWorkerAction::ALREADY_BOUND_IN_PLAN}) {
			for (const auto &target_id :
			     vector<string> {"ieee_floating_point_ops", "disable_timestamptz_casts", "timezone", "calendar"}) {
				auto bad = coord_manifest;
				for (auto &e : bad.entries) {
					if (e.semantic_id == target_id) {
						e.worker_action = action;
					}
				}
				ExpectThrowsWithSubstrings<SerializationException>(
				    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
				    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[INVALID_SESSION_SEMANTIC_ACTION]"});
			}
		}

		auto bad_core_src = coord_manifest;
		for (auto &e : bad_core_src.entries) {
			if (e.semantic_id == "ieee_floating_point_ops") {
				e.source_kind = SemanticSourceKind::EXTENSION_SETTING;
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad_core_src.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[INVALID_SESSION_SEMANTIC_ACTION]"});

		auto bad_ext_src = coord_manifest;
		for (auto &e : bad_ext_src.entries) {
			if (e.semantic_id == "timezone") {
				e.source_kind = SemanticSourceKind::CORE_SETTING;
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad_ext_src.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[INVALID_SESSION_SEMANTIC_ACTION]"});
	}

	// Reject invalid or non-canonical TimeZone / Calendar values and missing ICU options on Worker.
	{
		auto bad_tz = coord_manifest;
		for (auto &e : bad_tz.entries) {
			if (e.semantic_id == "timezone") {
				e.canonical_value = "Invalid/NoSuchZone";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad_tz.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INVALID_VALUE]"});

		auto non_canon_tz = coord_manifest;
		for (auto &e : non_canon_tz.entries) {
			if (e.semantic_id == "timezone") {
				e.canonical_value = "america/new_york";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { non_canon_tz.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_READBACK_MISMATCH]"});

		auto bad_cal = coord_manifest;
		for (auto &e : bad_cal.entries) {
			if (e.semantic_id == "calendar") {
				e.canonical_value = "martian";
			}
		}
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad_cal.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INVALID_VALUE]"});

		// Minimal DB with load_extensions = false has no ICU extension options:
		// CaptureFromContext emits the 8 core settings cleanly, while applying a manifest with ICU settings fails
		// loudly.
		DBConfig no_ext_cfg;
		no_ext_cfg.options.load_extensions = false;
		DuckDB no_ext_db(nullptr, &no_ext_cfg);
		Connection no_ext_con(no_ext_db);
		const auto no_ext_manifest = SessionSemanticsManifest::CaptureFromContext(*no_ext_con.context);
		REQUIRE(no_ext_manifest.entries.size() == 8);
		REQUIRE_NOTHROW(no_ext_manifest.ApplyAndVerifyOnWorker(*no_ext_con.context));
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { coord_manifest.ApplyAndVerifyOnWorker(*no_ext_con.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_UNAVAILABLE]"});
	}

	// Reject incomplete manifest missing a required core or ICU temporal setting.
	{
		auto bad = coord_manifest;
		bad.entries.pop_back(); // removes timezone
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { bad.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INCOMPLETE]", "timezone"});

		auto missing_cal = coord_manifest;
		missing_cal.entries.erase(missing_cal.entries.begin()); // removes calendar
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { missing_cal.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INCOMPLETE]", "calendar"});

		auto missing_core = coord_manifest;
		missing_core.entries.erase(
		    std::remove_if(missing_core.entries.begin(), missing_core.entries.end(),
		                   [](const SessionSemanticsEntry &e) { return e.semantic_id == "disable_timestamptz_casts"; }),
		    missing_core.entries.end());
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { missing_core.ApplyAndVerifyOnWorker(*worker.context); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[SESSION_SEMANTICS_INCOMPLETE]",
		     "disable_timestamptz_casts"});
	}
}

//===--------------------------------------------------------------------===//
// PlanEnvelope Sealing, Wire Codec, Validation & Worker Restore (DSK-IR-001..014, DSK-START-001..005)
//===--------------------------------------------------------------------===//

TEST_CASE("PlanEnvelopeCodec end-to-end seal, wire encode/decode, restore, and execute on second ClientContext",
          "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection coord(db);
	Connection worker(db);
	PopulateSampleTables(coord);

	const string sql = "SELECT c.segment, o.region, count(*) AS cnt, sum(o.amount) AS total "
	                   "FROM orders o JOIN customers c ON o.customer_id = c.id "
	                   "WHERE o.amount >= 75.0 GROUP BY c.segment, o.region";

	// Oracle from plain single-node DuckDB execution.
	auto oracle_res = coord.Query(sql);
	REQUIRE(!oracle_res->HasError());
	const auto oracle_rows = CollectResultRows(*oracle_res, true);
	REQUIRE(!oracle_rows.empty());

	// Seal on Coordinator (validates restoration + captures deterministic expected_pipeline_graph_digest with 0 tasks).
	const string session_id = "worker-sess-alpha-01";
	const auto sealed = SealTestEnvelope(coord, sql, "query-001", session_id);
	REQUIRE(sealed.ir_version == CURRENT_PLAN_IR_VERSION);
	REQUIRE(sealed.query_id == "query-001");
	REQUIRE(sealed.worker_session_id == session_id);
	REQUIRE(!sealed.physical_plan_bytes.empty());
	REQUIRE(IsLowercaseHex64(sealed.physical_plan_digest));
	REQUIRE(IsLowercaseHex64(sealed.expected_pipeline_graph_digest));
	REQUIRE(IsLowercaseHex64(sealed.frozen_environment_digest));
	REQUIRE(IsLowercaseHex64(sealed.envelope_checksum));

	// Wire encode -> decode & validate on Worker.
	const auto wire_bytes = PlanEnvelopeCodec::Encode(sealed);
	REQUIRE(wire_bytes.size() > 8);
	const auto local_profile = ExecutionProfile::CurrentLocal();
	const auto decoded = PlanEnvelopeCodec::DecodeAndValidate(wire_bytes, local_profile, session_id);
	REQUIRE(decoded.query_id == sealed.query_id);
	REQUIRE(decoded.worker_session_id == sealed.worker_session_id);
	REQUIRE(decoded.physical_plan_digest == sealed.physical_plan_digest);
	REQUIRE(decoded.expected_pipeline_graph_digest == sealed.expected_pipeline_graph_digest);
	REQUIRE(decoded.frozen_environment_digest == sealed.frozen_environment_digest);
	REQUIRE(decoded.envelope_checksum == sealed.envelope_checksum);
	REQUIRE(decoded.plan_metadata.names == sealed.plan_metadata.names);
	REQUIRE(decoded.plan_metadata.types == sealed.plan_metadata.types);

	// Execute restored plan directly via NATIVE_PHYSICAL_PLAN_START on Worker ClientContext and verify pipeline digest.
	auto verifier = make_shared_ptr<WorkerPipelineDigestVerifier>(decoded.expected_pipeline_graph_digest);
	worker.context->registered_state->Insert("test_worker_digest_verifier", verifier);

	PhysicalPlanStartRequest start_req;
	start_req.metadata = decoded.plan_metadata;
	start_req.configure_context = [&decoded](ClientContext &ctx) {
		decoded.session_semantics.ApplyAndVerifyOnWorker(ctx);
		Settings::Set<PipelineDependencyModeSetting>(
		    ctx, SetScope::SESSION, Value(EnumUtil::ToChars(PipelineDependencyMode::FORCE_SATURATION)));
	};
	start_req.plan_factory = [&decoded](ClientContext &ctx) {
		return PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(ctx, decoded);
	};

	auto worker_res = worker.context->ExecutePhysicalPlan(std::move(start_req));
	worker.context->registered_state->Remove("test_worker_digest_verifier");
	REQUIRE(!worker_res->HasError());
	REQUIRE(verifier->pipelines_built_calls == 1);
	REQUIRE(verifier->schedule_committed_calls == 1);
	REQUIRE(verifier->observed_digest == decoded.expected_pipeline_graph_digest);
	REQUIRE(CollectResultRows(*worker_res, true) == oracle_rows);

	// Also verify SealedQueryExecutionDescriptor canonical digest determinism and sensitivity.
	SealedQueryExecutionDescriptor descriptor;
	descriptor.query_id = decoded.query_id;
	descriptor.execution_profile_id = decoded.execution_profile.ComputeProfileId();
	descriptor.frozen_environment_digest = decoded.frozen_environment_digest;
	descriptor.remaining_budget_ms = decoded.remaining_budget_ms;
	descriptor.fragments.push_back({1, FragmentPlacementKind::WORKER_COHORT, 2, {10}, {20}, "SCAN->JOIN", 100, 4096});
	descriptor.exchanges.push_back(
	    {20, 1, 2, ExchangeDistributionKind::GATHER, 1, ExchangeMaterializationMode::DIRECT_STREAM, true, 1024});
	descriptor.worker_positions.push_back(
	    {0, "127.0.0.1:9001", session_id, {1}, decoded.physical_plan_digest, decoded.expected_pipeline_graph_digest});
	descriptor.descriptor_digest = descriptor.ComputeDescriptorDigest();
	REQUIRE(IsLowercaseHex64(descriptor.descriptor_digest));
	REQUIRE(descriptor.descriptor_digest == descriptor.ComputeDescriptorDigest());

	auto modified_descriptor = descriptor;
	modified_descriptor.worker_positions[0].endpoint = "127.0.0.1:9002";
	REQUIRE(modified_descriptor.ComputeDescriptorDigest() != descriptor.descriptor_digest);
}

TEST_CASE("PlanEnvelopeCodec rejects all malformed, tampered, mismatched, and oversized inputs",
          "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection coord(db);
	Connection worker(db);
	PopulateSampleTables(coord);

	const string sql = "SELECT order_id, amount FROM orders WHERE amount > 50 ORDER BY order_id";
	const string session_id = "worker-sess-beta-02";
	const auto sealed =
	    SealTestEnvelope(coord, sql, "query-002", session_id, PhysicalPlanCollectorMode::DEFAULT_BATCH_ORDERED);
	const auto valid_wire = PlanEnvelopeCodec::Encode(sealed);
	const auto local_profile = ExecutionProfile::CurrentLocal();

	// SealFromPhysicalPlan validation errors.
	coord.context->RunFunctionInTransaction([&]() {
		auto planned = BuildPhysicalPlanForSQL(*coord.context, sql);
		FrozenQuerySettings settings;

		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "", session_id, 0, planned.plan->Root(),
			                                                  planned.metadata, settings, 10000ULL);
		    },
		    {"DuckSkein INVALID_ARGUMENT:", "[EMPTY_ENVELOPE_IDENTITY]"});

		auto bad_meta = planned.metadata;
		bad_meta.names.pop_back();
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "q", session_id, 0, planned.plan->Root(),
			                                                  bad_meta, settings, 10000ULL);
		    },
		    {"DuckSkein INVALID_ARGUMENT:", "[INVALID_PLAN_METADATA]"});

		auto custom_meta = planned.metadata;
		custom_meta.collector_mode = PhysicalPlanCollectorMode::CUSTOM_COLLECTOR;
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "q", session_id, 0, planned.plan->Root(),
			                                                  custom_meta, settings, 10000ULL);
		    },
		    {"DuckSkein INVALID_ARGUMENT:", "[UNSERIALIZABLE_COLLECTOR_MODE]"});

		// Physical plan bytes alone exceed max_start_payload_bytes.
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "q", session_id, 0, planned.plan->Root(),
			                                                  planned.metadata, settings, 10000ULL, 8ULL);
		    },
		    {"DuckSkein PLAN_START_PAYLOAD_TOO_LARGE:", "[PLAN_START_PAYLOAD_TOO_LARGE]"});

		// Physical plan bytes fit, but full wire PlanEnvelope exceeds max_start_payload_bytes.
		const uint64_t tight_limit = valid_wire.size() - 1;
		REQUIRE(tight_limit > sealed.physical_plan_bytes.size());
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "query-002", session_id, 0,
			                                                  planned.plan->Root(), planned.metadata, settings,
			                                                  10000ULL, tight_limit);
		    },
		    {"DuckSkein PLAN_START_PAYLOAD_TOO_LARGE:", "[PLAN_START_PAYLOAD_TOO_LARGE]"});

		// Stricter per-call max_start_payload_bytes that fits must NOT mutate ExecutionProfile or break Worker decode.
		const uint64_t exact_fit_limit = valid_wire.size();
		REQUIRE(exact_fit_limit < DEFAULT_MAX_START_PAYLOAD_BYTES);
		const auto capped_env =
		    PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "query-002", session_id, 0, planned.plan->Root(),
		                                            planned.metadata, settings, 30000ULL, exact_fit_limit);
		REQUIRE(capped_env.execution_profile.max_start_payload_bytes == DEFAULT_MAX_START_PAYLOAD_BYTES);
		const auto capped_wire = PlanEnvelopeCodec::Encode(capped_env);
		REQUIRE(capped_wire.size() <= exact_fit_limit);
		REQUIRE_NOTHROW(PlanEnvelopeCodec::DecodeAndValidate(capped_wire, local_profile, session_id));
	});

	// StatementProperties::read_databases and modified_databases round-trip (DML IsReadOnly() == false preserved).
	{
		PlanEnvelope dml_sealed;
		coord.context->RunFunctionInTransaction([&]() {
			const string insert_sql = "INSERT INTO orders VALUES (99, 1, 'us', 42.0)";
			Parser parser(*coord.context);
			parser.ParseQuery(insert_sql);
			REQUIRE(parser.statements.size() == 1);
			Planner planner(*coord.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			REQUIRE(!planner.properties.IsReadOnly());
			REQUIRE(!planner.properties.modified_databases.empty());

			auto planned = BuildPhysicalPlanForSQL(*coord.context, sql);
			PhysicalPlanStartMetadata dml_meta = planned.metadata;
			dml_meta.query_label = "duckskein_dml_roundtrip";
			dml_meta.statement_type = StatementType::INSERT_STATEMENT;
			dml_meta.properties = planner.properties;

			FrozenQuerySettings settings;
			dml_sealed = PlanEnvelopeCodec::SealFromPhysicalPlan(*coord.context, "q-dml", session_id, 0,
			                                                     planned.plan->Root(), dml_meta, settings, 30000ULL);
		});
		const auto dml_wire = PlanEnvelopeCodec::Encode(dml_sealed);
		const auto dml_decoded = PlanEnvelopeCodec::DecodeAndValidate(dml_wire, local_profile, session_id);
		REQUIRE(!dml_decoded.plan_metadata.properties.IsReadOnly());
		REQUIRE(dml_decoded.plan_metadata.properties.modified_databases.size() ==
		        dml_sealed.plan_metadata.properties.modified_databases.size());
		REQUIRE(dml_decoded.plan_metadata.properties.read_databases.size() ==
		        dml_sealed.plan_metadata.properties.read_databases.size());
		for (const auto &entry : dml_sealed.plan_metadata.properties.modified_databases) {
			const auto it = dml_decoded.plan_metadata.properties.modified_databases.find(entry.first);
			REQUIRE(it != dml_decoded.plan_metadata.properties.modified_databases.end());
			REQUIRE(it->second.identity == entry.second.identity);
			REQUIRE(it->second.modifications.InsertData() == entry.second.modifications.InsertData());
		}

		// Multi-database canonical ordering determinism and full modification bitmask round-trip.
		PlanEnvelope multi_a = sealed;
		multi_a.plan_metadata.properties.read_databases.clear();
		multi_a.plan_metadata.properties.modified_databases.clear();
		StatementProperties::CatalogIdentity id_with_ver {11, optional_idx(77)};
		StatementProperties::CatalogIdentity id_no_ver {22, optional_idx()};
		multi_a.plan_metadata.properties.read_databases.emplace(Identifier("db_z"), id_with_ver);
		multi_a.plan_metadata.properties.read_databases.emplace(Identifier("db_a"), id_no_ver);
		const DatabaseModificationType all_mods =
		    DatabaseModificationType::INSERT_DATA | DatabaseModificationType::DELETE_DATA |
		    DatabaseModificationType::UPDATE_DATA | DatabaseModificationType::ALTER_TABLE |
		    DatabaseModificationType::CREATE_CATALOG_ENTRY | DatabaseModificationType::DROP_CATALOG_ENTRY |
		    DatabaseModificationType::SEQUENCE | DatabaseModificationType::CREATE_INDEX;
		multi_a.plan_metadata.properties.modified_databases.emplace(
		    Identifier("db_m2"), StatementProperties::ModificationInfo {id_with_ver, all_mods});
		multi_a.plan_metadata.properties.modified_databases.emplace(
		    Identifier("db_m1"),
		    StatementProperties::ModificationInfo {id_no_ver, DatabaseModificationType::UPDATE_DATA});
		multi_a.envelope_checksum = multi_a.ComputeEnvelopeChecksum();

		PlanEnvelope multi_b = multi_a;
		multi_b.plan_metadata.properties.read_databases.clear();
		multi_b.plan_metadata.properties.read_databases.emplace(Identifier("db_a"), id_no_ver);
		multi_b.plan_metadata.properties.read_databases.emplace(Identifier("db_z"), id_with_ver);
		REQUIRE(multi_a.ComputeEnvelopeChecksum() == multi_b.ComputeEnvelopeChecksum());

		const auto multi_decoded =
		    PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(multi_a), local_profile, session_id);
		REQUIRE(!multi_decoded.plan_metadata.properties.IsReadOnly());
		REQUIRE(multi_decoded.plan_metadata.properties.read_databases.at(Identifier("db_z")) == id_with_ver);
		REQUIRE(multi_decoded.plan_metadata.properties.read_databases.at(Identifier("db_a")) == id_no_ver);
		const auto &m2 = multi_decoded.plan_metadata.properties.modified_databases.at(Identifier("db_m2"));
		REQUIRE(m2.identity == id_with_ver);
		REQUIRE(m2.modifications.InsertData());
		REQUIRE(m2.modifications.DeleteData());
		REQUIRE(m2.modifications.UpdateData());
		REQUIRE(m2.modifications.AlterTable());
		REQUIRE(m2.modifications.CreateCatalogEntry());
		REQUIRE(m2.modifications.DropCatalogEntry());
		REQUIRE(m2.modifications.Sequence());
		REQUIRE(m2.modifications.CreateIndex());
	}

	// Session-local TEMP table fails validation copy on isolated ClientContext.
	REQUIRE(!coord.Query("CREATE TEMP TABLE session_only_tmp (x INT)")->HasError());
	REQUIRE(!coord.Query("INSERT INTO session_only_tmp VALUES (1), (2)")->HasError());
	coord.context->RunFunctionInTransaction([&]() {
		auto planned = BuildPhysicalPlanForSQL(*coord.context, "SELECT x FROM session_only_tmp");
		FrozenQuerySettings settings;
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::SealFromPhysicalPlan(
			        *coord.context, "q-tmp", session_id, 0, planned.plan->Root(), planned.metadata, settings, 10000ULL);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[VALIDATION_COPY_FAILED]"});
	});

	// DecodeAndValidate: payload size limit exceeded.
	{
		auto small_profile = local_profile;
		small_profile.max_start_payload_bytes = valid_wire.size() - 1;
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(valid_wire, small_profile, session_id); },
		    {"DuckSkein PLAN_START_PAYLOAD_TOO_LARGE:", "[PLAN_START_PAYLOAD_TOO_LARGE]"});
	}

	// DecodeAndValidate: short header, bad magic, unsupported wire version, truncated stream, trailing bytes.
	{
		const vector<data_t> short_buf = {'D', 'S', 'K'};
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(short_buf, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});

		auto bad_magic = valid_wire;
		bad_magic[0] = 'X';
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(bad_magic, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});

		auto bad_wire_ver = valid_wire;
		bad_wire_ver[4] = 9;
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(bad_wire_ver, local_profile, session_id); },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[IR_VERSION_UNSUPPORTED]"});

		auto truncated = valid_wire;
		truncated.resize(valid_wire.size() / 2);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(truncated, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});

		auto trailing = valid_wire;
		trailing.push_back(0xAA);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(trailing, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
	}

	// DecodeAndValidate: synthetic wire guard checks (excessive count, invalid bool byte, invalid LogicalType).
	{
		// Excess capability count triggers MAX_DECODE_VECTOR_ENTRIES guard.
		vector<data_t> huge_count = {'D', 'S', 'K', 'P'};
		AppendLE32(huge_count, 1); // wire version
		AppendLE32(huge_count, 1); // ir_version
		AppendStringField(huge_count, "q");
		AppendStringField(huge_count, session_id);
		AppendLE32(huge_count, 0); // worker_position
		AppendLE32(huge_count, 1); // profile.ir_version
		AppendStringField(huge_count, "src");
		AppendStringField(huge_count, "patch");
		AppendLE64(huge_count, 1024);
		AppendLE64(huge_count, 1000000ULL); // > MAX_DECODE_VECTOR_ENTRIES
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(huge_count, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});

		// Truncated payload claiming count == MAX_DECODE_VECTOR_ENTRIES (65536) is rejected before reserving storage.
		vector<data_t> truncated_cap_count = {'D', 'S', 'K', 'P'};
		AppendLE32(truncated_cap_count, 1);
		AppendLE32(truncated_cap_count, 1);
		AppendStringField(truncated_cap_count, "q");
		AppendStringField(truncated_cap_count, session_id);
		AppendLE32(truncated_cap_count, 0);
		AppendLE32(truncated_cap_count, 1);
		AppendStringField(truncated_cap_count, "src");
		AppendStringField(truncated_cap_count, "patch");
		AppendLE64(truncated_cap_count, 1024);
		AppendLE64(truncated_cap_count, 65536ULL); // fits MAX_DECODE_VECTOR_ENTRIES but exceeds remaining wire bytes
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(truncated_cap_count, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]", "truncated envelope"});

		// Corrupted LogicalType bytes (empty, garbage, trailing byte), corrupted boolean byte, and bad mod bitmask.
		auto make_corrupt_type_wire = [&](const vector<data_t> &raw_type_payload, bool bad_bool,
		                                  bool bad_mod_mask = false) {
			vector<data_t> buf = {'D', 'S', 'K', 'P'};
			AppendLE32(buf, 1); // wire version
			AppendLE32(buf, 1); // ir_version
			AppendStringField(buf, "q");
			AppendStringField(buf, session_id);
			AppendLE32(buf, 0);
			AppendLE32(buf, 1);
			AppendStringField(buf, "s");
			AppendStringField(buf, "p");
			AppendLE64(buf, 1024);
			AppendLE64(buf, 0); // 0 capabilities
			AppendStringField(buf, "compat");
			AppendLE64(buf, 0); // 0 semantics
			buf.push_back(0);   // execution
			AppendStringField(buf, "");
			AppendLE64(buf, 1000);
			AppendLE64(buf, 3000);
			AppendLE64(buf, 0);
			AppendLE64(buf, 0);
			AppendLE64(buf, 0);
			buf.push_back(0); // recursive_cte_mode
			AppendLE64(buf, 8);
			AppendLE64(buf, MIN_EXCHANGE_CREDIT_BYTES);
			buf.push_back(0); // exchange_mode
			AppendStringField(buf, "");
			AppendLE64(buf, 0);
			AppendLE64(buf, 0);
			AppendLE64(buf, 0);
			AppendLE64(buf, 0);
			buf.push_back(bad_bool ? 2 : 1); // background_ndv_sketch
			AppendStringField(buf, "env");
			AppendStringField(buf, "lbl");
			buf.push_back(static_cast<data_t>(StatementType::SELECT_STATEMENT));
			buf.push_back(1);
			buf.push_back(1);
			buf.push_back(static_cast<data_t>(StatementReturnType::QUERY_RESULT));
			AppendLE64(buf, 0);
			buf.push_back(0);   // always_require_rebind
			AppendLE64(buf, 0); // 0 read_databases
			if (bad_mod_mask) {
				AppendLE64(buf, 1);
				AppendStringField(buf, "main");
				AppendLE64(buf, 1);
				buf.push_back(0);            // no catalog_version
				AppendLE64(buf, 1ULL << 20); // invalid DatabaseModificationType bit
			} else {
				AppendLE64(buf, 0); // 0 modified_databases
			}
			AppendLE64(buf, 1);
			AppendStringField(buf, "c0");
			AppendLE64(buf, 1); // 1 type
			AppendLE64(buf, static_cast<uint64_t>(raw_type_payload.size()));
			buf.insert(buf.end(), raw_type_payload.begin(), raw_type_payload.end());
			return buf;
		};
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(make_corrupt_type_wire({}, false, true), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]", "DatabaseModificationType"});
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(make_corrupt_type_wire({}, true), local_profile, session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(make_corrupt_type_wire({}, false), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(make_corrupt_type_wire({0xFF, 0xFE, 0xFD}, false),
			                                               local_profile, session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});

		// Valid serialized LogicalType followed by one trailing byte triggers trailing-bytes check.
		MemoryStream type_stream;
		BinarySerializer serializer(type_stream);
		serializer.Begin();
		LogicalType(LogicalTypeId::INTEGER).Serialize(serializer);
		serializer.End();
		vector<data_t> type_with_trailing(type_stream.GetData(), type_stream.GetData() + type_stream.GetPosition());
		type_with_trailing.push_back(0x77);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(make_corrupt_type_wire(type_with_trailing, false),
			                                               local_profile, session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
	}

	// DecodeAndValidate: corrupted enum tags and mismatched metadata names/types counts.
	auto test_bad_envelope_enum = [&](const std::function<void(PlanEnvelope &)> &mutator) {
		auto env = sealed;
		mutator(env);
		const auto bytes = PlanEnvelopeCodec::Encode(env);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(bytes, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
	};
	test_bad_envelope_enum(
	    [](PlanEnvelope &e) { e.session_semantics.entries[0].source_kind = static_cast<SemanticSourceKind>(99); });
	test_bad_envelope_enum(
	    [](PlanEnvelope &e) { e.session_semantics.entries[0].worker_action = static_cast<SemanticWorkerAction>(99); });
	test_bad_envelope_enum([](PlanEnvelope &e) { e.query_settings.execution = static_cast<ExecutionMode>(99); });
	test_bad_envelope_enum(
	    [](PlanEnvelope &e) { e.query_settings.recursive_cte_mode = static_cast<RecursiveCTEMode>(99); });
	test_bad_envelope_enum(
	    [](PlanEnvelope &e) { e.query_settings.exchange_mode = static_cast<ExchangeTransportMode>(99); });
	test_bad_envelope_enum([](PlanEnvelope &e) { e.plan_metadata.statement_type = StatementType::ENUM_SIZE; });
	test_bad_envelope_enum(
	    [](PlanEnvelope &e) { e.plan_metadata.properties.return_type = static_cast<StatementReturnType>(99); });
	test_bad_envelope_enum([](PlanEnvelope &e) { e.plan_metadata.names.pop_back(); });
	test_bad_envelope_enum(
	    [](PlanEnvelope &e) { e.plan_metadata.collector_mode = PhysicalPlanCollectorMode::CUSTOM_COLLECTOR; });

	// DecodeAndValidate: checksum mismatch.
	{
		auto tampered = sealed;
		tampered.remaining_budget_ms += 1;
		// Do not recompute envelope_checksum.
		const auto bytes = PlanEnvelopeCodec::Encode(tampered);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(bytes, local_profile, session_id); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CHECKSUM_MISMATCH]"});
	}

	// DecodeAndValidate: valid checksum but missing required fields.
	{
		auto empty_qid = sealed;
		empty_qid.query_id.clear();
		empty_qid.envelope_checksum = empty_qid.ComputeEnvelopeChecksum();
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(empty_qid), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});
	}

	// DecodeAndValidate: worker_session_id mismatch -> WORKER_LOST / WORKER_SESSION_MISMATCH.
	{
		ExpectThrowsWithSubstrings<IOException>(
		    [&]() { (void)PlanEnvelopeCodec::DecodeAndValidate(valid_wire, local_profile, "other-session"); },
		    {"DuckSkein WORKER_LOST:", "[WORKER_SESSION_MISMATCH]"});
	}

	// DecodeAndValidate: outer IR version mismatch -> EXECUTION_PROFILE_MISMATCH / IR_VERSION_UNSUPPORTED.
	{
		auto bad_ir = sealed;
		bad_ir.ir_version = 42;
		bad_ir.envelope_checksum = bad_ir.ComputeEnvelopeChecksum();
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(bad_ir), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[IR_VERSION_UNSUPPORTED]"});
	}

	// DecodeAndValidate: ExecutionProfile build & capability mismatches.
	{
		auto bad_build = sealed;
		bad_build.execution_profile.duckdb_source_id = "0123456789";
		bad_build.envelope_checksum = bad_build.ComputeEnvelopeChecksum();
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(bad_build), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[DUCKDB_BUILD_MISMATCH]"});

		auto bad_cap = sealed;
		bad_cap.execution_profile.required_capabilities.push_back("UNSUPPORTED_SEAM");
		bad_cap.envelope_checksum = bad_cap.ComputeEnvelopeChecksum();
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(bad_cap), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein EXECUTION_PROFILE_MISMATCH:", "[REQUIRED_CAPABILITY_MISSING]"});
	}

	// DecodeAndValidate: frozen_environment_digest mismatch -> STRICT_DESERIALIZATION_REJECTED.
	{
		auto bad_env = sealed;
		bad_env.frozen_environment_digest = "0000000000000000000000000000000000000000000000000000000000000000";
		bad_env.envelope_checksum = bad_env.ComputeEnvelopeChecksum();
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() {
			    (void)PlanEnvelopeCodec::DecodeAndValidate(PlanEnvelopeCodec::Encode(bad_env), local_profile,
			                                               session_id);
		    },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CHECKSUM_MISMATCH]", "frozen_environment_digest"});
	}

	// RestoreAndVerifyPhysicalPlan: empty bytes, corrupt bytes, trailing bytes, and physical_plan_digest mismatch.
	worker.context->RunFunctionInTransaction([&]() {
		auto empty_plan = sealed;
		empty_plan.physical_plan_bytes.clear();
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(*worker.context, empty_plan); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[CORRUPT_ENVELOPE]"});

		auto corrupt_plan = sealed;
		corrupt_plan.physical_plan_bytes = {0xDE, 0xAD, 0xBE, 0xEF};
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(*worker.context, corrupt_plan); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[PHYSICAL_PLAN_DECODE_FAILED]"});

		auto trailing_plan = sealed;
		trailing_plan.physical_plan_bytes.push_back(0x99);
		ExpectThrowsWithSubstrings<SerializationException>(
		    [&]() { (void)PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(*worker.context, trailing_plan); },
		    {"DuckSkein STRICT_DESERIALIZATION_REJECTED:", "[PHYSICAL_PLAN_DECODE_FAILED]"});

		auto mismatched_digest = sealed;
		mismatched_digest.physical_plan_digest[0] = (mismatched_digest.physical_plan_digest[0] == 'a') ? 'b' : 'a';
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { (void)PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(*worker.context, mismatched_digest); },
		    {"DuckSkein PHYSICAL_PLAN_MISMATCH:", "[PHYSICAL_PLAN_MISMATCH]"});
	});
}

//===--------------------------------------------------------------------===//
// StatisticsCatalog, HLL Estimation, Skew & Bounded Sampling (DSK-OPT-009..014)
//===--------------------------------------------------------------------===//

TEST_CASE("StatisticsCatalog CRUD, skew factor, HLL NDV estimation, and bounded sampling", "[duckskein][statistics]") {
	StatisticsCatalog catalog;
	const ColumnStatsKey k1 {"orders", "snap-1", "customer_id"};
	const ColumnStatsKey k2 {"orders", "snap-1", "region"};
	const ColumnStatsKey k3 {"customers", "snap-1", "id"};
	REQUIRE(k1 == k1);
	REQUIRE(k1 != k2);
	REQUIRE(std::hash<ColumnStatsKey> {}(k1) == ColumnStatsKeyHash {}(k1));

	REQUIRE(catalog.Size() == 0);
	REQUIRE(!catalog.Lookup(k1).has_value());

	ColumnStatisticsEntry e1;
	e1.estimated_ndv = 500;
	e1.row_count = 10000;
	e1.max_frequency = 0.35;
	e1.is_skewed = true;
	e1.is_provisional = false;
	e1.source = "ANALYZE";

	REQUIRE(catalog.PutIfAbsent(k1, e1));
	REQUIRE(catalog.Size() == 1);
	auto found = catalog.Lookup(k1);
	REQUIRE(found.has_value());
	REQUIRE(found->estimated_ndv == 500);
	REQUIRE(found->source == "ANALYZE");

	// PutIfAbsent preserves earlier equally valid entry (design doc 02 §12).
	ColumnStatisticsEntry e1_later = e1;
	e1_later.estimated_ndv = 999;
	REQUIRE(!catalog.PutIfAbsent(k1, e1_later));
	REQUIRE(catalog.Lookup(k1)->estimated_ndv == 500);

	// Put replaces existing entry.
	catalog.Put(k1, e1_later);
	REQUIRE(catalog.Lookup(k1)->estimated_ndv == 999);

	catalog.Put(k2, e1);
	catalog.Put(k3, e1);
	REQUIRE(catalog.Size() == 3);
	REQUIRE(catalog.InvalidateTable("no_such_table") == 0);
	REQUIRE(catalog.InvalidateTable("orders") == 2);
	REQUIRE(catalog.Size() == 1);
	REQUIRE(!catalog.Lookup(k1).has_value());
	REQUIRE(catalog.Lookup(k3).has_value());

	catalog.Clear();
	REQUIRE(catalog.Size() == 0);

	// Bounded capacity LRU eviction and PutIfAbsentOrProvisional upgrade semantics.
	{
		StatisticsCatalog clamped_cat(0);
		REQUIRE(clamped_cat.MaxEntries() == 1);

		StatisticsCatalog lru_cat(3);
		const ColumnStatsKey a {"t1", "s1", "a"};
		const ColumnStatsKey b {"t1", "s1", "b"};
		const ColumnStatsKey c {"t2", "s1", "c"};
		const ColumnStatsKey d {"t3", "s1", "d"};

		lru_cat.Put(a, e1);
		lru_cat.Put(b, e1);
		lru_cat.Put(c, e1);
		REQUIRE(lru_cat.Size() == 3);
		// Touch 'a' so 'b' becomes least recently used and gets evicted on inserting 'd'.
		REQUIRE(lru_cat.Lookup(a).has_value());
		lru_cat.Put(d, e1);
		REQUIRE(lru_cat.Size() == 3);
		REQUIRE(lru_cat.Lookup(a).has_value());
		REQUIRE(!lru_cat.Lookup(b).has_value());
		REQUIRE(lru_cat.Lookup(c).has_value());
		REQUIRE(lru_cat.Lookup(d).has_value());
		// Secondary table index must reflect the eviction cleanly.
		REQUIRE(lru_cat.InvalidateTable("t1") == 1);
		REQUIRE(lru_cat.Size() == 2);

		// PutIfAbsentOrProvisional upgrades provisional entries but preserves non-provisional entries.
		ColumnStatisticsEntry prov_entry;
		prov_entry.is_provisional = true;
		prov_entry.estimated_ndv = 5;
		prov_entry.source = "PROVISIONAL";
		REQUIRE(lru_cat.PutIfAbsentOrProvisional(b, prov_entry));
		REQUIRE(lru_cat.Lookup(b)->is_provisional);
		// Another provisional entry must not overwrite it.
		REQUIRE(!lru_cat.PutIfAbsentOrProvisional(b, prov_entry));
		// A non-provisional entry upgrades it.
		ColumnStatisticsEntry final_entry;
		final_entry.is_provisional = false;
		final_entry.estimated_ndv = 42;
		final_entry.source = "BACKGROUND_SKETCH";
		REQUIRE(lru_cat.PutIfAbsentOrProvisional(b, final_entry));
		REQUIRE(!lru_cat.Lookup(b)->is_provisional);
		REQUIRE(lru_cat.Lookup(b)->estimated_ndv == 42);
		// Once non-provisional, another non-provisional entry does not overwrite it.
		ColumnStatisticsEntry later_entry = final_entry;
		later_entry.estimated_ndv = 99;
		REQUIRE(!lru_cat.PutIfAbsentOrProvisional(b, later_entry));
		REQUIRE(lru_cat.Lookup(b)->estimated_ndv == 42);
	}

	// ComputeSkewFactor: absent -> {1/max(1, W), true}; present -> {max(f_max, 1/W), is_provisional}.
	{
		const auto absent_w4 = StatisticsCatalog::ComputeSkewFactor(4, nullptr);
		REQUIRE(absent_w4.f_max == Approx(0.25));
		REQUIRE(absent_w4.uncertain == true);

		const auto absent_w0 = StatisticsCatalog::ComputeSkewFactor(0, nullptr);
		REQUIRE(absent_w0.f_max == Approx(1.0));
		REQUIRE(absent_w0.uncertain == true);

		ColumnStatisticsEntry skewed_entry;
		skewed_entry.max_frequency = 0.60;
		skewed_entry.is_provisional = false;
		const auto skewed_w4 = StatisticsCatalog::ComputeSkewFactor(4, &skewed_entry);
		REQUIRE(skewed_w4.f_max == Approx(0.60));
		REQUIRE(skewed_w4.uncertain == false);

		ColumnStatisticsEntry uniform_entry;
		uniform_entry.max_frequency = 0.05;
		uniform_entry.is_provisional = true;
		const auto uniform_w4 = StatisticsCatalog::ComputeSkewFactor(4, &uniform_entry);
		REQUIRE(uniform_w4.f_max == Approx(0.25));
		REQUIRE(uniform_w4.uncertain == true);

		// Defensive clamping of non-finite or out-of-range frequencies.
		ColumnStatisticsEntry invalid_entry;
		invalid_entry.max_frequency = std::numeric_limits<double>::quiet_NaN();
		REQUIRE(StatisticsCatalog::ComputeSkewFactor(4, &invalid_entry).f_max == Approx(0.25));
		invalid_entry.max_frequency = 5.0;
		REQUIRE(StatisticsCatalog::ComputeSkewFactor(4, &invalid_entry).f_max == Approx(1.0));
	}

	// EstimateNdvFromValues: empty, all-NULL, uniform distinct set, and skewed heavy-hitter set.
	{
		const auto empty_stats = StatisticsCatalog::EstimateNdvFromValues({});
		REQUIRE(empty_stats.row_count == 0);
		REQUIRE(empty_stats.estimated_ndv == 0);
		REQUIRE(empty_stats.null_fraction == Approx(0.0));
		REQUIRE(!empty_stats.is_skewed);

		const vector<Value> all_nulls(10, Value(LogicalType::INTEGER));
		const auto null_stats = StatisticsCatalog::EstimateNdvFromValues(all_nulls);
		REQUIRE(null_stats.row_count == 10);
		REQUIRE(null_stats.estimated_ndv == 0);
		REQUIRE(null_stats.null_fraction == Approx(1.0));
		REQUIRE(!null_stats.is_skewed);

		// 1000 distinct values: HLL(p=14) standard error is ~0.8%, verify within 5% of exact oracle 1000.
		vector<Value> distinct_vals;
		distinct_vals.reserve(1000);
		for (int32_t i = 0; i < 1000; i++) {
			distinct_vals.push_back(Value::INTEGER(i));
		}
		const auto distinct_stats = StatisticsCatalog::EstimateNdvFromValues(distinct_vals);
		REQUIRE(distinct_stats.row_count == 1000);
		REQUIRE(distinct_stats.null_fraction == Approx(0.0));
		REQUIRE(distinct_stats.estimated_ndv >= 950);
		REQUIRE(distinct_stats.estimated_ndv <= 1000);
		REQUIRE(distinct_stats.max_frequency == Approx(0.001));
		REQUIRE(!distinct_stats.is_skewed);
		REQUIRE(distinct_stats.heavy_hitters.empty());

		// Skewed values: 100 rows = 40x "hot_a", 20x "hot_b", 20x "hot_c", 10x NULL, 10x distinct cold keys.
		vector<Value> skewed_vals;
		for (int i = 0; i < 40; i++) {
			skewed_vals.push_back(Value("hot_a"));
		}
		for (int i = 0; i < 20; i++) {
			skewed_vals.push_back(Value("hot_b"));
		}
		for (int i = 0; i < 20; i++) {
			skewed_vals.push_back(Value("hot_c"));
		}
		for (int i = 0; i < 10; i++) {
			skewed_vals.push_back(Value(LogicalType::VARCHAR));
		}
		for (int i = 0; i < 10; i++) {
			skewed_vals.push_back(Value("cold_" + std::to_string(i)));
		}
		const auto skewed_stats = StatisticsCatalog::EstimateNdvFromValues(skewed_vals);
		REQUIRE(skewed_stats.row_count == 100);
		REQUIRE(skewed_stats.null_fraction == Approx(0.10));
		REQUIRE(skewed_stats.max_frequency == Approx(0.40));
		REQUIRE(skewed_stats.is_skewed);
		// Tie-breaking: hot_a (0.40), then hot_b (0.20) before hot_c (0.20) lexicographically.
		REQUIRE(skewed_stats.heavy_hitters.size() == 3);
		REQUIRE(skewed_stats.heavy_hitters[0].key_repr == "hot_a");
		REQUIRE(skewed_stats.heavy_hitters[0].frequency == Approx(0.40));
		REQUIRE(skewed_stats.heavy_hitters[1].key_repr == "hot_b");
		REQUIRE(skewed_stats.heavy_hitters[2].key_repr == "hot_c");

		// With worker_count = 8, threshold = max(0.05, 2.0/8) = 0.25 -> only hot_a (0.40) exceeds 0.25.
		const auto skewed_w8 = StatisticsCatalog::EstimateNdvFromValues(skewed_vals, 8);
		REQUIRE(skewed_w8.heavy_hitters.size() == 1);
		REQUIRE(skewed_w8.heavy_hitters[0].key_repr == "hot_a");

		// Canonical heavy-hitter key merging: -0.0/+0.0 (FLOAT & DOUBLE), NaN, and normalized INTERVALs.
		vector<Value> fp_zeros;
		for (int i = 0; i < 20; i++) {
			fp_zeros.push_back(Value::DOUBLE(-0.0));
			fp_zeros.push_back(Value::DOUBLE(0.0));
		}
		for (int i = 0; i < 60; i++) {
			fp_zeros.push_back(Value::DOUBLE(static_cast<double>(i + 1)));
		}
		const auto dbl_zero_stats = StatisticsCatalog::EstimateNdvFromValues(fp_zeros);
		REQUIRE(dbl_zero_stats.is_skewed);
		REQUIRE(dbl_zero_stats.heavy_hitters.size() == 1);
		REQUIRE(dbl_zero_stats.heavy_hitters[0].frequency == Approx(0.40));
		REQUIRE(dbl_zero_stats.max_frequency == Approx(0.40));

		vector<Value> flt_vals;
		for (int i = 0; i < 15; i++) {
			flt_vals.push_back(Value::FLOAT(-0.0f));
			flt_vals.push_back(Value::FLOAT(0.0f));
		}
		for (int i = 0; i < 10; i++) {
			flt_vals.push_back(Value::FLOAT(std::numeric_limits<float>::quiet_NaN()));
			flt_vals.push_back(Value::FLOAT(-std::numeric_limits<float>::quiet_NaN()));
		}
		for (int i = 0; i < 50; i++) {
			flt_vals.push_back(Value::FLOAT(static_cast<float>(i + 1)));
		}
		const auto flt_stats = StatisticsCatalog::EstimateNdvFromValues(flt_vals);
		REQUIRE(flt_stats.is_skewed);
		REQUIRE(flt_stats.heavy_hitters.size() == 2);
		REQUIRE(flt_stats.heavy_hitters[0].frequency == Approx(0.30));
		REQUIRE(flt_stats.heavy_hitters[1].frequency == Approx(0.20));

		vector<Value> interval_vals;
		for (int i = 0; i < 15; i++) {
			interval_vals.push_back(Value::INTERVAL(1, 0, 0));  // 1 month
			interval_vals.push_back(Value::INTERVAL(0, 30, 0)); // 30 days == 1 month
		}
		for (int i = 0; i < 10; i++) {
			interval_vals.push_back(Value::INTERVAL(0, 1, 0));                        // 1 day
			interval_vals.push_back(Value::INTERVAL(0, 0, Interval::MICROS_PER_DAY)); // 24 hours == 1 day
		}
		for (int i = 0; i < 50; i++) {
			interval_vals.push_back(Value::INTERVAL(0, 0, static_cast<int64_t>(i + 1) * Interval::MICROS_PER_SEC));
		}
		const auto iv_stats = StatisticsCatalog::EstimateNdvFromValues(interval_vals);
		REQUIRE(iv_stats.is_skewed);
		REQUIRE(iv_stats.heavy_hitters.size() == 2);
		REQUIRE(iv_stats.heavy_hitters[0].frequency == Approx(0.30));
		REQUIRE(iv_stats.heavy_hitters[1].frequency == Approx(0.20));

		// Bounded Space-Saving sketch detects heavy hitter accurately amidst 2000 distinct cold keys.
		vector<Value> high_card;
		high_card.reserve(3000);
		for (int32_t i = 0; i < 2000; i++) {
			high_card.push_back(Value("cold_" + std::to_string(i)));
		}
		for (int32_t i = 0; i < 1000; i++) {
			high_card.push_back(Value("whale_key"));
		}
		const auto hc_stats = StatisticsCatalog::EstimateNdvFromValues(high_card);
		REQUIRE(hc_stats.is_skewed);
		REQUIRE(hc_stats.heavy_hitters.size() == 1);
		REQUIRE(hc_stats.heavy_hitters[0].key_repr == "whale_key");
		REQUIRE(hc_stats.heavy_hitters[0].frequency == Approx(1000.0 / 3000.0).epsilon(0.02));
	}

	// SampleColumnStats against real DuckDB table (normal, static EXPLAIN, zero rows, zero budget, error target).
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE(!con.Query("CREATE TABLE sample_tbl (\"k\"\"col\" VARCHAR)")->HasError());
	REQUIRE(!con.Query("INSERT INTO sample_tbl VALUES "
	                   "('hot'), ('hot'), ('hot'), ('hot'), ('hot'), ('hot'), ('hot'), ('hot'), ('hot'), ('hot'), "
	                   "('c0'), ('c1'), ('c2'), ('c3'), ('c4'), ('c5'), ('c6'), ('c7'), ('c8'), ('c9'), "
	                   "('c10'), ('c11'), ('c12'), ('c13'), ('c14'), ('c15'), ('c16'), ('c17'), ('c18'), ('c19'), "
	                   "(NULL), (NULL)")
	             ->HasError());

	// Static EXPLAIN must NEVER sample (design doc 12 §8.3).
	const auto static_explain =
	    StatisticsCatalog::SampleColumnStats(*con.context, "sample_tbl", "k\"col", 100, 500, true);
	REQUIRE(static_explain.is_provisional);
	REQUIRE(static_explain.sampled_rows == 0);
	REQUIRE(static_explain.source == "PROVISIONAL");

	// Zero sample rows or zero budget skips sampling cleanly.
	const auto zero_rows = StatisticsCatalog::SampleColumnStats(*con.context, "sample_tbl", "k\"col", 0, 500, false);
	REQUIRE(zero_rows.is_provisional);
	REQUIRE(zero_rows.sampled_rows == 0);

	const auto zero_budget = StatisticsCatalog::SampleColumnStats(*con.context, "sample_tbl", "k\"col", 100, 0, false);
	REQUIRE(zero_budget.is_provisional);
	REQUIRE(zero_budget.sampled_rows == 0);

	// Empty table or column name throws INVALID_ARGUMENT.
	ExpectThrowsWithSubstrings<InvalidInputException>(
	    [&]() { (void)StatisticsCatalog::SampleColumnStats(*con.context, "", "k\"col", 10, 500, false); },
	    {"DuckSkein INVALID_ARGUMENT:", "[INVALID_SAMPLE_TARGET]"});

	// Normal bounded sampling returns HLL NDV, null_fraction, and heavy_hitters.
	const auto sampled = StatisticsCatalog::SampleColumnStats(*con.context, "sample_tbl", "k\"col", 100, 5000, false);
	REQUIRE(!sampled.is_provisional);
	REQUIRE(sampled.source == "SAMPLED");
	REQUIRE(sampled.sampled_rows == 32);
	REQUIRE(sampled.row_count == 32);
	REQUIRE(sampled.null_fraction == Approx(2.0 / 32.0));
	REQUIRE(sampled.estimated_ndv == 21);
	REQUIRE(sampled.max_frequency == Approx(10.0 / 32.0));
	REQUIRE(sampled.is_skewed);
	REQUIRE(sampled.heavy_hitters.size() == 1);
	REQUIRE(sampled.heavy_hitters[0].key_repr == "hot");

	// Qualified identifiers and worker_count threshold propagation work cleanly.
	const auto sampled_qualified =
	    StatisticsCatalog::SampleColumnStats(*con.context, "\"main\".\"sample_tbl\"", "k\"col", 100, 5000, false, 4);
	REQUIRE(!sampled_qualified.is_provisional);
	REQUIRE(sampled_qualified.sampled_rows == 32);
	// With worker_count = 4, threshold = max(0.05, 2.0/4) = 0.50 > 10/32 (0.3125), so not marked skewed.
	REQUIRE(!sampled_qualified.is_skewed);
	REQUIRE(sampled_qualified.heavy_hitters.empty());

	// Calling SampleColumnStats while caller holds context_lock and an active transaction never deadlocks or corrupts.
	con.context->RunFunctionInTransaction([&]() {
		const auto nested_sampled =
		    StatisticsCatalog::SampleColumnStats(*con.context, "main.sample_tbl", "k\"col", 100, 5000, false);
		REQUIRE(!nested_sampled.is_provisional);
		REQUIRE(nested_sampled.sampled_rows == 32);
	});
	REQUIRE(!con.Query("SELECT count(*) FROM sample_tbl")->HasError());

	// SQL injection and malformed qualified identifiers are strictly rejected without executing SQL.
	const vector<string> bad_table_targets = {
	    "sample_tbl; DROP TABLE sample_tbl",
	    "sample_tbl -- comment",
	    "sample_tbl /* comment */",
	    "(SELECT 1)",
	    "a..b",
	    ".sample_tbl",
	    "sample_tbl.",
	    "a.b.c.d",
	    "\"unterminated",
	    "\"\"",
	    "\"main\"extra",
	};
	for (const auto &bad_tbl : bad_table_targets) {
		INFO("Bad table_sql: " << bad_tbl);
		ExpectThrowsWithSubstrings<InvalidInputException>(
		    [&]() { (void)StatisticsCatalog::SampleColumnStats(*con.context, bad_tbl, "k\"col", 10, 500, false); },
		    {"DuckSkein INVALID_ARGUMENT:", "[INVALID_SAMPLE_TARGET]"});
	}
	// Verify sample_tbl survived all injection attempts intact.
	auto survived = con.Query("SELECT count(*) FROM sample_tbl");
	REQUIRE(!survived->HasError());
	REQUIRE(survived->Collection().GetValue(0, 0).GetValue<int64_t>() == 32);

	// Sampling runs with duckskein_execution = 'off' on an internal connection even when extension is loaded & forced.
	{
		DuckDB ext_db(nullptr);
		ExtensionLoader ext_loader(*ext_db.instance, "duckskein");
		DuckskeinExtension ext;
		ext.Load(ext_loader);
		Connection ext_con(ext_db);
		REQUIRE(!ext_con.Query("CREATE TABLE t_sample (v INT)")->HasError());
		REQUIRE(!ext_con.Query("INSERT INTO t_sample SELECT i % 5 FROM range(100) t(i)")->HasError());
		REQUIRE(!ext_con.Query("SET GLOBAL duckskein_execution = 'force'")->HasError());
		const auto ext_sampled =
		    StatisticsCatalog::SampleColumnStats(*ext_con.context, "t_sample", "v", 100, 5000, false);
		REQUIRE(!ext_sampled.is_provisional);
		REQUIRE(ext_sampled.sampled_rows == 100);
		REQUIRE(ext_sampled.estimated_ndv == 5);
	}

	// Tight budget_ms interrupts streaming scan promptly and marks the result provisional.
	{
		REQUIRE(!con.Query("CREATE VIEW slow_sample_view AS SELECT i FROM range(20000000) t(i)")->HasError());
		const auto timed_out =
		    StatisticsCatalog::SampleColumnStats(*con.context, "slow_sample_view", "i", 20000000, 1, false);
		REQUIRE(timed_out.is_provisional);
	}

	// Sampling error on nonexistent table degrades cleanly to provisional without failing planning.
	const auto missing_tbl =
	    StatisticsCatalog::SampleColumnStats(*con.context, "no_such_table_xyz", "col", 100, 5000, false);
	REQUIRE(missing_tbl.is_provisional);
	REQUIRE(missing_tbl.sampled_rows == 0);
	REQUIRE(missing_tbl.source == "PROVISIONAL");
}

//===--------------------------------------------------------------------===//
// BackgroundNdvSketcher Asynchronous Deduplicated Sketching (DSK-OPT-022)
//===--------------------------------------------------------------------===//

TEST_CASE("BackgroundNdvSketcher never blocks planning, deduplicates 8 concurrent misses, and recovers from errors",
          "[duckskein][statistics][background_ndv]") {
	StatisticsCatalog catalog;
	BackgroundNdvSketcher sketcher(catalog);
	const ColumnStatsKey hot_key {"lake_orders", "snap-42", "customer_id"};

	// 1. Disabled mode (duckskein_background_ndv_sketch = false) submits zero background jobs.
	{
		bool provisional = false;
		const auto res =
		    sketcher.LookupOrSchedule(hot_key, false, []() { return ColumnStatisticsEntry {}; }, provisional);
		REQUIRE(!res.has_value());
		REQUIRE(provisional == true);
		REQUIRE(sketcher.ScheduledJobCount() == 0);
		REQUIRE(sketcher.CompletedJobCount() == 0);
	}

	// 2. Null compute_fn does not schedule a job.
	{
		bool provisional = false;
		const auto res = sketcher.LookupOrSchedule(hot_key, true, nullptr, provisional);
		REQUIRE(!res.has_value());
		REQUIRE(provisional == true);
		REQUIRE(sketcher.ScheduledJobCount() == 0);
	}

	// 3. DSK-OPT-022: 8 concurrent identical first queries trigger exactly 1 deduplicated background job
	//    and return immediately with provisional=true; subsequent query hits cache with provisional=false.
	{
		std::mutex gate_mu;
		std::condition_variable gate_cv;
		bool job_entered = false;
		bool release_job = false;
		std::atomic<uint64_t> compute_invocations {0};

		auto gated_compute = [&]() -> ColumnStatisticsEntry {
			compute_invocations++;
			{
				std::unique_lock<std::mutex> lock(gate_mu);
				job_entered = true;
				gate_cv.notify_all();
				gate_cv.wait(lock, [&]() { return release_job; });
			}
			vector<Value> vals;
			vals.reserve(200);
			for (int32_t i = 0; i < 200; i++) {
				vals.push_back(Value::INTEGER(i % 50));
			}
			auto stats = StatisticsCatalog::EstimateNdvFromValues(vals);
			stats.source = "PROVISIONAL"; // BackgroundNdvSketcher promotes this to "BACKGROUND_SKETCH".
			return stats;
		};

		// Barrier synchronizing all 8 caller threads to contend on the exact same key.
		constexpr int NUM_CONCURRENT_QUERIES = 8;
		std::mutex start_mu;
		std::condition_variable start_cv;
		int ready_count = 0;
		bool go = false;
		std::atomic<int> miss_and_provisional_count {0};

		vector<std::thread> callers;
		callers.reserve(NUM_CONCURRENT_QUERIES);
		for (int t = 0; t < NUM_CONCURRENT_QUERIES; t++) {
			callers.emplace_back([&]() {
				{
					std::unique_lock<std::mutex> lock(start_mu);
					ready_count++;
					start_cv.notify_all();
					start_cv.wait(lock, [&]() { return go; });
				}
				bool provisional = false;
				auto res = sketcher.LookupOrSchedule(hot_key, true, gated_compute, provisional);
				if (!res.has_value() && provisional) {
					miss_and_provisional_count++;
				}
			});
		}
		{
			std::unique_lock<std::mutex> lock(start_mu);
			start_cv.wait(lock, [&]() { return ready_count == NUM_CONCURRENT_QUERIES; });
			go = true;
		}
		start_cv.notify_all();

		for (auto &th : callers) {
			th.join();
		}

		// All 8 foreground planning calls returned without blocking while background job is still gated!
		REQUIRE(miss_and_provisional_count.load() == NUM_CONCURRENT_QUERIES);

		// Wait deterministically for the single deduplicated background job to enter, then release it.
		{
			std::unique_lock<std::mutex> lock(gate_mu);
			gate_cv.wait(lock, [&]() { return job_entered; });
			REQUIRE(sketcher.ScheduledJobCount() == 1);
			release_job = true;
		}
		gate_cv.notify_all();
		sketcher.FlushForTests();

		REQUIRE(compute_invocations.load() == 1);
		REQUIRE(sketcher.ScheduledJobCount() == 1);
		REQUIRE(sketcher.CompletedJobCount() == 1);
		REQUIRE(sketcher.FailedJobCount() == 0);

		// Subsequent query hits catalog immediately with provisional=false and BACKGROUND_SKETCH source.
		bool provisional = true;
		const auto cached = sketcher.LookupOrSchedule(
		    hot_key, true,
		    [&]() -> ColumnStatisticsEntry {
			    compute_invocations++;
			    return ColumnStatisticsEntry {};
		    },
		    provisional);
		REQUIRE(cached.has_value());
		REQUIRE(provisional == false);
		REQUIRE(cached->is_provisional == false);
		REQUIRE(cached->source == "BACKGROUND_SKETCH");
		REQUIRE(cached->estimated_ndv == 50);
		REQUIRE(compute_invocations.load() == 1);
	}

	// 4. Failing background job increments FailedJobCount, clears in_flight, and permits later retry to succeed.
	{
		const ColumnStatsKey retry_key {"lake_orders", "snap-42", "region"};
		bool provisional = false;
		const auto first = sketcher.LookupOrSchedule(
		    retry_key, true,
		    []() -> ColumnStatisticsEntry { throw std::runtime_error("transient object store I/O error"); },
		    provisional);
		REQUIRE(!first.has_value());
		REQUIRE(provisional == true);
		sketcher.FlushForTests();

		REQUIRE(sketcher.FailedJobCount() == 1);
		REQUIRE(!catalog.Lookup(retry_key).has_value());

		const auto second = sketcher.LookupOrSchedule(
		    retry_key, true,
		    []() -> ColumnStatisticsEntry {
			    ColumnStatisticsEntry entry;
			    entry.estimated_ndv = 12;
			    entry.row_count = 1000;
			    entry.source = "BACKGROUND_SKETCH";
			    return entry;
		    },
		    provisional);
		REQUIRE(!second.has_value());
		REQUIRE(provisional == true);
		sketcher.FlushForTests();

		REQUIRE(sketcher.CompletedJobCount() == 2);
		bool hit_provisional = true;
		const auto hit = sketcher.LookupOrSchedule(retry_key, true, nullptr, hit_provisional);
		REQUIRE(hit.has_value());
		REQUIRE(hit_provisional == false);
		REQUIRE(hit->estimated_ndv == 12);
	}

	// 5. Bounded queue saturation never blocks foreground; Shutdown discards unstarted queued jobs and is idempotent.
	{
		StatisticsCatalog bounded_catalog;
		BackgroundNdvSketcher bounded_sketcher(bounded_catalog, 0); // clamped to 1

		std::mutex gate_mu;
		std::condition_variable gate_cv;
		bool active_entered = false;
		bool release_active = false;

		const ColumnStatsKey k_active {"t", "s", "c1"};
		const ColumnStatsKey k_queued {"t", "s", "c2"};
		const ColumnStatsKey k_dropped {"t", "s", "c3"};

		bool prov = false;
		(void)bounded_sketcher.LookupOrSchedule(
		    k_active, true,
		    [&]() -> ColumnStatisticsEntry {
			    std::unique_lock<std::mutex> lock(gate_mu);
			    active_entered = true;
			    gate_cv.notify_all();
			    gate_cv.wait(lock, [&]() { return release_active; });
			    return ColumnStatisticsEntry {};
		    },
		    prov);
		{
			std::unique_lock<std::mutex> lock(gate_mu);
			gate_cv.wait(lock, [&]() { return active_entered; });
		}

		// Queue capacity is 1: k_queued fits, k_dropped is dropped non-blockingly.
		(void)bounded_sketcher.LookupOrSchedule(k_queued, true, []() { return ColumnStatisticsEntry {}; }, prov);
		(void)bounded_sketcher.LookupOrSchedule(k_dropped, true, []() { return ColumnStatisticsEntry {}; }, prov);
		REQUIRE(bounded_sketcher.ScheduledJobCount() == 2);

		// Release active job from a helper thread while calling Shutdown() so k_queued is discarded cleanly.
		std::thread releaser([&]() {
			std::lock_guard<std::mutex> lock(gate_mu);
			release_active = true;
			gate_cv.notify_all();
		});
		bounded_sketcher.Shutdown();
		releaser.join();
		// Second Shutdown is a no-op; scheduling after Shutdown returns nullopt without starting threads.
		bounded_sketcher.Shutdown();
		const auto after_stop =
		    bounded_sketcher.LookupOrSchedule(k_dropped, true, []() { return ColumnStatisticsEntry {}; }, prov);
		REQUIRE(!after_stop.has_value());
		REQUIRE(prov == true);
	}

	// 6. Provisional compute_fn output never poisons catalog; existing provisional entry stays provisional until
	//    background refresh upgrades it to a non-provisional BACKGROUND_SKETCH entry.
	{
		const ColumnStatsKey prov_key {"lake_orders", "snap-42", "provisional_col"};
		bool provisional = false;
		const auto failed_res = sketcher.LookupOrSchedule(
		    prov_key, true,
		    []() -> ColumnStatisticsEntry {
			    ColumnStatisticsEntry entry;
			    entry.is_provisional = true;
			    entry.source = "PROVISIONAL";
			    return entry;
		    },
		    provisional);
		REQUIRE(!failed_res.has_value());
		REQUIRE(provisional == true);
		sketcher.FlushForTests();
		// Must count as failed and NOT install a poisoned entry into catalog.
		REQUIRE(sketcher.FailedJobCount() == 2);
		REQUIRE(!catalog.Lookup(prov_key).has_value());

		// Pre-populate a provisional entry in catalog: LookupOrSchedule must report out_provisional = true
		// and schedule a background upgrade.
		ColumnStatisticsEntry seed_prov;
		seed_prov.is_provisional = true;
		seed_prov.estimated_ndv = 3;
		seed_prov.source = "SAMPLED";
		catalog.Put(prov_key, seed_prov);

		bool prov_hit_flag = false;
		const auto prov_hit = sketcher.LookupOrSchedule(
		    prov_key, true,
		    []() -> ColumnStatisticsEntry {
			    ColumnStatisticsEntry upgraded;
			    upgraded.is_provisional = false;
			    upgraded.estimated_ndv = 77;
			    upgraded.row_count = 5000;
			    upgraded.source = "PROVISIONAL";
			    return upgraded;
		    },
		    prov_hit_flag);
		REQUIRE(prov_hit.has_value());
		REQUIRE(prov_hit->estimated_ndv == 3);
		REQUIRE(prov_hit_flag == true);
		sketcher.FlushForTests();

		bool upgraded_flag = true;
		const auto upgraded = sketcher.LookupOrSchedule(prov_key, true, nullptr, upgraded_flag);
		REQUIRE(upgraded.has_value());
		REQUIRE(upgraded_flag == false);
		REQUIRE(!upgraded->is_provisional);
		REQUIRE(upgraded->estimated_ndv == 77);
		REQUIRE(upgraded->source == "BACKGROUND_SKETCH");
	}

	// 7. Concurrent Shutdown() callers all block until the worker thread has completely exited (no UAF race).
	{
		StatisticsCatalog race_cat;
		BackgroundNdvSketcher race_sketcher(race_cat, 65536);
		const ColumnStatsKey race_key {"t_race", "s1", "c1"};

		std::mutex gate_mu;
		std::condition_variable gate_cv;
		bool job_entered = false;
		bool release_job = false;
		std::atomic<bool> job_finished {false};

		bool prov = false;
		(void)race_sketcher.LookupOrSchedule(
		    race_key, true,
		    [&]() -> ColumnStatisticsEntry {
			    {
				    std::unique_lock<std::mutex> lock(gate_mu);
				    job_entered = true;
				    gate_cv.notify_all();
				    gate_cv.wait(lock, [&]() { return release_job; });
			    }
			    job_finished.store(true);
			    return ColumnStatisticsEntry {};
		    },
		    prov);
		{
			std::unique_lock<std::mutex> lock(gate_mu);
			gate_cv.wait(lock, [&]() { return job_entered; });
		}

		// Launch Shutdown() on t1 first, wait deterministically until stopping == true (observed via a non-scheduled
		// probe), then launch concurrent Shutdown() on t2 so t2 enters the shutdown_cv wait path.
		std::atomic<bool> t1_done {false};
		std::atomic<bool> t2_done {false};
		std::atomic<bool> observed_premature_return {false};
		std::mutex entry_mu;
		std::condition_variable entry_cv;
		bool t1_entering = false;
		bool t2_entering = false;

		std::thread t1([&]() {
			{
				std::lock_guard<std::mutex> lock(entry_mu);
				t1_entering = true;
			}
			entry_cv.notify_all();
			race_sketcher.Shutdown();
			if (!job_finished.load()) {
				observed_premature_return.store(true);
			}
			t1_done.store(true);
		});
		{
			std::unique_lock<std::mutex> lock(entry_mu);
			entry_cv.wait(lock, [&]() { return t1_entering; });
		}

		// Deterministic probe: LookupOrSchedule stops incrementing ScheduledJobCount once t1 sets stopping = true.
		uint64_t probe_seq = 0;
		while (probe_seq < 65535) {
			const uint64_t before = race_sketcher.ScheduledJobCount();
			const ColumnStatsKey probe_key {"t_probe", "s1", "c_" + std::to_string(probe_seq++)};
			bool probe_prov = false;
			(void)race_sketcher.LookupOrSchedule(
			    probe_key, true, []() { return ColumnStatisticsEntry {}; }, probe_prov);
			if (race_sketcher.ScheduledJobCount() == before) {
				break;
			}
			std::this_thread::yield();
		}

		std::thread t2([&]() {
			{
				std::lock_guard<std::mutex> lock(entry_mu);
				t2_entering = true;
			}
			entry_cv.notify_all();
			race_sketcher.Shutdown();
			if (!job_finished.load()) {
				observed_premature_return.store(true);
			}
			t2_done.store(true);
		});

		{
			std::unique_lock<std::mutex> lock(entry_mu);
			entry_cv.wait(lock, [&]() { return t2_entering; });
		}
		for (int i = 0; i < 8; i++) {
			std::this_thread::yield();
		}
		// Neither Shutdown() caller may have returned while the worker job is still gated.
		REQUIRE(!t1_done.load());
		REQUIRE(!t2_done.load());

		{
			std::lock_guard<std::mutex> lock(gate_mu);
			release_job = true;
		}
		gate_cv.notify_all();

		t1.join();
		t2.join();
		REQUIRE(t1_done.load());
		REQUIRE(t2_done.load());
		REQUIRE(!observed_premature_return.load());
		REQUIRE(job_finished.load());
	}

	sketcher.Shutdown();
}

TEST_CASE("PR6: PlanSealContext reuse, cached wire bytes, wire_utils, and EXPLAIN frozen digest parity",
          "[duckskein][plan_ir]") {
	// 1. Common wire_utils: ConstBytesReadStream, ScopeExit, BytesToLowerHex, SafeChronoMilliseconds.
	{
		const data_t raw[] = {0x01, 0xAB, 0xCD, 0xEF};
		ConstBytesReadStream stream(raw, sizeof(raw));
		REQUIRE(stream.GetPosition() == 0);
		REQUIRE(stream.Remaining() == 4);

		data_t buf[2] = {0, 0};
		stream.ReadData(buf, 0);
		REQUIRE(stream.GetPosition() == 0);
		stream.ReadData(buf, 2);
		REQUIRE(buf[0] == 0x01);
		REQUIRE(buf[1] == 0xAB);
		REQUIRE(stream.GetPosition() == 2);
		REQUIRE(stream.Remaining() == 2);
		REQUIRE_THROWS_AS(stream.ReadData(buf, 3), SerializationException);

		REQUIRE(BytesToLowerHex(raw, sizeof(raw)) == "01abcdef");
		REQUIRE(BytesToLowerHex(string("\x00\x0f\xf0\xff", 4)) == "000ff0ff");
		REQUIRE(SafeChronoMilliseconds(42).count() == 42);
		REQUIRE(SafeChronoMilliseconds(NumericLimits<uint64_t>::Maximum()).count() == 1000000000000LL);

		int cleaned = 0;
		{
			ScopeExit guard([&]() { cleaned++; });
		}
		REQUIRE(cleaned == 1);
	}

	// 2. PlanSealContext reuses one validation ClientContext across multiple plans and emits exact wire bytes.
	{
		DuckDB coord_db(nullptr);
		DuckDB worker_db(nullptr);
		Connection coord(coord_db);
		Connection worker(worker_db);
		ExtensionLoader loader(*coord_db.instance, "duckskein");
		RegisterDuckSkeinInterface(loader);

		FrozenQuerySettings settings;
		settings.execution = ExecutionMode::FORCE;
		settings.cluster = "c_seal";
		settings.max_query_duration_ms = 60000;

		PlanSealContext seal_ctx(*coord.context, settings);
		REQUIRE(seal_ctx.GetEffectiveMaxPayloadBytes() == DEFAULT_MAX_START_PAYLOAD_BYTES);
		const string expected_env_digest =
		    PlanEnvelope::ComputeFrozenEnvironmentDigest(seal_ctx.GetSessionSemantics(), settings);
		REQUIRE(seal_ctx.GetFrozenEnvironmentDigest() == expected_env_digest);

		const vector<string> queries = {"SELECT 1 AS a", "SELECT 2 + 3 AS b", "SELECT 'ok' AS c"};
		for (idx_t i = 0; i < queries.size(); i++) {
			vector<data_t> wire_bytes;
			PlanEnvelope sealed;
			coord.context->RunFunctionInTransaction([&]() {
				auto planned = BuildPhysicalPlanForSQL(*coord.context, queries[i]);
				sealed = PlanEnvelopeCodec::SealFromPhysicalPlan(
				    seal_ctx, *coord.context, "q_reuse_" + std::to_string(i), "sess_reuse", static_cast<uint32_t>(i),
				    planned.plan->Root(), planned.metadata, 60000, &wire_bytes);
			});
			REQUIRE(!wire_bytes.empty());
			REQUIRE(wire_bytes == PlanEnvelopeCodec::Encode(sealed));
			REQUIRE(sealed.frozen_environment_digest == expected_env_digest);

			const auto decoded =
			    PlanEnvelopeCodec::DecodeAndValidate(wire_bytes, ExecutionProfile::CurrentLocal(), "sess_reuse");
			REQUIRE(decoded.physical_plan_digest == sealed.physical_plan_digest);
			REQUIRE(decoded.expected_pipeline_graph_digest == sealed.expected_pipeline_graph_digest);

			worker.context->RunFunctionInTransaction([&]() {
				auto restored = PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(*worker.context, decoded);
				REQUIRE(restored != nullptr);
			});
		}

		// 3. EXPLAIN (FORMAT duckskein_json) reports the exact same frozen_environment_digest as PlanEnvelope.
		const auto exp_res = coord.Query("EXPLAIN (FORMAT duckskein_json) SELECT 42 AS x");
		REQUIRE(!exp_res->HasError());
		auto exp_chunk = exp_res->Fetch();
		REQUIRE(exp_chunk != nullptr);
		REQUIRE(exp_chunk->size() >= 1);
		const string json_out = exp_chunk->GetValue(1, 0).ToString();
		const auto live_settings = ReadFrozenQuerySettings(*coord.context);
		const string live_env_digest = PlanEnvelope::ComputeFrozenEnvironmentDigest(
		    SessionSemanticsManifest::CaptureFromContext(*coord.context), live_settings);
		REQUIRE(json_out.find("\"frozen_environment_digest\":\"" + live_env_digest + "\"") != string::npos);
	}
}
