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
		decoded.session_semantics.Apply(ctx);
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
			AppendLE64(buf, 0); // 0 session settings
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
