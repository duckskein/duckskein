#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckskein/config.hpp"

namespace duckdb {

class ClientContext;
class Connection;
class PhysicalOperator;
class PhysicalPlan;

namespace duckskein {

static constexpr uint32_t CURRENT_PLAN_IR_VERSION = 1U;
static constexpr uint64_t DEFAULT_MAX_START_PAYLOAD_BYTES = 16ULL * 1024ULL * 1024ULL;

// Semantic phase bitmask for SessionSemanticsEntry (design doc 12 section 9.3).
struct SemanticPhaseMask {
	static constexpr uint8_t BIND = 1U << 0;
	static constexpr uint8_t OPTIMIZE = 1U << 1;
	static constexpr uint8_t EXECUTE = 1U << 2;
	static constexpr uint8_t RESULT_CONVERSION = 1U << 3;
};

// Node-local execution compatibility identity recomputed from the installed DuckDB Core seams (design doc 06 §7).
struct ExecutionProfile {
	uint32_t ir_version = CURRENT_PLAN_IR_VERSION;
	string duckdb_source_id;
	string core_patch_set_id;
	// Sorted and deduplicated seam/capability identifiers.
	vector<string> required_capabilities;
	uint64_t max_start_payload_bytes = DEFAULT_MAX_START_PAYLOAD_BYTES;

	// Builds the execution profile of the running DuckDB Core + DuckSkein extension from CorePatchSet::Get().
	static ExecutionProfile CurrentLocal(bool include_tristate_commit = true);

	// Canonical 64-char lowercase hex SHA-256 digest with domain "DUCKSKEIN_EXECUTION_PROFILE".
	string ComputeProfileId() const;

	// Enforces design doc 06 §7.5 check order:
	//   IR_VERSION_UNSUPPORTED -> DUCKDB_BUILD_MISMATCH -> REQUIRED_CAPABILITY_MISSING -> EXECUTION_PROFILE_MISMATCH.
	void ValidateCompatibleWith(const ExecutionProfile &local) const;
};

enum class SemanticSourceKind : uint8_t {
	CORE_SETTING = 0,
	EXTENSION_SETTING = 1,
	STATEMENT_CONSTANT = 2,
	CLIENT_CONVERSION = 3
};

enum class SemanticWorkerAction : uint8_t { APPLY_AND_VERIFY = 0, ALREADY_BOUND_IN_PLAN = 1, COORDINATOR_ONLY = 2 };

// One normalized session semantic setting frozen at query begin (design doc 12 §9.3).
struct SessionSemanticsEntry {
	string semantic_id;
	SemanticSourceKind source_kind = SemanticSourceKind::CORE_SETTING;
	string canonical_type;
	string canonical_value;
	uint8_t phase_mask = 0;
	SemanticWorkerAction worker_action = SemanticWorkerAction::APPLY_AND_VERIFY;

	bool operator==(const SessionSemanticsEntry &other) const;
	bool operator!=(const SessionSemanticsEntry &other) const;
};

// Frozen manifest of SQL-affecting session settings shipped to Workers for strict apply-and-verify (doc 12 §9.3).
struct SessionSemanticsManifest {
	string duckdb_build_compatibility_id;
	// Strictly sorted by semantic_id with no duplicates.
	vector<SessionSemanticsEntry> entries;

	string ComputeDigest() const;

	// Captures the current SQL-affecting core settings and supported temporal extension settings from `context`.
	static SessionSemanticsManifest CaptureFromContext(ClientContext &context);

	// Applies every APPLY_AND_VERIFY entry to `context` in session scope, reads back and verifies.
	// Throws STRICT_DESERIALIZATION_REJECTED on unknown, malformed, incomplete, or mismatched entries.
	void ApplyAndVerifyOnWorker(ClientContext &context) const;
};

enum class FragmentPlacementKind : uint8_t { COORDINATOR = 0, WORKER_COHORT = 1 };

enum class ExchangeDistributionKind : uint8_t {
	HASH = 0,
	BROADCAST = 1,
	GATHER = 2,
	MERGE_GATHER = 3,
	RANGE = 4,
	SCATTER = 5,
	LOCAL = 6
};

enum class ExchangeMaterializationMode : uint8_t { DIRECT_STREAM = 0, LOCAL_WORKER = 1, SHARED_SPOOL = 2 };

// Static fragment topology entry carried in the sealed execution descriptor (design doc 06 §3.1).
struct FragmentDescriptor {
	uint32_t fragment_id = 0;
	FragmentPlacementKind placement = FragmentPlacementKind::WORKER_COHORT;
	uint32_t cohort_width = 1;
	vector<uint32_t> input_exchange_ids;
	vector<uint32_t> output_exchange_ids;
	string physical_outline;
	uint64_t estimated_rows = 0;
	uint64_t estimated_bytes = 0;
};

// Static producer-to-consumer Exchange edge contract (design doc 06 §3.1, §3.5).
struct ExchangeEdgeDescriptor {
	uint32_t exchange_id = 0;
	uint32_t producer_fragment_id = 0;
	uint32_t consumer_fragment_id = 0;
	ExchangeDistributionKind distribution = ExchangeDistributionKind::HASH;
	uint32_t partition_count = 1;
	ExchangeMaterializationMode materialization_mode = ExchangeMaterializationMode::DIRECT_STREAM;
	bool order_preserving = false;
	uint64_t estimated_bytes = 0;
};

// Concrete Worker assignment for one cohort position (design doc 06 §3.8, doc 12 §8.3).
struct WorkerPositionPlan {
	uint32_t worker_position = 0;
	string endpoint;
	string worker_session_id;
	vector<uint32_t> fragment_ids;
	string physical_plan_digest;
	string expected_pipeline_graph_digest;
};

// Immutable outer PlanEnvelope carrying the sealed Core physical operator graph and verification digests (doc 06 §3).
struct PlanEnvelope {
	uint32_t ir_version = CURRENT_PLAN_IR_VERSION;
	string query_id;
	string worker_session_id;
	uint32_t worker_position = 0;
	ExecutionProfile execution_profile;
	SessionSemanticsManifest session_semantics;
	FrozenQuerySettings query_settings;
	string frozen_environment_digest;
	PhysicalPlanStartMetadata plan_metadata;
	vector<data_t> physical_plan_bytes;
	string physical_plan_digest;
	string expected_pipeline_graph_digest;
	uint64_t remaining_budget_ms = 0;
	string envelope_checksum;

	// Canonical digest combining SessionSemanticsManifest, FrozenQuerySettings, and FORCE_SATURATION mode.
	static string ComputeFrozenEnvironmentDigest(const SessionSemanticsManifest &session_semantics,
	                                             const FrozenQuerySettings &query_settings);
	string ComputeFrozenEnvironmentDigest() const;

	// Canonical SHA-256 checksum over all semantic PlanEnvelope fields (excluding envelope_checksum itself).
	string ComputeEnvelopeChecksum() const;
};

// One-way sealed execution descriptor binding a PlanEnvelope to concrete Worker positions (design doc 06 §3.8).
struct SealedQueryExecutionDescriptor {
	string query_id;
	string execution_profile_id;
	string frozen_environment_digest;
	vector<FragmentDescriptor> fragments;
	vector<ExchangeEdgeDescriptor> exchanges;
	vector<WorkerPositionPlan> worker_positions;
	uint64_t remaining_budget_ms = 0;
	string descriptor_digest;

	string ComputeDescriptorDigest() const;
};

// Reusable per-query sealing context avoiding W x S throwaway validation connections and redundant session captures.
class PlanSealContext {
public:
	PlanSealContext(ClientContext &coordinator_ctx, const FrozenQuerySettings &settings,
	                uint64_t max_start_payload_bytes = DEFAULT_MAX_START_PAYLOAD_BYTES);
	~PlanSealContext();

	PlanSealContext(const PlanSealContext &) = delete;
	PlanSealContext &operator=(const PlanSealContext &) = delete;

	const ExecutionProfile &GetExecutionProfile() const {
		return execution_profile;
	}
	const SessionSemanticsManifest &GetSessionSemantics() const {
		return session_semantics;
	}
	const FrozenQuerySettings &GetQuerySettings() const {
		return query_settings;
	}
	const string &GetFrozenEnvironmentDigest() const {
		return frozen_environment_digest;
	}
	uint64_t GetEffectiveMaxPayloadBytes() const {
		return effective_max_payload_bytes;
	}
	ClientContext &GetValidationContext();

private:
	unique_ptr<Connection> validation_con;
	ExecutionProfile execution_profile;
	SessionSemanticsManifest session_semantics;
	FrozenQuerySettings query_settings;
	string frozen_environment_digest;
	uint64_t effective_max_payload_bytes = DEFAULT_MAX_START_PAYLOAD_BYTES;
};

// Seals, wire-encodes, validates, and strictly restores PlanEnvelope payloads across Coordinator and Workers.
class PlanEnvelopeCodec {
public:
	// Seals using a reusable PlanSealContext (one validation ClientContext per query) and optionally returns wire
	// bytes in the same pass so dispatch never re-builds or re-hashes the PlanEnvelope.
	static PlanEnvelope SealFromPhysicalPlan(PlanSealContext &seal_ctx, ClientContext &coordinator_ctx,
	                                         const string &query_id, const string &worker_session_id, uint32_t position,
	                                         const PhysicalOperator &root, const PhysicalPlanStartMetadata &metadata,
	                                         uint64_t remaining_budget_ms, vector<data_t> *out_wire_bytes = nullptr);

	// Convenience overload creating a single-use PlanSealContext around SealFromPhysicalPlan.
	static PlanEnvelope SealFromPhysicalPlan(ClientContext &coordinator_ctx, const string &query_id,
	                                         const string &worker_session_id, uint32_t position,
	                                         const PhysicalOperator &root, const PhysicalPlanStartMetadata &metadata,
	                                         const FrozenQuerySettings &settings, uint64_t remaining_budget_ms,
	                                         uint64_t max_start_payload_bytes = DEFAULT_MAX_START_PAYLOAD_BYTES,
	                                         vector<data_t> *out_wire_bytes = nullptr);

	// Bounded little-endian binary wire encoding prefixed with magic "DSKP" and wire format version.
	static vector<data_t> Encode(const PlanEnvelope &envelope);

	// Decodes and validates a wire PlanEnvelope per design doc 06 §7.5:
	//   payload size -> magic/format/truncation -> checksum -> worker_session_id -> ExecutionProfile ->
	//   settings & frozen_environment_digest.
	static PlanEnvelope DecodeAndValidate(const vector<data_t> &wire_bytes, const ExecutionProfile &local_profile,
	                                      const string &expected_worker_session_id);

	// Restores the physical operator graph via PhysicalPlanCodec::Deserialize without Binder/Optimizer/Planner,
	// recomputes physical_plan_digest, and throws PHYSICAL_PLAN_MISMATCH on any divergence.
	static unique_ptr<PhysicalPlan> RestoreAndVerifyPhysicalPlan(ClientContext &worker_ctx,
	                                                             const PlanEnvelope &envelope);
};

} // namespace duckskein
} // namespace duckdb
