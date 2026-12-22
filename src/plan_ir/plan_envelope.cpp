#include "duckskein/plan_ir/plan_envelope.hpp"

#include "duckskein/common/wire_utils.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/enums/pipeline_dependency_mode.hpp"
#include "duckdb/common/enums/set_scope.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/pipeline_graph_view.hpp"
#include "duckskein/core_seam_manifest.hpp"
#include "duckskein/error.hpp"

#include <algorithm>
#include <cstring>

namespace duckdb {
namespace duckskein {

namespace {

static constexpr char ENVELOPE_WIRE_MAGIC[4] = {'D', 'S', 'K', 'P'};
static constexpr uint32_t ENVELOPE_WIRE_VERSION = 1U;
static constexpr const char *TRISTATE_COMMIT_SEAM = "PROVIDER_TRISTATE_COMMIT";
static constexpr const char *VALIDATION_CHECKPOINT_KEY = "duckskein_validation_checkpoint";

// Hard decode guards preventing untrusted lengths from causing runaway allocations.
static constexpr idx_t MAX_DECODE_VECTOR_ENTRIES = 1ULL << 16;

static constexpr uint64_t VALID_MODIFICATION_TYPE_MASK =
    DatabaseModificationType::INSERT_DATA | DatabaseModificationType::DELETE_DATA |
    DatabaseModificationType::UPDATE_DATA | DatabaseModificationType::ALTER_TABLE |
    DatabaseModificationType::CREATE_CATALOG_ENTRY | DatabaseModificationType::DROP_CATALOG_ENTRY |
    DatabaseModificationType::SEQUENCE | DatabaseModificationType::CREATE_INDEX;

// Bounded little-endian binary writer shared by canonical digest generation and wire encoding.
class ByteWriter {
public:
	void Reserve(idx_t capacity) {
		buffer.reserve(capacity);
	}

	void WriteU8(uint8_t value) {
		buffer.push_back(static_cast<data_t>(value));
	}

	void WriteBool(bool value) {
		WriteU8(value ? 1U : 0U);
	}

	void WriteU32(uint32_t value) {
		for (idx_t shift = 0; shift < 32; shift += 8) {
			buffer.push_back(static_cast<data_t>((value >> shift) & 0xFFU));
		}
	}

	void WriteU64(uint64_t value) {
		for (idx_t shift = 0; shift < 64; shift += 8) {
			buffer.push_back(static_cast<data_t>((value >> shift) & 0xFFULL));
		}
	}

	void WriteRaw(const void *ptr, idx_t len) {
		if (len == 0) {
			return;
		}
		const auto *bytes = reinterpret_cast<const data_t *>(ptr);
		buffer.insert(buffer.end(), bytes, bytes + len);
	}

	void WriteBytes(const vector<data_t> &bytes) {
		WriteU64(static_cast<uint64_t>(bytes.size()));
		WriteRaw(bytes.data(), bytes.size());
	}

	void WriteString(const string &value) {
		WriteU64(static_cast<uint64_t>(value.size()));
		WriteRaw(value.data(), value.size());
	}

	void WriteLogicalType(const LogicalType &type) {
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		type.Serialize(serializer);
		serializer.End();
		WriteU64(static_cast<uint64_t>(stream.GetPosition()));
		WriteRaw(stream.GetData(), stream.GetPosition());
	}

	vector<data_t> TakeBytes() {
		return std::move(buffer);
	}

	const vector<data_t> &Bytes() const {
		return buffer;
	}

private:
	vector<data_t> buffer;
};

// Zero-allocation wire-size counter sharing exact framing logic with ByteWriter.
class ByteSizeCounter {
public:
	void WriteU8(uint8_t) {
		total_size += 1;
	}

	void WriteBool(bool) {
		total_size += 1;
	}

	void WriteU32(uint32_t) {
		total_size += 4;
	}

	void WriteU64(uint64_t) {
		total_size += 8;
	}

	void WriteRaw(const void *, idx_t len) {
		total_size += len;
	}

	void WriteBytes(const vector<data_t> &bytes) {
		total_size += sizeof(uint64_t) + bytes.size();
	}

	void WriteString(const string &value) {
		total_size += sizeof(uint64_t) + value.size();
	}

	void WriteLogicalType(const LogicalType &type) {
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		type.Serialize(serializer);
		serializer.End();
		total_size += sizeof(uint64_t) + stream.GetPosition();
	}

	idx_t Size() const {
		return total_size;
	}

private:
	idx_t total_size = 0;
};

// Bounds-checked little-endian binary reader for PlanEnvelope wire frames.
class ByteReader {
public:
	explicit ByteReader(const vector<data_t> &data_p) : data(data_p), offset(0) {
	}

	idx_t Remaining() const {
		return data.size() - offset;
	}

	uint8_t ReadU8(const char *field_name) {
		RequireBytes(1, field_name);
		return static_cast<uint8_t>(data[offset++]);
	}

	bool ReadBool(const char *field_name) {
		const uint8_t raw = ReadU8(field_name);
		if (raw > 1U) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			                    StringUtil::Format("invalid boolean byte %u for field '%s'", raw, field_name));
		}
		return raw == 1U;
	}

	uint32_t ReadU32(const char *field_name) {
		RequireBytes(4, field_name);
		uint32_t value = 0;
		for (idx_t i = 0; i < 4; i++) {
			value |= static_cast<uint32_t>(data[offset + i]) << (i * 8U);
		}
		offset += 4;
		return value;
	}

	uint64_t ReadU64(const char *field_name) {
		RequireBytes(8, field_name);
		uint64_t value = 0;
		for (idx_t i = 0; i < 8; i++) {
			value |= static_cast<uint64_t>(data[offset + i]) << (i * 8U);
		}
		offset += 8;
		return value;
	}

	idx_t ReadCount(const char *field_name, idx_t min_bytes_per_entry = 1) {
		const uint64_t count = ReadU64(field_name);
		if (count > MAX_DECODE_VECTOR_ENTRIES) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			    StringUtil::Format("entry count %llu exceeds decode limit for field '%s'", count, field_name));
		}
		const uint64_t effective_min = min_bytes_per_entry == 0 ? 1ULL : static_cast<uint64_t>(min_bytes_per_entry);
		// Verify wire bytes can hold `count` entries before callers reserve vector storage.
		RequireBytes(count * effective_min, field_name);
		return static_cast<idx_t>(count);
	}

	string ReadString(const char *field_name) {
		const uint64_t len = ReadU64(field_name);
		RequireBytes(len, field_name);
		string value(reinterpret_cast<const char *>(data.data() + offset), static_cast<size_t>(len));
		offset += static_cast<idx_t>(len);
		return value;
	}

	vector<data_t> ReadBytes(const char *field_name) {
		const uint64_t len = ReadU64(field_name);
		RequireBytes(len, field_name);
		vector<data_t> value(data.begin() + static_cast<std::ptrdiff_t>(offset),
		                     data.begin() + static_cast<std::ptrdiff_t>(offset + len));
		offset += static_cast<idx_t>(len);
		return value;
	}

	LogicalType ReadLogicalType(const char *field_name) {
		const uint64_t len = ReadU64(field_name);
		RequireBytes(len, field_name);
		if (len == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			                    StringUtil::Format("empty LogicalType payload for field '%s'", field_name));
		}
		ConstBytesReadStream stream(data.data() + offset, static_cast<idx_t>(len));
		offset += static_cast<idx_t>(len);
		LogicalType result;
		try {
			BinaryDeserializer deserializer(stream);
			deserializer.SetMaxNestingLevel(MAX_WIRE_NESTING_LEVEL);
			deserializer.Begin();
			result = LogicalType::Deserialize(deserializer);
			deserializer.End();
		} catch (const std::exception &ex) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			    StringUtil::Format("failed to decode LogicalType field '%s': %s", field_name, ex.what()));
		}
		if (stream.GetPosition() != static_cast<idx_t>(len)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			                    StringUtil::Format("trailing bytes in LogicalType field '%s'", field_name));
		}
		return result;
	}

private:
	void RequireBytes(uint64_t needed, const char *field_name) const {
		if (needed > Remaining()) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			    StringUtil::Format("truncated envelope while reading '%s': needed %llu bytes, %llu remaining",
			                       field_name, needed, static_cast<uint64_t>(Remaining())));
		}
	}

	const vector<data_t> &data;
	idx_t offset;
};

static string ComputeLocalBuildCompatibilityId() {
	const auto &core = CorePatchSet::Get();
	ByteWriter writer;
	writer.WriteString(core.source_id);
	writer.WriteString(core.core_patch_set_id);
	return ComputeSha256Hex("DUCKSKEIN_BUILD_COMPAT_ID", writer.Bytes().data(), writer.Bytes().size());
}

static vector<string> NormalizeCapabilities(const vector<string> &caps) {
	vector<string> normalized = caps;
	std::sort(normalized.begin(), normalized.end());
	normalized.erase(std::unique(normalized.begin(), normalized.end()), normalized.end());
	return normalized;
}

static uint64_t EncodeModificationType(DatabaseModificationType mods) {
	uint64_t mask = 0;
	if (mods.InsertData()) {
		mask |= DatabaseModificationType::INSERT_DATA;
	}
	if (mods.DeleteData()) {
		mask |= DatabaseModificationType::DELETE_DATA;
	}
	if (mods.UpdateData()) {
		mask |= DatabaseModificationType::UPDATE_DATA;
	}
	if (mods.AlterTable()) {
		mask |= DatabaseModificationType::ALTER_TABLE;
	}
	if (mods.CreateCatalogEntry()) {
		mask |= DatabaseModificationType::CREATE_CATALOG_ENTRY;
	}
	if (mods.DropCatalogEntry()) {
		mask |= DatabaseModificationType::DROP_CATALOG_ENTRY;
	}
	if (mods.Sequence()) {
		mask |= DatabaseModificationType::SEQUENCE;
	}
	if (mods.CreateIndex()) {
		mask |= DatabaseModificationType::CREATE_INDEX;
	}
	return mask;
}

template <class WRITER>
static void WriteCatalogIdentity(WRITER &writer, const StatementProperties::CatalogIdentity &identity) {
	writer.WriteU64(static_cast<uint64_t>(identity.catalog_oid));
	const bool has_version = identity.catalog_version.IsValid();
	writer.WriteBool(has_version);
	if (has_version) {
		writer.WriteU64(static_cast<uint64_t>(identity.catalog_version.GetIndex()));
	}
}

template <class WRITER>
static void WritePlanMetadataCanonical(WRITER &writer, const PhysicalPlanStartMetadata &metadata) {
	writer.WriteString(metadata.query_label);
	writer.WriteU8(static_cast<uint8_t>(metadata.statement_type));
	writer.WriteBool(metadata.properties.requires_valid_transaction);
	writer.WriteBool(metadata.properties.bound_all_parameters);
	writer.WriteU8(static_cast<uint8_t>(metadata.properties.return_type));
	writer.WriteU64(static_cast<uint64_t>(metadata.properties.parameter_count));
	writer.WriteBool(metadata.properties.always_require_rebind);

	// Sort database maps deterministically so checksums and wire frames are canonical across hash-table orderings.
	vector<pair<string, StatementProperties::CatalogIdentity>> sorted_reads;
	sorted_reads.reserve(metadata.properties.read_databases.size());
	for (const auto &entry : metadata.properties.read_databases) {
		sorted_reads.emplace_back(entry.first.GetIdentifierName(), entry.second);
	}
	std::sort(sorted_reads.begin(), sorted_reads.end(), [](const auto &lhs, const auto &rhs) {
		const auto lhs_lower = StringUtil::Lower(lhs.first);
		const auto rhs_lower = StringUtil::Lower(rhs.first);
		if (lhs_lower != rhs_lower) {
			return lhs_lower < rhs_lower;
		}
		return lhs.first < rhs.first;
	});
	writer.WriteU64(static_cast<uint64_t>(sorted_reads.size()));
	for (const auto &entry : sorted_reads) {
		writer.WriteString(entry.first);
		WriteCatalogIdentity(writer, entry.second);
	}

	vector<pair<string, StatementProperties::ModificationInfo>> sorted_mods;
	sorted_mods.reserve(metadata.properties.modified_databases.size());
	for (const auto &entry : metadata.properties.modified_databases) {
		sorted_mods.emplace_back(entry.first.GetIdentifierName(), entry.second);
	}
	std::sort(sorted_mods.begin(), sorted_mods.end(), [](const auto &lhs, const auto &rhs) {
		const auto lhs_lower = StringUtil::Lower(lhs.first);
		const auto rhs_lower = StringUtil::Lower(rhs.first);
		if (lhs_lower != rhs_lower) {
			return lhs_lower < rhs_lower;
		}
		return lhs.first < rhs.first;
	});
	writer.WriteU64(static_cast<uint64_t>(sorted_mods.size()));
	for (const auto &entry : sorted_mods) {
		writer.WriteString(entry.first);
		WriteCatalogIdentity(writer, entry.second.identity);
		writer.WriteU64(EncodeModificationType(entry.second.modifications));
	}

	writer.WriteU64(static_cast<uint64_t>(metadata.names.size()));
	for (const auto &name : metadata.names) {
		writer.WriteString(name);
	}
	writer.WriteU64(static_cast<uint64_t>(metadata.types.size()));
	for (const auto &type : metadata.types) {
		writer.WriteLogicalType(type);
	}
	writer.WriteU8(static_cast<uint8_t>(metadata.collector_mode));
}

template <class WRITER>
static void WritePlanEnvelope(WRITER &writer, const PlanEnvelope &envelope) {
	writer.WriteRaw(ENVELOPE_WIRE_MAGIC, sizeof(ENVELOPE_WIRE_MAGIC));
	writer.WriteU32(ENVELOPE_WIRE_VERSION);
	writer.WriteU32(envelope.ir_version);
	writer.WriteString(envelope.query_id);
	writer.WriteString(envelope.worker_session_id);
	writer.WriteU32(envelope.worker_position);

	// ExecutionProfile
	writer.WriteU32(envelope.execution_profile.ir_version);
	writer.WriteString(envelope.execution_profile.duckdb_source_id);
	writer.WriteString(envelope.execution_profile.core_patch_set_id);
	writer.WriteU64(envelope.execution_profile.max_start_payload_bytes);
	writer.WriteU64(static_cast<uint64_t>(envelope.execution_profile.required_capabilities.size()));
	for (const auto &cap : envelope.execution_profile.required_capabilities) {
		writer.WriteString(cap);
	}

	// SessionSemanticsManifest
	writer.WriteString(envelope.session_semantics.duckdb_build_compatibility_id);
	writer.WriteU64(static_cast<uint64_t>(envelope.session_semantics.entries.size()));
	for (const auto &entry : envelope.session_semantics.entries) {
		writer.WriteString(entry.semantic_id);
		writer.WriteU8(static_cast<uint8_t>(entry.source_kind));
		writer.WriteString(entry.canonical_type);
		writer.WriteString(entry.canonical_value);
		writer.WriteU8(entry.phase_mask);
		writer.WriteU8(static_cast<uint8_t>(entry.worker_action));
	}

	// FrozenQuerySettings (all 17 connection-scoped fields)
	const auto &s = envelope.query_settings;
	writer.WriteU8(static_cast<uint8_t>(s.execution));
	writer.WriteString(s.cluster);
	writer.WriteU64(s.max_query_duration_ms);
	writer.WriteU64(s.owner_loss_timeout_ms);
	writer.WriteU64(s.planning_sample_rows);
	writer.WriteU64(s.planning_sample_budget_ms);
	writer.WriteU64(s.partitions_per_worker);
	writer.WriteU8(static_cast<uint8_t>(s.recursive_cte_mode));
	writer.WriteU64(s.recursive_assumed_rounds);
	writer.WriteU64(s.exchange_credit_bytes);
	writer.WriteU8(static_cast<uint8_t>(s.exchange_mode));
	writer.WriteString(s.exchange_spool_uri);
	writer.WriteU64(s.race_delay_ms);
	writer.WriteU64(s.race_min_rows);
	writer.WriteU64(s.race_max_rows);
	writer.WriteU64(s.query_retries);
	writer.WriteBool(s.background_ndv_sketch);

	writer.WriteString(envelope.frozen_environment_digest);
	WritePlanMetadataCanonical(writer, envelope.plan_metadata);
	writer.WriteBytes(envelope.physical_plan_bytes);
	writer.WriteString(envelope.physical_plan_digest);
	writer.WriteString(envelope.expected_pipeline_graph_digest);
	writer.WriteU64(envelope.remaining_budget_ms);
	writer.WriteString(envelope.envelope_checksum);
}

static idx_t EncodedWireSize(const PlanEnvelope &envelope) {
	ByteSizeCounter counter;
	WritePlanEnvelope(counter, envelope);
	return counter.Size();
}

static bool ParseStrictBoolSetting(const SessionSemanticsEntry &entry) {
	if (entry.canonical_type != "BOOLEAN") {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_TYPE_MISMATCH",
		                    StringUtil::Format("setting '%s' requires BOOLEAN canonical_type, got '%s'",
		                                       entry.semantic_id, entry.canonical_type));
	}
	if (entry.canonical_value == "true") {
		return true;
	}
	if (entry.canonical_value == "false") {
		return false;
	}
	ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_INVALID_VALUE",
	                    StringUtil::Format("setting '%s' requires canonical boolean 'true' or 'false', got '%s'",
	                                       entry.semantic_id, entry.canonical_value));
}

static void RequireVarcharSettingType(const SessionSemanticsEntry &entry) {
	if (entry.canonical_type != "VARCHAR") {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_TYPE_MISMATCH",
		                    StringUtil::Format("setting '%s' requires VARCHAR canonical_type, got '%s'",
		                                       entry.semantic_id, entry.canonical_type));
	}
}

static void VerifyReadbackMatches(const string &semantic_id, const string &expected, const string &actual) {
	if (actual != expected) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_READBACK_MISMATCH",
		                    StringUtil::Format("setting '%s' readback mismatch: expected '%s', got '%s'", semantic_id,
		                                       expected, actual));
	}
}

// Captures the deterministic PipelineGraphView digest on the validation copy and stops before task scheduling.
class ValidationCheckpointState final : public ClientContextState {
public:
	PipelineBuildCheckpointAction OnPipelinesBuilt(ClientContext &context, const PipelineGraphView &view) override {
		(void)context;
		captured_digest = view.ComputeDigest();
		checkpoint_invoked = true;
		return PipelineBuildCheckpointAction::STOP;
	}

	string captured_digest;
	bool checkpoint_invoked = false;
};

static const vector<string> &RequiredCoreSemanticIds() {
	static const vector<string> REQUIRED_IDS = {
	    "default_collation",
	    "default_null_order",
	    "default_order",
	    "disable_timestamptz_casts",
	    "ieee_floating_point_ops",
	    "integer_division",
	    "preserve_insertion_order",
	    "scalar_subquery_error_on_multiple_rows",
	};
	return REQUIRED_IDS;
}

static bool IsExecutionAppliedCoreSemantic(const string &semantic_id) {
	return semantic_id == "default_null_order" || semantic_id == "default_order" ||
	       semantic_id == "disable_timestamptz_casts" || semantic_id == "ieee_floating_point_ops" ||
	       semantic_id == "integer_division" || semantic_id == "preserve_insertion_order" ||
	       semantic_id == "scalar_subquery_error_on_multiple_rows";
}

static bool IsSupportedTemporalExtensionSemantic(const string &semantic_id) {
	return semantic_id == "calendar" || semantic_id == "timezone";
}

static void ApplyAndVerifyExtensionVarcharSetting(ClientContext &context, const SessionSemanticsEntry &entry,
                                                  const char *option_name) {
	RequireVarcharSettingType(entry);
	ExtensionOption ext_opt;
	if (!DBConfig::GetConfig(context).TryGetExtensionOption(option_name, ext_opt) || !ext_opt.setting_index.IsValid()) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_UNAVAILABLE",
		    StringUtil::Format("worker does not provide required extension setting '%s'", entry.semantic_id));
	}
	Value target_value(entry.canonical_value);
	try {
		if (ext_opt.set_function) {
			ext_opt.set_function(context, SetScope::SESSION, target_value);
		}
		if (ext_opt.info) {
			ext_opt.info->OnSet(context, SetScope::SESSION, target_value, false);
		}
	} catch (const std::exception &ex) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_INVALID_VALUE",
		                    StringUtil::Format("invalid value '%s' for setting '%s': %s", entry.canonical_value,
		                                       entry.semantic_id, ex.what()));
	}
	Settings::Set(context, ext_opt.setting_index.GetIndex(), SetScope::SESSION, std::move(target_value));
	Value actual_val;
	if (!context.TryGetCurrentSetting(option_name, actual_val) || actual_val.IsNull()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_READBACK_MISMATCH",
		                    StringUtil::Format("failed to read back setting '%s' after apply", entry.semantic_id));
	}
	VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual_val.ToString());
}

} // namespace

//===--------------------------------------------------------------------===//
// ExecutionProfile
//===--------------------------------------------------------------------===//

ExecutionProfile ExecutionProfile::CurrentLocal(bool include_tristate_commit) {
	const auto &core = CorePatchSet::Get();
	ExecutionProfile profile;
	profile.ir_version = CURRENT_PLAN_IR_VERSION;
	profile.duckdb_source_id = core.source_id;
	profile.core_patch_set_id = core.core_patch_set_id;
	profile.max_start_payload_bytes = DEFAULT_MAX_START_PAYLOAD_BYTES;

	for (const auto &seam : core.seams) {
		if (!include_tristate_commit && seam.seam_name == TRISTATE_COMMIT_SEAM) {
			continue;
		}
		profile.required_capabilities.push_back(seam.seam_name);
	}
	profile.required_capabilities = NormalizeCapabilities(profile.required_capabilities);
	return profile;
}

string ExecutionProfile::ComputeProfileId() const {
	const auto normalized_caps = NormalizeCapabilities(required_capabilities);
	ByteWriter writer;
	writer.WriteU32(ir_version);
	writer.WriteString(duckdb_source_id);
	writer.WriteString(core_patch_set_id);
	writer.WriteU64(max_start_payload_bytes);
	writer.WriteU64(static_cast<uint64_t>(normalized_caps.size()));
	for (const auto &cap : normalized_caps) {
		writer.WriteString(cap);
	}
	return ComputeSha256Hex("DUCKSKEIN_EXECUTION_PROFILE", writer.Bytes().data(), writer.Bytes().size());
}

void ExecutionProfile::ValidateCompatibleWith(const ExecutionProfile &local) const {
	// Strict check order per design doc 06 §7.5:
	// 1) IR version, 2) DuckDB Core build + patch set, 3) required capabilities, 4) full profile ID.
	if (ir_version == 0 || ir_version != local.ir_version) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "IR_VERSION_UNSUPPORTED",
		                    StringUtil::Format("envelope ir_version %u is incompatible with local ir_version %u",
		                                       ir_version, local.ir_version));
	}
	if (duckdb_source_id.empty() || duckdb_source_id != local.duckdb_source_id || core_patch_set_id.empty() ||
	    core_patch_set_id != local.core_patch_set_id) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "DUCKDB_BUILD_MISMATCH",
		                    StringUtil::Format("envelope build (%s/%s) does not match local build (%s/%s)",
		                                       duckdb_source_id, core_patch_set_id, local.duckdb_source_id,
		                                       local.core_patch_set_id));
	}

	unordered_set<string> local_caps(local.required_capabilities.begin(), local.required_capabilities.end());
	vector<string> missing_caps;
	for (const auto &cap : NormalizeCapabilities(required_capabilities)) {
		if (local_caps.find(cap) == local_caps.end()) {
			missing_caps.push_back(cap);
		}
	}
	if (!missing_caps.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "REQUIRED_CAPABILITY_MISSING",
		                    StringUtil::Format("local worker lacks required capability(ies): %s",
		                                       StringUtil::Join(missing_caps, ", ")));
	}

	const auto expected_id = ComputeProfileId();
	const auto local_id = local.ComputeProfileId();
	if (expected_id != local_id) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "EXECUTION_PROFILE_MISMATCH",
		    StringUtil::Format("envelope execution_profile_id %s differs from local %s", expected_id, local_id));
	}
}

//===--------------------------------------------------------------------===//
// SessionSemanticsManifest
//===--------------------------------------------------------------------===//

bool SessionSemanticsEntry::operator==(const SessionSemanticsEntry &other) const {
	return semantic_id == other.semantic_id && source_kind == other.source_kind &&
	       canonical_type == other.canonical_type && canonical_value == other.canonical_value &&
	       phase_mask == other.phase_mask && worker_action == other.worker_action;
}

bool SessionSemanticsEntry::operator!=(const SessionSemanticsEntry &other) const {
	return !(*this == other);
}

string SessionSemanticsManifest::ComputeDigest() const {
	ByteWriter writer;
	writer.WriteString(duckdb_build_compatibility_id);
	writer.WriteU64(static_cast<uint64_t>(entries.size()));
	for (const auto &entry : entries) {
		writer.WriteString(entry.semantic_id);
		writer.WriteU8(static_cast<uint8_t>(entry.source_kind));
		writer.WriteString(entry.canonical_type);
		writer.WriteString(entry.canonical_value);
		writer.WriteU8(entry.phase_mask);
		writer.WriteU8(static_cast<uint8_t>(entry.worker_action));
	}
	return ComputeSha256Hex("DUCKSKEIN_SESSION_SEMANTICS", writer.Bytes().data(), writer.Bytes().size());
}

SessionSemanticsManifest SessionSemanticsManifest::CaptureFromContext(ClientContext &context) {
	SessionSemanticsManifest manifest;
	manifest.duckdb_build_compatibility_id = ComputeLocalBuildCompatibilityId();

	const auto default_collation = Settings::Get<DefaultCollationSetting>(context);
	const auto default_null_order = EnumUtil::ToChars(Settings::Get<DefaultNullOrderSetting>(context));
	const auto default_order = EnumUtil::ToChars(Settings::Get<DefaultOrderSetting>(context));
	const auto disable_tz_casts =
	    Settings::Get<DisableTimestamptzCastsSetting>(context) ? string("true") : string("false");
	const auto ieee_fp = Settings::Get<IeeeFloatingPointOpsSetting>(context) ? string("true") : string("false");
	const auto integer_div = Settings::Get<IntegerDivisionSetting>(context) ? string("true") : string("false");
	const auto preserve_order =
	    Settings::Get<PreserveInsertionOrderSetting>(context) ? string("true") : string("false");
	const auto scalar_subquery_err =
	    Settings::Get<ScalarSubqueryErrorOnMultipleRowsSetting>(context) ? string("true") : string("false");

	manifest.entries = {
	    {"default_collation", SemanticSourceKind::CORE_SETTING, "VARCHAR", default_collation,
	     static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::ALREADY_BOUND_IN_PLAN},
	    {"default_null_order", SemanticSourceKind::CORE_SETTING, "VARCHAR", default_null_order,
	     static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::APPLY_AND_VERIFY},
	    {"default_order", SemanticSourceKind::CORE_SETTING, "VARCHAR", default_order,
	     static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::APPLY_AND_VERIFY},
	    {"disable_timestamptz_casts", SemanticSourceKind::CORE_SETTING, "BOOLEAN", disable_tz_casts,
	     static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::APPLY_AND_VERIFY},
	    {"ieee_floating_point_ops", SemanticSourceKind::CORE_SETTING, "BOOLEAN", ieee_fp,
	     static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::APPLY_AND_VERIFY},
	    {"integer_division", SemanticSourceKind::CORE_SETTING, "BOOLEAN", integer_div,
	     static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::APPLY_AND_VERIFY},
	    {"preserve_insertion_order", SemanticSourceKind::CORE_SETTING, "BOOLEAN", preserve_order,
	     static_cast<uint8_t>(SemanticPhaseMask::OPTIMIZE | SemanticPhaseMask::EXECUTE),
	     SemanticWorkerAction::APPLY_AND_VERIFY},
	    {"scalar_subquery_error_on_multiple_rows", SemanticSourceKind::CORE_SETTING, "BOOLEAN", scalar_subquery_err,
	     SemanticPhaseMask::EXECUTE, SemanticWorkerAction::APPLY_AND_VERIFY},
	};

	// Capture ICU temporal extension settings whenever registered on this DatabaseInstance.
	const auto &db_config = DBConfig::GetConfig(context);
	Value cal_val;
	if (db_config.HasExtensionOption("Calendar") && context.TryGetCurrentSetting("Calendar", cal_val) &&
	    !cal_val.IsNull()) {
		manifest.entries.push_back({"calendar", SemanticSourceKind::EXTENSION_SETTING, "VARCHAR", cal_val.ToString(),
		                            static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
		                            SemanticWorkerAction::APPLY_AND_VERIFY});
	}
	Value tz_val;
	if (db_config.HasExtensionOption("TimeZone") && context.TryGetCurrentSetting("TimeZone", tz_val) &&
	    !tz_val.IsNull()) {
		manifest.entries.push_back({"timezone", SemanticSourceKind::EXTENSION_SETTING, "VARCHAR", tz_val.ToString(),
		                            static_cast<uint8_t>(SemanticPhaseMask::BIND | SemanticPhaseMask::EXECUTE),
		                            SemanticWorkerAction::APPLY_AND_VERIFY});
	}

	// Entries are emitted strictly sorted by semantic_id (design doc 12 §9.3).
	std::sort(manifest.entries.begin(), manifest.entries.end(),
	          [](const SessionSemanticsEntry &lhs, const SessionSemanticsEntry &rhs) {
		          return lhs.semantic_id < rhs.semantic_id;
	          });
	return manifest;
}

void SessionSemanticsManifest::ApplyAndVerifyOnWorker(ClientContext &context) const {
	const auto local_compat_id = ComputeLocalBuildCompatibilityId();
	if (duckdb_build_compatibility_id != local_compat_id) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_BUILD_MISMATCH",
		                    StringUtil::Format("manifest build compatibility id '%s' does not match local '%s'",
		                                       duckdb_build_compatibility_id, local_compat_id));
	}
	if (entries.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_MALFORMED",
		                    "session semantics manifest must not be empty");
	}

	unordered_set<string> seen_ids;
	string previous_id;
	for (idx_t i = 0; i < entries.size(); i++) {
		const auto &entry = entries[i];
		if (entry.semantic_id.empty() || entry.canonical_type.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_MALFORMED",
			                    "session semantics entry has empty semantic_id or canonical_type");
		}
		if (i > 0 && entry.semantic_id <= previous_id) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_MALFORMED",
			                    StringUtil::Format("session semantics entries must be strictly sorted without "
			                                       "duplicates ('%s' after '%s')",
			                                       entry.semantic_id, previous_id));
		}
		previous_id = entry.semantic_id;
		seen_ids.insert(entry.semantic_id);

		if (static_cast<uint8_t>(entry.source_kind) > static_cast<uint8_t>(SemanticSourceKind::CLIENT_CONVERSION) ||
		    static_cast<uint8_t>(entry.worker_action) > static_cast<uint8_t>(SemanticWorkerAction::COORDINATOR_ONLY)) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_MALFORMED",
			    StringUtil::Format("invalid source_kind or worker_action on setting '%s'", entry.semantic_id));
		}

		// Prevent forged manifests from downgrading execution-applied settings to COORDINATOR_ONLY/ALREADY_BOUND.
		if (IsExecutionAppliedCoreSemantic(entry.semantic_id)) {
			if (entry.worker_action != SemanticWorkerAction::APPLY_AND_VERIFY ||
			    entry.source_kind != SemanticSourceKind::CORE_SETTING) {
				ThrowDuckSkeinError(
				    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "INVALID_SESSION_SEMANTIC_ACTION",
				    StringUtil::Format("core execution setting '%s' requires CORE_SETTING + APPLY_AND_VERIFY",
				                       entry.semantic_id));
			}
		} else if (IsSupportedTemporalExtensionSemantic(entry.semantic_id)) {
			if (entry.worker_action != SemanticWorkerAction::APPLY_AND_VERIFY ||
			    entry.source_kind != SemanticSourceKind::EXTENSION_SETTING) {
				ThrowDuckSkeinError(
				    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "INVALID_SESSION_SEMANTIC_ACTION",
				    StringUtil::Format("temporal extension setting '%s' requires EXTENSION_SETTING + APPLY_AND_VERIFY",
				                       entry.semantic_id));
			}
			const char *option_name = (entry.semantic_id == "timezone") ? "TimeZone" : "Calendar";
			ApplyAndVerifyExtensionVarcharSetting(context, entry, option_name);
			continue;
		}

		if (entry.worker_action == SemanticWorkerAction::COORDINATOR_ONLY) {
			continue;
		}
		if (entry.worker_action == SemanticWorkerAction::ALREADY_BOUND_IN_PLAN) {
			if (entry.semantic_id == "default_collation") {
				RequireVarcharSettingType(entry);
			}
			continue;
		}

		if (entry.source_kind != SemanticSourceKind::CORE_SETTING) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "UNKNOWN_SESSION_SEMANTIC",
			    StringUtil::Format("unsupported non-core APPLY_AND_VERIFY setting '%s'", entry.semantic_id));
		}

		if (entry.semantic_id == "default_order") {
			RequireVarcharSettingType(entry);
			if (entry.canonical_value != "ASCENDING" && entry.canonical_value != "DESCENDING") {
				ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED,
				                    "SESSION_SEMANTICS_INVALID_VALUE",
				                    StringUtil::Format("invalid default_order value '%s'", entry.canonical_value));
			}
			Settings::Set<DefaultOrderSetting>(context, SetScope::SESSION, Value(entry.canonical_value));
			const string actual = EnumUtil::ToChars(Settings::Get<DefaultOrderSetting>(context));
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else if (entry.semantic_id == "default_null_order") {
			RequireVarcharSettingType(entry);
			if (entry.canonical_value != "NULLS_FIRST" && entry.canonical_value != "NULLS_LAST" &&
			    entry.canonical_value != "NULLS_FIRST_ON_ASC_LAST_ON_DESC" &&
			    entry.canonical_value != "NULLS_LAST_ON_ASC_FIRST_ON_DESC") {
				ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED,
				                    "SESSION_SEMANTICS_INVALID_VALUE",
				                    StringUtil::Format("invalid default_null_order value '%s'", entry.canonical_value));
			}
			Settings::Set<DefaultNullOrderSetting>(context, SetScope::SESSION, Value(entry.canonical_value));
			const string actual = EnumUtil::ToChars(Settings::Get<DefaultNullOrderSetting>(context));
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else if (entry.semantic_id == "disable_timestamptz_casts") {
			const bool parsed = ParseStrictBoolSetting(entry);
			Settings::Set<DisableTimestamptzCastsSetting>(context, SetScope::SESSION, Value::BOOLEAN(parsed));
			const string actual = Settings::Get<DisableTimestamptzCastsSetting>(context) ? "true" : "false";
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else if (entry.semantic_id == "preserve_insertion_order") {
			const bool parsed = ParseStrictBoolSetting(entry);
			Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(parsed));
			const string actual = Settings::Get<PreserveInsertionOrderSetting>(context) ? "true" : "false";
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else if (entry.semantic_id == "integer_division") {
			const bool parsed = ParseStrictBoolSetting(entry);
			Settings::Set<IntegerDivisionSetting>(context, SetScope::SESSION, Value::BOOLEAN(parsed));
			const string actual = Settings::Get<IntegerDivisionSetting>(context) ? "true" : "false";
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else if (entry.semantic_id == "scalar_subquery_error_on_multiple_rows") {
			const bool parsed = ParseStrictBoolSetting(entry);
			Settings::Set<ScalarSubqueryErrorOnMultipleRowsSetting>(context, SetScope::SESSION, Value::BOOLEAN(parsed));
			const string actual = Settings::Get<ScalarSubqueryErrorOnMultipleRowsSetting>(context) ? "true" : "false";
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else if (entry.semantic_id == "ieee_floating_point_ops") {
			const bool parsed = ParseStrictBoolSetting(entry);
			Settings::Set<IeeeFloatingPointOpsSetting>(context, SetScope::SESSION, Value::BOOLEAN(parsed));
			const string actual = Settings::Get<IeeeFloatingPointOpsSetting>(context) ? "true" : "false";
			VerifyReadbackMatches(entry.semantic_id, entry.canonical_value, actual);
		} else {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "UNKNOWN_SESSION_SEMANTIC",
			    StringUtil::Format("unknown required APPLY_AND_VERIFY setting '%s'", entry.semantic_id));
		}
	}

	vector<string> missing_required;
	for (const auto &required_id : RequiredCoreSemanticIds()) {
		if (seen_ids.find(required_id) == seen_ids.end()) {
			missing_required.push_back(required_id);
		}
	}
	const auto &db_config = DBConfig::GetConfig(context);
	if (db_config.HasExtensionOption("Calendar") && seen_ids.find("calendar") == seen_ids.end()) {
		missing_required.push_back("calendar");
	}
	if (db_config.HasExtensionOption("TimeZone") && seen_ids.find("timezone") == seen_ids.end()) {
		missing_required.push_back("timezone");
	}
	if (!missing_required.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "SESSION_SEMANTICS_INCOMPLETE",
		                    StringUtil::Format("session semantics manifest omits required setting(s): %s",
		                                       StringUtil::Join(missing_required, ", ")));
	}
}

//===--------------------------------------------------------------------===//
// PlanEnvelope & SealedQueryExecutionDescriptor
//===--------------------------------------------------------------------===//

string PlanEnvelope::ComputeFrozenEnvironmentDigest(const SessionSemanticsManifest &session_semantics_p,
                                                    const FrozenQuerySettings &query_settings_p) {
	ByteWriter writer;
	writer.WriteString(session_semantics_p.ComputeDigest());
	writer.WriteString(query_settings_p.ToCanonicalString());
	writer.WriteString(EnumUtil::ToChars(PipelineDependencyMode::FORCE_SATURATION));
	return ComputeSha256Hex("DUCKSKEIN_FROZEN_ENVIRONMENT", writer.Bytes().data(), writer.Bytes().size());
}

string PlanEnvelope::ComputeFrozenEnvironmentDigest() const {
	return ComputeFrozenEnvironmentDigest(session_semantics, query_settings);
}

string PlanEnvelope::ComputeEnvelopeChecksum() const {
	ByteWriter writer;
	writer.WriteU32(ir_version);
	writer.WriteString(query_id);
	writer.WriteString(worker_session_id);
	writer.WriteU32(worker_position);
	writer.WriteString(execution_profile.ComputeProfileId());
	writer.WriteString(session_semantics.ComputeDigest());
	writer.WriteString(query_settings.ToCanonicalString());
	writer.WriteString(frozen_environment_digest);
	WritePlanMetadataCanonical(writer, plan_metadata);
	writer.WriteBytes(physical_plan_bytes);
	writer.WriteString(physical_plan_digest);
	writer.WriteString(expected_pipeline_graph_digest);
	writer.WriteU64(remaining_budget_ms);
	return ComputeSha256Hex("DUCKSKEIN_PLAN_ENVELOPE", writer.Bytes().data(), writer.Bytes().size());
}

string SealedQueryExecutionDescriptor::ComputeDescriptorDigest() const {
	ByteWriter writer;
	writer.WriteString(query_id);
	writer.WriteString(execution_profile_id);
	writer.WriteString(frozen_environment_digest);
	writer.WriteU64(remaining_budget_ms);

	writer.WriteU64(static_cast<uint64_t>(fragments.size()));
	for (const auto &frag : fragments) {
		writer.WriteU32(frag.fragment_id);
		writer.WriteU8(static_cast<uint8_t>(frag.placement));
		writer.WriteU32(frag.cohort_width);
		writer.WriteU64(static_cast<uint64_t>(frag.input_exchange_ids.size()));
		for (const uint32_t ex_id : frag.input_exchange_ids) {
			writer.WriteU32(ex_id);
		}
		writer.WriteU64(static_cast<uint64_t>(frag.output_exchange_ids.size()));
		for (const uint32_t ex_id : frag.output_exchange_ids) {
			writer.WriteU32(ex_id);
		}
		writer.WriteString(frag.physical_outline);
		writer.WriteU64(frag.estimated_rows);
		writer.WriteU64(frag.estimated_bytes);
	}

	writer.WriteU64(static_cast<uint64_t>(exchanges.size()));
	for (const auto &edge : exchanges) {
		writer.WriteU32(edge.exchange_id);
		writer.WriteU32(edge.producer_fragment_id);
		writer.WriteU32(edge.consumer_fragment_id);
		writer.WriteU8(static_cast<uint8_t>(edge.distribution));
		writer.WriteU32(edge.partition_count);
		writer.WriteU8(static_cast<uint8_t>(edge.materialization_mode));
		writer.WriteBool(edge.order_preserving);
		writer.WriteU64(edge.estimated_bytes);
	}

	writer.WriteU64(static_cast<uint64_t>(worker_positions.size()));
	for (const auto &pos : worker_positions) {
		writer.WriteU32(pos.worker_position);
		writer.WriteString(pos.endpoint);
		writer.WriteString(pos.worker_session_id);
		writer.WriteU64(static_cast<uint64_t>(pos.fragment_ids.size()));
		for (const uint32_t frag_id : pos.fragment_ids) {
			writer.WriteU32(frag_id);
		}
		writer.WriteString(pos.physical_plan_digest);
		writer.WriteString(pos.expected_pipeline_graph_digest);
	}

	return ComputeSha256Hex("DUCKSKEIN_SEALED_DESCRIPTOR", writer.Bytes().data(), writer.Bytes().size());
}

//===--------------------------------------------------------------------===//
// PlanSealContext & PlanEnvelopeCodec
//===--------------------------------------------------------------------===//

PlanSealContext::PlanSealContext(ClientContext &coordinator_ctx, const FrozenQuerySettings &settings,
                                 uint64_t max_start_payload_bytes)
    : execution_profile(ExecutionProfile::CurrentLocal()),
      session_semantics(SessionSemanticsManifest::CaptureFromContext(coordinator_ctx)), query_settings(settings) {
	query_settings.Validate();
	// Preserve the node-local ExecutionProfile intact so stricter per-call payload caps remain compatible with Workers.
	effective_max_payload_bytes = std::min(max_start_payload_bytes, execution_profile.max_start_payload_bytes);
	frozen_environment_digest = PlanEnvelope::ComputeFrozenEnvironmentDigest(session_semantics, query_settings);

	validation_con = make_uniq<Connection>(Connection::CreateInternal(*coordinator_ctx.db));
	auto &validation_ctx = *validation_con->context;
	session_semantics.ApplyAndVerifyOnWorker(validation_ctx);
	Settings::Set<PipelineDependencyModeSetting>(validation_ctx, SetScope::SESSION,
	                                             Value(EnumUtil::ToChars(PipelineDependencyMode::FORCE_SATURATION)));
}

PlanSealContext::~PlanSealContext() = default;

ClientContext &PlanSealContext::GetValidationContext() {
	return *validation_con->context;
}

PlanEnvelope PlanEnvelopeCodec::SealFromPhysicalPlan(PlanSealContext &seal_ctx, ClientContext &coordinator_ctx,
                                                     const string &query_id, const string &worker_session_id,
                                                     uint32_t position, const PhysicalOperator &root,
                                                     const PhysicalPlanStartMetadata &metadata,
                                                     uint64_t remaining_budget_ms, vector<data_t> *out_wire_bytes) {
	if (query_id.empty() || worker_session_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_ENVELOPE_IDENTITY",
		                    "query_id and worker_session_id must be non-empty when sealing a PlanEnvelope");
	}
	if (metadata.names.size() != metadata.types.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_PLAN_METADATA",
		                    StringUtil::Format("plan metadata column names (%llu) and types (%llu) counts differ",
		                                       static_cast<uint64_t>(metadata.names.size()),
		                                       static_cast<uint64_t>(metadata.types.size())));
	}
	if (metadata.collector_mode == PhysicalPlanCollectorMode::CUSTOM_COLLECTOR) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNSERIALIZABLE_COLLECTOR_MODE",
		                    "CUSTOM_COLLECTOR function pointers cannot be serialized into a PlanEnvelope");
	}

	const uint64_t effective_max_payload_bytes = seal_ctx.GetEffectiveMaxPayloadBytes();

	PlanEnvelope envelope;
	envelope.ir_version = CURRENT_PLAN_IR_VERSION;
	envelope.query_id = query_id;
	envelope.worker_session_id = worker_session_id;
	envelope.worker_position = position;
	envelope.execution_profile = seal_ctx.GetExecutionProfile();
	envelope.session_semantics = seal_ctx.GetSessionSemantics();
	envelope.query_settings = seal_ctx.GetQuerySettings();
	envelope.frozen_environment_digest = seal_ctx.GetFrozenEnvironmentDigest();
	envelope.plan_metadata = metadata;
	envelope.remaining_budget_ms = remaining_budget_ms;

	// Core Seam #4: serialize the selected physical operator graph and record its static digest as 64-char lowercase
	// hex.
	MemoryStream plan_stream;
	PhysicalPlanCodec::Serialize(coordinator_ctx, root, plan_stream);
	if (plan_stream.GetPosition() > effective_max_payload_bytes) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::PLAN_START_PAYLOAD_TOO_LARGE, "PLAN_START_PAYLOAD_TOO_LARGE",
		    StringUtil::Format("encoded physical plan size (%llu bytes) exceeds max_start_payload_bytes (%llu bytes)",
		                       static_cast<uint64_t>(plan_stream.GetPosition()), effective_max_payload_bytes));
	}
	envelope.physical_plan_bytes.assign(plan_stream.GetData(), plan_stream.GetData() + plan_stream.GetPosition());
	envelope.physical_plan_digest = BytesToLowerHex(PhysicalPlanCodec::Digest(coordinator_ctx, root));

	// Core Seams #1, #2, #5: validate restoration on the reusable isolated ClientContext with FORCE_SATURATION and
	// capture expected_pipeline_graph_digest at OnPipelinesBuilt(STOP) with zero scheduled tasks.
	auto &validation_ctx = seal_ctx.GetValidationContext();
	auto checkpoint = make_shared_ptr<ValidationCheckpointState>();
	validation_ctx.registered_state->Insert(VALIDATION_CHECKPOINT_KEY, checkpoint);
	ScopeExit remove_checkpoint([&]() { validation_ctx.registered_state->Remove(VALIDATION_CHECKPOINT_KEY); });

	PhysicalPlanStartRequest validation_request;
	validation_request.metadata = metadata;
	validation_request.metadata.query_label = "duckskein_validation:" + query_id;
	validation_request.retain_result = false;
	validation_request.plan_factory = [&envelope](ClientContext &ctx) {
		return RestoreAndVerifyPhysicalPlan(ctx, envelope);
	};

	auto validation_result = validation_ctx.ExecutePhysicalPlan(std::move(validation_request));

	if (!checkpoint->checkpoint_invoked || checkpoint->captured_digest.empty()) {
		const string detail =
		    validation_result && validation_result->HasError() ? validation_result->GetError() : "no checkpoint hit";
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "VALIDATION_COPY_FAILED",
		                    StringUtil::Format("validation copy failed before pipeline checkpoint: %s", detail));
	}

	envelope.expected_pipeline_graph_digest = checkpoint->captured_digest;
	envelope.envelope_checksum = envelope.ComputeEnvelopeChecksum();

	const idx_t wire_size = EncodedWireSize(envelope);
	if (wire_size > effective_max_payload_bytes) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::PLAN_START_PAYLOAD_TOO_LARGE, "PLAN_START_PAYLOAD_TOO_LARGE",
		    StringUtil::Format("encoded PlanEnvelope size (%llu bytes) exceeds max_start_payload_bytes (%llu bytes)",
		                       static_cast<uint64_t>(wire_size), effective_max_payload_bytes));
	}
	if (out_wire_bytes) {
		ByteWriter writer;
		writer.Reserve(wire_size);
		WritePlanEnvelope(writer, envelope);
		*out_wire_bytes = writer.TakeBytes();
	}
	return envelope;
}

PlanEnvelope PlanEnvelopeCodec::SealFromPhysicalPlan(ClientContext &coordinator_ctx, const string &query_id,
                                                     const string &worker_session_id, uint32_t position,
                                                     const PhysicalOperator &root,
                                                     const PhysicalPlanStartMetadata &metadata,
                                                     const FrozenQuerySettings &settings, uint64_t remaining_budget_ms,
                                                     uint64_t max_start_payload_bytes, vector<data_t> *out_wire_bytes) {
	PlanSealContext seal_ctx(coordinator_ctx, settings, max_start_payload_bytes);
	return SealFromPhysicalPlan(seal_ctx, coordinator_ctx, query_id, worker_session_id, position, root, metadata,
	                            remaining_budget_ms, out_wire_bytes);
}

vector<data_t> PlanEnvelopeCodec::Encode(const PlanEnvelope &envelope) {
	ByteWriter writer;
	writer.Reserve(EncodedWireSize(envelope));
	WritePlanEnvelope(writer, envelope);
	return writer.TakeBytes();
}

PlanEnvelope PlanEnvelopeCodec::DecodeAndValidate(const vector<data_t> &wire_bytes,
                                                  const ExecutionProfile &local_profile,
                                                  const string &expected_worker_session_id) {
	// Step 1: bounded payload size check before any decode allocation.
	if (wire_bytes.size() > local_profile.max_start_payload_bytes) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::PLAN_START_PAYLOAD_TOO_LARGE, "PLAN_START_PAYLOAD_TOO_LARGE",
		                    StringUtil::Format("wire PlanEnvelope size (%llu bytes) exceeds local limit (%llu bytes)",
		                                       static_cast<uint64_t>(wire_bytes.size()),
		                                       local_profile.max_start_payload_bytes));
	}

	// Step 2: magic header & wire version.
	if (wire_bytes.size() < sizeof(ENVELOPE_WIRE_MAGIC) + sizeof(uint32_t)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    "wire PlanEnvelope is shorter than header");
	}
	if (std::memcmp(wire_bytes.data(), ENVELOPE_WIRE_MAGIC, sizeof(ENVELOPE_WIRE_MAGIC)) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    "invalid PlanEnvelope magic header (expected 'DSKP')");
	}

	ByteReader reader(wire_bytes);
	(void)reader.ReadU32("magic");
	const uint32_t wire_version = reader.ReadU32("wire_version");
	if (wire_version != ENVELOPE_WIRE_VERSION) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "IR_VERSION_UNSUPPORTED",
		                    StringUtil::Format("unsupported PlanEnvelope wire version %u (expected %u)", wire_version,
		                                       ENVELOPE_WIRE_VERSION));
	}

	// Step 3: bounded field-by-field binary decode.
	PlanEnvelope envelope;
	envelope.ir_version = reader.ReadU32("ir_version");
	envelope.query_id = reader.ReadString("query_id");
	envelope.worker_session_id = reader.ReadString("worker_session_id");
	envelope.worker_position = reader.ReadU32("worker_position");

	// ExecutionProfile
	envelope.execution_profile.ir_version = reader.ReadU32("execution_profile.ir_version");
	envelope.execution_profile.duckdb_source_id = reader.ReadString("execution_profile.duckdb_source_id");
	envelope.execution_profile.core_patch_set_id = reader.ReadString("execution_profile.core_patch_set_id");
	envelope.execution_profile.max_start_payload_bytes = reader.ReadU64("execution_profile.max_start_payload_bytes");
	const idx_t cap_count = reader.ReadCount("execution_profile.required_capabilities", sizeof(uint64_t));
	envelope.execution_profile.required_capabilities.reserve(cap_count);
	for (idx_t i = 0; i < cap_count; i++) {
		envelope.execution_profile.required_capabilities.push_back(reader.ReadString("required_capability"));
	}

	// SessionSemanticsManifest
	envelope.session_semantics.duckdb_build_compatibility_id =
	    reader.ReadString("session_semantics.duckdb_build_compatibility_id");
	const idx_t sem_count = reader.ReadCount("session_semantics.entries", 3 * sizeof(uint64_t) + 3);
	envelope.session_semantics.entries.reserve(sem_count);
	for (idx_t i = 0; i < sem_count; i++) {
		SessionSemanticsEntry entry;
		entry.semantic_id = reader.ReadString("semantic_id");
		const uint8_t src_kind = reader.ReadU8("source_kind");
		if (src_kind > static_cast<uint8_t>(SemanticSourceKind::CLIENT_CONVERSION)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			                    StringUtil::Format("invalid SemanticSourceKind value %u", src_kind));
		}
		entry.source_kind = static_cast<SemanticSourceKind>(src_kind);
		entry.canonical_type = reader.ReadString("canonical_type");
		entry.canonical_value = reader.ReadString("canonical_value");
		entry.phase_mask = reader.ReadU8("phase_mask");
		const uint8_t action = reader.ReadU8("worker_action");
		if (action > static_cast<uint8_t>(SemanticWorkerAction::COORDINATOR_ONLY)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			                    StringUtil::Format("invalid SemanticWorkerAction value %u", action));
		}
		entry.worker_action = static_cast<SemanticWorkerAction>(action);
		envelope.session_semantics.entries.push_back(std::move(entry));
	}

	// FrozenQuerySettings
	auto &s = envelope.query_settings;
	const uint8_t exec_mode = reader.ReadU8("query_settings.execution");
	if (exec_mode > static_cast<uint8_t>(ExecutionMode::FORCE)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("invalid ExecutionMode value %u", exec_mode));
	}
	s.execution = static_cast<ExecutionMode>(exec_mode);
	s.cluster = reader.ReadString("query_settings.cluster");
	s.max_query_duration_ms = reader.ReadU64("query_settings.max_query_duration_ms");
	s.owner_loss_timeout_ms = reader.ReadU64("query_settings.owner_loss_timeout_ms");
	s.planning_sample_rows = reader.ReadU64("query_settings.planning_sample_rows");
	s.planning_sample_budget_ms = reader.ReadU64("query_settings.planning_sample_budget_ms");
	s.partitions_per_worker = reader.ReadU64("query_settings.partitions_per_worker");
	const uint8_t rcte_mode = reader.ReadU8("query_settings.recursive_cte_mode");
	if (rcte_mode > static_cast<uint8_t>(RecursiveCTEMode::ROUNDS)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("invalid RecursiveCTEMode value %u", rcte_mode));
	}
	s.recursive_cte_mode = static_cast<RecursiveCTEMode>(rcte_mode);
	s.recursive_assumed_rounds = reader.ReadU64("query_settings.recursive_assumed_rounds");
	s.exchange_credit_bytes = reader.ReadU64("query_settings.exchange_credit_bytes");
	const uint8_t xmode = reader.ReadU8("query_settings.exchange_mode");
	if (xmode > static_cast<uint8_t>(ExchangeTransportMode::AUTO)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("invalid ExchangeTransportMode value %u", xmode));
	}
	s.exchange_mode = static_cast<ExchangeTransportMode>(xmode);
	s.exchange_spool_uri = reader.ReadString("query_settings.exchange_spool_uri");
	s.race_delay_ms = reader.ReadU64("query_settings.race_delay_ms");
	s.race_min_rows = reader.ReadU64("query_settings.race_min_rows");
	s.race_max_rows = reader.ReadU64("query_settings.race_max_rows");
	s.query_retries = reader.ReadU64("query_settings.query_retries");
	s.background_ndv_sketch = reader.ReadBool("query_settings.background_ndv_sketch");

	envelope.frozen_environment_digest = reader.ReadString("frozen_environment_digest");

	// PhysicalPlanStartMetadata
	envelope.plan_metadata.query_label = reader.ReadString("plan_metadata.query_label");
	const uint8_t stmt_type = reader.ReadU8("plan_metadata.statement_type");
	if (stmt_type >= static_cast<uint8_t>(StatementType::ENUM_SIZE)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("invalid StatementType value %u", stmt_type));
	}
	envelope.plan_metadata.statement_type = static_cast<StatementType>(stmt_type);
	envelope.plan_metadata.properties.requires_valid_transaction =
	    reader.ReadBool("plan_metadata.requires_valid_transaction");
	envelope.plan_metadata.properties.bound_all_parameters = reader.ReadBool("plan_metadata.bound_all_parameters");
	const uint8_t ret_type = reader.ReadU8("plan_metadata.return_type");
	if (ret_type > static_cast<uint8_t>(StatementReturnType::NOTHING)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("invalid StatementReturnType value %u", ret_type));
	}
	envelope.plan_metadata.properties.return_type = static_cast<StatementReturnType>(ret_type);
	envelope.plan_metadata.properties.parameter_count = reader.ReadU64("plan_metadata.parameter_count");
	envelope.plan_metadata.properties.always_require_rebind = reader.ReadBool("plan_metadata.always_require_rebind");

	const idx_t read_db_count =
	    reader.ReadCount("plan_metadata.read_databases", sizeof(uint64_t) + sizeof(uint64_t) + 1);
	for (idx_t i = 0; i < read_db_count; i++) {
		string db_name = reader.ReadString("plan_metadata.read_database");
		StatementProperties::CatalogIdentity identity;
		identity.catalog_oid = static_cast<idx_t>(reader.ReadU64("plan_metadata.read_database.oid"));
		if (reader.ReadBool("plan_metadata.read_database.has_version")) {
			identity.catalog_version = static_cast<idx_t>(reader.ReadU64("plan_metadata.read_database.version"));
		}
		envelope.plan_metadata.properties.read_databases.emplace(Identifier(std::move(db_name)), identity);
	}

	const idx_t mod_db_count = reader.ReadCount("plan_metadata.modified_databases",
	                                            sizeof(uint64_t) + sizeof(uint64_t) + 1 + sizeof(uint64_t));
	for (idx_t i = 0; i < mod_db_count; i++) {
		string db_name = reader.ReadString("plan_metadata.modified_database");
		StatementProperties::ModificationInfo info;
		info.identity.catalog_oid = static_cast<idx_t>(reader.ReadU64("plan_metadata.modified_database.oid"));
		if (reader.ReadBool("plan_metadata.modified_database.has_version")) {
			info.identity.catalog_version =
			    static_cast<idx_t>(reader.ReadU64("plan_metadata.modified_database.version"));
		}
		const uint64_t mod_mask = reader.ReadU64("plan_metadata.modified_database.modifications");
		if ((mod_mask & ~VALID_MODIFICATION_TYPE_MASK) != 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
			                    StringUtil::Format("invalid DatabaseModificationType bitmask 0x%llx",
			                                       static_cast<unsigned long long>(mod_mask)));
		}
		info.modifications = DatabaseModificationType(static_cast<idx_t>(mod_mask));
		envelope.plan_metadata.properties.modified_databases.emplace(Identifier(std::move(db_name)), info);
	}

	const idx_t name_count = reader.ReadCount("plan_metadata.names", sizeof(uint64_t));
	envelope.plan_metadata.names.reserve(name_count);
	for (idx_t i = 0; i < name_count; i++) {
		envelope.plan_metadata.names.push_back(reader.ReadString("plan_metadata.name"));
	}
	const idx_t type_count = reader.ReadCount("plan_metadata.types", sizeof(uint64_t) + 1);
	envelope.plan_metadata.types.reserve(type_count);
	for (idx_t i = 0; i < type_count; i++) {
		envelope.plan_metadata.types.push_back(reader.ReadLogicalType("plan_metadata.type"));
	}
	if (envelope.plan_metadata.names.size() != envelope.plan_metadata.types.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    "plan_metadata names count does not match types count");
	}
	const uint8_t collector_mode = reader.ReadU8("plan_metadata.collector_mode");
	if (collector_mode > static_cast<uint8_t>(PhysicalPlanCollectorMode::DEFAULT_BATCH_ORDERED)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("unsupported wire PhysicalPlanCollectorMode %u", collector_mode));
	}
	envelope.plan_metadata.collector_mode = static_cast<PhysicalPlanCollectorMode>(collector_mode);

	envelope.physical_plan_bytes = reader.ReadBytes("physical_plan_bytes");
	envelope.physical_plan_digest = reader.ReadString("physical_plan_digest");
	envelope.expected_pipeline_graph_digest = reader.ReadString("expected_pipeline_graph_digest");
	envelope.remaining_budget_ms = reader.ReadU64("remaining_budget_ms");
	envelope.envelope_checksum = reader.ReadString("envelope_checksum");

	if (reader.Remaining() != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    StringUtil::Format("wire PlanEnvelope has %llu trailing byte(s)",
		                                       static_cast<uint64_t>(reader.Remaining())));
	}

	// Step 4: envelope checksum and structural presence verification.
	const auto expected_checksum = envelope.ComputeEnvelopeChecksum();
	if (envelope.envelope_checksum != expected_checksum) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CHECKSUM_MISMATCH",
		                    StringUtil::Format("envelope_checksum mismatch: expected %s, got %s", expected_checksum,
		                                       envelope.envelope_checksum));
	}
	if (envelope.query_id.empty() || envelope.physical_plan_bytes.empty() || envelope.physical_plan_digest.empty() ||
	    envelope.expected_pipeline_graph_digest.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    "envelope is missing required query_id, physical_plan_bytes, or digest fields");
	}

	// Step 5: worker_session_id check (design doc 06 §7.5 step 1, doc 12 §11.2 WORKER_LOST / WORKER_SESSION_MISMATCH).
	if (envelope.worker_session_id.empty() || envelope.worker_session_id != expected_worker_session_id) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "WORKER_SESSION_MISMATCH",
		                    StringUtil::Format("envelope worker_session_id '%s' does not match active session '%s'",
		                                       envelope.worker_session_id, expected_worker_session_id));
	}

	// Step 6: outer IR version and ExecutionProfile compatibility check.
	if (envelope.ir_version == 0 || envelope.ir_version != local_profile.ir_version) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "IR_VERSION_UNSUPPORTED",
		                    StringUtil::Format("PlanEnvelope ir_version %u is incompatible with local ir_version %u",
		                                       envelope.ir_version, local_profile.ir_version));
	}
	envelope.execution_profile.ValidateCompatibleWith(local_profile);

	// Step 7: settings and frozen_environment_digest verification.
	envelope.query_settings.Validate();
	const auto expected_env_digest = envelope.ComputeFrozenEnvironmentDigest();
	if (envelope.frozen_environment_digest != expected_env_digest) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CHECKSUM_MISMATCH",
		                    StringUtil::Format("frozen_environment_digest mismatch: expected %s, got %s",
		                                       expected_env_digest, envelope.frozen_environment_digest));
	}

	return envelope;
}

unique_ptr<PhysicalPlan> PlanEnvelopeCodec::RestoreAndVerifyPhysicalPlan(ClientContext &worker_ctx,
                                                                         const PlanEnvelope &envelope) {
	if (envelope.physical_plan_bytes.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "CORRUPT_ENVELOPE",
		                    "cannot restore physical plan from empty physical_plan_bytes");
	}

	ConstBytesReadStream stream(envelope.physical_plan_bytes.data(), envelope.physical_plan_bytes.size());
	unique_ptr<PhysicalPlan> restored;
	try {
		bound_parameter_map_t parameters;
		restored = PhysicalPlanCodec::Deserialize(worker_ctx, stream, parameters);
	} catch (const std::exception &ex) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "PHYSICAL_PLAN_DECODE_FAILED",
		                    StringUtil::Format("PhysicalPlanCodec::Deserialize failed: %s", ex.what()));
	}
	if (stream.GetPosition() != envelope.physical_plan_bytes.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, "PHYSICAL_PLAN_DECODE_FAILED",
		                    "trailing unconsumed bytes in physical_plan_bytes");
	}

	const string actual_digest = BytesToLowerHex(PhysicalPlanCodec::Digest(worker_ctx, restored->Root()));
	if (actual_digest != envelope.physical_plan_digest) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::PHYSICAL_PLAN_MISMATCH, "PHYSICAL_PLAN_MISMATCH",
		                    StringUtil::Format("restored physical_plan_digest %s does not match sealed %s",
		                                       actual_digest, envelope.physical_plan_digest));
	}
	return restored;
}

} // namespace duckskein
} // namespace duckdb
