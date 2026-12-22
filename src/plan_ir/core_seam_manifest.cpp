#include "duckskein/core_seam_manifest.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/scalar/operator_functions.hpp"
#include "duckskein/core_seam_manifest_generated.hpp"
#include "duckskein/error.hpp"

#include <cctype>

namespace duckdb {
namespace duckskein {

static constexpr idx_t MIN_SOURCE_ID_HEX_LENGTH = 10;

static bool IsValidHexId(const string &value, idx_t min_len) {
	if (value.size() < min_len) {
		return false;
	}
	for (unsigned char c : value) {
		if (!std::isxdigit(c)) {
			return false;
		}
	}
	return true;
}

static CorePatchSet BuildCorePatchSet() {
	CorePatchSet result;
	result.source_id = generated::CORE_SOURCE_ID;
	result.upstream_base = generated::CORE_UPSTREAM_BASE;
	result.upstream_ref = generated::CORE_UPSTREAM_REF;
	result.core_patch_set_id = generated::CORE_PATCH_SET_ID;
	for (auto *entry = generated::CORE_SEAMS_PRESENT; entry->name; entry++) {
		result.seams.push_back({entry->name, entry->commit, entry->tests, entry->upstream, entry->removal});
	}
	return result;
}

const CorePatchSet &CorePatchSet::Get() {
	static const CorePatchSet instance = BuildCorePatchSet();
	return instance;
}

bool CorePatchSet::HasSeam(const string &name) const {
	for (auto &seam : seams) {
		if (seam.seam_name == name) {
			return true;
		}
	}
	return false;
}

vector<string> CorePatchSet::MissingRequiredSeams() const {
	vector<string> missing;
	for (auto *entry = generated::CORE_SEAMS_EXPECTED; entry->name; entry++) {
		if (entry->required && !HasSeam(entry->name)) {
			missing.push_back(entry->name);
		}
	}
	return missing;
}

void ValidateCoreBuild(const CorePatchSet &core, const char *running_source_id,
                       const vector<string> &missing_required_seams) {
	const string running = running_source_id ? string(running_source_id) : string();
	const string expected_lower = StringUtil::Lower(core.source_id);
	const string running_lower = StringUtil::Lower(running);
	// DuckDB::SourceID() emits the 10-char lowercase git prefix; reject null, empty, short, or non-hex IDs.
	const bool valid_expected = IsValidHexId(expected_lower, MIN_SOURCE_ID_HEX_LENGTH);
	const bool valid_running =
	    IsValidHexId(running_lower, MIN_SOURCE_ID_HEX_LENGTH) && running_lower.size() <= expected_lower.size();
	if (!valid_expected || !valid_running || !StringUtil::StartsWith(expected_lower, running_lower)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD, "LOCAL_BINARY_ABI_MISMATCH",
		                    StringUtil::Format("duckskein was compiled against DuckDB %s but the running library is %s",
		                                       core.source_id, running.empty() ? "<unknown>" : running));
	}
	if (!missing_required_seams.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD, "MISSING_REQUIRED_CORE_SEAMS",
		                    StringUtil::Format("DuckDB %s lacks %llu required Core seam(s): %s", core.source_id,
		                                       static_cast<uint64_t>(missing_required_seams.size()),
		                                       StringUtil::Join(missing_required_seams, ", ")));
	}
}

void ValidateSharedCore(const ScalarFunction &host_cast) {
	if (host_cast.GetDeserializeCallback() != CastFun::GetFunction().GetDeserializeCallback()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD, "PRIVATE_DUCKDB_COPY",
		                    "this duckskein binary links its own copy of DuckDB; build it with "
		                    "EXTENSION_STATIC_BUILD=0, or link it statically into the DuckDB binary");
	}
}

} // namespace duckskein
} // namespace duckdb
