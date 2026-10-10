#include "duckskein/core_seam_manifest.hpp"

#include "duckskein/core_seam_manifest_generated.hpp"

namespace duckdb {
namespace duckskein {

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

} // namespace duckskein
} // namespace duckdb
