#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
namespace duckskein {

// One row of the manifest of design doc 17 section 4, taken from the seam commit's trailers.
struct CoreSeamManifest {
	string seam_name;
	string commit;
	string required_tests;
	string upstream_issue_or_pr;
	string removal_condition;
};

// The Core this extension was compiled against: an upstream base plus the seam commits of the fork branch.
struct CorePatchSet {
	string source_id;
	string upstream_base;
	string upstream_ref;
	string core_patch_set_id;
	vector<CoreSeamManifest> seams;

	static const CorePatchSet &Get();
	bool HasSeam(const string &name) const;
	// Seams marked required in scripts/core_seams.txt that the compiled Core does not provide.
	vector<string> MissingRequiredSeams() const;
};

} // namespace duckskein
} // namespace duckdb
