#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class ScalarFunction;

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

// Validates that the running DuckDB binary matches `core.source_id` and provides every required Core seam.
// Throws InvalidInputException with UNSUPPORTED_DUCKDB_BUILD on any mismatch (no degraded mode).
void ValidateCoreBuild(const CorePatchSet &core, const char *running_source_id,
                       const vector<string> &missing_required_seams);

// Validates that `host_cast`, the cast function in the catalog of the running DuckDB, is the one this binary calls.
// A binary that links its own copy of DuckDB would build plans from the functions of both copies, and the physical plan
// codec identifies functions by their callbacks. Throws InvalidInputException with UNSUPPORTED_DUCKDB_BUILD.
void ValidateSharedCore(const ScalarFunction &host_cast);

} // namespace duckskein
} // namespace duckdb
