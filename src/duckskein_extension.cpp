#define DUCKDB_EXTENSION_MAIN

#include "duckskein_extension.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/core_seam_manifest.hpp"

namespace duckdb {

// The extension loads only into the Core it was compiled against, with every required seam present
// (design docs 12 section 11.2 and 18 section 2.6). There is no degraded mode.
static void CheckCoreBuild() {
	auto &core = duckskein::CorePatchSet::Get();
	string running = DuckDB::SourceID();
	if (!StringUtil::StartsWith(core.source_id, running)) {
		throw InvalidInputException("UNSUPPORTED_DUCKDB_BUILD: duckskein was compiled against DuckDB %s but the "
		                            "running library is %s (LOCAL_BINARY_ABI_MISMATCH)",
		                            core.source_id, running);
	}
	auto missing = core.MissingRequiredSeams();
	if (!missing.empty()) {
		throw InvalidInputException("UNSUPPORTED_DUCKDB_BUILD: DuckDB %s lacks %llu required Core seam(s): %s",
		                            core.source_id, missing.size(), StringUtil::Join(missing, ", "));
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	CheckCoreBuild();
	// Registration of the public interface (design doc 12) follows once the seams exist.
}

void DuckskeinExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string DuckskeinExtension::Name() {
	return "duckskein";
}

std::string DuckskeinExtension::Version() const {
#ifdef EXT_VERSION_DUCKSKEIN
	return EXT_VERSION_DUCKSKEIN;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(duckskein, loader) {
	duckdb::LoadInternal(loader);
}
}
