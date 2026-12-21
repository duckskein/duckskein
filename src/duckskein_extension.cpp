#define DUCKDB_EXTENSION_MAIN

#include "duckskein_extension.hpp"

#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/core_seam_manifest.hpp"
#include "duckskein/execution/distributed_executor.hpp"
#include "duckskein/interface/sql_interface.hpp"

namespace duckdb {

// The extension loads only into the Core it was compiled against, with every required seam present
// (design docs 12 section 11.2 and 18 section 2.6). There is no degraded mode.
static void CheckCoreBuild() {
	auto &core = duckskein::CorePatchSet::Get();
	duckskein::ValidateCoreBuild(core, DuckDB::SourceID(), core.MissingRequiredSeams());
}

static void LoadInternal(ExtensionLoader &loader) {
	CheckCoreBuild();
	duckskein::RegisterDuckSkeinInterface(loader);
	duckskein::RegisterDistributedExecution(loader);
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
