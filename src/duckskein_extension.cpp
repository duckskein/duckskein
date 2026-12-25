#define DUCKDB_EXTENSION_MAIN

#include "duckskein_extension.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/cluster/cluster_config.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/interface/sql_functions.hpp"
#include "duckskein/planning/snapshot_scan.hpp"
#include "duckskein/planning/statement_placement.hpp"

#include <cstdlib>

namespace duckdb {

static void LoadInternal(ExtensionLoader &loader) {
	duckskein::CheckCoreBuild(loader);
	duckskein::RegisterSettings(DBConfig::GetConfig(loader.GetDatabaseInstance()));
	duckskein::RegisterSqlFunctions(loader);
	duckskein::RegisterExchangeSource(loader);
	duckskein::RegisterSnapshotScan(loader);
	duckskein::RegisterStatementPlacement(loader);
	if (const char *config_path = std::getenv("DUCKSKEIN_CLUSTER_CONFIG")) {
		if (*config_path != '\0') {
			const auto overrides = duckskein::ClusterConfigEnvOverrides::ReadFromEnvironment();
			duckskein::LoadClusterConfig(loader.GetDatabaseInstance(), nullptr, config_path,
			                             /*verify_workers=*/false, &overrides);
		}
	}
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
