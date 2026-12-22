#define DUCKDB_EXTENSION_MAIN

#include "duckskein_extension.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/function/scalar/operator_functions.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckskein/core_seam_manifest.hpp"
#include "duckskein/execution/distributed_executor.hpp"
#include "duckskein/interface/sql_interface.hpp"

namespace duckdb {

// The extension loads only into the Core it was compiled against, with every required seam present
// (design docs 12 section 11.2 and 18 section 2.6). There is no degraded mode.
static void CheckCoreBuild(ExtensionLoader &loader) {
	auto &core = duckskein::CorePatchSet::Get();
	const auto missing_seams = core.MissingRequiredSeams();
	// Ask the running database for its source id: DuckDB::SourceID() is that of this binary if it links its own copy.
	auto probe_con = Connection::CreateInternal(loader.GetDatabaseInstance());
	auto res = probe_con.Query("SELECT source_id FROM pragma_version()");
	if (!res || res->HasError() || res->RowCount() == 0 || res->ColumnCount() == 0) {
		duckskein::ValidateCoreBuild(core, nullptr, missing_seams);
		return;
	}
	const auto source_val = res->Collection().GetValue(0, 0);
	if (source_val.IsNull()) {
		duckskein::ValidateCoreBuild(core, nullptr, missing_seams);
		return;
	}
	const string host_source_id = source_val.ToString();
	duckskein::ValidateCoreBuild(core, host_source_id.c_str(), missing_seams);

	auto &context = *probe_con.context;
	context.RunFunctionInTransaction([&]() {
		auto &entry = Catalog::GetSystemCatalog(context)
		                  .GetEntry(context, CatalogType::SCALAR_FUNCTION_ENTRY, Identifier(DEFAULT_SCHEMA),
		                            Identifier(CastFun::Name))
		                  .Cast<ScalarFunctionCatalogEntry>();
		duckskein::ValidateSharedCore(*entry.functions.functions[0]);
	});
}

static void LoadInternal(ExtensionLoader &loader) {
	CheckCoreBuild(loader);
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
