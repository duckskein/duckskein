#include "duckskein/common/core_build.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/function/scalar/operator_functions.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckskein/common/error.hpp"

namespace duckdb {
namespace duckskein {

void CheckSourceId(const string &compiled, const string &running) {
	if (compiled != running) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD, "OTHER_DUCKDB_BUILD",
		                    "duckskein was compiled against DuckDB " + compiled + ", but this is DuckDB " + running);
	}
}

void CheckCoreBuild(ExtensionLoader &loader) {
	auto connection = Connection::CreateInternal(loader.GetDatabaseInstance());
	// If this binary has its own copy of DuckDB, DuckDB::SourceID() is about the copy. SQL always asks the database.
	const auto source_id = connection.Query("SELECT source_id FROM pragma_version()");
	if (source_id->HasError()) {
		source_id->ThrowError();
	}
	CheckSourceId(DUCKSKEIN_CORE_SOURCE_ID, source_id->Collection().GetValue(0, 0).ToString());

	auto &context = *connection.context;
	context.RunFunctionInTransaction([&]() {
		auto &cast = Catalog::GetSystemCatalog(context)
		                 .GetEntry(context, CatalogType::SCALAR_FUNCTION_ENTRY, Identifier(DEFAULT_SCHEMA),
		                           Identifier(CastFun::Name))
		                 .Cast<ScalarFunctionCatalogEntry>();
		// With two copies, plans would mix the functions of both, and the plan codec tells functions apart by their
		// addresses.
		if (cast.functions.functions[0]->GetDeserializeCallback() != CastFun::GetFunction().GetDeserializeCallback()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_DUCKDB_BUILD, "PRIVATE_DUCKDB_COPY",
			                    "this duckskein binary links its own copy of DuckDB; build it with "
			                    "EXTENSION_STATIC_BUILD=0, or link it statically into the DuckDB binary");
		}
	});
}

} // namespace duckskein
} // namespace duckdb
