# Included by the DuckDB build system; lists the extensions built in this tree.

# Built as a loadable binary only, so that a shell or unittest built from this tree stays native DuckDB until it loads
# the extension, and the tests cover the binary that users load.
duckdb_extension_load(duckskein
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)

duckdb_extension_load(parquet)
duckdb_extension_statically_link(parquet)

if(DUCKSKEIN_BUILD_CPP_TESTS)
    duckdb_extension_load(tpch)
    duckdb_extension_statically_link(tpch)
    duckdb_extension_load(tpcds)
    duckdb_extension_statically_link(tpcds)
endif()
