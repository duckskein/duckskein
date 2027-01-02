cmake_minimum_required(VERSION 3.14...3.29)

set(TARGET_NAME duckskein)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD "17" CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(DUCKSKEIN_BUILD_CPP_TESTS "Build the C++ tests of duckskein" OFF)
option(DUCKSKEIN_ENABLE_COVERAGE "Measure the coverage of duckskein with LLVM" OFF)

# Homebrew does not install OpenSSL where CMake looks for it.
if(APPLE AND NOT DEFINED OPENSSL_ROOT_DIR)
    foreach(_openssl_hint /opt/homebrew/opt/openssl@3 /usr/local/opt/openssl@3)
        if(EXISTS "${_openssl_hint}")
            set(OPENSSL_ROOT_DIR "${_openssl_hint}")
            break()
        endif()
    endforeach()
endif()
find_package(OpenSSL REQUIRED)

set(EXTENSION_SOURCES
    src/cluster/cluster_config.cpp
    src/cluster/cluster_manager.cpp
    src/common/core_build.cpp
    src/common/error.cpp
    src/common/metrics.cpp
    src/common/settings.cpp
    src/duckskein_extension.cpp
    src/exchange/chunk_codec.cpp
    src/exchange/exchange.cpp
    src/exchange/exchange_input.cpp
    src/exchange/exchange_output.cpp
    src/exchange/exchange_sink.cpp
    src/exchange/exchange_source.cpp
    src/exchange/join_key_filter.cpp
    src/exchange/join_key_tap.cpp
    src/exchange/materialized_exchange.cpp
    src/exchange/query_exchanges.cpp
    src/exchange/range_partition.cpp
    src/exchange/row_batch.cpp
    src/exchange/spool.cpp
    src/execution/adaptive_partial_aggregate.cpp
    src/execution/coordinator_query.cpp
    src/execution/coordinator_stage.cpp
    src/execution/distributed_copy.cpp
    src/execution/distributed_retry.cpp
    src/execution/query_messages.cpp
    src/execution/running_queries.cpp
    src/execution/session_semantics.cpp
    src/execution/window_exchange.cpp
    src/execution/worker_connection.cpp
    src/execution/worker_query.cpp
    src/execution/worker_server.cpp
    src/interface/sql_functions.cpp
    src/network/connection_pool.cpp
    src/network/endpoint.cpp
    src/network/io_reactor.cpp
    src/network/link.cpp
    src/network/peer_multiplexer.cpp
    src/network/tcp_transport.cpp
    src/planning/aqe_planner.cpp
    src/planning/cost_model.cpp
    src/planning/distributed_plan.cpp
    src/planning/fragmenter.cpp
    src/planning/join_order.cpp
    src/planning/physical_dp.cpp
    src/planning/plan_operators.cpp
    src/planning/runtime_filter_planner.cpp
    src/planning/scan_files.cpp
    src/planning/snapshot_scan.cpp
    src/planning/statement_placement.cpp
    src/planning/two_stage_aggregate.cpp
    src/planning/window_placement.cpp
    src/planning/zonemap_stats.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

if(DUCKDB_MODULE_BASE_DIR AND EXISTS "${DUCKDB_MODULE_BASE_DIR}/third_party/lz4/lz4.cpp")
    set(DUCKSKEIN_LZ4_DIR "${DUCKDB_MODULE_BASE_DIR}/third_party/lz4")
elseif(EXISTS "${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/lz4/lz4.cpp")
    set(DUCKSKEIN_LZ4_DIR "${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/lz4")
elseif(EXISTS "${CMAKE_SOURCE_DIR}/third_party/lz4/lz4.cpp")
    set(DUCKSKEIN_LZ4_DIR "${CMAKE_SOURCE_DIR}/third_party/lz4")
else()
    message(FATAL_ERROR "Could not locate DuckDB's bundled third_party/lz4/lz4.cpp")
endif()

# Compile a private, hidden-visibility copy of DuckDB's bundled LZ4 under namespace duckskein_lz4 so static and
# loadable builds are self-contained and never depend on or collide with parquet_extension's duckdb_lz4 symbols.
add_library(duckskein_lz4 OBJECT "${DUCKSKEIN_LZ4_DIR}/lz4.cpp")
set_target_properties(duckskein_lz4 PROPERTIES
    POSITION_INDEPENDENT_CODE ON
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON)
if(COMMAND disable_target_warnings)
    disable_target_warnings(duckskein_lz4)
endif()
target_include_directories(duckskein_lz4 PRIVATE "${DUCKSKEIN_LZ4_DIR}")
target_compile_definitions(duckskein_lz4 PRIVATE duckdb_lz4=duckskein_lz4 LZ4LIB_VISIBILITY=)

set_source_files_properties(src/exchange/chunk_codec.cpp PROPERTIES
    COMPILE_DEFINITIONS "duckdb_lz4=duckskein_lz4;LZ4LIB_VISIBILITY=")

foreach(_target ${EXTENSION_NAME} ${LOADABLE_EXTENSION_NAME})
    target_sources(${_target} PRIVATE $<TARGET_OBJECTS:duckskein_lz4>)
    target_include_directories(${_target} PRIVATE
        ${CMAKE_CURRENT_LIST_DIR}/src/include
        ${DUCKSKEIN_LZ4_DIR})
    # The DuckDB of this build, which computes the id before it adds its extensions
    target_compile_definitions(${_target} PRIVATE DUCKSKEIN_CORE_SOURCE_ID="${GIT_COMMIT_HASH}")
    target_link_libraries(${_target} OpenSSL::SSL OpenSSL::Crypto)
endforeach()

set(DUCKSKEIN_COVERAGE_TARGETS ${EXTENSION_NAME} ${LOADABLE_EXTENSION_NAME})

if(DUCKSKEIN_BUILD_CPP_TESTS)
    file(GLOB DUCKSKEIN_TEST_SOURCES CONFIGURE_DEPENDS ${CMAKE_CURRENT_LIST_DIR}/test/cpp/*.cpp)
    add_executable(duckskein_unittest ${DUCKSKEIN_TEST_SOURCES})
    target_include_directories(duckskein_unittest PRIVATE
        ${CMAKE_CURRENT_LIST_DIR}/src/include
        ${CMAKE_CURRENT_LIST_DIR}/test/cpp
        ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/catch)
    target_link_libraries(duckskein_unittest ${EXTENSION_NAME} duckdb_static OpenSSL::SSL OpenSSL::Crypto)
    link_extension_libraries(duckskein_unittest "")
    if(TARGET duckdb_cpp_api)
        target_link_libraries(duckskein_unittest duckdb_cpp_api)
    endif()
    list(APPEND DUCKSKEIN_COVERAGE_TARGETS duckskein_unittest)
endif()

if(DUCKSKEIN_ENABLE_COVERAGE)
    foreach(_target ${DUCKSKEIN_COVERAGE_TARGETS})
        target_compile_options(${_target} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
        target_link_options(${_target} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
    endforeach()
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
