cmake_minimum_required(VERSION 3.14...3.29)

set(TARGET_NAME duckskein)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD "17" CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(DUCKSKEIN_BUILD_CPP_TESTS "Build DuckSkein Catch2 C++ unit test executable" OFF)
option(DUCKSKEIN_ENABLE_COVERAGE "Enable LLVM source-based coverage on DuckSkein targets" OFF)

# Detect OpenSSL for mutual TLS (mTLS) transport (optional; falls back cleanly if absent).
if(APPLE AND NOT DEFINED OPENSSL_ROOT_DIR)
    foreach(_openssl_hint /opt/homebrew/opt/openssl@3 /usr/local/opt/openssl@3 /opt/homebrew/opt/openssl)
        if(EXISTS "${_openssl_hint}")
            set(OPENSSL_ROOT_DIR "${_openssl_hint}")
            break()
        endif()
    endforeach()
endif()
find_package(OpenSSL QUIET)

include(${CMAKE_CURRENT_LIST_DIR}/cmake/core_seam_manifest.cmake)

set(EXTENSION_SOURCES
    src/duckskein_extension.cpp
    src/plan_ir/core_seam_manifest.cpp
    src/interface/error_and_config.cpp
    src/plan_ir/plan_envelope.cpp
    src/plan_ir/session_semantics.cpp
    src/statistics/statistics_catalog.cpp
    src/optimizer/distributed_optimizer.cpp
    src/optimizer/hypergraph_join_order.cpp
    src/optimizer/two_stage_aggregate.cpp
    src/filter/runtime_filter.cpp
    src/provider/scan_files.cpp
    src/provider/write_coordinator.cpp
    src/provider/parallel_writer.cpp
    src/common/crc32c.cpp
    src/exchange/native_chunk_exchange.cpp
    src/cluster/cluster_manager.cpp
    src/interface/explain_snapshot.cpp
    src/interface/sql_interface.cpp
    src/network/tcp_transport.cpp
    src/network/worker_rpc.cpp
    src/execution/exchange_hub.cpp
    src/execution/distributed_executor.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

set(DUCKSKEIN_INCLUDE_DIRS
    ${CMAKE_CURRENT_LIST_DIR}/src/include
    ${DUCKSKEIN_GENERATED_INCLUDE_DIR}
    ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/mbedtls/include
    ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/yyjson/include)

target_include_directories(${EXTENSION_NAME} PRIVATE ${DUCKSKEIN_INCLUDE_DIRS})
target_include_directories(${LOADABLE_EXTENSION_NAME} PRIVATE ${DUCKSKEIN_INCLUDE_DIRS})

# DuckDB does not export the symbols of its bundled libraries, so the loadable binary needs its own copy of them. DuckDB
# defines these targets after it processes extensions, so a TARGET check here would always be false.
target_link_libraries(${EXTENSION_NAME} duckdb_mbedtls duckdb_yyjson)
target_link_libraries(${LOADABLE_EXTENSION_NAME} duckdb_mbedtls duckdb_yyjson)

if(OpenSSL_FOUND)
    message(STATUS "duckskein: enabling OpenSSL mTLS transport (${OPENSSL_VERSION})")
    target_compile_definitions(${EXTENSION_NAME} PUBLIC DUCKSKEIN_HAS_OPENSSL=1)
    target_compile_definitions(${LOADABLE_EXTENSION_NAME} PRIVATE DUCKSKEIN_HAS_OPENSSL=1)
    target_link_libraries(${EXTENSION_NAME} OpenSSL::SSL OpenSSL::Crypto)
    target_link_libraries(${LOADABLE_EXTENSION_NAME} OpenSSL::SSL OpenSSL::Crypto)
else()
    message(STATUS "duckskein: OpenSSL not found; non-loopback mTLS listener/client unavailable")
endif()

if(DUCKSKEIN_ENABLE_COVERAGE)
    target_compile_options(${EXTENSION_NAME} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
    target_link_options(${EXTENSION_NAME} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
    target_compile_options(${LOADABLE_EXTENSION_NAME} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
    target_link_options(${LOADABLE_EXTENSION_NAME} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
endif()

if(DUCKSKEIN_BUILD_CPP_TESTS)
    add_executable(duckskein_unittest
        test/duckskein/test_main.cpp
        test/duckskein/test_plan_ir_and_statistics.cpp
        test/duckskein/test_optimizer_filter_provider.cpp
        test/duckskein/test_scan_files.cpp
        test/duckskein/test_session_semantics.cpp
        test/duckskein/test_hypergraph_join_order.cpp
        test/duckskein/test_crc32c.cpp
        test/duckskein/test_exchange.cpp
        test/duckskein/test_cluster_and_interface.cpp
        test/cluster/test_network_and_rpc.cpp
        test/cluster/test_distributed_execution.cpp
        test/cluster/test_parallel_writer.cpp)
    target_include_directories(duckskein_unittest PRIVATE
        ${DUCKSKEIN_INCLUDE_DIRS}
        ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/catch)
    target_compile_definitions(duckskein_unittest PRIVATE
        DUCKSKEIN_WORKER_BIN_PATH="$<TARGET_FILE:duckskein_worker>")
    target_link_libraries(duckskein_unittest
        ${EXTENSION_NAME}
        duckdb_static
        duckdb_mbedtls)
    link_extension_libraries(duckskein_unittest "")
    if(TARGET duckdb_cpp_api)
        target_link_libraries(duckskein_unittest duckdb_cpp_api)
    endif()
    if(OpenSSL_FOUND)
        target_link_libraries(duckskein_unittest OpenSSL::SSL OpenSSL::Crypto)
    endif()

    # Standalone OS Worker daemon for real multi-process cluster and 3-node TPC-H tests.
    add_executable(duckskein_worker
        test/cluster/duckskein_worker_main.cpp)
    target_include_directories(duckskein_worker PRIVATE ${DUCKSKEIN_INCLUDE_DIRS})
    target_link_libraries(duckskein_worker
        ${EXTENSION_NAME}
        duckdb_static
        duckdb_mbedtls)
    link_extension_libraries(duckskein_worker "")
    if(TARGET duckdb_cpp_api)
        target_link_libraries(duckskein_worker duckdb_cpp_api)
    endif()
    if(OpenSSL_FOUND)
        target_link_libraries(duckskein_worker OpenSSL::SSL OpenSSL::Crypto)
    endif()
    add_dependencies(duckskein_unittest duckskein_worker)

    # Real 3-node multi-process TPC-H (Q01-Q22) correctness and mTLS test executable.
    add_executable(duckskein_tpch_test
        test/tpch/test_tpch_3node.cpp)
    target_include_directories(duckskein_tpch_test PRIVATE
        ${DUCKSKEIN_INCLUDE_DIRS}
        ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/catch)
    target_compile_definitions(duckskein_tpch_test PRIVATE
        DUCKSKEIN_WORKER_BIN_PATH="$<TARGET_FILE:duckskein_worker>")
    target_link_libraries(duckskein_tpch_test
        ${EXTENSION_NAME}
        duckdb_static
        duckdb_mbedtls)
    link_extension_libraries(duckskein_tpch_test "")
    if(TARGET duckdb_cpp_api)
        target_link_libraries(duckskein_tpch_test duckdb_cpp_api)
    endif()
    if(OpenSSL_FOUND)
        target_link_libraries(duckskein_tpch_test OpenSSL::SSL OpenSSL::Crypto)
    endif()
    add_dependencies(duckskein_tpch_test duckskein_worker)

    # Real 3-node multi-process TPC-DS (Q01-Q99) correctness and plan optimality test executable.
    add_executable(duckskein_tpcds_test
        test/tpcds/test_tpcds_3node.cpp)
    target_include_directories(duckskein_tpcds_test PRIVATE
        ${DUCKSKEIN_INCLUDE_DIRS}
        ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/catch)
    target_compile_definitions(duckskein_tpcds_test PRIVATE
        DUCKSKEIN_WORKER_BIN_PATH="$<TARGET_FILE:duckskein_worker>")
    target_link_libraries(duckskein_tpcds_test
        ${EXTENSION_NAME}
        duckdb_static
        duckdb_mbedtls)
    link_extension_libraries(duckskein_tpcds_test "")
    if(TARGET duckdb_cpp_api)
        target_link_libraries(duckskein_tpcds_test duckdb_cpp_api)
    endif()
    if(OpenSSL_FOUND)
        target_link_libraries(duckskein_tpcds_test OpenSSL::SSL OpenSSL::Crypto)
    endif()
    add_dependencies(duckskein_tpcds_test duckskein_worker)

    if(DUCKSKEIN_ENABLE_COVERAGE)
        foreach(_test_target duckskein_unittest duckskein_worker duckskein_tpch_test duckskein_tpcds_test)
            target_compile_options(${_test_target} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
            target_link_options(${_test_target} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
        endforeach()
    endif()
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
