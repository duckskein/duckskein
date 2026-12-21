cmake_minimum_required(VERSION 3.14...3.29)

set(TARGET_NAME duckskein)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD "17" CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(DUCKSKEIN_BUILD_CPP_TESTS "Build DuckSkein Catch2 C++ unit test executable" OFF)
option(DUCKSKEIN_ENABLE_COVERAGE "Enable LLVM source-based coverage on DuckSkein targets" OFF)

include(${CMAKE_CURRENT_LIST_DIR}/cmake/core_seam_manifest.cmake)

set(EXTENSION_SOURCES
    src/duckskein_extension.cpp
    src/plan_ir/core_seam_manifest.cpp
    src/interface/error_and_config.cpp
    src/plan_ir/plan_envelope.cpp
    src/statistics/statistics_catalog.cpp
    src/optimizer/distributed_optimizer.cpp
    src/filter/runtime_filter.cpp
    src/provider/split_planner.cpp
    src/provider/write_coordinator.cpp
    src/exchange/native_chunk_exchange.cpp
    src/runtime/query_runtime.cpp
    src/cluster/cluster_manager.cpp
    src/interface/explain_snapshot.cpp
    src/interface/sql_interface.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

set(DUCKSKEIN_INCLUDE_DIRS
    ${CMAKE_CURRENT_LIST_DIR}/src/include
    ${DUCKSKEIN_GENERATED_INCLUDE_DIR}
    ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/mbedtls/include)

target_include_directories(${EXTENSION_NAME} PRIVATE ${DUCKSKEIN_INCLUDE_DIRS})
target_include_directories(${LOADABLE_EXTENSION_NAME} PRIVATE ${DUCKSKEIN_INCLUDE_DIRS})

if(TARGET duckdb_mbedtls)
    target_link_libraries(${EXTENSION_NAME} duckdb_mbedtls)
    target_link_libraries(${LOADABLE_EXTENSION_NAME} duckdb_mbedtls)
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
        test/duckskein/test_exchange_and_runtime.cpp
        test/duckskein/test_cluster_and_interface.cpp)
    target_include_directories(duckskein_unittest PRIVATE
        ${DUCKSKEIN_INCLUDE_DIRS}
        ${CMAKE_CURRENT_LIST_DIR}/third_party/duckdb/third_party/catch)
    target_link_libraries(duckskein_unittest
        ${EXTENSION_NAME}
        duckdb_static
        duckdb_mbedtls)
    link_extension_libraries(duckskein_unittest "")
    if(TARGET duckdb_cpp_api)
        target_link_libraries(duckskein_unittest duckdb_cpp_api)
    endif()
    if(DUCKSKEIN_ENABLE_COVERAGE)
        target_compile_options(duckskein_unittest PRIVATE -fprofile-instr-generate -fcoverage-mapping)
        target_link_options(duckskein_unittest PRIVATE -fprofile-instr-generate -fcoverage-mapping)
    endif()
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
