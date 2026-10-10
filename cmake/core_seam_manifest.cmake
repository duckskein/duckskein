# Generates the Core seam manifest header from the git history of third_party/duckdb.
# Every seam commit on the fork branch carries "Seam:" trailers; see scripts/gen_core_seam_manifest.py.
set(DUCKSKEIN_ROOT_DIR ${CMAKE_CURRENT_LIST_DIR}/..)
set(DUCKSKEIN_GENERATED_INCLUDE_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
set(DUCKSKEIN_SEAM_MANIFEST_HPP ${DUCKSKEIN_GENERATED_INCLUDE_DIR}/duckskein/core_seam_manifest_generated.hpp)

find_package(Python3 COMPONENTS Interpreter REQUIRED)
execute_process(
  COMMAND ${Python3_EXECUTABLE} ${DUCKSKEIN_ROOT_DIR}/scripts/gen_core_seam_manifest.py
          --duckdb ${DUCKSKEIN_ROOT_DIR}/third_party/duckdb
          --base ${DUCKSKEIN_ROOT_DIR}/patches/core/UPSTREAM_BASE
          --seams ${DUCKSKEIN_ROOT_DIR}/scripts/core_seams.txt
          --out ${DUCKSKEIN_SEAM_MANIFEST_HPP}
  RESULT_VARIABLE _duckskein_manifest_result
  OUTPUT_VARIABLE _duckskein_manifest_summary
  ERROR_VARIABLE _duckskein_manifest_error
  OUTPUT_STRIP_TRAILING_WHITESPACE)
if(NOT _duckskein_manifest_result EQUAL 0)
  message(FATAL_ERROR "core seam manifest generation failed: ${_duckskein_manifest_error}")
endif()
message(STATUS "duckskein Core seams: ${_duckskein_manifest_summary}")
