# Generates the Core seam manifest header from the git history of third_party/duckdb.
# Every seam commit on the fork branch carries "Seam:" trailers; see scripts/gen_core_seam_manifest.py.
set(DUCKSKEIN_ROOT_DIR ${CMAKE_CURRENT_LIST_DIR}/..)
set(DUCKSKEIN_GENERATED_INCLUDE_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
set(DUCKSKEIN_SEAM_MANIFEST_HPP ${DUCKSKEIN_GENERATED_INCLUDE_DIR}/duckskein/core_seam_manifest_generated.hpp)

# Re-run configure when seam inputs or the third_party/duckdb git HEAD/ref move.
set(_duckskein_manifest_deps
    "${DUCKSKEIN_ROOT_DIR}/patches/core/UPSTREAM_BASE"
    "${DUCKSKEIN_ROOT_DIR}/scripts/core_seams.txt"
    "${DUCKSKEIN_ROOT_DIR}/scripts/gen_core_seam_manifest.py")

find_package(Git QUIET)
if(Git_FOUND)
  execute_process(
    COMMAND ${GIT_EXECUTABLE} -C "${DUCKSKEIN_ROOT_DIR}/third_party/duckdb" rev-parse --git-dir
    RESULT_VARIABLE _duckskein_git_dir_res
    OUTPUT_VARIABLE _duckskein_git_dir
    OUTPUT_STRIP_TRAILING_WHITESPACE)
  if(_duckskein_git_dir_res EQUAL 0 AND NOT _duckskein_git_dir STREQUAL "")
    if(NOT IS_ABSOLUTE "${_duckskein_git_dir}")
      get_filename_component(_duckskein_git_dir "${DUCKSKEIN_ROOT_DIR}/third_party/duckdb/${_duckskein_git_dir}" ABSOLUTE)
    endif()
    if(EXISTS "${_duckskein_git_dir}/HEAD")
      list(APPEND _duckskein_manifest_deps "${_duckskein_git_dir}/HEAD")
      file(READ "${_duckskein_git_dir}/HEAD" _duckskein_head_contents)
      string(STRIP "${_duckskein_head_contents}" _duckskein_head_contents)
      if(_duckskein_head_contents MATCHES "^ref: (.+)$")
        set(_duckskein_ref_file "${_duckskein_git_dir}/${CMAKE_MATCH_1}")
        if(EXISTS "${_duckskein_ref_file}")
          list(APPEND _duckskein_manifest_deps "${_duckskein_ref_file}")
        elseif(EXISTS "${_duckskein_git_dir}/packed-refs")
          list(APPEND _duckskein_manifest_deps "${_duckskein_git_dir}/packed-refs")
        endif()
      endif()
    endif()
  endif()
endif()
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${_duckskein_manifest_deps})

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
