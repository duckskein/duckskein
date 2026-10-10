PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXT_NAME=duckskein
EXT_CONFIG=${PROJ_DIR}extension_config.cmake
DUCKDB_SRCDIR=${PROJ_DIR}third_party/duckdb
GEN ?= ninja

include third_party/extension-ci-tools/makefiles/duckdb_extension.Makefile
