PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXT_NAME=duckskein
EXT_CONFIG=${PROJ_DIR}extension_config.cmake
DUCKDB_SRCDIR=${PROJ_DIR}third_party/duckdb
GEN ?= ninja
# The loadable binary resolves DuckDB symbols from the process that loads it. With its own static copy, functions and
# types would exist twice, and plans that mix both cannot be serialized; the extension refuses to load that way.
EXTENSION_STATIC_BUILD ?= 0
# On Linux, executables keep their symbols to themselves by default. The shell has to share those of DuckDB.
EXT_FLAGS += -DEXPORT_DYNAMIC_SYMBOLS=1
# Pin the Compute Build's reported library version to the upstream base tag (v2.0.1) so official signed upstream
# extensions install and load cleanly against our ABI-compatible Core. DuckSkein still verifies source_id strictly.
UPSTREAM_DUCKDB_VERSION := $(shell awk 'NR==1 {print $$2}' ${PROJ_DIR}patches/core/UPSTREAM_BASE)
EXT_FLAGS += -DDUCKDB_EXPLICIT_VERSION=${UPSTREAM_DUCKDB_VERSION}
# The other SQL files are parts of test/native.
TESTS_BASE_DIRECTORY ?= test/sql/
# A test that fails now and then is a failure. By default, the test runner repeats it in CI.
T ?= "$(TESTS_BASE_DIRECTORY)*" --max-retries 0

include third_party/extension-ci-tools/makefiles/duckdb_extension.Makefile

# Runs the loadable binary and the shell of the release build as a cluster of processes.
.PHONY: test_artifact
test_artifact:
	python3 ${PROJ_DIR}test/artifact/test_artifact.py

# Verifies official signed upstream DuckDB extensions install, load, and run distributed on a 4-Worker release cluster.
.PHONY: test_official_extensions
test_official_extensions:
	python3 ${PROJ_DIR}test/artifact/test_official_extensions.py

# Runs the SQL tests of DuckDB with the loadable binary: first with distributed execution off, then on a cluster.
.PHONY: test_native
test_native:
	python3 ${PROJ_DIR}test/native/run.py off
	python3 ${PROJ_DIR}test/native/run.py on

# Compares random statements on a cluster of the release build with local runs. FUZZ_ARGS are the options of the program.
.PHONY: test_fuzz
test_fuzz:
	python3 ${PROJ_DIR}test/fuzz/run.py ${FUZZ_ARGS}

# Builds a self-contained Compute Build Python wheel with duckskein statically linked.
.PHONY: wheel
wheel:
	python3 ${PROJ_DIR}scripts/build_python_wheel.py ${WHEEL_ARGS}

# Runs the end-to-end Python test suite against the installed Compute Build wheel.
.PHONY: test_python
test_python:
	python3 -m pytest ${PROJ_DIR}test/python/ ${PYTEST_ARGS}
