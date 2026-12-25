#!/usr/bin/env python3
"""Runs the SQL tests of DuckDB with the shipped extension loaded. Usage: python3 test/native/run.py MODE [PATTERN...]

MODE is the name of a config, test/configs/duckskein_<MODE>.json, or "baseline", which does not load the extension.
Patterns select tests by path, such as 'test/sql/join/*'; all fast tests run by default.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "artifact"))
from cluster import BUILD_DIR, EXTENSION, Session, start_worker  # noqa: E402

DUCKDB = ROOT / "third_party" / "duckdb"
# The build of DuckDB also registers the SQL tests of DuckSkein, which start a cluster of their own.
FAST_TESTS = ("~[.]", "~*/test/sql/duckskein/*")
# Upstream DuckDB tests that require >= 3 threads (fail on 2-core runners with default threads,
# whereas overriding max_threads globally breaks test/sql/settings/reset/reset_threads.test).
MULTI_THREAD_TESTS = (
    "test/sql/settings/operator_memory_limit.test",
    "test/sql/storage/test_eviction_queue_dead_nodes_underflow.test",
    "test/sql/aggregate/grouping_sets/many_duplicate_grouping_sets.test",
)
# If every statement ran locally, all tests would pass as well. So each worker remembers which queries open files.
# There are more than 600 of them in the fast tests.
MIN_QUERIES_OF_WORKER = 400
LOG_FILES = """
    SET logging_sink = 'memory';
    SET logging_mode = 'ENABLE_SELECTED';
    SET logging_level = 'TRACE';
    SET enabled_log_types = 'FileSystem';
"""


def run_batch(selection, config, args, temp, env):
    command = [
        *(sys.executable, "scripts/ci/run_tests.py", str(BUILD_DIR / "test/unittest"), *selection),
        *("--test-config", str(config), "--workers", args.jobs, "--max-retries", "0"),
        *("--batch-size", args.batch_size),
        *("--max-failures", "1000000", "--test-flags", f"--test-dir {DUCKDB} --temp-dir-root {temp}/tests"),
    ]
    return subprocess.run(command, cwd=DUCKDB, env=env, check=False).returncode


def run_tests(args, config, temp, env):
    if args.patterns:
        # Catch wants tests that match one of several patterns in one argument, and all of them in several arguments.
        return run_batch([",".join(args.patterns)], config, args, temp, env)
    if (os.cpu_count() or 1) >= 4:
        return run_batch(FAST_TESTS, config, args, temp, env)
    failed = run_batch((*FAST_TESTS, *(f"~{test}" for test in MULTI_THREAD_TESTS)), config, args, temp, env)
    if failed:
        return failed
    four_threads = Path(temp, "four_threads.json")
    four_threads.write_text(json.dumps({"extends": [str(config.resolve())], "max_threads": 4}))
    return run_batch([",".join(MULTI_THREAD_TESTS)], four_threads, args, temp, env)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode")
    parser.add_argument("patterns", nargs="*")
    parser.add_argument("--jobs", default="50%", help="number of test processes, or a share of the CPUs")
    parser.add_argument("--batch-size", default="10", help="number of tests that one process runs")
    args = parser.parse_args()

    sessions = []
    # The expected results of the tests are in UTC. The time zone of the machine matters once ICU is loaded.
    env = dict(os.environ, TZ="UTC", DUCKSKEIN_ARTIFACT_EXTENSION=str(EXTENSION))
    with tempfile.TemporaryDirectory(prefix="duckskein_native_") as temp:
        if args.mode == "baseline":
            config = Path(temp, "baseline.json")
            config.write_text(json.dumps({"description": "baseline", "skip_compiled": "true"}))
        else:
            config = ROOT / "test" / "configs" / f"duckskein_{args.mode}.json"
        try:
            if "init_sqllogic" in json.loads(config.read_text()):
                for i in (1, 2):
                    sessions.append(Session(cwd=DUCKDB, env=env))
                    sessions[-1].execute(LOG_FILES)
                    env[f"DUCKSKEIN_WORKER_{i}"] = start_worker(sessions[-1])
            failed = run_tests(args, config, temp, env)
            if not failed and not args.patterns:
                for session in sessions:
                    queries = int(session.execute("SELECT count(DISTINCT context_id) FROM duckdb_logs;")[0][0])
                    print(f"a worker has read files for {queries} queries")
                    if queries < MIN_QUERIES_OF_WORKER:
                        print(f"error: fewer than {MIN_QUERIES_OF_WORKER}; most statements must have run locally")
                        failed = 1
            return failed
        finally:
            for session in sessions:
                session.kill()


if __name__ == "__main__":
    sys.exit(main())
