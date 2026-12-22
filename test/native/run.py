#!/usr/bin/env python3
"""Runs the SQL tests of DuckDB with the shipped extension loaded. Usage: python3 test/native/run.py MODE [PATTERN...]

MODE is the name of a config, test/configs/duckskein_<MODE>.json, or "baseline", which does not load the extension.
Patterns select tests by path, such as 'test/sql/join/*'; all fast tests run by default.
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "artifact"))
from cluster import BUILD_DIR, EXTENSION, Session, free_port, start_worker  # noqa: E402

DUCKDB = ROOT / "third_party" / "duckdb"
# The build of DuckDB also registers the SQL tests of DuckSkein, which start a cluster of their own.
FAST_TESTS = ("~[.]", "~*/duckskein/test/sql/*")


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
                    env[f"DUCKSKEIN_WORKER_{i}"] = start_worker(sessions[-1])
            # Each test process is a coordinator, which needs a port of its own.
            pick_port = f"{sys.executable} {ROOT / 'test/artifact/cluster.py'}"
            with_port = shlex.quote(f'DUCKSKEIN_PORT=$({pick_port}) exec "$0" "$@"')
            # Catch wants tests that match one of the patterns in one argument, and all of them in several arguments.
            selection = [",".join(args.patterns)] if args.patterns else FAST_TESTS
            command = [
                *(sys.executable, "scripts/ci/run_tests.py", str(BUILD_DIR / "test/unittest"), *selection),
                *("--test-config", str(config), "--workers", args.jobs, "--max-retries", "0"),
                *("--batch-size", args.batch_size),
                *("--max-failures", "1000000", "--test-flags", f"--test-dir {DUCKDB} --temp-dir-root {temp}/tests"),
                *("--test-command", f"sh -c {with_port} {{binary}} {{flags}} -f {{test_list}}"),
            ]
            env.setdefault("DUCKSKEIN_PORT", str(free_port()))  # for listing the tests
            return subprocess.run(command, cwd=DUCKDB, env=env, check=False).returncode
        finally:
            for session in sessions:
                session.kill()


if __name__ == "__main__":
    sys.exit(main())
