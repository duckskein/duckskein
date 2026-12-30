#!/usr/bin/env python3
"""Compares random statements on a cluster with the same statements in one process (DSK-DIFF-006).

Usage: python3 test/fuzz/run.py [--seed N] [--queries N]

A seed always gives the same data and the same statements. If a statement gives another result on the cluster, the
program makes it as short as it can and prints it with the command that repeats it.
"""

import argparse
import csv
import random
import re
import shutil
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "artifact"))
from cluster import Cluster, SessionTimeout, SqlError  # noqa: E402

from data import random_tables  # noqa: E402
from queries import Generator, shrink  # noqa: E402

# Statements that share their tables and settings
STATEMENTS_PER_DATA_SET = 100
LOCAL_TIMEOUT_S = 10
CLUSTER_TIMEOUT_S = 60
SHRINK_TIME_S = 60
MAX_FAILURES = 10
# The share of the statements that must return rows on the cluster. Statements that it refuses, that fail or that
# return nothing prove little.
MIN_COMPARED = 0.5
SAME_ROWS = "same rows"
FAILED = "FAILED"
# Every data set uses some of these.
SETTINGS = (
    "duckskein_exchange_credit_bytes = 1048576",
    "duckskein_exchange_mode = 'object_store'; SET duckskein_exchange_spool_uri = '{directory}/spool'",
    "preserve_insertion_order = false",
    "default_null_order = 'nulls_first'",
    "default_order = 'desc'",
    "debug_force_external = true",
    "threads = 1",
    "TimeZone = 'America/New_York'",
)


class Failure(Exception):
    """The cluster gave another result than a local run."""


class DataSet:
    """Tables and settings, and a cluster that has them"""

    def __init__(self, seed, directory):
        rng = random.Random(seed)
        self.directory = directory
        self.tables = random_tables(rng, directory)
        self.settings = [f"SET {setting.format(directory=directory)};" for setting in SETTINGS if rng.random() < 0.25]
        self.keeps_order = not any("preserve_insertion_order" in setting for setting in self.settings)
        self.cluster = Cluster()
        try:
            self.cluster.coordinator.execute("SET duckskein_execution = 'off';")
            for table in self.tables:
                self.cluster.coordinator.execute("\n".join(table.files))
            self.prepare_session()
        except BaseException:
            self.close()
            raise

    def prepare_session(self):
        self.cluster.coordinator.execute("SET duckskein_execution = 'off';")
        for table in self.tables:
            self.cluster.coordinator.execute("\n".join(table.session))
        self.cluster.coordinator.execute("\n".join(self.settings))

    def restart(self):
        self.close()
        self.cluster = Cluster()
        self.prepare_session()

    def close(self):
        self.cluster.kill()

    def run(self, statement, mode, timeout):
        """Returns the rows of a statement and its error, one of which is None."""
        target = Path(self.directory, "copy")
        shutil.rmtree(target, ignore_errors=True)
        target.mkdir()
        try:
            rows = self.cluster.execute(str(statement.sql).replace("{target}", str(target)) + ";", mode, timeout)
            if statement.read_back:
                rows = self.cluster.execute(statement.read_back.replace("{target}", str(target)) + ";", "off", timeout)
        except SqlError as ex:
            if mode == "off" and "INTERNAL Error:" in str(ex):
                # Upstream DuckDB internal errors invalidate the Coordinator's DatabaseInstance before DuckSkein runs;
                # verify Workers are still alive and restart cleanly instead of blaming the cluster.
                for number, session in enumerate(self.cluster.sessions[1:], start=1):
                    try:
                        session.execute("SELECT 1;")
                    except SqlError as worker_ex:
                        self.restart()
                        raise Failure(f"process {number} of the cluster has crashed: {worker_ex}") from None
                self.restart()
                return None, str(ex)
            self.check_processes()
            return None, str(ex)
        return rows if statement.ordered else sorted(rows), None

    def check_processes(self):
        for number, session in enumerate(self.cluster.sessions):
            try:
                session.execute("SELECT 1;")
            except SqlError as ex:
                self.restart()
                raise Failure(f"process {number} of the cluster has crashed: {ex}") from None

    def compare(self, statement):
        """Returns how the comparison went, or raises Failure."""
        try:
            rows, error = self.run(statement, "off", LOCAL_TIMEOUT_S)
        except SessionTimeout:
            self.restart()
            return "too slow"
        if error and "INTERNAL Error:" in error:
            return "local internal error: " + error_kind(error)
        try:
            cluster_rows, cluster_error = self.run(statement, "force", CLUSTER_TIMEOUT_S)
        except SessionTimeout:
            self.restart()
            raise Failure(f"no result after {CLUSTER_TIMEOUT_S} s, but a local run finishes") from None
        if cluster_error and "UNSUPPORTED_STATEMENT" in cluster_error:
            return "refused: " + error_kind(cluster_error).partition("UNSUPPORTED_STATEMENT: ")[2]
        if cluster_error and error and error_kind(cluster_error) == error_kind(error):
            return "same error: " + error_kind(error)
        if error or cluster_error:
            local, cluster = error or f"{len(rows)} rows", cluster_error or f"{len(cluster_rows)} rows"
            raise Failure(f"local:   {local}\ncluster: {cluster}")
        if rows != cluster_rows:
            raise Failure(describe_difference(rows, cluster_rows))
        return SAME_ROWS if rows else "no rows"


def error_kind(error):
    # Which of several bad values is reported first is a matter of chance.
    return re.sub(r"'[^']*'|\"[^\"]*\"|\d+", "?", error.splitlines()[0])


def describe_difference(rows, cluster_rows):
    local, cluster = Counter(rows), Counter(cluster_rows)
    lines = [f"local: {len(rows)} rows, cluster: {len(cluster_rows)} rows"]
    if local == cluster:
        position = next(i for i, (a, b) in enumerate(zip(rows, cluster_rows)) if a != b)
        lines.append(f"the same rows in another order, from row {position} on")
        return "\n".join([*lines, f"  local:   {rows[position]}", f"  cluster: {cluster_rows[position]}"])
    lines += [f"  only local:   {row}" for row in list((local - cluster).elements())[:3]]
    lines += [f"  only cluster: {row}" for row in list((cluster - local).elements())[:3]]
    return "\n".join(lines)


def shorten(data, statement, failure):
    """Shortens a statement that failed, and returns the difference that is left."""
    deadline = time.monotonic() + SHRINK_TIME_S
    failures = [failure]

    def still_fails():
        if time.monotonic() > deadline:
            return False
        try:
            data.compare(statement)
        except Failure as ex:
            failures.append(ex)
            return True
        return False

    if not any(still_fails() for _ in range(5)):
        return f"{failure}\nnot repeatable: five more runs gave the right result"
    shrink(statement.sql, still_fails)
    return str(failures[-1])


def print_failure(data, statement, failure):
    print(f"statement:\n{statement.sql};\n\nshortened, with the tables that it needs:")
    difference = shorten(data, statement, failure)
    for table in data.tables:
        if re.search(rf"\b{table.name}\b", str(statement.sql)):
            print("\n".join([*table.files, *table.session]))
    print("\n".join([*data.settings, f"{statement.sql};", statement.read_back, difference]), flush=True)


def compare_statements(seed, numbers, verbose):
    """Returns how often each outcome occurred."""
    outcomes = Counter()
    data = None
    with tempfile.TemporaryDirectory(prefix="duckskein_fuzz_") as temp:
        try:
            for number in numbers:
                if data is None or number % STATEMENTS_PER_DATA_SET == 0:
                    if data:
                        data.close()
                    directory = Path(temp, str(number // STATEMENTS_PER_DATA_SET))
                    directory.mkdir()
                    data = DataSet(f"{seed}/{directory.name}", directory)
                rng = random.Random(f"{seed}/statement {number}")
                statement = Generator(rng, data.tables, data.keeps_order).statement()
                if verbose:
                    print(f"{statement.sql};", flush=True)
                try:
                    outcome = data.compare(statement)
                except Failure as ex:
                    outcome = FAILED
                    print(f"\n=== {FAILED}: python3 test/fuzz/run.py --seed {seed} --only {number}")
                    print_failure(data, statement, ex)
                outcomes[outcome] += 1
                if verbose:
                    print(f"-- {number}: {outcome}", flush=True)
                if outcomes[FAILED] == MAX_FAILURES:
                    print("too many failures")
                    break
        finally:
            if data:
                data.close()
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--queries", type=int, default=500, help="number of statements")
    parser.add_argument("--only", type=int, metavar="N", help="run only the statement with this number")
    parser.add_argument("--print", action="store_true", help="print all statements")
    args = parser.parse_args()

    # A list of all values of a table is longer than the module allows by default.
    csv.field_size_limit(sys.maxsize)
    numbers = range(args.queries) if args.only is None else [args.only]
    outcomes = compare_statements(args.seed, numbers, args.print)
    for outcome, count in outcomes.most_common():
        print(f"{count:6} {outcome}")
    if args.only is None and outcomes[SAME_ROWS] < MIN_COMPARED * outcomes.total():
        print(f"less than {MIN_COMPARED:.0%} of the statements returned rows on the cluster")
        return 1
    return 1 if outcomes[FAILED] else 0


if __name__ == "__main__":
    sys.exit(main())
