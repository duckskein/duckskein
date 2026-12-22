"""Runs clusters of the shipped artifact: the DuckDB CLI of a release build that loads duckskein.duckdb_extension.

The C++ suites link the extension and DuckDB into one binary. Only processes that load the built extension file show
what users get, so everything here goes through the CLI and separate worker processes.
"""

import csv
import io
import os
import queue
import socket
import subprocess
import tempfile
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BUILD_DIR = Path(os.environ.get("DUCKSKEIN_ARTIFACT_BUILD_DIR", ROOT / "build" / "release"))
CLI = BUILD_DIR / "duckdb"
EXTENSION = Path(
    os.environ.get("DUCKSKEIN_ARTIFACT_EXTENSION", BUILD_DIR / "extension/duckskein/duckskein.duckdb_extension")
)
DEFAULT_TIMEOUT_S = 60.0
NULL = "<NULL>"
PORT_ATTEMPTS = 5


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class SqlError(Exception):
    """A statement failed; the message is what the CLI printed."""


class SessionTimeout(Exception):
    """A statement did not finish in time. The session is killed."""


class Session:
    """One CLI process that executes statements in order and returns their rows as text."""

    def __init__(self, cwd=None, load_extension=True, threads=2, env=None):
        self._errors = tempfile.TemporaryFile()
        self._error_offset = 0
        self._statements = 0
        self._process = subprocess.Popen(
            [str(CLI), "-no-agent", "-unsigned"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._errors,
            cwd=cwd,
            env=env,
            text=True,
        )
        self._lines = queue.Queue()
        self._reader = threading.Thread(target=self._read_output, daemon=True)
        self._reader.start()
        # colour codes of a warning would end up on the line of the marker that ends a statement
        self.execute(f".highlight_errors off\n.mode csv\n.headers off\n.nullvalue {NULL}\nSET threads = {threads};")
        if load_extension:
            self.execute(f"LOAD '{EXTENSION}';")

    @property
    def pid(self):
        return self._process.pid

    def _read_output(self):
        for line in self._process.stdout:
            self._lines.put(line)
        self._lines.put(None)

    def _take_errors(self):
        # the CLI writes an error before it runs the .print that follows, so all of it has arrived by now
        self._errors.seek(self._error_offset)
        text = self._errors.read().decode(errors="replace")
        self._error_offset += len(text.encode())
        return text.strip()

    def execute(self, sql, timeout=DEFAULT_TIMEOUT_S):
        """Runs SQL and returns all rows it printed. Raises SqlError if any statement failed."""
        return [tuple(row) for row in csv.reader(io.StringIO(self.print(sql, timeout)))]

    def print(self, sql, timeout=DEFAULT_TIMEOUT_S):
        """Like execute, but returns the output as it is: the CLI does not print EXPLAIN as CSV."""
        self._statements += 1
        marker = f"--done-{self._statements}--"
        try:
            self._process.stdin.write(f"{sql}\n.print {marker}\n")
            self._process.stdin.flush()
        except BrokenPipeError:
            raise SqlError(f"the process has exited: {self._take_errors()}") from None
        output = []
        while True:
            try:
                line = self._lines.get(timeout=timeout)
            except queue.Empty:
                self.kill()
                raise SessionTimeout(f"no result after {timeout} s: {sql}") from None
            if line is None:
                raise SqlError(f"the process has exited: {self._take_errors()}")
            if line.rstrip("\n") == marker:
                break
            output.append(line)
        errors = self._take_errors()
        if errors:
            raise SqlError(errors)
        return "".join(output)

    def close(self):
        """Ends the process the way a user does, and returns its exit code."""
        try:
            self._process.stdin.close()
            self._process.wait(timeout=DEFAULT_TIMEOUT_S)
        except (BrokenPipeError, subprocess.TimeoutExpired):
            pass
        return self.kill()

    def kill(self):
        """Ends the process if it still runs, and returns its exit code."""
        self._process.kill()
        self._process.wait()
        self._reader.join()
        for stream in (self._process.stdin, self._process.stdout, self._errors):
            try:
                stream.close()
            except BrokenPipeError:
                pass
        return self._process.returncode


def start_worker(session):
    """Starts the worker service of a session on a free port and returns its endpoint."""
    for attempt in range(PORT_ATTEMPTS):
        endpoint = f"127.0.0.1:{free_port()}"
        try:
            session.execute(f"CALL duckskein_start_worker('{endpoint}');")
            return endpoint
        except SqlError:
            # another process can take the port between the probe and the start
            if attempt + 1 == PORT_ATTEMPTS:
                raise


class Cluster:
    """A coordinator, which is also a worker, and `workers - 1` further worker processes on loopback."""

    def __init__(self, workers=3, threads=2, worker_cwd=None, coordinator_cwd=None):
        self.sessions = []
        try:
            self.coordinator = self._start(threads, coordinator_cwd)
            self.workers = [self._start(threads, worker_cwd) for _ in range(workers - 1)]
            self.coordinator.execute("CALL duckskein_create_cluster('artifact');")
            for worker in self.workers:
                self.coordinator.execute(f"CALL duckskein_add_worker('artifact', '{worker.endpoint}');")
            self.coordinator.execute("SET duckskein_cluster = 'artifact';")
        except BaseException:
            self.kill()
            raise

    def _start(self, threads, cwd):
        session = Session(cwd=cwd, threads=threads)
        self.sessions.append(session)
        session.endpoint = start_worker(session)
        return session

    def execute(self, sql, mode, timeout=DEFAULT_TIMEOUT_S):
        self.coordinator.execute(f"SET duckskein_execution = '{mode}';")
        return self.coordinator.execute(sql, timeout=timeout)

    def kill(self):
        for session in self.sessions:
            session.kill()

    def close(self):
        """Closes the coordinator first, then the workers, and returns all exit codes."""
        return [session.close() for session in self.sessions]


if __name__ == "__main__":
    print(free_port())
