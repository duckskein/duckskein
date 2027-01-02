#!/usr/bin/env python3
"""End-to-end tests of the shipped artifact. Usage: python3 test/artifact/test_artifact.py [-v] [Class.test]

Results of distributed execution are compared, in order, with `duckskein_execution = 'off'` on the same files.
"""

import json
import os
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from cluster import CLI, EXTENSION, ROOT, Cluster, Session, SqlError, start_worker

FILES = 6
ROWS_PER_FILE = 20_000


class ArtifactTest(unittest.TestCase):
    """Base of tests that share one cluster and one data set per class."""

    maxDiff = 2000

    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="duckskein_artifact_")
        cls.addClassCleanup(cls.temp.cleanup)
        cls.dir = Path(cls.temp.name)
        cls.cluster = Cluster()
        cls.addClassCleanup(cls.cluster.kill)
        cls.write_data()

    @classmethod
    def write_data(cls):
        pass

    @classmethod
    def write_files(cls, name, select, files=FILES, rows=ROWS_PER_FILE):
        """Writes the rows of `select`, which reads the row number `i`, to one parquet file per range of i."""
        (cls.dir / name).mkdir()
        cls.cluster.coordinator.execute("SET duckskein_execution = 'off';")
        for f in range(files):
            cls.cluster.coordinator.execute(
                f"COPY (SELECT {select} FROM range({f * rows}, {(f + 1) * rows}) r(i)) "
                f"TO '{cls.dir}/{name}/{f}.parquet' (FORMAT parquet);"
            )
        return f"'{cls.dir}/{name}/*.parquet'"

    def assert_distributed(self, sql):
        # `force` fails if workers can run no part of the statement
        self.cluster.execute(f"EXPLAIN {sql}", "force")

    def assert_same_as_local(self, sql):
        self.assertEqual(self.cluster.execute(sql, "force"), self.cluster.execute(sql, "off"), sql)


class CommonQueries(ArtifactTest):
    """Statements any user runs in the first minutes."""

    @classmethod
    def write_data(cls):
        cls.fact = cls.write_files(
            "fact",
            "i AS id, i % 97 AS k, i % 5 AS g, (i * 7 % 1000)::DECIMAL(12, 2) AS d, 's' || i % 1000 AS s, "
            "CASE WHEN i % 11 = 0 THEN NULL ELSE i % 13 END AS n",
        )
        cls.dim = cls.write_files("dim", "i AS k, 'name' || i AS name", rows=20)

    def test_distributed_results_match_local(self):
        queries = [
            "SELECT count(*) FROM {fact}",
            "SELECT count(*) FROM {fact} WHERE id < 1000",
            "SELECT count(n), sum(n), min(n), max(n) FROM {fact}",
            "SELECT count(DISTINCT s) FROM {fact}",
            "SELECT sum(id + 1) FROM {fact}",
            "SELECT avg(d), avg(id) FROM {fact}",
            "SELECT count(*) FROM {fact} WHERE s LIKE '%99'",
            "SELECT count(*) FROM {fact} WHERE id BETWEEN 10 AND 70000",
            "SELECT count(*) FILTER (WHERE n IS NULL) FROM {fact}",
            "SELECT g, count(*), sum(d), avg(d) FROM {fact} GROUP BY g ORDER BY g",
            "SELECT count(*) FROM {fact} f JOIN {dim} USING (k)",
            "SELECT name, count(*) c FROM {fact} f JOIN {dim} USING (k) GROUP BY name ORDER BY c DESC, name LIMIT 5",
            "SELECT count(*) FROM {fact} WHERE d > (SELECT avg(d) FROM {fact})",
            "SELECT count(*) FROM {fact} WHERE k NOT IN (SELECT k FROM {dim} WHERE k < 50)",
            "SELECT g, k, count(*) FROM {fact} GROUP BY ROLLUP (g, k) ORDER BY ALL LIMIT 20",
            "SELECT id, sum(d) OVER (PARTITION BY k ORDER BY id) FROM {fact} ORDER BY id LIMIT 50",
        ]
        for template in queries:
            sql = template.format(fact=self.fact, dim=self.dim) + ";"
            with self.subTest(sql=template):
                self.assert_distributed(sql)
                self.assert_same_as_local(sql)

    def test_prepared_statement(self):
        self.cluster.coordinator.execute(f"PREPARE p AS SELECT count(*) FROM {self.fact} WHERE id < $1;")
        for bound in (10, 1000, 100000):
            self.assertEqual(self.cluster.execute(f"EXECUTE p({bound});", "force"), [(str(bound),)])


class ResultOrder(ArtifactTest):
    @classmethod
    def write_data(cls):
        cls.rows = cls.write_files("rows", "hash(i) % 1000000007 AS k, i", rows=500_000)

    def test_order_by_returns_sorted_rows(self):
        sql = f"SELECT k FROM {self.rows} ORDER BY k;"
        self.assert_distributed(sql)
        keys = [int(k) for (k,) in self.cluster.execute(sql, "force")]
        self.assertEqual(len(keys), FILES * 500_000)
        inversions = sum(a > b for a, b in zip(keys, keys[1:]))
        self.assertEqual(inversions, 0)

    def test_limit_returns_the_first_rows(self):
        for sql in (
            f"SELECT i FROM {self.rows} LIMIT 5;",
            f"SELECT i FROM {self.rows} WHERE i % 7 = 3 LIMIT 5 OFFSET 2;",
        ):
            with self.subTest(sql=sql):
                self.assert_distributed(sql)
                self.assert_same_as_local(sql)


class EmptyBuildPartition(ArtifactTest):
    """A join with one distinct build key leaves the build side of most partitions empty.

    Such a partition ends at once, while the producers of its probe side still hold more rows than it has credit for.
    """

    @classmethod
    def write_data(cls):
        cls.probe = cls.write_files("probe", "i AS k, repeat('x', 100) || i AS pad", rows=500_000)
        cls.build = cls.write_files("build", "7 AS k, i AS w", rows=20_000)

    def test_join_with_one_build_key(self):
        # The key of the probe side is no column, so that there is no runtime filter and all probe rows are sent.
        # Disable compression so repetitive probe padding is not compressed below the per-producer credit window.
        self.cluster.coordinator.execute("SET duckskein_exchange_compression = 'none';")
        self.addCleanup(self.cluster.coordinator.execute, "SET duckskein_exchange_compression = 'auto';")
        sql = f"SELECT count(*), min(pad), max(w) FROM {self.probe} p JOIN {self.build} b ON p.k + 0 = b.k;"
        self.assert_distributed(sql)
        self.assert_same_as_local(sql)


class LocalOnlyStatements(ArtifactTest):
    """`on` leaves statements that workers cannot run to DuckDB, and `force` says why."""

    def test_rejected_rows_are_stored_in_the_session(self):
        path = self.dir / "rejects.csv"
        path.write_text("a\n1\nx\n3\n")
        sql = f"SELECT * FROM read_csv('{path}', columns = {{'a': 'INTEGER'}}, header = true, store_rejects = true);"
        with self.assertRaisesRegex(SqlError, "UNSUPPORTED_STATEMENT.*rejected rows"):
            self.cluster.execute(sql, "force")
        self.assertEqual(self.cluster.execute(sql, "on"), [("1",), ("3",)])
        rejects = self.cluster.coordinator.execute("SELECT line, csv_line FROM reject_errors;")
        self.assertEqual(rejects, [("3", "x")])


class KilledProcesses(ArtifactTest):
    """Processes that end without a word in the middle of a query. The cluster of the class only observes."""

    # More rows than anybody can join
    ENDLESS = "SELECT count(*) FROM {rows} a JOIN {rows} b USING (g) JOIN {rows} c USING (g) WHERE a.i + b.i <> c.i;"
    SUMS = "SELECT g, count(*), sum(i) FROM {rows} GROUP BY g ORDER BY g;"

    @classmethod
    def write_data(cls):
        cls.rows = cls.write_files("rows", "i, i % 3 AS g")
        cls.sums = cls.cluster.execute(cls.SUMS.format(rows=cls.rows), "off")

    def setUp(self):
        self.victims = Cluster()
        self.addCleanup(self.victims.kill)
        self.observer = self.cluster.coordinator
        self.observer.execute("CALL duckskein_create_cluster('victims');")
        self.addCleanup(self.observer.execute, "CALL duckskein_drop_cluster('victims');")
        for session in self.victims.sessions:
            self.observer.execute(f"CALL duckskein_add_worker('victims', '{session.endpoint}');")
        self.errors = []
        self.query = threading.Thread(target=self.run_endless_query)
        self.query.start()
        self.wait_for_active_queries({session.endpoint: "1" for session in self.victims.sessions}, 30)

    def run_endless_query(self):
        try:
            self.victims.execute(self.ENDLESS.format(rows=self.rows), "force")
        except SqlError as error:
            self.errors.append(str(error))

    def wait_for_active_queries(self, expected, limit_s):
        """Waits until exactly the workers in `expected` are available, with so many queries."""
        end = time.monotonic() + limit_s
        # The process that observes is a worker of all its clusters.
        expected = {**expected, self.observer.endpoint: "0"}
        while True:
            rows = self.observer.execute(
                "SELECT endpoint, active_queries FROM duckskein_workers('victims') WHERE available;"
            )
            if dict(rows) == expected:
                return
            self.assertLess(time.monotonic(), end, f"{rows} instead of {expected}")

    def test_worker(self):
        """DSK-FAIL-008"""
        coordinator, killed, other = self.victims.sessions
        os.kill(killed.pid, signal.SIGKILL)
        self.query.join(timeout=5)
        self.assertFalse(self.query.is_alive())
        self.assertRegex(self.errors[0], f"WORKER_LOST.*{killed.endpoint}")
        self.wait_for_active_queries({coordinator.endpoint: "0", other.endpoint: "0"}, 5)
        workers = coordinator.execute("SELECT endpoint, available FROM duckskein_workers();")
        self.assertCountEqual(
            workers, [(coordinator.endpoint, "true"), (killed.endpoint, "false"), (other.endpoint, "true")]
        )
        self.assertEqual(self.victims.execute(self.SUMS.format(rows=self.rows), "force"), self.sums)

    def test_coordinator(self):
        """DSK-FAIL-006"""
        coordinator, *workers = self.victims.sessions
        os.kill(coordinator.pid, signal.SIGKILL)
        self.query.join()
        self.wait_for_active_queries({worker.endpoint: "0" for worker in workers}, 5)
        self.observer.execute(f"CALL duckskein_remove_worker('victims', '{coordinator.endpoint}');")
        self.observer.execute("SET duckskein_cluster = 'victims';")
        self.addCleanup(self.observer.execute, "SET duckskein_cluster = 'artifact';")
        self.assertEqual(self.cluster.execute(self.SUMS.format(rows=self.rows), "force"), self.sums)


class RelativePaths(unittest.TestCase):
    """Workers run in other directories than the coordinator."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="duckskein_artifact_")
        self.addCleanup(temp.cleanup)
        self.dirs = {name: Path(temp.name, name) for name in ("coordinator", "worker")}
        # The same relative names hold other rows in the working directory of the workers.
        for factor, directory in enumerate(self.dirs.values(), start=1):
            (directory / "rel").mkdir(parents=True)
            writer = Session(cwd=directory, load_extension=False)
            for f in range(FILES):
                writer.execute(
                    f"COPY (SELECT i * {factor} AS k FROM range({f * 1000}, {f * 1000 + 1000}) r(i)) "
                    f"TO 'rel/{f}.parquet';"
                )
            writer.close()
        self.cluster = Cluster(coordinator_cwd=self.dirs["coordinator"], worker_cwd=self.dirs["worker"])
        self.addCleanup(self.cluster.kill)

    def test_relative_paths_are_those_of_the_coordinator(self):
        for sql in (
            "SELECT sum(k) FROM 'rel/*.parquet';",
            "SELECT sum(k) FROM read_parquet(['rel/0.parquet', 'rel/4.parquet', './rel/2.parquet']);",
        ):
            with self.subTest(sql=sql):
                self.assertEqual(self.cluster.execute(sql, "force"), self.cluster.execute(sql, "off"))

    def test_relative_names_in_the_result_are_read_locally(self):
        sql = "SELECT filename, sum(k) FROM 'rel/*.parquet' GROUP BY filename ORDER BY filename;"
        with self.assertRaisesRegex(SqlError, "UNSUPPORTED_STATEMENT.*names that the statement uses"):
            self.cluster.execute(sql, "force")
        self.assertEqual(self.cluster.execute(sql, "on"), self.cluster.execute(sql, "off"))

    def test_relative_spool_uri_uses_coordinator_cwd(self):
        self.cluster.coordinator.execute("SET duckskein_exchange_mode = 'object_store';")
        self.cluster.coordinator.execute("SET duckskein_exchange_spool_uri = 'rel_spool';")
        try:
            sql = "SELECT k % 17 AS g, sum(k) FROM 'rel/*.parquet' GROUP BY g ORDER BY g;"
            self.assertEqual(self.cluster.execute(sql, "force"), self.cluster.execute(sql, "off"))
            self.assertTrue((self.dirs["coordinator"] / "rel_spool").is_dir())
            self.assertFalse((self.dirs["worker"] / "rel_spool").exists())
        finally:
            self.cluster.coordinator.execute("RESET duckskein_exchange_spool_uri;")
            self.cluster.coordinator.execute("RESET duckskein_exchange_mode;")


class WorkerHealthcheck(unittest.TestCase):
    """Protocol-aware HELLO healthcheck in packaging/docker/duckskein-worker.sh (M5-A9)."""

    SCRIPT = ROOT / "packaging" / "docker" / "duckskein-worker.sh"

    def _run_healthcheck(self, env_extra):
        env = dict(os.environ)
        for key in (
            "DUCKDB_BIN",
            "DUCKSKEIN_EXTENSION_PATH",
            "DUCKSKEIN_ENDPOINT",
            "DUCKSKEIN_CLUSTER_CONFIG",
            "DUCKSKEIN_TLS_CERT_PATH",
            "DUCKSKEIN_TLS_KEY_PATH",
            "DUCKSKEIN_TLS_CA_PATH",
            "DUCKSKEIN_INSECURE_PLAINTEXT",
        ):
            env.pop(key, None)
        env["DUCKDB_BIN"] = str(CLI)
        env["DUCKSKEIN_EXTENSION_PATH"] = str(EXTENSION)
        env.update(env_extra)
        return subprocess.run(
            ["bash", str(self.SCRIPT), "--healthcheck"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_healthcheck_reports_healthy_stopped_and_mtls_workers(self):
        # Healthy plaintext loopback Worker passes protocol HELLO healthcheck.
        worker = Session()
        self.addCleanup(worker.kill)
        endpoint = start_worker(worker)

        ok = self._run_healthcheck({"DUCKSKEIN_ENDPOINT": endpoint})
        self.assertEqual(ok.returncode, 0, f"healthy worker failed healthcheck: {ok.stderr}")

        # Stopped Worker fails healthcheck cleanly.
        worker.execute("CALL duckskein_stop_worker(1000);")
        stopped = self._run_healthcheck({"DUCKSKEIN_ENDPOINT": endpoint})
        self.assertNotEqual(stopped.returncode, 0, "stopped worker unexpectedly passed healthcheck")

        # mTLS Worker configured via DUCKSKEIN_CLUSTER_CONFIG passes HELLO healthcheck without TLS errors.
        if not shutil.which("openssl"):
            return
        temp = tempfile.TemporaryDirectory(prefix="duckskein_hc_tls_")
        self.addCleanup(temp.cleanup)
        tdir = Path(temp.name)
        ext_cfg = tdir / "san.cnf"
        ext_cfg.write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=v3\nprompt=no\n"
            "[dn]\nCN=127.0.0.1\n"
            "[v3]\nsubjectAltName=IP:127.0.0.1\n",
            encoding="utf-8",
        )
        key_path = tdir / "node.key"
        cert_path = tdir / "node.pem"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-days",
                "1",
                "-keyout",
                str(key_path),
                "-out",
                str(cert_path),
                "-config",
                str(ext_cfg),
            ],
            check=True,
            capture_output=True,
            text=True,
        )

        tls_worker = Session()
        self.addCleanup(tls_worker.kill)
        tls_worker.execute(f"SET GLOBAL duckskein_tls_cert_path = '{cert_path}';")
        tls_worker.execute(f"SET GLOBAL duckskein_tls_key_path = '{key_path}';")
        tls_worker.execute(f"SET GLOBAL duckskein_tls_ca_path = '{cert_path}';")
        tls_endpoint = start_worker(tls_worker)

        cfg_path = tdir / "cluster.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "worker_endpoint": tls_endpoint,
                    "tls": {
                        "cert_path": str(cert_path),
                        "key_path": str(key_path),
                        "ca_path": str(cert_path),
                        "insecure_plaintext": False,
                    },
                    "clusters": [],
                }
            ),
            encoding="utf-8",
        )

        mtls_ok = self._run_healthcheck({"DUCKSKEIN_CLUSTER_CONFIG": str(cfg_path)})
        self.assertEqual(mtls_ok.returncode, 0, f"mTLS healthcheck failed: {mtls_ok.stderr}")

        # Missing TLS credentials against an mTLS Worker must fail healthcheck.
        mtls_bad = self._run_healthcheck({"DUCKSKEIN_ENDPOINT": tls_endpoint})
        self.assertNotEqual(mtls_bad.returncode, 0, "plaintext probe unexpectedly passed against mTLS worker")


if __name__ == "__main__":
    os.chdir(Path(__file__).parent)
    unittest.main()
