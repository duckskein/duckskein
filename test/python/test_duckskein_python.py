"""End-to-end tests for the DuckSkein Compute Build Python wheel (DSK-IFACE-014, DSK-IFACE-015, DSK-CLUSTER-019, DSK-FAIL-014)."""

from __future__ import annotations

import importlib.metadata
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

WORKER_SCRIPT = r"""
import json
import sys
import duckdb

con = duckdb.connect()
con.execute("SET threads = 2")
endpoint = con.execute("CALL duckskein_start_worker('127.0.0.1:0')").fetchone()[0]
print(f"READY {endpoint}", flush=True)

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    if line == "STOP":
        con.execute("CALL duckskein_stop_worker(5000)")
        print("OK stopped", flush=True)
        break
    if line.startswith("SQL "):
        sql = line[4:]
        try:
            rows = con.execute(sql).fetchall()
            print("OK " + json.dumps(rows, default=str), flush=True)
        except Exception as exc:
            print("ERR " + json.dumps(str(exc)), flush=True)
"""


class PythonWorker:
    """An independent Python subprocess running a DuckSkein Worker from the same wheel."""

    def __init__(self) -> None:
        self._proc = subprocess.Popen(
            [sys.executable, "-u", "-c", WORKER_SCRIPT],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert self._proc.stdout is not None
        ready = self._proc.stdout.readline().strip()
        if not ready.startswith("READY "):
            stderr = self._proc.stderr.read() if self._proc.stderr else ""
            self.kill()
            raise RuntimeError(f"Worker failed to start: stdout={ready!r}, stderr={stderr!r}")
        self.endpoint = ready.split(" ", 1)[1]

    def sql(self, query: str) -> list:
        assert self._proc.stdin is not None and self._proc.stdout is not None
        self._proc.stdin.write(f"SQL {query}\n")
        self._proc.stdin.flush()
        reply = self._proc.stdout.readline().strip()
        if reply.startswith("OK "):
            return json.loads(reply[3:])
        if reply.startswith("ERR "):
            raise RuntimeError(json.loads(reply[4:]))
        raise RuntimeError(f"Unexpected worker reply: {reply!r}")

    def close(self) -> None:
        if self._proc.poll() is not None:
            return
        try:
            if self._proc.stdin and not self._proc.stdin.closed:
                self._proc.stdin.write("STOP\n")
                self._proc.stdin.flush()
            self._proc.wait(timeout=10)
        except Exception:
            self.kill()

    def kill(self) -> None:
        if self._proc.poll() is None:
            self._proc.kill()
            self._proc.wait(timeout=5)


def read_metrics(con: duckdb.DuckDBPyConnection) -> dict[str, tuple[str, int]]:
    rows = con.execute("SELECT metric_name, metric_type, value FROM duckskein_metrics()").fetchall()
    names = [r[0] for r in rows]
    assert names == sorted(names)
    return {name: (mtype, int(val)) for name, mtype, val in rows}


def write_parquet_dataset(root: Path) -> tuple[str, str]:
    fact_dir = root / "fact"
    dim_dir = root / "dim"
    fact_dir.mkdir(parents=True, exist_ok=True)
    dim_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET duckskein_execution = 'off'")
    for idx in range(6):
        start = idx * 2000
        con.execute(
            f"COPY (SELECT range AS id, range % 50 AS k, (range * 3 % 100)::DOUBLE AS amount, "
            f"'g' || (range % 7) AS grp FROM range({start}, {start + 2000})) "
            f"TO '{fact_dir / f'{idx}.parquet'}' (FORMAT parquet)"
        )
    for idx in range(3):
        start = idx * 20
        con.execute(
            f"COPY (SELECT range AS k, 'label_' || range AS label FROM range({start}, {start + 20})) "
            f"TO '{dim_dir / f'{idx}.parquet'}' (FORMAT parquet)"
        )
    con.close()
    return f"'{fact_dir}/*.parquet'", f"'{dim_dir}/*.parquet'"


@pytest.fixture()
def cluster(tmp_path: Path):
    workers = [PythonWorker(), PythonWorker()]
    con = duckdb.connect()
    con.execute("SET threads = 2")
    coord_ep = con.execute("CALL duckskein_start_worker('127.0.0.1:0')").fetchone()[0]
    con.execute("CALL duckskein_create_cluster('pycluster')")
    for w in workers:
        con.execute(f"CALL duckskein_add_worker('pycluster', '{w.endpoint}')")
    con.execute("SET duckskein_cluster = 'pycluster'")
    fact, dim = write_parquet_dataset(tmp_path)
    try:
        yield {
            "con": con,
            "coord_ep": coord_ep,
            "workers": workers,
            "fact": fact,
            "dim": dim,
            "dir": tmp_path,
        }
    finally:
        try:
            con.execute("CALL duckskein_stop_worker(5000)")
        finally:
            con.close()
            for w in workers:
                w.close()


def test_builtin_duckskein_surface() -> None:
    expected_core_version = (
        (Path(__file__).resolve().parents[2] / "patches" / "core" / "UPSTREAM_BASE")
        .read_text(encoding="utf-8")
        .splitlines()[0]
        .split()[1]
    )
    assert "+duckskein" in importlib.metadata.version("duckdb")
    con = duckdb.connect()
    try:
        assert con.execute("PRAGMA version").fetchone()[0] == expected_core_version
        # Statically linked duckskein is already loaded and load_extension is idempotent.
        con.load_extension("duckskein")
        settings = [
            row[0]
            for row in con.execute(
                "SELECT name FROM duckdb_settings() WHERE name LIKE 'duckskein_%' ORDER BY name"
            ).fetchall()
        ]
        assert settings == [
            "duckskein_cluster",
            "duckskein_exchange_compression",
            "duckskein_exchange_credit_bytes",
            "duckskein_exchange_mode",
            "duckskein_exchange_spool_uri",
            "duckskein_execution",
            "duckskein_insecure_plaintext",
            "duckskein_max_concurrent_queries",
            "duckskein_runtime_filter_max_wait_ms",
            "duckskein_tls_ca_path",
            "duckskein_tls_cert_path",
            "duckskein_tls_key_path",
        ]
        functions = [
            row[0]
            for row in con.execute(
                "SELECT DISTINCT function_name FROM duckdb_functions() "
                "WHERE function_name LIKE 'duckskein_%' ORDER BY function_name"
            ).fetchall()
        ]
        assert functions == [
            "duckskein_add_worker",
            "duckskein_cancel_query",
            "duckskein_clusters",
            "duckskein_create_cluster",
            "duckskein_drop_cluster",
            "duckskein_exchange",
            "duckskein_last_placement",
            "duckskein_load_cluster",
            "duckskein_metrics",
            "duckskein_queries",
            "duckskein_remove_worker",
            "duckskein_save_cluster",
            "duckskein_snapshot_scan",
            "duckskein_start_worker",
            "duckskein_stop_worker",
            "duckskein_workers",
        ]
        metrics = read_metrics(con)
        assert len(metrics) == 32
        assert metrics["clusters_configured"] == ("gauge", 0)
        assert metrics["buffer_memory_limit_bytes"][1] > 0
    finally:
        con.close()


def test_multiprocess_cluster_queries_and_explain(cluster) -> None:
    con = cluster["con"]
    fact, dim = cluster["fact"], cluster["dim"]

    queries = [
        f"SELECT grp, count(*) AS c, sum(amount) AS total FROM {fact} GROUP BY grp ORDER BY grp",
        f"SELECT d.label, count(*) AS c, sum(f.id) AS s FROM {fact} f JOIN {dim} d USING (k) "
        f"GROUP BY d.label ORDER BY c DESC, d.label LIMIT 10",
        f"SELECT id, sum(amount) OVER (PARTITION BY grp ORDER BY id) AS running FROM {fact} ORDER BY id LIMIT 25",
    ]
    for sql in queries:
        con.execute("SET duckskein_execution = 'force'")
        plan = con.execute(f"EXPLAIN {sql}").fetchall()[0][1]
        assert "Duckskein Exchange" in plan and "Workers: 3" in plan
        dist_rows = con.execute(sql).fetchall()

        con.execute("SET duckskein_execution = 'off'")
        local_rows = con.execute(sql).fetchall()
        assert dist_rows == local_rows


def test_arrow_pandas_numpy_interop(cluster) -> None:
    con = cluster["con"]
    fact = cluster["fact"]

    arrow_dim = pa.table({"k": pa.array([1, 2, 3, 4, 5]), "weight": pa.array([10, 20, 30, 40, 50])})
    pandas_groups = pd.DataFrame({"grp": ["g0", "g1", "g2"], "scale": [2.0, 3.0, 4.0]})

    con.register("arrow_dim", arrow_dim)
    con.register("pandas_groups", pandas_groups)

    sql_arrow = (
        f"SELECT a.k, count(*) AS c, sum(f.amount * a.weight) AS weighted "
        f"FROM {fact} f JOIN arrow_dim a USING (k) GROUP BY a.k ORDER BY a.k"
    )
    sql_pandas = (
        f"SELECT p.grp, count(*) AS c, sum(f.amount) * max(p.scale) AS scaled "
        f"FROM {fact} f JOIN pandas_groups p USING (grp) GROUP BY p.grp ORDER BY p.grp"
    )

    con.execute("SET duckskein_execution = 'force'")
    arrow_plan = con.execute(f"EXPLAIN {sql_arrow}").fetchall()[0][1]
    assert "Duckskein Exchange" in arrow_plan and "Workers: 3" in arrow_plan
    dist_arrow = con.sql(sql_arrow).arrow().read_all()
    dist_df = con.sql(sql_pandas).df()
    dist_np = con.sql(sql_arrow).fetchnumpy()

    con.execute("SET duckskein_execution = 'off'")
    local_arrow = con.sql(sql_arrow).arrow().read_all()
    local_df = con.sql(sql_pandas).df()
    local_np = con.sql(sql_arrow).fetchnumpy()

    assert dist_arrow.equals(local_arrow)
    pd.testing.assert_frame_equal(dist_df, local_df)
    for col in local_np:
        np.testing.assert_allclose(dist_np[col], local_np[col])


def test_python_udf_runs_on_coordinator_above_worker_scans(cluster) -> None:
    con = cluster["con"]
    fact = cluster["fact"]

    def py_tag(grp: str, total: float) -> str:
        return f"{grp}:{int(total)}"

    con.create_function("py_tag", py_tag, [str, float], str)
    sql = (
        f"SELECT grp, py_tag(grp, sum(amount)) AS tagged "
        f"FROM {fact} GROUP BY grp ORDER BY grp"
    )

    con.execute("SET duckskein_execution = 'force'")
    plan = con.execute(f"EXPLAIN {sql}").fetchall()[0][1]
    assert "Duckskein Exchange" in plan and "Workers: 3" in plan
    dist_rows = con.execute(sql).fetchall()

    con.execute("SET duckskein_execution = 'off'")
    local_rows = con.execute(sql).fetchall()
    assert dist_rows == local_rows


def test_interrupt_cancels_distributed_query(cluster) -> None:
    coord_con = cluster["con"]
    fact = cluster["fact"]
    query_con = coord_con.cursor()
    query_con.execute("SET duckskein_cluster = 'pycluster'")
    query_con.execute("SET duckskein_execution = 'force'")

    caught: list[BaseException] = []

    def run_slow() -> None:
        try:
            query_con.execute(
                f"SELECT sum(hash(id, u, v)) FROM {fact}, "
                f"unnest(range(200000)) t(u), unnest(range(2000)) s(v)"
            ).fetchall()
        except BaseException as exc:
            caught.append(exc)

    thread = threading.Thread(target=run_slow)
    thread.start()
    try:
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            if coord_con.execute("SELECT count(*) FROM duckskein_queries()").fetchone()[0] >= 1:
                break
            if not thread.is_alive():
                break
        assert coord_con.execute("SELECT count(*) FROM duckskein_queries()").fetchone()[0] == 1
        query_con.interrupt()
        thread.join(timeout=15.0)
        assert not thread.is_alive()
    finally:
        if thread.is_alive():
            query_con.interrupt()
            thread.join(timeout=5.0)
        query_con.close()

    assert len(caught) == 1
    assert isinstance(caught[0], duckdb.InterruptException)
    assert coord_con.execute("SELECT count(*) FROM duckskein_queries()").fetchone()[0] == 0
    for (_, _, _, _, _, active) in coord_con.execute("FROM duckskein_workers()").fetchall():
        assert active == 0


def test_cluster_persistence_and_env_autoload(cluster) -> None:
    con = cluster["con"]
    workers = cluster["workers"]
    fact = cluster["fact"]
    cfg_path = cluster["dir"] / "cluster.json"

    con.execute("SET GLOBAL duckskein_max_concurrent_queries = 5")
    saved_path, saved_count = con.execute(f"CALL duckskein_save_cluster('{cfg_path}')").fetchone()
    assert saved_path == str(cfg_path)
    assert saved_count == 1

    # Strip worker_endpoint from a copy so a fresh Coordinator DB can load the running remote Workers.
    data = json.loads(cfg_path.read_text(encoding="utf-8"))
    assert data["version"] == 1
    assert data["max_concurrent_queries"] == 5
    assert data["default_cluster"] == "pycluster"
    remote_cfg = cluster["dir"] / "remote_only.json"
    data.pop("worker_endpoint", None)
    data["clusters"] = [{"name": "reloaded", "workers": [w.endpoint for w in workers]}]
    data["default_cluster"] = "reloaded"
    remote_cfg.write_text(json.dumps(data, indent=2), encoding="utf-8")

    fresh = duckdb.connect()
    try:
        loaded = fresh.execute(f"CALL duckskein_load_cluster('{remote_cfg}', true)").fetchall()
        assert loaded == [("reloaded", [w.endpoint for w in workers])]
        assert fresh.execute("SELECT current_setting('duckskein_cluster')").fetchone()[0] == "reloaded"
        assert int(fresh.execute("SELECT current_setting('duckskein_max_concurrent_queries')").fetchone()[0]) == 5
        fresh.execute("SET duckskein_execution = 'force'")
        assert fresh.execute(f"SELECT count(*) FROM {fact}").fetchone()[0] == 12000

        # Offline load succeeds even for an unreachable endpoint.
        offline_cfg = cluster["dir"] / "offline.json"
        offline_cfg.write_text(
            json.dumps({"version": 1, "clusters": [{"name": "offline", "workers": ["127.0.0.1:1"]}]}),
            encoding="utf-8",
        )
        assert fresh.execute(f"CALL duckskein_load_cluster('{offline_cfg}', false)").fetchall() == [
            ("offline", ["127.0.0.1:1"])
        ]

        # Malformed JSON fails with INVALID_CLUSTER_CONFIG.
        bad_cfg = cluster["dir"] / "bad.json"
        bad_cfg.write_text("{broken", encoding="utf-8")
        with pytest.raises(duckdb.InvalidInputException, match="INVALID_CLUSTER_CONFIG"):
            fresh.execute(f"CALL duckskein_load_cluster('{bad_cfg}', false)")
    finally:
        fresh.close()

    # DUCKSKEIN_CLUSTER_CONFIG auto-loads in a fresh subprocess.
    env = dict(os.environ)
    env["DUCKSKEIN_CLUSTER_CONFIG"] = str(remote_cfg)
    out = subprocess.check_output(
        [
            sys.executable,
            "-c",
            (
                "import json, duckdb; "
                "con = duckdb.connect(); "
                "clusters = con.execute('FROM duckskein_clusters()').fetchall(); "
                "cluster_name = con.execute(\"SELECT current_setting('duckskein_cluster')\").fetchone()[0]; "
                "max_q = int(con.execute(\"SELECT current_setting('duckskein_max_concurrent_queries')\").fetchone()[0]); "
                "con.execute(\"SET duckskein_execution = 'force'\"); "
                f"cnt = con.execute(\"SELECT count(*) FROM {fact}\").fetchone()[0]; "
                "print(json.dumps([clusters, cluster_name, max_q, cnt]))"
            ),
        ],
        env=env,
        text=True,
    )
    clusters_out, cluster_name_out, max_q_out, cnt_out = json.loads(out)
    assert clusters_out == [["reloaded", [w.endpoint for w in workers]]]
    assert cluster_name_out == "reloaded"
    assert max_q_out == 5
    assert cnt_out == 12000


def test_metrics_counters_and_gauges(cluster) -> None:
    con = cluster["con"]
    worker0 = cluster["workers"][0]
    fact = cluster["fact"]

    before = read_metrics(con)
    w_before = dict(
        (name, int(val)) for name, _, val in worker0.sql("SELECT metric_name, metric_type, value FROM duckskein_metrics()")
    )

    con.execute("SET duckskein_execution = 'force'")
    assert con.execute(f"SELECT count(*) FROM {fact}").fetchone()[0] == 12000

    after_ok = read_metrics(con)
    w_after = dict(
        (name, int(val)) for name, _, val in worker0.sql("SELECT metric_name, metric_type, value FROM duckskein_metrics()")
    )
    assert after_ok["coordinator_queries_started"][1] == before["coordinator_queries_started"][1] + 1
    assert after_ok["coordinator_queries_succeeded"][1] == before["coordinator_queries_succeeded"][1] + 1
    assert after_ok["exchange_rows_received"][1] > before["exchange_rows_received"][1]
    assert after_ok["exchange_bytes_received"][1] > before["exchange_bytes_received"][1]
    assert after_ok["coordinator_queries_active"][1] == 0
    assert w_after["worker_queries_admitted"] == w_before["worker_queries_admitted"] + 1
    assert w_after["worker_stages_completed"] > w_before["worker_stages_completed"]
    assert w_after["worker_queries_active"] == 0

    # Local fallback in 'on' mode increments coordinator_local_fallbacks.
    con.execute("CREATE TEMP TABLE local_only AS SELECT range AS x FROM range(10)")
    con.execute("SET duckskein_execution = 'on'")
    assert con.execute("SELECT sum(x) FROM local_only").fetchone()[0] == 45
    after_local = read_metrics(con)
    assert after_local["coordinator_local_fallbacks"][1] == after_ok["coordinator_local_fallbacks"][1] + 1

    # Single-threaded streaming fetchone() must classify completed queries as succeeded, not cancelled.
    con.execute("SET threads = 1")
    con.execute("SET duckskein_execution = 'force'")
    before_single = read_metrics(con)
    assert con.execute(f"SELECT count(*) FROM {fact}").fetchone()[0] == 12000
    after_single = read_metrics(con)
    assert after_single["coordinator_queries_started"][1] == before_single["coordinator_queries_started"][1] + 1
    assert after_single["coordinator_queries_succeeded"][1] == before_single["coordinator_queries_succeeded"][1] + 1
    assert after_single["coordinator_queries_cancelled"][1] == before_single["coordinator_queries_cancelled"][1]
    assert after_single["coordinator_queries_failed"][1] == before_single["coordinator_queries_failed"][1]

    # Single-threaded LIMIT 1 fetchone() also counts as succeeded.
    before_limit = read_metrics(con)
    assert con.execute(f"SELECT id FROM {fact} LIMIT 1").fetchone() is not None
    after_limit = read_metrics(con)
    assert after_limit["coordinator_queries_succeeded"][1] == before_limit["coordinator_queries_succeeded"][1] + 1
    assert after_limit["coordinator_queries_cancelled"][1] == before_limit["coordinator_queries_cancelled"][1]

    # Materialized CTE direct consumer, ordered UNION ALL + LIMIT 1, and parallel GROUP BY + LIMIT 1 fetchone().
    for threads in (1, 4):
        con.execute(f"SET threads = {threads}")
        for sql in (
            f"WITH t AS MATERIALIZED (SELECT count(*) AS c FROM {fact}) SELECT c FROM t",
            f"SELECT id, count(*) FROM {fact} GROUP BY id LIMIT 1",
            f"(SELECT id FROM {fact}) UNION ALL (SELECT id FROM {fact}) LIMIT 1",
        ):
            before_case = read_metrics(con)
            assert con.execute(sql).fetchone() is not None
            after_case = read_metrics(con)
            assert after_case["coordinator_queries_succeeded"][1] == before_case["coordinator_queries_succeeded"][1] + 1
            assert after_case["coordinator_queries_cancelled"][1] == before_case["coordinator_queries_cancelled"][1]
    con.execute("SET threads = 1")

    # Abandoned multi-chunk streaming query under tiny buffer counts as cancelled.
    con.execute("SET max_streaming_buffer_size = '1B'")
    before_abandon = read_metrics(con)
    assert con.execute(f"SELECT id FROM {fact}").fetchone() is not None
    after_abandon = read_metrics(con)
    assert after_abandon["coordinator_queries_cancelled"][1] == before_abandon["coordinator_queries_cancelled"][1] + 1
    assert after_abandon["coordinator_queries_succeeded"][1] == before_abandon["coordinator_queries_succeeded"][1]
    con.execute("RESET max_streaming_buffer_size")
    con.execute("SET threads = 2")


def test_max_concurrent_queries_admission_control(cluster) -> None:
    con = cluster["con"]
    worker0 = cluster["workers"][0]
    fact = cluster["fact"]

    worker0.sql("SET GLOBAL duckskein_max_concurrent_queries = 1")
    rejected_before = int(
        worker0.sql("SELECT value FROM duckskein_metrics() WHERE metric_name = 'worker_queries_rejected'")[0][0]
    )

    holder = con.cursor()
    contender = con.cursor()
    holder.execute("SET duckskein_cluster = 'pycluster'")
    holder.execute("SET duckskein_execution = 'force'")
    holder.execute("SET duckskein_exchange_credit_bytes = 1048576")
    contender.execute("SET duckskein_cluster = 'pycluster'")
    contender.execute("SET duckskein_execution = 'force'")

    # Open a streaming Arrow reader and fetch one batch so the query stays deterministically active on all Workers.
    reader = holder.sql(
        f"SELECT repeat('x', 1000) || u FROM {fact}, unnest(range(1000)) t(u)"
    ).to_arrow_reader(batch_size=1024)
    first_batch = reader.read_next_batch()
    assert first_batch.num_rows > 0

    try:
        with pytest.raises(duckdb.IOException, match=r"DuckSkein RESOURCE_EXHAUSTED: \[MAX_CONCURRENT_QUERIES_EXCEEDED\]"):
            contender.execute(f"SELECT count(*) FROM {fact}").fetchall()

        rejected_after = int(
            worker0.sql("SELECT value FROM duckskein_metrics() WHERE metric_name = 'worker_queries_rejected'")[0][0]
        )
        assert rejected_after == rejected_before + 1

        # Healthy Worker is NOT blacklisted in duckskein_workers().
        status = con.execute(
            f"SELECT available, problem, active_queries FROM duckskein_workers() WHERE endpoint = '{worker0.endpoint}'"
        ).fetchone()
        assert status == (True, None, 1)
    finally:
        reader.close()
        holder.execute("SELECT 1")
        holder.close()

    # Once the active query ends, the next query succeeds immediately on the same Worker.
    assert contender.execute(f"SELECT count(*) FROM {fact}").fetchone()[0] == 12000
    worker0.sql("SET GLOBAL duckskein_max_concurrent_queries = 0")
    contender.close()


def test_cluster_load_directory_and_short_read_python_filesystem(tmp_path: Path) -> None:
    con = duckdb.connect()
    try:
        with pytest.raises(duckdb.InvalidInputException, match="INVALID_CLUSTER_CONFIG"):
            con.execute(f"CALL duckskein_load_cluster('{tmp_path}', false)")

        fsspec = pytest.importorskip("fsspec")
        payload = json.dumps(
            {"version": 1, "clusters": [{"name": "pychunked", "workers": ["127.0.0.1:7400"]}]}
        ).encode("utf-8")

        class _ChunkedFile:
            def __init__(self, data: bytes, step: int) -> None:
                self._data = data
                self._step = step
                self._pos = 0
                self.size = len(data)

            def read(self, n: int = -1) -> bytes:
                if self._pos >= len(self._data):
                    return b""
                take = self._step if n < 0 else min(n, self._step)
                chunk = self._data[self._pos : self._pos + take]
                self._pos += len(chunk)
                return chunk

            def seek(self, offset: int, whence: int = 0) -> int:
                if whence == 0:
                    self._pos = offset
                elif whence == 1:
                    self._pos += offset
                elif whence == 2:
                    self._pos = len(self._data) + offset
                return self._pos

            def tell(self) -> int:
                return self._pos

            def close(self) -> None:
                pass

        class _ShortReadFS(fsspec.AbstractFileSystem):
            protocol = "shortread"

            def _open(self, path, mode="rb", **kwargs):
                return _ChunkedFile(payload, step=7)

            def info(self, path, **kwargs):
                return {"name": path, "size": len(payload), "type": "file"}

        con.register_filesystem(_ShortReadFS())
        loaded = con.execute("CALL duckskein_load_cluster('shortread://cluster.json', false)").fetchall()
        assert loaded == [("pychunked", ["127.0.0.1:7400"])]
    finally:
        con.close()
