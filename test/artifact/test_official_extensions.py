#!/usr/bin/env python3
"""End-to-end ABI compatibility gate for official signed upstream DuckDB v2.0.1 extensions.

Verifies that the release Compute Build CLI + loadable `duckskein` extension can dynamically
INSTALL and LOAD official signed upstream DuckDB extensions (`httpfs`, `aws`, `avro`, `iceberg`,
`ducklake`) into an isolated temporary HOME directory, create a multi-file DuckLake table with
positional deletes, and run distributed aggregations across 4 Workers with exact local parity.

Usage: python3 test/artifact/test_official_extensions.py [-v]
"""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from cluster import CLI, Cluster, ROOT

OFFICIAL_EXTENSIONS = ("httpfs", "aws", "avro", "iceberg", "ducklake")
ALL_EXPECTED_LOADED = ("duckskein", *OFFICIAL_EXTENSIONS)
INSTALL_TIMEOUT_S = 180.0
QUERY_TIMEOUT_S = 120.0
BATCHES = 8
ROWS_PER_BATCH = 5_000


def read_upstream_base_version() -> str:
    line = (ROOT / "patches" / "core" / "UPSTREAM_BASE").read_text(encoding="utf-8").splitlines()[0].strip()
    parts = line.split()
    if len(parts) < 2:
        raise RuntimeError(f"malformed patches/core/UPSTREAM_BASE: {line!r}")
    return parts[1]


def compute_expected_aggregates() -> list[tuple[str, str, str, str, str, str]]:
    """Independent mathematical oracle for post-delete DuckLake aggregation."""
    groups: dict[str, list[int]] = {}
    for row_id in range(BATCHES * ROWS_PER_BATCH):
        if row_id % 7 == 0 or (500 <= row_id <= 1499):
            continue
        grp = f"g{row_id % 10}"
        groups.setdefault(grp, []).append(row_id)

    expected = []
    for grp in sorted(groups):
        ids = groups[grp]
        cnt = len(ids)
        sum_b = sum(i % 100 for i in ids)
        sum_a = sum(i * 3 for i in ids)
        expected.append((grp, str(cnt), str(sum_b), str(sum_a), str(min(ids)), str(max(ids))))
    return expected


class OfficialUpstreamExtensionsTest(unittest.TestCase):
    """Validates official signed upstream DuckDB v2.0.1 extensions on a 4-Worker Release cluster."""

    maxDiff = 4000

    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="duckskein_official_ext_")
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.home = cls.root / "home"
        cls.data_dir = cls.root / "data"
        cls.home.mkdir()
        cls.data_dir.mkdir()

        # Isolate HOME and XDG paths so tests never read or mutate the runner's ~/.duckdb cache.
        cls.env = dict(os.environ)
        cls.env["HOME"] = str(cls.home)
        cls.env["XDG_CACHE_HOME"] = str(cls.home / ".cache")
        cls.env["XDG_CONFIG_HOME"] = str(cls.home / ".config")
        cls.env.pop("DUCKDB_EXTENSION_DIRECTORY", None)

        cls.cluster = Cluster(workers=4, threads=2, env=cls.env)
        cls.addClassCleanup(cls.cluster.kill)

    def test_official_signed_extensions_and_distributed_ducklake(self):
        expected_version = read_upstream_base_version()
        coord = self.cluster.coordinator

        version_rows = coord.execute("PRAGMA version;")
        self.assertEqual(version_rows[0][0], expected_version)

        # Dynamically INSTALL and LOAD all official signed upstream extensions.
        for ext in OFFICIAL_EXTENSIONS:
            coord.execute(f"INSTALL {ext}; LOAD {ext};", timeout=INSTALL_TIMEOUT_S)

        # Verify all 6 extensions are loaded, and that upstream extensions were installed dynamically (not bundled).
        ext_rows = coord.execute(
            "SELECT extension_name, loaded, install_mode FROM duckdb_extensions() "
            "WHERE extension_name IN ('duckskein', 'httpfs', 'aws', 'avro', 'iceberg', 'ducklake') "
            "ORDER BY extension_name;"
        )
        by_name = {name: (loaded, mode) for name, loaded, mode in ext_rows}
        self.assertEqual(set(by_name.keys()), set(ALL_EXPECTED_LOADED))
        for name in ALL_EXPECTED_LOADED:
            loaded, mode = by_name[name]
            self.assertEqual(loaded, "true", f"extension {name} failed to report loaded=true (mode={mode})")
        for name in OFFICIAL_EXTENSIONS:
            _, mode = by_name[name]
            self.assertNotEqual(
                mode,
                "STATICALLY_LINKED",
                f"upstream extension {name} must be dynamically installed, not statically linked",
            )

        # Confirm official extensions also load cleanly under strict signature verification (without -unsigned).
        signed_check = subprocess.run(
            [
                str(CLI),
                "-no-agent",
                "-bail",
                "-c",
                "; ".join(f"LOAD {ext}" for ext in OFFICIAL_EXTENSIONS) + ";",
            ],
            env=self.env,
            capture_output=True,
            text=True,
            timeout=QUERY_TIMEOUT_S,
        )
        self.assertEqual(
            signed_check.returncode,
            0,
            f"signed extension load failed without -unsigned:\nstdout={signed_check.stdout}\nstderr={signed_check.stderr}",
        )

        # Create a multi-file DuckLake table (DATA_INLINING_ROW_LIMIT 0) with positional deletes.
        catalog_path = self.data_dir / "catalog.ducklake"
        dl_data_path = self.data_dir / "dl_data"
        coord.execute("SET duckskein_execution = 'off';")
        coord.execute(
            f"ATTACH 'ducklake:{catalog_path}' AS dl (DATA_PATH '{dl_data_path}', DATA_INLINING_ROW_LIMIT 0);"
        )
        coord.execute("CREATE TABLE dl.events (id BIGINT, grp VARCHAR, bucket BIGINT, amount BIGINT);")
        for batch in range(BATCHES):
            start = batch * ROWS_PER_BATCH
            end = start + ROWS_PER_BATCH
            coord.execute(
                f"INSERT INTO dl.events "
                f"SELECT i AS id, 'g' || (i % 10) AS grp, i % 100 AS bucket, i * 3 AS amount "
                f"FROM range({start}, {end}) t(i);"
            )
        coord.execute("DELETE FROM dl.events WHERE id % 7 = 0;")
        coord.execute("DELETE FROM dl.events WHERE id BETWEEN 500 AND 1499;")

        agg_query = (
            "SELECT grp, count(*) AS cnt, sum(bucket) AS sum_b, sum(amount) AS sum_a, "
            "min(id) AS min_id, max(id) AS max_id "
            "FROM dl.events GROUP BY grp ORDER BY grp"
        )

        # Execute distributed aggregation under duckskein_execution = 'on' and verify placement across all 4 Workers.
        dist_rows = self.cluster.execute(agg_query + ";", "on", timeout=QUERY_TIMEOUT_S)
        placement = coord.execute("SELECT execution_mode, workers_used FROM duckskein_last_placement();")
        self.assertEqual(placement, [("distributed", "4")])

        # Verify local baseline and independent mathematical oracle match with PARITY_DIFF = 0.
        local_rows = self.cluster.execute(agg_query + ";", "off", timeout=QUERY_TIMEOUT_S)
        expected_rows = compute_expected_aggregates()
        self.assertEqual(local_rows, expected_rows)
        self.assertEqual(dist_rows, local_rows)

        # Materialize both results inside SQL and assert symmetric diff count PARITY_DIFF = 0.
        coord.execute("SET duckskein_execution = 'on';")
        coord.execute(f"CREATE TEMP TABLE dist_res AS {agg_query};")
        coord.execute("SET duckskein_execution = 'off';")
        coord.execute(f"CREATE TEMP TABLE local_res AS {agg_query};")
        parity_diff = coord.execute(
            "SELECT count(*) AS PARITY_DIFF FROM ("
            "  (SELECT * FROM dist_res EXCEPT ALL SELECT * FROM local_res) "
            "  UNION ALL "
            "  (SELECT * FROM local_res EXCEPT ALL SELECT * FROM dist_res)"
            ");"
        )
        self.assertEqual(parity_diff, [("0",)])


if __name__ == "__main__":
    os.chdir(Path(__file__).parent)
    unittest.main()
