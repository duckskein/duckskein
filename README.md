<p align="center">
  <img src="docs/images/banner.svg" alt="DuckSkein: one DuckDB query, flown in formation" width="860">
</p>

<p align="center">
  <a href="https://github.com/duckskein/duckskein/actions/workflows/ci.yml"><img src="https://github.com/duckskein/duckskein/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/DuckDB-v2.0.1-FFC933" alt="Built on DuckDB v2.0.1">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2C7A8C" alt="License: Apache-2.0"></a>
</p>

**DuckSkein lets several [DuckDB](https://duckdb.org) processes run one query together.** Same SQL, same semantics, native DuckDB operators on every node.

- 🦆 **Still DuckDB.** One physical plan is built on the Coordinator and restored directly on Workers — no SQL rewriting.
- 🪶 **No extra service.** Any DuckSkein Compute Build process (CLI, C/C++, or Python) can coordinate queries, run as a Worker, or both.
- 🌊 **Compressed streaming exchange.** Native `DataChunk`s stream directly over multiplexed persistent connections with vector-encoding-preserving adaptive LZ4 compression, memory-bounded credit flow control, and adaptive shared-storage spooling.
- 🎯 **Less to read.** Join build-side runtime filters prune scans across stages, and Parquet-backed lakehouse snapshots (DuckLake, Iceberg, Delta) run statelessly on Workers.
- 🔒 **Production ready.** Mutual TLS between nodes, admission control, live SQL metrics, cluster persistence, Docker Compose, and a self-contained Python wheel.

> [!NOTE]
> **Compute Build & Upstream Extension ABI Compatibility:** DuckSkein ships as an **ABI-compatible DuckDB `v2.0.1` Compute Build** (`duckdb` binary / Python wheel + `duckskein` extension). Stock upstream DuckDB binaries cannot load `duckskein.duckdb_extension` (it fails with `UNSUPPORTED_DUCKDB_BUILD`). Because DuckSkein's Core seams preserve binary ABI compatibility with DuckDB `v2.0.1`, official signed upstream `v2.0.1` extensions (`httpfs`, `aws`, `avro`, `iceberg`, `ducklake`, etc.) work out of the box via plain `INSTALL` and `LOAD`.

## Quick start

### 2-Worker quick start (CLI)

You need CMake, Ninja, a C++17 compiler, and OpenSSL.

```bash
git clone https://github.com/duckskein/duckskein.git && cd duckskein
git submodule update --init
make release
```

Start `./build/release/duckdb -unsigned` in **three** terminals.

Terminal 1 (Worker 1):

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_start_worker('127.0.0.1:7401');
```

Terminal 2 (Worker 2):

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_start_worker('127.0.0.1:7402');
```

Terminal 3 (Coordinator — creates a 2-Worker cluster, writes a Parquet file, runs a distributed aggregation, and verifies placement):

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_create_cluster('demo');
CALL duckskein_add_worker('demo', '127.0.0.1:7401');
CALL duckskein_add_worker('demo', '127.0.0.1:7402');

COPY (SELECT range AS id, range % 100 AS k FROM range(10_000_000)) TO 'numbers.parquet';
EXPLAIN SELECT k, count(*), sum(id) FROM 'numbers.parquet' GROUP BY k;
SELECT k, count(*), sum(id) FROM 'numbers.parquet' GROUP BY k ORDER BY k LIMIT 5;
SELECT * FROM duckskein_last_placement();
```

`duckskein_last_placement()` reports `execution_mode = 'distributed'` and `workers_used = 2`. Under default `duckskein_execution = 'on'`, a cluster needs at least two Workers to distribute work; single-Worker clusters execute locally.

### Python wheel

Build and install the self-contained Compute Build wheel (tagged `2.0.1+duckskein` with `duckskein` statically linked):

```bash
make wheel
pip install dist/duckdb-*.whl
```

With the two Workers above running on `127.0.0.1:7401` and `127.0.0.1:7402`:

```python
import duckdb

con = duckdb.connect()
con.execute("CALL duckskein_create_cluster('demo')")
con.execute("CALL duckskein_add_worker('demo', '127.0.0.1:7401')")
con.execute("CALL duckskein_add_worker('demo', '127.0.0.1:7402')")
print(con.execute("SELECT k, count(*) FROM 'numbers.parquet' GROUP BY k ORDER BY k LIMIT 5").fetchall())
print(con.execute("SELECT execution_mode, workers_used FROM duckskein_last_placement()").fetchall())
```

### Docker Compose

Start a 3-Worker development cluster and open a Coordinator CLI on the same Docker network (works on Linux, macOS, and Windows Docker Desktop) using [`packaging/docker/docker-compose.yml`](packaging/docker/docker-compose.yml):

```bash
docker compose -f packaging/docker/docker-compose.yml up -d
docker compose -f packaging/docker/docker-compose.yml run --rm coordinator
```

## How it works

<p align="center">
  <img src="docs/images/how-it-works.svg" alt="Your process plans the query once and cuts it into stages. Workers read their assigned files or row groups, stream LZ4-compressed rows and runtime filters between stages, and send the final rows back." width="860">
</p>

In the quick-start query, each Worker reads its assigned Parquet row groups and reduces five million rows to 100 partial groups. Only those groups move over the wire: groups with the same `k` meet on one Worker, merge, and stream back to your process. On TPC-DS, all 99 queries execute distributed and adaptive LZ4 exchange compression cuts inter-node wire traffic by over 55%.

| On the Workers | In your process |
| --- | --- |
| Scans of Parquet, CSV, and Parquet-backed lakehouse tables (DuckLake, Iceberg, Delta) | Local DuckDB tables, JSON, and non-distributable sources |
| Filters, joins, `GROUP BY`, `ORDER BY`, top-N, and `MATERIALIZED` CTEs | Final result gathering and non-distributable operators |
| Window functions (both partitioned and unpartitioned) | |
| `COPY` to a directory of Parquet files | `COPY` to a single file or another format |

## Several machines & operations

Every node needs the same Compute Build, access to the same shared files or object storage, and a certificate with its IP SAN:

```sql
SET GLOBAL duckskein_tls_cert_path = '/etc/duckskein/node.pem';
SET GLOBAL duckskein_tls_key_path = '/etc/duckskein/node.key';
SET GLOBAL duckskein_tls_ca_path = '/etc/duckskein/ca.pem';
SET GLOBAL duckskein_max_concurrent_queries = 16;
CALL duckskein_start_worker('10.0.0.1:7400');
```

Save and restore cluster definitions across restarts, and inspect live health and metrics with SQL:

```sql
CALL duckskein_save_cluster('/etc/duckskein/clusters.json');
CALL duckskein_load_cluster('/etc/duckskein/clusters.json');

SELECT * FROM duckskein_workers('demo');
SELECT * FROM duckskein_metrics();
```

> [!WARNING]
> Whoever can connect to a Worker can read and write everything that its process can. Always configure mutual TLS outside loopback.

<details>
<summary><b>All functions and settings</b></summary>

| Function | Effect |
| --- | --- |
| `duckskein_start_worker([endpoint])`, `duckskein_stop_worker([wait_ms])` | Start and stop the Worker of this process |
| `duckskein_create_cluster(name)`, `duckskein_drop_cluster(name)` | Create and drop a named cluster in this process |
| `duckskein_add_worker(name, endpoint)`, `duckskein_remove_worker(name, endpoint)` | Add or remove a Worker endpoint in a cluster |
| `duckskein_clusters()`, `duckskein_workers([name])` | List clusters, or probe Worker availability, `build_id`, `round_trip_ms`, and `active_queries` |
| `duckskein_save_cluster(path)`, `duckskein_load_cluster(path[, verify_workers])` | Persist and reload cluster definitions as JSON |
| `duckskein_queries()`, `duckskein_cancel_query(query_id)` | Inspect and cancel running distributed queries |
| `duckskein_metrics()` | Return live query, admission, transport, and exchange counters and gauges |
| `duckskein_last_placement()` | Show how DuckSkein placed the most recent statement (`distributed` or `local`, reason, stages, and exchanges) |

| Setting | Scope | Default | Meaning |
| --- | --- | --- | --- |
| `duckskein_execution` | Session | `on` | `on`: distribute whenever Workers can help. `off`: run locally. `force`: fail if a query reading files or tables cannot be distributed |
| `duckskein_cluster` | Session | | Default cluster name when multiple clusters exist |
| `duckskein_exchange_credit_bytes` | Session | `64 MiB` | Maximum in-flight bytes per exchange toward one consumer (`1 MiB` to `1 GiB`) |
| `duckskein_exchange_mode` | Session | `auto` | Worker-to-Worker exchange transport: `direct` (TCP streaming), `object_store` (always spool via `duckskein_exchange_spool_uri`), or `auto` (stream directly and auto-spool large or high-fanout shuffles when a spool URI is set) |
| `duckskein_exchange_spool_uri` | Session | | Shared-storage directory for file-spooled exchanges |
| `duckskein_exchange_compression` | Session | `auto` | Wire compression for exchanged chunks: `auto` (adaptive LZ4) or `none` |
| `duckskein_runtime_filter_max_wait_ms` | Session | `1000` | Maximum milliseconds a stage waits for runtime filters before scanning (`0` skips eager waits; max `3600000`) |
| `duckskein_tls_cert_path`, `duckskein_tls_key_path`, `duckskein_tls_ca_path` | Global | | Mutual TLS certificate, private key, and CA bundle in PEM format |
| `duckskein_insecure_plaintext` | Global | `false` | Allow non-loopback connections without TLS (development only) |
| `duckskein_max_concurrent_queries` | Global | `0` | Maximum concurrent queries admitted by a Worker (`0` disables the limit) |

</details>

## License

[Apache-2.0](LICENSE); MIT for DuckDB and the Core patches (`third_party/duckdb`, `patches/core/`).

DuckSkein is an independent project, not affiliated with or endorsed by the DuckDB Foundation. DuckDB is a trademark of the DuckDB Foundation.
