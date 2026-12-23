<p align="center">
  <img src="docs/images/banner.svg" alt="DuckSkein: one DuckDB query, flown in formation" width="860">
</p>

<p align="center">
  <a href="https://github.com/duckskein/duckskein/actions/workflows/ci.yml"><img src="https://github.com/duckskein/duckskein/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/DuckDB-v2.0.1-FFC933" alt="Built on DuckDB v2.0.1">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2C7A8C" alt="License: Apache-2.0"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#what-runs-where">What runs where</a> ·
  <a href="#reference">Reference</a> ·
  <a href="#status-and-limits">Status and limits</a>
</p>

**DuckSkein lets several [DuckDB](https://duckdb.org) processes run one query together.** You keep the shell, the SQL and the results that you know. When a query reads more Parquet or CSV than one process should handle, the others help.

```sql
CALL duckskein_create_cluster('demo');                 -- this process
CALL duckskein_add_worker('demo', '10.0.0.2:7400');    -- and a second one

SELECT region, sum(amount) FROM '/shared/sales/*.parquet' GROUP BY region;   -- both work on it
```

> A **skein** is a flock of ducks in flight. One leads, the others follow in formation. It is also a bundle of thread, like the rows that flow between them.

## Why DuckSkein

| What you get | How |
| --- | --- |
| 🦆&nbsp;**Still&nbsp;DuckDB** | DuckDB plans each query once, and DuckDB's own operators run every part of it. Types, collations, window frames and errors stay the same. |
| 🪶&nbsp;**No&nbsp;extra&nbsp;service** | There is no scheduler and no metadata store. Any DuckDB process can lead its own queries, work for others, or do both. |
| 🌊&nbsp;**Rows&nbsp;stream** | Workers send DuckDB's data chunks directly to each other. The number of bytes on their way is limited, so a slow node cannot fill the memory of the others. |
| 🎯&nbsp;**Less&nbsp;to&nbsp;read&nbsp;and&nbsp;send** | The join order takes the network into account. The keys on one side of a join filter the files that other nodes read for the other side. |
| 🔒&nbsp;**Secure&nbsp;by&nbsp;default** | Between machines, both ends of every connection must show a certificate (mutual TLS). |

## Quick start

You need Git, CMake, Ninja, a C++17 compiler and OpenSSL. The build includes its own DuckDB.

```bash
git clone https://github.com/duckskein/duckskein.git
cd duckskein
git submodule update --init
make release
```

Now let two processes on your machine share a query. Open **a first shell** with `./build/release/duckdb -unsigned`, start a Worker, and leave it open:

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_start_worker('127.0.0.1:7401');
```

Open **a second shell** the same way, and make a cluster of both:

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_create_cluster('demo');                 -- also starts a Worker here, on 127.0.0.1:7400
CALL duckskein_add_worker('demo', '127.0.0.1:7401');
SELECT endpoint, available FROM duckskein_workers();
```

Then run something on it:

```sql
COPY (SELECT range AS id, range % 100 AS k FROM range(10_000_000)) TO 'numbers.parquet';

EXPLAIN ANALYZE SELECT k, count(*), sum(id) FROM 'numbers.parquet' GROUP BY k;
```

The plan shows what each stage did:

```text
Stage 0: 2 Workers, 200 rows, 3.2 KiB sent, at most 100 rows by one and 114 to one
Stage 1: 2 Workers, 100 rows, 3.7 KiB sent, at most 57 rows by one and 100 to one
```

Ten million rows were read, but only 200 had to move on to the next stage. The next section explains why.

## How it works

<p align="center">
  <img src="docs/images/how-it-works.svg" alt="Your process plans the query once and cuts it into stages. The Workers read their parts of the files, exchange rows, and send the last rows back." width="860">
</p>

Take the query from above, `SELECT k, count(*), sum(id) … GROUP BY k`:

1. **Plan once.** DuckDB plans the query in your process, as always.
2. **Cut.** DuckSkein looks for the places where rows must change nodes, and cuts the plan there. The pieces are called *stages*.
3. **Work where the data is read.** In stage 0, each Worker reads half of the file and sums up what it finds. That leaves 100 groups on each Worker instead of five million rows.
4. **Meet.** Rows with the same `k` go to the same Worker. In stage 1, it adds the two halves of each group.
5. **Return.** The 100 finished groups stream back to your process, which shows them like any other result.

Workers get their stages as encoded *physical* plans. They do not parse, optimize or plan anything again, so they cannot come to a different plan than the one you see in `EXPLAIN`.

## What runs where

You do not have to choose. As soon as there is a cluster, DuckSkein uses it for whatever several Workers can work on. Everything else runs in your process, as if DuckSkein were not there.

| On the Workers | In your process |
| --- | --- |
| Scans of Parquet (divided by row group) and CSV (divided by file) | Tables of a database, JSON, and all other sources |
| Filters, expressions, `UNION ALL` | A final `ORDER BY` of the whole result |
| Joins: hash, range, `ASOF` and cross joins | Queries on the result of a materialized CTE |
| `GROUP BY`, `DISTINCT`, top-N | Aggregates without groups that need all values at once, such as `median` |
| Window functions with `PARTITION BY` | Window functions without it |
| `COPY … TO` a directory: `PARTITION_BY`, `PER_THREAD_OUTPUT`, `FILE_SIZE_BYTES` | `COPY … TO` a single file |

Both columns can meet in one query. For example, a Parquet scan on the Workers can be joined with a table of your process, whose rows are sent to them.

## Use several machines

Every node needs a certificate for its IP address, signed by an authority of your own. Set it before you start or add Workers:

```sql
SET GLOBAL duckskein_tls_cert_path = '/etc/duckskein/node.pem';
SET GLOBAL duckskein_tls_key_path = '/etc/duckskein/node.key';
SET GLOBAL duckskein_tls_ca_path = '/etc/duckskein/ca.pem';
CALL duckskein_start_worker('10.0.0.1:7400');
```

- All nodes must run the same build, and must see the files under the same names.
- Every node needs its own access to the storage.

> [!WARNING]
> A node that can connect to a Worker can read and write everything that the Worker's process can. Sign certificates only for nodes that you trust completely.

## Reference

| Function | Effect |
| --- | --- |
| `duckskein_start_worker(endpoint)`<br>`duckskein_stop_worker(wait_ms)` | Start and stop the Worker of this process |
| `duckskein_create_cluster(name)`<br>`duckskein_drop_cluster(name)` | Make and forget a cluster, which is a list of Workers in the memory of this process |
| `duckskein_add_worker(name, endpoint)`<br>`duckskein_remove_worker(name, endpoint)` | Change the list |
| `duckskein_clusters()`<br>`duckskein_workers(name)` | Show the clusters, and whether their Workers are available |
| `duckskein_queries()`<br>`duckskein_cancel_query(query_id)` | Show and cancel the distributed queries of this process |

| Setting | Default | Meaning |
| --- | --- | --- |
| `duckskein_execution` | `on` | `on`: use the cluster wherever several Workers can help.<br>`off`: run everything in this process.<br>`force`: like `on`, but report an error if a query that reads files or tables cannot use the cluster |
| `duckskein_cluster` | | The cluster to use, if there are several |
| `duckskein_exchange_credit_bytes` | 64 MiB | How many bytes may be on their way to one node |
| `duckskein_exchange_spool_uri` | | A directory on shared storage. Workers then exchange rows through files instead of connections |
| `duckskein_tls_cert_path`<br>`duckskein_tls_key_path`<br>`duckskein_tls_ca_path` | | TLS files in PEM format |
| `duckskein_insecure_plaintext` | `false` | Allow other addresses than loopback without TLS. Only for development |

## Status and limits

DuckSkein is young. CI runs DuckDB's own SQL tests on a cluster, and compares its answers for TPC-H and TPC-DS with those of a single process. All of this happens on one machine: **large clusters, slow networks and object storage have not been tested yet.**

- If a Worker is lost, the query fails with an error. Nothing is repeated automatically.
- The extension works only in the DuckDB that is built with it, not in the public releases. It needs three small additions to DuckDB, which change nothing while DuckSkein is not loaded.
- There is no Python package yet, and tables of lakehouse formats are not distributed.

## Development

```bash
make release         # DuckDB and the loadable extension
make test            # SQL tests of the functions and settings
make test_artifact   # the release binaries as a cluster of processes
make test_native     # the SQL tests of DuckDB, with the extension off and on a cluster
make test_fuzz       # random statements on a cluster and in one process
```

<details>
<summary><b>C++ tests and coverage</b></summary>

At least 95% of the changed lines must be covered.

```bash
export CC=clang CXX=clang++
cmake -G Ninja -S third_party/duckdb -B build/coverage \
  -DEXTENSION_STATIC_BUILD=0 -DDUCKDB_EXTENSION_CONFIGS="$PWD/extension_config.cmake" \
  -DDUCKSKEIN_BUILD_CPP_TESTS=ON -DDUCKSKEIN_ENABLE_COVERAGE=ON \
  -DENABLE_UNITTEST_CPP_TESTS=FALSE -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build/coverage --target duckskein_unittest

python3 scripts/diff_coverage.py --base origin/main --paths src/ --min-line-coverage 95 \
  --binary build/coverage/extension/duckskein/duckskein_unittest \
  -- build/coverage/extension/duckskein/duckskein_unittest
```

</details>

<details>
<summary><b>Where to find what</b></summary>

| Path | Content |
| --- | --- |
| `src/planning/` | Decides what to distribute, and cuts the physical plan into stages |
| `src/execution/` | The Coordinator's and the Worker's side of a query |
| `src/exchange/` | Rows and runtime filters between nodes |
| `src/network/` | Endpoints, TLS connections and messages |
| `src/cluster/`, `src/interface/`, `src/common/` | Clusters, SQL functions, settings and errors |
| `test/` | `cpp/`, `sql/`, `artifact/`, `native/` with `configs/`, and `fuzz/` |
| `third_party/duckdb` | A fork of DuckDB: `v2.0.1` and one commit for each of the three additions |
| `patches/core/` | These commits as patches for review, made by `scripts/export_core_patches.sh` |

</details>

[AGENTS.md](AGENTS.md) has the rules for code, tests and commits.

## License

DuckSkein (`src/`, `scripts/`, `test/`) is licensed under [Apache-2.0](LICENSE). DuckDB and the patches (`third_party/duckdb`, `patches/core/`) are licensed under MIT.

DuckSkein is an independent project. It is not affiliated with or endorsed by the DuckDB Foundation. DuckDB is a trademark of the DuckDB Foundation.
