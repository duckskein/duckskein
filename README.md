# DuckSkein

**DuckSkein** lets several [DuckDB](https://duckdb.org) processes run one query together. It is a DuckDB extension, together with three small, generic additions to DuckDB `v2.0.1` that it needs.

- **It is still DuckDB.** You use DuckDB's shell, C++ API or SQL as before. Statements that read Parquet or CSV files on shared storage are divided between the nodes. Everything else, and every statement that would not gain, runs in your process.
- **One plan.** DuckDB plans the statement once, in your process. DuckSkein cuts the physical plan into stages and sends them, encoded, to the Workers. These run them without binding, optimizing or planning again, so the result, the types and the errors are those of DuckDB.
- **No extra service.** Any process can coordinate its own queries, work for others, or both. There is no scheduler and no metadata store.
- **Rows stream.** Workers send DuckDB data chunks directly to each other, with a limit on the bytes on their way, or through files on shared storage.
- **Less to read.** The keys of a join's build side filter the scans of other nodes. Workers write partitioned `COPY` output themselves.
- **Mutual TLS** is required for every address except loopback.

```text
        your process: Coordinator (and usually a Worker as well)
             │  stages: encoded DuckDB physical plans, each with its part of the files
      ┌──────┴───────┐
      ▼              ▼
  ┌────────┐  rows  ┌────────┐
  │ Worker │◄──────►│ Worker │        rows of the last stage go to the Coordinator
  └────────┘        └────────┘
```

## Try it

Build it, then open two shells on one machine:

```bash
git clone --recursive git@github.com:duckskein/duckskein.git
cd duckskein
make release
./build/release/duckdb -unsigned
```

In the first one, start a Worker, and leave the shell open:

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_start_worker('127.0.0.1:7401');
```

In the second one, make a cluster of both processes and run a query on it:

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_create_cluster('demo');             -- starts a Worker here, on 127.0.0.1:7400
CALL duckskein_add_worker('demo', '127.0.0.1:7401');
SELECT * FROM duckskein_workers();

COPY (SELECT range AS id, range % 100 AS k FROM range(10_000_000)) TO 'numbers.parquet';
EXPLAIN ANALYZE SELECT k, count(*), sum(id) FROM 'numbers.parquet' GROUP BY k;
```

Between machines, every node needs a certificate that names its IP address, signed by an authority of your own. Set it before you start or add Workers:

```sql
SET GLOBAL duckskein_tls_cert_path = '/etc/duckskein/node.pem';
SET GLOBAL duckskein_tls_key_path = '/etc/duckskein/node.key';
SET GLOBAL duckskein_tls_ca_path = '/etc/duckskein/ca.pem';
CALL duckskein_start_worker('10.0.0.1:7400');
```

A node that can connect to a Worker can read and write everything that the Worker's process can. Sign certificates only for nodes that you trust completely.

## Functions and settings

| Function | Effect |
| --- | --- |
| `duckskein_start_worker(endpoint)`, `duckskein_stop_worker(wait_ms)` | Start and stop the Worker of this process |
| `duckskein_create_cluster(name)`, `duckskein_drop_cluster(name)` | Make and forget a cluster, a list of Workers in the memory of this process |
| `duckskein_add_worker(name, endpoint)`, `duckskein_remove_worker(name, endpoint)` | Change the list |
| `duckskein_clusters()`, `duckskein_workers(name)` | Show the clusters, and whether their Workers are available |
| `duckskein_queries()`, `duckskein_cancel_query(query_id)` | Show and cancel the distributed queries of this process |

| Setting | Default | Meaning |
| --- | --- | --- |
| `duckskein_execution` | `on` | `on`: use the cluster, if there is one, for whatever several Workers can work on, and run the rest locally. `off`: run everything locally. `force`: like `on`, but report an error instead of running a statement locally |
| `duckskein_cluster` | | The cluster to use, if there are several |
| `duckskein_exchange_credit_bytes` | 64 MiB | How many bytes may be on their way to one node |
| `duckskein_exchange_spool_uri` | | A directory on shared storage for the rows between Workers |
| `duckskein_tls_cert_path`, `duckskein_tls_key_path`, `duckskein_tls_ca_path` | | TLS files in PEM format |
| `duckskein_insecure_plaintext` | `false` | Allow other addresses than loopback without TLS. Only for development |

## Limits

- Workers read files only. Tables of a database are read by the Coordinator, and sorts of the whole result run there.
- All nodes must see the files under the same names, and need their own access to the storage. They must run the same build.
- If a Worker is lost, the query fails. Nothing is repeated automatically.
- The extension works only in the DuckDB that is built with it, not in the public releases.

## Development

Building needs CMake, Ninja, a C++17 compiler and OpenSSL.

```bash
make release         # DuckDB and the loadable extension
make test            # SQL tests of the functions and settings
make test_artifact   # the release binaries as a cluster of processes
make test_native     # the SQL tests of DuckDB with the extension: distributed execution off, then on a cluster
make test_fuzz       # random statements on a cluster and in one process
```

C++ tests, and the coverage of the changed lines, which must be at least 95%:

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

| Path | Content |
| --- | --- |
| `src/planning/` | Decides what to distribute, and cuts the physical plan into stages |
| `src/execution/` | The Coordinator's and the Worker's side of a query |
| `src/exchange/` | Rows and runtime filters between nodes |
| `src/network/` | Endpoints, TLS connections and messages |
| `src/cluster/`, `src/interface/`, `src/common/` | Clusters, SQL functions, settings and errors |
| `test/` | `cpp/`, `sql/`, `artifact/`, `native/` with `configs/`, and `fuzz/` |
| `third_party/duckdb` | A fork of DuckDB: `v2.0.1` and one commit for each of the three additions. They change nothing while DuckSkein is not loaded |
| `patches/core/` | These commits as patches for review, made by `scripts/export_core_patches.sh` |

## License

Apache-2.0 for DuckSkein (`src/`, `scripts/`, `test/`); MIT for DuckDB and the patches (`third_party/duckdb`, `patches/core/`).
