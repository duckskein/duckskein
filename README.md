<p align="center">
  <img src="docs/images/banner.svg" alt="DuckSkein: one DuckDB query, flown in formation" width="860">
</p>

<p align="center">
  <a href="https://github.com/duckskein/duckskein/actions/workflows/ci.yml"><img src="https://github.com/duckskein/duckskein/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/DuckDB-v2.0.1-FFC933" alt="Built on DuckDB v2.0.1">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2C7A8C" alt="License: Apache-2.0"></a>
</p>

**DuckSkein lets several [DuckDB](https://duckdb.org) processes run one query together.** Same shell, same SQL, same results.

- 🦆 **Still DuckDB.** It plans each query once, and its own operators run every part.
- 🪶 **No extra service.** Any process can lead its own queries, work for others, or both.
- 🌊 **Rows stream** directly between the nodes, with a limit on the bytes on their way.
- 🎯 **Less to read.** The keys of a join filter the files that other nodes read.
- 🔒 **Mutual TLS** between machines.

## Quick start

You need CMake, Ninja, a C++17 compiler and OpenSSL.

```bash
git clone https://github.com/duckskein/duckskein.git && cd duckskein
git submodule update --init
make release
```

Start `./build/release/duckdb -unsigned` in two terminals. The first one becomes a Worker:

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_start_worker('127.0.0.1:7401');
```

The second one makes a cluster of both, and runs a query on it:

```sql
LOAD 'build/release/extension/duckskein/duckskein.duckdb_extension';
CALL duckskein_create_cluster('demo');
CALL duckskein_add_worker('demo', '127.0.0.1:7401');

COPY (SELECT range AS id, range % 100 AS k FROM range(10_000_000)) TO 'numbers.parquet';
EXPLAIN ANALYZE SELECT k, count(*), sum(id) FROM 'numbers.parquet' GROUP BY k;
```

## How it works

<p align="center">
  <img src="docs/images/how-it-works.svg" alt="Your process plans the query once and cuts it into stages. The Workers read their parts of the files, exchange rows, and send the last rows back." width="860">
</p>

In the example, each Worker reads half of the file and reduces five million rows to 100 groups. Only these groups move on: those with the same `k` meet on one Worker, which adds them up and sends the result to you.

| On the Workers | In your process |
| --- | --- |
| Scans of Parquet and CSV files | Tables of a database, JSON and other sources |
| Filters, joins, `GROUP BY`, top-N | The final `ORDER BY` |
| Window functions with `PARTITION BY` | Window functions without it |
| `COPY` to a directory | `COPY` to a single file |

## Several machines

Every node needs the same build, access to the same files, and a certificate for its IP address:

```sql
SET GLOBAL duckskein_tls_cert_path = '/etc/duckskein/node.pem';
SET GLOBAL duckskein_tls_key_path = '/etc/duckskein/node.key';
SET GLOBAL duckskein_tls_ca_path = '/etc/duckskein/ca.pem';
CALL duckskein_start_worker('10.0.0.1:7400');
```

> [!WARNING]
> Whoever can connect to a Worker can read and write everything that its process can.

<details>
<summary><b>All functions and settings</b></summary>

| Function | Effect |
| --- | --- |
| `duckskein_start_worker(endpoint)`, `duckskein_stop_worker(wait_ms)` | Start and stop the Worker of this process |
| `duckskein_create_cluster(name)`, `duckskein_drop_cluster(name)` | Make and forget a cluster, a list of Workers in the memory of this process |
| `duckskein_add_worker(name, endpoint)`, `duckskein_remove_worker(name, endpoint)` | Change the list |
| `duckskein_clusters()`, `duckskein_workers(name)` | Show the clusters, and whether their Workers are available |
| `duckskein_queries()`, `duckskein_cancel_query(query_id)` | Show and cancel the distributed queries of this process |

| Setting | Default | Meaning |
| --- | --- | --- |
| `duckskein_execution` | `on` | `on`: use the cluster wherever several Workers can help. `off`: never. `force`: report an error if a query that reads files or tables cannot use it |
| `duckskein_cluster` | | The cluster to use, if there are several |
| `duckskein_exchange_credit_bytes` | 64 MiB | How many bytes may be on their way to one node |
| `duckskein_exchange_spool_uri` | | A directory on shared storage, to exchange rows through files instead |
| `duckskein_tls_cert_path`, `duckskein_tls_key_path`, `duckskein_tls_ca_path` | | TLS files in PEM format |
| `duckskein_insecure_plaintext` | `false` | Allow other addresses than loopback without TLS. Only for development |

</details>

## Status

DuckSkein is young. CI runs DuckDB's own SQL tests, TPC-H and TPC-DS on a cluster, but only on one machine. **Large clusters, slow networks and object storage have not been tested yet.**

- If a Worker is lost, the query fails. Nothing is repeated automatically.
- It works only in the DuckDB that is built with it, which has three small additions.
- There is no Python package yet, and tables of lakehouse formats are not distributed.

To work on DuckSkein, read [AGENTS.md](AGENTS.md).

## License

[Apache-2.0](LICENSE); MIT for DuckDB and the patches (`third_party/duckdb`, `patches/core/`).

DuckSkein is an independent project, not affiliated with or endorsed by the DuckDB Foundation. DuckDB is a trademark of the DuckDB Foundation.
