# DuckSkein

**DuckSkein** turns [DuckDB](https://duckdb.org) into a native distributed MPP SQL engine: an out-of-tree C++17 extension paired with 13 minimal, generic DuckDB `v2.0.1` Core seams, shipped together as a single Compute Build.

## Why DuckSkein

- **Any node can be Coordinator, Worker, or both**: No external coordinator daemon, scheduler service, or metadata store. Any DuckSkein Compute Build process (CLI, C++, or Python) can coordinate queries, serve as a Worker (`CALL duckskein_start_worker()`), or both simultaneously.
- **Zero-rebind native physical-plan IR**: The Coordinator plans once and ships sealed DuckDB physical operator subgraphs (`PhysicalPlanCodec`). Workers restore and execute directly (`ExecutePhysicalPlan`) with **zero Binder, Optimizer, or PhysicalPlanGenerator calls**, preserving full DuckDB SQL semantics.
- **Native `DataChunk` Exchange + adaptive `SHARED_SPOOL`**: Direct Worker-to-Worker streaming of native DuckDB `DataChunk` frames (credit-based flow control, `BufferManager` accounting, non-blocking `BLOCKED` scheduling), plus object-store `SHARED_SPOOL` for large or cross-AZ shuffles.
- **Distributed optimization & resilience**: Skew-aware placement, sealed `SealedFileList` file/row-group splits, distributed MinMax/BloomSet Runtime Filters, and tri-state lakehouse commit recovery.
- **Secure & strict by default**: Mutual TLS (mTLS) is required for all non-loopback endpoints; loading `duckskein` on a DuckDB build missing any required Core seam fails loudly with `UNSUPPORTED_DUCKDB_BUILD`.

```text
   Any DuckSkein DuckDB Node (Coordinator [+ optional Local Worker])
       │  TCP / mTLS RPC: sealed PlanEnvelope + SealedFileList splits
       ▼
  ┌──────────┐       Native DataChunk stream       ┌──────────┐
  │ Worker 0 │◄───────── (or SHARED_SPOOL) ───────►│ Worker N │
  └──────────┘     0 re-bind / 0 re-optimize       └──────────┘
```

## Quick Start

```sql
LOAD 'duckskein';

-- Start local Worker service (loopback plaintext allowed by default)
CALL duckskein_start_worker('127.0.0.1:7400');
CALL duckskein_create_cluster('analytics');

-- Non-loopback Workers require mTLS by default
SET duckskein_tls_cert_path = '/etc/duckskein/node.crt';
SET duckskein_tls_key_path  = '/etc/duckskein/node.key';
SET duckskein_tls_ca_path   = '/etc/duckskein/ca.crt';

CALL duckskein_add_worker('analytics', '10.0.1.11:7400');
CALL duckskein_add_worker('analytics', '10.0.1.12:7400');

-- Live preflight check (reachability, Core build, TLS mode, RTT)
SELECT * FROM duckskein_cluster_check('analytics');

-- Inspect the distributed plan (text or JSON) and execute normally
EXPLAIN (FORMAT duckskein)
SELECT l_returnflag, sum(l_extendedprice * (1 - l_discount))
FROM read_parquet('s3://warehouse/lineitem/*.parquet')
GROUP BY l_returnflag;
```

## SQL Surface

- **Cluster & lifecycle (`CALL`)**: `duckskein_start_worker`, `duckskein_stop_worker`, `duckskein_create_cluster`, `duckskein_add_worker`, `duckskein_remove_worker`, `duckskein_drop_cluster`, `duckskein_cancel_query`.
- **Inspection & recovery**: `duckskein_clusters()`, `duckskein_workers([name])`, `duckskein_cluster_check([name])`, `duckskein_queries()`, `duckskein_last_write_outcome()`, `duckskein_resolve_write(id)`.
- **EXPLAIN**: `EXPLAIN (FORMAT duckskein | duckskein_json)` and `EXPLAIN (ANALYZE, FORMAT duckskein | duckskein_json)`.
- **Settings**: 23 `duckskein_*` options (execution mode `off`/`auto`/`force`, exchange mode `direct`/`object_store`/`auto`, credit budget, speculative race thresholds, retries, background NDV sketching, mTLS paths). Inspect via `SELECT name, value, description FROM duckdb_settings() WHERE name LIKE 'duckskein_%'`.

## Build & Test

```bash
git clone --recursive git@github.com:duckskein/duckskein.git
cd duckskein

# Build DuckDB Core (v2.0.1 + 13 linear Core seams) and duckskein extension
make release
make test

# Run the SQL tests of DuckDB with the extension: distributed execution off, then on a local cluster
make test_native

# Verify Core seam patches apply cleanly onto upstream v2.0.1
bash scripts/export_core_patches.sh
```

Run the C++ unit test suite and `>= 95%` LLVM diff-coverage gate:

```bash
cmake -G Ninja -DEXTENSION_STATIC_BUILD=1 \
  -DDUCKDB_EXTENSION_CONFIGS="$PWD/extension_config.cmake" \
  -DDUCKSKEIN_BUILD_CPP_TESTS=ON -DDUCKSKEIN_ENABLE_COVERAGE=ON \
  -DBUILD_SHELL=FALSE -DBUILD_UNITTESTS=FALSE -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -S third_party/duckdb -B build/coverage
cmake --build build/coverage --target duckskein_unittest

python3 scripts/diff_coverage.py --base HEAD~1 --paths src/ \
  --binary build/coverage/extension/duckskein/duckskein_unittest \
  --min-line-coverage 95 -- \
  build/coverage/extension/duckskein/duckskein_unittest
```

## Repository Structure

- `src/` — C++17 extension (`plan_ir/`, `statistics/`, `optimizer/`, `filter/`, `provider/`, `exchange/`, `network/`, `execution/`, `cluster/`, `interface/`).
- `third_party/duckdb` — Submodule (`../duckdb`) on `duckskein/core-v2.0.1` (upstream `v2.0.1` + 13 linear Core seam commits; zero behavioral impact when DuckSkein is not loaded).
- `patches/core/` — Exported Core seam patches generated by `scripts/export_core_patches.sh`.
- `test/` — `test/sql/` (sqllogictests), `test/duckskein/` (unit tests), `test/cluster/` (multi-process/network/mTLS), `test/tpch/` (3-node TPC-H).

## License

Apache-2.0 for DuckSkein (`src/`, `scripts/`, `test/`); MIT for DuckDB and Core seam patches (`third_party/duckdb`, `patches/core/`).
