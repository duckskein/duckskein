# DuckSkein

**DuckSkein** turns [DuckDB](https://duckdb.org) into a native distributed MPP SQL engine: an out-of-tree C++17 DuckDB extension paired with a small, generic, strictly linear set of 13 DuckDB `v2.0.1` Core seams, shipped together as a single Compute Build.

Unlike SQL-rewriting or object-store-only distributed DuckDB wrappers, DuckSkein preserves **native DuckDB physical plans, native `DataChunk` wire framing, and single-process embedded ergonomics**:

- **Zero-rebind native physical-plan IR**: The Coordinator plans a query once and ships sealed DuckDB physical operator subgraphs (`PhysicalPlanCodec` + `PlanEnvelope`). Workers restore and execute the exact physical plan directly (`ClientContext::ExecutePhysicalPlan`) with **zero Binder, Optimizer, or PhysicalPlanGenerator invocations**, preserving full DuckDB SQL semantics (collations, decimal/hugeint precision, complex types, window frames, CTEs, correlated subqueries, custom functions, and frozen session settings).
- **Native push-based streaming `DataChunk` Exchange + adaptive `SHARED_SPOOL`**: Direct Worker-to-Worker and Worker-to-Coordinator streaming of native DuckDB `DataChunk` frames (zero Arrow/SQL translation, credit-based flow control, `BufferManager` accounting, and non-blocking `BLOCKED` / `InterruptState::Callback` scheduling), complemented by native-framed `SHARED_SPOOL` object-store exchange for large shuffles, cross-AZ topologies, and stage-level isolation.
- **Cost-based distributed optimization & distributed Runtime Filters**: Cohort-width sizing, skew-aware partition load modeling, non-blocking background HLL/NDV sketching (`duckskein_background_ndv_sketch`), sealed deterministic file/row-group splits (`SealedFileList`), and distributed MinMax/BloomSet Runtime Filters integrated with `ExternalInputGate`.
- **Interactive-first execution & resilience**: Speculative local-vs-cluster racing in `auto` mode (`duckskein_race_delay_ms`), bounded pre-first-row read-only statement retry on pinned read views (`duckskein_query_retries`), deterministic owner-loss watchdog cancellation, and tri-state lakehouse commit recovery (`COMMITTED` / `NOT_COMMITTED` / `UNKNOWN`).
- **Secure by default, zero silent degradation**: Non-loopback Worker listeners and outbound connections enforce mutual TLS (mTLS) by default; loading `duckskein` against any DuckDB Core missing a required seam fails immediately with `UNSUPPORTED_DUCKDB_BUILD`.

---

## Architecture Overview

```text
                        SQL / CLI / C++ / Python Client
                                       │
                                       ▼
┌────────────────────────────────────────────────────────────────────────────┐
│                           Coordinator Node (DuckDB)                        │
│  Binder -> Optimizer -> DistributedOptimizer -> PhysicalPlanFragmenter     │
│    - Freezes SessionSemanticsManifest + FrozenQuerySettings                │
│    - Splits lakehouse scans into disjoint SealedFileList manifests         │
│    - Seals PlanEnvelope (PhysicalPlanCodec + FORCE_SATURATION + digest)    │
│    - Renders single-plan EXPLAIN (FORMAT duckskein | duckskein_json)       │
└───────────────┬──────────────────────┬──────────────────────┬──────────────┘
                │ TCP / mTLS RPC       │ TCP / mTLS RPC       │ TCP / mTLS RPC
                │ (PlanEnvelope +      │ (PlanEnvelope +      │ (PlanEnvelope +
                │  StageOutputRouting) │  StageOutputRouting) │  StageOutputRouting)
                ▼                      ▼                      ▼
       ┌────────────────┐     ┌────────────────┐     ┌────────────────┐
       │   Worker 0     │◄───►│   Worker 1     │◄───►│   Worker 2     │
       │ ExecutePhysical│     │ ExecutePhysical│     │ ExecutePhysical│
       │ Plan (0 rebind)│     │ Plan (0 rebind)│     │ Plan (0 rebind)│
       └────────────────┘     └────────────────┘     └────────────────┘
             Native DataChunk streaming (DIRECT_STREAM) or SHARED_SPOOL
```

---

## Quick Start (SQL)

Load the extension into a DuckSkein Compute Build and manage Workers and Coordinator-local clusters directly from SQL:

```sql
LOAD 'duckskein';

-- Start the local Worker service (loopback plaintext allowed by default)
CALL duckskein_start_worker('127.0.0.1:7400');

-- Create a Coordinator-local cluster (automatically includes the local Worker)
CALL duckskein_create_cluster('analytics');

-- For non-loopback Workers, configure mTLS certificates (enforced by default)
SET duckskein_tls_cert_path = '/etc/duckskein/node.crt';
SET duckskein_tls_key_path  = '/etc/duckskein/node.key';
SET duckskein_tls_ca_path   = '/etc/duckskein/ca.crt';

-- Add remote Workers (verified live via endpoint, Core build, and ExecutionProfile)
CALL duckskein_add_worker('analytics', '10.0.1.11:7400');
CALL duckskein_add_worker('analytics', '10.0.1.12:7400');

-- Preflight health, build compatibility, TLS mode, and RTT check
SELECT * FROM duckskein_cluster_check('analytics');

-- Inspect the sealed distributed physical plan (text or strict JSON)
EXPLAIN (FORMAT duckskein)
SELECT l_returnflag, l_linestatus, sum(l_extendedprice * (1 - l_discount)) AS rev
FROM read_parquet('s3://warehouse/lineitem/*.parquet')
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;

EXPLAIN (ANALYZE, FORMAT duckskein_json)
SELECT count(*) FROM read_parquet('s3://warehouse/orders/*.parquet');

-- Optional: switch Exchange transport to object-store SHARED_SPOOL
SET duckskein_exchange_spool_uri = 's3://warehouse/duckskein_spool';
SET duckskein_exchange_mode = 'auto';  -- 'direct' | 'object_store' | 'auto'
```

---

## Public SQL Surface

### Cluster & Worker Management (`CALL`)

| Procedure | Description |
| --- | --- |
| `duckskein_start_worker([endpoint])` | Start the local Worker service (defaults to `127.0.0.1:7400`) |
| `duckskein_stop_worker([drain], [wait_ms])` | Stop (optionally draining active queries up to `wait_ms`) |
| `duckskein_create_cluster(name)` | Create a Coordinator-local cluster containing the local Worker |
| `duckskein_add_worker(name, endpoint)` | Probe and add a remote Worker to a cluster |
| `duckskein_remove_worker(name, endpoint)` | Remove a remote Worker from a cluster |
| `duckskein_drop_cluster(name)` | Drop a Coordinator-local cluster without stopping the local Worker |
| `duckskein_cancel_query(query_id)` | Idempotently cancel an active Coordinator or Worker query |

### Observation & Recovery Table Functions

| Table Function | Description |
| --- | --- |
| `duckskein_clusters()` | List Coordinator-local clusters and bound local endpoints |
| `duckskein_workers([name])` | Inspect Workers, availability status, profiles, and active query counts |
| `duckskein_cluster_check([name])` | Live read-only preflight check (status, protocol, Core build, TLS mode, RTT, catalog parity) |
| `duckskein_queries()` | Active Coordinator and Worker queries on the current `DatabaseInstance` |
| `duckskein_last_write_outcome()` | Last write outcome (`COMMITTED` / `NOT_COMMITTED` / `UNKNOWN` / `NATIVE_LOCAL_COMMIT`) on this connection |
| `duckskein_resolve_write(write_request_id)` | Resolve a write request ID via local receipts or registered Provider resolvers |

### Settings (23 Total)

- **Connection-scoped (17, frozen at `QueryBegin`)**: `duckskein_execution` (`off`/`auto`/`force`), `duckskein_cluster`, `duckskein_max_query_duration`, `duckskein_owner_loss_timeout` (`>= 3000` ms), `duckskein_planning_sample_rows`, `duckskein_planning_sample_budget_ms`, `duckskein_partitions_per_worker`, `duckskein_recursive_cte_mode` (`auto`/`single_owner`/`rounds`), `duckskein_recursive_assumed_rounds` (`[1, 10000]`), `duckskein_exchange_credit_bytes` (`[1 MiB, 1 GiB]`), `duckskein_exchange_mode` (`direct`/`object_store`/`auto`), `duckskein_exchange_spool_uri`, `duckskein_race_delay_ms`, `duckskein_race_min_rows`, `duckskein_race_max_rows`, `duckskein_query_retries`, `duckskein_background_ndv_sketch`.
- **Instance-scoped (6, read at Worker start)**: `duckskein_worker_max_active_queries`, `duckskein_spool_directory`, `duckskein_tls_cert_path`, `duckskein_tls_key_path`, `duckskein_tls_ca_path`, `duckskein_insecure_plaintext`.

### EXPLAIN Formats

- `EXPLAIN (FORMAT duckskein)` and `EXPLAIN (FORMAT duckskein_json)` render a single sealed static plan snapshot (`snapshot_digest`) with zero execution or sampling side effects.
- `EXPLAIN (ANALYZE, FORMAT duckskein)` and `EXPLAIN (ANALYZE, FORMAT duckskein_json)` attach an immutable runtime profile overlay (`overlay_digest`) on top of the static snapshot.

---

## DuckDB Core Seams (`duckskein/core-v2.0.1`)

All Core modifications live as **13 linear, generic, DuckSkein-agnostic commits** on top of upstream DuckDB `v2.0.1` (`8d78114e90a5`), with zero behavioral or plan-text change when DuckSkein is not loaded:

| # | Seam Name(s) | Purpose |
| --- | --- | --- |
| 1 | `NATIVE_DETERMINISTIC_PIPELINE_DEPENDENCIES` | `FORCE_SATURATION` pipeline dependency mode independent of local thread count |
| 2 | `NATIVE_PIPELINE_BUILD_CHECKPOINT`, `NATIVE_SCHEDULE_GATE` | Pre-schedule `PipelineGraphView` checkpoint (`OnPipelinesBuilt`) and atomic `TryWinStopBeforeSchedule` gate |
| 3 | `NATIVE_MULTI_SINK_ROOT` | Native multi-sink root operator (`PhysicalMultiSinkRoot`) |
| 4 | `NATIVE_PHYSICAL_PLAN_CODEC` | Strict physical operator graph binary codec and deterministic cross-process digest (`46` operator types) |
| 5 | `NATIVE_PHYSICAL_PLAN_START` | Direct `ClientContext::ExecutePhysicalPlan` entrypoint bypassing Binder/Optimizer/Planner |
| 6 | `NATIVE_DATA_CHUNK_WIRE_CODEC` | Allocator-bound `DataChunk::Deserialize(deserializer, allocator)` with zero-copy/accounting preservation |
| 7 | `NATIVE_EXTERNAL_INPUT_PIPELINE` | `ExternalInputGate` (`PRE_INIT`/`PRE_SCHEDULE`) scheduling for runtime filters and external inputs |
| 8 | `NATIVE_JOIN_ORDER_REPLACEMENT_HOOK` | Whole-tree `OptimizerExtension::join_order_replacement_hook` at `JOIN_ORDER` |
| 9 | `NATIVE_OPTIMIZER_PASS_DISPOSITION` | Exhaustive optimizer pass disposition policy isolating opaque distributed boundaries |
| 10 | `NATIVE_SELECTED_PHYSICAL_PLANNING` | Deterministic `PhysicalSelectionConstraintSet` pinning join/aggregate/order algorithms and build sides |
| 11 | `NATIVE_SEALED_FILE_LIST_SCAN` | Serializable `SealedFileList` with file and half-open row-group range splits |
| 12 | `NATIVE_EXPLAIN_SNAPSHOT` | Single-plan `TreeRenderer` registration and `OnPhysicalPlanFinalized` hook |
| 13 | `PROVIDER_TRISTATE_COMMIT` | `TransactionOutcomeUnknown` tri-state commit hook without aborting valid state |

Every seam commit carries `Seam:`, `Seam-Tests:`, `Seam-Upstream:`, and `Seam-Removal:` trailers. At load time `duckskein` validates the running DuckDB `SourceID` and required seam manifest and rejects incomplete builds with `DuckSkein UNSUPPORTED_DUCKDB_BUILD:`.

---

## Repository Layout

| Path | Purpose |
| --- | --- |
| `src/plan_ir/` | Core seam manifest verification, `ExecutionProfile`, `SessionSemanticsManifest`, and `PlanEnvelopeCodec` |
| `src/statistics/` | `StatisticsCatalog`, HLL NDV estimation, bounded sampling, and `BackgroundNdvSketcher` |
| `src/optimizer/` | `DistributedOptimizer` cost model, cohort ladder, aggregate strategy, and Core Seams #8/#9/#10 integration |
| `src/filter/` | `RuntimeFilterCoordinator` (MinMax & BloomSet merging, pruning, Core Seam #7 `ExternalInputGate`) |
| `src/provider/` | `SplitPlanner` (order-preserving splits, `> 1024` compact filename ranges, clustered co-splits) and `WriteCoordinator` |
| `src/exchange/` | `DataChunkWireCodec`, credit-bounded `ExchangeChannel`, and `SharedSpoolExchange` |
| `src/runtime/` | `QueryRegistry`, `WorkerQueryDriverPool`, `SpeculativeRaceCoordinator`, `StatementRetryController`, owner-loss watchdog |
| `src/cluster/` | `LocalClusterManager`, IPv4/IPv6 endpoint normalization, and default non-loopback mTLS policy |
| `src/interface/` | Error taxonomy, frozen settings, `EXPLAIN` snapshot renderers, and SQL public surface |
| `third_party/duckdb` | Submodule (`../duckdb`) tracking `duckskein/core-v2.0.1` |
| `third_party/duckdb-python` | Submodule pinned to DuckDB Python `v2.0.1` |
| `third_party/extension-ci-tools` | Submodule pinned to `v2.0-cyanoptera` |
| `scripts/` | Seam manifest generator, Core patch exporter/verifier (`export_core_patches.sh`), and LLVM diff-coverage gate (`diff_coverage.py`) |
| `patches/core/` | `UPSTREAM_BASE` and exported Core seam review patches (generated, never hand-edited) |
| `test/` | `test/sql/` (sqllogictests), `test/duckskein/` (Catch2 unit tests), `test/cluster/` (multi-process/network/mTLS), `test/tpch/` (3-node TPC-H) |

---

## Building & Testing

### Prerequisites

- C++17 toolchain (`clang++` / `g++`), `cmake` (>= 3.14), `ninja`, `python3`
- Optional: OpenSSL 3+ for mutual TLS transport

### Build Release Extension & Run SQL Tests

```bash
git clone --recursive git@github.com:duckskein/duckskein.git
cd duckskein

# Build DuckDB Core + loadable duckskein extension with Ninja
make release

# Run DuckSkein sqllogictest suite
make test
```

### Run C++ Unit Tests & LLVM Diff Coverage Gate (`>= 95%`)

```bash
cmake -G Ninja \
  -DEXTENSION_STATIC_BUILD=1 \
  -DDUCKDB_EXTENSION_CONFIGS="$PWD/extension_config.cmake" \
  -DDUCKSKEIN_BUILD_CPP_TESTS=ON \
  -DDUCKSKEIN_ENABLE_COVERAGE=ON \
  -DBUILD_SHELL=FALSE -DBUILD_UNITTESTS=FALSE \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -S third_party/duckdb -B build/coverage

cmake --build build/coverage --target duckskein_unittest

# Run Catch2 suite and enforce >= 95% LLVM source-based line coverage
python3 scripts/diff_coverage.py --base HEAD~1 --paths src/ \
  --binary build/coverage/extension/duckskein/duckskein_unittest \
  --min-line-coverage 95 -- \
  build/coverage/extension/duckskein/duckskein_unittest
```

### Verify Core Seams & Patch Re-Applicability

```bash
# Re-export patches and verify clean `git am` onto upstream v2.0.1
bash scripts/export_core_patches.sh

# Verify physical plan codec operator coverage
python3 third_party/duckdb/scripts/physical_plan_codec_coverage.py

# Run Core seam Catch2 suites inside third_party/duckdb
GEN=ninja make -C third_party/duckdb reldebug
third_party/duckdb/build/reldebug/test/unittest "[physical_plan_codec]"
```

---

## License

- **DuckSkein** (`src/`, `scripts/`, `test/`): [Apache License 2.0](LICENSE)
- **DuckDB & Core seam patches** (`third_party/duckdb`, `patches/core/`): MIT License (matching upstream DuckDB)
