# DuckSkein

DuckSkein turns DuckDB into a distributed MPP engine: a DuckDB extension plus a small set of Core patches
("seams"), shipped together as one Compute Build.

The design documents are the specification. They live next to this repository in the DuckDB working
checkout: `../duckdb/duckskein_design/` (Chinese) and `../duckdb/duckskein_design/en/` (English). Document
18 is the implementation plan this repository follows; section references below point into that set.

## Layout

| Path | Purpose |
| --- | --- |
| `third_party/duckdb` | submodule on the fork branch `duckskein/core-v2.0-cyanoptera-d8b295d88e3`: upstream `v2.0-cyanoptera` at `d8b295d88e3` plus one commit per Core seam (18 §2.2) |
| `third_party/duckdb-python` | submodule pinned to an upstream duckdb-python commit; the Compute Build wheel is built from it (18 §2.5) |
| `third_party/extension-ci-tools` | DuckDB's out-of-tree extension build scripts, included by the Makefile (18 §2.6) |
| `src/` | the extension, one directory per subsystem (18 §2.7) |
| `scripts/core_seams.txt` | the expected seam commits in order (17 §3, 18 §4) |
| `scripts/gen_core_seam_manifest.py` | derives the seam manifest from the fork branch's commit trailers; run by CMake |
| `scripts/export_core_patches.sh` | exports the seam commits to `patches/core/` and runs checks 1 and 2 of 18 §2.3 |
| `patches/core/` | `UPSTREAM_BASE`, the upstream commit the seams sit on, and the exported patches (review artifacts only) |
| `test/sql/` | sqllogictest cases |

The submodule URL `../duckdb` is relative, so it resolves to the `duckdb` repository next to this one both
locally and wherever this repository is hosted.

## Build and test

```sh
make release   # third_party/duckdb plus the extension, with Ninja, into build/release
make test      # sqllogictests under test/sql against build/release/test/unittest
```

## Core seams

Each seam is one commit on the fork branch carrying the trailers `Seam:`, `Seam-Tests:`, `Seam-Upstream:`
and `Seam-Removal:` (18 §2.2). At LOAD the extension compares the running library with the Core it was
compiled against and refuses with `UNSUPPORTED_DUCKDB_BUILD` when a required seam is missing (18 §2.6).
Until all seams exist the extension is not statically linked (`extension_config.cmake`), so the shell and
unittest built here behave as plain DuckDB.

CMake prints the seam status at configure time (`duckskein Core seams: ...`). Core seams are developed and
tested in `third_party/duckdb` with its own build (`GEN=ninja make reldebug` there): the seam tests are
DuckDB unittests, for example `test/configs/verify_physical_plan_codec.json`, which runs the sqllogictests
with every physical plan restored by the codec.

## License

Apache-2.0 for DuckSkein's own code. DuckDB, and modifications to DuckDB files on the fork branch, stay
under DuckDB's MIT license (14 §7.5).
