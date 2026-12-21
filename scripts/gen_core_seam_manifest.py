#!/usr/bin/env python3
"""Generate the Core seam manifest header from the fork-branch history of third_party/duckdb.

The fork branch is the upstream base (patches/core/UPSTREAM_BASE) plus one commit per Core seam.
Each seam commit carries git trailers:
  Seam: <NAME>              one per seam name the commit provides
  Seam-Tests: <DSK ids>     single-node tests of design doc 17 section 5
  Seam-Upstream: <url>      upstream issue or PR, or "none"
  Seam-Removal: <text>      condition under which the commit is dropped
The expected commits, in order, are listed in scripts/core_seams.txt.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys


def git(duckdb, *args):
    return subprocess.run(["git", "-C", duckdb, *args], check=True, capture_output=True, text=True).stdout


def read_expected(path):
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            names, kind = line.split("\t")
            if kind not in ("required", "conditional"):
                sys.exit(f"{path}: unknown kind {kind!r}")
            rows.append((names.split(), kind == "required"))
    return rows


def check_linear_ancestry(duckdb, base):
    res = subprocess.run(["git", "-C", duckdb, "merge-base", "--is-ancestor", base, "HEAD"],
                         capture_output=True, text=True)
    if res.returncode != 0:
        sys.exit(f"HEAD of {duckdb} is not a descendant of upstream base {base}")
    merges = git(duckdb, "rev-list", "--merges", f"{base}..HEAD").strip()
    if merges:
        sys.exit(f"fork branch history must be linear; found merge commit(s): {merges.splitlines()}")


def read_commits(duckdb, base):
    fmt = ("%H%x00%(trailers:key=Seam,valueonly)%x00%(trailers:key=Seam-Tests,valueonly)%x00"
           "%(trailers:key=Seam-Upstream,valueonly)%x00%(trailers:key=Seam-Removal,valueonly)%x01")
    out = git(duckdb, "log", "--reverse", f"--format={fmt}", f"{base}..HEAD")
    commits = []
    for rec in out.split("\x01"):
        rec = rec.strip("\n")
        if not rec:
            continue
        sha, seams, tests, upstream, removal = rec.split("\x00")
        patch = git(duckdb, "diff-tree", "-p", "--no-commit-id", sha)
        patch_id = subprocess.run(["git", "-C", duckdb, "patch-id", "--stable"], input=patch, check=True,
                                  capture_output=True, text=True).stdout.split()
        commits.append({
            "commit": sha,
            "patch_id": patch_id[0] if patch_id else "",
            "seams": [s.strip() for s in seams.split("\n") if s.strip()],
            "tests": " ".join(tests.split()),
            "upstream": " ".join(upstream.split()),
            "removal": " ".join(removal.split()),
        })
    return commits


def validate_commits(commits, expected):
    expected_rows = [tuple(names) for names, _ in expected]
    expected_names = {n for names, _ in expected for n in names}

    seen = set()
    duplicates = []
    unexpected = []
    untagged = []
    for c in commits:
        if not c["seams"]:
            untagged.append(c["commit"])
            continue
        for s in c["seams"]:
            if s not in expected_names:
                unexpected.append(s)
            if s in seen:
                duplicates.append(s)
            seen.add(s)

    if unexpected or untagged or duplicates:
        sys.exit(f"fork branch violates scripts/core_seams.txt: "
                 f"unexpected={unexpected} untagged={untagged} duplicates={duplicates}")

    # Verify commits match a subsequence of rows in core_seams.txt with complete per-row seam sets.
    row_idx = 0
    for c in commits:
        commit_set = set(c["seams"])
        matched = False
        while row_idx < len(expected_rows):
            row_set = set(expected_rows[row_idx])
            if commit_set == row_set:
                row_idx += 1
                matched = True
                break
            if commit_set & row_set:
                sys.exit(f"commit {c['commit'][:12]} has partial/mismatched seam set {sorted(commit_set)} "
                         f"for expected row {list(expected_rows[row_idx])}")
            row_idx += 1
        if not matched:
            sys.exit(f"commit {c['commit'][:12]} with seams {sorted(commit_set)} is out of order "
                     f"relative to scripts/core_seams.txt")


def cstr(s):
    out = ['"']
    for ch in s:
        if ch == "\\":
            out.append("\\\\")
        elif ch == '"':
            out.append('\\"')
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif ord(ch) < 0x20 or ord(ch) == 0x7F:
            out.append(f"\\x{ord(ch):02x}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def write_header(path, source_id, base_sha, base_ref, patch_set_id, commits, expected):
    lines = [
        "// Generated by scripts/gen_core_seam_manifest.py from third_party/duckdb. Do not edit.",
        "#pragma once", "", "namespace duckdb {", "namespace duckskein {", "namespace generated {", "",
        f"static constexpr const char *CORE_SOURCE_ID = {cstr(source_id)};",
        f"static constexpr const char *CORE_UPSTREAM_BASE = {cstr(base_sha)};",
        f"static constexpr const char *CORE_UPSTREAM_REF = {cstr(base_ref)};",
        f"static constexpr const char *CORE_PATCH_SET_ID = {cstr(patch_set_id)};", "",
        "struct SeamEntry {", "\tconst char *name;", "\tconst char *commit;", "\tconst char *tests;",
        "\tconst char *upstream;", "\tconst char *removal;", "};", "",
        "// Terminated by an entry whose name is nullptr.",
        "static constexpr SeamEntry CORE_SEAMS_PRESENT[] = {",
    ]
    for c in commits:
        for s in c["seams"]:
            lines.append(f"    {{{cstr(s)}, {cstr(c['commit'])}, {cstr(c['tests'])}, "
                         f"{cstr(c['upstream'])}, {cstr(c['removal'])}}},")
    lines += ["    {nullptr, nullptr, nullptr, nullptr, nullptr}};", "",
              "struct ExpectedSeam {", "\tconst char *name;", "\tbool required;", "};", "",
              "// Terminated by an entry whose name is nullptr.",
              "static constexpr ExpectedSeam CORE_SEAMS_EXPECTED[] = {"]
    for names, req in expected:
        for n in names:
            lines.append(f"    {{{cstr(n)}, {'true' if req else 'false'}}},")
    lines += ["    {nullptr, false}};", "", "} // namespace generated", "} // namespace duckskein",
              "} // namespace duckdb", ""]
    content = "\n".join(lines)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            if f.read() == content:
                return
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duckdb", required=True, help="path of the third_party/duckdb checkout")
    ap.add_argument("--base", required=True, help="patches/core/UPSTREAM_BASE: '<sha> <upstream ref>'")
    ap.add_argument("--seams", required=True, help="scripts/core_seams.txt")
    ap.add_argument("--out", help="header file to write")
    ap.add_argument("--json", action="store_true", help="print the manifest as JSON instead of a summary")
    args = ap.parse_args()

    with open(args.base, encoding="utf-8") as f:
        base_sha, base_ref = f.read().split()[:2]
    check_linear_ancestry(args.duckdb, base_sha)
    source_id = git(args.duckdb, "rev-parse", "HEAD").strip()
    expected = read_expected(args.seams)
    commits = read_commits(args.duckdb, base_sha)
    validate_commits(commits, expected)
    patch_set_id = (hashlib.sha256("\n".join(c["patch_id"] for c in commits).encode()).hexdigest()
                    if commits else "none")

    present = {s: c for c in commits for s in c["seams"]}
    expected_names = {n for names, _ in expected for n in names}
    missing_required = [n for names, req in expected if req for n in names if n not in present]

    if args.out:
        write_header(args.out, source_id, base_sha, base_ref, patch_set_id, commits, expected)

    if args.json:
        print(json.dumps({
            "source_id": source_id, "upstream_base": base_sha, "upstream_ref": base_ref,
            "core_patch_set_id": patch_set_id, "commits": commits,
            "expected": [{"names": names, "required": req} for names, req in expected],
            "missing_required": missing_required,
        }, indent=2))
    else:
        print(f"source {source_id[:12]} on {base_ref}@{base_sha[:12]}: {len(commits)} seam commit(s), "
              f"{len(present)}/{len(expected_names)} seam names present, "
              f"{len(missing_required)} required missing, patch set {patch_set_id[:12]}")


if __name__ == "__main__":
    main()
