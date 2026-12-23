#!/usr/bin/env python3
"""Measure LLVM source-based diff coverage for changed C/C++ lines in DuckSkein and DuckDB Core.

Runs one or more coverage-instrumented binaries (compiled with `-fprofile-instr-generate
-fcoverage-mapping`), merges `.profraw` profiles with `llvm-profdata`, exports JSON coverage via
`llvm-cov export`, and intersects covered/uncovered executable lines and branches with the
`git diff` against `--base`.

Examples:
  # Run the C++ tests and enforce >= 95% changed-line coverage in duckskein:
  python3 scripts/diff_coverage.py --base HEAD~1 --paths src/ \
      --binary build/coverage/extension/duckskein/duckskein_unittest \
      --min-line-coverage 95 -- build/coverage/extension/duckskein/duckskein_unittest

  # Measure coverage for a Core seam inside third_party/duckdb:
  python3 scripts/diff_coverage.py --repo third_party/duckdb --base v2.0.1 \
      --binary third_party/duckdb/build/coverage/test/unittest \
      --paths src/execution/physical_plan_codec.cpp \
      --min-line-coverage 95 -- third_party/duckdb/build/coverage/test/unittest "[physical_plan_codec]"

  # Append another test invocation onto the previous profile run:
  python3 scripts/diff_coverage.py --base HEAD~1 --append \
      --binary build/coverage/extension/duckskein/duckskein_unittest \
      -- build/coverage/extension/duckskein/duckskein_unittest "[copy]"

  # Re-read the last run without executing tests:
  python3 scripts/diff_coverage.py --no-run --summary

Exit codes:
  0  Coverage meets --min-line-coverage (and all test commands succeeded, unless --ignore-test-failures).
  1  Coverage is below --min-line-coverage, a changed source file is not part of the binaries, or uncovered changed
     lines exist (when --fail-on-uncovered is set).
  2  Coverage toolchain unavailable or no instrumented profile data found.
  3  Test command or git diff failed.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
CPP_EXTS = {".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".hxx"}


def find_llvm_tool(name):
    """Locate llvm-cov / llvm-profdata directly or via xcrun on macOS."""
    direct = shutil.which(name)
    if direct:
        return [direct]
    if sys.platform == "darwin" and shutil.which("xcrun"):
        res = subprocess.run(["xcrun", "--find", name], capture_output=True, text=True)
        if res.returncode == 0 and res.stdout.strip():
            return [res.stdout.strip()]
    return None


def git_changed_lines(repo_root, base, paths):
    """Return {abs_path: set(1-based added/modified line numbers)} relative to merge-base(`base`, HEAD)."""
    mb = subprocess.run(
        ["git", "-C", str(repo_root), "merge-base", base, "HEAD"],
        capture_output=True,
        text=True,
    )
    diff_base = mb.stdout.strip() if (mb.returncode == 0 and mb.stdout.strip()) else base
    cmd = ["git", "-C", str(repo_root), "diff", "--unified=0", "--no-color", diff_base]
    if paths:
        cmd += ["--", *paths]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        sys.stderr.write(f"git diff failed: {res.stderr}\n")
        sys.exit(3)

    changed = {}
    current_file = None
    for line in res.stdout.splitlines():
        if line.startswith("+++ b/"):
            rel = line[6:]
            abs_path = os.path.realpath(os.path.join(repo_root, rel))
            if Path(abs_path).suffix.lower() in CPP_EXTS:
                current_file = abs_path
                changed.setdefault(current_file, set())
            else:
                current_file = None
        elif line.startswith("+++ /dev/null"):
            current_file = None
        elif current_file is not None and line.startswith("@@ "):
            m = HUNK_RE.match(line)
            if not m:
                continue
            start = int(m.group(1))
            count = int(m.group(2)) if m.group(2) is not None else 1
            for lineno in range(start, start + count):
                changed[current_file].add(lineno)

    # Also include untracked C/C++ files when no explicit non-HEAD head is involved.
    st = subprocess.run(
        ["git", "-C", str(repo_root), "ls-files", "--others", "--exclude-standard", *(["--", *paths] if paths else [])],
        capture_output=True,
        text=True,
    )
    if st.returncode == 0:
        for rel in st.stdout.splitlines():
            if not rel:
                continue
            abs_path = os.path.realpath(os.path.join(repo_root, rel))
            if Path(abs_path).suffix.lower() not in CPP_EXTS or not os.path.isfile(abs_path):
                continue
            with open(abs_path, encoding="utf-8", errors="replace") as f:
                nlines = sum(1 for _ in f)
            changed[abs_path] = set(range(1, nlines + 1))

    return {k: v for k, v in changed.items() if v}


def parse_llvm_cov_export(export_json):
    """Extract per-file executable line execution counts and branch stats from `llvm-cov export` JSON."""
    file_lines = {}
    file_branches = {}
    for data_entry in export_json.get("data", []):
        for fentry in data_entry.get("files", []):
            fname = os.path.realpath(fentry["filename"])
            segments = fentry.get("segments", [])
            line_counts = file_lines.setdefault(fname, {})

            # llvm-cov segments: [line, col, count, hasCount, isRegionEntry, isGapRegion]
            active_count = None
            active_has_count = False
            prev_line = None
            for seg in segments:
                line, _col, count, has_count, _is_entry = seg[:5]
                is_gap = seg[5] if len(seg) > 5 else False
                if prev_line is not None and active_has_count and line > prev_line:
                    for ln in range(prev_line + 1, line):
                        line_counts[ln] = max(line_counts.get(ln, 0), active_count)
                if has_count and not is_gap:
                    line_counts[line] = max(line_counts.get(line, 0), count)
                    active_count = count
                    active_has_count = True
                else:
                    active_has_count = False
                    active_count = None
                prev_line = line

            branches = fentry.get("branches", [])
            bmap = file_branches.setdefault(fname, {})
            # llvm-cov branches: [l1, c1, l2, c2, trueCount, falseCount, fileID, expandedFileID, kind]
            for br in branches:
                if len(br) < 6:
                    continue
                l1, _c1, _l2, _c2, tcnt, fcnt = br[:6]
                entry = bmap.setdefault(l1, [0, 0])
                entry[0] += (1 if tcnt > 0 else 0) + (1 if fcnt > 0 else 0)
                entry[1] += 2
    return file_lines, file_branches


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repo", default=".", help="Git repository root to diff (default: current directory)")
    parser.add_argument("--base", default="HEAD", help="Git revision to diff against (default: HEAD)")
    parser.add_argument("--paths", nargs="*", default=[], help="Optional path filters within --repo")
    parser.add_argument("--binary", action="append", default=[], help="Instrumented binary or shared library path")
    parser.add_argument("--state-dir", default="/tmp/duckskein-diff-coverage", help="Directory for profraw/profdata")
    parser.add_argument("--append", action="store_true", help="Accumulate coverage onto existing profdata in --state-dir")
    parser.add_argument("--no-run", action="store_true", help="Skip running tests and analyze existing profdata")
    parser.add_argument("--ignore-test-failures", action="store_true", help="Still report coverage when tests fail")
    parser.add_argument("--min-line-coverage", type=float, default=95.0, help="Minimum changed-line coverage %% (default: 95.0)")
    parser.add_argument("--fail-on-uncovered", action="store_true", help="Exit 1 if any changed executable line is uncovered")
    parser.add_argument("--summary", action="store_true", help="Print per-file summary without listing every line")
    parser.add_argument("--json", dest="json_out", help="Write structured JSON report to this path")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="Test command to run after `--`")
    args = parser.parse_args()

    cmd = args.command
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]

    llvm_profdata = find_llvm_tool("llvm-profdata")
    llvm_cov = find_llvm_tool("llvm-cov")
    if not llvm_profdata or not llvm_cov:
        sys.stderr.write("ERROR: llvm-profdata and llvm-cov are required (install Xcode Command Line Tools or LLVM).\n")
        sys.exit(2)

    repo_root = Path(args.repo).resolve()
    state_dir = Path(args.state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    profdata_path = state_dir / "merged.profdata"
    meta_path = state_dir / "meta.json"

    binaries = list(args.binary)
    if args.no_run and not binaries and meta_path.exists():
        binaries = json.loads(meta_path.read_text(encoding="utf-8")).get("binaries", [])
    if not binaries:
        if cmd:
            binaries = [cmd[0]]
        else:
            sys.stderr.write("ERROR: specify --binary <path> (or provide a test command after `--`).\n")
            sys.exit(2)

    test_exit = 0
    if not args.no_run:
        if not cmd:
            sys.stderr.write("ERROR: no test command supplied after `--` (or pass --no-run).\n")
            sys.exit(2)
        run_dir = state_dir / "profraw"
        if not args.append:
            if run_dir.exists():
                shutil.rmtree(run_dir)
            if profdata_path.exists():
                profdata_path.unlink()
        run_dir.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        env["LLVM_PROFILE_FILE"] = str(run_dir / "run-%p-%m.profraw")
        proc = subprocess.run(cmd, env=env)
        test_exit = proc.returncode
        if test_exit != 0 and not args.ignore_test_failures:
            sys.stderr.write(f"ERROR: test command failed with exit code {test_exit}\n")
            sys.exit(3)

        profraws = sorted(str(p) for p in run_dir.glob("*.profraw"))
        if not profraws:
            sys.stderr.write(
                "ERROR: no .profraw files produced. Compile with -fprofile-instr-generate -fcoverage-mapping.\n"
            )
            sys.exit(2)
        merge_inputs = ([str(profdata_path)] if (args.append and profdata_path.exists()) else []) + profraws
        mres = subprocess.run([*llvm_profdata, "merge", "-sparse", *merge_inputs, "-o", str(profdata_path)],
                              capture_output=True, text=True)
        if mres.returncode != 0:
            sys.stderr.write(f"ERROR: llvm-profdata merge failed: {mres.stderr}\n")
            sys.exit(2)
        # Remove consumed .profraw files so subsequent --append runs never re-merge old profiles.
        for raw_path in profraws:
            try:
                Path(raw_path).unlink()
            except OSError:
                pass
        meta_path.write_text(json.dumps({"binaries": binaries}, indent=2), encoding="utf-8")

    if not profdata_path.exists():
        sys.stderr.write(f"ERROR: no merged profile at {profdata_path}; run without --no-run first.\n")
        sys.exit(2)

    changed = git_changed_lines(repo_root, args.base, args.paths)
    if not changed:
        print(f"No changed C/C++ lines relative to {args.base}.")
        if args.json_out:
            Path(args.json_out).write_text(
                json.dumps({"base": args.base, "covered_lines": 0, "total_lines": 0, "line_pct": 100.0, "files": []},
                           indent=2),
                encoding="utf-8",
            )
        sys.exit(0)

    cov_cmd = [*llvm_cov, "export", f"-instr-profile={profdata_path}", binaries[0]]
    for extra in binaries[1:]:
        cov_cmd += ["-object", extra]
    cov_cmd += ["--", *sorted(changed.keys())]
    cres = subprocess.run(cov_cmd, capture_output=True, text=True)
    if cres.returncode != 0:
        sys.stderr.write(f"ERROR: llvm-cov export failed: {cres.stderr}\n")
        sys.exit(2)

    file_lines, file_branches = parse_llvm_cov_export(json.loads(cres.stdout))

    total_lines = 0
    covered_lines = 0
    total_branches = 0
    covered_branches = 0
    report_files = []

    for abs_path in sorted(changed.keys()):
        rel = os.path.relpath(abs_path, repo_root)
        exec_map = file_lines.get(abs_path, {})
        bmap = file_branches.get(abs_path, {})
        f_exec = sorted(ln for ln in changed[abs_path] if ln in exec_map)
        f_cov = [ln for ln in f_exec if exec_map[ln] > 0]
        f_uncov = [ln for ln in f_exec if exec_map[ln] == 0]

        fb_cov = sum(bmap[ln][0] for ln in changed[abs_path] if ln in bmap)
        fb_tot = sum(bmap[ln][1] for ln in changed[abs_path] if ln in bmap)
        f_uncov_branches = [ln for ln in sorted(changed[abs_path]) if ln in bmap and bmap[ln][0] < bmap[ln][1]]

        total_lines += len(f_exec)
        covered_lines += len(f_cov)
        total_branches += fb_tot
        covered_branches += fb_cov

        pct = (100.0 * len(f_cov) / len(f_exec)) if f_exec else 100.0
        report_files.append({
            "file": rel,
            "covered_lines": len(f_cov),
            "total_lines": len(f_exec),
            "line_pct": round(pct, 2),
            "uncovered_lines": f_uncov,
            "covered_branches": fb_cov,
            "total_branches": fb_tot,
            "uncovered_branch_lines": f_uncov_branches,
        })

        bstr = f", {fb_cov}/{fb_tot} B" if fb_tot else ""
        print(f"{rel}: {len(f_cov)}/{len(f_exec)} L ({pct:.1f}%){bstr}")
        if not args.summary and f_uncov:
            print(f"  uncovered lines: {', '.join(str(x) for x in f_uncov)}")
        if not args.summary and f_uncov_branches:
            print(f"  partial branch lines: {', '.join(str(x) for x in f_uncov_branches)}")

    line_pct = (100.0 * covered_lines / total_lines) if total_lines else 100.0
    branch_pct = (100.0 * covered_branches / total_branches) if total_branches else 100.0
    print(
        f"TOTAL: {covered_lines}/{total_lines} L ({line_pct:.2f}%), "
        f"{covered_branches}/{total_branches} B ({branch_pct:.2f}%), test_exit={test_exit}"
    )

    if args.json_out:
        Path(args.json_out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.json_out).write_text(
            json.dumps({
                "repo": str(repo_root),
                "base": args.base,
                "test_exit": test_exit,
                "covered_lines": covered_lines,
                "total_lines": total_lines,
                "line_pct": round(line_pct, 2),
                "covered_branches": covered_branches,
                "total_branches": total_branches,
                "branch_pct": round(branch_pct, 2),
                "min_line_coverage": args.min_line_coverage,
                "files": report_files,
            }, indent=2),
            encoding="utf-8",
        )

    # Headers may have no code of their own, but a source file without any is not part of the binary.
    not_built = [os.path.relpath(path, repo_root) for path in sorted(changed)
                 if path not in file_lines and Path(path).suffix.lower() in {".c", ".cc", ".cpp", ".cxx"}]
    if not_built:
        sys.stderr.write(f"FAILED: the binaries contain nothing of {', '.join(not_built)}\n")
        sys.exit(1)
    if total_lines > 0 and line_pct < args.min_line_coverage:
        sys.stderr.write(
            f"FAILED: changed-line coverage {line_pct:.2f}% is below threshold {args.min_line_coverage:.2f}%\n"
        )
        sys.exit(1)
    if args.fail_on_uncovered and covered_lines < total_lines:
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
