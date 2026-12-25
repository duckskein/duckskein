#!/usr/bin/env python3
"""Build a self-contained DuckSkein Compute Build Python wheel.

Stages `third_party/duckdb-python` into an out-of-tree build directory (keeping the
submodule completely untouched), binds it to the forked DuckDB Core in
`third_party/duckdb`, statically links `core_functions`, `json`, `parquet`, `icu`, and
`duckskein` into `_duckdb`, and writes the resulting `.whl` to `--output-dir`.
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DUCKDB_DIR = ROOT / "third_party" / "duckdb"
DUCKDB_PYTHON_DIR = ROOT / "third_party" / "duckdb-python"
EXTENSION_CONFIG = ROOT / "extension_config.cmake"


def git_head(repo: Path) -> str:
    return subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()


def read_package_version(python_repo: Path) -> str:
    with (python_repo / "pyproject.toml").open("rb") as f:
        data = tomllib.load(f)
    return str(data["tool"]["duckdb_packaging"]["release_version"])


def detect_duckdb_version(duckdb_repo: Path) -> str:
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"OVERRIDE_GIT_DESCRIBE", "DUCKDB_VERSION", "DUCKDB_COMMIT"}
    }
    return subprocess.check_output(
        [sys.executable, "scripts/ci/version.py"],
        cwd=duckdb_repo,
        env=env,
        text=True,
    ).strip()


def detect_openssl_root() -> str | None:
    if os.environ.get("OPENSSL_ROOT_DIR"):
        return os.environ["OPENSSL_ROOT_DIR"]
    if platform.system() == "Darwin":
        for hint in ("/opt/homebrew/opt/openssl@3", "/usr/local/opt/openssl@3"):
            if Path(hint).is_dir():
                return hint
    return None


def stage_python_tree(stage_src: Path, package_version: str, package_commit: str, duckdb_version: str, duckdb_commit: str) -> None:
    if stage_src.exists():
        shutil.rmtree(stage_src)

    def ignore_entries(directory: str, names: list[str]) -> set[str]:
        rel = Path(directory).resolve().relative_to(DUCKDB_PYTHON_DIR.resolve())
        ignored = {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"}
        if rel == Path("."):
            ignored.update({".git", "external", "build", "dist", "tests", "benchmarks"})
        return {name for name in names if name in ignored}

    shutil.copytree(DUCKDB_PYTHON_DIR, stage_src, ignore=ignore_entries, symlinks=True)

    # Supply sdist metadata so duckdb_packaging.build_info uses our exact Core fork commit
    # instead of probing an uninitialized `external/duckdb` submodule.
    (stage_src / "PKG-INFO").write_text(
        f"Metadata-Version: 2.1\nName: duckdb\nVersion: {package_version}\n",
        encoding="utf-8",
    )
    build_info = {
        "package_version": package_version,
        "package_commit": package_commit,
        "duckdb_version": duckdb_version,
        "duckdb_commit": duckdb_commit,
    }
    (stage_src / "duckdb_packaging" / "build_info.json").write_text(
        json.dumps(build_info, indent=2) + "\n",
        encoding="utf-8",
    )


def default_darwin_deployment_target() -> str:
    env_target = os.environ.get("MACOSX_DEPLOYMENT_TARGET", "").strip()
    if env_target:
        return env_target
    mac_ver = platform.mac_ver()[0]
    major = mac_ver.split(".", 1)[0] if mac_ver else "15"
    return f"{major}.0"


def parse_version_tuple(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.strip().split(".") if part.isdigit())


def version_exceeds(version: str, target: str) -> bool:
    lhs = parse_version_tuple(version)
    rhs = parse_version_tuple(target)
    width = max(len(lhs), len(rhs))
    return lhs + (0,) * (width - len(lhs)) > rhs + (0,) * (width - len(rhs))


def verify_darwin_wheel_portability(wheel_path: Path, max_deployment_target: str | None = None) -> None:
    """Fail if any native binary in the macOS wheel links against non-system dylibs or exceeds deployment target."""
    forbidden_prefixes = ("/opt/homebrew/", "/usr/local/opt/", "/usr/local/Cellar/", "/opt/local/")
    with tempfile.TemporaryDirectory(prefix="duckskein_wheel_verify_") as tmp:
        with zipfile.ZipFile(wheel_path) as zf:
            zf.extractall(tmp)
        for binary in Path(tmp).rglob("*"):
            if not binary.is_file():
                continue
            if binary.suffix not in {".so", ".dylib", ".duckdb_extension"}:
                continue
            out = subprocess.check_output(["otool", "-L", str(binary)], text=True)
            leaked = []
            for line in out.splitlines()[1:]:
                dep = line.strip().split(" ", 1)[0]
                if dep.startswith(forbidden_prefixes):
                    leaked.append(dep)
            if leaked:
                raise RuntimeError(
                    f"non-portable dynamic dependencies in {binary.name}: {', '.join(leaked)}"
                )
            if max_deployment_target is not None:
                load_cmds = subprocess.check_output(["otool", "-l", str(binary)], text=True)
                in_build_version = False
                for line in load_cmds.splitlines():
                    stripped = line.strip()
                    if stripped.startswith("cmd "):
                        in_build_version = stripped == "cmd LC_BUILD_VERSION"
                    elif in_build_version and stripped.startswith("minos "):
                        minos = stripped.split()[1]
                        if version_exceeds(minos, max_deployment_target):
                            raise RuntimeError(
                                f"{binary.name} requires macOS {minos}, exceeding target {max_deployment_target}"
                            )
                        break


def build_wheel(args: argparse.Namespace) -> Path:
    duckdb_commit = git_head(DUCKDB_DIR)
    package_commit = git_head(DUCKDB_PYTHON_DIR)
    package_version = args.version or read_package_version(DUCKDB_PYTHON_DIR)
    duckdb_version = args.duckdb_version or detect_duckdb_version(DUCKDB_DIR)

    output_dir = Path(args.output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    cleanup_dir = None
    if args.build_dir:
        work_dir = Path(args.build_dir).resolve()
        work_dir.mkdir(parents=True, exist_ok=True)
    else:
        cleanup_dir = tempfile.TemporaryDirectory(prefix="duckskein_wheel_")
        work_dir = Path(cleanup_dir.name)

    try:
        stage_src = work_dir / "src"
        cmake_build_dir = work_dir / "cmake-build"
        stage_python_tree(stage_src, package_version, package_commit, duckdb_version, duckdb_commit)

        cmake_defines = {
            "DUCKDB_SOURCE_PATH": str(DUCKDB_DIR.resolve()),
            "DUCKDB_EXTENSION_CONFIGS": str(EXTENSION_CONFIG.resolve()),
            "BUILD_EXTENSIONS": "core_functions;json;parquet;icu",
            "LINK_EXTENSIONS": "core_functions;json;parquet;icu;duckskein",
            "BUILD_SHELL": "OFF",
            "BUILD_UNITTESTS": "OFF",
            "BUILD_BENCHMARKS": "OFF",
        }
        openssl_root = detect_openssl_root()
        if openssl_root:
            cmake_defines["OPENSSL_ROOT_DIR"] = openssl_root
        deployment_target = None
        if platform.system() == "Darwin":
            # Statically link OpenSSL into _duckdb so macOS wheels do not depend on Homebrew dylib paths,
            # and pin the macOS deployment target so wheels are never locked to the build host's point release.
            deployment_target = args.deployment_target or default_darwin_deployment_target()
            cmake_defines["OPENSSL_USE_STATIC_LIBS"] = "ON"
            cmake_defines["CMAKE_OSX_DEPLOYMENT_TARGET"] = deployment_target

        cmd = [
            args.python,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--wheel-dir",
            str(output_dir),
            f"--config-settings=build-dir={cmake_build_dir}",
            f"--config-settings=cmake.build-type={args.build_type}",
        ]
        if args.no_build_isolation:
            cmd.append("--no-build-isolation")
        if args.verbose:
            cmd.append("-v")
        for key, value in cmake_defines.items():
            cmd.append(f"--config-settings=cmake.define.{key}={value}")
        cmd.append(str(stage_src))

        env = dict(os.environ)
        if deployment_target:
            env["MACOSX_DEPLOYMENT_TARGET"] = deployment_target
        # Clear override vars so build_info.py accepts build_info.json verbatim.
        env.pop("OVERRIDE_GIT_DESCRIBE", None)
        env.pop("OVERRIDE_DUCKDB_GIT_DESCRIBE", None)

        print(
            f"[duckskein] Building Compute Build wheel: duckdb {package_version} "
            f"(Core {duckdb_version} @ {duckdb_commit[:10]})",
            flush=True,
        )
        subprocess.run(cmd, env=env, check=True)

        wheels = sorted(output_dir.glob(f"duckdb-{package_version}-*.whl"), key=lambda p: p.stat().st_mtime)
        if not wheels:
            wheels = sorted(output_dir.glob("duckdb-*.whl"), key=lambda p: p.stat().st_mtime)
        if not wheels:
            raise RuntimeError(f"no wheel found in {output_dir} after build")
        wheel_path = wheels[-1]
        if platform.system() == "Darwin":
            verify_darwin_wheel_portability(wheel_path, deployment_target)
        print(f"[duckskein] Built wheel: {wheel_path}", flush=True)
        return wheel_path
    finally:
        if cleanup_dir is not None:
            cleanup_dir.cleanup()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", default=sys.executable, help="Python interpreter used to invoke pip wheel")
    parser.add_argument("--output-dir", default=str(ROOT / "dist"), help="Directory where the .whl is written")
    parser.add_argument("--build-dir", default=None, help="Optional persistent staging/CMake build directory")
    parser.add_argument("--build-type", default="Release", help="CMake build type (default: Release)")
    parser.add_argument("--version", default=None, help="Override PEP 440 package version (default: pyproject.toml)")
    parser.add_argument("--duckdb-version", default=None, help="Override DuckDB Core version string")
    parser.add_argument(
        "--deployment-target",
        default=None,
        help="macOS deployment target (default: MACOSX_DEPLOYMENT_TARGET or host major.0)",
    )
    parser.add_argument(
        "--no-build-isolation",
        action="store_true",
        help="Pass --no-build-isolation to pip wheel when build deps are already installed",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose pip/CMake output")
    return parser.parse_args(argv)


def main() -> int:
    build_wheel(parse_args())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
