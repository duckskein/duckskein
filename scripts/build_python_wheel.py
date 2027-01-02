#!/usr/bin/env python3
"""Build a self-contained DuckSkein Compute Build Python wheel.

Stages `third_party/duckdb-python` into an out-of-tree build directory (keeping the
submodule completely untouched), binds it to the ABI-compatible DuckDB Core fork in
`third_party/duckdb` pinned to the upstream base version from `patches/core/UPSTREAM_BASE`,
statically links `core_functions`, `json`, `parquet`, `icu`, and `duckskein` into `_duckdb`,
tags the wheel with a PEP 440 `+duckskein` local version to prevent PyPI `duckdb` collisions,
verifies the resulting wheel metadata/ABI/portability, and writes the `.whl` to `--output-dir`.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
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
UPSTREAM_BASE_FILE = ROOT / "patches" / "core" / "UPSTREAM_BASE"

_UPSTREAM_TAG_RE = re.compile(r"^v\d+\.\d+\.\d+(?:-[A-Za-z0-9.]+)?$")
_PEP440_PUBLIC_RE = re.compile(
    r"^(?:\d+!)?\d+(?:\.\d+)*(?:(?:a|b|rc)\d+)?(?:\.post\d+)?(?:\.dev\d+)?$"
)
_PEP440_LOCAL_RE = re.compile(r"^[a-z0-9]+(?:\.[a-z0-9]+)*$")


def git_head(repo: Path) -> str:
    return subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()


def read_package_version(python_repo: Path) -> str:
    with (python_repo / "pyproject.toml").open("rb") as f:
        data = tomllib.load(f)
    return str(data["tool"]["duckdb_packaging"]["release_version"])


def read_upstream_duckdb_version(upstream_base_file: Path = UPSTREAM_BASE_FILE) -> str:
    """Read the pinned upstream DuckDB release tag (e.g. 'v2.0.1') from patches/core/UPSTREAM_BASE."""
    content = upstream_base_file.read_text(encoding="utf-8").strip()
    if not content:
        raise ValueError(f"empty upstream base file: {upstream_base_file}")
    parts = content.splitlines()[0].split()
    if len(parts) < 2 or not _UPSTREAM_TAG_RE.match(parts[1]):
        raise ValueError(f"malformed upstream base entry in {upstream_base_file}: {content!r}")
    return parts[1]


def validate_pep440_version(version: str) -> str:
    """Validate that `version` is a canonical PEP 440 public or public+local version string."""
    if not version or "+" in version:
        parts = version.split("+", 1)
        if len(parts) != 2 or not _PEP440_PUBLIC_RE.match(parts[0]) or not _PEP440_LOCAL_RE.match(parts[1]):
            raise ValueError(f"invalid PEP 440 version: {version!r}")
        return version
    if not _PEP440_PUBLIC_RE.match(version):
        raise ValueError(f"invalid PEP 440 version: {version!r}")
    return version


def format_duckskein_package_version(base_version: str, release_tag: str | None = None) -> str:
    """Append a PEP 440 `+duckskein[.<tag>]` local version so Compute Build wheels never collide with PyPI `duckdb`."""
    public = base_version.strip()
    if "+" in public or not _PEP440_PUBLIC_RE.match(public):
        raise ValueError(f"base_version must be a public PEP 440 version without local suffix, got {base_version!r}")
    if not release_tag or not release_tag.strip():
        return f"{public}+duckskein"
    cleaned = release_tag.strip()
    if cleaned.startswith(("v", "V")) and len(cleaned) > 1 and cleaned[1].isdigit():
        cleaned = cleaned[1:]
    segments = [seg.lower() for seg in re.findall(r"[A-Za-z0-9]+", cleaned)]
    if not segments:
        raise ValueError(f"release_tag contains no alphanumeric segments: {release_tag!r}")
    return validate_pep440_version(f"{public}+duckskein.{'.'.join(segments)}")


def detect_openssl_root() -> str | None:
    if os.environ.get("OPENSSL_ROOT_DIR"):
        return os.environ["OPENSSL_ROOT_DIR"]
    if platform.system() == "Darwin":
        for hint in ("/opt/homebrew/opt/openssl@3", "/usr/local/opt/openssl@3"):
            if Path(hint).is_dir():
                return hint
    return None


def stage_python_tree(
    stage_src: Path,
    package_version: str,
    package_commit: str,
    duckdb_version: str,
    duckdb_commit: str,
    python_source_dir: Path = DUCKDB_PYTHON_DIR,
) -> None:
    if stage_src.exists():
        shutil.rmtree(stage_src)

    resolved_src = python_source_dir.resolve()

    def ignore_entries(directory: str, names: list[str]) -> set[str]:
        rel = Path(directory).resolve().relative_to(resolved_src)
        ignored = {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"}
        if rel == Path("."):
            ignored.update({".git", "external", "build", "dist", "tests", "benchmarks"})
        return {name for name in names if name in ignored}

    shutil.copytree(resolved_src, stage_src, ignore=ignore_entries, symlinks=True)

    # Supply sdist metadata so duckdb_packaging.build_info uses our exact Core fork commit
    # and pinned upstream DuckDB version instead of probing an uninitialized `external/duckdb` submodule.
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


def probe_python_runtime(python_exe: str) -> tuple[str, int, int, bool]:
    """Return (implementation_name, major, minor, gil_disabled) for the target Python interpreter."""
    code = (
        "import json, sys, sysconfig; "
        "print(json.dumps([sys.implementation.name, sys.version_info[0], sys.version_info[1], "
        "bool(sysconfig.get_config_var('Py_GIL_DISABLED'))]))"
    )
    out = subprocess.check_output([python_exe, "-c", code], text=True).strip()
    impl, major, minor, gil_disabled = json.loads(out)
    return str(impl), int(major), int(minor), bool(gil_disabled)


def expected_wheel_tags_for_python(impl: str, major: int, minor: int, gil_disabled: bool = False) -> tuple[str, str] | None:
    """Return expected (python_tag, abi_tag) produced by duckdb-python's scikit-build-core configuration."""
    if impl != "cpython":
        return None
    if gil_disabled:
        return f"cp{major}{minor}", f"cp{major}{minor}t"
    if (major, minor) >= (3, 12):
        # duckdb-python sets wheel.py-api = "cp312" so CPython >= 3.12 emits a single cp312-abi3 stable-ABI wheel.
        return "cp312", "abi3"
    return f"cp{major}{minor}", f"cp{major}{minor}"


def parse_wheel_filename(wheel_path: Path) -> tuple[str, str, str, str, str]:
    """Parse PEP 427 wheel filename into (distribution, version, py_tag, abi_tag, platform_tag)."""
    if wheel_path.suffix != ".whl":
        raise ValueError(f"not a .whl file: {wheel_path.name}")
    parts = wheel_path.stem.split("-")
    if len(parts) not in (5, 6):
        raise ValueError(f"unexpected PEP 427 wheel filename format: {wheel_path.name}")
    if len(parts) == 6:
        return parts[0], parts[1], parts[3], parts[4], parts[5]
    return parts[0], parts[1], parts[2], parts[3], parts[4]


def verify_wheel_archive(
    wheel_path: Path,
    expected_version: str | None = None,
    expected_py_tag: str | None = None,
    expected_abi_tag: str | None = None,
    require_duckskein_local: bool = False,
) -> dict[str, str]:
    """Verify wheel filename tags, METADATA Name/Version, and WHEEL Tag consistency."""
    dist, file_version, py_tag, abi_tag, plat_tag = parse_wheel_filename(wheel_path)
    if dist != "duckdb":
        raise RuntimeError(f"unexpected distribution name {dist!r} in {wheel_path.name}")

    metadata_fields: dict[str, str] = {}
    wheel_tags: list[str] = []
    with zipfile.ZipFile(wheel_path) as zf:
        names = zf.namelist()
        meta_candidates = [n for n in names if n.endswith(".dist-info/METADATA")]
        wheel_candidates = [n for n in names if n.endswith(".dist-info/WHEEL")]
        if len(meta_candidates) != 1 or len(wheel_candidates) != 1:
            raise RuntimeError(f"malformed dist-info layout in {wheel_path.name}")

        for line in zf.read(meta_candidates[0]).decode("utf-8").splitlines():
            if not line:
                break
            if ": " in line:
                key, value = line.split(": ", 1)
                metadata_fields.setdefault(key, value.strip())

        for line in zf.read(wheel_candidates[0]).decode("utf-8").splitlines():
            if line.startswith("Tag: "):
                wheel_tags.append(line.split(": ", 1)[1].strip())

    meta_name = metadata_fields.get("Name", "")
    meta_version = metadata_fields.get("Version", "")
    if meta_name != "duckdb":
        raise RuntimeError(f"unexpected METADATA Name {meta_name!r} in {wheel_path.name}")
    if not meta_version:
        raise RuntimeError(f"missing METADATA Version in {wheel_path.name}")
    if expected_version is not None and meta_version != expected_version:
        raise RuntimeError(
            f"wheel METADATA Version {meta_version!r} does not match expected {expected_version!r} ({wheel_path.name})"
        )
    if require_duckskein_local and "+duckskein" not in meta_version:
        raise RuntimeError(f"wheel version {meta_version!r} is missing '+duckskein' local version identifier")

    if expected_py_tag is not None and py_tag != expected_py_tag:
        raise RuntimeError(f"wheel python tag {py_tag!r} does not match expected {expected_py_tag!r} ({wheel_path.name})")
    if expected_abi_tag is not None and abi_tag != expected_abi_tag:
        raise RuntimeError(f"wheel ABI tag {abi_tag!r} does not match expected {expected_abi_tag!r} ({wheel_path.name})")

    expected_tag_entry = f"{py_tag}-{abi_tag}-{plat_tag}"
    if wheel_tags and expected_tag_entry not in wheel_tags:
        raise RuntimeError(f"WHEEL tags {wheel_tags!r} do not include filename tag {expected_tag_entry!r}")

    return {
        "name": meta_name,
        "version": meta_version,
        "file_version": file_version,
        "py_tag": py_tag,
        "abi_tag": abi_tag,
        "plat_tag": plat_tag,
    }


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


def find_built_wheel(output_dir: Path, package_version: str) -> Path:
    """Locate the wheel matching `package_version` (supporting PEP 427 `+` or `_` escaping)."""
    escaped = re.sub(r"[^\w\d.]+", "_", package_version)
    candidates: list[Path] = []
    for pattern in (f"duckdb-{package_version}-*.whl", f"duckdb-{escaped}-*.whl", "duckdb-*.whl"):
        matches = sorted(output_dir.glob(pattern), key=lambda p: p.stat().st_mtime)
        if matches:
            candidates = matches
            break
    if not candidates:
        raise RuntimeError(f"no wheel found in {output_dir} after build")
    return candidates[-1]


def build_wheel(args: argparse.Namespace) -> Path:
    duckdb_commit = git_head(DUCKDB_DIR)
    package_commit = git_head(DUCKDB_PYTHON_DIR)
    if args.version:
        package_version = validate_pep440_version(args.version)
    else:
        package_version = format_duckskein_package_version(
            read_package_version(DUCKDB_PYTHON_DIR),
            release_tag=args.release_tag,
        )
    duckdb_version = args.duckdb_version or read_upstream_duckdb_version(UPSTREAM_BASE_FILE)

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
            "DUCKDB_EXPLICIT_VERSION": duckdb_version,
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
        # Clear override vars so build_info.py and DuckDB CMake accept our staged build_info.json verbatim.
        for key in ("OVERRIDE_GIT_DESCRIBE", "OVERRIDE_DUCKDB_GIT_DESCRIBE", "DUCKDB_VERSION", "DUCKDB_COMMIT"):
            env.pop(key, None)

        print(
            f"[duckskein] Building Compute Build wheel: duckdb {package_version} "
            f"(Core {duckdb_version} @ {duckdb_commit[:10]})",
            flush=True,
        )
        subprocess.run(cmd, env=env, check=True)

        wheel_path = find_built_wheel(output_dir, package_version)
        expected_tags = expected_wheel_tags_for_python(*probe_python_runtime(args.python))
        verify_wheel_archive(
            wheel_path,
            expected_version=package_version,
            expected_py_tag=expected_tags[0] if expected_tags else None,
            expected_abi_tag=expected_tags[1] if expected_tags else None,
            require_duckskein_local=(args.version is None),
        )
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
    parser.add_argument(
        "--release-tag",
        default=None,
        help="Optional DuckSkein release tag (e.g. v0.1.0) appended to the +duckskein PEP 440 local version",
    )
    parser.add_argument(
        "--version",
        default=None,
        help="Explicit PEP 440 package version override (default: <release_version>+duckskein[.<release-tag>])",
    )
    parser.add_argument(
        "--duckdb-version",
        default=None,
        help="Override DuckDB Core version string (default: pinned tag from patches/core/UPSTREAM_BASE)",
    )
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
