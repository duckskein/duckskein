"""Unit tests for scripts/build_python_wheel.py version pinning, PEP 440 naming, staging, and wheel validation."""

from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "build_python_wheel.py"


def load_wheel_module():
    spec = importlib.util.spec_from_file_location("build_python_wheel", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


BPW = load_wheel_module()


def make_fake_wheel(
    directory: Path,
    filename: str,
    meta_name: str,
    meta_version: str,
    wheel_tag: str | None = None,
    include_metadata: bool = True,
) -> Path:
    wheel_path = directory / filename
    dist_info = f"{meta_name}-{meta_version}.dist-info"
    with zipfile.ZipFile(wheel_path, "w") as zf:
        if include_metadata:
            zf.writestr(f"{dist_info}/METADATA", f"Metadata-Version: 2.1\nName: {meta_name}\nVersion: {meta_version}\n")
        tag_line = f"Tag: {wheel_tag}\n" if wheel_tag else ""
        zf.writestr(f"{dist_info}/WHEEL", f"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: false\n{tag_line}")
    return wheel_path


class BuildPythonWheelTests(unittest.TestCase):
    def test_read_upstream_duckdb_version(self) -> None:
        self.assertEqual(BPW.read_upstream_duckdb_version(ROOT / "patches" / "core" / "UPSTREAM_BASE"), "v2.0.1")

        with tempfile.TemporaryDirectory() as tmp:
            bad_empty = Path(tmp) / "empty"
            bad_empty.write_text("", encoding="utf-8")
            with self.assertRaises(ValueError):
                BPW.read_upstream_duckdb_version(bad_empty)

            bad_fmt = Path(tmp) / "bad"
            bad_fmt.write_text("deadbeef not-a-version\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                BPW.read_upstream_duckdb_version(bad_fmt)

    def test_format_duckskein_package_version(self) -> None:
        self.assertEqual(BPW.format_duckskein_package_version("2.0.1"), "2.0.1+duckskein")
        self.assertEqual(BPW.format_duckskein_package_version("2.0.1", "v0.1.0"), "2.0.1+duckskein.0.1.0")
        self.assertEqual(BPW.format_duckskein_package_version("2.0.1", "v0.0.0-dev"), "2.0.1+duckskein.0.0.0.dev")
        self.assertEqual(BPW.format_duckskein_package_version("2.0.1", "V1.2.3-RC1"), "2.0.1+duckskein.1.2.3.rc1")

        with self.assertRaises(ValueError):
            BPW.format_duckskein_package_version("2.0.1+already")
        with self.assertRaises(ValueError):
            BPW.format_duckskein_package_version("not_a_version")
        with self.assertRaises(ValueError):
            BPW.format_duckskein_package_version("2.0.1", "---")

    def test_validate_pep440_version(self) -> None:
        self.assertEqual(BPW.validate_pep440_version("2.0.1"), "2.0.1")
        self.assertEqual(BPW.validate_pep440_version("2.0.1+duckskein.0.1.0"), "2.0.1+duckskein.0.1.0")
        for invalid in ("", "v2.0.1", "2.0.1+", "2.0.1+bad-local", "2.0.1+UPPER"):
            with self.assertRaises(ValueError, msg=invalid):
                BPW.validate_pep440_version(invalid)

    def test_expected_wheel_tags_for_python(self) -> None:
        self.assertEqual(BPW.expected_wheel_tags_for_python("cpython", 3, 11, False), ("cp311", "cp311"))
        self.assertEqual(BPW.expected_wheel_tags_for_python("cpython", 3, 12, False), ("cp312", "abi3"))
        self.assertEqual(BPW.expected_wheel_tags_for_python("cpython", 3, 13, False), ("cp312", "abi3"))
        self.assertEqual(BPW.expected_wheel_tags_for_python("cpython", 3, 13, True), ("cp313", "cp313t"))
        self.assertIsNone(BPW.expected_wheel_tags_for_python("pypy", 3, 11, False))

    def test_stage_python_tree_writes_sdist_metadata_and_build_info(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_src = Path(tmp) / "fake_py"
            (fake_src / "duckdb_packaging").mkdir(parents=True)
            (fake_src / "tests").mkdir()
            (fake_src / "tests" / "ignored.py").write_text("x = 1\n", encoding="utf-8")
            (fake_src / "pyproject.toml").write_text("[project]\nname = 'duckdb'\n", encoding="utf-8")

            stage = Path(tmp) / "staged"
            BPW.stage_python_tree(
                stage,
                package_version="2.0.1+duckskein.0.1.0",
                package_commit="1111111111",
                duckdb_version="v2.0.1",
                duckdb_commit="2222222222",
                python_source_dir=fake_src,
            )

            self.assertFalse((stage / "tests").exists())
            pkg_info = (stage / "PKG-INFO").read_text(encoding="utf-8")
            self.assertIn("Name: duckdb\n", pkg_info)
            self.assertIn("Version: 2.0.1+duckskein.0.1.0\n", pkg_info)
            build_info = json.loads((stage / "duckdb_packaging" / "build_info.json").read_text(encoding="utf-8"))
            self.assertEqual(
                build_info,
                {
                    "package_version": "2.0.1+duckskein.0.1.0",
                    "package_commit": "1111111111",
                    "duckdb_version": "v2.0.1",
                    "duckdb_commit": "2222222222",
                },
            )

    def test_verify_wheel_archive_and_find_built_wheel(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            valid = make_fake_wheel(
                out_dir,
                "duckdb-2.0.1+duckskein.0.1.0-cp312-abi3-manylinux_2_28_x86_64.whl",
                meta_name="duckdb",
                meta_version="2.0.1+duckskein.0.1.0",
                wheel_tag="cp312-abi3-manylinux_2_28_x86_64",
            )
            found = BPW.find_built_wheel(out_dir, "2.0.1+duckskein.0.1.0")
            self.assertEqual(found, valid)

            info = BPW.verify_wheel_archive(
                valid,
                expected_version="2.0.1+duckskein.0.1.0",
                expected_py_tag="cp312",
                expected_abi_tag="abi3",
                require_duckskein_local=True,
            )
            self.assertEqual(info["version"], "2.0.1+duckskein.0.1.0")
            self.assertEqual(info["abi_tag"], "abi3")

            # Wrong ABI tag must fail.
            with self.assertRaisesRegex(RuntimeError, "ABI tag"):
                BPW.verify_wheel_archive(valid, expected_abi_tag="cp312")

            # Missing +duckskein local version must fail when required.
            plain = make_fake_wheel(
                out_dir,
                "duckdb-2.0.1-cp312-abi3-macosx_15_0_arm64.whl",
                meta_name="duckdb",
                meta_version="2.0.1",
                wheel_tag="cp312-abi3-macosx_15_0_arm64",
            )
            with self.assertRaisesRegex(RuntimeError, r"\+duckskein"):
                BPW.verify_wheel_archive(plain, require_duckskein_local=True)

            # Version mismatch must fail.
            with self.assertRaisesRegex(RuntimeError, "does not match expected"):
                BPW.verify_wheel_archive(plain, expected_version="2.0.1+duckskein")

            # Missing METADATA must fail.
            broken = make_fake_wheel(
                out_dir,
                "duckdb-2.0.1+duckskein-cp312-abi3-linux_x86_64.whl",
                meta_name="duckdb",
                meta_version="2.0.1+duckskein",
                include_metadata=False,
            )
            with self.assertRaisesRegex(RuntimeError, "dist-info"):
                BPW.verify_wheel_archive(broken)

    def test_version_exceeds_and_parse_args(self) -> None:
        self.assertTrue(BPW.version_exceeds("15.2", "15.0"))
        self.assertFalse(BPW.version_exceeds("15.0", "15.0"))
        self.assertFalse(BPW.version_exceeds("14.5", "15.0"))

        args = BPW.parse_args(["--release-tag", "v0.2.0", "--deployment-target", "15.0"])
        self.assertEqual(args.release_tag, "v0.2.0")
        self.assertEqual(args.deployment_target, "15.0")


if __name__ == "__main__":
    unittest.main()
