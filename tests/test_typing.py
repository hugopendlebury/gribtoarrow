"""Type information: the committed _core.pyi matches the module, and the public API type checks."""

import ast
import subprocess
import sys
from pathlib import Path

import pytest

import gribtoarrow
from gribtoarrow import _core

ROOT = Path(__file__).resolve().parent.parent
STUB = Path(gribtoarrow.__file__).with_name("_core.pyi")


def _public_members(source: str) -> dict[str, set[str] | None]:
    """name -> set of member names for classes, None for functions / other names."""
    out: dict[str, set[str] | None] = {}
    for node in ast.parse(source).body:
        if isinstance(node, ast.ClassDef):
            out[node.name] = {
                n.name for n in node.body if isinstance(n, ast.FunctionDef)
            }
        elif isinstance(node, ast.FunctionDef):
            out[node.name] = None
    return out


def test_py_typed_marker_exists():
    assert Path(gribtoarrow.__file__).with_name("py.typed").exists()


def test_stub_matches_compiled_module(tmp_path):
    nanobind = pytest.importorskip("nanobind.stubgen")  # noqa: F841
    generated = tmp_path / "_core.pyi"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "nanobind.stubgen",
            "-m",
            "gribtoarrow._core",
            "-o",
            str(generated),
        ],
        check=True,
        capture_output=True,
    )
    committed = _public_members(STUB.read_text())
    fresh = _public_members(generated.read_text())
    # the committed stub is hand refined (precise types) and also lists the private test hooks, but must
    # declare every class, method and function nanobind sees, and nothing that does not exist
    for name, members in fresh.items():
        assert name in committed, f"{name} missing from _core.pyi, regenerate it"
        assert committed[name] == members, (
            f"{name} members differ from the compiled module"
        )
    for name in committed:
        assert name in fresh or hasattr(_core, name), (
            f"{name} in _core.pyi does not exist"
        )


def test_every_core_attribute_is_in_stub():
    committed = _public_members(STUB.read_text())
    for name in dir(_core):
        if name.startswith("__"):
            continue
        assert name in committed, name


def test_package_and_example_type_check():
    pytest.importorskip("mypy")
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--config-file",
            str(ROOT / "pyproject.toml"),
            str(ROOT / "tests" / "typing_example.py"),
        ],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    assert result.returncode == 0, result.stdout + result.stderr
