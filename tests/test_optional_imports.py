"""The wheel builds run the tests with only pytest and polars installed (``test-requires`` in pyproject.toml), so a
test file must not import an optional package (numpy, tzfpy, xarray, rasterio ...) at module level: one such import
stops pytest from collecting the file, and the whole run fails. Import optional packages inside the test with
``pytest.importorskip``, or at module level inside ``try`` / ``except ImportError``."""

import ast
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent

#: what the wheel builds install for the tests, plus the package itself
ALLOWED = frozenset({"pytest", "_pytest", "pyarrow", "polars", "gribtoarrow"})
#: the test files' own helper modules (``from test_location_options import ...``, ``rangeserver``, ``conftest``)
LOCAL = frozenset(path.stem for path in HERE.glob("*.py"))
TEST_FILES = sorted([*HERE.glob("test_*.py"), HERE / "conftest.py"])


def _top_level_imports(path: Path) -> list[tuple[int, str]]:
    """``(line, top-level package)`` of the imports at module level, not those guarded by ``try``."""
    found = []
    for node in ast.parse(path.read_text(encoding="utf-8"), str(path)).body:
        if isinstance(node, ast.Import):
            found += [(node.lineno, alias.name.split(".")[0]) for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            found.append((node.lineno, node.module.split(".")[0]))
    return found


@pytest.mark.parametrize("path", TEST_FILES, ids=lambda p: p.name)
def test_no_optional_package_is_imported_at_module_level(path):
    bad = [
        f"{path.name}:{line}: import {name}"
        for line, name in _top_level_imports(path)
        if name not in ALLOWED and name not in LOCAL and name not in sys.stdlib_module_names
    ]
    assert not bad, (
        "optional packages imported at module level (the wheel builds don't install them): use "
        "pytest.importorskip inside the test instead:\n" + "\n".join(bad)
    )


def test_the_check_finds_an_optional_import(tmp_path):
    path = tmp_path / "test_example.py"
    path.write_text("import math\nimport numpy as np\ntry:\n    import xarray\nexcept ImportError:\n    xarray = None\n")
    assert [name for _, name in _top_level_imports(path)] == ["math", "numpy"]
