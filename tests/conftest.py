import os
from pathlib import Path
import pytest
import sys

REPO_ROOT = Path(os.path.realpath(__file__)).parent.parent


def _is_built_package_dir(path: Path) -> bool:
    if not path.is_dir():
        return False
    has_extension = any(path.glob("gribtoarrow*.so")) or any(path.glob("gribtoarrow*.pyd"))
    return has_extension or (path / "gribtoarrow").is_dir()


def _add_built_package_to_path(repo_root: Path) -> None:
    candidates = sorted((repo_root / "build").glob("lib.*")) + [repo_root / "build"]
    for candidate in candidates:
        if _is_built_package_dir(candidate):
            sys.path.append(str(candidate))
            return


@pytest.fixture()
def resource():
    test_files_location = Path(os.path.realpath(__file__)).parent
    if os.environ.get('ARROW_CMAKE', 'N') == 'Y':
        _add_built_package_to_path(REPO_ROOT)
    yield test_files_location
