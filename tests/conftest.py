import os
from pathlib import Path

import pytest


@pytest.fixture()
def resource():
    yield Path(__file__).resolve().parent


def pytest_collection_modifyitems(config, items):
    """Tests marked ``network`` use the internet: skipped unless selected with ``-m network`` or GRIBTOARROW_NETWORK=1."""
    if "network" in (config.getoption("-m") or "") or os.environ.get("GRIBTOARROW_NETWORK") == "1":
        return
    skip = pytest.mark.skip(reason="needs network: run with -m network or GRIBTOARROW_NETWORK=1")
    for item in items:
        if "network" in item.keywords:
            item.add_marker(skip)
