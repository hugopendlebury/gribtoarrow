from pathlib import Path

import pytest


@pytest.fixture()
def resource():
    yield Path(__file__).resolve().parent
