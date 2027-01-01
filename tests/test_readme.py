"""The examples of README.md, run as they are written: forecast.grib2 is a copy of a test file (2 m temperature)."""

import importlib.util
import re
import shlex
import shutil
from pathlib import Path

import pytest

from gribtoarrow.cli import main

TESTS = Path(__file__).resolve().parent
README = (TESTS.parent / "README.md").read_text(encoding="utf-8")


def blocks(language):
    return re.findall(rf"^```{language}\n(.*?)^```", README, re.MULTILINE | re.DOTALL)


PYTHON = blocks("python")
LOCAL = [code for code in PYTHON if "https://" not in code]
COMMANDS = [
    line.removeprefix("$ ")
    for block in blocks("console")
    for line in block.splitlines()
]


@pytest.fixture
def folder(tmp_path, monkeypatch):
    shutil.copy(TESTS / "ecmwfaifs0h.grib", tmp_path / "forecast.grib2")
    (tmp_path / "stations.csv").write_text("name,lat,lon\nLondon,51.51,-0.13\n")
    monkeypatch.chdir(tmp_path)
    return tmp_path


def run(code):
    for module in ("polars", "duckdb"):
        if f"import {module}" in code and not importlib.util.find_spec(module):
            pytest.skip(f"{module} is not installed")
    names = {}
    exec(compile(code, "README.md", "exec"), names)
    return names


def test_the_readme_has_examples():
    assert len(LOCAL) >= 4
    assert len(PYTHON) == len(LOCAL) + 1  # from_url
    assert len(COMMANDS) >= 2


@pytest.mark.parametrize("code", LOCAL)
def test_python_example(code, folder):
    names = run(code)
    if "values" in names:
        assert names["values"]["name"].to_list() == ["London", "Houston"]
        assert names["values"]["value"].null_count() == 0
    if "to_parquet" in code:
        assert (folder / "forecast.parquet").is_file()


def test_remote_example_compiles():
    (code,) = set(PYTHON) - set(LOCAL)
    compile(code, "README.md", "exec")


@pytest.mark.parametrize("command", COMMANDS)
def test_command(command, folder, capsys):
    program, *arguments = shlex.split(command)
    assert program == "gribtoarrow"
    assert main(arguments) in (None, 0)
    written = folder / "values.csv"
    output = written.read_text() if "-o" in arguments else capsys.readouterr().out
    assert "2t" in output
