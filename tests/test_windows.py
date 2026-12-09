"""Time windows of statistical fields (#23): ``start_step`` / ``step_type`` on fields, the ``startStep`` column of
the tables and ``where`` on both."""

import json
import shutil
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, ZarrReader, _core

TESTS = Path(__file__).resolve().parent
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"
NORWAY = TESTS / "norway.grb"
ERA5 = TESTS / "data" / "zarr" / "stores" / "era5_like_v2.zarr"

needs_zarr = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")


def test_gefs_windows():
    # every statistical field of the GEFS f003 file covers the first 3 hours
    seen = {}
    for field in GribReader(GEFS):
        seen.setdefault(field.step_type, set()).add((field.variable, field.start_step, field.step))
        assert field.get_step_range() == ("0-3" if field.step_type != "instant" else str(field.step))
    assert ("tp", 0, 3) in seen["accum"]
    assert ("tmax", 0, 3) in seen["max"]
    assert ("tmin", 0, 3) in seen["min"]
    assert ("tcc", 0, 3) in seen["avg"]
    assert all(start == step for _, start, step in seen["instant"])


def test_instant_start_step_is_the_step():
    field = next(iter(GribReader(NORWAY)))
    assert field.step_type == "instant"
    assert field.start_step == field.step
    assert field.getStepRange() == str(field.step)


def test_where_step_type_and_start_step():
    accum = [f.variable for f in GribReader(GEFS).where(step_type="accum")]
    assert accum == ["tp"]
    extremes = sorted(f.variable for f in GribReader(GEFS).where(step_type=["max", "min"]))
    assert extremes == ["tmax", "tmin"]
    windowed = list(GribReader(GEFS).where(start_step=0, step_type="avg"))
    assert windowed and all(f.step_type == "avg" for f in windowed)
    assert not list(GribReader(GEFS).where(start_step=slice(1, None), step_type="accum"))


def test_start_step_column():
    table = GribReader(GEFS).where(variable=["tp", "t"]).to_table()
    names = table.column_names
    assert names[names.index("step") + 1] == "startStep"
    by_variable = {
        row["shortName"]: (row["startStep"], row["step"])
        for row in table.select(["shortName", "startStep", "step"]).to_pylist()
    }
    assert by_variable["tp"] == (0, 3)
    assert by_variable["t"] == (3, 3)


@pytest.mark.parametrize("layout", ["long", "normalized"])
def test_start_step_in_parquet(tmp_path, layout):
    out = tmp_path / "out"
    GribReader(GEFS).where(variable="tp").to_parquet(out, layout=layout)
    files = [p for p in out.rglob("*.parquet") if "grid" not in p.relative_to(out).parts]
    table = pq.read_table(files[0])
    assert set(table["startStep"].to_pylist()) == {0}
    assert set(table["step"].to_pylist()) == {3}


@needs_zarr
@pytest.mark.parametrize(
    ("attrs", "step_type"),
    [
        ({"cell_methods": "time: sum"}, "accum"),
        ({"cell_methods": "area: mean time: maximum"}, "max"),
        ({"cell_methods": "time: mean"}, "avg"),
        ({"GRIB_stepType": "min", "cell_methods": "time: mean"}, "min"),
        ({}, None),
    ],
)
def test_zarr_step_type(tmp_path, attrs, step_type):
    store = tmp_path / "windows.zarr"
    shutil.copytree(ERA5, store)
    zattrs = store / "2m_temperature" / ".zattrs"
    zattrs.write_text(json.dumps({**json.loads(zattrs.read_text()), **attrs}))
    (store / ".zmetadata").unlink()
    fields = [f for f in ZarrReader(store) if f.variable == "2m_temperature"]
    assert fields and all(f.step_type == step_type for f in fields)
    # without a stored window start, only an instantaneous (or unknown) field has one: its step
    for f in fields:
        assert f.start_step == (f.step if step_type in (None, "instant") else None)
    selected = list(ZarrReader(store).where(step_type=step_type)) if step_type else []
    assert len(selected) == (len(fields) if step_type else 0)


@needs_zarr
def test_zarr_start_step_attribute(tmp_path):
    store = tmp_path / "windows.zarr"
    shutil.copytree(ERA5, store)
    zattrs = store / "2m_temperature" / ".zattrs"
    zattrs.write_text(json.dumps({**json.loads(zattrs.read_text()), "GRIB_stepType": "accum", "GRIB_startStep": 6}))
    (store / ".zmetadata").unlink()
    table = ZarrReader(store).where(variable="2m_temperature").to_table()
    assert set(table["startStep"].to_pylist()) == {6}
