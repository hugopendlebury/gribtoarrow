"""A quick check of conservative H3 remapping (#44); the thorough tests are in test_h3_conservative.py.

No numpy: the wheel builds run this file (it checks the compiled remapping of each wheel) without it."""

import math
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow
from gribtoarrow import h3

HERE = Path(__file__).parent
GLOBAL = str(HERE / "ecmwfaifs0h.grib")
REGIONAL = str(HERE / "norway.grb")
EARTH_AREA_KM2 = 4 * math.pi * 6371.0088**2


def _total(products):
    """The sum of ``products`` without its nulls and NaNs."""
    return pc.sum(pc.filter(products, pc.invert(pc.is_nan(products)))).as_py()


def _first(path):
    return next(iter(gribtoarrow.GribReader(path)))


def test_global_weights_sum_to_the_sphere():
    message = _first(GLOBAL)
    weights = h3.conservative_weights(message, 1)
    assert weights.column_names == ["h3", "point_index", "overlap_km2"]
    assert weights.schema.field("h3").type == pa.uint64()
    assert sum(weights["overlap_km2"].to_pylist()) == pytest.approx(EARTH_AREA_KM2, rel=1e-6)
    # every hexagon of the resolution is covered once, and by its whole area
    total = h3.cell_area_km2(weights["h3"].unique())
    assert sum(total.to_pylist()) == pytest.approx(EARTH_AREA_KM2, rel=1e-9)


def test_constant_field_stays_constant():
    message = _first(GLOBAL)
    weights = h3._weights_of(message, 2)
    n = weights.num_points
    out = pa.table(weights.apply(pa.array([3.25] * n, pa.float64())))
    assert out.column_names == ["h3", "latitude", "longitude", "value", "coverage"]
    assert out["value"].to_pylist() == pytest.approx([3.25] * out.num_rows, rel=1e-12)
    assert min(out["coverage"].to_pylist()) == pytest.approx(1.0, abs=1e-5)
    assert max(out["coverage"].to_pylist()) == pytest.approx(1.0, abs=1e-5)


@pytest.mark.parametrize(("path", "resolution"), [(GLOBAL, 2), (REGIONAL, 3)])
def test_conservation(path, resolution):
    message = _first(path)
    out = h3.remap_conservative(message, resolution)
    values = message.get_data(names="legacy", longitudes="file")["Values"].combine_chunks()
    w = h3.conservative_weights(message, resolution)
    # the area-weighted total of the grid: each overlap times the value of its grid point, missing points left out
    expected = _total(pc.multiply(pc.take(values, w["point_index"]), w["overlap_km2"]))
    hexagon_area = h3.cell_area_km2(out["h3"])
    got = _total(pc.multiply(pc.multiply(out["value"].fill_null(0), out["coverage"]), hexagon_area))
    assert got == pytest.approx(expected, rel=1e-9)
    if path == REGIONAL:
        assert min(out["coverage"].to_pylist()) < 1.0  # the edge of the grid


def test_to_table_has_one_row_per_hexagon():
    reader = gribtoarrow.GribReader(REGIONAL)
    table = reader.to_table(h3_resolution=3, h3_method="conservative")
    names = table.column_names
    assert names[-5:] == ["Latitudes", "Longitudes", "Values", "coverage", "h3"]
    assert names[0] == "message_id"
    n_messages = len(set(table["message_id"].to_pylist()))
    assert n_messages == 1 or table.num_rows > 0
    first = table.filter(pc.equal(table["message_id"], table["message_id"][0]))
    h3_column = first["h3"].to_pylist()
    assert h3_column == sorted(h3_column)
    assert len(set(h3_column)) == len(h3_column)
    v1 = gribtoarrow.GribReader(REGIONAL).to_table(h3_resolution=3, h3_method="conservative", names="v1")
    assert v1.column_names[-5:] == ["latitude", "longitude", "value", "coverage", "h3"]


def test_errors():
    reader = gribtoarrow.GribReader(REGIONAL)
    with pytest.raises(ValueError, match="needs h3_resolution"):
        reader.to_table(h3_method="conservative")
    with pytest.raises(ValueError, match="h3_method"):
        reader.to_table(h3_resolution=3, h3_method="nearest")
    with pytest.raises(ValueError, match="geometry"):
        reader.to_table(h3_resolution=3, h3_method="conservative", geometry="point")
