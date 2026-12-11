"""Whole-grid output gives null for points missing under a bitmap, not the message's missingValue placeholder."""

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader

TESTS = Path(__file__).resolve().parent
MASKED = TESTS / "windows_masked.grib2"
GRIB = TESTS / "missing_values.grib"


@pytest.fixture
def masked(resource):
    return resource / "missing_values.grib"


def test_get_data_has_nulls_exactly_at_the_bitmap(masked):
    messages = list(GribReader(str(masked)))
    assert messages
    for message in messages:
        assert message.get_numeric_parameter_or_default("bitmapPresent") == 1
        placeholder = message.get_double_parameter_or_default("missingValue", 9999.0)
        values = message.get_data().column("Values")
        assert 0.2 < values.null_count / len(values) < 0.4
        assert placeholder not in values.drop_null().to_pylist()
        expected = message.try_get_key("numberOfMissing")
        if isinstance(expected, int):
            assert values.null_count == expected
        # the numpy grid is NaN where the table is null
        assert int(np.isnan(message.to_numpy_grid().values).sum()) == values.null_count


def test_locations_path_agrees_with_whole_grid(masked):
    grids = [m.get_data() for m in GribReader(str(masked))]
    for index, grid in enumerate(grids):
        idx = list(range(0, grid.num_rows, 97))
        points = pa.table(
            {
                "lat": grid.column("Latitudes").take(pa.array(idx)),
                "lon": grid.column("Longitudes").take(pa.array(idx)),
            }
        )
        located = list(GribReader(str(masked)).with_locations(points))[index].get_data_with_locations()
        got = located.sort_by("surrogate_key").column("value").to_pylist()
        want = grid.column("Values").take(pa.array(idx)).to_pylist()
        assert got == want
        assert None in want


def test_to_table_and_parquet_have_nulls(masked, tmp_path):
    reader = GribReader(str(masked))
    table = reader.to_table()
    expected = sum(m.get_data().column("Values").null_count for m in GribReader(str(masked)))
    assert table.column("Values").null_count == expected > 0
    placeholders = {m.get_double_parameter_or_default("missingValue", 9999.0) for m in GribReader(str(masked))}
    assert not (set(table.column("Values").drop_null().to_pylist()) & placeholders)
    out = tmp_path / "ds"
    GribReader(str(masked)).to_parquet(out)
    back = pa.concat_tables([pq.read_table(f) for f in sorted(out.rglob("*.parquet"))])
    assert back.column("Values").null_count == expected


def test_no_bitmap_keeps_values_equal_to_missing_value(resource):
    message = next(iter(GribReader(str(resource / "no_bitmap_missing_value.grib2"))))
    assert message.get_numeric_parameter_or_default("bitmapPresent", 0) == 0
    values = message.get_data().column("Values")
    assert values.null_count == 0
    assert values.to_pylist().count(9999.0) == 4


def test_zarr_whole_grid_has_the_same_nulls_as_grib(tmp_path):
    from test_location_options import Grid

    from gribtoarrow import ZarrReader

    for index in (0, 1):
        grid = Grid(tmp_path / str(index), index)
        want = list(GribReader(str(GRIB)))[index].get_data(longitudes="file").column("Values")
        got = next(iter(ZarrReader(grid.zarr))).get_data(longitudes="file").column("Values")
        assert want.null_count > 0
        assert sorted(map(str, got.to_pylist())) == sorted(map(str, want.to_pylist()))


def test_derived_windows_are_null_at_masked_points():
    # windows_masked.grib2: points 0 and 7 are missing at every step, point 3 only at step 4
    for field in GribReader(MASKED).with_derived(gta.deaccumulated("tp"), original="drop"):
        values = field.get_data()["Values"].to_pylist()
        missing = {0, 7} | ({3} if 4 in (field.start_step, field.step) else set())
        assert {i for i, v in enumerate(values) if v is None} == missing
    table = gta.deaccumulate(GribReader(MASKED), "tp", interval=3)
    assert table["Values"].null_count > 0 and 9999.0 not in table["Values"].drop_null().to_pylist()
