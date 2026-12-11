"""Whole-grid output gives null for points missing under a bitmap, not the message's missingValue placeholder."""

import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader

TESTS = Path(__file__).resolve().parent
MASKED = TESTS / "windows_masked.grib2"
GRIB = TESTS / "missing_values.grib"

try:  # the wheel builds test without numpy: only the checks against to_numpy_grid need it
    import numpy as np
except ImportError:
    np = None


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
        if np is not None:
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


# ---- coverage of the other output paths ----------------------------------------------------------------------------

FIXTURE_FILES = sorted(
    {p for pattern in ("*.grib", "*.grb", "*.grib2") for p in TESTS.glob(pattern)}
    | {TESTS / "gep01.t00z.pgrb2a.0p50.f003"}
)
MIXED_GRID_FILE = TESTS / "multi_version_multi_grids.grib"  # its first message is on the same grid as missing_values.grib


def _null_indexes(values):
    return [i for i, missing in enumerate(values.is_null().to_pylist()) if missing]


def _null_rows(message):
    return frozenset(_null_indexes(message.get_data().column("Values")))


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_every_fixture_message_nulls_follow_the_bitmap(path):
    for message in GribReader(str(path)):
        values = message.get_data().column("Values")
        grid = None
        if np is not None:
            try:
                grid = message.to_numpy_grid().values
            except ValueError:  # reduced / unstructured grids have no 2-D layout
                pass
        if message.get_numeric_parameter_or_default("bitmapPresent", 0) != 1:
            assert values.null_count == 0
            if grid is not None:
                assert not np.isnan(grid).any()
            continue
        missing = message.get_double_parameter_or_default("missingValue", 9999.0)
        assert missing not in values.drop_null().to_pylist()
        expected = message.try_get_key("numberOfMissing")
        if isinstance(expected, int):
            assert values.null_count == expected
        if grid is not None:
            assert int(np.isnan(grid).sum()) == values.null_count


def test_shared_grid_nulls_do_not_leak_between_messages():
    fresh = [_null_rows(m) for m in GribReader(str(GRIB))]
    assert fresh[0] and fresh[1]
    messages = list(GribReader(str(GRIB)))
    for index in (1, 0, 1, 0, 0, 1):
        assert _null_rows(messages[index]) == fresh[index]


def test_mixed_bitmap_and_plain_messages_on_one_grid(tmp_path):
    mixed = tmp_path / "mixed.grib"
    mixed.write_bytes(GRIB.read_bytes() + MIXED_GRID_FILE.read_bytes())
    fresh = [_null_rows(m) for m in GribReader(str(GRIB))]
    plain = next(iter(GribReader(str(MIXED_GRID_FILE))))
    assert plain.get_numeric_parameter_or_default("bitmapPresent", 0) == 0
    messages = list(GribReader(str(mixed)))
    assert len(messages) == 2 + len(list(GribReader(str(MIXED_GRID_FILE))))
    for index in (2, 0, 2, 1, 2):
        if index == 2:
            assert _null_rows(messages[2]) == frozenset()
        else:
            assert _null_rows(messages[index]) == fresh[index]


def test_from_bytes_gives_the_same_nulls_as_the_file():
    from_file = [m.get_data() for m in GribReader(str(GRIB))]
    from_memory = [m.get_data() for m in GribReader.from_bytes(GRIB.read_bytes())]
    assert len(from_memory) == len(from_file) > 0
    for want, got in zip(from_file, from_memory):
        assert got.equals(want)
        assert got.column("Values").null_count > 0


@pytest.mark.parametrize("names", [None, "v1"])
@pytest.mark.parametrize("longitudes", [None, "both"])
def test_parquet_round_trip_keeps_nulls(tmp_path, names, longitudes):
    expected = sum(m.get_data().column("Values").null_count for m in GribReader(str(GRIB)))
    assert expected > 0
    out = tmp_path / "ds"
    GribReader(str(GRIB)).to_parquet(out, names=names, longitudes=longitudes)
    back = pa.concat_tables([pq.read_table(f) for f in sorted(out.rglob("*.parquet"))])
    column = "value" if names == "v1" else "Values"
    assert back.column(column).null_count == expected
    assert 9999.0 not in back.column(column).drop_null().to_pylist()


def test_to_xarray_is_nan_at_masked_points():
    pytest.importorskip("xarray")
    pytest.importorskip("numpy")
    message = next(iter(GribReader(str(GRIB))))
    nulls = message.get_data().column("Values").null_count
    array = message.to_xarray()
    assert int(np.isnan(array.values).sum()) == nulls > 0
    assert np.array_equal(np.isnan(array.values), np.isnan(message.to_numpy_grid().values))


@pytest.mark.parametrize("nodata", [math.nan, -1.0])
def test_to_geotiff_writes_nodata_at_masked_points(tmp_path, nodata):
    rasterio = pytest.importorskip("rasterio")
    pytest.importorskip("numpy")
    message = next(iter(GribReader(str(GRIB))))
    nulls = message.get_data().column("Values").null_count
    path = tmp_path / "out.tif"
    message.to_geotiff(path, nodata=nodata)
    with rasterio.open(path) as src:
        band = src.read(1)
        assert src.nodata is not None and (math.isnan(src.nodata) if math.isnan(nodata) else src.nodata == nodata)
    if math.isnan(nodata):
        assert int(np.isnan(band).sum()) == nulls > 0
    else:
        assert int((band == nodata).sum()) == nulls > 0
        assert not np.isnan(band).any()


def test_with_locations_nearest_valid_on_masked_points():
    message = next(iter(GribReader(str(GRIB))))
    grid = message.get_data(names="legacy", longitudes="file")
    null_index = _null_indexes(grid.column("Values"))[0]
    lat = grid.column("Latitudes")[null_index].as_py()
    lon = grid.column("Longitudes")[null_index].as_py()
    points = pa.table({"lat": [lat], "lon": [lon]})

    cell = next(iter(GribReader(str(GRIB)).with_locations(points))).get_data_with_locations().to_pylist()
    assert len(cell) == 1
    assert cell[0]["value"] is None
    assert (cell[0]["nearestlatitude"], cell[0]["nearestlongitude"]) == (lat, lon)

    valid = next(iter(GribReader(str(GRIB)).with_locations(points, nearest="valid"))).get_data_with_locations().to_pylist()
    assert len(valid) == 1
    assert valid[0]["value"] is not None
    # the value is that of the grid point it names, which has a value
    by_point = {
        (la, lo): v for la, lo, v in zip(
            grid.column("Latitudes").to_pylist(), grid.column("Longitudes").to_pylist(), grid.column("Values").to_pylist()
        )
    }
    assert by_point[(valid[0]["nearestlatitude"], valid[0]["nearestlongitude"])] == valid[0]["value"]
    assert (valid[0]["nearestlatitude"], valid[0]["nearestlongitude"]) != (lat, lon)
