"""More tests of the ``missing`` setting: locations with no grid point, ``neighbours`` and ``interpolate="idw"``, the
partitioned and normalized parquet layouts, the Arrow stream, ``map``, the value checks and the environment variable.

No module level numpy / tzfpy / xarray / rasterio / pandas (the wheel CI builds the tests without them)."""

import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader, _settings

HERE = Path(__file__).resolve().parent
GRIB = str(HERE / "missing_values.grib")
PLACEHOLDER = 9999.0


@pytest.fixture(autouse=True)
def clean_settings():
    _settings.reset_defaults()
    yield
    _settings.reset_defaults()


def first_grid():
    return next(iter(GribReader(GRIB))).get_data()


def masked_indices(grid):
    return [i for i, v in enumerate(grid["Values"].to_pylist()) if v is None]


def unmatched_points():
    """Four locations: a grid point with a masked value (matched, nearest "cell" gives a null), a grid point with a value,
    and two in the domain (lat 30..72, lon -13..45) a quarter of a degree from any grid point: with ``max_distance`` of
    half a km they have no grid point. Computed from the grid with the setting at its default (before any block)."""
    grid = first_grid()
    masked = masked_indices(grid)
    assert len(masked) > 100
    m, v = masked[100], 5000
    lat = [grid["Latitudes"][m].as_py(), grid["Latitudes"][v].as_py(), 50.125, grid["Latitudes"][m].as_py() + 0.125]
    lon = [grid["Longitudes"][m].as_py(), grid["Longitudes"][v].as_py(), 10.125, grid["Longitudes"][m].as_py() + 0.125]
    return pa.table({"surrogate_key": [1, 2, 3, 4], "lat": lat, "lon": lon})


def with_unmatched(max_distance=0.5, points=None, **kwargs):
    points = unmatched_points() if points is None else points
    return GribReader(GRIB).with_locations(points, max_distance=max_distance, **kwargs)


# ---- 1. locations with no grid point -------------------------------------------------------------------------------


def test_unmatched_rows_exist_and_are_kept_by_to_table():
    table = with_unmatched().to_table()
    unmatched = table.filter(pc.is_null(table["nearestlatitude"]))
    # two messages x the two locations in the domain with no grid point within max_distance
    assert unmatched.num_rows == 4
    assert sorted(set(unmatched["surrogate_key"].to_pylist())) == [3, 4]
    assert unmatched["value"].null_count == 4


def test_locations_outside_the_grid_are_dropped_not_given_a_row():
    # (0, 0) and (-60, 170) are outside the grid (lat 30..72, lon -13..45): unlike an in-domain location with no grid
    # point (above), to_table has no row for them at all, with or without max_distance (README: "gets a row with null
    # values" is true only in the domain)
    far = pa.table({"surrogate_key": [1, 2, 3], "lat": [0.0, -60.0, 50.125], "lon": [0.0, 170.0, 10.125]})
    for kwargs in ({"max_distance": 0.5}, {}):
        table = GribReader(GRIB).with_locations(far, **kwargs).to_table()
        assert sorted(set(table["surrogate_key"].to_pylist())) == [3]


@pytest.mark.parametrize("mode", [-1.0, "file", 0])
def test_unmatched_rows_stay_null_and_masked_matches_are_replaced(mode):
    base = with_unmatched().to_table()
    got = with_unmatched().to_table(missing=mode)
    assert got.num_rows == base.num_rows
    want_fill = PLACEHOLDER if mode == "file" else float(mode)
    b_rows, g_rows = base.to_pylist(), got.to_pylist()
    replaced = 0
    for before, after in zip(b_rows, g_rows):
        if before["nearestlatitude"] is None:
            # no grid point: the value stays null whatever the setting
            assert after["value"] is None, before["surrogate_key"]
        elif before["value"] is None:
            # a masked grid point: replaced
            assert after["value"] == want_fill
            replaced += 1
        else:
            assert after["value"] == before["value"]
    assert replaced == sum(1 for r in b_rows if r["nearestlatitude"] is not None and r["value"] is None) > 0


def test_unmatched_rows_under_settings_block_and_reader_argument():
    points = unmatched_points()
    with gta.settings(missing=-1.0):
        table = with_unmatched(points=points).to_table()
    unmatched = table.filter(pc.is_null(table["nearestlatitude"]))
    assert unmatched.num_rows == 4 and unmatched["value"].null_count == 4
    got = GribReader(GRIB, missing=-1.0).with_locations(points, max_distance=0.5).to_table()
    unmatched = got.filter(pc.is_null(got["nearestlatitude"]))
    assert unmatched.num_rows == 4 and unmatched["value"].null_count == 4
    base = GribReader(GRIB).with_locations(points, max_distance=0.5).to_table()
    matched_nulls = base.filter(pc.is_valid(base["nearestlatitude"]))["value"].null_count
    assert matched_nulls > 0
    assert got["value"].to_pylist().count(-1.0) == matched_nulls


def test_nearest_valid_with_no_valid_point_in_reach_stays_null():
    # the masked location of nearest="valid" finds no valid point within max_distance: no grid point, value null
    table = with_unmatched(nearest="valid").to_table(missing=-1.0)
    rows = table.to_pylist()
    assert sorted(set(r["surrogate_key"] for r in rows)) == [1, 2, 3, 4]
    for row in rows:
        if row["surrogate_key"] in (1, 3, 4):
            # no valid grid point within max_distance: no point, no value
            assert row["nearestlatitude"] is None and row["value"] is None


def test_get_data_with_locations_keeps_in_domain_rows_with_no_grid_point():
    # get_data_with_locations (one message) keeps the in domain locations, as to_table does
    message = list(with_unmatched())[0]
    got = message.get_data_with_locations(missing=-1.0)
    # the in domain locations are all kept (the two with no grid point in reach have a null point and value); locations
    # outside the grid are not (see test_locations_outside_the_grid_are_dropped_not_given_a_row)
    rows = got.to_pylist()
    assert [r["surrogate_key"] for r in rows] == [1, 2, 3, 4]
    assert rows[0]["nearestlatitude"] is not None and rows[0]["value"] == -1.0
    assert rows[1]["value"] is not None
    assert [r["value"] for r in rows if r["nearestlatitude"] is None] == [None, None]


# ---- 2. neighbours and idw ----------------------------------------------------------------------------------------


def neighbour_points(grid, count=60):
    idx = masked_indices(grid)[:: max(1, len(masked_indices(grid)) // count)][:count]
    return pa.table(
        {
            "surrogate_key": list(range(len(idx))),
            "lat": [grid["Latitudes"][i].as_py() for i in idx],
            "lon": [grid["Longitudes"][i].as_py() for i in idx],
        }
    )


def test_neighbours_each_masked_neighbour_is_replaced():
    points = neighbour_points(first_grid())
    base = GribReader(GRIB).with_locations(points, neighbours=4).to_table()
    filled = GribReader(GRIB).with_locations(points, neighbours=4).to_table(missing=-1.0)
    null_rows = base["value"].null_count
    assert null_rows > 0
    assert filled["value"].null_count == 0
    # the rows with a point (every rank row of a neighbours table has one) take the replacement exactly where null
    assert filled["value"].to_pylist().count(-1.0) == null_rows
    b, f = base.to_pylist(), filled.to_pylist()
    for before, after in zip(b, f):
        if before["value"] is not None:
            assert after["value"] == before["value"]


def test_neighbours_with_nearest_valid_has_no_masked_neighbours():
    points = neighbour_points(first_grid())
    table = GribReader(GRIB).with_locations(points, neighbours=4, nearest="valid").to_table()
    assert table["value"].null_count == 0


def test_idw_skips_masked_neighbours_and_is_the_weighted_mean_of_the_valid_ones():
    # a masked grid point as the location: rank 1 (distance 0) is masked; idw is the 1/d**2 mean of the valid ranks
    grid = first_grid()
    i = masked_indices(grid)[100]
    points = pa.table({"surrogate_key": [1], "lat": [grid["Latitudes"][i].as_py()], "lon": [grid["Longitudes"][i].as_py()]})
    ranks = GribReader(GRIB).with_locations(points, neighbours=4).to_table()
    ranks = ranks.filter(pc.equal(ranks["message_id"], ranks["message_id"][0]))
    rows = ranks.to_pylist()
    valid = [r for r in rows if r["value"] is not None and r["distance"] > 0]
    assert len(valid) == 2 and len(rows) == 4
    weights = [1.0 / r["distance"] ** 2 for r in valid]
    expected = sum(w * r["value"] for w, r in zip(weights, valid)) / sum(weights)
    idw = GribReader(GRIB).with_locations(points, neighbours=4, interpolate="idw").to_table()
    first = idw.filter(pc.equal(idw["message_id"], ranks["message_id"][0]))
    assert first["value"][0].as_py() == pytest.approx(expected, rel=1e-4)
    # and "file" / a number do not change a result that has a value
    assert GribReader(GRIB).with_locations(points, neighbours=4, interpolate="idw").to_table(missing=-1.0)[
        "value"
    ].to_pylist()[0] == pytest.approx(expected, rel=1e-4)


def test_idw_with_a_masked_neighbourhood_is_replaced():
    # A location whose 4 nearest grid points are all masked: its neighbours rows take the replacement (above), so
    # the idw row (one per location) does too, and keeps the nearest neighbour's point. Found by scanning the grid.
    grid = first_grid()
    points = neighbour_points(grid, count=400)
    table = GribReader(GRIB).with_locations(points, neighbours=4, interpolate="idw").to_table()
    nulls = [i for i, v in enumerate(table["value"].to_pylist()) if v is None]
    assert nulls, "no idw row with all neighbours masked: the scan needs a wider sample"
    row = table.take(nulls[:1]).to_pylist()[0]
    assert row["nearestlatitude"] is not None and row["distance"] is not None
    filled = GribReader(GRIB).with_locations(points, neighbours=4, interpolate="idw").to_table(missing=-9.0)
    assert filled["value"].take(nulls).to_pylist() == [-9.0] * len(nulls)


def test_idw_all_neighbours_masked_is_replaced():
    # a location whose neighbours are all masked is a masked point: null at its nearest neighbour, which the
    # replacement fills
    grid = first_grid()
    points = neighbour_points(grid, count=400)
    base = GribReader(GRIB).with_locations(points, neighbours=4, interpolate="idw").to_table()
    masked = base.filter(pc.is_null(base["value"]))
    assert masked.num_rows > 0
    assert masked["nearestlatitude"].null_count == 0 and masked["distance"].null_count == 0
    got = GribReader(GRIB).with_locations(points, neighbours=4, interpolate="idw").to_table(missing=-1.0)
    assert got["value"].null_count == 0
    assert got["value"].to_pylist().count(-1.0) == base["value"].null_count


# ---- 3. parquet layouts, the Arrow stream, map ---------------------------------------------------------------------


def test_partitioned_parquet_reads_back_with_the_replacement(tmp_path):
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(GRIB))
    assert expected > 0
    out = tmp_path / "parts"
    GribReader(GRIB).to_parquet(out, partition_by=["shortName"], missing=-1.0)
    # partitioning=None: pyarrow's own hive discovery rejects the dictionary partition column (int8 in each file, int32
    # inferred), with or without a missing setting; the files are read as the tests of to_parquet read them
    table = pq.read_table(out, partitioning=None)
    assert table["shortName"].null_count == 0
    assert table["Values"].null_count == 0
    assert table["Values"].to_pylist().count(-1.0) == expected


def test_partitioned_parquet_with_settings_block(tmp_path):
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(GRIB))
    out = tmp_path / "parts-settings"
    with gta.settings(missing="file"):
        GribReader(GRIB).to_parquet(out, partition_by=["shortName"])
    table = pq.read_table(out, partitioning=None)
    assert table["Values"].to_pylist().count(PLACEHOLDER) == expected and table["Values"].null_count == 0


def test_normalized_parquet_reads_back_with_the_replacement(tmp_path):
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(GRIB))
    out = tmp_path / "normalized"
    GribReader(GRIB).to_parquet(out, layout="normalized", missing=-1.0)
    files = sorted((out / "values").rglob("*.parquet"))
    assert files
    table = pa.concat_tables([pq.read_table(f) for f in files])
    assert table["Values"].null_count == 0
    assert table["Values"].to_pylist().count(-1.0) == expected


def test_normalized_parquet_partitioned_reads_back(tmp_path):
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(GRIB))
    out = tmp_path / "normalized-partitioned"
    GribReader(GRIB).to_parquet(out, layout="normalized", partition_by=["shortName"], missing=-1.0)
    table = pq.read_table(out / "values", partitioning=None)
    assert "shortName" in table.column_names
    assert table["Values"].null_count == 0
    assert table["Values"].to_pylist().count(-1.0) == expected


def test_arrow_stream_of_each_message_follows_the_setting():
    # GribReader has no Arrow stream itself; each GribMessage does (its own table)
    messages = list(GribReader(GRIB))
    expected = [m.get_data()["Values"].null_count for m in messages]
    assert all(n > 0 for n in expected)
    for message, n in zip(messages, expected):
        assert pa.table(message)["Values"].null_count == n
        with gta.settings(missing=-1.0):
            replaced = pa.table(message)["Values"]
        assert replaced.null_count == 0 and replaced.to_pylist().count(-1.0) == n
    with gta.settings(missing=-2.0):
        assert pa.table(messages[0])["Values"].to_pylist().count(-2.0) == expected[0]


def test_polars_from_arrow_of_a_message_follows_the_setting():
    pl = pytest.importorskip("polars")
    message = next(iter(GribReader(GRIB)))
    expected = message.get_data()["Values"].null_count
    with gta.settings(missing=-1.0):
        frame = pl.from_arrow(message)  # a message's stream is a struct: one field per column
    values = frame.struct.field("Values")
    assert values.null_count() == 0
    assert values.to_list().count(-1.0) == expected


def test_map_inside_a_settings_block_sees_the_setting():
    reader = GribReader(GRIB)
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(GRIB))
    assert expected > 0
    with gta.settings(missing=-1.0):
        counts = list(reader.map(lambda m: m.get_data()["Values"].null_count, max_workers=3))
    assert counts == [0] * len(counts)
    counts_after = list(reader.map(lambda m: m.get_data()["Values"].null_count, max_workers=3))
    assert sum(counts_after) == expected
    replaced = list(GribReader(GRIB, missing="file").map(lambda m: m.get_data()["Values"].to_pylist().count(PLACEHOLDER)))
    assert sum(replaced) == expected


# ---- 4. number types and validation --------------------------------------------------------------------------------


@pytest.mark.parametrize("number", [0, -9999, 7, -9999.0, 0.0, 1e30])
def test_numbers_keep_the_column_float64(number):
    values = next(iter(GribReader(GRIB))).get_data(missing=number)["Values"]
    assert values.type == pa.float64()
    assert values.null_count == 0
    assert float(number) in values.to_pylist()
    table = GribReader(GRIB).to_table(missing=number)
    assert table["Values"].type == pa.float64()


@pytest.mark.parametrize("bad", [True, False, float("nan"), float("inf"), float("-inf"), "nan", "inf", "", "NaN", "zero"])
def test_bad_values_are_rejected_naming_missing(bad):
    with pytest.raises(ValueError, match="missing"):
        next(iter(GribReader(GRIB))).get_data(missing=bad)
    with pytest.raises(ValueError, match="missing"):
        GribReader(GRIB, missing=bad)
    with pytest.raises(ValueError, match="missing"):
        gta.set_defaults(missing=bad)
    with pytest.raises(ValueError, match="missing"):
        with gta.settings(missing=bad):
            pass


def test_bad_value_names_missing_in_the_message():
    with pytest.raises(ValueError) as info:
        gta.set_defaults(missing=float("nan"))
    assert "missing" in str(info.value) and "nan" in str(info.value).lower()


# ---- 5. environment variable ---------------------------------------------------------------------------------------


def run_python(code, **env):
    full = {**os.environ, **env}
    if "GRIBTOARROW_MISSING" not in env:
        full.pop("GRIBTOARROW_MISSING", None)
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=full, cwd=HERE)


ENV_CODE = (
    "import gribtoarrow as g\n"
    "t = g.GribReader('missing_values.grib').to_table()\n"
    "v = t['Values']\n"
    "print(g.get_defaults()['missing'].source, v.null_count, v.type, sorted(set(v.to_pylist()) & {-1.0, 9999.0}))\n"
)


@pytest.mark.parametrize("text, expect", [("-1", "[-1.0]"), ("file", "[9999.0]")])
def test_environment_variable_in_a_subprocess(text, expect):
    result = run_python(ENV_CODE, GRIBTOARROW_MISSING=text)
    assert result.returncode == 0, result.stderr
    source, count, kind, seen = result.stdout.strip().split(" ", 3)
    assert source == "env" and count == "0" and kind == "double" and seen == expect


def test_environment_variable_is_overridden_by_settings_in_a_subprocess():
    code = ENV_CODE.replace(
        "to_table()", "to_table(missing=-7)"
    )
    result = run_python(code, GRIBTOARROW_MISSING="-1")
    assert result.returncode == 0, result.stderr
    assert result.stdout.split(" ", 3)[1] == "0"
    assert result.stdout.strip().endswith("[]")
