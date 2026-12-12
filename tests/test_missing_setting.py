"""The ``missing`` setting: what a point missing under a GRIB bitmap holds in the table outputs.

``"null"`` (default), ``"file"`` (the field's own marker) or a number; a call argument, a reader argument, ``settings``,
``set_defaults`` or ``GRIBTOARROW_MISSING``. No module level numpy (the wheel builds test without it)."""

import json
import os
import struct
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader, TableReader, ZarrReader, _settings
from gribtoarrow._reader import _to_table

HERE = Path(__file__).resolve().parent
GRIB = HERE / "missing_values.grib"
MASKED = HERE / "windows_masked.grib2"
NO_BITMAP = HERE / "no_bitmap_missing_value.grib2"
PLACEHOLDER = 9999.0
BOX = {"a": {"type": "Polygon", "coordinates": [[[0.0, 45.0], [10.0, 45.0], [10.0, 55.0], [0.0, 55.0], [0.0, 45.0]]]}}


@pytest.fixture(autouse=True)
def clean_settings():
    _settings.reset_defaults()
    yield
    _settings.reset_defaults()


def message(index=0, **reader_kwargs):
    return list(GribReader(str(GRIB), **reader_kwargs))[index]


def nulls(column):
    return [i for i, v in enumerate(column.is_null().to_pylist()) if v]


def sample_locations(grid, step=97):
    idx = pa.array(range(0, grid.num_rows, step))
    return pa.table(
        {
            "surrogate_key": pa.array(range(len(idx))),
            "lat": grid.column("Latitudes").take(idx),
            "lon": grid.column("Longitudes").take(idx),
        }
    )


# ---- whole grid ----------------------------------------------------------------------------------------------------


def test_each_mode_on_get_data():
    m = message()
    base = m.get_data()["Values"]
    where = nulls(base)
    assert len(where) > 1000
    assert m.get_data(missing="null")["Values"].to_pylist() == base.to_pylist()
    for mode, want in (("file", PLACEHOLDER), (-12.5, -12.5), (0, 0.0), (3, 3.0)):
        values = m.get_data(missing=mode)["Values"]
        assert values.null_count == 0
        assert nulls(base) == where
        filled = values.to_pylist()
        assert {filled[i] for i in where} == {want}
        # the other values are untouched
        assert [v for i, v in enumerate(filled) if i not in set(where)] == [v for v in base.to_pylist() if v is not None]
    # the second message too
    other = message(1)
    assert other.get_data(missing="file")["Values"].null_count == 0


def test_the_replaced_count_is_the_null_count():
    for m in GribReader(str(GRIB)):
        expected = m.get_data()["Values"].null_count
        assert expected > 0
        filled = m.get_data(missing=-1.0)["Values"].to_pylist()
        assert filled.count(-1.0) == expected


def test_v1_names_and_longitudes_still_apply():
    table = message().get_data(missing=-7, names="v1", longitudes="both")
    assert table.column_names == ["latitude", "longitude", "file_longitude", "value"] or "value" in table.column_names
    assert table["value"].null_count == 0 and -7.0 in table["value"].to_pylist()


def test_arrow_stream_follows_the_setting():
    m = message()
    assert pa.table(m)["Values"].null_count > 0
    with gta.settings(missing=-1):
        table = pa.table(m)
    assert table["Values"].null_count == 0 and -1.0 in table["Values"].to_pylist()


def test_null_stays_zero_copy():
    from gribtoarrow import _missing, _names

    m = message()
    # "null" adds no step at all: the table the decoder made goes out as it is (every decode makes its own value
    # buffer, the grid's coordinates are shared between decodes)
    table = _to_table(m._core.getData())
    assert _missing.fill(table, None) is table
    assert _names.apply(table, "legacy", "file", None) is table
    raw = _to_table(m._core.getData())
    for mode in (None, "null"):
        got = m.get_data(longitudes="file", missing=mode)
        for name in ("Latitudes", "Longitudes"):
            assert raw[name].chunk(0).buffers()[1].address == got[name].chunk(0).buffers()[1].address
    # a replacement rewrites the value column only
    filled = m.get_data(longitudes="file", missing=0)
    for name in ("Latitudes", "Longitudes"):
        assert raw[name].chunk(0).buffers()[1].address == filled[name].chunk(0).buffers()[1].address


# ---- to_table / to_parquet / locations / shapes ---------------------------------------------------------------------


def test_to_table_modes():
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(str(GRIB)))
    assert GribReader(str(GRIB)).to_table()["Values"].null_count == expected > 0
    assert GribReader(str(GRIB)).to_table(missing="null")["Values"].null_count == expected
    file = GribReader(str(GRIB)).to_table(missing="file")["Values"]
    assert file.null_count == 0 and file.to_pylist().count(PLACEHOLDER) == expected
    number = GribReader(str(GRIB)).to_table(missing=-3.5)["Values"]
    assert number.null_count == 0 and number.to_pylist().count(-3.5) == expected
    reader_level = GribReader(str(GRIB), missing=-3.5).to_table()["Values"]
    assert reader_level.to_pylist().count(-3.5) == expected
    with_v1 = GribReader(str(GRIB)).to_table(missing=-3.5, names="v1")
    assert with_v1["value"].to_pylist().count(-3.5) == expected


def test_to_table_with_map_and_threads_agrees():
    one = GribReader(str(GRIB)).to_table(missing="file", max_workers=1)
    four = GribReader(str(GRIB)).to_table(missing="file", max_workers=4)
    assert one.equals(four)


@pytest.mark.parametrize(
    "layout, single_file", [("long", False), ("long", True), ("normalized", False)], ids=["long", "single", "normalized"]
)
def test_to_parquet_modes(tmp_path, layout, single_file):
    expected = sum(m.get_data()["Values"].null_count for m in GribReader(str(GRIB)))
    for mode, want in (("null", None), ("file", PLACEHOLDER), (-9.0, -9.0)):
        out = tmp_path / f"{layout}-{single_file}-{mode}"
        GribReader(str(GRIB)).to_parquet(out, layout=layout, single_file=single_file, missing=mode)
        root = out / "values" if layout == "normalized" else out
        files = [out] if single_file else sorted(root.rglob("*.parquet"))
        column = pa.concat_tables([pq.read_table(f) for f in files])["Values"]
        if want is None:
            assert column.null_count == expected
        else:
            assert column.null_count == 0
            assert column.to_pylist().count(want) == expected
    # the reader's own setting and a settings block reach the files too
    out = tmp_path / "reader"
    GribReader(str(GRIB), missing=-9.0).to_parquet(out, layout=layout, single_file=single_file)
    root = out / "values" if layout == "normalized" else out
    files = [out] if single_file else sorted(root.rglob("*.parquet"))
    assert pa.concat_tables([pq.read_table(f) for f in files])["Values"].to_pylist().count(-9.0) == expected


def test_locations_replace_only_missing_points():
    grid = message().get_data()
    points = sample_locations(grid)
    want_null = [i for i, v in enumerate(grid["Values"].take(pa.array(range(0, grid.num_rows, 97))).to_pylist()) if v is None]
    assert want_null

    def table(**kwargs):
        reader = GribReader(str(GRIB)).with_locations(points)
        return list(reader)[0].get_data_with_locations(**kwargs).sort_by("surrogate_key")

    base = table()
    assert nulls(base["value"]) == want_null
    for mode, expect in (("file", PLACEHOLDER), (-4.0, -4.0)):
        got = table(missing=mode)
        assert got["value"].null_count == 0
        assert [got["value"][i].as_py() for i in want_null] == [expect] * len(want_null)
    assert GribReader(str(GRIB)).with_locations(points).to_table(missing=-4.0)["value"].null_count == 0
    # the reader's own setting
    reader = GribReader(str(GRIB), missing="file").with_locations(points)
    assert list(reader)[0].get_data_with_locations()["value"].null_count == 0


def test_rows_without_a_grid_point_stay_null():
    # a location in the domain but farther than max_distance from every grid point has a row with no point and no value
    grid = message().get_data()
    lat0, lon0 = grid["Latitudes"][5000].as_py(), grid["Longitudes"][5000].as_py()
    points = pa.table(
        {"surrogate_key": [1, 2], "lat": [lat0, lat0 + 0.0003], "lon": [lon0, lon0 + 0.0003]}
    )
    plain = GribReader(str(GRIB)).with_locations(points, max_distance=0.001)
    base = list(plain)[0].get_data_with_locations()
    if base["nearestlatitude"].null_count == 0:  # pragma: no cover - depends on the grid spacing
        pytest.skip("every location found a grid point")
    got = list(GribReader(str(GRIB)).with_locations(points, max_distance=0.001))[0].get_data_with_locations(missing=-1)
    for row_base, row in zip(base.to_pylist(), got.to_pylist()):
        if row_base["nearestlatitude"] is None:
            assert row["value"] is None


def test_unmatched_locations_with_a_far_point():
    # nearest="valid" on a masked point finds a valid neighbour: nothing to replace, and the matched null case is replaced
    grid = message().get_data(names="legacy", longitudes="file")
    i = nulls(grid["Values"])[0]
    points = pa.table({"lat": [grid["Latitudes"][i].as_py()], "lon": [grid["Longitudes"][i].as_py()]})
    row = list(GribReader(str(GRIB)).with_locations(points))[0].get_data_with_locations(missing=-2.0).to_pylist()
    assert row[0]["value"] == -2.0
    assert row[0]["nearestlatitude"] is not None


def test_shapes_modes():
    def table(**kwargs):
        reader = GribReader(str(GRIB)).with_shapes(BOX, if_empty="skip")
        return list(reader)[0].get_data_in_shapes(**kwargs)

    base = table()
    n = base["value"].null_count
    assert n > 0
    assert table(missing="null")["value"].null_count == n
    file = table(missing="file")["value"]
    assert file.null_count == 0 and file.to_pylist().count(PLACEHOLDER) == n
    number = table(missing=-8.0)["value"]
    assert number.null_count == 0 and number.to_pylist().count(-8.0) == n
    whole = GribReader(str(GRIB)).with_shapes(BOX, if_empty="skip").to_table(missing=-8.0)
    assert whole["value"].null_count == 0


# ---- settings machinery ---------------------------------------------------------------------------------------------


def values_of(m, **kwargs):
    return m.get_data(**kwargs)["Values"].to_pylist()


def test_library_default_and_get_defaults():
    assert gta.get_defaults()["missing"] == gta.Setting("null", "default")


def test_precedence():
    def filled(**kwargs):
        got = message(**kwargs.pop("reader", {})).get_data(**kwargs)["Values"]
        return None if got.null_count else set(got.to_pylist()) & {1.0, 2.0, 3.0, 4.0, 5.0, PLACEHOLDER}

    assert filled() is None
    _settings.set_defaults(missing=2)
    assert gta.get_defaults()["missing"] == gta.Setting(2, "set_defaults")
    assert filled() == {2.0}
    with gta.settings(missing=3):
        assert gta.get_defaults()["missing"] == gta.Setting(3, "settings")
        assert filled() == {3.0}
        assert filled(reader={"missing": 4}) == {4.0}
        assert filled(reader={"missing": 4}, missing=5) == {5.0}
        assert filled(missing="null") is None
        with gta.settings(missing="file"):
            assert filled() == {PLACEHOLDER}
        assert filled() == {3.0}
    assert filled() == {2.0}
    # the reader's setting beats set_defaults, a call beats the reader
    assert filled(reader={"missing": "file"}) == {PLACEHOLDER}
    assert filled(reader={"missing": "file"}, missing=1) == {1.0}
    assert filled(reader={"missing": "null"}) is None
    _settings.reset_defaults("missing")
    assert filled() is None


def test_set_defaults_missing_validates():
    with pytest.raises(ValueError, match="missing"):
        gta.set_defaults(missing="zero")


def run_python(code, **env):
    full = {**os.environ, **env}
    full.pop("GRIBTOARROW_MISSING", None) if "GRIBTOARROW_MISSING" not in env else None
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=full, cwd=HERE)


ENV_CODE = (
    "import gribtoarrow as g\n"
    "m = next(iter(g.GribReader('missing_values.grib')))\n"
    "v = m.get_data()['Values']\n"
    "print(g.get_defaults()['missing'].source, v.null_count, sorted(set(v.to_pylist()) & {-5.5, 9999.0, 7.0}))\n"
)


@pytest.mark.parametrize(
    "text, count_is_zero, found",
    [("null", False, "[]"), ("file", True, "[9999.0]"), ("-5.5", True, "[-5.5]"), ("7", True, "[7.0]")],
)
def test_environment_variable(text, count_is_zero, found):
    result = run_python(ENV_CODE, GRIBTOARROW_MISSING=text)
    assert result.returncode == 0, result.stderr
    source, count, seen = result.stdout.strip().split(" ", 2)
    assert source == "env"
    assert (count == "0") == count_is_zero
    assert seen == found
    # a with block and a reader still win over the environment
    code = ENV_CODE.replace("g.GribReader('missing_values.grib')", "g.GribReader('missing_values.grib', missing=-1)")
    result = run_python(code, GRIBTOARROW_MISSING=text)
    assert result.returncode == 0, result.stderr
    assert result.stdout.split(" ", 2)[1] == "0" and result.stdout.split(" ", 2)[2].strip() == "[]"  # -1 is not in the set


@pytest.mark.parametrize("text", ["nan", "zero", "inf", "true"])
def test_invalid_environment_variable_raises_at_import(text):
    result = run_python("import gribtoarrow", GRIBTOARROW_MISSING=text)
    assert result.returncode != 0
    assert "GRIBTOARROW_MISSING" in result.stderr


@pytest.mark.parametrize("bad", [True, False, "zero", "NULL", float("nan"), float("inf"), -float("inf"), [1], b"file"])
def test_invalid_values_raise(bad):
    with pytest.raises(ValueError, match="missing"):
        message().get_data(missing=bad)
    with pytest.raises(ValueError, match="missing"):
        GribReader(str(GRIB), missing=bad)
    with pytest.raises(ValueError, match="missing"):
        gta.settings(missing=bad).__enter__()
    with pytest.raises(ValueError, match="missing"):
        GribReader(str(GRIB)).to_table(missing=bad)


def test_open_and_from_bytes_take_missing():
    for reader in (gta.open(str(GRIB), missing=-6), GribReader.from_bytes(GRIB.read_bytes(), missing=-6)):
        got = next(iter(reader)).get_data()["Values"]
        assert got.null_count == 0 and -6.0 in got.to_pylist()
    assert gta.open(str(GRIB), missing="file").to_table()["Values"].null_count == 0


# ---- derived fields ---------------------------------------------------------------------------------------------------


def test_derived_windows_compute_with_nulls_and_replace_at_the_end():
    base = [
        f.get_data()["Values"].to_pylist()
        for f in GribReader(str(MASKED)).with_derived(gta.deaccumulated("tp"), original="drop")
    ]
    assert any(v is None for values in base for v in values)
    # a masked point is missing in the computation (not the placeholder -1 or 9999 taken as data): the output has
    # the replacement exactly where the null output has a null, and the same values elsewhere
    for mode, want in ((-1.0, -1.0), ("file", None)):
        fields = list(GribReader(str(MASKED)).with_derived(gta.deaccumulated("tp"), original="drop"))
        for field, nulled in zip(fields, base):
            got = field.get_data(missing=mode)["Values"].to_pylist()
            for a, b in zip(nulled, got):
                if a is None:
                    assert b == want
                else:
                    assert a == b
    table = gta.deaccumulate(GribReader(str(MASKED)), "tp", interval=3)
    nulls_before = table["Values"].null_count
    assert nulls_before > 0
    with gta.settings(missing=-1):
        replaced = gta.deaccumulate(GribReader(str(MASKED)), "tp", interval=3)
        assert replaced["Values"].null_count == 0
        assert replaced["Values"].to_pylist().count(-1.0) == nulls_before
    via_reader = GribReader(str(MASKED), missing=-1)
    assert gta.deaccumulate(via_reader, "tp", interval=3)["Values"].to_pylist().count(-1.0) == nulls_before


def test_derived_fields_in_to_table():
    reader = GribReader(str(MASKED)).with_derived(gta.deaccumulated("tp"), original="drop")
    plain = reader.to_table()
    n = plain["Values"].null_count
    assert n > 0
    filled = GribReader(str(MASKED)).with_derived(gta.deaccumulated("tp"), original="drop").to_table(missing=-1)
    assert filled["Values"].null_count == 0 and filled["Values"].to_pylist().count(-1.0) == n


def test_numpy_grid_xarray_and_geotiff_are_unaffected(tmp_path):
    np = pytest.importorskip("numpy")
    m = message(missing=-1)
    grid = m.to_numpy_grid().values
    assert int(np.isnan(grid).sum()) == message().get_data()["Values"].null_count
    assert not (grid == -1).any()
    with gta.settings(missing="file"):
        again = message().to_numpy_grid().values
    assert np.array_equal(np.isnan(again), np.isnan(grid))
    assert 9999.0 not in again[~np.isnan(again)]


def test_no_bitmap_file_is_unaffected_by_every_mode():
    m = next(iter(GribReader(str(NO_BITMAP))))
    base = m.get_data()["Values"].to_pylist()
    assert base.count(PLACEHOLDER) == 4
    for mode in ("null", "file", -1, 1234.5):
        assert m.get_data(missing=mode)["Values"].to_pylist() == base
    assert GribReader(str(NO_BITMAP)).to_table(missing=-1)["Values"].to_pylist() == base


# ---- Zarr ---------------------------------------------------------------------------------------------------------------


def write_zarr(root, values, attrs):
    """A v2 store with one variable ``sst`` over a 3 x 4 grid, uncompressed; NaN is the array fill value."""
    root.mkdir(parents=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
    lat, lon = [10.0, 11.0, 12.0], [20.0, 21.0, 22.0, 23.0]

    def array(name, shape, data, dims, extra):
        (root / name).mkdir()
        (root / name / ".zarray").write_text(
            json.dumps(
                {"shape": shape, "chunks": shape, "dtype": "<f8", "fill_value": "NaN", "order": "C", "filters": None,
                 "dimension_separator": ".", "compressor": None, "zarr_format": 2}
            )
        )
        (root / name / ".zattrs").write_text(json.dumps({**extra, "_ARRAY_DIMENSIONS": dims}))
        (root / name / ".".join("0" * len(shape))).write_bytes(struct.pack(f"<{len(data)}d", *data))

    array("latitude", [3], lat, ["latitude"], {"units": "degrees_north", "standard_name": "latitude"})
    array("longitude", [4], lon, ["longitude"], {"units": "degrees_east", "standard_name": "longitude"})
    array("sst", [3, 4], values, ["latitude", "longitude"], attrs)
    return str(root)


NAN = float("nan")
ZVALUES = [1.0, NAN, 3.0, 4.0, 5.0, 6.0, NAN, 8.0, 9.0, 10.0, 11.0, NAN]


@pytest.mark.parametrize("attr", ["_FillValue", "missing_value"])
def test_zarr_file_is_the_fill_value_attribute(tmp_path, attr):
    store = write_zarr(tmp_path / "a.zarr", ZVALUES, {attr: -999.0})
    field = next(iter(ZarrReader(store)))
    base = field.get_data()["Values"]
    assert nulls(base) == [1, 6, 11]
    assert field.get_data(missing="file")["Values"].to_pylist()[1] == -999.0
    assert field.get_data(missing="file")["Values"].null_count == 0
    got = field.get_data(missing=0.5)["Values"].to_pylist()
    assert [got[i] for i in (1, 6, 11)] == [0.5, 0.5, 0.5]
    assert got[0] == 1.0
    assert ZarrReader(store).to_table(missing="file")["Values"].to_pylist().count(-999.0) == 3
    assert ZarrReader(store, missing=7).to_table()["Values"].to_pylist().count(7.0) == 3


def test_zarr_file_without_fill_value_attribute_stays_null(tmp_path):
    store = write_zarr(tmp_path / "b.zarr", ZVALUES, {})
    field = next(iter(ZarrReader(store)))
    assert field.get_data(missing="file")["Values"].null_count == 3
    assert field.get_data(missing="null")["Values"].null_count == 3
    assert field.get_data(missing=-1)["Values"].null_count == 0


def test_zarr_locations_shapes_and_extract(tmp_path):
    store = write_zarr(tmp_path / "c.zarr", ZVALUES, {"_FillValue": -999.0})
    points = pa.table({"lat": [10.0, 10.0, 11.0], "lon": [21.0, 20.0, 22.0]})  # a masked point, a plain one, a masked one
    field = next(iter(ZarrReader(store).with_locations(points)))
    assert nulls(field.get_data_with_locations().sort_by("lat")["value"]) != []
    got = field.get_data_with_locations(missing="file")["value"].to_pylist()
    assert -999.0 in got and None not in got
    assert ZarrReader(store).extract_points(points, missing=-1)["value"].null_count == 0
    shapes = {"a": {"type": "Polygon", "coordinates": [[[19.5, 9.5], [23.5, 9.5], [23.5, 12.5], [19.5, 12.5], [19.5, 9.5]]]}}
    reader = ZarrReader(store).with_shapes(shapes)
    assert next(iter(reader)).get_data_in_shapes()["value"].null_count == 3
    assert next(iter(reader)).get_data_in_shapes(missing=-1)["value"].null_count == 0
    assert ZarrReader(store).extract_shapes(shapes, missing="file")["value"].to_pylist().count(-999.0) == 3
    assert reader.to_table(missing=0)["value"].null_count == 0


# ---- TableReader ----------------------------------------------------------------------------------------------------------


def test_table_reader_modes():
    table = GribReader(str(GRIB)).to_table()
    n = table["Values"].null_count
    assert n > 0
    first = next(iter(TableReader(table)))
    assert first.get_data()["Values"].null_count > 0
    # a table has no marker: "file" is the same as "null"
    assert first.get_data(missing="file")["Values"].null_count == first.get_data()["Values"].null_count
    filled = first.get_data(missing=-2.0)["Values"]
    assert filled.null_count == 0 and -2.0 in filled.to_pylist()
    assert TableReader(table, missing=-2.0).to_table()["Values"].null_count == 0
    assert TableReader(table).to_table(missing=-2.0)["Values"].to_pylist().count(-2.0) == n
    assert TableReader(table, missing="file").to_table()["Values"].null_count == n
    with gta.settings(missing=-2.0):
        assert TableReader(table).to_table()["Values"].to_pylist().count(-2.0) == n
    with pytest.raises(ValueError, match="missing"):
        TableReader(table, missing="x")


def test_table_reader_locations_keep_unmatched_rows_null():
    grid = message().get_data()
    table = GribReader(str(GRIB)).to_table()
    points = sample_locations(grid)
    reader = TableReader(table).with_locations(points)
    base = next(iter(reader)).get_data_with_locations()
    got = next(iter(TableReader(table).with_locations(points))).get_data_with_locations(missing=-2.0)
    assert base["value"].null_count > 0 and got["value"].null_count == 0
