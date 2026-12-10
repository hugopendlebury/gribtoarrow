"""The longitudes of the output: normalised into [-180, 180) by default, as the file stores them, or both."""

import json
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from test_zarr_reader import open_store

import gribtoarrow
from gribtoarrow import GribReader, ZarrReader, normalise_lonlat

GLOBAL = str(Path(__file__).parent / "gep01.t00z.pgrb2a.0p50.f003")  # GRIB2, 0..359.5


def _locations():
    return pa.table(
        {"lat": [51.5, 10.0, -33.9, 40.7], "lon": [-0.1, 359.8, 151.2, -74.0], "name": ["a", "b", "c", "d"]}
    )


def _message(reader=None):
    return next(iter(reader or GribReader(GLOBAL)))


def _in_range(column):
    lons = pc.drop_null(column)
    return pc.min(lons).as_py() >= -180.0 and pc.max(lons).as_py() < 180.0


def _normalised(column):
    return normalise_lonlat(column, column, invalid_lat="null")[1]


@pytest.fixture(autouse=True)
def _default_setting():
    gribtoarrow.set_longitudes("normalised")
    yield
    gribtoarrow.set_longitudes("normalised")


# ---- whole grid -----------------------------------------------------------------------------------------------------


def test_grid_longitudes_are_normalised_by_default_and_the_file_ones_on_request():
    message = _message()
    raw = message.get_data(longitudes="file")
    assert pc.max(raw["Longitudes"]).as_py() > 180.0  # the file is 0..360
    out = message.get_data()
    assert _in_range(out["Longitudes"])
    assert out["Longitudes"].to_pylist() == _normalised(raw["Longitudes"]).to_pylist()
    # only the longitude changes: latitudes, values and the order of the rows are those of the file
    assert out["Latitudes"].equals(raw["Latitudes"]) and out["Values"].equals(raw["Values"])
    assert out.column_names == raw.column_names


def test_both_adds_the_file_longitude_after_the_normalised_one():
    message = _message()
    both = message.get_data(longitudes="both")
    i = both.column_names.index("Longitudes")
    assert both.column_names[i + 1] == "FileLongitudes"
    assert both["FileLongitudes"].equals(message.get_data(longitudes="file")["Longitudes"])
    assert both["Longitudes"].equals(message.get_data()["Longitudes"])
    v1 = message.get_data(longitudes="both", names="v1")
    assert v1.column_names[v1.column_names.index("longitude") + 1] == "file_longitude"


def test_a_file_already_in_range_is_unchanged():
    message = _message(GribReader(str(Path(__file__).parent / "norway.grb")))
    assert message.get_data()["Longitudes"].equals(message.get_data(longitudes="file")["Longitudes"])


def _address(column):
    return column.chunk(0).buffers()[1].address


def test_the_normalised_grid_is_computed_once_per_grid():
    reader = GribReader(GLOBAL)
    first, second = (m.get_data()["Longitudes"] for m, _ in zip(reader, range(2)))
    assert _address(first) == _address(second)


def test_a_grid_already_in_range_shares_the_stored_longitudes():
    # nothing to change: the normalised longitudes are the stored array itself, no copy
    message = _message(GribReader(str(Path(__file__).parent / "missing_values.grib")))  # 39,377 points, -13..45
    assert _address(message.get_data()["Longitudes"]) == _address(message.get_data(longitudes="file")["Longitudes"])


def test_the_normalised_grid_is_freed_with_its_reader():
    # the normalised longitudes live with the reader's grid: once the reader and the tables are gone, the column's
    # address no longer leads to them (it used to stay in a process wide cache of 8 grids)
    reader = GribReader(GLOBAL)
    raw = _message(reader).get_data(longitudes="file")["Longitudes"].chunk(0)
    address, length = raw.buffers()[1].address, len(raw)
    assert gribtoarrow._core._gridNormalisedLongitudes(address, length) is not None
    del reader, raw
    assert gribtoarrow._core._gridNormalisedLongitudes(address, length) is None


def test_grids_evicted_by_the_byte_budget_are_rebuilt():
    # three grids alternate in this file; with a budget of 1 byte only the newest geometry is kept, so the others
    # are rebuilt from their messages over and over: the output is the same
    path = str(Path(__file__).parent / "multi_version_multi_grids.grib")
    expected = [(m.get_data(), m.get_data(longitudes="file")) for m in GribReader(path)]
    budget = gribtoarrow._core._gridGeometryBudget()
    gribtoarrow._core._setGridGeometryBudget(1)
    try:
        got = [(m.get_data(), m.get_data(longitudes="file")) for m in GribReader(path)]
    finally:
        gribtoarrow._core._setGridGeometryBudget(budget)
    assert len(got) == len(expected) > 2
    for (a, a_file), (b, b_file) in zip(expected, got):
        assert a.equals(b) and a_file.equals(b_file)


# ---- locations and shapes -------------------------------------------------------------------------------------------


def test_locations_report_the_normalised_grid_point_and_the_lookup_is_unchanged():
    message = _message(GribReader(GLOBAL).with_locations(_locations()))
    raw = message.get_data_with_locations(longitudes="file")
    out = message.get_data_with_locations()
    assert _in_range(out["nearestlongitude"])
    assert out["nearestlongitude"].to_pylist() == _normalised(raw["nearestlongitude"]).to_pylist()
    for name in ("name", "lat", "lon", "distance", "nearestlatitude", "value"):  # the locations are passed through
        assert out[name].equals(raw[name]), name
    assert raw["lon"].to_pylist() == [-0.1, 359.8, 151.2, -74.0]
    both = message.get_data_with_locations(longitudes="both")
    assert both.column_names[both.column_names.index("nearestlongitude") + 1] == "nearestfilelongitude"
    assert both["nearestfilelongitude"].equals(raw["nearestlongitude"])
    v1 = message.get_data_with_locations(longitudes="both", names="v1")
    assert v1.column_names[v1.column_names.index("longitude") + 1] == "file_longitude"


def test_neighbours_are_normalised_too():
    message = _message(GribReader(GLOBAL).with_locations(_locations(), neighbours=4))
    assert _in_range(message.get_data_with_locations()["nearestlongitude"])


def test_shapes_report_the_normalised_grid_point():
    spec = {"seam": {"type": "Polygon", "coordinates": [[[170, -5], [-170, -5], [-170, 5], [170, 5], [170, -5]]]}}
    message = _message(GribReader(GLOBAL).with_shapes(spec))
    raw = message.get_data_in_shapes(longitudes="file")
    out = message.get_data_in_shapes()
    assert raw.num_rows > 0 and pc.max(raw["longitude"]).as_py() > 180.0
    assert _in_range(out["longitude"])
    assert out["longitude"].to_pylist() == _normalised(raw["longitude"]).to_pylist()
    assert out["value"].equals(raw["value"])
    both = message.get_data_in_shapes(longitudes="both")
    assert both.column_names[both.column_names.index("longitude") + 1] == "file_longitude"


def test_both_refuses_a_column_of_yours_with_the_name_of_the_file_column():
    locations = _locations().append_column("nearestfilelongitude", pa.array([1.0, 2.0, 3.0, 4.0]))
    message = _message(GribReader(GLOBAL).with_locations(locations))
    with pytest.raises(ValueError, match="nearestfilelongitude"):
        message.get_data_with_locations(longitudes="both")
    assert message.get_data_with_locations()["nearestfilelongitude"].to_pylist() == [1.0, 2.0, 3.0, 4.0]


# ---- the setting ----------------------------------------------------------------------------------------------------


def test_the_process_setting_and_the_context_manager():
    message = _message()
    assert gribtoarrow.get_longitudes() == "normalised"
    gribtoarrow.set_longitudes("file")
    assert pc.max(message.get_data()["Longitudes"]).as_py() > 180.0
    assert pc.max(pa.table(message)["Longitudes"]).as_py() > 180.0  # the Arrow stream follows the setting
    assert _in_range(message.get_data(longitudes="normalised")["Longitudes"])  # the argument wins
    with gribtoarrow.longitudes("both"):
        assert "FileLongitudes" in pa.table(message).column_names
    assert gribtoarrow.get_longitudes() == "file"
    gribtoarrow.set_longitudes("normalised")
    assert _in_range(pa.table(message)["Longitudes"])


@pytest.mark.parametrize("bad", ["raw", "0..360", None])
def test_an_unknown_setting_raises(bad):
    with pytest.raises(ValueError, match="longitudes must be"):
        gribtoarrow.set_longitudes(bad)
    if bad is not None:
        with pytest.raises(ValueError, match="longitudes must be"):
            _message().get_data(longitudes=bad)


# ---- to_table / to_parquet ------------------------------------------------------------------------------------------


def test_to_table_and_to_parquet(tmp_path):
    table = GribReader(GLOBAL).to_table()
    assert _in_range(table["Longitudes"])
    both = GribReader(GLOBAL).to_table(longitudes="both", names="v1")
    assert {"longitude", "file_longitude"} <= set(both.column_names)
    GribReader(GLOBAL).to_parquet(tmp_path / "long", single_file=True)
    written = pq.read_table(tmp_path / "long")  # single_file writes the file at the path
    assert _in_range(written["Longitudes"])
    GribReader(GLOBAL).to_parquet(tmp_path / "norm", layout="normalized", longitudes="both")
    grid = pq.read_table(next((tmp_path / "norm" / "grid").rglob("*.parquet")))
    assert _in_range(grid["Longitudes"]) and pc.max(grid["FileLongitudes"]).as_py() > 180.0


def test_geometry_is_normalised_whatever_the_setting():
    table = GribReader(GLOBAL).to_table(geometry="point", longitudes="file")
    xs = pc.struct_field(table["geometry"], 0)
    assert _in_range(xs) and pc.max(table["Longitudes"]).as_py() > 180.0


# ---- Zarr -----------------------------------------------------------------------------------------------------------


def test_zarr_outputs_are_normalised():
    field = next(iter(open_store("era5_like_v2")))  # 0..355
    raw = field.get_data(longitudes="file")
    assert pc.max(raw["Longitudes"]).as_py() > 180.0
    assert _in_range(field.get_data()["Longitudes"])
    reader = open_store("era5_like_v2")
    points = reader.extract_points(_locations())
    assert _in_range(points["nearestlongitude"])
    assert reader.extract_points(_locations(), longitudes="file")["value"].equals(points["value"])


def test_zarr_normalises_a_grid_once_and_frees_it_with_the_reader(tmp_path):
    import gc
    import weakref

    lat = [float(v) for v in range(-80, 80)]  # 160 x 72 = 11,520 points: enough to be shared
    root = _store(tmp_path / "s.zarr", lat, {"units": "degrees_north", "standard_name": "latitude"},
                  lon=[float(v) for v in range(0, 360, 5)])  # fmt: skip
    reader = ZarrReader(str(root))
    first, second = (f.get_data()["Longitudes"] for f in [next(iter(reader)), next(iter(reader))])
    assert _in_range(first) and _address(first) == _address(second)
    assert first.to_pylist() == _normalised(next(iter(reader)).get_data(longitudes="file")["Longitudes"]).to_pylist()
    shared = weakref.ref(reader._grids[next(iter(reader._grids))].shared_lon)
    del reader, first, second
    gc.collect()
    assert shared() is None


def _store(root: Path, lat, lat_attrs, lat_name="latitude", lon=(0.0, 90.0, 180.0, 270.0)):
    """A v2 store with a 1-D latitude (``lat_name``, ``lat_attrs``), longitude 0, 90, 180, 270 and a variable ``t``."""
    lon = list(lon)
    root.mkdir(parents=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))

    def array(name, data, dims, attrs, shape):
        (root / name).mkdir()
        meta = {"shape": shape, "chunks": shape, "dtype": "<f8", "fill_value": "NaN", "order": "C", "filters": None,
                "dimension_separator": ".", "compressor": None, "zarr_format": 2}
        (root / name / ".zarray").write_text(json.dumps(meta))
        (root / name / ".zattrs").write_text(json.dumps({**attrs, "_ARRAY_DIMENSIONS": dims}))
        (root / name / ".".join("0" * len(shape))).write_bytes(struct.pack(f"<{len(data)}d", *data))

    array(lat_name, lat, [lat_name], lat_attrs, [len(lat)])
    array("longitude", lon, ["longitude"], {"units": "degrees_east", "standard_name": "longitude"}, [len(lon)])
    array("t", [float(i) for i in range(len(lat) * len(lon))], [lat_name, "longitude"], {"units": "K"},
          [len(lat), len(lon)])
    return root


@pytest.mark.parametrize(
    "lat, attrs, name, match",
    [
        ([0.5, 1.0, 1.5], {"units": "radians", "standard_name": "latitude"}, "latitude", "radians"),
        ([0.0, 30.0, 60.0], {"units": "degrees_north", "long_name": "colatitude"}, "lat", "colatitude"),
        ([-10.0, 0.0, 10.0], {"units": "degrees_north", "standard_name": "grid_latitude"}, "lat", "rotated pole"),
        ([0.0, 90.0, 180.0], {"units": "degrees_north"}, "lat", r"outside \[-90, 90\]"),
    ],
)
def test_a_zarr_latitude_that_is_not_one_raises(tmp_path, lat, attrs, name, match):
    root = _store(tmp_path / "s.zarr", lat, attrs, name)
    with pytest.raises(ValueError, match=match) as info:
        next(iter(ZarrReader(str(root)))).get_data()
    assert "coords=" in str(info.value)


def test_coords_replace_a_latitude_that_is_not_one(tmp_path):
    root = _store(tmp_path / "s.zarr", [0.0, 90.0, 180.0], {"units": "degrees_north", "long_name": "colatitude"}, "lat")
    lat = [90.0 - c for c in (0.0, 90.0, 180.0) for _ in range(4)]
    lon = [0.0, 90.0, 180.0, 270.0] * 3
    data = next(iter(ZarrReader(str(root), coords={"latitude": lat, "longitude": lon}))).get_data()
    assert data["Latitudes"].to_pylist() == lat
    assert data["Longitudes"].to_pylist() == [0.0, 90.0, -180.0, -90.0] * 3
    assert data["Values"].to_pylist() == [float(i) for i in range(12)]
    with pytest.raises(ValueError, match="coords has 3 latitudes"):
        next(iter(ZarrReader(str(root), coords={"latitude": [0.0] * 3, "longitude": [0.0] * 3}))).get_data()
    with pytest.raises(ValueError, match=r"outside \[-90, 90\]"):
        ZarrReader(str(root), coords={"latitude": [100.0] * 12, "longitude": lon})


def test_a_cf_latitude_store_is_accepted(tmp_path):
    root = _store(tmp_path / "s.zarr", [-90.0, 0.0, 90.0], {"units": "degrees_north", "standard_name": "latitude"})
    assert next(iter(ZarrReader(str(root)))).get_data().num_rows == 12
