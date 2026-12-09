"""``ZarrReader.with_shapes`` / ``extract_shapes`` (docs/plans/shapes.md S5): the rows selected on the fixture stores
(regular lat/lon in both dimension orders, v3 sharded, curvilinear), the schema shared with GRIB, GRIB and Zarr giving
the same rows on the same grid, partial reads (only the blocks holding the selected points are fetched) and the once
per grid cache.
"""

import os
import random
from pathlib import Path

import pyarrow as pa
import pytest
from test_location_options import GRIB, Grid
from test_shapes_readers import NO_BOTH, box
from test_zarr_reader import STORES, open_store

from gribtoarrow import GribReader, ZarrReader, _core, shapes
from gribtoarrow.shapes import _reference_contains

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

GLOBAL_GRIB = Path(__file__).resolve().parent / "gep01.t00z.pgrb2a.0p50.f003"
STORE_NAMES = ["era5_like_v2", "wb2_like_lonlat_v2", "sharded_v3", "curvilinear_v2", "pm180_v3"]


def spec_for(reader):
    """Three shapes (two overlapping boxes and a triangle) placed relative to the grid of the first variable."""
    grid = reader._vars[0].grid
    lat, lon = grid.lat.to_pylist(), grid.lon.to_pylist()
    lo_lat, hi_lat, lo_lon, hi_lon = min(lat), max(lat), min(lon), max(lon)
    w, h = hi_lon - lo_lon, hi_lat - lo_lat
    return {
        "a": box(lo_lon + 0.2 * w, lo_lat + 0.2 * h, lo_lon + 0.6 * w, lo_lat + 0.6 * h),
        "b": box(lo_lon + 0.4 * w, lo_lat + 0.4 * h, lo_lon + 0.9 * w, lo_lat + 0.8 * h),
        "tri": {
            "type": "Polygon",
            "coordinates": [
                [
                    [lo_lon + 0.1 * w, lo_lat + 0.1 * h],
                    [lo_lon + 0.5 * w, lo_lat + 0.1 * h],
                    [lo_lon + 0.3 * w, lo_lat + 0.9 * h],
                    [lo_lon + 0.1 * w, lo_lat + 0.1 * h],
                ]
            ],
        },
    }


def members(table):
    return list(zip(table["shape_id"].to_pylist(), table["latitude"].to_pylist(), table["longitude"].to_pylist()))


# ---- membership and values on every kind of grid ---------------------------------------------------------------------


@pytest.mark.parametrize("stem", STORE_NAMES)
def test_members_equal_the_reference_and_values_equal_get_data(stem):
    reader = open_store(stem)
    spec = spec_for(reader)
    shape_set = shapes.read(spec)
    reader.with_shapes(spec, if_empty="skip")
    checked = 0
    for field in reader:
        data = field.get_data()
        lats, lons = data["Latitudes"].to_pylist(), data["Longitudes"].to_pylist()
        values = data["Values"].to_pylist()
        ref = _reference_contains(shape_set, lats, lons)
        points = ref["point_index"].to_pylist()
        table = field.get_data_in_shapes()
        assert points
        assert table["shape_id"].to_pylist() == ref["shape_id"].to_pylist()
        assert table["latitude"].to_pylist() == [lats[i] for i in points]
        assert table["longitude"].to_pylist() == [lons[i] for i in points]
        assert table["value"].to_pylist() == [values[i] for i in points]
        assert table["datetime"][0].as_py() == field.valid_time
        assert table["parameterId"].null_count == table.num_rows
        checked += 1
    assert checked >= 2


@pytest.mark.parametrize("stem", STORE_NAMES)
@pytest.mark.parametrize("cells", ["touched", "fraction"])
def test_cells_modes_on_every_grid(stem, cells):
    reader = open_store(stem)
    spec = spec_for(reader)
    centre = next(iter(open_store(stem).with_shapes(spec, if_empty="skip"))).get_data_in_shapes()
    table = next(iter(reader.with_shapes(spec, if_empty="skip", cells=cells))).get_data_in_shapes()
    assert set(members(centre)) <= set(members(table))
    assert table.num_rows >= centre.num_rows
    assert ("fraction" in table.schema.names) == (cells == "fraction")
    if cells == "fraction":
        assert table.schema.names[:3] == ["shape_id", "shape", "fraction"]
        assert all(0 < f <= 1 for f in table["fraction"].to_pylist())


def test_touched_on_a_curvilinear_grid_uses_the_cells_of_the_2d_layout():
    reader = open_store("curvilinear_v2")
    grid = reader._vars[0].grid
    spec = spec_for(reader)
    ref = shapes.contains(shapes.read(spec), grid.lat, grid.lon, cells="fraction", shape=grid.shape)
    table = next(iter(reader.with_shapes(spec, cells="fraction", if_empty="skip"))).get_data_in_shapes()
    assert table["shape_id"].to_pylist() == ref["shape_id"].to_pylist()
    assert table["fraction"].to_pylist() == ref["fraction"].to_pylist()


def test_rows_are_ordered_by_shape_then_grid_point_and_overlaps_repeat():
    reader = open_store("era5_like_v2").with_shapes(spec_for(open_store("era5_like_v2")), if_empty="skip")
    table = next(iter(reader)).get_data_in_shapes(longitudes="file")  # the order of the grid as stored
    ids = table["shape_id"].to_pylist()
    assert ids == sorted(ids)
    per_shape = {}
    for shape_id, lat, lon in members(table):
        per_shape.setdefault(shape_id, []).append((-lat, lon))  # the grid is latitude descending, then longitude
    for rows in per_shape.values():
        assert rows == sorted(rows)
    pairs = [(lat, lon) for _, lat, lon in members(table)]
    assert len(pairs) > len(set(pairs))  # a and b overlap


# ---- if_empty --------------------------------------------------------------------------------------------------------


def test_if_empty_nearest_and_skip():
    # a shape between the grid points of the 5 degree grid
    tiny = box(12.1, 41.1, 12.3, 41.3)
    inside = box(10.0, 40.0, 30.0, 60.0)
    spec = {"inside": inside, "tiny": tiny}
    nearest = next(iter(open_store("era5_like_v2").with_shapes(spec))).get_data_in_shapes()
    skipped = next(iter(open_store("era5_like_v2").with_shapes(spec, if_empty="skip"))).get_data_in_shapes()
    assert set(skipped["shape_id"].to_pylist()) == {0}
    assert nearest.num_rows == skipped.num_rows + 1
    ids = nearest["shape_id"].to_pylist()
    assert ids == sorted(ids) and ids.count(1) == 1
    row = ids.index(1)
    assert (nearest["latitude"][row].as_py(), nearest["longitude"][row].as_py()) == (40.0, 10.0)


def test_a_shape_outside_a_regional_grid_stays_empty():
    reader = open_store("curvilinear_v2")
    spec = {"in": spec_for(reader)["a"], "far": box(100.0, -10.0, 101.0, -9.0)}
    table = next(iter(reader.with_shapes(spec))).get_data_in_shapes()
    assert set(table["shape_id"].to_pylist()) == {0}


def test_no_point_at_all_gives_zero_rows_with_the_schema():
    reader = open_store("curvilinear_v2").with_shapes(box(100.0, -10.0, 101.0, -9.0), cells="fraction")
    table = next(iter(reader)).get_data_in_shapes()
    assert table.num_rows == 0
    assert table.schema.names[:3] == ["shape_id", "shape", "fraction"]
    assert table.schema.field("value").type == pa.float64()
    assert reader.to_table().num_rows == 0


# ---- schema and agreement with GRIB ----------------------------------------------------------------------------------


def test_schema_is_that_of_grib():
    props = {
        "type": "FeatureCollection",
        "features": [{"type": "Feature", "properties": {"name": "x", "n": 1}, "geometry": box(10.0, 40.0, 30.0, 60.0)}],
    }
    for cells in ("centre", "fraction"):
        want = next(iter(GribReader(GLOBAL_GRIB).with_shapes(props, properties=True, label="name", cells=cells))).get_data_in_shapes()
        for stem in ("era5_like_v2", "wb2_like_lonlat_v2", "sharded_v3", "curvilinear_v2"):
            reader = open_store(stem)
            local = {**props, "features": [{**props["features"][0], "geometry": spec_for(reader)["a"]}]}
            reader.with_shapes(local, properties=True, label="name", cells=cells)
            got = next(iter(reader)).get_data_in_shapes()
            assert [(f.name, f.type) for f in got.schema] == [(f.name, f.type) for f in want.schema], (stem, cells)


@pytest.fixture(scope="module", params=[0, 1])
def masked(request, tmp_path_factory):
    return Grid(tmp_path_factory.mktemp("masked"), request.param)


MASKED_SHAPES = {
    "north": box(0.0, 55.0, 20.0, 65.0),
    "overlap": box(10.0, 50.0, 30.0, 60.0),
    "hole": {
        "type": "Polygon",
        "coordinates": [
            [[-10.0, 35.0], [10.0, 35.0], [10.0, 50.0], [-10.0, 50.0], [-10.0, 35.0]],
            [[-5.0, 40.0], [5.0, 40.0], [5.0, 45.0], [-5.0, 45.0], [-5.0, 40.0]],
        ],
    },
    "tiny": box(30.1011, 45.1011, 30.1012, 45.1012),
    "far": box(100.0, -10.0, 101.0, -9.0),
}


@pytest.mark.parametrize("cells", ["centre", "touched", "fraction"])
@pytest.mark.parametrize("if_empty", ["nearest", "skip"])
def test_grib_and_zarr_agree_on_the_same_grid(masked, cells, if_empty):
    grib = GribReader(str(GRIB)).with_shapes(MASKED_SHAPES, cells=cells, if_empty=if_empty)
    want = list(grib)[masked.index].get_data_in_shapes()
    zarr = ZarrReader(masked.zarr).with_shapes(MASKED_SHAPES, cells=cells, if_empty=if_empty)
    got = next(iter(zarr)).get_data_in_shapes()
    assert got.num_rows == want.num_rows > 0
    assert got.schema.names == want.schema.names
    for name in ("shape_id", "shape", "latitude", "longitude", "value", *(["fraction"] if cells == "fraction" else [])):
        assert got[name].to_pylist() == want[name].to_pylist(), name
    assert want["value"].null_count > 0  # the mask is part of the comparison
    if if_empty == "nearest":
        assert 3 in set(got["shape_id"].to_pylist())
    assert 4 not in set(got["shape_id"].to_pylist())


def test_grib_and_zarr_agree_on_a_global_regular_grid(tmp_path):
    from test_location_options import _write_zarr

    message = next(iter(GribReader(GLOBAL_GRIB)))
    data = message.get_data(longitudes="file").to_pydict()  # the axes as the GRIB stores them (0..359.5)
    ni = message.try_get_key("Ni")
    root = _write_zarr(tmp_path / "global.zarr", data["Latitudes"][::ni], data["Longitudes"][:ni], data["Values"], 6371229.0)
    spec = {
        "europe": box(-10.0, 35.0, 30.0, 60.0),
        "seam": {"type": "Polygon", "coordinates": [[[170.0, -20.0], [-170.0, -20.0], [-170.0, 10.0], [170.0, 10.0], [170.0, -20.0]]]},
        "tiny": box(10.01, 10.01, 10.02, 10.02),
    }
    for cells in ("centre", "fraction"):
        want = next(iter(GribReader(GLOBAL_GRIB).with_shapes(spec, cells=cells))).get_data_in_shapes()
        got = next(iter(ZarrReader(root).with_shapes(spec, cells=cells))).get_data_in_shapes()
        assert got.num_rows == want.num_rows > 0
        for name in want.schema.names:
            if name in ("parameterId", "modelNo", "forecast_date", "datetime"):
                continue
            assert got[name].to_pylist() == want[name].to_pylist(), (cells, name)


# ---- readers -------------------------------------------------------------------------------------------------------


def test_mutual_exclusion_with_locations_in_both_orders():
    locations = pa.table({"lat": [10.0], "lon": [20.0]})
    shaped = open_store("era5_like_v2").with_shapes(box(10.0, 40.0, 30.0, 60.0))
    with pytest.raises(ValueError) as e:
        shaped.with_locations(locations)
    assert str(e.value) == NO_BOTH
    located = open_store("era5_like_v2").with_locations(locations)
    with pytest.raises(ValueError) as e:
        located.with_shapes(box(10.0, 40.0, 30.0, 60.0))
    assert str(e.value) == NO_BOTH
    assert located.to_table().num_rows > 0


def test_option_errors():
    reader = open_store("era5_like_v2")
    with pytest.raises(ValueError, match="^if_empty must be 'nearest' or 'skip'$"):
        reader.with_shapes(box(0, 0, 1, 1), if_empty="x")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="^cells must be 'centre', 'touched' or 'fraction'$"):
        reader.with_shapes(box(0, 0, 1, 1), cells="x")  # type: ignore[arg-type]
    with pytest.raises(Exception, match="No shapes"):
        next(iter(open_store("era5_like_v2"))).get_data_in_shapes()


def test_to_table_columns_and_worker_counts_and_parquet(tmp_path):
    reader = open_store("era5_like_v2")
    spec = spec_for(reader)
    reader.with_shapes(spec, properties=False)
    one = reader.to_table(max_workers=1)
    four = open_store("era5_like_v2").with_shapes(spec).to_table(max_workers=4)
    assert one.equals(four) and one.num_rows > 0
    assert one.schema.names[:6] == ["message_id", "shortName", "step", "startStep", "level", "typeOfLevel"]
    assert {"shape_id", "shape", "latitude", "longitude", "value"} <= set(one.schema.names)
    assert reader.to_table(with_locations=False).num_rows == 8 * 72 * 37
    reader.to_parquet(tmp_path / "out", single_file=True)
    assert os.path.exists(tmp_path / "out")


def test_the_lookup_is_built_once_per_grid():
    reader = open_store("era5_like_v2").with_shapes(spec_for(open_store("era5_like_v2")))
    reader.to_table(max_workers=4)  # 8 fields, 2 variables, one grid
    assert reader.location_cache_info() == {"grids": 1, "builds": 1}
    reader.to_table(max_workers=1)
    assert reader.location_cache_info()["builds"] == 1
    reader.with_shapes(spec_for(reader))
    assert reader.location_cache_info() == {"grids": 0, "builds": 1}
    reader.to_table()
    assert reader.location_cache_info() == {"grids": 1, "builds": 2}


# ---- extract_shapes and partial reads ----------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", ["era5_like_v2", "era5_blocks_v2", "sharded_v3", "sharded_blocks_v3", "wb2_like_lonlat_v2", "curvilinear_v2"])
@pytest.mark.parametrize("cells", ["centre", "fraction"])
def test_extract_shapes_equals_with_shapes_to_table(stem, cells):
    spec = spec_for(open_store(stem))
    got = open_store(stem).extract_shapes(spec, cells=cells)
    want = open_store(stem).with_shapes(spec, cells=cells).to_table(max_workers=1)
    assert got.schema.equals(want.schema)
    assert got.equals(want)
    assert got.num_rows > 0


def test_extract_shapes_selection_variables_and_the_reader_is_unchanged():
    stem = "era5_blocks_v2"
    spec = spec_for(open_store(stem))
    reader = open_store(stem)
    when = reader._vars[1].coords[0].value(1)
    got = reader.extract_shapes(spec, variables=["temperature"], valid_time=when, level=500)
    want = open_store(stem).with_shapes(spec).where(variable="temperature", valid_time=when, level=500).to_table(max_workers=1)
    assert got.equals(want) and got.num_rows > 0
    assert set(got.column("shortName").to_pylist()) == {"temperature"}
    assert reader._shapes is None and reader._locations is None
    with pytest.raises(KeyError):
        open_store(stem).extract_shapes(spec, variables="nope")
    # also on a reader which has locations
    located = open_store(stem).with_locations(pa.table({"lat": [10.0], "lon": [20.0]}))
    assert located.extract_shapes(spec, variables="temperature", valid_time=when, level=500).num_rows > 0
    assert located._shapes is None and located._locations is not None
    shaped = open_store(stem).with_shapes(spec)
    points = shaped.extract_points(pa.table({"lat": [10.0], "lon": [20.0]}), variables="temperature", valid_time=when, level=500)
    assert points.num_rows == 1 and "distance" in points.schema.names and shaped._shapes is not None


def test_extract_shapes_with_properties_and_labels():
    geojson = {
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"name": "A", "n": 1}, "geometry": box(10.0, 40.0, 30.0, 60.0)},
            {"type": "Feature", "properties": {"name": "B", "n": 2}, "geometry": box(100.0, 10.0, 130.0, 30.0)},
        ],
    }
    got = open_store("era5_like_v2").extract_shapes(geojson, label="name", properties=["n"], valid_time=open_store("era5_like_v2")._vars[0].coords[0].value(0))
    assert {"A", "B"} == set(got["shape"].to_pylist())
    assert set(got["n"].to_pylist()) == {1, 2}


def whole_chunk_bytes(stem, path):
    return os.path.getsize(STORES / f"{stem}.zarr" / path)


def test_a_small_shape_reads_less_than_the_whole_chunk():
    stem = "era5_blocks_v2"
    chunk = whole_chunk_bytes(stem, "temperature/0.0.0.0")
    small = box(118.0, 42.0, 128.0, 52.0)  # four grid points of the 5 degree grid
    reader = open_store(stem)
    var = reader._vars[1]
    kwargs = {"variables": "temperature", "valid_time": var.coords[0].value(0), "level": reader._level_values(var)[0]}
    reader.store.stats.reset()
    table = reader.extract_shapes(small, if_empty="skip", **kwargs)
    assert table.num_rows == 4
    stats = reader.store.stats
    assert stats.requests == 2  # one header probe + one block range
    assert stats.bytes < chunk / 2, (stats.bytes, chunk)

    whole = open_store(stem, partial_threshold=0)
    whole.store.stats.reset()
    again = whole.extract_shapes(small, if_empty="skip", **kwargs)
    assert whole.store.stats.requests == 1 and whole.store.stats.bytes == chunk
    assert again.equals(table)
    assert stats.bytes < whole.store.stats.bytes / 2

    # the same through with_shapes + get_data_in_shapes of one field
    reader2 = open_store(stem).with_shapes(small, if_empty="skip").where(**{k: v for k, v in kwargs.items() if k != "variables"}, variable="temperature")
    reader2.store.stats.reset()
    field = next(iter(reader2))
    assert field.get_data_in_shapes().num_rows == 4
    assert reader2.store.stats.bytes < chunk / 2


def test_a_shape_covering_everything_still_reads_the_chunks():
    stem = "era5_blocks_v2"
    reader = open_store(stem)
    everything = box(-180.0, -90.0, 360.0, 90.0)
    got = reader.extract_shapes(everything, variables="2m_temperature", valid_time=reader._vars[0].coords[0].value(0), if_empty="skip")
    assert got.num_rows == 37 * 72
    plain = open_store(stem).where(variable="2m_temperature", valid_time=reader._vars[0].coords[0].value(0)).to_table(max_workers=1)
    assert got["value"].to_pylist() == plain["Values"].to_pylist()


def test_random_shapes_agree_with_the_reference_on_the_sharded_store():
    rng = random.Random(3)
    reader = open_store("sharded_blocks_v3")
    spec = {}
    for i in range(8):
        lon0, lat0 = rng.uniform(0, 300), rng.uniform(-80, 60)
        spec[f"s{i}"] = box(lon0, lat0, lon0 + rng.uniform(1, 40), lat0 + rng.uniform(1, 25))
    shape_set = shapes.read(spec)
    reader.with_shapes(spec, if_empty="skip")
    field = next(iter(reader))
    data = field.get_data()
    lats, lons = data["Latitudes"].to_pylist(), data["Longitudes"].to_pylist()
    ref = _reference_contains(shape_set, lats, lons)
    table = field.get_data_in_shapes()
    assert table["shape_id"].to_pylist() == ref["shape_id"].to_pylist()
    assert table["value"].to_pylist() == [data["Values"][i].as_py() for i in ref["point_index"].to_pylist()]
