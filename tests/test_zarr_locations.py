"""Locations on Zarr (`ZarrReader.with_locations`, `ZarrField.get_data_with_locations`): the nearest grid points against
brute force on every fixture store, the in-domain rules, the schema of GRIB's `get_data_with_locations`, and the caching."""

import math
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from test_zarr_reader import ALL, open_store

from gribtoarrow import GribReader, _core
from gribtoarrow import _zarr_locations as zl

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

RADIUS = 6371.229


def eccodes_distance(lat1, lon1, lat2, lon2, radius=RADIUS):
    """The spherical law of cosines of eccodes, written independently of the code under test."""
    lon1 = lon1 % 360.0
    if lat1 == lat2 and lon1 == lon2:
        return 0.0
    r = math.pi / 180.0
    a = math.sin(lat1 * r) * math.sin(lat2 * r) + math.cos(lat1 * r) * math.cos(lat2 * r) * math.cos((lon2 - lon1) * r)
    return radius * math.acos(max(-1.0, min(1.0, a)))


def brute(lats, lons, qlat, qlon, radius=RADIUS):
    best = math.inf
    for la, lo in zip(lats, lons):
        if la is None or lo is None or math.isnan(la) or math.isnan(lo):
            continue
        best = min(best, eccodes_distance(qlat, qlon, la, lo, radius))
    return best


def random_locations(rng, n=150):
    """Random points all over the globe, plus the seam, the poles and the corners; some out of the domain of any grid."""
    lat = [rng.uniform(-90, 90) for _ in range(n)]
    lon = [rng.uniform(-180, 360) for _ in range(n)]
    lat += [90.0, -90.0, 89.99, -89.99, 0.0, 0.0, 10.0, 10.0, 50.0, 50.0, 0.1, -0.1, 45.0, 45.0, 20.0, 52.5]
    lon += [0.0, 10.0, 359.9, 123.0, 359.9, -0.1, 359.999, -179.99, 179.99, -180.0, 360.0, 0.0, 180.0, -180.0, 0.5, 5.0]
    return pa.table({"lat": lat, "lon": lon, "name": [f"p{i}" for i in range(len(lat))]})


def grid_of(reader):
    return reader._vars[0].grid


def expected_inside_box(axes, qlat, qlon):
    """The bounding box rule of GRIB's regular grids, restated from the coordinates of the axes."""
    lat, lon = axes.lat.to_pylist(), axes.lon.to_pylist()
    if not (min(lat[0], lat[-1]) <= qlat <= max(lat[0], lat[-1])):
        return False
    dx = abs(lon[1] - lon[0]) if len(lon) > 1 else 0.0
    span = (lon[0] - lon[-1]) if lon[-1] < lon[0] else (lon[-1] - lon[0])
    if span >= 359.0 or span + dx >= 359.999:
        return True

    def std(x):
        if x > 180 or x < -180:
            x = math.fmod(x, 360.0)
            x = x - 360 if x > 180 else x + 360 if x < -180 else x
        return x

    low, high = (lon[-1], lon[0]) if lon[-1] < lon[0] else (lon[0], lon[-1])
    low, high = (low - 360 if low > 180 else low), (high - 360 if high > 180 else high)
    q = std(qlon)
    return (q >= low or q <= high) if low > high else (low <= q <= high)


def check_against_brute(reader, locations, field=None, radius=RADIUS):
    reader.with_locations(locations)
    field = field or next(iter(reader))
    out = field.get_data_with_locations(longitudes="file")  # compared with the coordinates as stored
    grid = grid_of(reader)
    lats, lons = grid.lat.to_pylist(), grid.lon.to_pylist()
    data = field.get_data()
    names = locations.column("name").to_pylist()
    qlat, qlon = locations.column("lat").to_pylist(), locations.column("lon").to_pylist()
    got = {name: row for name, row in zip(out.column("name").to_pylist(), out.to_pylist())}
    assert len(got) == out.num_rows  # one row per location
    spacing = None
    for name, la, lo in zip(names, qlat, qlon):
        best = brute(lats, lons, la, lo, radius)
        if grid.axes is not None:
            inside = expected_inside_box(grid.axes, la, lo) and -90 <= la <= 90
            assert (name in got) == inside, (name, la, lo)
        if name not in got:
            continue
        row = got[name]
        assert row["distance"] == pytest.approx(best, abs=1e-6), (name, la, lo)
        # the reported point is a grid point at that distance, and its value is the field's value there
        assert eccodes_distance(la, lo, row["nearestlatitude"], row["nearestlongitude"], radius) == pytest.approx(best, abs=1e-6)
        hits = [
            i
            for i, (a, b) in enumerate(zip(lats, lons))
            if a == row["nearestlatitude"] and b == row["nearestlongitude"]
        ]
        assert hits
        assert any(data.column("Values")[i].as_py() == row["value"] for i in hits)
        spacing = best if spacing is None else max(spacing, best)
    return out


# ---------------------------------------------------------------------------------------------------------------------
# nearest points


@pytest.mark.parametrize("stem", ["era5_like_v2", "wb2_like_lonlat_v2", "pm180_v3", "sharded_v3", "packed_int16_v2"])
def test_regular_grids_match_brute_force(stem):
    reader = open_store(stem)
    assert grid_of(reader).axes is not None
    rng = random.Random(stem)
    locations = random_locations(rng)
    axes = grid_of(reader).axes
    lat, lon = axes.lat.to_pylist(), axes.lon.to_pylist()
    extra = 60  # random points in (and a little beyond) the box of the grid, where a regional grid has its domain
    pts = [(rng.uniform(min(lat) - 1, max(lat) + 1), rng.uniform(min(lon) - 1, max(lon) + 1)) for _ in range(extra)]
    locations = pa.table(
        {
            "lat": locations.column("lat").to_pylist() + [p[0] for p in pts],
            "lon": locations.column("lon").to_pylist() + [p[1] for p in pts],
            "name": [f"p{i}" for i in range(locations.num_rows + extra)],
        }
    )
    out = check_against_brute(reader, locations)
    assert out.num_rows > 20


def test_regular_grid_orders_and_conventions():
    # descending latitude + 0..355 (era5_like), ascending latitude + (lon, lat) order (wb2), -180..175 (pm180)
    era5 = grid_of(open_store("era5_like_v2")).axes
    assert era5 is not None and era5.lat_major and era5.lat[0].as_py() > era5.lat[1].as_py() and era5.lon[0].as_py() == 0
    wb2 = grid_of(open_store("wb2_like_lonlat_v2")).axes
    assert wb2 is not None and not wb2.lat_major and wb2.lat[0].as_py() < wb2.lat[1].as_py()
    pm = grid_of(open_store("pm180_v3")).axes
    assert pm is not None and pm.lon[0].as_py() == -180 and pm.lat[0].as_py() < pm.lat[1].as_py()


@pytest.mark.parametrize("stem", ["curvilinear_v2", "hrrr_like_nested_v2"])
def test_curvilinear_grids_match_brute_force(stem):
    reader = open_store(stem)
    grid = grid_of(reader)
    assert grid.axes is None and len(grid.shape) == 2
    lats, lons = grid.lat.to_pylist(), grid.lon.to_pylist()
    rng = random.Random(7)
    # inside: grid points and points a little off them; outside: far away
    la, lo = [], []
    for i in rng.sample(range(len(lats)), 40):
        la.append(lats[i] + rng.uniform(-0.01, 0.01))
        lo.append(lons[i] + rng.uniform(-0.01, 0.01))
    far = [(0.0, 0.0), (-45.0, 100.0), (89.0, 10.0), (lats[0] + 3, lons[0]), (lats[-1] - 3, lons[-1] + 3)]
    la += [p[0] for p in far]
    lo += [p[1] for p in far]
    locations = pa.table({"lat": la, "lon": lo, "name": [f"p{i}" for i in range(len(la))]})
    out = check_against_brute(reader, locations)
    kept = set(out.column("name").to_pylist())
    assert all(f"p{i}" in kept for i in range(40))
    assert not kept & {f"p{40 + i}" for i in range(len(far))}


def test_curvilinear_domain_edge_is_the_gribs_tolerance():
    # 0.75 * sqrt(dx^2 + dy^2) with the median spacing, like GRIB's lambert rule
    reader = open_store("curvilinear_v2")
    grid = grid_of(reader)
    dx = eccodes_distance(grid.lat[0].as_py(), grid.lon[0].as_py(), grid.lat[1].as_py(), grid.lon[1].as_py())
    nx = grid.shape[1]
    dy = eccodes_distance(grid.lat[0].as_py(), grid.lon[0].as_py(), grid.lat[nx].as_py(), grid.lon[nx].as_py())
    tolerance = zl._neighbour_tolerance(grid.lat, grid.lon, grid.shape, RADIUS)
    assert tolerance == pytest.approx(0.75 * math.hypot(dx, dy), rel=0.02)


def test_forced_tree_equals_arithmetic():
    rng = random.Random(3)
    for stem in ("era5_like_v2", "wb2_like_lonlat_v2", "pm180_v3", "packed_int16_v2"):
        grid = grid_of(open_store(stem))
        locations = random_locations(rng)
        args = (grid.lat, grid.lon, grid.shape, grid.axes, RADIUS, locations.column("lat").combine_chunks(), locations.column("lon").combine_chunks())
        fast, tree = zl.find_nearest(*args), zl.find_nearest(*args, force_tree=True)
        assert fast.rows.to_pylist() == tree.rows.to_pylist()
        assert pc.all(pc.less(pc.abs(pc.subtract(fast.distance, tree.distance)), 1e-6)).as_py()


def test_uniform_detection_and_irregular_axes_use_the_tree():
    assert zl.is_uniform(pa.array([90.0, 89.75, 89.5, 89.25]))
    assert zl.is_uniform(pa.array([0.0, 0.1, 0.2, 0.30000001], pa.float32()))
    assert not zl.is_uniform(pa.array([0.0, 1.0, 3.0, 4.0]))
    assert not zl.is_uniform(pa.array([0.0, 1.0, 1.0, 2.0]))
    rng = random.Random(5)
    lat = pa.array([-60.0, -20.0, -1.0, 7.0, 40.0, 80.0])  # a gaussian like axis
    lon = pa.array([0.0, 60.0, 120.0, 180.0, 240.0, 300.0])
    axes = zl.GridAxes(lat, lon, True)
    flat_lat = pa.array([a for a in lat.to_pylist() for _ in lon], pa.float64())
    flat_lon = pa.array([b for _ in lat for b in lon.to_pylist()], pa.float64())
    qlat = pa.array([rng.uniform(-60, 80) for _ in range(100)] + [85.0, -70.0])
    qlon = pa.array([rng.uniform(-180, 360) for _ in range(100)] + [10.0, 10.0])
    hits = zl.find_nearest(flat_lat, flat_lon, (6, 6), axes, RADIUS, qlat, qlon)
    assert len(hits.rows) == 100  # the latitudes beyond the axis are outside (the bounding box)
    for r, d in zip(hits.rows.to_pylist(), hits.distance.to_pylist()):
        assert d == pytest.approx(brute(flat_lat.to_pylist(), flat_lon.to_pylist(), qlat[r].as_py(), qlon[r].as_py()), abs=1e-6)


def test_seam_poles_and_ties():
    reader = open_store("era5_like_v2")  # lat 90..-90 and lon 0..355 in 5 degree steps
    locations = pa.table(
        {
            "lat": [10.0, 10.0, 10.0, 10.0, 90.0, -90.0, 89.99, 0.0],
            "lon": [359.9, -0.1, 357.4, 357.6, 123.0, 77.0, 1.0, 360.0],
            "name": ["a", "b", "c", "d", "e", "f", "g", "h"],
        }
    )
    out = reader.with_locations(locations)
    table = next(iter(out)).get_data_with_locations()
    rows = {r["name"]: r for r in table.to_pylist()}
    assert rows["a"]["nearestlongitude"] == 0.0 and rows["b"]["nearestlongitude"] == 0.0  # across the seam
    assert rows["c"]["nearestlongitude"] == -5.0 and rows["d"]["nearestlongitude"] == 0.0  # 355 normalised
    assert rows["e"]["nearestlatitude"] == 90.0 and rows["e"]["distance"] == pytest.approx(0.0, abs=1e-6)
    assert rows["f"]["nearestlatitude"] == -90.0
    assert rows["g"]["nearestlatitude"] == 90.0
    assert rows["h"]["nearestlongitude"] == 0.0


def test_regional_grid_uses_the_bounding_box():
    reader = open_store("packed_int16_v2")  # regional 20 x 30
    axes = grid_of(reader).axes
    lat0, lat1 = axes.lat[0].as_py(), axes.lat[-1].as_py()
    lon0, lon1 = axes.lon[0].as_py(), axes.lon[-1].as_py()
    lo, hi = min(lat0, lat1), max(lat0, lat1)
    mid = (lo + hi) / 2
    locations = pa.table(
        {
            "lat": [mid, mid, lo - 0.01, hi + 0.01, lo, hi, mid, mid],
            "lon": [(lon0 + lon1) / 2, lon0 - 0.01, lon0, lon0, lon0, lon1, lon1 + 0.01, lon1 + 360.0],
            "name": ["mid", "west", "south", "north", "sw", "ne", "east", "ne360"],
        }
    )
    out = next(iter(reader.with_locations(locations))).get_data_with_locations()
    assert out.column("name").to_pylist() == ["mid", "sw", "ne", "ne360"]


def test_null_and_nan_locations_are_dropped():
    reader = open_store("era5_like_v2")
    locations = pa.table(
        {"lat": [1.0, None, math.nan, 95.0, 2.0], "lon": [1.0, 3.0, 4.0, 5.0, None], "name": list("abcde")}
    )
    out = next(iter(reader.with_locations(locations))).get_data_with_locations()
    assert out.column("name").to_pylist() == ["a"]


def test_locations_sharing_a_cell_each_get_a_row():
    reader = open_store("era5_like_v2")
    locations = pa.table({"lat": [10.1, 10.2, 9.9, 10.0], "lon": [20.1, 19.9, 20.2, 20.0], "name": list("abcd")})
    out = next(iter(reader.with_locations(locations))).get_data_with_locations()
    assert out.num_rows == 4 and set(out.column("nearestlatitude").to_pylist()) == {10.0}
    assert len(set(out.column("value").to_pylist())) == 1
    assert out.column("name").to_pylist() == list("abcd") and out.column("surrogate_key").to_pylist() == [0, 1, 2, 3]


# ---------------------------------------------------------------------------------------------------------------------
# values


def test_values_match_get_data_and_missing_stays_null():
    reader = open_store("packed_int16_v2")
    field = next(iter(reader))
    data = field.get_data()
    missing = pc.indices_nonzero(pc.is_null(data.column("Values")))
    present = pc.indices_nonzero(pc.is_valid(data.column("Values")))
    assert 0 < len(missing) and len(present) > 0
    pick = missing.to_pylist()[:5] + present.to_pylist()[:5]
    locations = pa.table(
        {
            "lat": [data.column("Latitudes")[i].as_py() for i in pick],
            "lon": [data.column("Longitudes")[i].as_py() for i in pick],
            "name": [str(i) for i in pick],
        }
    )
    out = reader.with_locations(locations)
    rows = next(iter(out)).get_data_with_locations()
    assert rows.num_rows == len(pick)
    want = [data.column("Values")[i].as_py() for i in pick]
    assert rows.column("value").to_pylist() == want
    assert rows.column("value").null_count == len(missing.to_pylist()[:5]) >= 1
    # (not exactly 0 when the longitude is negative: eccodes only skips the arithmetic for identical normalised values)
    assert rows.column("distance").to_pylist() == pytest.approx([0.0] * len(pick), abs=1e-3)


def test_every_field_has_its_own_values_on_the_shared_index():
    reader = open_store("era5_like_v2")
    locations = pa.table({"lat": [12.0, 50.0], "lon": [30.0, 200.0], "name": ["a", "b"]})
    reader.with_locations(locations)
    for field in reader:
        out = field.get_data_with_locations()
        data = field.get_data()
        index = [
            next(i for i in range(data.num_rows) if data.column("Latitudes")[i].as_py() == la and data.column("Longitudes")[i].as_py() == lo)
            for la, lo in zip(out.column("nearestlatitude").to_pylist(), out.column("nearestlongitude").to_pylist())
        ]
        assert out.column("value").to_pylist() == [data.column("Values")[i].as_py() for i in index]
        assert out.column("datetime")[0].as_py() == field.valid_time


# ---------------------------------------------------------------------------------------------------------------------
# schema, against GRIB


def test_schema_is_that_of_grib():
    locations = pa.table(
        {
            "location_id": pa.array([1, 2, 3], pa.int32()),
            "lat": [51.5054, 53.4808, 10.0],
            "lon": [-0.027176, 2.2426, 20.0],
            "location_name": ["Canary Wharf", "Manchester", "x"],
            "weight": pa.array([0.5, None, 2.0], pa.float32()),
        }
    )
    grib = GribReader(str(Path(__file__).parent / "gep01.t00z.pgrb2a.0p50.f003")).with_locations(locations)
    grib_schema = next(iter(grib)).get_data_with_locations().schema
    for stem in ("era5_like_v2", "wb2_like_lonlat_v2", "sharded_v3", "curvilinear_v2"):
        reader = open_store(stem).with_locations(locations)
        schema = next(iter(reader)).get_data_with_locations().schema
        assert [(f.name, f.type) for f in schema] == [(f.name, f.type) for f in grib_schema], stem
    # a user surrogate key is passed through, like GRIB
    keyed = locations.add_column(0, "surrogate_key", pa.array([10, 20, 30], pa.uint32()))
    got = next(iter(open_store("era5_like_v2").with_locations(keyed))).get_data_with_locations()
    want = next(iter(GribReader(str(Path(__file__).parent / "gep01.t00z.pgrb2a.0p50.f003")).with_locations(keyed))).get_data_with_locations()
    assert [(f.name, f.type) for f in got.schema] == [(f.name, f.type) for f in want.schema]
    assert got.column("surrogate_key").to_pylist() == [10, 20, 30]


def test_grib_and_zarr_agree_on_a_regular_global_grid():
    # the GRIB test file is a 0.5 degree global grid: the same box and nearest point rules give the same rows
    locations = pa.table(
        {
            "lat": [51.5054, 53.4808, -79.9, 90.0, -90.0, 0.2, 10.0],
            "lon": [-0.027176, 2.2426, 359.9, 10.0, 20.0, -0.3, 359.8],
            "name": list("abcdefg"),
        }
    )
    grib = GribReader(str(Path(__file__).parent / "gep01.t00z.pgrb2a.0p50.f003")).with_locations(locations)
    message = next(iter(grib))
    # the axes of the lookup are the coordinates as stored (0..359.5), so compare with the file's longitudes
    want = message.get_data_with_locations(longitudes="file")
    data = message.get_data(longitudes="file")
    lats, lons = data.column("Latitudes").combine_chunks(), data.column("Longitudes").combine_chunks()
    axis_lat = list(dict.fromkeys(lats.to_pylist()))
    axis_lon = list(dict.fromkeys(lons.to_pylist()))
    assert len(axis_lat) * len(axis_lon) == len(lats)
    axes = zl.GridAxes(pa.array(axis_lat), pa.array(axis_lon), True)
    hits = zl.find_nearest(
        lats, lons, (len(axis_lat), len(axis_lon)), axes, RADIUS,
        locations.column("lat").combine_chunks(), locations.column("lon").combine_chunks(),
    )
    names = [locations.column("name")[r].as_py() for r in hits.rows.to_pylist()]
    assert names == want.column("name").to_pylist()
    assert hits.distance.to_pylist() == pytest.approx(want.column("distance").to_pylist(), abs=1e-6)
    assert hits.nearest_latitude.to_pylist() == want.column("nearestlatitude").to_pylist()
    assert hits.nearest_longitude.to_pylist() == want.column("nearestlongitude").to_pylist()
    assert pc.take(data.column("Values"), hits.index).to_pylist() == want.column("value").to_pylist()


# ---------------------------------------------------------------------------------------------------------------------
# the reader


def test_to_table_with_locations_is_the_same_for_any_worker_count():
    locations = random_locations(random.Random(2), 60)
    reader = open_store("era5_like_v2").with_locations(locations)
    one = reader.to_table(max_workers=1)
    four = open_store("era5_like_v2").with_locations(locations).to_table(max_workers=4)
    assert one.equals(four) and one.num_rows > 0
    assert one.column_names[:4] == ["message_id", "shortName", "step", "level"] or "message_id" in one.column_names
    assert {"distance", "nearestlatitude", "nearestlongitude", "value", "name", "datetime"} <= set(one.column_names)
    assert reader.to_table(with_locations=False).num_rows == 8 * 72 * 37
    mapped = list(reader.map(lambda f: f.get_data_with_locations().num_rows, max_workers=3))
    assert sum(mapped) == one.num_rows


def test_nearest_index_is_built_once_per_grid():
    locations = random_locations(random.Random(4), 30)
    reader = open_store("era5_like_v2").with_locations(locations)
    reader.to_table(max_workers=4)  # 8 fields, 2 variables, one grid
    assert reader.location_cache_info() == {"grids": 1, "builds": 1}
    reader.to_table(max_workers=1)
    assert reader.location_cache_info()["builds"] == 1
    reader.with_locations(locations)  # new locations: the lookup is built again
    assert reader.location_cache_info() == {"grids": 0, "builds": 1}
    reader.to_table()
    assert reader.location_cache_info() == {"grids": 1, "builds": 2}
    # the HRRR like store has two leaves on one user supplied grid
    hrrr = open_store("hrrr_like_nested_v2").with_locations(locations)
    hrrr.to_table()
    assert hrrr.location_cache_info()["builds"] == 1


def test_tree_is_built_once_for_a_curvilinear_grid(monkeypatch):
    built = []
    real = _core.NearestIndex

    def counting(*args, **kwargs):
        built.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(zl._core, "NearestIndex", counting)
    reader = open_store("curvilinear_v2")
    grid = grid_of(reader)
    locations = pa.table({"lat": [grid.lat[5].as_py()], "lon": [grid.lon[5].as_py()], "name": ["a"]})
    reader.with_locations(locations)
    n = len(list(reader.map(lambda f: f.get_data_with_locations().num_rows, max_workers=3)))
    assert n > 1
    assert sum(built) == 1  # the 2-D grid has a neighbour tolerance: just the one tree


def test_earth_radius_from_the_grid_mapping():
    reader = open_store("curvilinear_v2")
    var = reader._vars[0]
    assert reader._radius_km(var) == zl.DEFAULT_RADIUS_KM
    mapping = reader._lookup(var.array.group, "lambert_conformal_conic")
    assert mapping is not None
    mapping.attrs["earth_radius"] = 6_371_000.0
    assert reader._radius_km(var) == 6371.0
    del mapping.attrs["earth_radius"]
    mapping.attrs.update(semi_major_axis=6_378_137.0, semi_minor_axis=6_356_752.0)
    assert reader._radius_km(var) == pytest.approx(6367.4445, abs=1e-3)
    mapping.attrs["earth_radius"] = 1_000_000.0
    grid = grid_of(reader)
    locations = pa.table({"lat": [grid.lat[0].as_py() + 0.001], "lon": [grid.lon[0].as_py()], "name": ["a"]})
    out = next(iter(reader.with_locations(locations))).get_data_with_locations()
    assert out.column("distance")[0].as_py() == pytest.approx(eccodes_distance(grid.lat[0].as_py() + 0.001, grid.lon[0].as_py(), grid.lat[0].as_py(), grid.lon[0].as_py(), 1000.0), abs=1e-6)


def test_no_locations_set_is_an_error():
    with pytest.raises(Exception, match="No locations"):
        next(iter(open_store("era5_like_v2"))).get_data_with_locations()


def test_to_parquet_with_locations(tmp_path):
    locations = random_locations(random.Random(9), 40)
    want = open_store("pm180_v3").with_locations(locations).to_table(max_workers=1)
    result = open_store("pm180_v3").with_locations(locations).to_parquet(tmp_path / "ds", max_workers=3)
    assert result.rows == want.num_rows > 0
    got = pq.read_table(tmp_path / "ds").sort_by([("message_id", "ascending"), ("surrogate_key", "ascending")])
    ordered = want.sort_by([("message_id", "ascending"), ("surrogate_key", "ascending")])
    for name in ("message_id", "surrogate_key", "distance", "value", "datetime"):
        assert got.column(name).to_pylist() == ordered.column(name).to_pylist(), name


def test_every_store_runs_with_locations():
    locations = random_locations(random.Random(11), 25)
    for stem in ALL:
        table = open_store(stem).with_locations(locations).to_table()
        assert "value" in table.column_names, stem
