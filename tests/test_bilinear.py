"""``interpolate="bilinear"``: the corners and weights of the cell around a location (a linear ramp is exact), the edges of
the grid, missing corners, and the same answers from GRIB, Zarr and tables. Files are checked against a brute force
restatement of the rule written here."""

import math
import random
from bisect import bisect_right
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow
from gribtoarrow import GribReader, TableReader, _core

HERE = Path(__file__).resolve().parent
GLOBAL = str(HERE / "ecmwfaifs0h.grib")
MASKED = str(HERE / "missing_values.grib")
LAMBERT = str(HERE / "lambert_small.grib2")
OTHER = str(HERE / "other_grids_small.grib2")  # polar stereographic, reduced Gaussian, rotated
RADIUS = 6371.229


def f64(values):
    return pa.array([float(v) for v in values], pa.float64())


def places(points):
    points = list(points)
    return pa.table({"lat": f64(p[0] for p in points), "lon": f64(p[1] for p in points)})


def product(lats, lons):
    return [a for a in lats for _ in lons], [o for _ in lats for o in lons]


def corners(grid, points):
    """{location: [(grid point, distance, weight)]}"""
    table = pa.table(
        _core._bilinearPoints(f64(grid[0]), f64(grid[1]), RADIUS, f64(p[0] for p in points), f64(p[1] for p in points))
    )
    out = {i: [] for i in range(len(points))}
    for row in table.to_pylist():
        out[row["query"]].append((row["index"], row["distance"], row["weight"]))
    return out


def interpolate(grid, points, f):
    """The interpolation of the field f(lat, lon) at the points, None without a cell"""
    values = [f(a, o) for a, o in zip(*grid)]
    return [sum(w * values[i] for i, _, w in c) if c else None for c in corners(grid, points).values()]


# ---- the cell and its weights ------------------------------------------------------------------------------------------


def ramp(lat, lon):
    return 3.0 + 0.5 * lat - 0.25 * ((lon + 180.0) % 360.0 - 180.0)


REGIONAL = {
    "regular": product([50, 51, 52, 53], [-4, -2, 0, 2, 4]),
    "north to south": product([53, 52, 51, 50], [-4, -2, 0, 2, 4]),
    "east to west": product([50, 51, 52, 53], [4, 2, 0, -2, -4]),
    "0..360": product([50, 51, 52, 53], [356, 358, 0, 2, 4]),
    "stretched": product([50, 50.5, 51.2, 52.2, 53.6], [-4, -3.2, -2, -0.3, 2, 5]),
    "reduced": (
        [50] * 5 + [51.5] * 9 + [53] * 3,
        [-4, -2, 0, 2, 4] + [-4, -3, -2, -1, 0, 1, 2, 3, 4] + [-4, 0, 4],
    ),
}


@pytest.mark.parametrize("name", REGIONAL)
def test_a_linear_ramp_is_exact(name):
    rng = random.Random(1)
    points = [(rng.uniform(50, 53), rng.uniform(-4, 4)) for _ in range(300)]
    points += [(50, -4), (53, 4), (50, 4), (51, 0.5), (50.5, 0), (52.9, 364 - 360.5)]
    for (lat, lon), got in zip(points, interpolate(REGIONAL[name], points, ramp)):
        assert got == pytest.approx(ramp(lat, lon), abs=1e-11)


def test_inverse_distance_weighting_is_not_exact_on_a_ramp():
    # the reason for bilinear interpolation: this is what with_h3(method="bilinear") used to give
    grid = REGIONAL["regular"]
    index = _core.NearestIndex(f64(grid[0]), f64(grid[1]), RADIUS)
    near = pa.table(index.query_k(f64([50.3]), f64([0.5]), 4, None)).to_pylist()
    weights = [1 / r["distance"] ** 2 for r in near]
    values = [ramp(grid[0][r["index"]], grid[1][r["index"]]) for r in near]
    assert abs(sum(w * v for w, v in zip(weights, values)) / sum(weights) - ramp(50.3, 0.5)) > 0.01


def test_weights_by_hand_nearest_first():
    found = corners(product([0, 1], [10, 12]), [(0.25, 10.5)])[0]
    assert {i: w for i, _, w in found} == pytest.approx({0: 0.5625, 1: 0.1875, 2: 0.1875, 3: 0.0625})
    assert [d for _, d, _ in found] == sorted(d for _, d, _ in found)
    assert found[0][0] == 0


def test_points_without_weight_are_left_out():
    grid = product([0, 1, 2], [10, 12, 14])
    found = corners(grid, [(1, 12), (1, 13), (0.5, 12)])
    assert [(i, w) for i, _, w in found[0]] == [(4, 1.0)] and found[0][0][1] == 0.0
    assert sorted(i for i, _, _ in found[1]) == [4, 5]
    assert sorted(i for i, _, _ in found[2]) == [1, 4]


@pytest.mark.parametrize("first", [0, -180, 180])
@pytest.mark.parametrize("repeated", [False, True])
def test_a_global_row_has_no_edge(first, repeated):
    """Across the seam of the longitudes, wherever it is, also when the first meridian is repeated at the end"""
    grid = product([-10, 0, 10], [first + 10 * i for i in range(37 if repeated else 36)])
    field = lambda lat, lon: lat + 100 * math.cos(math.radians(lon))  # noqa: E731
    points = [(4, x) for x in (179.0, -179.0, 181.0, 355.0, -5.0, 0.0, 360.0, 359.99)]
    for (lat, lon), got in zip(points, interpolate(grid, points, field)):
        west = math.floor(lon / 10) * 10
        t = (lon - west) / 10
        assert got == pytest.approx((1 - t) * field(lat, west) + t * field(lat, west + 10), abs=1e-9)


def test_regional_grid_over_the_antimeridian():
    grid = product([0, 1], [178, 179, 180, -179, -178])
    assert interpolate(grid, [(0.5, 179.5), (0.5, -179.5), (0.5, 180.5)], lambda lat, lon: lon % 360) == pytest.approx(
        [179.5, 180.5, 180.5]
    )


def test_outside_a_regional_grid_there_is_no_cell():
    grid = product([50, 51, 52], [-2, 0, 2])
    assert interpolate(grid, [(51, 2.5), (51, -2.5), (51, 180), (49.5, 0), (52.5, 0), (math.nan, 0)], ramp) == [None] * 6
    # a hair outside is the rounding of the coordinates of the grid
    assert interpolate(grid, [(51, 2.0001), (52.0001, 0)], lambda lat, lon: lat + lon) == [53.0, 52.0]


def test_a_gap_in_the_grid_is_not_a_cell():
    """Points or rows left out, e.g. a table which was filtered: nothing is interpolated across them"""
    lons = [0, 1, 2, 5, 6, 7]
    assert interpolate(product([0, 1, 2, 5, 6, 7], lons), [(0.5, 3), (3, 0.5), (0.5, 0.5)], ramp)[:2] == [None, None]


def test_poles():
    lons = list(range(0, 360, 30))
    with_poles, without = product([-90, 0, 90], lons), product([-80, 0, 80], lons)
    f = lambda lat, lon: lat + math.cos(math.radians(lon))  # noqa: E731
    assert interpolate(with_poles, [(90, 30), (-90, 30)], f) == pytest.approx([f(90, 30), f(-90, 30)])
    # poleward of the last row: the value of that row at the longitude
    assert interpolate(without, [(88, 30), (-90, 60)], f) == pytest.approx([f(80, 30), f(-80, 60)])
    # but not for a grid that does not go round the globe
    assert interpolate(product([70, 75, 80], [0, 1, 2]), [(85, 1)], f) == [None]


def test_grids_without_rows_raise():
    for grid in (([0, 0.1, 0.2, 1], [0, 1, 2, 3]), product([0, 1, 0], [0, 1]), ([math.nan] * 4, [0, 1, 2, 3])):
        with pytest.raises(ValueError, match="rows of constant latitude"):
            corners(grid, [(0.05, 0.5)])


# ---- GRIB files against a brute force ------------------------------------------------------------------------------------


def brute(message, lat, lon):
    """The bilinear value, None if a corner which counts is missing. Needs a cell around the location."""
    rows = {}
    for a, o, v in zip(*message):
        rows.setdefault(a, {})[o % 360.0] = v
    lats = sorted(rows)
    k = min(max(bisect_right(lats, lat), 1), len(lats) - 1)
    south, north = lats[k - 1], lats[k]
    t = (lat - south) / (north - south)
    total = 0.0
    for row, weight in ((rows[south], 1 - t), (rows[north], t)):
        lons = sorted(row)
        i = bisect_right(lons, lon % 360.0) - 1
        west, east = lons[i], lons[(i + 1) % len(lons)]
        s = ((lon - west) % 360.0) / ((east - west) % 360.0)
        for value, w in ((row[west], weight * (1 - s)), (row[east], weight * s)):
            if w > 0:
                if value is None:
                    return None
                total += w * value
    return total


def grid_of(message):
    data = message.get_data()
    return [data[name].to_pylist() for name in ("Latitudes", "Longitudes", "Values")]


def check(path, number, points):
    message = list(GribReader(path).with_locations(places(points), interpolate="bilinear"))[number]
    grid = grid_of(message)
    rows = message.get_data_with_locations().to_pylist()
    assert [r["surrogate_key"] for r in rows] == list(range(len(points)))
    assert "rank" not in rows[0]
    missing = 0
    for row in rows:
        expected = brute(grid, row["lat"], row["lon"])
        missing += expected is None
        assert row["value"] == (None if expected is None else pytest.approx(expected, rel=1e-9)), row
        assert row["nearestlatitude"] is not None and row["distance"] >= 0
    return missing


def test_regular_global_grib():
    rng = random.Random(2)
    points = [(rng.uniform(-89.9, 89.9), rng.uniform(-180, 180)) for _ in range(10)]
    check(GLOBAL, 0, [*points, (51.5, -0.13), (51.5, 359.87), (-17.1, 179.95), (-17.1, -179.95)])


def test_reduced_gaussian_grib():
    rng = random.Random(3)
    points = [(rng.uniform(-85, 85), rng.uniform(-180, 180)) for _ in range(40)]
    reader = GribReader(OTHER).with_locations(places(points), interpolate="bilinear")
    # the other messages of the file are not on rows of constant latitude
    for number, message in enumerate(reader):
        if message.try_get_key("gridType") == "reduced_gg":
            assert check_message(message, points)
            break
    else:
        pytest.fail("no reduced Gaussian message")
    assert number == 1


def check_message(message, points):
    grid = grid_of(message)
    for row in message.get_data_with_locations().to_pylist():
        assert row["value"] == pytest.approx(brute(grid, row["lat"], row["lon"]), rel=1e-9)
    return True


@pytest.mark.parametrize("name", ["norway_iscans_negatively.grb", "antimeridian_east_edge_180.grb", "norway.grb"])
def test_regional_gribs_and_scanning(name):
    path = str(HERE / name)
    lats, lons, _ = grid_of(next(iter(GribReader(path))))
    # longitudes from the west edge, whatever the order and the convention
    edge = next(x for x in set(lons) if all((y - x) % 360 < 180 for y in set(lons)))
    width = max((y - edge) % 360 for y in set(lons))
    rng = random.Random(4)
    points = [
        (rng.uniform(min(lats), max(lats)), edge + rng.uniform(0.001, 0.999) * width) for _ in range(30)
    ]
    check(path, 0, points)


def test_masked_corners_give_null_or_with_valid_the_others():
    rng = random.Random(5)
    message = next(iter(GribReader(MASKED)))
    lats, lons, _ = grid = grid_of(message)
    points = [(rng.uniform(31, 71), rng.uniform(-12, 44)) for _ in range(40)]  # the grid is 30..72, -13..45
    missing = check(MASKED, 0, points)
    assert 0 < missing < len(points)
    strict, valid = (
        next(iter(GribReader(MASKED).with_locations(places(points), interpolate="bilinear", nearest=nearest)))
        .get_data_with_locations()
        .to_pylist()
        for nearest in ("cell", "valid")
    )
    found = corners((lats, lons), points)
    for i, (a, b) in enumerate(zip(strict, valid)):
        kept = [(w, grid[2][k]) for k, _, w in found[i] if grid[2][k] is not None]
        if a["value"] is not None:
            assert a == b
        elif kept:
            assert b["value"] == pytest.approx(sum(w * v for w, v in kept) / sum(w for w, _ in kept))
        else:
            assert b["value"] is None and b["distance"] is None


def test_grids_that_are_not_supported_raise():
    at = places([(39.0, -98.0)])
    with pytest.raises(ValueError, match="idw"):
        GribReader(LAMBERT).with_locations(at, interpolate="bilinear").to_table()
    with pytest.raises(ValueError, match="idw"):
        GribReader(LAMBERT).with_h3(gribtoarrow.h3.cells([39.0], [-98.0], 5), method="bilinear").to_table()
    assert GribReader(LAMBERT).with_h3(gribtoarrow.h3.cells([39.0], [-98.0], 5), method="idw").to_table().num_rows


def test_the_options_are_reset_by_another_with_locations():
    at = places([(51.6, -0.13)])
    plain = GribReader(GLOBAL).with_locations(at).to_table()
    again = GribReader(GLOBAL).with_locations(at, interpolate="bilinear").with_locations(at).to_table()
    assert again.equals(plain)


def test_parallel_reading_gives_the_same():
    at = places([(51.6, -0.13), (-33.9, 151.2), (0.1, 179.9)])
    reader = GribReader(GLOBAL).with_locations(at, interpolate="bilinear")
    expected = [m.get_data_with_locations() for m in reader]
    got = list(reader.map(lambda m: m.get_data_with_locations(), max_workers=4))
    assert all(a.equals(b) for a, b in zip(expected, got)) and len(got) == len(expected)


# ---- tables and Zarr -----------------------------------------------------------------------------------------------------


def _values(table):
    return sorted((r["surrogate_key"], r["value"], r["distance"]) for r in table.to_pylist())


@pytest.mark.parametrize("nearest", ["cell", "valid"])
def test_tables_give_what_grib_gives(nearest):
    path = str(HERE / "norway.grb")
    lats, lons, _ = grid_of(next(iter(GribReader(path))))
    rng = random.Random(6)
    points = places([(rng.uniform(min(lats), max(lats)), rng.uniform(min(lons), max(lons))) for _ in range(20)])
    options = {"interpolate": "bilinear", "nearest": nearest}
    table = GribReader(path).to_table()
    table = table.slice(0, pc.index(table["message_id"], 1).as_py())  # the first message
    expected = next(iter(GribReader(path).with_locations(points, **options))).get_data_with_locations()
    radius = next(iter(GribReader(path))).try_get_key("radius") / 1000  # the table does not record it
    result = TableReader(table, radius=radius).with_locations(points, **options).to_table()
    assert expected.num_rows == result.num_rows == 20
    for a, b in zip(_values(expected), _values(result)):
        assert a == pytest.approx(b, rel=1e-6, abs=1e-6)


def test_keep_is_rejected_for_tables():
    table = GribReader(str(HERE / "norway.grb")).to_table().slice(0, 1029)
    table = table.append_column("extra", table["Values"])
    with pytest.raises(ValueError, match="keep= can not be used with interpolate='bilinear'"):
        TableReader(table, keep=["extra"]).with_locations(places([(60, 5)]), interpolate="bilinear")


@pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
@pytest.mark.parametrize("lat_major", [True, False])
def test_zarr_either_dimension_order(lat_major):
    from gribtoarrow import _zarr_locations as zl

    lats, lons = [53.0, 52.0, 51.0, 50.0], [-4.0, -2.0, 0.0, 2.0, 4.0]
    flat = product(lats, lons)
    if not lat_major:
        flat = [a for _ in lons for a in lats], [o for o in lons for _ in lats]
    lat, lon = f64(flat[0]), f64(flat[1])
    points = places([(51.3, 0.7), (50.0, 4.0), (52.9, -3.9), (60.0, 0.0)])
    axes = zl.GridAxes(f64(lats), f64(lons), lat_major)
    qlat, qlon = points["lat"].combine_chunks(), points["lon"].combine_chunks()
    shape = (4, 5) if lat_major else (5, 4)
    hits = zl.find_nearest(lat, lon, shape, axes, RADIUS, qlat, qlon)
    found = zl.find_bilinear(lat, lon, axes, RADIUS, hits, qlat, qlon)
    values = f64(ramp(a, o) for a, o in zip(*flat)).take(found.index)
    table = zl.select(found, values, len(hits.rows), 4, False, False, True)
    assert table["value"].to_pylist() == pytest.approx([ramp(51.3, 0.7), ramp(50, 4), ramp(52.9, -3.9)], abs=1e-11)


# ---- H3 ------------------------------------------------------------------------------------------------------------------


def test_with_h3_is_with_locations_of_the_centres():
    cells = gribtoarrow.h3.cells([51.5, -33.9], [-1.0, 151.2], 5)
    table = GribReader(GLOBAL).with_h3(cells, method="bilinear").to_table()
    centres = places(zip(table["lat"].to_pylist(), table["lon"].to_pylist()))
    message = next(iter(GribReader(GLOBAL).with_locations(centres, interpolate="bilinear")))
    assert message.get_data_with_locations()["value"].to_pylist() == table["value"].to_pylist()[: centres.num_rows]
