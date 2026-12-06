"""The k-d tree nearest search (grids without a lat / lon bounding box) must give the same answers as eccodes.

Ties: when two grid points are equidistant the k-d tree picks the lowest index (eccodes picks whichever its sort
leaves first), so the comparison accepts a different index / point for a location if both points are the same
distance away. Indexes are not exposed, so the nearest latitude / longitude and the value identify the point.

The reduced gaussian message is compared outside the polar cap only: eccodes' reduced grid search returns points which
are not on the grid at all for locations north of the first / south of the last gaussian latitude, the k-d tree is
checked against a brute force search there instead.
"""
import math
import random

import polars as pl
import pytest

from gribtoarrow import GribException, GribReader, _core

FILES = ["lambert_small.grib2", "lambert_mixed_regular.grib", "other_grids_small.grib2"]
AUTO, ECCODES = 0, 1


@pytest.fixture(autouse=True)
def _restore_mode():
    yield
    _core._setNonRegularNearestMode(AUTO)


def _table(points):
    return pl.DataFrame({"lat": [p[0] for p in points], "lon": [p[1] for p in points]}).to_arrow()


def _run(path, mode, points, filtering=True):
    _core._setNonRegularNearestMode(mode)
    reader = GribReader(str(path)).with_locations(_table(points)).with_enabled_station_filtering(filtering)
    out = []
    for message in reader:
        grid = message.try_get_key("gridType")
        out.append((grid, pl.from_arrow(message.get_data_with_locations()).sort("surrogate_key"),
                    pl.from_arrow(message.get_data())))
    return out


def _points(path):
    """In-domain points (jittered grid points, grid corners / edges) and out of domain points for every grid."""
    rng = random.Random(5)
    points = []
    seen = set()
    for message in GribReader(str(path)):
        grid = pl.from_arrow(message.get_data())
        key = (message.try_get_key("gridType"), grid.height)
        if key in seen:
            continue
        seen.add(key)
        rows = grid.sample(n=min(40, grid.height), seed=1).rows()
        for lat, lon, _ in rows:
            points.append((max(-90.0, min(90.0, lat + rng.uniform(-0.2, 0.2))), lon + rng.uniform(-0.2, 0.2)))
        # grid points themselves and the corners (the domain edge)
        for lat, lon, _ in (grid.row(0), grid.row(grid.height - 1), grid.row(grid.height // 2)):
            points.append((lat, lon))
        lats, lons = grid["Latitudes"], grid["Longitudes"]
        points.append((lats.min(), lons[lats.arg_min()]))
        points.append((lats.max(), lons[lats.arg_max()]))
    points += [(51.5, -0.1), (35.7, 139.7), (-33.9, 151.2), (89.5, 10.0), (-89.5, 0.0), (0.0, 0.0), (19.4, -99.1)]
    return points


def _assert_same(a, b, polar_cap_excluded=False):
    for (grid_a, df_a, _), (grid_b, df_b, _) in zip(a, b):
        assert grid_a == grid_b
        if polar_cap_excluded and grid_a == "reduced_gg":
            df_a = df_a.filter(pl.col("lat").abs() < 85)
            df_b = df_b.filter(pl.col("lat").abs() < 85)
        assert df_a["surrogate_key"].to_list() == df_b["surrogate_key"].to_list()
        for x, y in zip(df_a.iter_rows(named=True), df_b.iter_rows(named=True)):
            assert abs(x["distance"] - y["distance"]) < 1e-6, (grid_a, x, y)
            if (x["nearestlatitude"], x["nearestlongitude"]) != (y["nearestlatitude"], y["nearestlongitude"]) \
                    or x["value"] != y["value"]:
                # a different point is only acceptable when it is exactly as far away (a tie)
                assert x["distance"] == pytest.approx(y["distance"], abs=1e-6), (grid_a, x, y)


@pytest.mark.parametrize("name", FILES)
def test_kdtree_matches_eccodes_with_filtering(resource, name):
    path = resource / name
    points = _points(path)
    kd = _run(path, AUTO, points)
    ec = _run(path, ECCODES, points)
    assert len(kd) == len(ec)
    # something was inside every grid and something was outside at least one of them
    assert all(df.height > 0 for _, df, _ in kd) and any(df.height < len(points) for _, df, _ in kd)
    _assert_same(kd, ec, polar_cap_excluded=True)


@pytest.mark.parametrize("name", FILES)
def test_kdtree_matches_eccodes_without_filtering(resource, name):
    path = resource / name
    points = _points(path)
    # the locations inside the grid of the first message: with filtering off messages on other grids either
    # return a row for every location or raise (a location is outside their grid), and both paths must agree
    first = _run(path, AUTO, points)[0][1]
    selected = [points[i] for i in first["surrogate_key"].to_list()]
    assert selected

    def run(mode):
        _core._setNonRegularNearestMode(mode)
        reader = GribReader(str(path)).with_locations(_table(selected)).with_enabled_station_filtering(False)
        out = []
        for message in reader:
            try:
                out.append((message.try_get_key("gridType"),
                            pl.from_arrow(message.get_data_with_locations()).sort("surrogate_key"), None))
            except GribException:
                out.append(("raised", None, None))
        return out

    kd, ec = run(AUTO), run(ECCODES)
    assert [g if df is None else "ok" for g, df, _ in kd] == [g if df is None else "ok" for g, df, _ in ec]
    ok = [(a, b) for a, b in zip(kd, ec) if a[1] is not None]
    assert ok and all(df.height == len(selected) for _, df, _ in (a for a, _ in ok))
    _assert_same([a for a, _ in ok], [b for _, b in ok], polar_cap_excluded=True)


@pytest.mark.parametrize("mode", [AUTO, ECCODES])
def test_out_of_domain_raises_without_filtering(resource, mode):
    _core._setNonRegularNearestMode(mode)
    reader = GribReader(str(resource / "lambert_small.grib2")).with_locations(_table([(39.0, -98.0), (51.5, -0.1)]))
    reader = reader.with_enabled_station_filtering(False)
    with pytest.raises(GribException, match="outside the grid"):
        for message in reader:
            message.get_data_with_locations()


def _haversine_nearest(grid, lat, lon):
    p1 = math.radians(lat)
    best = None
    for glat, glon, value in grid.iter_rows():
        a = math.sin((math.radians(glat) - p1) / 2) ** 2 + math.cos(p1) * math.cos(math.radians(glat)) \
            * math.sin(math.radians(glon - lon) / 2) ** 2
        d = 2 * math.asin(math.sqrt(a))
        if best is None or d < best[0]:
            best = (d, glat, glon, value)
    return best


def test_reduced_gaussian_polar_cap_is_the_true_nearest_point(resource):
    path = resource / "other_grids_small.grib2"
    points = [(89.2, -123.8), (88.4, 12.0), (-87.9, 76.8), (-89.7, 129.1)]
    for grid, df, data in _run(path, AUTO, points):
        if grid != "reduced_gg":
            continue
        assert df.height == len(points)
        for row in df.iter_rows(named=True):
            _, glat, glon, value = _haversine_nearest(data, row["lat"], row["lon"])
            assert (row["nearestlatitude"], row["nearestlongitude"], row["value"]) == (glat, glon, value)


def test_polar_stereographic_value_is_the_one_at_the_nearest_point(resource):
    # The eccodes iterator returns the points of this grid (scanningMode 0) in +j order and re-orders the values to
    # match, so the values array index of an iterator position is not the position. The value returned for a
    # location must be the value get_data() pairs with the returned nearest point, and both paths must agree.
    path = resource / "other_grids_small.grib2"
    lat, lon = 60.0, 0.0  # the first grid point
    for mode in (AUTO, ECCODES):
        grid, df, data = _run(path, mode, [(lat, lon), (57.5, 25.0)])[0]
        assert grid == "polar_stereographic"
        for row in df.iter_rows(named=True):
            match = data.filter((pl.col("Latitudes") == row["nearestlatitude"])
                                & (pl.col("Longitudes") == row["nearestlongitude"]))
            assert match.height == 1
            assert match["Values"][0] == row["value"]
