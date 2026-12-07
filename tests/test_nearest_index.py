"""The standalone grid-agnostic NearestIndex (the same k-d tree and distance code GRIB uses internally).

Semantics: points are (lat, lon) in degrees. query returns (index, distance): the position of the nearest point
(great circle) and the distance in km on a sphere of `radius` km (the spherical law of cosines, like eccodes).
Ties go to the lowest index. Points with NaN / null coordinates (or |lat| > 90) are never returned and a NaN / invalid
query gives (-1, NaN). `max_distance` (km), if given, is the in-domain test: a nearest point farther than it gives
index -1 (the distance is still reported).
"""

import math
import random
from array import array

import polars as pl
import pyarrow as pa
import pytest

from gribtoarrow import GribReader, NearestIndex

R = 6371.229


def A(values):
    """float64 buffer (array.array exposes the buffer protocol like a numpy float64 array)"""
    return array("d", values)


def _df(data):
    return pl.from_arrow(pa.table(data))


def _unit(lat, lon):
    la, lo = math.radians(lat), math.radians(lon)
    return (math.cos(la) * math.cos(lo), math.cos(la) * math.sin(lo), math.sin(la))


def _brute(lats, lons, qlats, qlons):
    """Nearest by chord distance, lowest index on exact ties, over the finite points only."""
    pts = [
        _unit(la, lo) if math.isfinite(la) and math.isfinite(lo) else None
        for la, lo in zip(lats, lons)
    ]
    out = []
    for la, lo in zip(qlats, qlons):
        q = _unit(la, lo)
        best, best_d = -1, math.inf
        for i, p in enumerate(pts):
            if p is None:
                continue
            d = sum((x - y) ** 2 for x, y in zip(p, q))
            if d < best_d:
                best, best_d = i, d
        out.append(best)
    return out


def _haversine_km(la1, lo1, la2, lo2):
    a = (
        math.sin(math.radians(la2 - la1) / 2) ** 2
        + math.cos(math.radians(la1))
        * math.cos(math.radians(la2))
        * math.sin(math.radians(lo2 - lo1) / 2) ** 2
    )
    return 2 * R * math.asin(math.sqrt(a))


def _check(lats, lons, qlats, qlons):
    index = NearestIndex(A(lats), A(lons))
    res = _df(index.query_many(A(qlats), A(qlons)))
    expected = _brute(lats, lons, qlats, qlons)
    idx = res["index"].to_list()
    for k, (i, e) in enumerate(zip(idx, expected)):
        if i != e:
            # only acceptable if both are the same distance away (floating point near tie)
            a = _haversine_km(qlats[k], qlons[k], lats[i], lons[i])
            b = _haversine_km(qlats[k], qlons[k], lats[e], lons[e])
            assert a == pytest.approx(b, abs=1e-6)
    for k, i in enumerate(idx):
        assert res["distance"][k] == pytest.approx(
            _haversine_km(qlats[k], qlons[k], lats[i], lons[i]), abs=1e-5
        )
        assert index.query(qlats[k], qlons[k]) == (i, res["distance"][k])


def _random_points(rng, n):
    return (
        [math.degrees(math.asin(rng.uniform(-1, 1))) for _ in range(n)],
        [rng.uniform(-180, 360) for _ in range(n)],
    )


def _meshgrid(lat_values, lon_values):
    lats = [la for la in lat_values for _ in lon_values]
    lons = [lo for _ in lat_values for lo in lon_values]
    return lats, lons


def _frange(start, stop, step):
    n = int(round((stop - start) / step))
    return [start + k * step for k in range(n + 1)]


def test_regular_grid():
    rng = random.Random(1)
    lats, lons = _meshgrid(_frange(-90, 90, 2.5), _frange(0, 357.5, 2.5))
    qlat, qlon = _random_points(rng, 300)
    _check(lats, lons, qlat, qlon)


def test_curvilinear_rotated_grid():
    rng = random.Random(2)
    # a rotated, sheared 2-D grid: lat / lon are not separable
    ys = [-20 + 40 * k / 29 for k in range(30)]
    xs = [-30 + 60 * k / 39 for k in range(40)]
    theta = math.radians(35)
    lat, lon = [], []
    for y in ys:
        for x in xs:
            xr = x * math.cos(theta) - y * math.sin(theta)
            yr = x * math.sin(theta) + y * math.cos(theta)
            lat.append(50 + yr * 0.8 + 0.01 * xr**2 / 10)
            lon.append(10 + xr * 1.1 + 0.2 * yr)
    qlat = [rng.uniform(25, 75) for _ in range(300)]
    qlon = [rng.uniform(-40, 60) for _ in range(300)]
    _check(lat, lon, qlat, qlon)


def test_seam_and_poles():
    lats, lons = _meshgrid(_frange(-90, 90, 5.0), _frange(0, 355, 5.0))
    qlat = A([0.0, 10.0, -10.0, 89.9, -89.9, 90.0, -90.0, 45.0, 45.0, 45.0, 0.0])
    qlon = A([359.9, 0.1, 180.0, 123.0, -50.0, 0.0, 77.0, -0.1, 359.99, 720.2, -180.0])
    _check(lats, lons, qlat, qlon)
    index = NearestIndex(A(lats), A(lons))
    # -0.1 and 359.9 are the same place, and longitudes are equal modulo 360
    assert index.query(10.0, -0.1)[0] == index.query(10.0, 359.9)[0]
    i, d = index.query(0.0, 359.9)
    assert (lats[i], lons[i]) == (0.0, 0.0) and d == pytest.approx(_haversine_km(0, 359.9, 0, 0), abs=1e-6)
    # every longitude is the same point at the pole (distance 0 to the pole point with the lowest index)
    i, d = index.query(90.0, 123.0)
    assert lats[i] == 90.0 and d == pytest.approx(0, abs=1e-6)


def test_seam_with_negative_longitudes_in_grid():
    lats = A([0.0, 0.0, 0.0])
    lons = A([-179.0, 0.0, 179.0])
    index = NearestIndex(lats, lons)
    assert index.query(0.0, 180.0)[0] in (0, 2)  # -179 and 179 are both 1 degree away
    assert index.query(0.0, 181.0)[0] == 0
    assert index.query(0.0, -179.5)[0] == 0
    assert index.query(0.0, 178.0)[0] == 2


def test_empty_input():
    index = NearestIndex(A([]), A([]))
    assert len(index) == 0
    idx, d = index.query(1.0, 2.0)
    assert idx == -1 and math.isnan(d)
    res = _df(index.query_many(A([1.0, 2.0]), A([3.0, 4.0])))
    assert res["index"].to_list() == [-1, -1]
    full = NearestIndex(A([1.0]), A([1.0]))
    out = full.query_many(A([]), A([]))
    assert len(out) == 0
    assert _df(out).columns == ["index", "distance"]


def test_nan_coordinates():
    lats = A([math.nan, 10.0, 11.0, 12.0, 95.0])
    lons = A([10.0, math.nan, 11.0, 12.0, 10.0])
    index = NearestIndex(lats, lons)
    # invalid grid points (NaN, or |lat| > 90) are never returned but keep their position in the indexes
    for q in [(10.0, 10.0), (10.0, 11.0), (12.0, 12.0), (89.0, 10.0)]:
        assert index.query(*q)[0] in (2, 3)
    assert index.query(95.0, 10.0)[0] == -1
    # invalid queries
    for q in [(math.nan, 1.0), (1.0, math.nan), (math.inf, 1.0), (91.0, 0.0)]:
        i, d = index.query(*q)
        assert i == -1 and math.isnan(d)
    res = _df(index.query_many(A([11.0, math.nan]), A([11.0, 1.0])))
    assert res["index"].to_list() == [2, -1]
    assert res["distance"][0] == 0.0 and math.isnan(res["distance"][1])
    # an index with only invalid points is empty for queries
    assert NearestIndex(A([math.nan]), A([1.0])).query(0.0, 0.0)[0] == -1


def test_arrow_input_and_nulls():
    lats = pa.array([0.0, None, 10.0])
    lons = pa.array([0.0, 5.0, 10.0])
    index = NearestIndex(lats, lons)
    assert index.query(4.0, 5.0)[0] == 0  # the null latitude point (index 1) can't be returned
    res = _df(index.query_many(pa.array([9.0, None]), pa.array([9.0, 1.0])))
    assert res["index"].to_list() == [2, -1]
    # pyarrow arrays and numpy arrays give the same answers
    assert NearestIndex(A([0.0, 10.0]), A([0.0, 10.0])).query(9, 9) == NearestIndex(
        pa.array([0.0, 10.0]), pa.array([0.0, 10.0])
    ).query(9, 9)


def test_bad_input():
    from gribtoarrow import InvalidSchemaException

    with pytest.raises(InvalidSchemaException):
        NearestIndex(A([1.0, 2.0]), A([1.0]))
    with pytest.raises(InvalidSchemaException):
        NearestIndex(array("f", [1.0]), array("f", [1.0]))
    with pytest.raises(InvalidSchemaException):
        NearestIndex("abc", "def")
    with pytest.raises(InvalidSchemaException):
        NearestIndex(A([1.0]), A([1.0])).query_many(A([1.0, 2.0]), A([1.0]))


def test_ties_lowest_index_wins():
    # points 1 and 2 are exactly equidistant from the query (mirror images across the equator)
    lats = A([50.0, 1.0, -1.0, 1.0])
    lons = A([0.0, 20.0, 20.0, 20.0])
    index = NearestIndex(lats, lons)
    assert index.query(0.0, 20.0)[0] == 1
    # duplicates: the lowest index wins
    dup = NearestIndex(A([5.0, 5.0, 5.0]), A([5.0, 5.0, 5.0]))
    assert dup.query(5.0, 5.0) == (0, 0.0)


def test_radius_and_max_distance():
    lats, lons = A([0.0]), A([0.0])
    default = NearestIndex(lats, lons)
    assert default.radius == R and default.max_distance is None
    small = NearestIndex(lats, lons, radius=1000.0)
    d1 = default.query(0.0, 1.0)[1]
    d2 = small.query(0.0, 1.0)[1]
    assert d1 == pytest.approx(R * math.radians(1), rel=1e-12)
    assert d2 == pytest.approx(1000.0 * math.radians(1), rel=1e-12)
    limited = NearestIndex(lats, lons, max_distance=100.0)
    assert limited.max_distance == 100.0
    assert limited.query(0.0, 0.5)[0] == 0  # 55.6 km
    i, d = limited.query(0.0, 1.0)  # 111 km: outside the domain, distance still reported
    assert i == -1 and d == pytest.approx(d1)
    assert _df(limited.query_many(A([0.0, 0.0]), A([0.5, 1.0])))["index"].to_list() == [0, -1]


def test_query_many_matches_query_and_releases_gil_threads():
    import threading

    rng = random.Random(3)
    glat, glon = _meshgrid(_frange(-90, 90, 3.0), _frange(0, 357, 3.0))
    index = NearestIndex(A(glat), A(glon))
    qlat, qlon = _random_points(rng, 2000)
    qlat, qlon = A(qlat), A(qlon)
    expected = _df(index.query_many(qlat, qlon))
    results = []

    def work():
        results.append(_df(index.query_many(qlat, qlon)))

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(r.equals(expected) for r in results)
    for k in range(0, 2000, 97):
        assert index.query(qlat[k], qlon[k]) == (expected["index"][k], expected["distance"][k])


@pytest.mark.parametrize("name", ["lambert_small.grib2", "other_grids_small.grib2", "ecmwfaifs0h.grib"])
def test_agrees_with_grib_location_output(resource, name):
    """An index built from get_data's lat / lon arrays gives the same nearest point and distance as GRIB's own."""
    path = resource / name
    seen = set()
    for message in GribReader(str(path)):
        grid = pl.from_arrow(message.get_data())
        key = (message.try_get_key("gridType"), grid.height)
        if key in seen:
            continue
        seen.add(key)
        sample = grid.sample(n=min(30, grid.height), seed=4)
        # grid points themselves and jittered ones near them
        rng = random.Random(5)
        qlat = [max(-89.9, min(89.9, v + rng.uniform(-0.05, 0.05))) for v in sample["Latitudes"].to_list()]
        qlon = [v + rng.uniform(-0.05, 0.05) for v in sample["Longitudes"].to_list()]
        locations = pl.DataFrame({"lat": qlat, "lon": qlon}).to_arrow()
        reader = GribReader(str(path)).with_locations(locations).with_enabled_station_filtering(True)
        # eccodes measures distances on the grid's own sphere: the radius key (metres) or the mean earth axis
        radius = message.try_get_key("radius")
        if not radius or radius < 0:
            radius = (message.get_double_parameter_or_default("earthMajorAxisInMetres", 6371229.0)
                      + message.get_double_parameter_or_default("earthMinorAxisInMetres", 6371229.0)) / 2
        index = NearestIndex(grid["Latitudes"].to_arrow(), grid["Longitudes"].to_arrow(), radius=radius / 1000.0)
        for located in reader:
            if (located.try_get_key("gridType"), pl.from_arrow(located.get_data()).height) != key:
                continue
            out = pl.from_arrow(located.get_data_with_locations()).sort("surrogate_key")
            for row in out.iter_rows(named=True):
                i, d = index.query(row["lat"], row["lon"])
                assert i >= 0
                if key[0].startswith("rotated"):
                    # eccodes searches rotated grids in the rotated frame (so its nearest point and distance are
                    # not the great circle ones, GRIB keeps eccodes for them): only roughly the same
                    assert d == pytest.approx(row["distance"], rel=1e-3)
                else:
                    # the same point (or one exactly as far away, a tie) and so the same distance
                    assert d == pytest.approx(row["distance"], abs=1e-6)
            break


# ---- query_k: the k nearest within a distance -------------------------------------------------------------------


def _brute_k(lats, lons, qlat, qlon, k, max_distance):
    """The k nearest by chord distance (lowest index on ties), kept if the law of cosines distance <= max_distance."""
    q = _unit(qlat, qlon)
    ranked = []
    for i, (la, lo) in enumerate(zip(lats, lons)):
        p = _unit(la, lo)
        ranked.append((sum((a - b) ** 2 for a, b in zip(p, q)), i))
    ranked.sort()
    out = []
    for _, i in ranked[:k]:
        a = math.sin(math.radians(qlat)) * math.sin(math.radians(lats[i])) + math.cos(math.radians(qlat)) * math.cos(
            math.radians(lats[i])
        ) * math.cos(math.radians(lons[i] - (qlon % 360)))
        d = R * math.acos(max(-1.0, min(1.0, a)))
        if d <= max_distance:
            out.append(i)
    return out


@pytest.mark.parametrize("k", [1, 3, 8])
@pytest.mark.parametrize("max_distance", [math.inf, 2500.0, 300.0])
def test_query_k_matches_brute_force(k, max_distance):
    rng = random.Random(k * 7 + (0 if math.isinf(max_distance) else int(max_distance)))
    # random points plus points either side of the 0/360 seam and at the poles
    lats = [rng.uniform(-90, 90) for _ in range(400)] + [90.0, -90.0, 89.9, -89.9, 10.0, 10.0, -20.0, -20.0]
    lons = [rng.uniform(0, 360) for _ in range(400)] + [0.0, 123.0, 45.0, 300.0, 359.9, 0.1, 359.95, 0.05]
    index = NearestIndex(A(lats), A(lons), R)
    queries = [(rng.uniform(-90, 90), rng.uniform(-720, 720)) for _ in range(150)]
    queries += [(90.0, 0.0), (-90.0, 77.0), (10.0, 0.0), (10.0, 360.0), (10.0, -0.02), (-20.0, 359.99), (89.95, 200.0)]
    found = pa.table(
        index.query_k(A([q[0] for q in queries]), A([q[1] for q in queries]), k, None if math.isinf(max_distance) else max_distance)
    ).to_pydict()
    for qi, (qlat, qlon) in enumerate(queries):
        rows = [r for r, q in enumerate(found["query"]) if q == qi]
        assert [found["rank"][r] for r in rows] == list(range(len(rows)))
        assert [found["index"][r] for r in rows] == _brute_k(lats, lons, qlat, qlon, k, max_distance), (qlat, qlon)
        distances = [found["distance"][r] for r in rows]
        assert distances == sorted(distances)
        if rows and k >= 1 and math.isinf(max_distance):  # the nearest has the distance of query()
            assert (found["index"][rows[0]], found["distance"][rows[0]]) == index.query(qlat, qlon)


def test_query_k_first_is_nearest_and_defaults():
    rng = random.Random(3)
    lats = [rng.uniform(-90, 90) for _ in range(300)]
    lons = [rng.uniform(0, 360) for _ in range(300)]
    index = NearestIndex(A(lats), A(lons), R, max_distance=1000.0)
    qs = [(rng.uniform(-90, 90), rng.uniform(0, 360)) for _ in range(100)]
    found = pa.table(index.query_k(A([q[0] for q in qs]), A([q[1] for q in qs]), 4)).to_pydict()
    firsts = {q: (i, d) for q, r, i, d in zip(found["query"], found["rank"], found["index"], found["distance"]) if r == 0}
    for qi, (qlat, qlon) in enumerate(qs):
        i, d = index.query(qlat, qlon)
        # the constructor's max_distance is the default limit, so a nearest point beyond it has no neighbours at all
        assert (qi in firsts) == (i >= 0)
        if i >= 0:
            assert firsts[qi] == (i, d)


def test_query_k_edge_cases():
    index = NearestIndex(A([0.0, 1.0, math.nan]), A([0.0, 1.0, 5.0]), R)
    assert pa.table(index.query_k(A([0.0]), A([0.0]), 0)).num_rows == 0
    assert pa.table(index.query_k(A([math.nan, 95.0]), A([0.0, 0.0]), 2)).num_rows == 0
    got = pa.table(index.query_k(A([0.0]), A([0.0]), 10)).to_pydict()
    assert got["index"] == [0, 1]  # k larger than the points; the NaN point is never returned
    assert NearestIndex(A([]), A([]), R).query_k(A([0.0]), A([0.0]), 3).num_rows == 0
