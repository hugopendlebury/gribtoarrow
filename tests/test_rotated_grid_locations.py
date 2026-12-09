"""Locations on a rotated lat / lon grid.

ecCodes' nearest search on a rotated grid sets ``iteratorDisableUnrotate = 1`` on the message handle and does not set
it back, so every later iterator on that handle returned the points in the rotated frame. The neighbour search
(``neighbours=``, ``nearest="valid"``, ``interpolate="idw"``) built its candidates on the handle the nearest search
had just run on and found points thousands of km away, and ``get_data`` after a location lookup returned rotated
coordinates. The expected answers here come from brute force over the geographic coordinates of a fresh message.
"""

import math
from pathlib import Path

import pyarrow as pa
import pytest

from gribtoarrow import GribReader

ROTATED = Path(__file__).resolve().parent / "wind_rotated_ll_grid_relative.grib2"
EARTH_KM = 6371.229  # the radius of the fixture's earth (shape 6)


def km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_KM * math.asin(min(1.0, math.sqrt(a)))


@pytest.fixture(scope="module")
def grid():
    data = next(iter(GribReader(ROTATED))).get_data()
    return data["Latitudes"].to_pylist(), data["Longitudes"].to_pylist(), data["Values"].to_pylist()


@pytest.fixture(scope="module")
def locations(grid):
    lats, lons, _ = grid
    n = len(lats)
    picks = [n // 3, n // 2, 2 * n // 3]
    # two exact grid points and one between points
    return pa.table(
        {
            "lat": [lats[picks[0]], lats[picks[1]], (lats[picks[2]] + lats[picks[2] + 1]) / 2],
            "lon": [lons[picks[0]], lons[picks[1]], (lons[picks[2]] + lons[picks[2] + 1]) / 2],
        }
    )


def nearest_k(grid, lat, lon, k):
    lats, lons, _ = grid
    ranked = sorted(range(len(lats)), key=lambda i: km(lat, lon, lats[i], lons[i]))
    return [(lats[i], lons[i]) for i in ranked[:k]]


def coordinates(table):
    return list(zip(table["nearestlatitude"].to_pylist(), table["nearestlongitude"].to_pylist()))


def normalise(lon):
    return (lon + 180.0) % 360.0 - 180.0


def same_points(got, want):
    assert len(got) == len(want)
    for (a, b), (c, d) in zip(got, want):
        assert a == pytest.approx(c, abs=1e-4) and normalise(b) == pytest.approx(normalise(d), abs=1e-4), (got, want)


@pytest.mark.parametrize("k", [1, 2, 4])
def test_neighbours_are_the_nearest_grid_points(grid, locations, k):
    message = next(iter(GribReader(ROTATED).with_locations(locations, neighbours=k)))
    table = message.get_data_with_locations()
    got = coordinates(table)
    for row, (lat, lon) in enumerate(zip(locations["lat"].to_pylist(), locations["lon"].to_pylist())):
        want = nearest_k(grid, lat, lon, k)
        mine = got[row * k : (row + 1) * k]
        # the same set of points (ties between equally distant points may come in either order)
        assert sorted((round(a, 4), round(normalise(b), 4)) for a, b in mine) == sorted(
            (round(a, 4), round(normalise(b), 4)) for a, b in want
        )
        for distance, (a, b) in zip(table["distance"].to_pylist()[row * k : (row + 1) * k], mine):
            assert distance == pytest.approx(km(lat, lon, a, b), rel=1e-3, abs=1e-3)
            assert distance < 500  # the grid spacing is 2 degrees: never the 7000 km of the rotated frame


def test_nearest_valid_and_idw_at_a_grid_point(grid, locations):
    lats, lons, values = grid
    exact = locations.slice(0, 1)
    lat, lon = exact["lat"][0].as_py(), exact["lon"][0].as_py()
    index = min(range(len(lats)), key=lambda i: km(lat, lon, lats[i], lons[i]))
    valid = next(iter(GribReader(ROTATED).with_locations(exact, nearest="valid"))).get_data_with_locations()
    same_points(coordinates(valid), [(lats[index], lons[index])])
    assert valid["value"][0].as_py() == pytest.approx(values[index])
    idw = next(iter(GribReader(ROTATED).with_locations(exact, neighbours=4, interpolate="idw")))
    assert idw.get_data_with_locations()["value"][0].as_py() == pytest.approx(values[index])


@pytest.mark.parametrize("options", [{}, {"neighbours": 4}, {"nearest": "valid"}])
def test_get_data_after_a_location_lookup_keeps_geographic_coordinates(grid, locations, options):
    lats, lons, _ = grid
    message = next(iter(GribReader(ROTATED).with_locations(locations, **options)))
    message.get_data_with_locations()
    assert message.get_numeric_parameter_or_default("iteratorDisableUnrotate", 0) == 0
    data = message.get_data()
    assert data["Latitudes"].to_pylist() == pytest.approx(lats)
    assert data["Longitudes"].to_pylist() == pytest.approx(lons)


def test_answers_do_not_depend_on_which_message_builds_the_lookups(locations):
    # sequentially the first message builds both the nearest lookup and the candidates; in parallel others may
    def located(reader):
        return [m.get_data_with_locations() for m in reader]

    sequential = located(GribReader(ROTATED).with_locations(locations, neighbours=4))
    parallel = list(GribReader(ROTATED).with_locations(locations, neighbours=4).map(lambda m: m.get_data_with_locations()))
    assert [coordinates(t) for t in sequential] == [coordinates(t) for t in parallel]
    # every message of the reader agrees on the points
    assert all(coordinates(t) == coordinates(sequential[0]) for t in sequential)
