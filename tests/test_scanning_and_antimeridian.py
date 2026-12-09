"""Scanning direction and grid edges on the antimeridian, for the location path (no numpy).

The test files are message 5 of ``norway.grb`` (GRIB1, regular_ll, 49 x 21 points at 0.05 degrees), rewritten with
ecCodes:

* ``norway_iscans_negatively.grb``: ``grib_set -s swapScanningX=1``. Same points and values, stored east to west
  (``iScansNegatively=1``, first longitude 9.4, last 7).
* ``antimeridian_east_edge_180.grb``: longitudes moved to 177.6 .. 180 (east edge on the antimeridian).
* ``antimeridian_west_edge_minus180.grb``: longitudes moved to -180 .. -177.6 (west edge written as -180, which
  GRIB1 allows).
"""

import itertools

import pyarrow as pa
import pytest

from gribtoarrow import GribReader

_COLUMNS = ["surrogate_key", "distance", "nearestlatitude", "nearestlongitude", "value"]


def _locations(lats, lons):
    return pa.table({"surrogate_key": list(range(len(lats))), "lat": lats, "lon": lons})


def _r(x):
    # the grid iterator computes the longitudes of a reversed row from its other end: equal up to rounding
    return None if x is None else round(x, 9)


def _rows(message, longitudes=None):
    table = message.get_data_with_locations(longitudes=longitudes)
    key, distance, lat, lon, value = (table.column(c).to_pylist() for c in _COLUMNS)
    return sorted(zip(key, map(_r, distance), map(_r, lat), map(_r, lon), value, strict=True))


def _original(resource, locations):
    # message 5 of norway.grb, the source of norway_iscans_negatively.grb
    message = next(itertools.islice(GribReader(str(resource / "norway.grb")).with_locations(locations), 4, None))
    return _rows(message)


def _reversed(resource, locations):
    (message,) = list(GribReader(str(resource / "norway_iscans_negatively.grb")).with_locations(locations))
    assert message.i_scans_negatively()
    return _rows(message)


def test_the_reversed_file_holds_the_same_points_and_values(resource):
    (original,) = itertools.islice(GribReader(str(resource / "norway.grb")), 4, 5)
    (flipped,) = list(GribReader(str(resource / "norway_iscans_negatively.grb")))
    assert not original.i_scans_negatively() and flipped.i_scans_negatively()

    def points(message):
        t = message.get_data()
        lats = map(_r, t.column("Latitudes").to_pylist())
        lons = map(_r, t.column("Longitudes").to_pylist())
        return sorted(zip(lats, lons, t.column("Values").to_pylist(), strict=True))

    a, b = points(original), points(flipped)
    assert len(a) == 49 * 21
    assert a == b
    # stored in the other order: the first point of the reversed file is the east end of the first row
    assert flipped.get_data().column("Longitudes")[0].as_py() == pytest.approx(9.4)


@pytest.mark.parametrize(
    "lats, lons",
    [
        # inside, on grid points, between them, near each corner
        ([58.0, 58.3, 57.81, 58.79, 57.81, 58.79], [7.5, 8.25, 7.01, 7.01, 9.39, 9.39]),
        # exactly on the edges and corners of the grid
        ([57.8, 58.8, 57.8, 58.8, 58.3, 58.3], [7.0, 7.0, 9.4, 9.4, 7.0, 9.4]),
        # the same points written in 0..360 and shifted by whole turns
        ([58.0, 58.0, 58.3], [367.5, -352.5, 728.25]),
        # outside the grid: west, east, north, south (dropped by the area filter in both files)
        ([58.0, 58.0, 59.5, 57.0], [6.5, 9.9, 8.0, 8.0]),
    ],
)
def test_locations_find_the_same_points_whichever_way_the_grid_is_scanned(resource, lats, lons):
    locations = _locations(lats, lons)
    original = _original(resource, locations)
    assert original == _reversed(resource, locations)


def test_locations_outside_are_dropped_on_both_sides_of_a_reversed_grid(resource):
    # the area filter takes the west / east edges from the first / last longitudes, swapped when i scans negatively
    locations = _locations([58.0, 58.0, 58.0], [6.5, 8.0, 9.9])
    rows = _reversed(resource, locations)
    assert [r[0] for r in rows] == [1]


@pytest.mark.parametrize(
    "path, edge",
    [("antimeridian_east_edge_180.grb", 180.0), ("antimeridian_west_edge_minus180.grb", -180.0)],
)
def test_a_location_on_the_antimeridian_is_found_however_it_and_the_grid_edge_are_written(resource, path, edge):
    # 180 and -180 are the same meridian: both spellings of the location find the edge column of the grid, whether
    # the file writes that edge as 180 or -180 (it was dropped by the area filter when the two signs differed)
    locations = _locations([58.0, 58.0, 58.0], [180.0, -180.0, 540.0])
    (message,) = list(GribReader(str(resource / path)).with_locations(locations))
    rows = _rows(message)
    assert [r[0] for r in rows] == [0, 1, 2]
    assert {r[3] for r in rows} == {-180.0}  # the output is normalised into [-180, 180) by default
    assert len({r[4] for r in rows}) == 1
    assert all(r[1] < 1e-3 for r in rows)  # km: the location is on the edge column
    assert {r[3] for r in _rows(message, "file")} == {edge}  # the file's own spelling of the edge
