"""Nearest grid points of locations on the grid of a Zarr variable (the search behind `ZarrField.get_data_with_locations`).

The semantics are those of ``GribMessage.get_data_with_locations`` (see ``src/gribmessage.cpp``):

* **Regular lat / lon grids** (1-D ``latitude`` and ``longitude`` axes, uniformly spaced within a tolerance, in
  either dimension order, ascending or descending, longitudes 0..360 or -180..180) use the bounding box rule of
  GRIB's ``regular_ll``: a location is inside the grid if its latitude is between the first and last latitude and,
  unless the longitudes cover the globe (a span of at least 359 degrees, or 359.999 with one more step), its longitude
  is between the first and last longitude (both compared in -180..180, so a box over the antimeridian works). The
  nearest point is found by O(1) arithmetic: the two bracketing rows and columns (wrapping at the seam of a global
  grid) give four candidates, of which the closest by great circle distance wins. No tree is built.
* **Other grids** (curvilinear 2-D latitude / longitude, ``coords=``, unstructured, and 1-D axes that are not
  uniform) use `_core.NearestIndex` (an exact k-d tree, built once per grid). Curvilinear and unstructured grids have no
  bounding box, so a location is inside the grid if its nearest point is within a tolerance, as GRIB does for lambert
  and the like: ``0.75 * sqrt(dx^2 + dy^2)`` with the median spacing of the grid along each index dimension of a
  2-D grid (GRIB: the ``DxInMetres`` / ``DyInMetres`` keys, the same thing for a projection), or
  ``1.5 * median nearest neighbour spacing`` for an unstructured grid (GRIB's rule when there is no Dx / Dy). Non-uniform
  1-D axes keep the bounding box rule, with the tree only doing the search.
* Distances are in km, by the spherical law of cosines (eccodes' ``geographic_distance_spherical``) on a sphere of
  radius ``earth_radius`` (the ``grid_mapping`` attribute, in metres) or 6371.229 km, the default of GRIB.
  The nearest latitude / longitude are the coordinates of the grid point as stored.
* A location with a null / NaN / out of range coordinate is never inside.
"""

from __future__ import annotations

import math
from typing import Any, Literal, NamedTuple

import pyarrow as pa
import pyarrow.compute as _pc

from . import _core, shapes

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

#: GRIB's default earth radius (km)
DEFAULT_RADIUS_KM = 6371.229

#: the relative deviation of a coordinate step from the mean step which still counts as a uniform axis
_UNIFORM_TOLERANCE = 1e-3


class GridAxes(NamedTuple):
    """The 1-D axes of a lat / lon grid and the order of its spatial dimensions."""

    lat: pa.Array
    lon: pa.Array
    lat_major: bool  # the grid is (lat, lon) in C order; False: (lon, lat)


class Hits(NamedTuple):
    """The locations inside the grid and their nearest grid points (one entry per location inside)."""

    rows: pa.Array  # int64: row of the location in the locations table
    index: pa.Array  # int64: flat position of the nearest point in the spatial dimensions of the variable
    distance: pa.Array  # float64, km
    nearest_latitude: pa.Array
    nearest_longitude: pa.Array


class Candidates(NamedTuple):
    """The k nearest grid points within a distance of the locations of `Hits`, nearest first (the cached table
    behind ``nearest="valid"`` and ``neighbours=k``). One entry per candidate, grouped by location."""

    query: pa.Array  # int64: position of the location in `Hits`
    index: pa.Array  # int64: flat position of the grid point (the items the partial read planner must fetch)
    distance: pa.Array  # float64, km
    latitude: pa.Array
    longitude: pa.Array
    weight: pa.Array | None = None  # float64: of a bilinear interpolation (`find_bilinear`)


#: how many candidates per location nearest="valid" keeps at least (the same constant as ``kValidCandidateDepth`` in
#: gribmessage.cpp): the nearest cells, more than a 75 km radius holds on a 0.25 degree grid
VALID_CANDIDATE_DEPTH = 48


def _f64(values: pa.Array) -> pa.Array:
    return pc.fill_null(values.cast(pa.float64()), math.nan)


def distance_km(radius: float, qlat: pa.Array, qlon: pa.Array, glat: pa.Array, glon: pa.Array) -> pa.Array:
    """eccodes' spherical law of cosines distance (km) between location and grid point arrays (degrees).

    The query longitude is taken to 0..360 first (``normaliseLongitude360``) and the result is 0 for the identical point.
    """
    qlon360 = pc.subtract(qlon, pc.multiply(pc.floor(pc.divide(qlon, 360.0)), 360.0))
    rad = math.pi / 180.0
    rlat1, rlat2 = pc.multiply(qlat, rad), pc.multiply(glat, rad)
    dlon = pc.multiply(pc.subtract(glon, qlon360), rad)
    a = pc.add(pc.multiply(pc.sin(rlat1), pc.sin(rlat2)), pc.multiply(pc.multiply(pc.cos(rlat1), pc.cos(rlat2)), pc.cos(dlon)))
    a = pc.max_element_wise(pc.min_element_wise(a, 1.0), -1.0)
    d = pc.multiply(pc.acos(a), radius)
    same = pc.and_(pc.equal(qlat, glat), pc.equal(qlon360, glon))
    return pc.if_else(same, 0.0, d)


def _in_range_lon(lon: pa.Array) -> pa.Array:
    """-180..180 like the box test of GRIB: only values outside the range are reduced (``fmod``)."""
    outside = pc.or_(pc.greater(lon, 180.0), pc.less(lon, -180.0))
    reduced = pc.subtract(lon, pc.multiply(pc.trunc(pc.divide(lon, 360.0)), 360.0))
    reduced = pc.if_else(pc.greater(reduced, 180.0), pc.subtract(reduced, 360.0), reduced)
    reduced = pc.if_else(pc.less(reduced, -180.0), pc.add(reduced, 360.0), reduced)
    return pc.if_else(outside, reduced, lon)


def _standard_lon(lon: float) -> float:
    return lon - 360.0 if lon > 180.0 else lon


def _step(axis: pa.Array) -> float:
    n = len(axis)
    if n < 2:
        return 0.0
    return (axis[n - 1].as_py() - axis[0].as_py()) / (n - 1)


def is_uniform(axis: pa.Array) -> bool:
    """Strictly monotonic with every step within `_UNIFORM_TOLERANCE` of the mean one."""
    n = len(axis)
    if n < 2:
        return n == 1 and math.isfinite(axis[0].as_py() or math.nan)
    step = _step(axis)
    if not math.isfinite(step) or step == 0.0:
        return False
    steps = pc.subtract(axis.slice(1), axis.slice(0, n - 1))
    deviation = pc.max(pc.abs(pc.subtract(steps, step))).as_py()
    return deviation is not None and deviation <= _UNIFORM_TOLERANCE * abs(step)


def _global_longitude(lons: pa.Array) -> bool:
    """The longitudes cover the globe, so the first / last longitude are not a bounding box (GRIB's ``isGlobal``)."""
    lon_first, lon_last = lons[0].as_py(), lons[len(lons) - 1].as_py()
    span = lon_first - lon_last if lon_last < lon_first else lon_last - lon_first
    if span < 0:
        span += 360.0
    return span >= 359.0 or (span + abs(_step(lons))) >= 359.999


def _bounding_box(axes: GridAxes, qlat: pa.Array, qlon: pa.Array) -> pa.Array:
    """Boolean mask of the locations inside the lat / lon box of the grid (the rule of ``getLocationsInArea``)."""
    lats, lons = axes.lat, axes.lon
    first, last = lats[0].as_py(), lats[len(lats) - 1].as_py()
    lat_ok = pc.and_(pc.greater_equal(qlat, min(first, last)), pc.less_equal(qlat, max(first, last)))
    if _global_longitude(lons):
        return lat_ok
    lon_first, lon_last = lons[0].as_py(), lons[len(lons) - 1].as_py()
    negative = lon_last < lon_first  # i scans negatively
    low = _standard_lon(lon_last if negative else lon_first)
    high = _standard_lon(lon_first if negative else lon_last)
    lon = _in_range_lon(qlon)
    if low > high:  # over the antimeridian
        lon_ok = pc.or_(pc.greater_equal(lon, low), pc.less_equal(lon, high))
    else:
        lon_ok = pc.and_(pc.greater_equal(lon, low), pc.less_equal(lon, high))
    return pc.and_(lat_ok, lon_ok)


def _bracket(position: pa.Array, n: int) -> tuple[pa.Array, pa.Array]:
    """The two grid indexes either side of a fractional position along an axis of n points (clipped to the axis)."""
    if n < 2:
        zero = pc.cast(pc.multiply(position, 0), pa.int64())
        return zero, zero
    low = pc.cast(pc.max_element_wise(pc.min_element_wise(pc.floor(position), float(n - 2)), 0.0), pa.int64())
    return low, pc.add(low, 1)


def _regular_nearest(
    axes: GridAxes, radius: float, qlat: pa.Array, qlon: pa.Array
) -> tuple[pa.Array, pa.Array, pa.Array, pa.Array]:
    """Flat index, distance and nearest latitude / longitude by index arithmetic on uniform axes."""
    lats, lons = axes.lat, axes.lon
    n_lat, n_lon = len(lats), len(lons)
    lat0, dlat = lats[0].as_py(), _step(lats)
    lon0, dlon = lons[0].as_py(), _step(lons)

    # rows: bracketing indexes of the latitude
    i0, i1 = _bracket(pc.divide(pc.subtract(qlat, lat0), dlat) if n_lat > 1 else qlat, n_lat)

    # columns: longitude measured in the direction of the axis, in 0..360, so any convention (and the seam) works
    if n_lon > 1:
        sign = 1.0 if dlon > 0 else -1.0
        offset = pc.multiply(pc.subtract(qlon, lon0), sign)
        offset = pc.subtract(offset, pc.multiply(pc.floor(pc.divide(offset, 360.0)), 360.0))
        position = pc.divide(offset, abs(dlon))
        if _global_longitude(lons):
            j0 = pc.cast(pc.min_element_wise(pc.floor(position), float(n_lon - 1)), pa.int64())
            j1 = pc.cast(pc.subtract(pc.add(j0, 1), pc.multiply(pc.cast(pc.equal(j0, n_lon - 1), pa.int64()), n_lon)), pa.int64())
        else:
            j0, j1 = _bracket(position, n_lon)
    else:
        j0 = j1 = pc.cast(pc.multiply(qlon, 0), pa.int64())

    best: tuple[pa.Array, pa.Array, pa.Array, pa.Array] | None = None
    for i in (i0, i1):
        for j in (j0, j1):
            flat = pc.add(pc.multiply(i, n_lon), j) if axes.lat_major else pc.add(pc.multiply(j, n_lat), i)
            glat, glon = lats.take(i).cast(pa.float64()), lons.take(j).cast(pa.float64())
            d = distance_km(radius, qlat, qlon, glat, glon)
            candidate = (flat, d, glat, glon)
            if best is None:
                best = candidate
                continue
            better = pc.or_(pc.less(d, best[1]), pc.and_(pc.equal(d, best[1]), pc.less(flat, best[0])))
            best = tuple(pc.if_else(better, c, b) for c, b in zip(candidate, best))  # type: ignore[assignment]
    assert best is not None
    return best


def _neighbour_tolerance(lat: pa.Array, lon: pa.Array, shape: tuple[int, ...], radius: float) -> float:
    """``0.75 * sqrt(dx^2 + dy^2)`` (km): the median spacing along each index dimension of a 2-D grid of ~64 samples."""
    ny, nx = shape
    if ny < 2 or nx < 2:
        return math.inf
    count = len(lat)
    step = max(1, count // 64)
    flat = pa.array(range(0, count, step), pa.int64())
    flat = pc.filter(flat, pc.and_(pc.less(pc.subtract(flat, pc.multiply(pc.divide(flat, nx), nx)), nx - 1), pc.less(pc.divide(flat, nx), ny - 1)))
    if len(flat) == 0:
        return math.inf
    here_lat, here_lon = lat.take(flat), lon.take(flat)
    medians = []
    for offset in (1, nx):
        there = pc.add(flat, offset)
        d = distance_km(radius, _f64(here_lat), _f64(here_lon), _f64(lat.take(there)), _f64(lon.take(there)))
        d = pc.filter(d, pc.is_finite(d))
        if len(d) == 0:
            return math.inf
        medians.append(sorted(d.to_pylist())[len(d) // 2])
    return 0.75 * math.hypot(*medians)


def _unstructured_tolerance(lat: pa.Array, lon: pa.Array, radius: float) -> float:
    """``1.5 * median nearest neighbour spacing`` (km) of ~64 sample points, searched among the other points."""
    count = len(lat)
    if count < 3:
        return math.inf
    step = max(1, count // 64)
    sample = pa.array(range(0, count, step), pa.int64())
    rest = pc.invert(pc.is_in(pa.array(range(count), pa.int64()), value_set=sample))
    index = _core.NearestIndex(pc.filter(lat, rest), pc.filter(lon, rest), radius)
    found = pa.table(index.query_many(lat.take(sample), lon.take(sample)))
    d = found.column("distance").combine_chunks()
    d = pc.filter(d, pc.is_finite(d))
    if len(d) == 0:
        return math.inf
    return 1.5 * sorted(d.to_pylist())[len(d) // 2]


def find_nearest(
    lat: pa.Array,
    lon: pa.Array,
    shape: tuple[int, ...],
    axes: GridAxes | None,
    radius: float,
    locations_lat: pa.Array,
    locations_lon: pa.Array,
    *,
    force_tree: bool = False,
) -> Hits:
    """The locations inside the grid and their nearest grid points.

    ``lat`` / ``lon`` are the flat coordinates of every grid point, ``shape`` the shape of the spatial dimensions and
    ``axes`` the 1-D axes of a lat / lon grid (None if the grid is not one). ``force_tree`` always uses the tree
    (a test hook: the answers must be the same).
    """
    qlat, qlon = _f64(locations_lat), _f64(locations_lon)
    valid = pc.and_(pc.and_(pc.is_finite(qlat), pc.is_finite(qlon)), pc.and_(pc.greater_equal(qlat, -90.0), pc.less_equal(qlat, 90.0)))

    if axes is not None and len(axes.lat) > 0 and len(axes.lon) > 0:
        inside = pc.and_(valid, _bounding_box(axes, qlat, qlon))
        rows = pc.indices_nonzero(inside)
        qlat, qlon = qlat.take(rows), qlon.take(rows)
        if not force_tree and is_uniform(axes.lat) and is_uniform(axes.lon):
            index, d, nlat, nlon = _regular_nearest(axes, radius, qlat, qlon)
            return Hits(rows, index, d, nlat, nlon)
        tolerance = math.inf
    else:
        rows = pc.indices_nonzero(valid)
        qlat, qlon = qlat.take(rows), qlon.take(rows)
        if len(shape) == 2:
            tolerance = _neighbour_tolerance(lat, lon, shape, radius)
        else:
            tolerance = _unstructured_tolerance(lat, lon, radius)

    tree = _core.NearestIndex(lat, lon, radius)
    found = pa.table(tree.query_many(qlat, qlon))
    index = found.column("index").combine_chunks()
    d = found.column("distance").combine_chunks()
    keep = pc.and_(pc.greater_equal(index, 0), pc.less_equal(d, tolerance))
    rows, index, d = pc.filter(rows, keep), pc.filter(index, keep), pc.filter(d, keep)
    return Hits(rows, index, d, lat.take(index), lon.take(index))


#: the most (shape, grid point) memberships of one grid: the indexes are int32 on the GRIB side, and a bigger selection
#: is a mistake in nearly every case
MAX_MEMBERSHIPS = 2**31 - 1


def find_in_shapes(
    lat: pa.Array,
    lon: pa.Array,
    shape: tuple[int, ...],
    axes: GridAxes | None,
    radius: float,
    shape_set: shapes.ShapeSet,
    cells: Literal["centre", "touched", "fraction"],
    nearest_if_empty: bool,
) -> tuple[Hits, pa.Array | None]:
    """The grid points inside the shapes (``cells`` as in `gribtoarrow.shapes.contains`), by shape then grid point.

    Returns `Hits` with ``rows`` the shape ids, ``index`` the flat positions of the points in the spatial dimensions
    and a null ``distance``, and the float32 ``fraction`` of each (None unless ``cells="fraction"``). With
    ``nearest_if_empty`` a shape without any point gets the point nearest to its representative point (as locations
    do, including the domain test: a representative point outside the grid leaves the shape empty), in its place.
    """
    if axes is not None and len(axes.lat) > 0 and len(axes.lon) > 0:
        member = shapes.contains_regular(shape_set, axes.lat, axes.lon, axes.lat_major, cells)
    else:
        member = shapes.contains(shape_set, lat, lon, cells, shape if len(shape) == 2 else None)
    ids = member.column("shape_id").combine_chunks().cast(pa.int64())
    index = member.column("point_index").combine_chunks()
    fraction = member.column("fraction").combine_chunks() if cells == "fraction" else None

    if nearest_if_empty:
        empty = pc.indices_nonzero(pc.invert(pc.is_in(pa.array(range(len(shape_set)), pa.int64()), ids)))
        if len(empty):
            rep_lat, rep_lon = shapes.representative_points(shape_set)
            qlat = pa.array(rep_lat, pa.float64()).take(empty)
            qlon = pa.array(rep_lon, pa.float64()).take(empty)
            found = find_nearest(lat, lon, shape, axes, radius, qlat, qlon)
            if len(found.rows):
                ids = pa.concat_arrays([ids, empty.take(found.rows).cast(pa.int64())])
                index = pa.concat_arrays([index, found.index])
                if fraction is not None:
                    fraction = pa.concat_arrays([fraction, pa.array([1.0] * len(found.rows), pa.float32())])
                # the shapes were empty, so putting them in their place is a sort by shape id
                order = pc.sort_indices(pa.table({"s": ids, "n": pa.array(range(len(ids)), pa.int64())}), [("s", "ascending"), ("n", "ascending")])
                ids, index = ids.take(order), index.take(order)
                if fraction is not None:
                    fraction = fraction.take(order)
    if len(ids) > MAX_MEMBERSHIPS:
        raise ValueError("The shapes select more than 2^31 grid points on one grid: use fewer or smaller shapes")
    nulls = pa.nulls(len(ids), pa.float64())
    return Hits(ids, index, nulls, lat.take(index), lon.take(index)), fraction


def find_candidates(
    lat: pa.Array,
    lon: pa.Array,
    radius: float,
    hits: Hits,
    locations_lat: pa.Array,
    locations_lon: pa.Array,
    depth: int,
    max_distance: float | None,
) -> Candidates:
    """The ``depth`` nearest grid points within ``max_distance`` km (None: no limit) of the locations inside the grid
    (``hits.rows``), by the k-d tree, with the distances of the nearest point search."""
    qlat, qlon = _f64(locations_lat).take(hits.rows), _f64(locations_lon).take(hits.rows)
    tree = _core.NearestIndex(lat, lon, radius)
    found = pa.table(tree.query_k(qlat, qlon, depth, max_distance))
    index = found.column("index").combine_chunks()
    return Candidates(
        found.column("query").combine_chunks(),
        index,
        found.column("distance").combine_chunks(),
        lat.take(index),
        lon.take(index),
    )


def find_bilinear(
    lat: pa.Array,
    lon: pa.Array,
    axes: GridAxes | None,
    radius: float,
    hits: Hits,
    locations_lat: pa.Array,
    locations_lon: pa.Array,
) -> Candidates:
    """The corners of the grid cell around each location inside the grid (``hits.rows``) and their bilinear weights, as
    GRIB finds them (see ``src/bilinear.hpp``). ValueError if the grid is not in rows of constant latitude."""
    qlat, qlon = _f64(locations_lat).take(hits.rows), _f64(locations_lon).take(hits.rows)
    order = None
    if axes is not None and not axes.lat_major:  # (lon, lat): the points row by row
        n_lat, n_lon = len(axes.lat), len(axes.lon)
        order = pa.array([j * n_lat + i for i in range(n_lat) for j in range(n_lon)], pa.int64())
    grid_lat, grid_lon = (lat, lon) if order is None else (lat.take(order), lon.take(order))
    found = pa.table(_core._bilinearPoints(_f64(grid_lat), _f64(grid_lon), radius, qlat, qlon))
    index = found.column("index").combine_chunks()
    if order is not None:
        index = order.take(index)
    return Candidates(
        found.column("query").combine_chunks(),
        index,
        found.column("distance").combine_chunks(),
        lat.take(index),
        lon.take(index),
        found.column("weight").combine_chunks(),
    )


def select(
    candidates: Candidates,
    values: pa.Array,
    locations: int,
    neighbours: int,
    valid: bool,
    idw: bool,
    bilinear: bool = False,
) -> pa.Table:
    """The rows of the locations from the values at their candidates (aligned with ``candidates.index``): the same
    choice as GRIB makes (see ``src/candidates.hpp``). Columns ``row_index`` (position in `Hits`), ``distance``,
    ``nearestlatitude``, ``nearestlongitude``, ``value`` and, when there are several rows per location, ``rank``."""
    return pa.table(
        _core._selectCandidates(
            locations,
            candidates.query.cast(pa.float64()),
            candidates.distance,
            candidates.latitude,
            candidates.longitude,
            values.cast(pa.float64()),
            neighbours,
            valid,
            idw,
            candidates.weight if bilinear else None,
        )
    )
