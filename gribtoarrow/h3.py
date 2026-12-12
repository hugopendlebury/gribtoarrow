"""H3 hexagon indexes (https://h3geo.org) for the tables of gribtoarrow.

An H3 index is a ``uint64`` naming one hexagon (or, twelve times per resolution, a pentagon) of a hierarchical grid
of the globe. A column of them lets a SQL engine join, aggregate and compare data from different grids without any
geometry: ``GROUP BY h3``, ``JOIN ... ON a.h3 = b.h3``, ``h3_cell_to_parent``. DuckDB (the ``h3`` community
extension), Databricks, Snowflake, BigQuery, Athena, Trino, ClickHouse and PostgreSQL all read the ``uint64`` form;
`to_string` gives the hexadecimal text form (kepler.gl, BigQuery's ``h3`` UDFs, JavaScript tools).

The H3 C library (v4, Apache-2.0) is vendored in ``third_party/h3`` and built into the extension: nothing to
install, and every function here works on whole Arrow arrays, with no loop over the rows in Python.

Four ways to get cells:

* **Point binning** (strategy A): `add_h3`, or ``h3_resolution=`` of ``to_table`` / ``to_parquet``, indexes the
  points of the table (the grid points, or with locations the locations) at one resolution. Several grid points fall
  in one hexagon: aggregate them with ``GROUP BY h3``.
* **Hexagon sampling** (strategy B): ``reader.with_h3(cells_or_shapes, resolution)`` reads the value at the *centre*
  of every given hexagon, so every dataset sampled this way has exactly the same cells and joins cell to cell.
  `cells_in_shapes` lists the hexagons of a region.
* **Conservative remapping** (strategy C): ``h3_method="conservative"`` of ``to_table`` / ``to_parquet`` (or
  `remap_conservative`) gives every hexagon the mean of the grid cells that overlap it, weighted by the area of the
  overlap, so area-weighted totals are conserved. Use it for quantities that are summed (precipitation, fluxes,
  emissions), or whenever the hexagons are much coarser than the grid. `conservative_weights` gives the overlap areas
  themselves, to apply them in SQL.
* `suggest_h3_resolution` picks the resolution that suits a grid.

Mixing resolutions. An index carries its resolution, so one column may hold cells of different resolutions, but
``=`` joins and ``GROUP BY`` only ever match cells of the *same* resolution. To combine data indexed at different
resolutions, bring both to the coarser one with ``h3_cell_to_parent``; going finer only duplicates values.

Longitudes are wrapped by `gribtoarrow.normalise_lonlat`, so 0..360 grids and -0.13 / 359.87 give the same cells.
"""

from __future__ import annotations

import math
import re
import sys
from array import array
from collections.abc import Sequence
from typing import Any, Literal, cast

import pyarrow as pa
import pyarrow.compute as _pc

from . import _coords, _core
from . import geometry as _geometry
from . import shapes as _shapes

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = [
    "MAX_RESOLUTION",
    "add_h3",
    "cells",
    "cell_area_km2",
    "cells_in_shapes",
    "conservative_weights",
    "from_string",
    "grid_cell_area_km2",
    "hex_area_km2",
    "pentagons",
    "remap_conservative",
    "suggest_h3_resolution",
    "to_string",
]

#: The finest H3 resolution (0 is the coarsest: 122 cells for the globe)
MAX_RESOLUTION = 15

Method = Literal["bin", "sample"]
Containment = Literal["centre", "full", "overlapping"]
_CONTAINMENT = {"centre": 0, "center": 0, "full": 1, "overlapping": 2}
#: ``to_table(h3_resolution=)``: a resolution, or "auto" to pick one per grid
H3Resolution = int | Literal["auto"]
#: ``to_table(h3_method=)``: bin the points (strategy A) or remap the cells conservatively (strategy C)
H3Method = Literal["point", "conservative"]

_EARTH_RADIUS_KM = 6371.0088
_KM_PER_DEGREE = _EARTH_RADIUS_KM * math.pi / 180.0
#: ``method="bin"``: a hexagon this many times the area of a grid cell has no empty hexagons between its points
_BIN_FACTOR = 2.0
_HEX_STRING = re.compile(r"[0-9a-fA-F]{15,16}")


def _check_resolution(resolution: object) -> int:
    if isinstance(resolution, bool) or not hasattr(resolution, "__index__"):
        raise TypeError(
            f"the H3 resolution must be an integer from 0 to {MAX_RESOLUTION}, not {resolution!r}"
        )
    value = cast(Any, resolution).__index__()
    if not 0 <= value <= MAX_RESOLUTION:
        raise ValueError(
            f"the H3 resolution must be between 0 and {MAX_RESOLUTION}, not {value}"
        )
    return int(value)


def _check_reader_resolution(resolution: object) -> H3Resolution | None:
    """``h3_resolution=`` of the readers: None, an int, or ``"auto"``."""
    if resolution is None or resolution == "auto":
        return cast("H3Resolution | None", resolution)
    if isinstance(resolution, str):
        raise ValueError(
            f"h3_resolution must be None, an integer from 0 to {MAX_RESOLUTION} or 'auto', not {resolution!r}"
        )
    return _check_resolution(resolution)


def _check_method(method: object) -> H3Method:
    """``h3_method=`` of the readers: "point" or "conservative"."""
    if method not in ("point", "conservative"):
        raise ValueError(
            f"h3_method must be 'point' or 'conservative', not {method!r}"
        )
    return cast(H3Method, method)


def _flat(column: pa.Array | pa.ChunkedArray) -> pa.Array:
    return cast(pa.Array, _geometry._flat(column))


def hex_area_km2(resolution: int) -> float:
    """The average area of an H3 hexagon of ``resolution``, in km² (pentagons excluded): 12393 km² at 3, 1770 at 4, 253
    at 5 and 36 at 6."""
    return float(_core.h3_hex_area_km2(_check_resolution(resolution)))


def cells(
    lat: Sequence[Any] | pa.Array | pa.ChunkedArray,
    lon: Sequence[Any] | pa.Array | pa.ChunkedArray,
    resolution: int,
    *,
    invalid_lat: _coords.InvalidLat = "raise",
) -> pa.Array:
    """
    The H3 cell of every point, as a ``uint64`` Arrow array.

    Parameters
    ----------
    lat, lon
        Latitudes and longitudes in degrees, Arrow arrays or any sequence of the same length. Longitudes are wrapped
        into [-180, 180) first by `gribtoarrow.normalise_lonlat` (0..360 grids and -0.13 / 359.87 give the same cell).
    resolution
        0 (the coarsest, 122 cells) to 15. Edge lengths: 69 km at 3, 26 km at 4, 9.9 km at 5, 3.7 km at 6, see
        `hex_area_km2`.
    invalid_lat : {"raise", "clamp", "null"}
        A latitude outside [-90, 90]: ``"raise"`` (default) raises `ValueError`, ``"clamp"`` moves it to +-90,
        ``"null"`` gives a null cell.

    Returns
    -------
    pyarrow.Array
        ``uint64``, one cell per point. Null where the latitude or the longitude is null or NaN, or the longitude is
        infinite. An infinite latitude is outside [-90, 90] and follows ``invalid_lat``.

    Example
    -------
    >>> cells([51.5074], [-0.1278], 5).to_pylist()
    [599686043142266879]
    """
    resolution = _check_resolution(resolution)
    lats, lons = _coords.normalise_lonlat(
        lat, lon, invalid_lat=invalid_lat, _names=("latitude", "longitude")
    )
    return _flat(
        pa.table(_core.h3_latlng_to_cell(_flat(lats), _flat(lons), resolution))["h3"]
    )


def add_h3(
    table: pa.Table,
    resolution: int,
    *,
    name: str = "h3",
    latitude: str | None = None,
    longitude: str | None = None,
    point: _geometry.Point = "location",
    invalid_lat: _coords.InvalidLat = "null",
) -> pa.Table:
    """
    Appends a ``uint64`` column with the H3 cell of every row.

    Parameters
    ----------
    table : pyarrow.Table
        Any table with latitude / longitude columns, e.g. the result of `GribMessage.get_data`.
    resolution : int
        0 to 15, see `cells` and `suggest_h3_resolution`.
    name : str, default "h3"
        The name of the new column. It must not exist yet.
    latitude, longitude : str, optional
        The coordinate columns, found as in `gribtoarrow.geometry.add_geometry` by default (and with the same caveat
        for a table of locations with ``names="v1"``, which has ``lat`` / ``lon`` and ``latitude`` / ``longitude``:
        pass ``latitude="lat", longitude="lon"`` for the locations).
    point : {"location", "grid"}, default "location"
        For a table of ``get_data_with_locations``: index the location itself (``lat`` / ``lon``) or the grid point
        its value came from.
    invalid_lat : {"null", "raise", "clamp"}, default "null"
        As in `cells`; here a bad latitude gives a null cell by default.

    Returns
    -------
    pyarrow.Table
        ``table`` with the cells as its last column.
    """
    resolution = _check_resolution(resolution)
    if (latitude is None) != (longitude is None):
        raise ValueError("pass both latitude= and longitude=, or neither")
    if latitude is None or longitude is None:
        latitude, longitude = _geometry._find_coordinates(
            table, _geometry._check_point(point)
        )
    if name in table.column_names:
        raise ValueError(f"the table already has a column named {name!r}")
    column = cells(
        table.column(latitude),
        table.column(longitude),
        resolution,
        invalid_lat=invalid_lat,
    )
    return table.append_column(name, pa.chunked_array([column], type=pa.uint64()))


# ---- resolution ------------------------------------------------------------------------------------------------


def _steps_km(
    lat1: pa.Array, lon1: pa.Array, lat2: pa.Array, lon2: pa.Array
) -> pa.Array:
    """Great circle distances (km) between the points (lat1, lon1) and (lat2, lon2), degrees."""
    rad = math.pi / 180.0
    phi1, phi2 = pc.multiply(lat1, rad), pc.multiply(lat2, rad)
    half_phi = pc.sin(pc.divide(pc.subtract(phi2, phi1), 2.0))
    half_lam = pc.sin(pc.divide(pc.multiply(pc.subtract(lon2, lon1), rad), 2.0))
    a = pc.add(
        pc.multiply(half_phi, half_phi),
        pc.multiply(
            pc.multiply(pc.cos(phi1), pc.cos(phi2)), pc.multiply(half_lam, half_lam)
        ),
    )
    a = pc.min_element_wise(a, 1.0)
    return cast(pa.Array, pc.multiply(pc.asin(pc.sqrt(a)), 2.0 * _EARTH_RADIUS_KM))


def grid_cell_area_km2(
    lat: pa.Array | pa.ChunkedArray,
    lon: pa.Array | pa.ChunkedArray,
    shape: tuple[int, int] | None = None,
    *,
    largest: bool = False,
) -> float:
    """
    The area (km²) a grid point stands for: the product of the distances to its right and lower neighbours, averaged
    over the grid (a 0.25° global grid gives about 490 km²), or with ``largest`` the largest of them, which on a
    latitude / longitude grid is the cell nearest the equator (772 km² at 0.25°).

    ``lat`` / ``lon`` are the flat points of the grid in scan order; ``shape`` is ``(nj, ni)`` when the grid has a 2-D
    layout. Without it (reduced or unstructured grids) the area is the square of the median distance between
    consecutive points, an approximation.
    """
    lats = _flat(lat).cast(pa.float64())
    lons = _flat(lon).cast(pa.float64())
    n = len(lats)
    if n < 2 or len(lons) != n:
        raise ValueError("the area of a grid cell needs at least 2 points")
    if (
        shape is not None
        and shape[0] >= 2
        and shape[1] >= 2
        and shape[0] * shape[1] == n
    ):
        ni = shape[1]
        m = n - ni - 1
        start = (lats.slice(0, m), lons.slice(0, m))
        right = _steps_km(*start, lats.slice(1, m), lons.slice(1, m))
        down = _steps_km(*start, lats.slice(ni, m), lons.slice(ni, m))
        index = pa.Array.from_buffers(
            pa.int64(), m, [None, pa.py_buffer(array("q", range(m)))]
        )
        column = pc.subtract(index, pc.multiply(pc.divide(index, ni), ni))
        area = pc.multiply(right, down)
        keep = pc.and_(pc.less(column, ni - 1), pc.greater(area, 0.0))
        area = pc.filter(area, pc.fill_null(keep, False))
        if len(area):
            return float((pc.max(area) if largest else pc.mean(area)).as_py())
    step = _steps_km(
        lats.slice(0, n - 1), lons.slice(0, n - 1), lats.slice(1), lons.slice(1)
    )
    step = pc.filter(step, pc.fill_null(pc.greater(step, 0.0), False))
    if not len(step):
        raise ValueError("the points of the grid are all the same")
    median = pc.quantile(step, q=0.5)[0].as_py()
    return float(median) ** 2


def _resolution_for_area(area_km2: float, method: str) -> int:
    areas = [hex_area_km2(r) for r in range(MAX_RESOLUTION + 1)]  # decreasing
    if method == "bin":
        wanted = _BIN_FACTOR * area_km2
        fitting = [r for r, a in enumerate(areas) if a >= wanted]
        return fitting[-1] if fitting else 0
    fitting = [r for r, a in enumerate(areas) if a <= area_km2]
    return fitting[0] if fitting else MAX_RESOLUTION


def suggest_h3_resolution(
    grid: float | Any,
    *,
    latitude: float | None = None,
    method: Method = "bin",
) -> int:
    """
    The H3 resolution that suits a grid.

    Parameters
    ----------
    grid : float, GribMessage or ZarrField
        The grid spacing in degrees (a cell of ``grid`` x ``grid`` degrees), or a message / field, whose own grid is
        sized against its largest cell (binning gaps appear first where cells are largest): on a latitude / longitude
        grid the cell nearest the equator, on a projected grid (Lambert, polar stereographic, Mercator ...) ``Dx * Dy``
        from ``DxInMetres`` / ``DyInMetres``. A rotated, reduced or unstructured GRIB grid has no readable spacing and
        raises `ValueError`: pass an integer resolution instead. For a spacing the cell area depends on the latitude (``latitude``).
    latitude : float, optional
        The latitude at which to take the cell area of a spacing, default 45. Not with a message / field.
    method : {"bin", "sample"}, default "bin"
        ``"bin"``: indexing grid points with ``to_table(h3_resolution=)`` / `add_h3` (strategy A). The finest
        resolution whose hexagon is at least twice the area of a grid cell, which leaves no hexagon between the points
        empty: 0.25° gives 4, 0.5° gives 3. ``"sample"``: reading the grid at the hexagon centres with ``with_h3``
        (strategy B). The coarsest resolution whose hexagon is no larger than a grid cell, so that every grid cell is
        sampled: 0.25° gives 5, 0.5° gives 4.

    Example
    -------
    >>> suggest_h3_resolution(0.25), suggest_h3_resolution(0.25, method="sample")
    (4, 5)
    """
    if method not in ("bin", "sample"):
        raise ValueError(f"method must be 'bin' or 'sample', not {method!r}")
    if hasattr(grid, "_h3_area_km2"):
        if latitude is not None:
            raise ValueError(
                "latitude= applies to a grid spacing, not to a message or field"
            )
        return _resolution_for_area(cast(Any, grid)._h3_area_km2(), method)
    if isinstance(grid, bool) or not isinstance(grid, (int, float)):
        raise TypeError(
            f"grid must be a spacing in degrees or a GRIB message / Zarr field, not {type(grid).__name__}"
        )
    if not (math.isfinite(grid) and grid > 0):
        raise ValueError(
            f"the grid spacing must be a positive number of degrees, not {grid!r}"
        )
    lat = 45.0 if latitude is None else float(latitude)
    if not -90.0 <= lat <= 90.0:
        raise ValueError(f"latitude must be within [-90, 90], not {latitude!r}")
    area = (grid * _KM_PER_DEGREE) ** 2 * math.cos(math.radians(lat))
    return _resolution_for_area(max(area, 1e-9), method)


# ---- strings ---------------------------------------------------------------------------------------------------


def to_string(cells: pa.Array | pa.ChunkedArray) -> pa.Array:
    """
    The hexadecimal text of H3 cells (``"85194ad3fffffff"``), the form of kepler.gl, BigQuery and most JavaScript tools.

    Null stays null.
    """
    flat = _flat(cells)
    if flat.type != pa.uint64():
        flat = flat.cast(pa.uint64())
    flat = pa.concat_arrays([flat])  # offset 0
    n = len(flat)
    raw = bytes(memoryview(flat.buffers()[1])[: 8 * n]) if n else b""
    values = array("Q", raw)
    if sys.byteorder == "little":
        values.byteswap()  # most significant byte first, as hex is written
    text = values.tobytes().hex().encode("ascii")
    fixed = pa.Array.from_buffers(
        pa.binary(16),
        n,
        [flat.buffers()[0], pa.py_buffer(text)],
        null_count=flat.null_count,
    )
    strings = fixed.cast(pa.binary()).cast(pa.string())
    return cast(pa.Array, pc.utf8_ltrim(strings, "0"))


def from_string(text: pa.Array | pa.ChunkedArray | Sequence[str | None]) -> pa.Array:
    """The ``uint64`` H3 cells of hexadecimal strings; null where a string is null or not a valid cell."""
    array_ = (
        text
        if isinstance(text, (pa.Array, pa.ChunkedArray))
        else pa.array(list(text), pa.string())
    )
    flat = _flat(array_)
    if pa.types.is_dictionary(flat.type):
        flat = flat.cast(flat.type.value_type)
    return _flat(pa.table(_core.h3_string_to_cell(flat))["h3"])


# ---- shapes ----------------------------------------------------------------------------------------------------


def cells_in_shapes(
    shapes: Any,
    resolution: int,
    *,
    containment: Containment = "centre",
    label: str | Sequence[str] | None = None,
) -> pa.Table:
    """
    The H3 cells that cover shapes (polyfill).

    Parameters
    ----------
    shapes
        Anything ``with_shapes`` accepts: a GeoJSON file / text / dict, a shapefile, a ``{label: geometry}`` mapping,
        WKT / WKB (needs shapely), an object with ``__geo_interface__`` or a list of those (see
        `gribtoarrow.shapes.read`), or a `gribtoarrow.shapes.ShapeSet`. Polygons and MultiPolygons, holes respected.
    resolution : int
        0 to 15.
    containment : {"centre", "full", "overlapping"}, default "centre"
        ``"centre"``: the centre of the hexagon is inside the shape (every hexagon belongs to at most one of
        several tiling shapes). ``"full"``: the hexagon is entirely inside. ``"overlapping"``: the hexagon touches
        the shape anywhere.
    label
        As in `with_shapes`: the property holding the label of each shape, or one label per shape.

    Returns
    -------
    pyarrow.Table
        Columns ``shape_id`` (uint32, the position of the shape), ``shape`` (its label) and ``h3`` (uint64), sorted by
        shape and then cell, each cell once per shape. A shape too small for any cell has no rows.
    """
    resolution = _check_resolution(resolution)
    if containment not in _CONTAINMENT:
        raise ValueError(
            f"containment must be 'centre', 'full' or 'overlapping', not {containment!r}"
        )
    shape_set = (
        shapes
        if isinstance(shapes, _shapes.ShapeSet)
        else _shapes.read(shapes, label=label)
    )
    # rings keep their antimeridian crossings as unwrapped longitudes: H3 wants them in [-180, 180)
    _, lon = _coords.normalise_lonlat(
        shape_set.y, shape_set.x, invalid_lat="clamp", _names=("y", "x")
    )
    found = pa.table(
        _core.h3_polygon_to_cells(
            _flat(lon),
            shape_set.y,
            shape_set.ring_offsets,
            shape_set.part_offsets,
            shape_set.shape_offsets,
            resolution,
            _CONTAINMENT[containment],
        )
    )
    ids = found.column("shape_id")
    labels = pc.take(pa.array(shape_set.labels, pa.string()), ids.cast(pa.int64()))
    return pa.table({"shape_id": ids, "shape": labels, "h3": found.column("h3")})


# ---- hooks of the readers ------------------------------------------------------------------------------------------


def _has_coordinates(table: pa.Table) -> bool:
    return any(
        lat in table.column_names and lon in table.column_names
        for lat, lon in _geometry.COORDINATE_COLUMNS
    )


def for_reader(
    reader: Any,
    table: pa.Table,
    resolution: H3Resolution,
    field: Any = None,
    point: _geometry.Point = "location",
) -> pa.Table:
    """`add_h3` for the tables of the readers (``h3_resolution=`` of ``to_table`` / ``to_parquet``). ``"auto"`` takes the
    resolution of the grid of ``field`` (cached per grid by the reader). The empty table of a reader which matched no
    field may have no coordinate columns: it gets the (empty) column all the same."""
    if resolution == "auto":
        if field is None:
            if table.num_rows:
                raise ValueError(
                    "h3_resolution='auto' needs the field to take the grid from"
                )
            return table.append_column("h3", pa.chunked_array([], type=pa.uint64()))
        resolution = reader._auto_h3_resolution(field)
    if table.num_rows == 0 and not _has_coordinates(table):
        return table.append_column("h3", pa.chunked_array([], type=pa.uint64()))
    return add_h3(table, cast(int, resolution), point=point)


# ---- locations of with_h3 --------------------------------------------------------------------------------------------


def _as_cell_table(source: Any) -> pa.Table | None:
    """``source`` as a table with an ``h3`` column when it holds cells (an array of uint64 or hex strings, a list of
    them, or a table with an ``h3`` column), else None (it is shapes)."""
    if isinstance(source, (pa.Array, pa.ChunkedArray)):
        return pa.table({"h3": _cells_column(source)})
    if isinstance(source, (list, tuple, range)):
        if source and all(
            isinstance(v, int) and not isinstance(v, bool) for v in source
        ):
            return pa.table({"h3": pa.array(list(source), pa.uint64())})
        if source and all(
            isinstance(v, str) and _HEX_STRING.fullmatch(v) for v in source
        ):
            return pa.table({"h3": from_string(list(source))})
        return None
    if isinstance(source, pa.Table) or hasattr(source, "__arrow_c_stream__"):
        table = source if isinstance(source, pa.Table) else pa.table(source)
        if "h3" not in table.column_names:
            return None
        index = table.schema.get_field_index("h3")
        return table.set_column(
            index, "h3", pa.chunked_array([_cells_column(table.column("h3"))])
        )
    return None


def _cells_column(column: pa.Array | pa.ChunkedArray) -> pa.Array:
    flat = _flat(column)
    kind = flat.type
    if pa.types.is_dictionary(kind):
        flat = flat.cast(kind.value_type)
        kind = flat.type
    if pa.types.is_string(kind) or pa.types.is_large_string(kind):
        return from_string(flat)
    if pa.types.is_integer(kind):
        try:
            return cast(pa.Array, flat.cast(pa.uint64()))
        except pa.ArrowInvalid:
            raise ValueError("H3 cells must not be negative") from None
    raise TypeError(f"H3 cells must be uint64 or hexadecimal strings, not {kind}")


def location_table(source: Any, resolution: int | None) -> pa.Table:
    """The locations (``lat`` / ``lon`` and pass through columns) for ``with_h3``: the centres of the cells of
    ``source``, which is cells (an array, a list, a table with an ``h3`` column) or shapes (then ``resolution`` is the
    resolution of the cells covering them)."""
    table = _as_cell_table(source)
    if table is None:
        if resolution is None:
            raise ValueError(
                "with_h3 needs resolution= to cover shapes with cells (cells need none): pass the resolution, "
                "e.g. suggest_h3_resolution(0.25, method='sample'). Input that is not uint64 cells, H3 hex strings "
                "or a table with an 'h3' column is read as shapes"
            )
        table = cells_in_shapes(source, resolution)
    elif resolution is not None:
        raise ValueError(
            "resolution= applies to shapes: the cells given carry their own resolution"
        )
    for name in ("lat", "lon"):
        if name in table.column_names:
            raise ValueError(
                f"with_h3 adds the columns lat and lon (the centres of the cells), but the table has {name!r}"
            )
    column = _flat(table.column("h3"))
    centres = pa.table(_core.h3_cell_to_latlng(column))
    broken = pc.sum(
        pc.cast(
            pc.and_(
                centres["latitude"].is_null(), pa.chunked_array([column.is_valid()])
            ),
            pa.int64(),
        )
    ).as_py()
    if broken:
        raise ValueError(
            f"{broken} of the H3 cells are not valid indexes (is the data really H3, or at least 15 hex digits?)"
        )
    table = table.append_column("lat", centres["latitude"]).append_column(
        "lon", centres["longitude"]
    )
    return table.filter(pc.is_valid(table["h3"]))


# ---- conservative remapping (strategy C) -----------------------------------------------------------------------------


def _build_weights(field: Any, resolution: int) -> _core.H3Weights:
    """The overlap areas of the cells of the grid of ``field`` with the hexagons of ``resolution`` (not cached)."""
    resolution = _check_resolution(resolution)
    if not hasattr(field, "_h3_grid"):
        raise ValueError(
            "h3_method='conservative' needs a GRIB message or a Zarr field, not "
            f"{type(field).__name__}"
        )
    lat, lon, shape = field._h3_grid()
    if shape is None:
        raise ValueError(
            "h3_method='conservative' needs a structured grid with a 2-D layout (it has the same restriction as "
            f"geometry='polygon'), not gridType {_grid_type(field)!r} with {len(lat)} points"
        )
    nj, ni = shape
    return _core.h3_conservative_weights(lat, lon, nj, ni, resolution)


def _grid_type(field: Any) -> str:
    try:
        return str(field.get_string_parameter_or_default("gridType", ""))
    except AttributeError:
        return ""


def _weights_of(field: Any, resolution: int) -> _core.H3Weights:
    """The weights of ``field``: cached by its reader when it has one."""
    reader = getattr(field, "_reader", None)
    if reader is not None and hasattr(reader, "_h3_weights"):
        return cast(_core.H3Weights, reader._h3_weights(field, _check_resolution(resolution)))
    return _build_weights(field, resolution)


def conservative_weights(field: Any, resolution: int) -> pa.Table:
    """
    The overlap areas between the cells of the grid of ``field`` and the H3 hexagons of ``resolution``.

    Parameters
    ----------
    field : GribMessage or ZarrField
        A field with a structured grid (a 2-D layout of points: regular, rotated, projected; not reduced Gaussian).
    resolution : int
        The H3 resolution, 0 to 15.

    Returns
    -------
    pyarrow.Table
        Columns ``h3`` (``uint64``), ``point_index`` (``int64``, the row of ``field.get_data()``) and ``overlap_km2``
        (``float64``, the area of the intersection of the grid cell and the hexagon on a sphere of radius
        6371.0088 km), sorted by ``h3`` then ``point_index``. Apply them yourself (a ``JOIN`` on ``point_index`` and a
        ``SUM(value * overlap_km2) / SUM(overlap_km2) GROUP BY h3``), or use `remap_conservative`.

    Raises
    ------
    ValueError
        A grid without a 2-D layout.
    """
    return pa.table(_weights_of(field, resolution).to_arrow())


def remap_conservative(field: Any, resolution: int) -> pa.Table:
    """
    The values of ``field`` remapped to the H3 hexagons of ``resolution``: each hexagon gets the mean of the grid cells
    overlapping it, weighted by the area of the overlap, over the cells that have a value.

    Returns
    -------
    pyarrow.Table
        One row per hexagon that overlaps a cell, sorted by ``h3``: ``h3`` (``uint64``), ``latitude`` and ``longitude``
        (the centre of the hexagon), ``value`` (``float64``, null where every overlapping cell is missing) and
        ``coverage`` (``float64``, the area of the valid cells inside the hexagon divided by the area of the hexagon:
        1 inside the grid, less at the edge of a regional grid and where cells are missing).
        Summed over the hexagons, ``value * coverage * cell_area_km2(h3)`` is the sum over the cells of
        ``value * cell area``.

    Raises
    ------
    ValueError
        A grid without a 2-D layout.
    """
    weights = _weights_of(field, resolution)
    values = _flat(field.get_data(names="legacy", longitudes="file", missing="null").column("Values"))
    return pa.table(weights.apply(values))


def cell_area_km2(cells: pa.Array | pa.ChunkedArray) -> pa.Array:
    """The exact area of every H3 cell (``float64``, km² on a sphere of radius 6371.0088 km, the one the conservative
    remapping uses: the cells of a resolution add up to 4πR²); null for a null or invalid cell."""
    column = _cells_column(cells)
    return cast(pa.Array, pa.table(_core.h3_cell_area_km2(column)).column("area_km2").combine_chunks())


def pentagons(resolution: int) -> pa.Array:
    """The 12 pentagon cells of ``resolution`` (``uint64``)."""
    column = pa.table(_core.h3_pentagons(_check_resolution(resolution))).column("h3")
    return cast(pa.Array, column.combine_chunks())
