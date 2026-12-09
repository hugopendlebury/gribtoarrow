"""Geometry for the tables of gribtoarrow: GeoArrow columns (grid points, grid cells) and GeoParquet metadata.

Every table gribtoarrow returns carries WGS84 coordinates as plain float columns. `add_geometry` appends a
``geometry`` column built from them, so that GeoArrow aware tools (lonboard, GeoPandas >= 1.0, geoarrow-rs, DuckDB,
polars as an extension type) see points without any glue, and the table's schema metadata gets a GeoParquet ``geo``
entry, so that writing the table to Parquet gives a GeoParquet file (QGIS / GDAL, DuckDB spatial, GeoPandas,
BigQuery, ...).

Two encodings are offered:

``"point"``
    GeoArrow native ``geoarrow.point``: a ``struct<x: double, y: double>``. No copy of the coordinates beyond the
    longitude wrap, the fastest for Arrow consumers. In Parquet this is GeoParquet 1.1's native ``point`` encoding.
``"wkb"``
    GeoArrow ``geoarrow.wkb``: well known binary, 21 bytes a point. GeoParquet 1.0's encoding, read by every
    GeoParquet reader, so use it for files that must open everywhere.

The same two encodings exist for the *cells* of the grid (`cell_polygons`, `add_cell_polygons`; ``geometry="polygon"``
and ``"polygon_wkb"`` of ``to_table`` / ``to_parquet``): each row is a point of the grid and its geometry the polygon
of the cell around it, the cell bounds that ``with_shapes(cells="touched")`` uses, so that the grid itself can be drawn
as a choropleth, intersected with regions or exported to GIS.

``"polygon"``
    GeoArrow native ``geoarrow.polygon`` (``list<list<struct<x, y>>>``, one ring of 5 vertices a cell, counter
    clockwise). GeoParquet 1.1's native ``polygon`` encoding.
``"polygon_wkb"``
    GeoArrow ``geoarrow.wkb`` of Polygons, 93 bytes a cell. GeoParquet 1.0's encoding.

Only pyarrow is needed: the extension types are carried as field metadata (``ARROW:extension:name``), which is how
the Arrow C data interface, Parquet and the consumers above exchange them. Install ``geoarrow-pyarrow`` if you want
pyarrow itself to present the column as a geoarrow extension type.
"""

from __future__ import annotations

import json
import sys
from array import array
from typing import Any, Literal, cast

import pyarrow as pa
import pyarrow.compute as _pc

from . import _coords, _core, _names

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = [
    "COORDINATE_COLUMNS",
    "Encoding",
    "PointEncoding",
    "PolygonEncoding",
    "Point",
    "add_cell_polygons",
    "add_geometry",
    "cell_polygons",
    "geometry_field",
    "points",
]

PointEncoding = Literal["point", "wkb"]
PolygonEncoding = Literal["polygon", "polygon_wkb"]
#: Every encoding of a geometry column; the readers' ``geometry=`` takes any of them
Encoding = Literal["point", "wkb", "polygon", "polygon_wkb"]
#: Which point a row of a location table (`get_data_with_locations`) stands for: the location itself, or the grid
#: point its value came from
Point = Literal["location", "grid"]

# (latitude, longitude) column pairs, in the order they are looked for in tables without locations: the grid of
# `get_data` / `to_table`, the grid point of `get_data_in_shapes`, then any table with lat / lon
COORDINATE_COLUMNS: tuple[tuple[str, str], ...] = (
    (_names.GRID_LATITUDE, _names.GRID_LONGITUDE),
    (_names.LATITUDE, _names.LONGITUDE),
    (_names.LOCATION_LATITUDE, _names.LOCATION_LONGITUDE),
)
# the columns of a location table: the location (passed through from with_locations) and its grid point (legacy
# names)
_LOCATION = (_names.LOCATION_LATITUDE, _names.LOCATION_LONGITUDE)
_GRID_POINT = (_names.NEAREST_LATITUDE, _names.NEAREST_LONGITUDE)

_CRS = {"crs": "OGC:CRS84", "crs_type": "authority_code"}
_EXTENSION = {
    "point": b"geoarrow.point",
    "wkb": b"geoarrow.wkb",
    "polygon": b"geoarrow.polygon",
    "polygon_wkb": b"geoarrow.wkb",
}
_POINT_TYPE = pa.struct(
    [
        pa.field("x", pa.float64(), nullable=False),
        pa.field("y", pa.float64(), nullable=False),
    ]
)
_RING_TYPE = pa.list_(pa.field("vertices", _POINT_TYPE, nullable=False))
_POLYGON_TYPE = pa.list_(pa.field("rings", _RING_TYPE, nullable=False))
_WKB_POINT_SIZE = 21  # byte order (1) + geometry type (4) + x (8) + y (8)
_WKB_POINT_HEADER = b"\x01\x01\x00\x00\x00"  # little endian, type 1 = Point
_RING = 5  # vertices of a cell: 4 corners, the first repeated
# byte order (1) + type 3 = Polygon (4) + 1 ring (4) + 5 vertices (4), then 5 x 16 bytes
_WKB_POLYGON_HEADER = b"\x01\x03\x00\x00\x00\x01\x00\x00\x00\x05\x00\x00\x00"
_WKB_POLYGON_SIZE = len(_WKB_POLYGON_HEADER) + _RING * 16


def _check_point(point: object) -> Point:
    if point not in ("location", "grid"):
        raise ValueError(f"geometry_point must be 'location' or 'grid', not {point!r}")
    return cast(Point, point)


def _is_polygon(encoding: str) -> bool:
    return encoding in ("polygon", "polygon_wkb")


def _check_encoding(encoding: object, *, polygons: bool = False) -> Encoding:
    """``polygons`` accepts the cell encodings too (only the readers of whole grids can build them)."""
    allowed = tuple(_EXTENSION) if polygons else ("point", "wkb")
    if encoding not in allowed:
        wanted = (
            "'point', 'wkb', 'polygon' or 'polygon_wkb'"
            if polygons
            else "'point' or 'wkb'"
        )
        raise ValueError(f"geometry must be {wanted}, not {encoding!r}")
    return cast(Encoding, encoding)


def geometry_field(
    encoding: Encoding = "point", name: str = "geometry", *, large: bool = False
) -> pa.Field:
    """The Arrow field of a geometry column of ``encoding``, with its GeoArrow extension metadata (CRS OGC:CRS84).

    ``large`` selects ``large_binary`` storage for the WKB encodings (needed past about 100 million points per array).
    """
    encoding = _check_encoding(encoding, polygons=True)
    if encoding == "point":
        storage: pa.DataType = _POINT_TYPE
    elif encoding == "polygon":
        storage = _POLYGON_TYPE
    else:
        storage = pa.large_binary() if large else pa.binary()
    metadata = {
        b"ARROW:extension:name": _EXTENSION[encoding],
        b"ARROW:extension:metadata": json.dumps(_CRS).encode(),
    }
    return pa.field(name, storage, metadata=metadata)


def _flat(column: pa.Array | pa.ChunkedArray) -> pa.Array:
    if isinstance(column, pa.ChunkedArray):
        return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
    return column


def _wrap(longitude: pa.Array) -> pa.Array:
    """Longitudes into [-180, 180) by the rule of `gribtoarrow.normalise_lonlat` (the rule of every output longitude):
    GRIB2 grids are mostly 0..360, which map tools draw off the edge of the world. A no-op on normalised longitudes."""
    return cast(pa.Array, _coords._wrap(longitude, -180.0))


def _float_bytes(values: pa.Array) -> bytes:
    """The values of a float64 array without nulls as little endian bytes."""
    values = _flat(pc.fill_null(values, 0.0))
    data = values.buffers()[1]
    start = values.offset * 8
    raw = memoryview(data)[start : start + len(values) * 8].tobytes()  # type: ignore[arg-type]
    if (
        sys.byteorder != "little"
    ):  # pragma: no cover - every platform gribtoarrow ships for is little endian
        swapped = array("d", raw)
        swapped.byteswap()
        raw = swapped.tobytes()
    return raw


def _wkb(x: pa.Array, y: pa.Array) -> pa.Array:
    """WKB points (little endian), built with strided byte copies rather than a Python loop over the points."""
    n = len(x)
    data = bytearray(_WKB_POINT_SIZE * n)
    for i, byte in enumerate(_WKB_POINT_HEADER):
        if byte:
            data[i::_WKB_POINT_SIZE] = bytes([byte]) * n
    for start, raw in ((5, _float_bytes(x)), (13, _float_bytes(y))):
        for k in range(8):
            data[start + k :: _WKB_POINT_SIZE] = raw[k::8]
    large = _WKB_POINT_SIZE * n >= 2**31
    offsets = array(
        "q" if large else "i", range(0, _WKB_POINT_SIZE * (n + 1), _WKB_POINT_SIZE)
    )
    storage = pa.large_binary() if large else pa.binary()
    return pa.Array.from_buffers(
        storage, n, [None, pa.py_buffer(offsets), pa.py_buffer(data)]
    )


def points(
    latitude: pa.Array | pa.ChunkedArray,
    longitude: pa.Array | pa.ChunkedArray,
    encoding: PointEncoding = "point",
    *,
    wrap: bool = True,
) -> pa.Array:
    """
    Point geometries (x = longitude, y = latitude) of ``encoding``, as the storage array of `geometry_field`.

    A point is null where its latitude or longitude is null. With ``wrap`` (the default) longitudes are moved into
    [-180, 180), so that 0..360 grids land on the map where web maps and GIS expect them.
    """
    encoding = cast(PointEncoding, _check_encoding(encoding))
    lat = _flat(latitude).cast(pa.float64())
    lon = _flat(longitude).cast(pa.float64())
    if len(lat) != len(lon):
        raise ValueError(
            f"latitude and longitude differ in length ({len(lat)} and {len(lon)})"
        )
    if wrap:
        lon = _wrap(lon)
    has_nulls = lat.null_count > 0 or lon.null_count > 0
    if encoding == "point":
        # the children are declared non-nullable (as in GeoArrow), so a missing coordinate becomes a null point
        mask = pc.invert(pc.and_(lat.is_valid(), lon.is_valid())) if has_nulls else None
        x = pc.fill_null(lon, 0.0) if has_nulls else lon
        y = pc.fill_null(lat, 0.0) if has_nulls else lat
        return pa.StructArray.from_arrays([x, y], fields=list(_POINT_TYPE), mask=mask)
    wkb = _wkb(lon, lat)
    if has_nulls:
        wkb = pc.if_else(
            pc.and_(lat.is_valid(), lon.is_valid()), wkb, pa.scalar(None, wkb.type)
        )
    return wkb


def _geoparquet(encoding: Encoding, name: str) -> bytes:
    kind = "Polygon" if _is_polygon(encoding) else "Point"
    wkb = encoding in ("wkb", "polygon_wkb")
    column = {"encoding": "WKB" if wkb else encoding, "geometry_types": [kind]}
    # no "crs": GeoParquet's default is OGC:CRS84, longitude / latitude on WGS84
    version = "1.0.0" if wkb else "1.1.0"
    return json.dumps(
        {"version": version, "primary_column": name, "columns": {name: column}}
    ).encode()


def _find_coordinates(table: pa.Table, point: Point = "location") -> tuple[str, str]:
    names = set(table.column_names)
    # a location table has both the location (lat / lon) and its grid point: `point` chooses. Checked first, so that
    # a pass through column of the locations called "latitude" can not be taken for the coordinates
    if all(c in names for c in (*_LOCATION, *_GRID_POINT)):
        return _LOCATION if point == "location" else _GRID_POINT
    for lat, lon in COORDINATE_COLUMNS:
        if lat in names and lon in names:
            return lat, lon
    pairs = ", ".join(f"{lat}/{lon}" for lat, lon in COORDINATE_COLUMNS)
    raise ValueError(
        f"the table has no coordinate columns ({pairs}): pass latitude= and longitude="
    )


def add_geometry(
    table: pa.Table,
    encoding: PointEncoding = "point",
    *,
    latitude: str | None = None,
    longitude: str | None = None,
    name: str = "geometry",
    wrap: bool = True,
    point: Point = "location",
) -> pa.Table:
    """
    Appends a point geometry column to a table, and GeoParquet metadata to its schema.

    Parameters
    ----------
    table : pyarrow.Table
        Any table with latitude / longitude columns, e.g. the result of `GribMessage.get_data`.
    encoding : {"point", "wkb"}, default "point"
        ``"point"``: GeoArrow ``geoarrow.point`` (``struct<x, y>``), GeoParquet 1.1 native. ``"wkb"``: GeoArrow
        ``geoarrow.wkb``, GeoParquet 1.0, readable by every GeoParquet reader.
    latitude, longitude : str, optional
        The coordinate columns. By default: in a table of ``get_data_with_locations`` (it has ``lat`` / ``lon`` and
        ``nearestlatitude`` / ``nearestlongitude``) the pair chosen by ``point``; otherwise the first pair found of
        ``Latitudes`` / ``Longitudes`` (whole grids), ``latitude`` / ``longitude`` (grid points inside shapes) and
        ``lat`` / ``lon``. A table of locations with ``names="v1"`` has ``lat`` / ``lon`` *and* ``latitude`` /
        ``longitude``, which can not be told from a table of shapes with pass through ``lat`` / ``lon``: it uses
        ``latitude`` / ``longitude``, so pass ``latitude="lat", longitude="lon"`` for the locations. (``geometry=`` of
        ``to_table`` / ``to_parquet`` / ``extract_*`` chooses correctly with any ``names``.)
    name : str, default "geometry"
        The name of the new column. It must not exist yet.
    wrap : bool, default True
        Move longitudes into [-180, 180) in the geometry (the coordinate columns are left unchanged).
    point : {"location", "grid"}, default "location"
        For a table of ``get_data_with_locations``: ``"location"`` is the location itself (``lat`` / ``lon``, e.g. the
        station), ``"grid"`` the grid point its value came from (``nearestlatitude`` / ``nearestlongitude``: with
        ``neighbours`` one per rank, with ``interpolate="idw"`` the nearest one, null where no grid point was within
        ``max_distance``). Other tables hold grid points only, so it has no effect on them. Ignored when
        ``latitude`` / ``longitude`` are given.

    Returns
    -------
    pyarrow.Table
        ``table`` with the geometry as its last column. Its schema metadata holds a GeoParquet ``geo`` entry, so
        ``pyarrow.parquet.write_table`` writes a GeoParquet file. The CRS is OGC:CRS84 (WGS84 longitude, latitude).
    """
    encoding = cast(PointEncoding, _check_encoding(encoding))
    point = _check_point(point)
    if (latitude is None) != (longitude is None):
        raise ValueError("pass both latitude= and longitude=, or neither")
    if latitude is None or longitude is None:
        latitude, longitude = _find_coordinates(table, point)
    if name in table.column_names:
        raise ValueError(f"the table already has a column named {name!r}")
    geometry = points(
        table.column(latitude), table.column(longitude), encoding, wrap=wrap
    )
    field = geometry_field(
        encoding, name, large=pa.types.is_large_binary(geometry.type)
    )
    result = table.append_column(field, pa.chunked_array([geometry], type=field.type))
    metadata = dict(result.schema.metadata or {})
    metadata[b"geo"] = _geoparquet(encoding, name)
    return result.replace_schema_metadata(metadata)


def _for_reader(
    table: pa.Table, encoding: Encoding, point: Point = "location"
) -> pa.Table:
    """`add_geometry` for the tables of the readers. The empty table of a reader that matched no field may have no
    coordinate columns (GRIB's holds only the identifying ones): it still gets the (empty) geometry column, so that the
    schema says what the rows would hold."""
    if table.num_rows == 0 and (
        _is_polygon(encoding)
        or not any(
            lat in table.column_names and lon in table.column_names
            for lat, lon in COORDINATE_COLUMNS
        )
    ):
        field = geometry_field(encoding)
        result = table.append_column(field, pa.chunked_array([], type=field.type))
        metadata = dict(result.schema.metadata or {})
        metadata[b"geo"] = _geoparquet(encoding, field.name)
        return result.replace_schema_metadata(metadata)
    if _is_polygon(encoding):
        raise ValueError(
            "geometry='polygon' / 'polygon_wkb' needs the whole grid of a GRIB message: not available here"
        )
    return add_geometry(table, cast(PointEncoding, encoding), point=point)


# ---- grid cells ------------------------------------------------------------------------------------------------


def _interleave(columns: list[pa.Array]) -> pa.Array:
    """[a0, b0, c0, ..., a1, b1, c1, ...] of equal length arrays a, b, c ..."""
    n, k = len(columns[0]), len(columns)
    index = array("q", bytes(8 * n * k))
    for c in range(k):
        index[c::k] = array("q", range(c * n, (c + 1) * n))
    return pc.take(
        pa.concat_arrays(columns),
        pa.Array.from_buffers(pa.int64(), n * k, [None, pa.py_buffer(index)]),
    )


def _cell_rings(
    latitude: pa.Array, longitude: pa.Array, nj: int, ni: int, wrap: bool
) -> tuple[list[pa.Array], list[pa.Array]]:
    """The x and y of the 5 vertices of every cell, counter clockwise, the first vertex repeated at the end."""
    try:
        corners = pa.table(_core.cell_corners(latitude, longitude, nj, ni))
    except _core.InvalidSchemaException as e:
        raise ValueError(
            f"cell polygons need a structured grid (a 2-D layout of at least 2 x 2 points): {e}"
        ) from None
    corner_lat, corner_lon = (
        _flat(corners.column("latitude")),
        _flat(corners.column("longitude")),
    )
    n = nj * ni
    # cell k = (j, i) has its corners at (j, i), (j, i + 1), (j + 1, i + 1) and (j + 1, i) of the (nj + 1) x (ni + 1) mesh
    k = pa.Array.from_buffers(pa.int64(), n, [None, pa.py_buffer(array("q", range(n)))])
    row = pc.divide(k, ni)
    sw = pc.add(k, row)  # row * (ni + 1) + column
    se = pc.add(sw, 1)
    nw = pc.add(sw, ni + 1)
    ne = pc.add(nw, 1)
    lat = [
        pc.min_element_wise(pc.max_element_wise(pc.take(corner_lat, c), -90.0), 90.0)
        for c in (sw, se, ne, nw)
    ]
    lon = [pc.take(corner_lon, c) for c in (sw, se, ne, nw)]
    if wrap:
        # the cell moves with its centre (wrapped into [-180, 180)): its corners stay within half a turn of the centre,
        # so a cell on the antimeridian reaches past +-180 rather than being torn apart
        shift = pc.subtract(_wrap(longitude), longitude)
        lon = [
            pc.add(
                pc.subtract(
                    v,
                    pc.multiply(
                        pc.floor(
                            pc.divide(pc.add(pc.subtract(v, longitude), 180.0), 360.0)
                        ),
                        360.0,
                    ),
                ),
                shift,
            )
            for v in lon
        ]
    # counter clockwise (as GeoJSON / GeoArrow polygons are): the other way round if the first cell comes out clockwise
    x = [v[0].as_py() for v in lon]
    y = [v[0].as_py() for v in lat]
    area = sum(x[a] * y[(a + 1) % 4] - x[(a + 1) % 4] * y[a] for a in range(4))
    order = (0, 1, 2, 3, 0) if area >= 0 else (0, 3, 2, 1, 0)
    return [lon[a] for a in order], [lat[a] for a in order]


def cell_polygons(
    latitude: pa.Array | pa.ChunkedArray,
    longitude: pa.Array | pa.ChunkedArray,
    shape: tuple[int, int],
    encoding: PolygonEncoding = "polygon",
    *,
    wrap: bool = True,
) -> pa.Array:
    """
    The polygon of every grid cell, as the storage array of `geometry_field`.

    The cell of a point is bounded by the midpoints between it and its neighbours: the bounds of
    ``with_shapes(cells="touched")``. For a regular grid these are rectangles in longitude / latitude; for a projected
    (curvilinear) grid the cells are the quadrilaterals through the mean of the 4 surrounding points, so they are skewed
    in longitude / latitude. Outer edges mirror the inner ones, and latitudes are clamped to [-90, 90].

    Parameters
    ----------
    latitude, longitude : pyarrow.Array
        The flattened (C order, row ``j`` of ``ni`` points, ``index = j * ni + i``) 2-D layout of the grid points.
    shape : (int, int)
        ``(nj, ni)``, both at least 2, with ``nj * ni == len(latitude)``.
    encoding : {"polygon", "polygon_wkb"}, default "polygon"
        GeoArrow native ``geoarrow.polygon`` or ``geoarrow.wkb`` (see the module documentation).
    wrap : bool, default True
        Move each cell with its centre into [-180, 180) as `points` does. A cell on the antimeridian then reaches past
        180 (or -180) instead of being split, so the cells tile the grid without gaps and keep their area.

    Raises
    ------
    ValueError
        If the points have no 2-D layout of that shape (reduced grids, unstructured grids, a single row or column).
    """
    if not _is_polygon(encoding):
        raise ValueError(
            f"encoding must be 'polygon' or 'polygon_wkb', not {encoding!r}"
        )
    nj, ni = shape
    lat = _flat(latitude).cast(pa.float64())
    lon = _flat(longitude).cast(pa.float64())
    if len(lat) != len(lon) or len(lat) != nj * ni:
        raise ValueError(
            f"shape {tuple(shape)} does not match the {len(lat)} latitudes and {len(lon)} longitudes"
        )
    if lat.null_count or lon.null_count:
        raise ValueError("cell polygons need latitudes and longitudes without nulls")
    n = len(lat)
    x, y = _cell_rings(lat, lon, nj, ni, wrap)
    if encoding == "polygon":
        if _RING * n >= 2**31:
            raise ValueError(
                "too many cells for one native polygon array: use encoding='polygon_wkb'"
            )
        vertices = pa.StructArray.from_arrays(
            [_interleave(x), _interleave(y)], fields=list(_POINT_TYPE)
        )
        ring_offsets = pa.Array.from_buffers(
            pa.int32(),
            n + 1,
            [None, pa.py_buffer(array("i", range(0, _RING * (n + 1), _RING)))],
        )
        poly_offsets = pa.Array.from_buffers(
            pa.int32(), n + 1, [None, pa.py_buffer(array("i", range(n + 1)))]
        )
        rings = pa.ListArray.from_arrays(ring_offsets, vertices, type=_RING_TYPE)
        return pa.ListArray.from_arrays(poly_offsets, rings, type=_POLYGON_TYPE)
    size = _WKB_POLYGON_SIZE
    data = bytearray(size * n)
    for i, byte in enumerate(_WKB_POLYGON_HEADER):
        if byte:
            data[i::size] = bytes([byte]) * n
    start = len(_WKB_POLYGON_HEADER)
    for p in range(_RING):
        for offset, values in ((start + 16 * p, x[p]), (start + 16 * p + 8, y[p])):
            raw = _float_bytes(values)
            for b in range(8):
                data[offset + b :: size] = raw[b::8]
    large = size * n >= 2**31
    offsets = array("q" if large else "i", range(0, size * (n + 1), size))
    storage = pa.large_binary() if large else pa.binary()
    return pa.Array.from_buffers(
        storage, n, [None, pa.py_buffer(offsets), pa.py_buffer(data)]
    )


def add_cell_polygons(
    table: pa.Table,
    shape: tuple[int, int],
    encoding: PolygonEncoding = "polygon",
    *,
    latitude: str | None = None,
    longitude: str | None = None,
    name: str = "geometry",
    wrap: bool = True,
) -> pa.Table:
    """
    Appends a geometry column holding the polygon of the grid cell of every row, and GeoParquet metadata.

    Parameters
    ----------
    table : pyarrow.Table
        A whole grid, one row per grid point in the order of the grid (the result of `GribMessage.get_data`, ``Nj``
        rows of ``Ni`` points).
    shape : (int, int)
        ``(nj, ni)`` of the grid, e.g. the keys ``Nj`` and ``Ni`` of the message (see `cell_polygons`).
    encoding : {"polygon", "polygon_wkb"}, default "polygon"
        GeoArrow native ``geoarrow.polygon`` (GeoParquet 1.1) or ``geoarrow.wkb`` (GeoParquet 1.0).
    latitude, longitude : str, optional
        The coordinate columns, found as in `add_geometry` by default.
    name, wrap
        As in `add_geometry` and `cell_polygons`.

    Returns
    -------
    pyarrow.Table
        ``table`` with the cells as its last column; the ``geo`` schema metadata declares ``geometry_types``
        ``["Polygon"]``, so ``pyarrow.parquet.write_table`` writes GeoParquet. The CRS is OGC:CRS84.
    """
    if not _is_polygon(encoding):
        raise ValueError(
            f"encoding must be 'polygon' or 'polygon_wkb', not {encoding!r}"
        )
    if (latitude is None) != (longitude is None):
        raise ValueError("pass both latitude= and longitude=, or neither")
    if latitude is None or longitude is None:
        latitude, longitude = _find_coordinates(table)
    if name in table.column_names:
        raise ValueError(f"the table already has a column named {name!r}")
    geometry = cell_polygons(
        table.column(latitude), table.column(longitude), shape, encoding, wrap=wrap
    )
    field = geometry_field(
        encoding, name, large=pa.types.is_large_binary(geometry.type)
    )
    result = table.append_column(field, pa.chunked_array([geometry], type=field.type))
    metadata = dict(result.schema.metadata or {})
    metadata[b"geo"] = _geoparquet(encoding, name)
    return result.replace_schema_metadata(metadata)
