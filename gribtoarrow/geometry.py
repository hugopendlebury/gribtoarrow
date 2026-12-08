"""Point geometry for the tables of gribtoarrow: GeoArrow columns and GeoParquet metadata.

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

from . import _names

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = ["COORDINATE_COLUMNS", "Encoding", "Point", "add_geometry", "geometry_field", "points"]

Encoding = Literal["point", "wkb"]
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
_EXTENSION = {"point": b"geoarrow.point", "wkb": b"geoarrow.wkb"}
_POINT_TYPE = pa.struct([pa.field("x", pa.float64(), nullable=False), pa.field("y", pa.float64(), nullable=False)])
_WKB_POINT_SIZE = 21  # byte order (1) + geometry type (4) + x (8) + y (8)
_WKB_POINT_HEADER = b"\x01\x01\x00\x00\x00"  # little endian, type 1 = Point


def _check_point(point: object) -> Point:
    if point not in ("location", "grid"):
        raise ValueError(f"geometry_point must be 'location' or 'grid', not {point!r}")
    return cast(Point, point)


def _check_encoding(encoding: object) -> Encoding:
    if encoding not in _EXTENSION:
        raise ValueError(f"geometry must be 'point' or 'wkb', not {encoding!r}")
    return cast(Encoding, encoding)


def geometry_field(encoding: Encoding = "point", name: str = "geometry", *, large: bool = False) -> pa.Field:
    """The Arrow field of a geometry column of ``encoding``, with its GeoArrow extension metadata (CRS OGC:CRS84).

    ``large`` selects ``large_binary`` storage for ``"wkb"`` (needed past about 100 million points per array).
    """
    encoding = _check_encoding(encoding)
    if encoding == "point":
        storage: pa.DataType = _POINT_TYPE
    else:
        storage = pa.large_binary() if large else pa.binary()
    metadata = {b"ARROW:extension:name": _EXTENSION[encoding], b"ARROW:extension:metadata": json.dumps(_CRS).encode()}
    return pa.field(name, storage, metadata=metadata)


def _flat(column: pa.Array | pa.ChunkedArray) -> pa.Array:
    if isinstance(column, pa.ChunkedArray):
        return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
    return column


def _wrap(longitude: pa.Array) -> pa.Array:
    """Longitudes into [-180, 180): GRIB2 grids are mostly 0..360, which map tools draw off the edge of the world."""
    shifted = pc.add(longitude, 180.0)
    turns = pc.floor(pc.divide(shifted, 360.0))
    return pc.subtract(longitude, pc.multiply(turns, 360.0))


def _float_bytes(values: pa.Array) -> bytes:
    """The values of a float64 array without nulls as little endian bytes."""
    values = _flat(pc.fill_null(values, 0.0))
    data = values.buffers()[1]
    start = values.offset * 8
    raw = memoryview(data)[start : start + len(values) * 8].tobytes()  # type: ignore[arg-type]
    if sys.byteorder != "little":  # pragma: no cover - every platform gribtoarrow ships for is little endian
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
    offsets = array("q" if large else "i", range(0, _WKB_POINT_SIZE * (n + 1), _WKB_POINT_SIZE))
    storage = pa.large_binary() if large else pa.binary()
    return pa.Array.from_buffers(storage, n, [None, pa.py_buffer(offsets), pa.py_buffer(data)])


def points(
    latitude: pa.Array | pa.ChunkedArray,
    longitude: pa.Array | pa.ChunkedArray,
    encoding: Encoding = "point",
    *,
    wrap: bool = True,
) -> pa.Array:
    """
    Point geometries (x = longitude, y = latitude) of ``encoding``, as the storage array of `geometry_field`.

    A point is null where its latitude or longitude is null. With ``wrap`` (the default) longitudes are moved into
    [-180, 180), so that 0..360 grids land on the map where web maps and GIS expect them.
    """
    encoding = _check_encoding(encoding)
    lat = _flat(latitude).cast(pa.float64())
    lon = _flat(longitude).cast(pa.float64())
    if len(lat) != len(lon):
        raise ValueError(f"latitude and longitude differ in length ({len(lat)} and {len(lon)})")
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
        wkb = pc.if_else(pc.and_(lat.is_valid(), lon.is_valid()), wkb, pa.scalar(None, wkb.type))
    return wkb


def _geoparquet(encoding: Encoding, name: str) -> bytes:
    column = {"encoding": "WKB" if encoding == "wkb" else "point", "geometry_types": ["Point"]}
    # no "crs": GeoParquet's default is OGC:CRS84, longitude / latitude on WGS84
    version = "1.0.0" if encoding == "wkb" else "1.1.0"
    return json.dumps({"version": version, "primary_column": name, "columns": {name: column}}).encode()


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
    raise ValueError(f"the table has no coordinate columns ({pairs}): pass latitude= and longitude=")


def add_geometry(
    table: pa.Table,
    encoding: Encoding = "point",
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
    encoding = _check_encoding(encoding)
    point = _check_point(point)
    if (latitude is None) != (longitude is None):
        raise ValueError("pass both latitude= and longitude=, or neither")
    if latitude is None or longitude is None:
        latitude, longitude = _find_coordinates(table, point)
    if name in table.column_names:
        raise ValueError(f"the table already has a column named {name!r}")
    geometry = points(table.column(latitude), table.column(longitude), encoding, wrap=wrap)
    field = geometry_field(encoding, name, large=pa.types.is_large_binary(geometry.type))
    result = table.append_column(field, pa.chunked_array([geometry], type=field.type))
    metadata = dict(result.schema.metadata or {})
    metadata[b"geo"] = _geoparquet(encoding, name)
    return result.replace_schema_metadata(metadata)


def _for_reader(table: pa.Table, encoding: Encoding, point: Point = "location") -> pa.Table:
    """`add_geometry` for the tables of the readers. The empty table of a reader that matched no field may have no
    coordinate columns (GRIB's holds only the identifying ones): it still gets the (empty) geometry column, so that the
    schema says what the rows would hold."""
    if table.num_rows == 0 and not any(
        lat in table.column_names and lon in table.column_names for lat, lon in COORDINATE_COLUMNS
    ):
        field = geometry_field(encoding)
        result = table.append_column(field, pa.chunked_array([], type=field.type))
        metadata = dict(result.schema.metadata or {})
        metadata[b"geo"] = _geoparquet(encoding, field.name)
        return result.replace_schema_metadata(metadata)
    return add_geometry(table, encoding, point=point)
