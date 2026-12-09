"""The longitudes of the output: normalised into [-180, 180) (the default), as stored in the file, or both.

Grids store longitudes in either convention: GRIB2 can only store 0..360 (the field is unsigned), GRIB1 and most Zarr
stores use -180..180. The lookups (nearest point, bounding box, shapes) work on the coordinates as stored, because
their results are positions in the data array. Only the columns that leave the library are changed, here, with the
rule of `gribtoarrow.normalise_lonlat` (``[-180, 180)``: 180 becomes -180, a value already in range is unchanged).

Latitudes are never changed: GRIB stores them signed (-90..90) in both editions, and the Zarr reader checks them.

``longitudes``:

* ``"normalised"`` (default): the longitude of the grid point is in [-180, 180).
* ``"file"``: the longitude as the file stores it (0..360 for most GRIB2 grids).
* ``"both"``: normalised, plus the file's value in a column right after it (see `FILE_COLUMN`).

The columns of the locations you pass (``lat`` / ``lon`` and the others) are never changed.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Generator
from contextlib import contextmanager
from typing import Literal, cast, get_args

import pyarrow as pa

from . import _coords

__all__ = ["Longitudes", "get_longitudes", "longitudes", "set_longitudes"]

Longitudes = Literal["normalised", "file", "both"]
_CHOICES: tuple[str, ...] = get_args(Longitudes)

#: the longitude of the grid point in each kind of table (legacy names) -> the name of its file column (legacy names;
#: `_names` renames them for ``"v1"``). Looked for in this order: a table of locations always has ``nearestlongitude``
#: (and may pass through a column of yours called ``longitude`` or ``Longitudes``), a whole grid has ``Longitudes``, a
#: table of shapes has ``longitude``.
FILE_COLUMN: dict[str, str] = {
    "nearestlongitude": "nearestfilelongitude",
    "Longitudes": "FileLongitudes",
    "longitude": "file_longitude",
}

_lock = threading.Lock()
_current: Longitudes = "normalised"


def check(value: object) -> Longitudes:
    if value not in _CHOICES:
        raise ValueError(f"longitudes must be 'normalised', 'file' or 'both', not {value!r}")
    return cast(Longitudes, value)


def set_longitudes(value: Longitudes) -> None:
    """
    Sets the longitudes of the output of every reader, for the whole process (a ``longitudes=`` argument of a call
    takes precedence).

    ``"normalised"`` (the default) gives the longitude of every grid point in [-180, 180), whatever convention the file
    uses (GRIB2 stores 0..360); ``"file"`` gives it as the file stores it; ``"both"`` gives the normalised value plus
    the file's in an extra column right after it (``FileLongitudes`` / ``nearestfilelongitude`` / ``file_longitude``,
    and ``file_longitude`` everywhere with ``names="v1"``). Latitudes and the columns of your locations are never
    changed. The ``geometry`` column is always in [-180, 180), as GeoArrow and map tools expect.
    """
    global _current
    value = check(value)
    with _lock:
        _current = value


def get_longitudes() -> Longitudes:
    """The setting of `set_longitudes` (``"normalised"`` until it is called)."""
    return _current


@contextmanager
def longitudes(value: Longitudes) -> Generator[None]:
    """Sets the longitudes of the output for a ``with`` block (see `set_longitudes`), then restores the previous
    setting. The setting is process wide, not per thread."""
    previous = get_longitudes()
    set_longitudes(value)
    try:
        yield
    finally:
        set_longitudes(previous)


def resolve(value: Longitudes | None) -> Longitudes:
    """The longitudes of a call: its ``longitudes=`` argument, else the module setting."""
    return _current if value is None else check(value)


# The longitudes of a whole grid are shared (zero copy) by every message on that grid, so they are normalised once:
# keyed by the address of their buffer, with the source array kept alive so that the address can not be reused.
_CACHE_SIZE = 8
_cache: OrderedDict[tuple[int, int, int], tuple[pa.Array, pa.Array]] = OrderedDict()
_cache_lock = threading.Lock()


def _normalised_chunk(chunk: pa.Array) -> pa.Array:
    if len(chunk) < 4096:  # cheaper to compute than to look up
        return cast(pa.Array, _coords._wrap(chunk, -180.0))
    data = chunk.buffers()[1]
    key = (data.address if data is not None else 0, chunk.offset, len(chunk))
    with _cache_lock:
        hit = _cache.get(key)
        if hit is not None:  # the entry holds the source alive, so its address belongs to that same buffer
            _cache.move_to_end(key)
            return hit[1]
    wrapped = cast(pa.Array, _coords._wrap(chunk, -180.0))
    with _cache_lock:
        _cache[key] = (chunk, wrapped)
        while len(_cache) > _CACHE_SIZE:
            _cache.popitem(last=False)
    return wrapped


def normalised(column: pa.Array | pa.ChunkedArray) -> pa.Array | pa.ChunkedArray:
    """``column`` (float64 longitudes) in [-180, 180) by the rule of `normalise_lonlat`."""
    if isinstance(column, pa.ChunkedArray):
        return pa.chunked_array([_normalised_chunk(c) for c in column.chunks], type=column.type)
    return _normalised_chunk(column)


def grid_longitude(columns: list[str]) -> str | None:
    """The column holding the longitude of the grid point in a table with the legacy names, if any."""
    for name in FILE_COLUMN:
        if name in columns:
            return name
    return None


def apply(table: pa.Table, value: Longitudes) -> pa.Table:
    """``table`` (legacy names, longitudes as the file stores them) with its grid longitude as ``value`` asks.

    Raises
    ------
    ValueError
        With ``"both"``, the table already has a column with the name of the file column (a pass through column of the
        locations or a property of the shapes).
    """
    if value == "file":
        return table
    name = grid_longitude(table.column_names)
    if name is None:
        return table
    index = table.schema.get_field_index(name)
    raw = table.column(index)
    result = table.set_column(index, table.schema.field(index), normalised(raw))
    if value == "both":
        extra = FILE_COLUMN[name]
        if extra in table.column_names:
            raise ValueError(
                f"longitudes='both' adds the column {extra!r}, but the table already has one: rename that column (e.g. "
                f"in the locations / shapes properties) or use longitudes='normalised' or 'file'"
            )
        result = result.add_column(index + 1, pa.field(extra, raw.type), raw)
    # set_column / add_column keep the schema metadata (e.g. GeoParquet's "geo")
    return result
