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
import weakref
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any, Literal, cast

import pyarrow as pa

from . import _coords, _core, _settings

__all__ = ["Longitudes", "get_longitudes", "longitudes", "set_longitudes"]

Longitudes = Literal["normalised", "file", "both"]
#: the longitude of the grid point in each kind of table (legacy names) -> the name of its file column (legacy names;
#: `_names` renames them for ``"v1"``). Looked for in this order: a table of locations always has ``nearestlongitude``
#: (and may pass through a column of yours called ``longitude`` or ``Longitudes``), a whole grid has ``Longitudes``, a
#: table of shapes has ``longitude``.
FILE_COLUMN: dict[str, str] = {
    "nearestlongitude": "nearestfilelongitude",
    "Longitudes": "FileLongitudes",
    "longitude": "file_longitude",
}

def check(value: object) -> Longitudes:
    return cast(Longitudes, _settings.validate("longitudes", value))


def set_longitudes(value: Longitudes) -> None:
    """
    Sets the longitudes of the output of every reader, for the whole process: a thin wrapper of
    ``gribtoarrow.set_defaults(longitudes=value)``. A ``longitudes=`` argument of a call, the reader's own setting
    and an enclosing ``with gribtoarrow.settings(...)`` / `longitudes` block take precedence.

    ``"normalised"`` (the default) gives the longitude of every grid point in [-180, 180), whatever convention the file
    uses (GRIB2 stores 0..360); ``"file"`` gives it as the file stores it; ``"both"`` gives the normalised value plus
    the file's in an extra column right after it (``FileLongitudes`` / ``nearestfilelongitude`` / ``file_longitude``,
    and ``file_longitude`` everywhere with ``names="v1"``). Latitudes and the columns of your locations are never
    changed. The ``geometry`` column is always in [-180, 180), as GeoArrow and map tools expect.
    """
    _settings.set_defaults(longitudes=check(value))


def get_longitudes() -> Longitudes:
    """The effective longitudes setting outside any reader: the enclosing ``with`` block, else `set_longitudes`, else
    the ``GRIBTOARROW_LONGITUDES`` environment variable, else ``"normalised"``."""
    return cast(Longitudes, _settings.get("longitudes"))


@contextmanager
def longitudes(value: Longitudes) -> Generator[None]:
    """Sets the longitudes of the output for a ``with`` block (see `set_longitudes`), then restores the previous
    setting: ``with gribtoarrow.settings(longitudes=value)``. The setting is per thread (and asyncio task), threads
    started by `map` inside the block see it; it used to be process wide."""
    with _settings.settings(longitudes=check(value)):
        yield


def resolve(value: Longitudes | None, reader: Any = None) -> Longitudes:
    """The longitudes of a call: its ``longitudes=`` argument, else the setting of ``reader`` (a reader, or None),
    else the default chain (see `gribtoarrow._settings`)."""
    return cast(Longitudes, _settings.resolve("longitudes", value, reader))


# The longitudes of a whole grid are shared (zero copy) by every message on that grid, so they are normalised once per
# grid and the result is kept with the grid, freed with it:
#
# * GRIB: the C++ grid geometry the column was exported from normalises its longitudes and keeps them.
# * Zarr: the reader's grid holds a `SharedLongitudes` (see `share`).
#
# A column is matched to its grid by the address of its data, through registries of weak references: an address is only
# looked up while the caller holds the column, so a live entry with that address is that grid, and nothing here keeps a
# grid alive after its reader.
_SMALL = 4096  # cheaper to compute than to look up


class SharedLongitudes:
    """The longitudes of a grid held outside the C++ geometries (Zarr), normalised once on first use."""

    def __init__(self, lon: pa.Array) -> None:
        self.lon = lon
        self._normalised: pa.Array | None = None
        self._lock = threading.Lock()

    def normalised(self) -> pa.Array:
        with self._lock:
            if self._normalised is None:
                self._normalised = cast(pa.Array, _coords._wrap(self.lon, -180.0))
            return self._normalised


_shared: dict[int, weakref.ref[SharedLongitudes]] = {}
_shared_lock = threading.Lock()


def _address(chunk: pa.Array) -> int | None:
    """The address of the values of a float64 chunk without nulls worth looking up, else None."""
    if len(chunk) < _SMALL or chunk.null_count != 0 or chunk.type != pa.float64():
        return None
    data = chunk.buffers()[1]
    return None if data is None else data.address + chunk.offset * 8


def share(lon: pa.Array | pa.ChunkedArray) -> SharedLongitudes | None:
    """Registers the longitudes of a grid so that the columns made of them are normalised once. The caller keeps the
    returned object for as long as the grid lives (the registry only holds it weakly)."""
    if isinstance(lon, pa.ChunkedArray):
        if lon.num_chunks != 1:
            return None
        lon = lon.chunk(0)
    address = _address(lon)
    if address is None:
        return None
    with _shared_lock:
        # threads that start the same grid together get one object: a second would replace the first and then be dropped
        ref = _shared.get(address)
        existing = ref() if ref is not None else None
        if existing is not None and len(existing.lon) == len(lon):
            return existing
        shared = SharedLongitudes(lon)
        _shared[address] = weakref.ref(shared)
        if len(_shared) > 64:
            for key in [k for k, ref in _shared.items() if ref() is None]:
                del _shared[key]
    return shared


def _column(data: _core.ArrowData) -> pa.Array:
    """The one column of a `_core.ArrowData`, zero copy. Read as a C stream: ``pa.table(data)`` would first check
    whether it is a pandas DataFrame, which imports pandas (0.15 s) when it is installed."""
    return pa.RecordBatchReader.from_stream(data).read_all().column(0).chunk(0)


def _normalised_chunk(chunk: pa.Array) -> pa.Array:
    address = _address(chunk)
    if address is not None:
        from_grib = _core._gridNormalisedLongitudes(address, len(chunk))
        if from_grib is not None:
            return _column(from_grib)
        with _shared_lock:
            ref = _shared.get(address)
        shared = ref() if ref is not None else None
        if shared is not None and _address(shared.lon) == address and len(shared.lon) == len(chunk):
            return shared.normalised()
    return cast(pa.Array, _coords._wrap(chunk, -180.0))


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
