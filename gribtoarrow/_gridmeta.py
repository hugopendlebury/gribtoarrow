"""The grid and message metadata of a Parquet export, and the key which ties a grid to its entry.

``to_parquet`` writes two Parquet key-value metadata entries into every file it writes (no column changes):

``gribtoarrow:grids``
    A JSON list with one entry per distinct grid of the messages in the file::

        {"key": <digest>, "gridType": str|null, "Ni": int|null, "Nj": int|null, "points": int,
         "radius_km": float|null, "grid_id": int}        # grid_id: normalized layout only

    ``key`` is `table_key` of the coordinate columns of the written file: what `TableReader` computes for the grid
    from the rows it reads, so that the reader finds the entry of a grid. ``Ni`` / ``Nj`` are the GRIB keys of the
    message (null if the message has none, e.g. a reduced Gaussian grid); the values of a message are in the row-major
    order ``(Nj, Ni)`` when ``Ni * Nj == points``. ``radius_km`` is the earth radius GRIB uses for the distances of
    that message (null if it has none).

``gribtoarrow:messages``
    A JSON object ``{message_id: {"forecast_date": ISO string|null, "modelNo": int|null}}`` with the identity of each
    message which the columns of the file do not hold (the file has a ``message_id`` column; a key which is a column
    is not repeated).

`TableMetadata` reads them back (from the footers of files, or the schema metadata of a table) and merges the entries
of many files: entries which agree are one, entries which disagree are dropped (the reader then behaves as if it had
no metadata for that grid / message).

This module must not import ``_table`` or ``_reader``.
"""

from __future__ import annotations

import dataclasses
import datetime
import hashlib
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from . import _names as colnames
from ._table_requirements import ROLES

__all__ = ["GRIDS_KEY", "MESSAGES_KEY", "GridInfo", "TableMetadata", "digest", "table_key", "table_key_of"]

GRIDS_KEY = b"gribtoarrow:grids"
MESSAGES_KEY = b"gribtoarrow:messages"

_FILE_LONGITUDE = {colnames.GRID_FILE_LONGITUDE, colnames.FILE_LONGITUDE}
#: GRIB's missing value of a 32-bit key (``Ni`` of a reduced Gaussian grid is 2^31 - 1)
_MISSING = 2**31 - 1


def as_float64(column: pa.ChunkedArray | pa.Array) -> pa.Array:
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks() if column.num_chunks != 1 else column.chunk(0)
    return column.cast(pa.float64())


def digest(lat: pa.Array, lon: pa.Array) -> str:
    """An md5 of the float64 buffers of the coordinates of a grid, in row order."""
    h = hashlib.md5(usedforsecurity=False)
    for values in (lat, lon):
        buffer = values.buffers()[1]
        if buffer is not None and len(values):
            h.update(memoryview(buffer)[values.offset * 8 : (values.offset + len(values)) * 8])
        h.update(b"|")
    return h.hexdigest()


def table_key(lat: pa.Array, lon: pa.Array, file_lon: pa.Array | None = None) -> str:
    """The key of a grid: `digest` of its latitudes and longitudes, and (if the table also holds the longitudes as the
    file stores them, ``longitudes="both"``) of those too."""
    key = digest(lat, lon)
    if file_lon is not None:
        key = hashlib.md5((key + digest(lat, file_lon)).encode(), usedforsecurity=False).hexdigest()
    return key


def coordinate_names(columns: Sequence[str]) -> tuple[str, str, str | None] | None:
    """The latitude, longitude and file longitude columns of a table as `TableReader` picks them, or None if it has no
    coordinates."""
    lat = next((n for n in ROLES["latitude"] if n in columns), None)
    lon = next((n for n in ROLES["longitude"] if n in columns and n not in _FILE_LONGITUDE), None)
    if lat is None or lon is None:
        return None
    return lat, lon, next((n for n in columns if n in _FILE_LONGITUDE), None)


def table_key_of(table: pa.Table) -> str | None:
    """`table_key` of the coordinate columns of a table (what `TableReader` computes for the grid of its rows)."""
    names = coordinate_names(table.column_names)
    if names is None:
        return None
    lat, lon, file_lon = names
    return table_key(
        as_float64(table.column(lat)),
        as_float64(table.column(lon)),
        None if file_lon is None else as_float64(table.column(file_lon)),
    )


def _size(value: Any) -> int | None:
    """A GRIB size key (``Ni``, ``Nj``): a positive int, else None (missing, or not an int)."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0 or value >= _MISSING:
        return None
    return value


def _radius(value: Any) -> float | None:
    """A radius in km: a positive finite number, else None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        return None
    return float(value)


def _agree(a: Any, b: Any) -> Any:
    """Two entries of the same grid (or message) from different files, field by field: a field they disagree on becomes
    None (unknown), the fields they agree on are kept (two messages on the same coordinates with different earth radii
    still share their shape)."""
    if a == b:
        return a
    return dataclasses.replace(
        a, **{f.name: getattr(a, f.name) if getattr(a, f.name) == getattr(b, f.name) else None for f in dataclasses.fields(a)}
    )


@dataclass(frozen=True)
class GridInfo:
    """One entry of ``gribtoarrow:grids``."""

    key: str
    grid_type: str | None
    ni: int | None
    nj: int | None
    points: int | None
    radius_km: float | None
    grid_id: int | None = None

    def shape(self, size: int) -> tuple[int, int] | None:
        """``(Nj, Ni)`` if the grid has ``size`` points and those are ``Ni * Nj`` of them, else None."""
        if self.ni is not None and self.nj is not None and self.ni * self.nj == size:
            return (self.nj, self.ni)
        return None

    def to_json(self) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "key": self.key,
            "gridType": self.grid_type,
            "Ni": self.ni,
            "Nj": self.nj,
            "points": self.points,
            "radius_km": self.radius_km,
        }
        if self.grid_id is not None:
            entry["grid_id"] = self.grid_id
        return entry

    @classmethod
    def from_json(cls, entry: Any) -> GridInfo | None:
        """The entry, or None if it is not one (a malformed entry is ignored, never an error)."""
        if not isinstance(entry, dict) or not isinstance(entry.get("key"), str):
            return None
        radius = _radius(entry.get("radius_km"))
        grid_type = entry.get("gridType")
        grid_id = entry.get("grid_id")
        points = entry.get("points")
        return cls(
            entry["key"],
            grid_type if isinstance(grid_type, str) else None,
            _size(entry.get("Ni")),
            _size(entry.get("Nj")),
            points if isinstance(points, int) and not isinstance(points, bool) else None,
            radius,
            grid_id if isinstance(grid_id, int) and not isinstance(grid_id, bool) else None,
        )


@dataclass(frozen=True)
class MessageInfo:
    """One entry of ``gribtoarrow:messages``."""

    forecast_date: datetime.datetime | None
    model_no: int | None
    #: the earth radius GRIB uses for this message's distances (two messages on the same coordinates may differ)
    radius_km: float | None = None

    @classmethod
    def from_json(cls, entry: Any) -> MessageInfo | None:
        if not isinstance(entry, dict):
            return None
        when = entry.get("forecast_date")
        parsed = None
        if isinstance(when, str):
            try:
                parsed = datetime.datetime.fromisoformat(when)
            except ValueError:
                parsed = None
            if parsed is not None and parsed.tzinfo is not None:
                parsed = parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        number = entry.get("modelNo")
        return cls(
            parsed,
            number if isinstance(number, int) and not isinstance(number, bool) else None,
            _radius(entry.get("radius_km")),
        )


class TableMetadata:
    """The merged ``gribtoarrow:grids`` / ``gribtoarrow:messages`` metadata of the files (or table) of a source.

    Attributes
    ----------
    grids : dict
        `GridInfo` by key (`table_key`).
    by_id : dict
        `GridInfo` by ``grid_id`` (normalized exports).
    messages : dict
        `MessageInfo` by ``message_id``.
    """

    def __init__(self, parts: Iterable[Mapping[bytes, bytes] | None] = ()) -> None:
        self.grids: dict[str, GridInfo] = {}
        self.by_id: dict[int, GridInfo] = {}
        self.messages: dict[int, MessageInfo] = {}
        for part in parts:
            if not part:
                continue
            for entry in self._load(part.get(GRIDS_KEY), list):
                info = GridInfo.from_json(entry)
                if info is None:
                    continue
                known = self.grids.get(info.key)
                self.grids[info.key] = info if known is None else _agree(known, info)
                if info.grid_id is not None:
                    known = self.by_id.get(info.grid_id)
                    self.by_id[info.grid_id] = info if known is None else _agree(known, info)
            messages = self._load(part.get(MESSAGES_KEY), dict)
            for name, entry in messages.items():
                try:
                    mid = int(name)
                except (TypeError, ValueError):
                    continue
                info_m = MessageInfo.from_json(entry)
                if info_m is None:
                    continue
                known_m = self.messages.get(mid)
                self.messages[mid] = info_m if known_m is None else _agree(known_m, info_m)

    @staticmethod
    def _load(raw: bytes | None, kind: type) -> Any:
        if raw is None:
            return kind()
        try:
            value = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            return kind()
        return value if isinstance(value, kind) else kind()

    def __bool__(self) -> bool:
        return bool(self.grids or self.by_id or self.messages)
