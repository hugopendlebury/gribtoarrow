"""The names of the output columns: the ``"legacy"`` names (the default for now) and the ``"v1"`` convention.

Internally every table is built with the legacy names (the C++ core produces them); `apply` renames the columns on the
way out, which only touches the schema. Code which reads the tables of the readers must accept both sets, so the
names live here.

Legacy names, by path:

=========================  =====================================  ===============================
path                       coordinates                            value
=========================  =====================================  ===============================
``get_data`` (whole grid)  ``Latitudes``, ``Longitudes``          ``Values``
locations                  ``nearestlatitude``, ``nearestlongitude`` (the grid point)  ``value``
shapes                     ``latitude``, ``longitude``            ``value``
=========================  =====================================  ===============================

``"v1"``: ``latitude``, ``longitude`` and ``value`` always, meaning the grid point the value came from.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

from . import _longitudes, _missing, _settings

if TYPE_CHECKING:
    import pyarrow as pa

__all__ = ["ColumnNames", "column_names", "get_column_names", "set_column_names"]

ColumnNames = Literal["legacy", "v1"]

# legacy names: the whole grid (get_data), the grid point of a location, the grid point inside a shape
GRID_LATITUDE, GRID_LONGITUDE, GRID_VALUE = "Latitudes", "Longitudes", "Values"
NEAREST_LATITUDE, NEAREST_LONGITUDE = "nearestlatitude", "nearestlongitude"
LOCATION_VALUE = "value"
# the names of v1 (and, in the shapes table, of legacy)
LATITUDE, LONGITUDE, VALUE = "latitude", "longitude", "value"
# the location the caller passed in (passed through unchanged)
LOCATION_LATITUDE, LOCATION_LONGITUDE = "lat", "lon"
# the longitude of the grid point as the file stores it (longitudes="both"), by path, legacy names; v1: FILE_LONGITUDE
GRID_FILE_LONGITUDE, NEAREST_FILE_LONGITUDE, FILE_LONGITUDE = "FileLongitudes", "nearestfilelongitude", "file_longitude"

#: legacy column -> v1 column
_TO_V1 = {
    GRID_LATITUDE: LATITUDE,
    GRID_LONGITUDE: LONGITUDE,
    GRID_VALUE: VALUE,
    NEAREST_LATITUDE: LATITUDE,
    NEAREST_LONGITUDE: LONGITUDE,
    GRID_FILE_LONGITUDE: FILE_LONGITUDE,
    NEAREST_FILE_LONGITUDE: FILE_LONGITUDE,
}

#: (latitude, longitude) of the grid point, in the order they are looked for (either naming)
GRID_COORDINATES: tuple[tuple[str, str], ...] = (
    (GRID_LATITUDE, GRID_LONGITUDE),
    (LATITUDE, LONGITUDE),
)
#: the columns holding the (data) value, either naming
VALUE_COLUMNS: tuple[str, ...] = (GRID_VALUE, VALUE)
#: float64 columns of the output, either naming
FLOAT_COLUMNS: tuple[str, ...] = (
    GRID_LATITUDE,
    GRID_LONGITUDE,
    GRID_VALUE,
    NEAREST_LATITUDE,
    NEAREST_LONGITUDE,
    "distance",
    VALUE,
    LATITUDE,
    LONGITUDE,
    GRID_FILE_LONGITUDE,
    NEAREST_FILE_LONGITUDE,
    FILE_LONGITUDE,
)

def check(names: object) -> ColumnNames:
    return cast(ColumnNames, _settings.validate("names", names))


def set_column_names(names: ColumnNames) -> None:
    """
    Sets the naming of the output columns of every reader, for the whole process: a thin wrapper of
    ``gribtoarrow.set_defaults(names=names)``. A ``names=`` argument of a call, the reader's own setting and an
    enclosing ``with gribtoarrow.settings(...)`` / `column_names` block take precedence.

    ``"legacy"`` (the default for now) keeps the historical names: ``Latitudes`` / ``Longitudes`` / ``Values`` for
    whole grids, ``nearestlatitude`` / ``nearestlongitude`` / ``value`` for locations and ``latitude`` /
    ``longitude`` / ``value`` for shapes. ``"v1"`` uses ``latitude`` / ``longitude`` / ``value`` everywhere, always the
    grid point the value came from; the ``lat`` / ``lon`` (and other) columns of the locations you pass in are
    untouched. The default will change to ``"v1"`` in a future release: set it explicitly to keep a naming.
    """
    _settings.set_defaults(names=check(names))


def get_column_names() -> ColumnNames:
    """The effective naming outside any reader: the enclosing ``with`` block, else `set_column_names`, else the
    ``GRIBTOARROW_NAMES`` environment variable, else ``"legacy"``."""
    return cast(ColumnNames, _settings.get("names"))


@contextmanager
def column_names(names: ColumnNames) -> Generator[None]:
    """Sets the naming of the output columns for a ``with`` block (see `set_column_names`), then restores the
    previous one: ``with gribtoarrow.settings(names=names)``. The setting is per thread (and asyncio task), threads
    started by `map` inside the block see it; it used to be process wide."""
    with _settings.settings(names=check(names)):
        yield


def resolve(names: ColumnNames | None, reader: Any = None) -> ColumnNames:
    """The naming of a call: its ``names=`` argument, else the setting of ``reader`` (a reader, or None), else the
    default chain (see `gribtoarrow._settings`)."""
    return cast(ColumnNames, _settings.resolve("names", names, reader))


def apply(
    table: pa.Table, names: ColumnNames, longitudes: _longitudes.Longitudes = "file", missing: float | None = None
) -> pa.Table:
    """``table`` (built with the legacy names, longitudes as the file stores them) with its grid longitude as
    ``longitudes`` asks (see `_longitudes.apply`; the default ``"file"`` leaves it), the columns named as ``names``
    and ``missing`` (a number, or None to keep the nulls: see `_missing.fill`) in place of the missing values.

    Raises
    ------
    ValueError
        With ``"v1"``, a column which is not an output column (e.g. a pass through column of the locations) already
        has the name of an output column.
    """
    table = _missing.fill(table, missing)
    table = _longitudes.apply(table, longitudes)
    if names == "legacy":
        return table
    old = table.column_names
    new = [_TO_V1.get(c, c) for c in old]
    if new == old:
        return table
    for target in {t for c, t in zip(old, new) if c != t}:
        clashing = [c for c, t in zip(old, new) if t == target]
        if len(clashing) > 1:
            own = [c for c in clashing if c in _TO_V1]
            other = [c for c in clashing if c not in _TO_V1]
            raise ValueError(
                f"names='v1' renames {own[0]!r} to {target!r}, but the table already has a column {target!r}: "
                f"rename that column (e.g. in the locations / shapes properties) or use names='legacy'"
                if other
                else f"names='v1' gives several columns the name {target!r}: {clashing}"
            )
    renamed = table.rename_columns(new)
    # rename_columns drops the schema metadata (e.g. GeoParquet's "geo")
    return renamed.replace_schema_metadata(table.schema.metadata) if table.schema.metadata else renamed
