"""What a point missing under a GRIB bitmap holds in the output: the ``missing`` setting.

Internally a missing point is always null (the decoders and every computation: derived fields and windows keep a
missing point missing). The replacement is applied on the way out, in the same step as the column names and the
longitudes (`gribtoarrow._names.apply`), to the value column of the tables of the readers:

* ``"null"`` (the default): nothing is done, so the output stays zero copy.
* ``"file"``: the field's own marker: GRIB ``missingValue`` of the message; Zarr the ``_FillValue`` /
  ``missing_value`` attribute of the variable (null without one); a `TableReader` has no marker (null).
* a number: that value.

Only a value that is null because its grid point is missing is replaced: a row of the locations or shapes tables which
has no grid point (``max_distance``, nothing near enough) has a null coordinate and its value stays null. An
``interpolate="idw"`` row whose neighbours are all masked has the coordinates of the nearest one, so it is replaced.

``to_numpy_grid``, ``to_xarray`` and ``to_geotiff`` are not affected (NaN, or their own ``nodata``).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as _pc

from . import _settings

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = ["Missing"]

Missing = Literal["null", "file"] | int | float

#: the columns holding the data value, either naming
VALUE_COLUMNS: tuple[str, ...] = ("Values", "value")
#: the latitude of the grid point a value came from, in the order looked for (null: no grid point)
POINT_COLUMNS: tuple[str, ...] = ("nearestlatitude", "latitude", "Latitudes")


def check(value: object) -> Any:
    return _settings.validate("missing", value)


def resolve(missing: Any, reader: Any = None) -> Any:
    """The setting of a call: its ``missing=`` argument, else the setting of ``reader``, else the default chain."""
    return _settings.resolve("missing", missing, reader)


def replacement(setting: Any, marker: Callable[[], float | None]) -> float | None:
    """The value to put where a point is missing: None for ``"null"`` (leave nulls), the field's ``marker()`` for
    ``"file"`` (None without one), else the number."""
    if setting == "null":
        return None
    if setting == "file":
        return marker()
    return float(setting)


def fill(table: pa.Table, value: float | None) -> pa.Table:
    """``table`` with ``value`` in place of the nulls of its value column (those with a grid point). ``None`` returns
    ``table`` itself."""
    if value is None:
        return table
    names = table.column_names
    for name in VALUE_COLUMNS:
        if name not in names:
            continue
        index = names.index(name)
        column = table.column(index)
        if column.null_count == 0 or not pa.types.is_floating(column.type):
            continue
        scalar = pa.scalar(value, column.type)
        point = next((table.column(p) for p in POINT_COLUMNS if p in names), None)
        if point is not None and point.null_count:
            filled = pc.if_else(pc.and_(pc.is_null(column), pc.is_valid(point)), scalar, column)
        else:
            filled = pc.fill_null(column, scalar)
        table = table.set_column(index, table.schema.field(index), filled)
    return table
