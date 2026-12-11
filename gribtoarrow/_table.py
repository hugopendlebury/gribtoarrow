"""`TableReader`: a long table (Parquet, Arrow, anything with ``__arrow_c_stream__``) read as `Field`s, behind the same
interface as `GribReader` and `ZarrReader`.

The input is the *long layout* written by ``GribReader.to_table()`` / ``to_parquet()``: one row per (field, grid point),
with the grid coordinates (``Latitudes`` / ``Longitudes`` / ``Values`` or ``latitude`` / ``longitude`` / ``value``) and
the columns identifying the field (``shortName``, ``parameterId``, ``typeOfLevel``, ``level``, ``step``,
``startStep``, ``datetime``, ``message_id`` ... or their v1 aliases). Rows are grouped into fields by the identifying
columns present (or by ``field_by``); within a field the rows are the grid points, in grid order.

The spatial work is that of `ZarrReader` (`_zarr_locations`, `_located`): the grid of a field is the distinct
(latitude, longitude) pairs in row order, shared by every field with the same coordinates (keyed by an md5 of them), so
the nearest point search and the shape membership run once per grid. A regular lat / lon grid is recovered from the
unique axes (and then uses the bounding box rule and index arithmetic, and supports ``cells="touched"`` and
``"fraction"``); any other grid is an unstructured set of points, which get the tolerance rule of the unstructured
Zarr grids and ``cells="centre"`` only.

The MVP reads the whole input into memory (one `pyarrow.Table`).
"""

from __future__ import annotations

import datetime
import hashlib
import os
import threading
from collections.abc import Iterator, Sequence
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc
import pyarrow.dataset as _pads

from . import _longitudes, _zarr_locations
from . import _names as colnames
from ._core import ArrowGenericException
from ._located import (
    Head,
    Located,
    LocationOptions,
    data_in_shapes,
    data_with_locations,
    repeat,
    repeat_string,
)
from ._longitudes import Longitudes
from ._names import ColumnNames
from ._reader import _ID_FIELDS, _BaseReader, _prepend_identity, _to_table

__all__ = ["TableField", "TableReader"]

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

#: the identifying columns by role, each with the names it is looked for under (the names of `to_table`, then v1 style)
_IDENTITY: dict[str, tuple[str, ...]] = {
    "message_id": ("message_id",),
    "variable": ("shortName", "variable"),
    "parameter_id": ("parameterId", "parameter_id"),
    "level_type": ("typeOfLevel", "level_type"),
    "level": ("level",),
    "step": ("step",),
    "start_step": ("startStep", "start_step"),
    "valid_time": ("datetime", "valid_time"),
    "reference_time": ("forecast_date", "reference_time"),
    "member": ("modelNo", "member"),
}
#: the longitude of the file column (written by ``longitudes="both"``), never a grouping column
_FILE_LONGITUDE = {colnames.GRID_FILE_LONGITUDE, colnames.FILE_LONGITUDE}


def _arange(n: int) -> pa.Array:
    if n <= 0:
        return pa.array([], pa.int64())
    return pc.subtract(pc.cumulative_sum(pa.repeat(pa.scalar(1, pa.int64()), n)), 1)


def _as_float(column: pa.ChunkedArray | pa.Array) -> pa.Array:
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks() if column.num_chunks != 1 else column.chunk(0)
    return column.cast(pa.float64())


def _plain(column: pa.ChunkedArray) -> pa.ChunkedArray:
    """A dictionary column as its values (a field's identity is compared by value, whatever the encoding)."""
    if pa.types.is_dictionary(column.type):
        return column.cast(column.type.value_type)
    return column


# ---------------------------------------------------------------------------------------------------------------------
# the input
# ---------------------------------------------------------------------------------------------------------------------


def _column_names(source: Any) -> list[str] | None:
    """The column names of a source that knows them before it is read (a dataset), else None."""
    if isinstance(source, _pads.Dataset):
        return list(source.schema.names)
    return None


def _open_path(path: str) -> _pads.Dataset:
    """A Parquet file or directory as a dataset. A directory may be hive partitioned; the partition columns may also be
    in the files (``to_parquet(partition_by=...)`` writes them, as dictionaries), in which case the files' own columns
    are used and the directory names only add the columns the files lack."""
    plain = _pads.dataset(path, format="parquet")
    if not os.path.isdir(path):
        return plain
    # the partition keys of the directory names (``key=value``); those the files lack are read from the names
    keys: dict[str, None] = {}
    for file in plain.files:
        for part in os.path.relpath(os.path.dirname(file), path).split(os.sep):
            key, equal, _ = part.partition("=")
            if equal and key not in plain.schema.names:
                keys[key] = None
    if not keys:
        return plain
    extra = pa.schema([pa.field(k, pa.string()) for k in keys])
    schema = pa.unify_schemas([plain.schema, extra])
    return _pads.dataset(path, format="parquet", schema=schema, partitioning=_pads.partitioning(extra, flavor="hive"))


def _read(source: Any, wanted: Sequence[str] | None = None) -> pa.Table:
    """The input as one table (``wanted``: the columns to keep, dropped as early as the source allows)."""
    if isinstance(source, (str, os.PathLike)):
        source = _open_path(os.fspath(source))
    if isinstance(source, _pads.Scanner):
        table = source.to_table()
    elif isinstance(source, _pads.Dataset):
        names = set(source.schema.names)
        table = source.to_table(columns=None if wanted is None else [n for n in wanted if n in names])
    elif isinstance(source, pa.RecordBatchReader):
        table = source.read_all()
    else:
        table = _to_table(source)
    if wanted is not None:
        table = table.select([n for n in table.column_names if n in wanted])
    return table.combine_chunks()


def _grid_columns(names: Sequence[str]) -> tuple[str, str]:
    for lat, lon in colnames.GRID_COORDINATES:
        if lat in names and lon in names:
            return lat, lon
    expected = " / ".join(f"{lat}, {lon}" for lat, lon in colnames.GRID_COORDINATES)
    raise ValueError(f"The table has no grid coordinate columns (expected one of: {expected}); its columns: {list(names)}")


def _value_column(names: Sequence[str]) -> str:
    for name in colnames.VALUE_COLUMNS:
        if name in names:
            return name
    raise ValueError(f"The table has no value column (expected one of: {list(colnames.VALUE_COLUMNS)}); its columns: {list(names)}")


def _group_ids(table: pa.Table, columns: Sequence[str]) -> pa.Array:
    """The field number of every row (int64), numbered in order of first appearance."""
    n = table.num_rows
    if not columns or n == 0:
        return pa.array([0] * n, pa.int64())
    key: pa.Array | None = None
    for name in columns:
        encoded = pc.dictionary_encode(_plain(table.column(name)), null_encoding="encode").combine_chunks()
        indexes = encoded.indices.cast(pa.int64())
        if key is None:
            key = indexes
        else:
            key = pc.dictionary_encode(pc.add(pc.multiply(key, len(encoded.dictionary)), indexes)).indices.cast(pa.int64())
    assert key is not None
    return key


# ---------------------------------------------------------------------------------------------------------------------
# grids
# ---------------------------------------------------------------------------------------------------------------------


def _unwrapped(axis: list[float]) -> list[float]:
    """A longitude axis which crosses the +-180 seam (normalised longitudes of a 0..360 grid) made monotonic."""
    if len(axis) < 3:
        return axis
    rising = axis[1] > axis[0]
    out = [axis[0]]
    shift = 0.0
    for previous, value in zip(axis, axis[1:]):
        if rising and value < previous - 180.0:
            shift += 360.0
        elif not rising and value > previous + 180.0:
            shift -= 360.0
        out.append(value + shift)
    return out


def _infer_axes(lat: pa.Array, lon: pa.Array) -> tuple[_zarr_locations.GridAxes, tuple[int, int]] | None:
    """The 1-D axes of a regular lat / lon grid laid out in either dimension order (unique latitudes x unique
    longitudes with every combination present, each axis uniform), else None."""
    n = len(lat)
    if n == 0 or lat.null_count or lon.null_count:
        return None
    ulat, ulon = pc.unique(lat), pc.unique(lon)
    nj, ni = len(ulat), len(ulon)
    if nj * ni != n:
        return None
    k = _arange(n)
    outer, inner = pc.divide(k, ni), pc.subtract(k, pc.multiply(pc.divide(k, ni), ni))
    lat_major = bool(pc.all(pc.equal(lat, ulat.take(outer))).as_py() and pc.all(pc.equal(lon, ulon.take(inner))).as_py())
    shape = (nj, ni)
    if not lat_major:
        outer, inner = pc.divide(k, nj), pc.subtract(k, pc.multiply(pc.divide(k, nj), nj))
        if not (pc.all(pc.equal(lon, ulon.take(outer))).as_py() and pc.all(pc.equal(lat, ulat.take(inner))).as_py()):
            return None
        shape = (ni, nj)
    lon_axis = pa.array(_unwrapped(ulon.to_pylist()), pa.float64())
    if not (_zarr_locations.is_uniform(ulat) and _zarr_locations.is_uniform(lon_axis)):
        return None
    return _zarr_locations.GridAxes(ulat, lon_axis, lat_major), shape


def _digest(lat: pa.Array, lon: pa.Array) -> str:
    digest = hashlib.md5(usedforsecurity=False)
    for values in (lat, lon):
        buffer = values.buffers()[1]
        if buffer is not None and len(values):
            digest.update(memoryview(buffer)[values.offset * 8 : (values.offset + len(values)) * 8])
        digest.update(b"|")
    return digest.hexdigest()


class _Grid:
    """The latitudes and longitudes (flat, in the row order of the fields on it) of a grid."""

    def __init__(self, lat: pa.Array, lon: pa.Array, grid_id: str, file_lon: pa.Array | None = None) -> None:
        self.lat = lat
        self.lon = lon
        #: the longitudes as the file stores them if the table has a column of them, else None (``lon`` is them)
        self.file_lon = file_lon
        self.size = len(lat)
        self.grid_id = grid_id
        inferred = _infer_axes(lat, lon)
        #: the 1-D axes of a regular grid, which locations search by index arithmetic (None: any other grid)
        self.axes: _zarr_locations.GridAxes | None = None if inferred is None else inferred[0]
        self.shape: tuple[int, ...] = (self.size,) if inferred is None else inferred[1]
        #: the longitudes normalised once for every field on this grid, freed with it (see `_longitudes.share`)
        self.shared_lon = _longitudes.share(lon if file_lon is None else file_lon)


# ---------------------------------------------------------------------------------------------------------------------
# the field
# ---------------------------------------------------------------------------------------------------------------------


class TableField:
    """
    One field of a `TableReader`: the rows of one group of the table, the whole grid at fixed values of the identifying
    columns.

    It implements the `gribtoarrow.Field` properties as far as the table has the columns (``variable``, ``level``,
    ``level_type``, ``valid_time``, ``reference_time``, ``step``, ``start_step``, ``member``, ``grid_id``); the others
    are None. Creating one reads no data.
    """

    __slots__ = ("_pos", "_reader")

    def __init__(self, reader: TableReader, pos: int) -> None:
        self._reader = reader
        self._pos = pos

    def _meta(self, role: str) -> Any:
        column = self._reader._meta.get(role)
        return None if column is None else column[self._pos]

    @property
    def field_id(self) -> int:
        """The ``message_id`` of the field if the table has one, else its position (by first appearance)."""
        value = self._meta("message_id")
        return self._pos if value is None else int(value)

    @property
    def variable(self) -> str:
        """The ``shortName`` (or ``variable``) column; an empty string if the table has none."""
        value = self._meta("variable")
        return "" if value is None else str(value)

    @property
    def parameter_id(self) -> int | None:
        value = self._meta("parameter_id")
        return None if value is None else int(value)

    @property
    def level(self) -> float | None:
        value = self._meta("level")
        return None if value is None else float(value)

    @property
    def level_type(self) -> str | None:
        value = self._meta("level_type")
        return None if value is None else str(value)

    @property
    def valid_time(self) -> datetime.datetime | None:
        """The ``datetime`` (or ``valid_time``) column: naive datetime holding UTC."""
        return self._meta("valid_time")

    @property
    def reference_time(self) -> datetime.datetime | None:
        """The ``forecast_date`` (or ``reference_time``) column, None if the table has none."""
        return self._meta("reference_time")

    @property
    def step(self) -> int | None:
        value = self._meta("step")
        return None if value is None else int(value)

    @property
    def start_step(self) -> int | None:
        value = self._meta("start_step")
        return None if value is None else int(value)

    @property
    def step_type(self) -> str | None:
        return None

    @property
    def member(self) -> int | None:
        value = self._meta("member")
        return None if value is None else int(value)

    @property
    def units(self) -> str | None:
        return None

    @property
    def grid_id(self) -> str:
        """An md5 of the latitude / longitude columns: fields with the same id have the same grid."""
        return self._reader._grid_of(self._pos).grid_id

    def _values(self) -> pa.Array:
        start, count = self._reader._bounds[self._pos]
        return self._reader._values.slice(start, count)

    def get_data(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None) -> pa.Table:
        """
        The data of the field.

        Parameters
        ----------
        names : {"legacy", "v1"}, optional
            The column names, see `gribtoarrow.set_column_names`; defaults to that setting.
        longitudes : {"normalised", "file", "both"}, optional
            The longitude of the grid point, see `gribtoarrow.set_longitudes`; ``"file"`` is the longitude column of
            the table as it is.

        Returns
        -------
        pyarrow.Table
            Three float64 columns, like `GribMessage.get_data`: ``Latitudes``, ``Longitudes`` and ``Values``, one row
            per row of the field in the table.
        """
        grid = self._reader._grid_of(self._pos)
        table = pa.table({colnames.GRID_LATITUDE: grid.lat, colnames.GRID_LONGITUDE: grid.file_lon if grid.file_lon is not None else grid.lon, colnames.GRID_VALUE: self._values()})
        return colnames.apply(table, colnames.resolve(names, self._reader), _longitudes.resolve(longitudes, self._reader))

    def _gather(self, indexes: pa.Array) -> pa.Array:
        """The values at the grid positions ``indexes`` (int64), null where missing."""
        return self._values().take(indexes)

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Arrow PyCapsule protocol: the same data as `get_data` with the settings' column names and longitudes."""
        return self.get_data().__arrow_c_stream__(requested_schema)

    def _head(self) -> Head:
        valid = self.valid_time
        return (self.parameter_id, self.member, self.reference_time or valid, valid)

    def get_data_with_locations(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None
    ) -> pa.Table:
        """
        The values at the locations given to `TableReader.with_locations` which are inside the grid.

        The columns are those of `GribMessage.get_data_with_locations`; ``parameterId`` and ``modelNo`` are the
        table's (null without the column), ``forecast_date`` its ``forecast_date`` / ``reference_time`` column, else the
        valid time. See `ZarrField.get_data_with_locations`.
        """
        return colnames.apply(
            self._data_with_locations(), colnames.resolve(names, self._reader), _longitudes.resolve(longitudes, self._reader)
        )

    def _data_with_locations(self) -> pa.Table:
        reader = self._reader
        located = reader._located(reader._grid_of(self._pos))
        table = data_with_locations(located, self._gather, self._head(), reader._location_options)
        return reader._with_local_time(table)

    def get_data_in_shapes(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None) -> pa.Table:
        """The values at the grid points inside the shapes given to `TableReader.with_shapes`; the columns of
        `GribMessage.get_data_in_shapes`."""
        return colnames.apply(
            self._data_in_shapes(), colnames.resolve(names, self._reader), _longitudes.resolve(longitudes, self._reader)
        )

    def _data_in_shapes(self) -> pa.Table:
        reader = self._reader
        if reader._shapes is None:
            raise ArrowGenericException("No shapes have been set on the reader: use with_shapes")
        return data_in_shapes(reader._located(reader._grid_of(self._pos)), self._gather, self._head())

    def __repr__(self) -> str:
        return f"<TableField {self.variable!r} level={self._meta('level')} valid_time={self.valid_time}>"


# ---------------------------------------------------------------------------------------------------------------------
# the reader
# ---------------------------------------------------------------------------------------------------------------------


class TableReader(_BaseReader[TableField]):
    """
    Reads a long table (the output of ``GribReader.to_table()`` / ``to_parquet()``) as `TableField` objects, with the
    interface of `GribReader` and `ZarrReader`: ``with_locations`` (every option), ``with_shapes``, ``where``, ``map``,
    ``to_table`` and iteration, with the same result schemas.

    Parameters
    ----------
    source : str, os.PathLike, pyarrow.dataset.Dataset, pyarrow.Table, pyarrow.RecordBatchReader or Arrow-like
        A Parquet file or directory, a dataset, a table, a record batch reader or anything with
        ``__arrow_c_stream__`` (polars, DuckDB ...). It is read into memory at once. The grid columns are
        ``Latitudes`` / ``Longitudes`` / ``Values`` or ``latitude`` / ``longitude`` / ``value``.
    field_by : sequence of str, optional
        The columns whose values identify a field. Default: every identifying column the table has (``message_id``,
        ``shortName``, ``parameterId``, ``typeOfLevel``, ``level``, ``step``, ``startStep``, ``datetime``,
        ``forecast_date``, ``modelNo`` and their aliases ``variable``, ``level_type``, ``valid_time``,
        ``reference_time``, ``member``). Fields are in order of first appearance and their rows are in grid order.
    radius : float, optional
        The earth radius (km) of the distances; default 6371.229, GRIB's.
    longitudes : {"normalised", "file", "both"}, optional
        The longitudes of everything this reader and its fields produce, unless a call says otherwise.
    names : {"legacy", "v1"}, optional
        The column names, as ``longitudes``.

    Notes
    -----
    The grid of a field is its distinct (latitude, longitude) rows in order. A regular lat / lon grid (unique latitudes
    x unique longitudes, each uniform, any dimension order) is recovered and handled as the Zarr and GRIB regular
    grids are; other grids (curvilinear, reduced, unstructured) only support ``cells="centre"`` for shapes, and
    locations use the domain tolerance of the unstructured Zarr grids.

    Examples
    --------
    >>> table = GribReader("forecast.grib").to_table()  # doctest: +SKIP
    >>> reader = TableReader(table).where(variable="2t").with_locations("stations.csv", nearest="valid")  # doctest: +SKIP
    >>> result = reader.to_table()  # doctest: +SKIP
    """

    def __init__(
        self,
        source: Any,
        *,
        field_by: Sequence[str] | None = None,
        radius: float | None = None,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
    ) -> None:
        self._init_state(longitudes, names)
        if radius is not None and (isinstance(radius, bool) or not isinstance(radius, (int, float)) or not radius > 0):
            raise ValueError(f"radius must be a positive number of km, got {radius!r}")
        self.radius = _zarr_locations.DEFAULT_RADIUS_KM if radius is None else float(radius)
        if isinstance(field_by, str):
            field_by = [field_by]
        self._lock = threading.RLock()
        self._iterator: Iterator[int] | None = None
        self._location_lat: pa.Array | None = None
        self._location_lon: pa.Array | None = None
        self._located_cache: dict[str, Located] = {}
        self.location_builds = 0

        known = _column_names(source)
        wanted = None
        if known is not None:
            wanted = list(known)
        table = _read(source, wanted)
        columns = [n for n in table.column_names if n not in _FILE_LONGITUDE]
        lat_name, lon_name = _grid_columns(columns)
        value_name = _value_column(columns)
        by_role = {role: next((n for n in aliases if n in columns), None) for role, aliases in _IDENTITY.items()}
        if field_by is not None:
            missing = [c for c in field_by if c not in columns]
            if missing:
                raise ValueError(f"field_by names columns the table does not have: {missing}; its columns: {columns}")
            group = list(dict.fromkeys(field_by))
        else:
            group = [n for n in dict.fromkeys(by_role.values()) if n is not None]
        self.field_by = tuple(group)

        # the fields: the rows of each, contiguous and in order of first appearance of the field
        ids = _group_ids(table, group)
        n = table.num_rows
        if n and not pc.all(pc.greater_equal(ids.slice(1), ids.slice(0, n - 1))).as_py():
            order = pc.sort_indices(ids)  # stable: the rows of a field keep their order
            table = table.take(order).combine_chunks()
            ids = ids.take(order)
        found = pc.value_counts(ids).to_pylist() if n else []
        counts = [c["counts"] for c in sorted(found, key=lambda c: c["values"])]
        starts = [0] * len(counts)
        for i in range(1, len(counts)):
            starts[i] = starts[i - 1] + counts[i - 1]
        self._bounds = list(zip(starts, counts))

        self._lat = _as_float(table.column(lat_name))
        self._lon = _as_float(table.column(lon_name))
        self._values = _as_float(table.column(value_name))
        # the longitudes as the file stores them, when the table kept them (longitudes="both"): the output of
        # longitudes="file" and of the file column of "both" (the lookups use the table's own longitude column)
        file_name = next((n for n in table.column_names if n in _FILE_LONGITUDE), None)
        self._file_lon: pa.Array | None = None if file_name is None else _as_float(table.column(file_name))
        firsts = pa.array(starts, pa.int64())
        self._meta: dict[str, list[Any]] = {}
        self._raw: dict[str, list[Any]] = {}
        for column in dict.fromkeys([*[c for c in by_role.values() if c is not None], *group]):
            found = _plain(table.column(column)).take(firsts)
            if pa.types.is_timestamp(found.type):
                found = found.cast(pa.timestamp("us"))
            self._raw[column] = found.to_pylist()
        for role, column in by_role.items():
            if column is not None:
                self._meta[role] = self._raw[column]
        self._level_type_: pa.DataType = pa.int64()
        level_column = by_role["level"]
        if level_column is not None:
            t = table.schema.field(level_column).type
            if pa.types.is_floating(t):
                self._level_type_ = pa.float64()
        self._grids: dict[str, _Grid] = {}
        self._field_grid: list[_Grid | None] = [None] * len(self._bounds)

    # ---- structure -------------------------------------------------------------------------------------------------

    def __len__(self) -> int:
        """The number of fields of the table."""
        return len(self._bounds)

    def _grid_of(self, pos: int) -> _Grid:
        """The grid of field ``pos``, one `_Grid` for all the fields with the same coordinates."""
        grid = self._field_grid[pos]
        if grid is not None:
            return grid
        start, count = self._bounds[pos]
        lat, lon = self._lat.slice(start, count), self._lon.slice(start, count)
        file_lon = None if self._file_lon is None else self._file_lon.slice(start, count)
        grid_id = _digest(lat, lon)
        if file_lon is not None:
            grid_id = hashlib.md5((grid_id + _digest(lat, file_lon)).encode()).hexdigest()
        with self._lock:
            grid = self._grids.get(grid_id)
            if grid is None:
                grid = self._grids[grid_id] = _Grid(lat, lon, grid_id, file_lon)
            self._field_grid[pos] = grid
            return grid

    def _all_grids(self) -> list[_Grid]:
        for pos in range(len(self._bounds)):
            self._grid_of(pos)
        return list(self._grids.values())

    # ---- hooks of _BaseReader --------------------------------------------------------------------------------------

    def _start_iteration(self) -> None:
        self._iterator = iter(range(len(self._bounds)))

    def _next_field(self) -> TableField:
        if self._iterator is None:
            self._start_iteration()
        assert self._iterator is not None
        return TableField(self, next(self._iterator))

    def _field_id(self, field: TableField) -> int:
        return field.field_id

    def _level_type(self) -> pa.DataType:
        return self._level_type_

    def _identity_types(self) -> dict[str, pa.DataType]:
        schema = dict(_ID_FIELDS)
        schema["level"] = self._level_type()
        return schema

    def _format_field_table(self, field: TableField, with_locations: bool) -> pa.Table:
        if not with_locations:
            data = field.get_data(names="legacy", longitudes="file")
        elif self._shapes is not None:
            data = field.get_data_in_shapes(names="legacy", longitudes="file")
        else:
            data = field.get_data_with_locations(names="legacy", longitudes="file")
        n = data.num_rows
        level = field.level
        level_type = self._level_type()
        identity: dict[str, pa.Array] = {
            "message_id": repeat(field.field_id, pa.int64(), n),
            "shortName": repeat_string(field.variable, n),
            "parameterId": repeat(field.parameter_id, pa.int32(), n),
            "step": repeat(field.step, pa.int64(), n),
            "startStep": repeat(field.start_step, pa.int64(), n),
            "level": repeat(None if level is None else (int(level) if pa.types.is_integer(level_type) else level), level_type, n),
            "typeOfLevel": repeat_string(field.level_type or "", n),
            "datetime": repeat(field.valid_time, pa.timestamp("us"), n),
        }
        return _prepend_identity(data, identity)

    def _empty_grid_table(self) -> pa.Table:
        columns = {name: pa.array([], t) for name, t in self._identity_types().items()}
        for name in (colnames.GRID_LATITUDE, colnames.GRID_LONGITUDE, colnames.GRID_VALUE):
            columns[name] = pa.array([], pa.float64())
        return pa.table(columns)

    def _raw_key(self, field: TableField, name: str) -> Any:
        """The value of an identifying column (by its name in the table) of the field."""
        column = self._raw.get(name)
        return None if column is None else column[field._pos]

    def _apply_locations(self, lat: pa.Array, lon: pa.Array, options: LocationOptions) -> None:
        with self._lock:
            self._location_lat, self._location_lon = lat, lon
            self._located_cache.clear()

    def _apply_shapes(self, shape_set: Any, if_empty: str, cells: str) -> None:
        if cells != "centre":
            unstructured = [g for g in self._all_grids() if g.axes is None]
            if unstructured:
                self._shapes = None
                raise ValueError(
                    f"cells={cells!r} needs a regular lat / lon grid, but the table has no grid structure for "
                    f"{len(unstructured)} of its {len(self._grids)} grids (not a complete, uniform lat x lon grid "
                    "in row order: curvilinear, reduced, cropped or unordered). Use cells='centre'."
                )
        with self._lock:
            self._located_cache.clear()

    def _located(self, grid: _Grid) -> Located:
        """The locations (or shapes) inside ``grid`` with their nearest grid points, computed once per grid and
        shared by every field on it."""
        selection = self._shapes
        if selection is None and (self._location_lat is None or self._locations is None):
            raise ArrowGenericException("No locations have been set on the reader")
        with self._lock:
            found = self._located_cache.get(grid.grid_id)
            if found is not None:
                return found
            if selection is not None:
                hits, fraction = _zarr_locations.find_in_shapes(
                    grid.lat,
                    grid.lon,
                    grid.shape,
                    grid.axes,
                    self.radius,
                    selection.shape_set,
                    selection.cells,
                    selection.if_empty == "nearest",
                )
                if grid.file_lon is not None:
                    hits = hits._replace(nearest_longitude=grid.file_lon.take(hits.index))
                passthrough = selection.passthrough.take(hits.rows)
                if fraction is not None:
                    passthrough = passthrough.add_column(2, "fraction", fraction)
                self.location_builds += 1
                found = Located(hits, passthrough, None, fraction)
            else:
                assert self._location_lat is not None and self._location_lon is not None and self._locations is not None
                hits = _zarr_locations.find_nearest(
                    grid.lat, grid.lon, grid.shape, grid.axes, self.radius, self._location_lat, self._location_lon
                )
                # the grid point as the table holds it (a regular axis may be unwrapped across the +-180 seam)
                lon = grid.lon if grid.file_lon is None else grid.file_lon
                hits = hits._replace(nearest_latitude=grid.lat.take(hits.index), nearest_longitude=lon.take(hits.index))
                options = self._location_options
                candidates = None
                if not options.is_default:
                    depth = max(options.neighbours, _zarr_locations.VALID_CANDIDATE_DEPTH) if options.valid else options.neighbours
                    candidates = _zarr_locations.find_candidates(
                        grid.lat,
                        grid.lon,
                        self.radius,
                        hits,
                        self._location_lat,
                        self._location_lon,
                        depth,
                        options.max_distance,
                    )
                self.location_builds += 1
                found = Located(hits, self._locations.take(hits.rows), candidates)
            self._located_cache[grid.grid_id] = found
            return found

    def location_cache_info(self) -> dict[str, int]:
        """The lookups of `with_locations` and `with_shapes`: ``grids`` held and ``builds`` done (one per grid)."""
        return {"grids": len(self._located_cache), "builds": self.location_builds}

    def __repr__(self) -> str:
        return f"<TableReader {len(self._bounds)} fields, {len(self._values)} rows>"
